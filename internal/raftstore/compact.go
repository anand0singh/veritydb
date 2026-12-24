package raftstore

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"veritydb/internal/fsutil"
	"veritydb/internal/model"
	"veritydb/internal/transport/wire"
)

// Typed Phase 11 compaction and base-aware lookup sentinel errors.
var (
	ErrCompacted          = errors.New("raftstore: log index compacted below physical base")
	ErrUnavailableIndex   = errors.New("raftstore: log index unavailable beyond last stored index")
	ErrStaleGeneration    = errors.New("raftstore: compaction candidate stale after concurrent mutation")
	ErrNoEligibleSnapshot = errors.New("raftstore: no eligible selected snapshot beyond physical base")
	ErrMaintenanceBusy    = errors.New("raftstore: maintenance operation already active")
	ErrResourceLimit      = errors.New("raftstore: compaction preparation exceeded configured resource limit")
	ErrCorruptSelected    = errors.New("raftstore: selected snapshot or log failed integrity validation")
)

const DefaultMaxCompactionPrepBytes int64 = 256 << 20 // 256 MiB

// TermStrict returns the exact term for index, distinguishing compacted prefix (< B),
// implicit base (== B), retained records (B+1..L), and unavailable future indexes (> L).
func (s *Store) TermStrict(index uint64) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return 0, err
	}
	if index < s.manifest.BaseIndex {
		return 0, fmt.Errorf("%w: index %d < base %d", ErrCompacted, index, s.manifest.BaseIndex)
	}
	if index == s.manifest.BaseIndex {
		return s.manifest.BaseTerm, nil
	}
	off := index - s.manifest.BaseIndex - 1
	if off >= uint64(len(s.entries)) {
		return 0, fmt.Errorf("%w: index %d > last %d", ErrUnavailableIndex, index, s.manifest.BaseIndex+uint64(len(s.entries)))
	}
	return s.entries[int(off)].Term, nil
}

// EntryStrict returns an owned copy of the entry at index, rejecting compacted (< B),
// implicit boundary (== B), and unavailable (> L) indexes with distinct typed errors.
func (s *Store) EntryStrict(index uint64) (wire.LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return wire.LogEntry{}, err
	}
	if index < s.manifest.BaseIndex {
		return wire.LogEntry{}, fmt.Errorf("%w: index %d < base %d", ErrCompacted, index, s.manifest.BaseIndex)
	}
	if index == s.manifest.BaseIndex {
		return wire.LogEntry{}, fmt.Errorf("%w: index %d is implicit boundary", ErrCompacted, index)
	}
	off := index - s.manifest.BaseIndex - 1
	if off >= uint64(len(s.entries)) {
		return wire.LogEntry{}, fmt.Errorf("%w: index %d > last %d", ErrUnavailableIndex, index, s.manifest.BaseIndex+uint64(len(s.entries)))
	}
	e := s.entries[int(off)]
	return wire.LogEntry{
		Index:   e.Index,
		Term:    e.Term,
		Kind:    e.Kind,
		Payload: bytes.Clone(e.Payload),
	}, nil
}

// ReadRange returns entries in the strict half-open interval [lo, hi) bounded by byteBudget.
// Rejects inverted bounds, compacted lower bounds (lo <= B), and out-of-range starts (> L+1)
// before allocating. Empty range [L+1, L+1) returns (nil, nil).
func (s *Store) ReadRange(lo, hi uint64, byteBudget int) ([]wire.LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return nil, err
	}
	if hi < lo {
		return nil, fmt.Errorf("%w: inverted range [%d, %d)", ErrUnavailableIndex, lo, hi)
	}
	lastIdx := s.manifest.BaseIndex + uint64(len(s.entries))
	if lo == hi {
		if lo <= s.manifest.BaseIndex && s.manifest.BaseIndex > 0 {
			return nil, fmt.Errorf("%w: empty range at %d <= base %d", ErrCompacted, lo, s.manifest.BaseIndex)
		}
		if lo > lastIdx+1 {
			return nil, fmt.Errorf("%w: empty range at %d > last+1 (%d)", ErrUnavailableIndex, lo, lastIdx+1)
		}
		return nil, nil
	}
	if lo <= s.manifest.BaseIndex {
		return nil, fmt.Errorf("%w: range lo %d <= base %d", ErrCompacted, lo, s.manifest.BaseIndex)
	}
	if lo > lastIdx+1 {
		return nil, fmt.Errorf("%w: range lo %d > last+1 (%d)", ErrUnavailableIndex, lo, lastIdx+1)
	}
	startOff := int(lo - s.manifest.BaseIndex - 1)
	maxCount := len(s.entries) - startOff
	if hi-lo < uint64(maxCount) {
		maxCount = int(hi - lo)
	}
	var out []wire.LogEntry
	used := 0
	for i := 0; i < maxCount; i++ {
		e := s.entries[startOff+i]
		if byteBudget > 0 && used+len(e.Payload) > byteBudget {
			break
		}
		used += len(e.Payload)
		out = append(out, wire.LogEntry{
			Index:   e.Index,
			Term:    e.Term,
			Kind:    e.Kind,
			Payload: bytes.Clone(e.Payload),
		})
	}
	return out, nil
}

// LogHandle is a reference-counted pin on a concrete log generation protecting it from reclamation.
type LogHandle struct {
	store      *Store
	generation uint64
	base       LogPos
	last       LogPos
	path       string
	mu         sync.Mutex
	closed     bool
}

func (h *LogHandle) Generation() uint64 { return h.generation }
func (h *LogHandle) Base() LogPos       { return h.base }
func (h *LogHandle) Last() LogPos       { return h.last }
func (h *LogHandle) Path() string       { return h.path }

// OpenReadOnly opens the pinned log file read-only while the pin is active.
func (h *LogHandle) OpenReadOnly() (io.ReadCloser, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, errors.New("raftstore: log handle closed")
	}
	return h.store.fs.OpenFile(h.path, os.O_RDONLY, 0)
}

// Close releases the generation pin idempotently.
func (h *LogHandle) Close() error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	h.mu.Unlock()

	h.store.mu.Lock()
	defer h.store.mu.Unlock()
	if h.store.logPins[h.generation] <= 1 {
		delete(h.store.logPins, h.generation)
	} else {
		h.store.logPins[h.generation]--
	}
	return nil
}

// SnapshotHandle is a reference-counted pin on a concrete snapshot generation protecting it from reclamation.
type SnapshotHandle struct {
	store  *Store
	meta   SnapshotMeta
	path   string
	mu     sync.Mutex
	closed bool
}

func (h *SnapshotHandle) Meta() SnapshotMeta { return h.meta }
func (h *SnapshotHandle) Path() string       { return h.path }

// OpenReadOnly opens the pinned immutable snapshot file read-only while the pin is active.
func (h *SnapshotHandle) OpenReadOnly() (io.ReadCloser, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.closed {
		return nil, errors.New("raftstore: snapshot handle closed")
	}
	return h.store.fs.OpenFile(h.path, os.O_RDONLY, 0)
}

// Close releases the snapshot generation pin idempotently.
func (h *SnapshotHandle) Close() error {
	h.mu.Lock()
	if h.closed {
		h.mu.Unlock()
		return nil
	}
	h.closed = true
	h.mu.Unlock()

	h.store.mu.Lock()
	defer h.store.mu.Unlock()
	if h.store.snapPins[h.meta.Generation] <= 1 {
		delete(h.store.snapPins, h.meta.Generation)
	} else {
		h.store.snapPins[h.meta.Generation]--
	}
	return nil
}

// PinLog acquires a reference-counted pin on the currently selected log generation.
func (s *Store) PinLog() (*LogHandle, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return nil, err
	}
	gen := s.manifest.SelectedGeneration
	s.logPins[gen]++
	return &LogHandle{
		store:      s,
		generation: gen,
		base:       LogPos{Index: s.manifest.BaseIndex, Term: s.manifest.BaseTerm},
		last:       LastPosition(s.manifest.BaseIndex, s.manifest.BaseTerm, s.entries),
		path:       filepath.Join(s.dir, LogFileName(gen)),
	}, nil
}

// PinSelectedSnapshot acquires a reference-counted pin on the currently selected snapshot generation.
func (s *Store) PinSelectedSnapshot() (*SnapshotHandle, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return nil, err
	}
	if !s.manifest.Snapshot.HasSnapshot() {
		return nil, ErrNoEligibleSnapshot
	}
	meta := s.manifest.Snapshot
	s.snapPins[meta.Generation]++
	return &SnapshotHandle{
		store: s,
		meta:  meta,
		path:  filepath.Join(s.dir, SnapshotFileName(meta.Generation)),
	}, nil
}

// CompactionTicket binds an eligible exact snapshot target S > B to pinned source handles
// and a monotonic mutationRev for optimistic final revalidation.
type CompactionTicket struct {
	IdentityDigest      [32]byte
	LogGen              uint64
	Base                LogPos
	LastPos             LogPos
	Snapshot            SnapshotMeta
	MutationRev         uint64
	SourceRetainedBytes int64
	SourceSuffixDigest  [32]byte
	SuffixCount         int
	LogPin              *LogHandle
	SnapPin             *SnapshotHandle
}

// Release releases both pinned handles idempotently.
func (t *CompactionTicket) Release() {
	if t == nil {
		return
	}
	if t.LogPin != nil {
		_ = t.LogPin.Close()
		t.LogPin = nil
	}
	if t.SnapPin != nil {
		_ = t.SnapPin.Close()
		t.SnapPin = nil
	}
}

// CompactionCandidate holds a fully written, synced, independently verified replacement
// log generation ready for final optimistic revalidation and manifest selection.
type CompactionCandidate struct {
	Ticket      CompactionTicket
	NewGen      uint64
	NewPath     string
	SuffixBytes int64
	TotalBytes  int64
	released    bool
}

// Release clears the in-memory reservation and releases ticket pins.
func (c *CompactionCandidate) Release(s *Store) {
	if c == nil || c.released {
		return
	}
	c.released = true
	if s != nil && c.NewGen > 0 {
		s.mu.Lock()
		delete(s.reservedLogs, c.NewGen)
		s.mu.Unlock()
	}
	c.Ticket.Release()
}

// CompactResult reports the exact outcome of a compaction selection transition.
type CompactResult struct {
	Status             string `json:"status"` // NOTHING_ELIGIBLE | SELECTED | DEFERRED | STALE | FAILED | AMBIGUOUS
	OldGen             uint64 `json:"old_gen"`
	NewGen             uint64 `json:"new_gen"`
	OldBase            uint64 `json:"old_base"`
	NewBase            uint64 `json:"new_base"`
	NewBaseTerm        uint64 `json:"new_base_term"`
	RetainedEntries    int    `json:"retained_entries"`
	CandidateBytes     int64  `json:"candidate_bytes"`
	ReclamationPending bool   `json:"reclamation_pending"`
}

// ReclaimResult reports actual physical files and bytes removed during cleanup.
type ReclaimResult struct {
	RemovedLogGens  []uint64 `json:"removed_log_gens,omitempty"`
	RemovedSnapGens []uint64 `json:"removed_snap_gens,omitempty"`
	RemovedTemps    int      `json:"removed_temps,omitempty"`
	ReclaimedBytes  uint64   `json:"reclaimed_bytes"`
	SkippedPinned   int      `json:"skipped_pinned,omitempty"`
	CleanupError    string   `json:"cleanup_error,omitempty"`
}

// StorageMetrics captures exact apparent file sizes and registry counts for observability.
type StorageMetrics struct {
	BaseIndex             uint64 `json:"base_index"`
	BaseTerm              uint64 `json:"base_term"`
	SnapshotIndex         uint64 `json:"snapshot_index"`
	SnapshotTerm          uint64 `json:"snapshot_term"`
	SnapshotGeneration    uint64 `json:"snapshot_generation"`
	SelectedLogGeneration uint64 `json:"selected_log_generation"`
	RetainedEntries       uint64 `json:"retained_entries"`
	RetainedRecordBytes   int64  `json:"retained_record_bytes"`
	ActiveLogBytes        int64  `json:"active_log_bytes"`
	RetiredLogBytes       int64  `json:"retired_log_bytes"`
	SelectedSnapshotBytes int64  `json:"selected_snapshot_bytes"`
	RetiredSnapshotBytes  int64  `json:"retired_snapshot_bytes"`
	StagingBytes          int64  `json:"staging_bytes"`
	TotalDirBytes         int64  `json:"total_dir_bytes"`
	PinnedLogs            int    `json:"pinned_logs"`
	PinnedSnaps           int    `json:"pinned_snaps"`
	ReclaimedBytesTotal   uint64 `json:"reclaimed_bytes_total"`
	ReclaimedFilesTotal   uint64 `json:"reclaimed_files_total"`
	ReclamationPending    bool   `json:"reclamation_pending"`
	LastCleanupError      string `json:"last_cleanup_error,omitempty"`
}

// PrepareCompactionTicket captures a coherent pinned compaction ticket targeting the exact
// currently selected snapshot S when S > B and S <= confirmedApplied.
// Returns (zero, false, nil) when S == B (idempotent no-op) or no snapshot is selected.
func (s *Store) PrepareCompactionTicket(confirmedApplied uint64) (CompactionTicket, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return CompactionTicket{}, false, err
	}
	snap := s.manifest.Snapshot
	if !snap.HasSnapshot() || snap.Index <= s.manifest.BaseIndex {
		return CompactionTicket{}, false, nil
	}
	if snap.Index > confirmedApplied {
		return CompactionTicket{}, false, fmt.Errorf("%w: selected snapshot %d > confirmed applied %d",
			ErrNoEligibleSnapshot, snap.Index, confirmedApplied)
	}
	gotTerm, ok := TermAt(s.manifest.BaseIndex, s.manifest.BaseTerm, s.entries, snap.Index)
	if !ok || gotTerm != snap.Term {
		return CompactionTicket{}, false, fmt.Errorf("%w: log term at %d (%d, ok=%v) mismatches snapshot term %d",
			ErrCorruptSelected, snap.Index, gotTerm, ok, snap.Term)
	}
	if snap.Term > s.hardState.CurrentTerm {
		return CompactionTicket{}, false, fmt.Errorf("%w: snapshot term %d > hardstate term %d",
			ErrCorruptSelected, snap.Term, s.hardState.CurrentTerm)
	}
	if err := verifySnapshotFileBytes(s.fs, filepath.Join(s.dir, SnapshotFileName(snap.Generation)), snap); err != nil {
		return CompactionTicket{}, false, fmt.Errorf("%w: %v", ErrCorruptSelected, err)
	}

	logGen := s.manifest.SelectedGeneration
	s.logPins[logGen]++
	s.snapPins[snap.Generation]++
	last := LastPosition(s.manifest.BaseIndex, s.manifest.BaseTerm, s.entries)
	h := sha256.New()
	var suffixCount int
	var suffixPayloadBytes int64
	for _, e := range s.entries {
		if e.Index > snap.Index {
			rec, rerr := EncodeLogRecord(e, s.cfg.Limits, s.hardState.CurrentTerm)
			if rerr != nil {
				s.releasePinsLocked(logGen, snap.Generation)
				return CompactionTicket{}, false, rerr
			}
			h.Write(rec)
			suffixCount++
			suffixPayloadBytes += int64(len(e.Payload))
		}
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return CompactionTicket{
		IdentityDigest:      s.identityDigest,
		LogGen:              logGen,
		Base:                LogPos{Index: s.manifest.BaseIndex, Term: s.manifest.BaseTerm},
		LastPos:             last,
		Snapshot:            snap,
		MutationRev:         s.mutationRev,
		SourceRetainedBytes: suffixPayloadBytes,
		SourceSuffixDigest:  sum,
		SuffixCount:         suffixCount,
		LogPin: &LogHandle{
			store: s, generation: logGen,
			base: LogPos{Index: s.manifest.BaseIndex, Term: s.manifest.BaseTerm},
			last: last, path: filepath.Join(s.dir, LogFileName(logGen)),
		},
		SnapPin: &SnapshotHandle{
			store: s, meta: snap, path: filepath.Join(s.dir, SnapshotFileName(snap.Generation)),
		},
	}, true, nil
}

func (s *Store) releasePinsLocked(logGen, snapGen uint64) {
	if s.logPins[logGen] <= 1 {
		delete(s.logPins, logGen)
	} else {
		s.logPins[logGen]--
	}
	if s.snapPins[snapGen] <= 1 {
		delete(s.snapPins, snapGen)
	} else {
		s.snapPins[snapGen]--
	}
}

// PrepareCompactedLog builds, syncs, independently verifies, and promotes (without selecting!)
// a new VDBRLG01 generation at base (S, T) containing exact suffix records S+1..L0.
func (s *Store) PrepareCompactedLog(ticket CompactionTicket, maxPrepBytes int64, hook func(stage string)) (CompactionCandidate, error) {
	if maxPrepBytes <= 0 {
		maxPrepBytes = DefaultMaxCompactionPrepBytes
	}
	s.mu.Lock()
	if err := s.checkUsableLocked(); err != nil {
		s.mu.Unlock()
		return CompactionCandidate{}, err
	}
	if s.mutationRev != ticket.MutationRev || s.manifest.SelectedGeneration != ticket.LogGen || s.manifest.Snapshot != ticket.Snapshot {
		s.mu.Unlock()
		return CompactionCandidate{}, ErrStaleGeneration
	}
	if s.maxSeenGen == math.MaxUint64 {
		s.mu.Unlock()
		return CompactionCandidate{}, model.NewError(model.ErrLimitExceeded, model.CategoryStorage, "log.generation", "generation counter exhausted")
	}
	// Snapshot suffix entries under lock so encoding runs completely outside lock with zero aliasing.
	suffix := make([]wire.LogEntry, 0, ticket.SuffixCount)
	var estBytes int64 = LogHeaderSize
	for _, e := range s.entries {
		if e.Index > ticket.Snapshot.Index {
			recLen := int64(RecordHeaderSize) + int64(len(e.Payload)) + int64(RecordTrailerSize)
			if estBytes > math.MaxInt64-recLen || estBytes+recLen > maxPrepBytes {
				s.mu.Unlock()
				return CompactionCandidate{}, fmt.Errorf("%w: replacement log exceeds prep cap %d", ErrResourceLimit, maxPrepBytes)
			}
			estBytes += recLen
			suffix = append(suffix, wire.LogEntry{
				Index: e.Index, Term: e.Term, Kind: e.Kind, Payload: bytes.Clone(e.Payload),
			})
		}
	}
	hsTerm := s.hardState.CurrentTerm
	limits := s.cfg.Limits
	maxEnt := s.maxEntries
	maxB := s.maxBytes
	fsys := s.fs
	dir := s.dir
	idDig := s.identityDigest
	newGen := s.maxSeenGen + 1
	s.maxSeenGen = newGen
	s.reservedLogs[newGen] = true
	tmpPath, terr := s.nextTempPathLocked(LogFileName(newGen))
	s.mu.Unlock()

	if terr != nil {
		s.mu.Lock()
		delete(s.reservedLogs, newGen)
		s.mu.Unlock()
		return CompactionCandidate{}, terr
	}
	finalPath := filepath.Join(dir, LogFileName(newGen))
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = fsys.Remove(tmpPath)
			s.mu.Lock()
			delete(s.reservedLogs, newGen)
			s.mu.Unlock()
		}
	}()

	hdr := LogHeader{
		Version:        FormatVersion,
		IdentityDigest: idDig,
		Generation:     newGen,
		BaseIndex:      ticket.Snapshot.Index,
		BaseTerm:       ticket.Snapshot.Term,
	}
	hdrBytes, err := EncodeLogHeader(hdr)
	if err != nil {
		return CompactionCandidate{}, err
	}

	if hook != nil {
		hook("before_candidate_write")
	}
	f, err := fsys.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return CompactionCandidate{}, err
	}
	if _, err := fsutil.WriteAll(f, hdrBytes); err != nil {
		_ = f.Close()
		return CompactionCandidate{}, err
	}
	h := sha256.New()
	totalWritten := int64(len(hdrBytes))
	for _, e := range suffix {
		rec, rerr := EncodeLogRecord(e, limits, hsTerm)
		if rerr != nil {
			_ = f.Close()
			return CompactionCandidate{}, rerr
		}
		if _, werr := fsutil.WriteAll(f, rec); werr != nil {
			_ = f.Close()
			return CompactionCandidate{}, werr
		}
		h.Write(rec)
		totalWritten += int64(len(rec))
	}
	var gotSum [32]byte
	copy(gotSum[:], h.Sum(nil))
	if gotSum != ticket.SourceSuffixDigest {
		_ = f.Close()
		return CompactionCandidate{}, fmt.Errorf("%w: prepared suffix digest mismatch", ErrCorruptSelected)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return CompactionCandidate{}, err
	}
	if err := f.Close(); err != nil {
		return CompactionCandidate{}, err
	}

	// Independently read back and validate exact CleanEOF, count, and LastPos == ticket.LastPos.
	vf, err := fsys.OpenFile(tmpPath, os.O_RDONLY, 0)
	if err != nil {
		return CompactionCandidate{}, err
	}
	info, serr := vf.Stat()
	if serr != nil || info.Size() != totalWritten {
		_ = vf.Close()
		return CompactionCandidate{}, fmt.Errorf("%w: prepared log size mismatch", ErrCorruptSelected)
	}
	var rHdrBuf [LogHeaderSize]byte
	if _, rerr := io.ReadFull(vf, rHdrBuf[:]); rerr != nil {
		_ = vf.Close()
		return CompactionCandidate{}, fmt.Errorf("%w: readback header error: %v", ErrCorruptSelected, rerr)
	}
	rHdr, rerr := DecodeLogHeader(rHdrBuf[:], idDig, newGen, ticket.Snapshot.Index, ticket.Snapshot.Term)
	if rerr != nil {
		_ = vf.Close()
		return CompactionCandidate{}, fmt.Errorf("%w: readback header invalid: %v", ErrCorruptSelected, rerr)
	}
	scan := ScanLogReader(vf, totalWritten, rHdr, hsTerm, limits, maxEnt, maxB)
	_ = vf.Close()
	if scan.Status != ScanCleanEOF {
		return CompactionCandidate{}, fmt.Errorf("%w: prepared log scan status %s: %s", ErrCorruptSelected, scan.Status, scan.Reason)
	}
	if len(scan.Entries) != ticket.SuffixCount {
		return CompactionCandidate{}, fmt.Errorf("%w: prepared suffix count %d != expected %d", ErrCorruptSelected, len(scan.Entries), ticket.SuffixCount)
	}
	if LastPosition(rHdr.BaseIndex, rHdr.BaseTerm, scan.Entries) != ticket.LastPos {
		return CompactionCandidate{}, fmt.Errorf("%w: prepared last pos mismatch", ErrCorruptSelected)
	}

	if hook != nil {
		hook("after_candidate_sync_before_rename")
	}
	if err := fsys.RenameNoReplace(tmpPath, finalPath); err != nil {
		return CompactionCandidate{}, err
	}
	cleanupTmp = false
	if err := fsys.SyncDir(dir); err != nil {
		return CompactionCandidate{}, err
	}
	return CompactionCandidate{
		Ticket:      ticket,
		NewGen:      newGen,
		NewPath:     finalPath,
		SuffixBytes: totalWritten - LogHeaderSize,
		TotalBytes:  totalWritten,
	}, nil
}

// SelectCompacted atomically switches raft-manifest.bin (VDBRMF02) to (cand.NewGen, base=S/T,
// snap=J/S/T) ONLY after optimistic revalidation confirms zero intervening mutations.
// Hard state, committed state, applied root, and old physical files are preserved untouched.
func (s *Store) SelectCompacted(cand CompactionCandidate, confirmedApplied uint64, hook func(stage string)) (CompactResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return CompactResult{Status: "FAILED"}, err
	}
	// Idempotent no-op if already compacted to this exact boundary.
	if s.manifest.BaseIndex == cand.Ticket.Snapshot.Index && s.manifest.BaseTerm == cand.Ticket.Snapshot.Term {
		return CompactResult{
			Status:  "NOTHING_ELIGIBLE",
			OldGen:  s.manifest.SelectedGeneration,
			NewGen:  s.manifest.SelectedGeneration,
			OldBase: s.manifest.BaseIndex,
			NewBase: s.manifest.BaseIndex,
		}, nil
	}
	if s.mutationRev != cand.Ticket.MutationRev ||
		s.manifest.SelectedGeneration != cand.Ticket.LogGen ||
		s.manifest.BaseIndex != cand.Ticket.Base.Index ||
		s.manifest.BaseTerm != cand.Ticket.Base.Term ||
		s.manifest.Snapshot != cand.Ticket.Snapshot {
		return CompactResult{Status: "STALE"}, ErrStaleGeneration
	}
	if cand.Ticket.Snapshot.Index > confirmedApplied {
		return CompactResult{Status: "STALE"}, ErrNoEligibleSnapshot
	}
	gotTerm, ok := TermAt(s.manifest.BaseIndex, s.manifest.BaseTerm, s.entries, cand.Ticket.Snapshot.Index)
	if !ok || gotTerm != cand.Ticket.Snapshot.Term {
		return CompactResult{Status: "FAILED"}, ErrCorruptSelected
	}

	// Build exact retained suffix in memory before manifest rename.
	suffix := make([]wire.LogEntry, 0, cand.Ticket.SuffixCount)
	var newRetainedB int64
	for _, e := range s.entries {
		if e.Index > cand.Ticket.Snapshot.Index {
			suffix = append(suffix, e)
			newRetainedB += int64(len(e.Payload))
		}
	}
	newMan := Manifest{
		Version:            ManifestV2Version,
		IdentityDigest:     s.identityDigest,
		SelectedGeneration: cand.NewGen,
		BaseIndex:          cand.Ticket.Snapshot.Index,
		BaseTerm:           cand.Ticket.Snapshot.Term,
		Snapshot:           cand.Ticket.Snapshot,
	}
	rawMan, err := encodeManifestForState(newMan)
	if err != nil {
		return CompactResult{Status: "FAILED"}, err
	}
	tmpManPath, err := s.nextTempPathLocked(ManifestFileName)
	if err != nil {
		return CompactResult{Status: "AMBIGUOUS"}, s.poisonLocked(err)
	}
	manF, err := s.fs.OpenFile(tmpManPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return CompactResult{Status: "AMBIGUOUS"}, s.poisonLocked(err)
	}
	if _, err := fsutil.WriteAll(manF, rawMan); err != nil {
		_ = manF.Close()
		return CompactResult{Status: "AMBIGUOUS"}, s.poisonLocked(err)
	}
	if err := manF.Sync(); err != nil {
		_ = manF.Close()
		return CompactResult{Status: "AMBIGUOUS"}, s.poisonLocked(err)
	}
	if err := manF.Close(); err != nil {
		return CompactResult{Status: "AMBIGUOUS"}, s.poisonLocked(err)
	}
	if hook != nil {
		hook("before_manifest_rename")
	}
	if err := s.fs.RenameReplace(tmpManPath, filepath.Join(s.dir, ManifestFileName)); err != nil {
		return CompactResult{Status: "AMBIGUOUS"}, s.poisonLocked(err)
	}
	if hook != nil {
		hook("after_manifest_rename_before_syncdir")
	}
	if err := s.fs.SyncDir(s.dir); err != nil {
		return CompactResult{Status: "AMBIGUOUS"}, s.poisonLocked(err)
	}
	if hook != nil {
		hook("after_syncdir_before_publish")
	}

	activeF, err := s.fs.OpenFile(cand.NewPath, os.O_RDWR, 0o600)
	if err != nil {
		return CompactResult{Status: "AMBIGUOUS"}, s.poisonLocked(err)
	}
	if _, err := activeF.Seek(cand.TotalBytes, io.SeekStart); err != nil {
		_ = activeF.Close()
		return CompactResult{Status: "AMBIGUOUS"}, s.poisonLocked(err)
	}

	oldGen := s.manifest.SelectedGeneration
	oldBase := s.manifest.BaseIndex
	oldF := s.logFile
	s.logFile = activeF
	s.manifest = newMan
	s.logHeader = LogHeader{
		Version:        FormatVersion,
		IdentityDigest: s.identityDigest,
		Generation:     cand.NewGen,
		BaseIndex:      newMan.BaseIndex,
		BaseTerm:       newMan.BaseTerm,
	}
	s.appendOffset = cand.TotalBytes
	s.entries = cloneLogEntries(suffix)
	s.retainedB = newRetainedB
	s.mutationRev++
	delete(s.reservedLogs, cand.NewGen)
	s.reclaimPending = true
	if oldF != nil {
		_ = oldF.Close()
	}

	return CompactResult{
		Status:             "SELECTED",
		OldGen:             oldGen,
		NewGen:             cand.NewGen,
		OldBase:            oldBase,
		NewBase:            newMan.BaseIndex,
		NewBaseTerm:        newMan.BaseTerm,
		RetainedEntries:    len(suffix),
		CandidateBytes:     cand.TotalBytes,
		ReclamationPending: true,
	}, nil
}

// ReclaimRetiredGenerations safely removes only canonical unselected, unreserved, unpinned
// log and snapshot generation files (plus leftover tool temp files) inside the exclusively
// locked node directory. Symlinks, subdirectories, LOCK, hardstate, identity, manifest,
// app-semantics marker, and unknown filenames are never touched.
func (s *Store) ReclaimRetiredGenerations() (ReclaimResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var res ReclaimResult
	if err := s.checkUsableLocked(); err != nil {
		res.CleanupError = err.Error()
		return res, err
	}
	names, err := s.fs.ReadDirNames(s.dir)
	if err != nil {
		res.CleanupError = err.Error()
		s.lastCleanupErr = res.CleanupError
		return res, err
	}
	sort.Strings(names)

	var removedAny bool
	var skippedPinned int
	for _, n := range names {
		if n == LockFileName || n == IdentityFileName || n == HardStateFileName || n == ManifestFileName || n == AppSemanticsFileName {
			continue
		}
		full := filepath.Join(s.dir, n)
		info, lerr := s.fs.Lstat(full)
		if lerr != nil {
			continue
		}
		// Never follow symlinks or recurse into subdirectories.
		if !info.Mode().IsRegular() {
			continue
		}

		if g, ok := ParseLogFileName(n); ok {
			if g == s.manifest.SelectedGeneration || s.reservedLogs[g] {
				continue
			}
			if s.logPins[g] > 0 {
				skippedPinned++
				continue
			}
			if rerr := s.fs.Remove(full); rerr != nil {
				res.CleanupError = rerr.Error()
				s.lastCleanupErr = res.CleanupError
				continue
			}
			sz := uint64(info.Size())
			res.RemovedLogGens = append(res.RemovedLogGens, g)
			res.ReclaimedBytes += sz
			s.reclaimedBytes += sz
			s.reclaimedFiles++
			removedAny = true
			continue
		}
		if sg, ok := ParseSnapshotFileName(n); ok {
			if s.manifest.Snapshot.HasSnapshot() && sg == s.manifest.Snapshot.Generation {
				continue
			}
			if s.reservedSnaps[sg] {
				continue
			}
			if s.snapPins[sg] > 0 {
				skippedPinned++
				continue
			}
			if rerr := s.fs.Remove(full); rerr != nil {
				res.CleanupError = rerr.Error()
				s.lastCleanupErr = res.CleanupError
				continue
			}
			sz := uint64(info.Size())
			res.RemovedSnapGens = append(res.RemovedSnapGens, sg)
			res.ReclaimedBytes += sz
			s.reclaimedBytes += sz
			s.reclaimedFiles++
			removedAny = true
			continue
		}
		if strings.Contains(n, ".tmp") && (strings.HasPrefix(n, "raft-log-") || strings.HasPrefix(n, "raft-manifest.bin") || strings.HasPrefix(n, "raft-snapshot-")) {
			// Skip active staging files owned by StagingManager; only clean clearly stale tool temp siblings on startup/idle.
			if strings.HasPrefix(n, "raft-snapshot-stage-") {
				continue
			}
			if rerr := s.fs.Remove(full); rerr != nil {
				res.CleanupError = rerr.Error()
				s.lastCleanupErr = res.CleanupError
				continue
			}
			sz := uint64(info.Size())
			res.RemovedTemps++
			res.ReclaimedBytes += sz
			s.reclaimedBytes += sz
			s.reclaimedFiles++
			removedAny = true
		}
	}

	if removedAny {
		if serr := s.fs.SyncDir(s.dir); serr != nil {
			res.CleanupError = serr.Error()
			s.lastCleanupErr = res.CleanupError
			return res, serr
		}
	}
	res.SkippedPinned = skippedPinned
	s.reclaimPending = skippedPinned > 0 || res.CleanupError != ""
	if res.CleanupError == "" {
		s.lastCleanupErr = ""
	}
	if res.CleanupError != "" {
		return res, errors.New(res.CleanupError)
	}
	return res, nil
}

// GetStorageMetrics independently stats the owned directory and reports exact apparent sizes.
func (s *Store) GetStorageMetrics() StorageMetrics {
	s.mu.Lock()
	defer s.mu.Unlock()
	m := StorageMetrics{
		BaseIndex:             s.manifest.BaseIndex,
		BaseTerm:              s.manifest.BaseTerm,
		SnapshotIndex:         s.manifest.Snapshot.Index,
		SnapshotTerm:          s.manifest.Snapshot.Term,
		SnapshotGeneration:    s.manifest.Snapshot.Generation,
		SelectedLogGeneration: s.manifest.SelectedGeneration,
		RetainedEntries:       uint64(len(s.entries)),
		RetainedRecordBytes:   s.retainedB,
		PinnedLogs:            len(s.logPins),
		PinnedSnaps:           len(s.snapPins),
		ReclaimedBytesTotal:   s.reclaimedBytes,
		ReclaimedFilesTotal:   s.reclaimedFiles,
		ReclamationPending:    s.reclaimPending,
		LastCleanupError:      s.lastCleanupErr,
	}
	names, err := s.fs.ReadDirNames(s.dir)
	if err != nil {
		return m
	}
	for _, n := range names {
		info, lerr := s.fs.Lstat(filepath.Join(s.dir, n))
		if lerr != nil || !info.Mode().IsRegular() {
			continue
		}
		sz := info.Size()
		m.TotalDirBytes += sz
		if g, ok := ParseLogFileName(n); ok {
			if g == s.manifest.SelectedGeneration {
				m.ActiveLogBytes += sz
			} else {
				m.RetiredLogBytes += sz
			}
			continue
		}
		if sg, ok := ParseSnapshotFileName(n); ok {
			if s.manifest.Snapshot.HasSnapshot() && sg == s.manifest.Snapshot.Generation {
				m.SelectedSnapshotBytes += sz
			} else {
				m.RetiredSnapshotBytes += sz
			}
			continue
		}
		if strings.Contains(n, ".tmp") {
			m.StagingBytes += sz
		}
	}
	return m
}

// MutationRev exposes the store's monotonic in-memory mutation revision for testing/diagnostics.
func (s *Store) MutationRev() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mutationRev
}
