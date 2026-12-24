package raftstore

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"

	"veritydb/internal/fsutil"
	"veritydb/internal/model"
	"veritydb/internal/transport/wire"
)

const (
	// ManifestV2Magic identifies the 136-byte Phase 10 atomic log + snapshot selection manifest.
	ManifestV2Magic = "VDBRMF02"
	// ManifestV2Version identifies manifest schema version 2.
	ManifestV2Version uint16 = 2
	// ManifestV2Size is the exact fixed byte length of VDBRMF02.
	ManifestV2Size = 136

	// SnapshotFilePrefix and SnapshotFileSuffix define immutable snapshot generation filenames.
	SnapshotFilePrefix = "raft-snapshot-"
	SnapshotFileSuffix = ".bin"
)

// SnapshotFileName returns the fixed canonical 20-digit snapshot generation filename.
func SnapshotFileName(generation uint64) string {
	return fmt.Sprintf("%s%020d%s", SnapshotFilePrefix, generation, SnapshotFileSuffix)
}

// ParseSnapshotFileName parses a canonical 20-digit decimal snapshot generation filename.
func ParseSnapshotFileName(name string) (uint64, bool) {
	if len(name) != len(SnapshotFilePrefix)+20+len(SnapshotFileSuffix) {
		return 0, false
	}
	if name[:len(SnapshotFilePrefix)] != SnapshotFilePrefix || name[len(name)-len(SnapshotFileSuffix):] != SnapshotFileSuffix {
		return 0, false
	}
	digits := name[len(SnapshotFilePrefix) : len(name)-len(SnapshotFileSuffix)]
	var gen uint64
	for i := 0; i < len(digits); i++ {
		c := digits[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if gen > (math.MaxUint64-d)/10 {
			return 0, false
		}
		gen = gen*10 + d
	}
	if gen == 0 {
		return 0, false
	}
	return gen, true
}

// SnapshotMeta identifies the durably selected recovery snapshot referenced by VDBRMF02.
type SnapshotMeta struct {
	Generation uint64   `json:"generation"`
	Index      uint64   `json:"index"`
	Term       uint64   `json:"term"`
	Length     uint64   `json:"length"`
	SHA256     [32]byte `json:"sha256"`
}

// HasSnapshot reports whether a positive recovery snapshot is selected.
func (s SnapshotMeta) HasSnapshot() bool { return s.Generation > 0 }

// EncodeManifestV2 encodes a 136-byte big-endian VDBRMF02 manifest.
func EncodeManifestV2(m Manifest) ([]byte, error) {
	if isZero(m.IdentityDigest[:]) {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "manifest.identity_digest",
			"manifest identity digest must be non-zero")
	}
	if m.SelectedGeneration == 0 {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "manifest.generation",
			"manifest selected_generation must be >= 1")
	}
	if (m.BaseIndex == 0) != (m.BaseTerm == 0) {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "manifest.base",
			"manifest base_index and base_term must both be zero or both nonzero")
	}
	if m.Snapshot.Generation == 0 {
		if m.Snapshot.Index != 0 || m.Snapshot.Term != 0 || m.Snapshot.Length != 0 || !isZero(m.Snapshot.SHA256[:]) {
			return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "manifest.snapshot",
				"absent snapshot requires all snapshot metadata fields to be zero")
		}
		if m.BaseIndex != 0 || m.BaseTerm != 0 {
			return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "manifest.base",
				"nonzero log base requires a selected recovery snapshot")
		}
	} else {
		if m.Snapshot.Index == 0 || m.Snapshot.Term == 0 || m.Snapshot.Length == 0 {
			return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "manifest.snapshot",
				"selected snapshot requires positive index, term, and length")
		}
		if m.BaseIndex > m.Snapshot.Index {
			return nil, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "manifest.base",
				"log base %d exceeds snapshot index %d", m.BaseIndex, m.Snapshot.Index)
		}
		if m.BaseIndex == m.Snapshot.Index && m.BaseTerm != m.Snapshot.Term {
			return nil, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "manifest.base_term",
				"log base term %d != snapshot term %d at equal boundary %d", m.BaseTerm, m.Snapshot.Term, m.BaseIndex)
		}
	}

	buf := make([]byte, ManifestV2Size)
	copy(buf[0:8], ManifestV2Magic)
	binary.BigEndian.PutUint16(buf[8:10], ManifestV2Version)
	// bytes 10..11 reserved zero
	copy(buf[12:44], m.IdentityDigest[:])
	binary.BigEndian.PutUint64(buf[44:52], m.SelectedGeneration)
	binary.BigEndian.PutUint64(buf[52:60], m.BaseIndex)
	binary.BigEndian.PutUint64(buf[60:68], m.BaseTerm)
	binary.BigEndian.PutUint64(buf[68:76], m.Snapshot.Generation)
	binary.BigEndian.PutUint64(buf[76:84], m.Snapshot.Index)
	binary.BigEndian.PutUint64(buf[84:92], m.Snapshot.Term)
	binary.BigEndian.PutUint64(buf[92:100], m.Snapshot.Length)
	copy(buf[100:132], m.Snapshot.SHA256[:])
	binary.BigEndian.PutUint32(buf[132:136], crc32c(buf[0:132]))
	return buf, nil
}

// DecodeManifestAny validates either a legacy 72-byte VDBRMF01 manifest or a 136-byte VDBRMF02 manifest.
func DecodeManifestAny(raw []byte, expectedIdentityDigest [32]byte) (Manifest, error) {
	if len(raw) == ManifestSize && string(raw[0:8]) == ManifestMagic {
		return DecodeManifest(raw, expectedIdentityDigest)
	}
	if len(raw) != ManifestV2Size {
		return Manifest{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "manifest.len",
			"manifest size %d matches neither VDBRMF01 (%d) nor VDBRMF02 (%d)", len(raw), ManifestSize, ManifestV2Size)
	}
	if string(raw[0:8]) != ManifestV2Magic {
		return Manifest{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "manifest.magic",
			"invalid manifest magic")
	}
	wantCRC := binary.BigEndian.Uint32(raw[132:136])
	if gotCRC := crc32c(raw[0:132]); gotCRC != wantCRC {
		return Manifest{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "manifest.crc",
			"VDBRMF02 CRC32C mismatch: got %#08x want %#08x", gotCRC, wantCRC)
	}
	ver := binary.BigEndian.Uint16(raw[8:10])
	if ver != ManifestV2Version {
		return Manifest{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "manifest.version",
			"unsupported VDBRMF02 version %d", ver)
	}
	if !isZero(raw[10:12]) {
		return Manifest{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "manifest.reserved",
			"non-zero reserved bytes in VDBRMF02 manifest")
	}
	var m Manifest
	m.Version = ver
	copy(m.IdentityDigest[:], raw[12:44])
	if m.IdentityDigest != expectedIdentityDigest {
		return Manifest{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "manifest.identity_digest",
			"VDBRMF02 identity digest mismatches local identity.bin")
	}
	m.SelectedGeneration = binary.BigEndian.Uint64(raw[44:52])
	m.BaseIndex = binary.BigEndian.Uint64(raw[52:60])
	m.BaseTerm = binary.BigEndian.Uint64(raw[60:68])
	m.Snapshot = SnapshotMeta{
		Generation: binary.BigEndian.Uint64(raw[68:76]),
		Index:      binary.BigEndian.Uint64(raw[76:84]),
		Term:       binary.BigEndian.Uint64(raw[84:92]),
		Length:     binary.BigEndian.Uint64(raw[92:100]),
	}
	copy(m.Snapshot.SHA256[:], raw[100:132])

	if m.SelectedGeneration == 0 {
		return Manifest{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "manifest.generation",
			"VDBRMF02 selected_generation must be positive")
	}
	if (m.BaseIndex == 0) != (m.BaseTerm == 0) {
		return Manifest{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "manifest.base",
			"VDBRMF02 base_index/base_term pair inconsistent")
	}
	if m.Snapshot.Generation == 0 {
		if m.Snapshot.Index != 0 || m.Snapshot.Term != 0 || m.Snapshot.Length != 0 || !isZero(m.Snapshot.SHA256[:]) || m.BaseIndex != 0 {
			return Manifest{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "manifest.snapshot",
				"VDBRMF02 absent snapshot carries non-zero fields or nonzero log base")
		}
	} else {
		if m.Snapshot.Index == 0 || m.Snapshot.Term == 0 || m.Snapshot.Length == 0 {
			return Manifest{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "manifest.snapshot",
				"VDBRMF02 selected snapshot missing positive index/term/length")
		}
		if m.BaseIndex > m.Snapshot.Index {
			return Manifest{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "manifest.base",
				"VDBRMF02 log base exceeds snapshot index")
		}
		if m.BaseIndex == m.Snapshot.Index && m.BaseTerm != m.Snapshot.Term {
			return Manifest{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "manifest.base_term",
				"VDBRMF02 log base term mismatches snapshot term at equal boundary")
		}
	}
	return m, nil
}

func encodeManifestForState(m Manifest) ([]byte, error) {
	if m.Version == ManifestV2Version || m.Snapshot.HasSnapshot() || m.BaseIndex > 0 {
		m.Version = ManifestV2Version
		return EncodeManifestV2(m)
	}
	return EncodeManifest(m)
}

func verifySnapshotFileBytes(fsys fsutil.FS, path string, meta SnapshotMeta) error {
	f, err := fsys.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return model.WrapError(model.ErrCorruption, model.CategoryCorruption, "snapshot.selected",
			"failed opening selected snapshot file", err)
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return model.WrapError(model.ErrIO, model.CategoryStorage, "snapshot.stat", "failed stating selected snapshot file", err)
	}
	if uint64(info.Size()) != meta.Length {
		return model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "snapshot.size",
			"selected snapshot size %d != manifest length %d", info.Size(), meta.Length)
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(f, int64(meta.Length)+1))
	if err != nil {
		return model.WrapError(model.ErrIO, model.CategoryStorage, "snapshot.read", "failed reading selected snapshot file", err)
	}
	if uint64(n) != meta.Length {
		return model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "snapshot.size",
			"selected snapshot read %d != manifest length %d", n, meta.Length)
	}
	var got [32]byte
	copy(got[:], h.Sum(nil))
	if got != meta.SHA256 {
		return model.NewError(model.ErrCorruption, model.CategoryCorruption, "snapshot.digest",
			"selected snapshot SHA-256 mismatches VDBRMF02 manifest")
	}
	return nil
}

// SelectedSnapshot returns the currently selected snapshot metadata (Generation==0 when absent).
func (s *Store) SelectedSnapshot() SnapshotMeta {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.manifest.Snapshot
}

// Dir returns the owned directory path for snapshot staging/promotion inside the store boundary.
func (s *Store) Dir() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.dir
}

// OpenSelectedSnapshot opens the currently selected immutable snapshot file read-only.
func (s *Store) OpenSelectedSnapshot() (io.ReadCloser, SnapshotMeta, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return nil, SnapshotMeta{}, err
	}
	if !s.manifest.Snapshot.HasSnapshot() {
		return nil, SnapshotMeta{}, model.NewError(model.ErrNotFound, model.CategoryStorage, "snapshot", "no snapshot selected")
	}
	path := filepath.Join(s.dir, SnapshotFileName(s.manifest.Snapshot.Generation))
	f, err := s.fs.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return nil, SnapshotMeta{}, err
	}
	return f, s.manifest.Snapshot, nil
}

// SnapshotFilePath returns the full path of snapshot generation gen inside the store directory.
func (s *Store) SnapshotFilePath(gen uint64) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return filepath.Join(s.dir, SnapshotFileName(gen))
}

// NextSnapshotGeneration allocates a fresh unused snapshot generation number and returns its final path.
func (s *Store) NextSnapshotGeneration() (uint64, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return 0, "", err
	}
	if s.maxSeenSnapGen == math.MaxUint64 {
		return 0, "", model.NewError(model.ErrLimitExceeded, model.CategoryStorage, "snapshot.generation",
			"snapshot generation counter exhausted")
	}
	s.maxSeenSnapGen++
	gen := s.maxSeenSnapGen
	if s.reservedSnaps != nil {
		s.reservedSnaps[gen] = true
	}
	return gen, filepath.Join(s.dir, SnapshotFileName(gen)), nil
}

// WriteAndPromoteSnapshotFile writes raw bytes from srcFn into an exclusive temp file,
// syncs, closes, verifies size/digest, atomically renames to raft-snapshot-<gen>.bin, and syncs dir.
// It does NOT update raft-manifest.bin.
func (s *Store) WriteAndPromoteSnapshotFile(srcFn func(w io.Writer) error, expectedLen uint64, expectedSHA [32]byte) (SnapshotMeta, error) {
	s.mu.Lock()
	if err := s.checkUsableLocked(); err != nil {
		s.mu.Unlock()
		return SnapshotMeta{}, err
	}
	if s.maxSeenSnapGen == math.MaxUint64 {
		s.mu.Unlock()
		return SnapshotMeta{}, model.NewError(model.ErrLimitExceeded, model.CategoryStorage, "snapshot.generation",
			"snapshot generation counter exhausted")
	}
	gen := s.maxSeenSnapGen + 1
	s.maxSeenSnapGen = gen
	finalName := SnapshotFileName(gen)
	finalPath := filepath.Join(s.dir, finalName)
	tmpPath, err := s.nextTempPathLocked(finalName)
	fsys := s.fs
	dir := s.dir
	s.mu.Unlock()
	if err != nil {
		return SnapshotMeta{}, err
	}

	f, err := fsys.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return SnapshotMeta{}, err
	}
	if err := srcFn(f); err != nil {
		_ = f.Close()
		_ = fsys.Remove(tmpPath)
		return SnapshotMeta{}, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = fsys.Remove(tmpPath)
		return SnapshotMeta{}, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "snapshot.sync", "failed syncing snapshot temp file", err)
	}
	if err := f.Close(); err != nil {
		_ = fsys.Remove(tmpPath)
		return SnapshotMeta{}, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "snapshot.close", "failed closing snapshot temp file", err)
	}
	meta := SnapshotMeta{
		Generation: gen,
		Length:     expectedLen,
		SHA256:     expectedSHA,
	}
	if err := verifySnapshotFileBytes(fsys, tmpPath, meta); err != nil {
		_ = fsys.Remove(tmpPath)
		return SnapshotMeta{}, err
	}
	if err := fsys.RenameNoReplace(tmpPath, finalPath); err != nil {
		return SnapshotMeta{}, err
	}
	if err := fsys.SyncDir(dir); err != nil {
		return SnapshotMeta{}, err
	}
	return meta, nil
}

// SelectLocalCheckpoint atomically updates raft-manifest.bin to VDBRMF02 selecting an already-promoted
// immutable snapshot file at (index, term) WITHOUT changing selected_log_generation, BaseIndex, or BaseTerm,
// and WITHOUT deleting any retained log records (ADR-059).
func (s *Store) SelectLocalCheckpoint(meta SnapshotMeta) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return err
	}
	if !meta.HasSnapshot() || meta.Index == 0 || meta.Term == 0 || meta.Length == 0 {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "snapshot.meta",
			"local checkpoint selection requires positive generation, index, term, and length")
	}
	if meta.Index < s.manifest.BaseIndex {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "snapshot.index",
			"checkpoint index %d < log base %d", meta.Index, s.manifest.BaseIndex)
	}
	if s.manifest.Snapshot.HasSnapshot() && meta.Index <= s.manifest.Snapshot.Index {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryConsistency, "snapshot.backward",
			"refusing backward/equal local checkpoint %d <= selected %d", meta.Index, s.manifest.Snapshot.Index)
	}
	gotTerm, ok := TermAt(s.manifest.BaseIndex, s.manifest.BaseTerm, s.entries, meta.Index)
	if !ok || gotTerm != meta.Term {
		return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryConsistency, "snapshot.term",
			"local log term at %d (%d, ok=%v) mismatches checkpoint term %d", meta.Index, gotTerm, ok, meta.Term)
	}
	if meta.Term > s.hardState.CurrentTerm {
		return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryConsistency, "snapshot.term",
			"checkpoint term %d exceeds durable current_term %d", meta.Term, s.hardState.CurrentTerm)
	}
	if err := verifySnapshotFileBytes(s.fs, filepath.Join(s.dir, SnapshotFileName(meta.Generation)), meta); err != nil {
		return err
	}

	newMan := s.manifest
	newMan.Version = ManifestV2Version
	newMan.Snapshot = meta
	if err := s.writeManifestAtomicLocked(newMan); err != nil {
		return err
	}
	s.manifest = newMan
	s.mutationRev++
	return nil
}

// InstallSnapshotPair builds a new compatible VDBRLG01 log generation at base (snap.Index, snap.Term)
// retaining compatible suffix entries [snap.Index+1 .. last] when local term(snap.Index) == snap.Term,
// discards only an incompatible uncommitted suffix logically (leaving all old physical files intact!),
// and atomically selects both the promoted snapshot file and new log generation via a single VDBRMF02 rename.
// Hard state (current_term, voted_for) is strictly preserved untouched.
func (s *Store) InstallSnapshotPair(snap SnapshotMeta, knownCommit uint64, beforeManifestRename func()) (retainedSuffix int, discardedSuffix int, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return 0, 0, err
	}
	if !snap.HasSnapshot() || snap.Index == 0 || snap.Term == 0 || snap.Length == 0 {
		return 0, 0, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "install.snapshot",
			"install requires positive snapshot generation, index, term, and length")
	}
	if snap.Index < s.manifest.BaseIndex {
		return 0, 0, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryConsistency, "install.base_regression",
			"refusing install snapshot %d below current log base %d", snap.Index, s.manifest.BaseIndex)
	}
	if snap.Index < knownCommit {
		return 0, 0, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryConsistency, "install.commit",
			"refusing install snapshot %d below known commit %d", snap.Index, knownCommit)
	}
	if snap.Term > s.hardState.CurrentTerm {
		return 0, 0, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryConsistency, "install.term",
			"snapshot term %d exceeds durable current_term %d", snap.Term, s.hardState.CurrentTerm)
	}
	if err := verifySnapshotFileBytes(s.fs, filepath.Join(s.dir, SnapshotFileName(snap.Generation)), snap); err != nil {
		return 0, 0, err
	}

	// Suffix preservation vs logical replacement decision (FTTDB-P10-01 §6.1).
	var suffix []wire.LogEntry
	localTerm, hasLocal := TermAt(s.manifest.BaseIndex, s.manifest.BaseTerm, s.entries, snap.Index)
	if hasLocal {
		if localTerm == snap.Term {
			// Retain contiguous local suffix strictly after snap.Index.
			for _, e := range s.entries {
				if e.Index > snap.Index {
					suffix = append(suffix, e)
				}
			}
			retainedSuffix = len(suffix)
		} else {
			if snap.Index <= knownCommit {
				return 0, 0, s.poisonLocked(model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "install.contradiction",
					"committed entry at %d has local term %d != snapshot term %d", snap.Index, localTerm, snap.Term))
			}
			for _, e := range s.entries {
				if e.Index > snap.Index {
					discardedSuffix++
				}
			}
		}
	}

	if s.maxSeenGen == math.MaxUint64 {
		return 0, 0, model.NewError(model.ErrLimitExceeded, model.CategoryStorage, "log.generation",
			"generation counter exhausted")
	}
	newGen := s.maxSeenGen + 1
	s.maxSeenGen = newGen

	newHdr := LogHeader{
		Version:        FormatVersion,
		IdentityDigest: s.identityDigest,
		Generation:     newGen,
		BaseIndex:      snap.Index,
		BaseTerm:       snap.Term,
	}
	hdrBytes, err := EncodeLogHeader(newHdr)
	if err != nil {
		return 0, 0, err
	}

	var newRetainedB int64
	finalLogName := LogFileName(newGen)
	finalLogPath := filepath.Join(s.dir, finalLogName)
	tmpLogPath, err := s.nextTempPathLocked(finalLogName)
	if err != nil {
		return 0, 0, s.poisonLocked(err)
	}
	logF, err := s.fs.OpenFile(tmpLogPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return 0, 0, s.poisonLocked(err)
	}
	writtenLen := int64(len(hdrBytes))
	if _, err := fsutil.WriteAll(logF, hdrBytes); err != nil {
		_ = logF.Close()
		return 0, 0, s.poisonLocked(err)
	}
	for _, e := range suffix {
		rec, rerr := EncodeLogRecord(e, s.cfg.Limits, s.hardState.CurrentTerm)
		if rerr != nil {
			_ = logF.Close()
			return 0, 0, s.poisonLocked(rerr)
		}
		if _, werr := fsutil.WriteAll(logF, rec); werr != nil {
			_ = logF.Close()
			return 0, 0, s.poisonLocked(werr)
		}
		writtenLen += int64(len(rec))
		newRetainedB += int64(len(e.Payload))
	}
	if err := logF.Sync(); err != nil {
		_ = logF.Close()
		return 0, 0, s.poisonLocked(model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "install.log_sync", "failed syncing new log generation", err))
	}
	if err := logF.Close(); err != nil {
		return 0, 0, s.poisonLocked(model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "install.log_close", "failed closing new log generation", err))
	}
	if err := s.fs.RenameNoReplace(tmpLogPath, finalLogPath); err != nil {
		return 0, 0, s.poisonLocked(err)
	}
	// Directory entry for both snapshot and replacement log MUST be durable before VDBRMF02 rename!
	if err := s.fs.SyncDir(s.dir); err != nil {
		return 0, 0, s.poisonLocked(err)
	}

	if beforeManifestRename != nil {
		beforeManifestRename()
	}

	newMan := Manifest{
		Version:            ManifestV2Version,
		IdentityDigest:     s.identityDigest,
		SelectedGeneration: newGen,
		BaseIndex:          snap.Index,
		BaseTerm:           snap.Term,
		Snapshot:           snap,
	}
	if err := s.writeManifestAtomicLocked(newMan); err != nil {
		return 0, 0, err
	}

	activeF, err := s.fs.OpenFile(finalLogPath, os.O_RDWR, 0o600)
	if err != nil {
		return 0, 0, s.poisonLocked(err)
	}
	if _, err := activeF.Seek(writtenLen, io.SeekStart); err != nil {
		_ = activeF.Close()
		return 0, 0, s.poisonLocked(model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "install.seek", "failed seeking new log generation", err))
	}

	oldF := s.logFile
	s.logFile = activeF
	s.manifest = newMan
	s.logHeader = newHdr
	s.appendOffset = writtenLen
	s.entries = cloneLogEntries(suffix)
	s.retainedB = newRetainedB
	s.mutationRev++
	if oldF != nil {
		_ = oldF.Close()
	}
	return retainedSuffix, discardedSuffix, nil
}

func (s *Store) writeManifestAtomicLocked(newMan Manifest) error {
	raw, err := encodeManifestForState(newMan)
	if err != nil {
		return s.poisonLocked(err)
	}
	tmpManPath, err := s.nextTempPathLocked(ManifestFileName)
	if err != nil {
		return s.poisonLocked(err)
	}
	manF, err := s.fs.OpenFile(tmpManPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return s.poisonLocked(err)
	}
	if _, err := fsutil.WriteAll(manF, raw); err != nil {
		_ = manF.Close()
		return s.poisonLocked(err)
	}
	if err := manF.Sync(); err != nil {
		_ = manF.Close()
		return s.poisonLocked(model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "manifest.sync", "failed syncing replacement manifest", err))
	}
	if err := manF.Close(); err != nil {
		return s.poisonLocked(model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "manifest.close", "failed closing replacement manifest", err))
	}
	if err := s.fs.RenameReplace(tmpManPath, filepath.Join(s.dir, ManifestFileName)); err != nil {
		return s.poisonLocked(err)
	}
	if err := s.fs.SyncDir(s.dir); err != nil {
		return s.poisonLocked(err)
	}
	return nil
}
