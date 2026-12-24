package raftstore

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"

	"veritydb/internal/config"
	"veritydb/internal/fsutil"
	"veritydb/internal/model"
	"veritydb/internal/transport/wire"
)

const (
	DefaultMaxRetainedEntries = 131072
	DefaultMaxRetainedBytes   = int64(256) << 20
)

// Options configures optional filesystem and retention caps for Store.
type Options struct {
	FS                   fsutil.FS
	MaxRetainedEntries   int
	MaxRetainedBytes     int64
	EnableStartupCleanup bool
}

func (o Options) normalized() (fsutil.FS, int, int64) {
	fsys := o.FS
	if fsys == nil {
		fsys = fsutil.OSFS{}
	}
	maxEnt := o.MaxRetainedEntries
	if maxEnt <= 0 {
		maxEnt = DefaultMaxRetainedEntries
	}
	maxB := o.MaxRetainedBytes
	if maxB <= 0 {
		maxB = DefaultMaxRetainedBytes
	}
	return fsys, maxEnt, maxB
}

// RecoveryReport summarizes Open inspection, orphan files, and optional incomplete tail repair.
type RecoveryReport struct {
	ClusterID            string     `json:"cluster_id"`
	NodeID               string     `json:"node_id"`
	SelectedGeneration   uint64     `json:"selected_generation"`
	CurrentTerm          uint64     `json:"current_term"`
	VotedFor             string     `json:"voted_for,omitempty"`
	BaseIndex            uint64     `json:"base_index"`
	BaseTerm             uint64     `json:"base_term"`
	LastLogIndex         uint64     `json:"last_log_index"`
	LastLogTerm          uint64     `json:"last_log_term"`
	ScanStatus           ScanStatus `json:"scan_status"`
	TruncatedTailBytes   int64      `json:"truncated_tail_bytes"`
	OrphanGenerations    []uint64   `json:"orphan_generations,omitempty"`
	LeftoverTempFileSeen bool       `json:"leftover_temp_file_seen"`
	SnapshotGeneration   uint64     `json:"snapshot_generation,omitempty"`
	SnapshotIndex        uint64     `json:"snapshot_index,omitempty"`
	SnapshotTerm         uint64     `json:"snapshot_term,omitempty"`
	SnapshotLength       uint64     `json:"snapshot_length,omitempty"`
	SnapshotSHA256Hex    string     `json:"snapshot_sha256_hex,omitempty"`
	OrphanSnapshots      []uint64   `json:"orphan_snapshots,omitempty"`
}

// VerificationReport summarizes non-mutating Verify checks on a consensus directory.
type VerificationReport struct {
	RecoveryReport
	IdentityDigestHex string `json:"identity_digest_hex"`
	VoterSetDigestHex string `json:"voter_set_digest_hex"`
	SemanticsEpoch    uint16 `json:"semantics_epoch,omitempty"`
	Valid             bool   `json:"valid"`
	Error             string `json:"error,omitempty"`
}

// Store owns the locked durable consensus state in a single directory:
// identity binding (VDBRID01), atomic hard state (VDBRHS01),
// generation-selecting manifest (VDBRMF01), and selected log (VDBRLG01).
// Store enforces single-writer discipline and becomes permanently poisoned on
// post-admission write/sync/replace failures until Close + Open.
type Store struct {
	mu             sync.Mutex
	dir            string
	fs             fsutil.FS
	lock           fsutil.LockHandle
	cfg            config.ClusterConfig
	localNodeID    string
	voters         map[string]bool
	identityDigest [32]byte
	voterDigest    [32]byte

	hardState    HardState
	manifest     Manifest
	logHeader    LogHeader
	logFile      fsutil.File
	appendOffset int64
	entries      []wire.LogEntry
	retainedB    int64

	maxSeenGen     uint64
	maxSeenSnapGen uint64
	tempSeq        uint64
	maxEntries     int
	maxBytes       int64
	mutationRev    uint64

	logPins        map[uint64]int
	snapPins       map[uint64]int
	reservedLogs   map[uint64]bool
	reservedSnaps  map[uint64]bool
	reclaimedBytes uint64
	reclaimedFiles uint64
	reclaimPending bool
	lastCleanupErr string

	healthy   bool
	closed    bool
	poisonErr error
}

// Init explicitly initializes an empty/brand-new consensus directory for (cfg, localNodeID)
// under exclusive directory ownership and returns the open ready Store.
// Refuses existing files, Phase 04 local.wal stores, symlinks, and partial initializations.
// ValidateClusterConfig verifies non-zero ClusterID, Limits, and 3 unique valid voters.
func ValidateClusterConfig(cfg config.ClusterConfig) error {
	if err := cfg.Limits.Validate(); err != nil {
		return err
	}
	_, err := ComputeVoterSetDigestFromConfig(cfg)
	return err
}

func Init(dir string, cfg config.ClusterConfig, localNodeID string, opts Options) (*Store, error) {
	cleanDir, err := fsutil.CleanValidateDir(dir)
	if err != nil {
		return nil, err
	}
	if err := ValidateClusterConfig(cfg); err != nil {
		return nil, err
	}
	if _, ok := cfg.MemberByNodeID(localNodeID); !ok {
		return nil, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "node_id",
			"local node_id %q is not in static cluster membership", localNodeID)
	}
	fsys, maxEnt, maxB := opts.normalized()

	createdDir, err := fsys.EnsureDir(cleanDir, 0o700)
	if err != nil {
		return nil, err
	}
	existing, err := fsys.ReadDirNames(cleanDir)
	if err != nil {
		return nil, err
	}
	if len(existing) > 0 {
		return nil, model.FormatCodedError(model.ErrAlreadyExists, model.CategoryStorage, "dir",
			"refusing consensus init on non-empty directory (%d existing entries; preserve for inspection)", len(existing))
	}

	lockPath := filepath.Join(cleanDir, LockFileName)
	lockHandle, err := fsys.AcquireLock(lockPath, true)
	if err != nil {
		return nil, err
	}
	releaseLock := true
	defer func() {
		if releaseLock && lockHandle != nil {
			_ = lockHandle.Close()
		}
	}()

	// Re-check directory entries under exclusive lock; allow only LOCK itself.
	underLockNames, err := fsys.ReadDirNames(cleanDir)
	if err != nil {
		return nil, err
	}
	for _, name := range underLockNames {
		if name != LockFileName {
			return nil, model.FormatCodedError(model.ErrAlreadyExists, model.CategoryStorage, "dir",
				"unexpected file %q appeared concurrently during consensus init", name)
		}
	}

	voterDigest, err := ComputeVoterSetDigestFromConfig(cfg)
	if err != nil {
		return nil, err
	}
	idBytes, idDigest, err := EncodeIdentityFile(cfg.ClusterID[:], []byte(localNodeID), voterDigest)
	if err != nil {
		return nil, err
	}

	voters := voterMap(cfg)
	hs := HardState{CurrentTerm: 0, VotePresent: false}
	hsBytes, err := EncodeHardState(idDigest, hs, voters)
	if err != nil {
		return nil, err
	}

	gen := uint64(1)
	logHdr := LogHeader{
		Version:        FormatVersion,
		IdentityDigest: idDigest,
		Generation:     gen,
		BaseIndex:      0,
		BaseTerm:       0,
	}
	logHdrBytes, err := EncodeLogHeader(logHdr)
	if err != nil {
		return nil, err
	}

	man := Manifest{
		Version:            FormatVersion,
		IdentityDigest:     idDigest,
		SelectedGeneration: gen,
		BaseIndex:          0,
		BaseTerm:           0,
	}
	manBytes, err := EncodeManifest(man)
	if err != nil {
		return nil, err
	}

	idPath := filepath.Join(cleanDir, IdentityFileName)
	hsPath := filepath.Join(cleanDir, HardStateFileName)
	logName := LogFileName(gen)
	logPath := filepath.Join(cleanDir, logName)
	manPath := filepath.Join(cleanDir, ManifestFileName)

	// Stage and install identity -> hardstate -> generation 1 log, SyncDir,
	// then publish raft-manifest.bin last so manifest never precedes its targets.
	if err := stageAndInstallNoReplace(fsys, idPath, idPath+".init.tmp", idBytes); err != nil {
		return nil, err
	}
	if err := stageAndInstallNoReplace(fsys, hsPath, hsPath+".init.tmp", hsBytes); err != nil {
		return nil, err
	}
	if err := stageAndInstallNoReplace(fsys, logPath, logPath+".init.tmp", logHdrBytes); err != nil {
		return nil, err
	}
	if err := fsys.SyncDir(cleanDir); err != nil {
		return nil, err
	}
	if err := stageAndInstallNoReplace(fsys, manPath, manPath+".init.tmp", manBytes); err != nil {
		return nil, err
	}
	if err := fsys.SyncDir(cleanDir); err != nil {
		return nil, err
	}
	if createdDir {
		if err := fsys.SyncDir(filepath.Dir(cleanDir)); err != nil {
			return nil, err
		}
	}

	logFile, err := fsys.OpenFile(logPath, os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if _, err := logFile.Seek(LogHeaderSize, io.SeekStart); err != nil {
		_ = logFile.Close()
		return nil, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "seek", "failed positioning initialized log handle", err)
	}

	releaseLock = false
	return &Store{
		dir:            cleanDir,
		fs:             fsys,
		lock:           lockHandle,
		cfg:            cfg,
		localNodeID:    localNodeID,
		voters:         voters,
		identityDigest: idDigest,
		voterDigest:    voterDigest,
		hardState:      hs,
		manifest:       man,
		logHeader:      logHdr,
		logFile:        logFile,
		appendOffset:   LogHeaderSize,
		maxSeenGen:     gen,
		maxEntries:     maxEnt,
		maxBytes:       maxB,
		logPins:        make(map[uint64]int),
		snapPins:       make(map[uint64]int),
		reservedLogs:   make(map[uint64]bool),
		reservedSnaps:  make(map[uint64]bool),
		healthy:        true,
	}, nil
}

// Open opens and validates an existing explicitly initialized consensus directory under exclusive lock.
// Normal open refuses missing directories/files, Phase 02/04 local WALs, identity mismatches, and
// nonzero manifest base indexes. Eligible trailing incomplete append bytes are truncated and synced.
func Open(dir string, cfg config.ClusterConfig, localNodeID string, opts Options) (*Store, RecoveryReport, error) {
	return openInternal(dir, cfg, localNodeID, opts, false)
}

// Verify inspects an existing consensus directory read-only under exclusive lock without truncating
// or writing files or syncing directories.
func Verify(dir string, cfg config.ClusterConfig, localNodeID string, opts Options) (VerificationReport, error) {
	st, rep, err := openInternalWithMode(dir, cfg, localNodeID, opts, true)
	ver := VerificationReport{
		RecoveryReport: rep,
	}
	if st != nil {
		ver.IdentityDigestHex = fmt.Sprintf("%x", st.identityDigest)
		ver.VoterSetDigestHex = fmt.Sprintf("%x", st.voterDigest)
		if m, found, mErr := st.InspectAppSemanticsMarker(); mErr != nil {
			_ = st.Close()
			ver.Error = mErr.Error()
			ver.Valid = false
			return ver, mErr
		} else if found {
			ver.SemanticsEpoch = m.Epoch
		}
		_ = st.Close()
	}
	if err != nil {
		ver.Error = err.Error()
		ver.Valid = false
		return ver, err
	}
	ver.Valid = true
	return ver, nil
}

func openInternal(dir string, cfg config.ClusterConfig, localNodeID string, opts Options, readOnly bool) (*Store, RecoveryReport, error) {
	return openInternalWithMode(dir, cfg, localNodeID, opts, readOnly)
}

func openInternalWithMode(dir string, cfg config.ClusterConfig, localNodeID string, opts Options, readOnly bool) (*Store, RecoveryReport, error) {
	var rep RecoveryReport
	cleanDir, err := fsutil.CleanValidateDir(dir)
	if err != nil {
		return nil, rep, err
	}
	if err := ValidateClusterConfig(cfg); err != nil {
		return nil, rep, err
	}
	if _, ok := cfg.MemberByNodeID(localNodeID); !ok {
		return nil, rep, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "node_id",
			"local node_id %q is not in static cluster membership", localNodeID)
	}
	fsys, maxEnt, maxB := opts.normalized()
	if err := fsys.OpenDirChecked(cleanDir); err != nil {
		return nil, rep, err
	}

	lockPath := filepath.Join(cleanDir, LockFileName)
	lockHandle, err := fsys.AcquireLock(lockPath, false)
	if err != nil {
		return nil, rep, err
	}
	releaseLock := true
	defer func() {
		if releaseLock && lockHandle != nil {
			_ = lockHandle.Close()
		}
	}()

	names, err := fsys.ReadDirNames(cleanDir)
	if err != nil {
		return nil, rep, err
	}
	hasLocalWAL := false
	hasIdentity := false
	hasHardState := false
	hasManifest := false
	var allLogGens []uint64
	var allSnapGens []uint64
	for _, n := range names {
		switch {
		case n == LockFileName:
		case n == "local.wal" || n == "local.wal.init" || n == "local.wal.upgrade":
			hasLocalWAL = true
		case n == IdentityFileName:
			hasIdentity = true
		case n == HardStateFileName:
			hasHardState = true
		case n == ManifestFileName:
			hasManifest = true
		case n == AppSemanticsFileName:
			// Optional Phase 08+ application semantics marker validated explicitly by server/verify.
		case strings.Contains(n, ".tmp"):
			rep.LeftoverTempFileSeen = true
		default:
			if g, ok := ParseLogFileName(n); ok {
				allLogGens = append(allLogGens, g)
			} else if sg, ok := ParseSnapshotFileName(n); ok {
				allSnapGens = append(allSnapGens, sg)
			} else {
				return nil, rep, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "dir",
					"unexpected file %q in consensus directory", n)
			}
		}
	}
	if hasLocalWAL {
		return nil, rep, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "dir",
			"directory contains Phase 02/04 local.wal and cannot be opened as a Raft consensus directory")
	}
	if !hasIdentity || !hasHardState || !hasManifest {
		return nil, rep, model.FormatCodedError(model.ErrNotFound, model.CategoryStorage, "dir",
			"consensus directory incomplete (identity=%v hardstate=%v manifest=%v)", hasIdentity, hasHardState, hasManifest)
	}

	rawIdentity, err := readWholeRegularFile(fsys, filepath.Join(cleanDir, IdentityFileName), IdentityTotalBase+2*wire.MaxIdentityBytes)
	if err != nil {
		return nil, rep, err
	}
	idRec, err := DecodeIdentityFile(rawIdentity)
	if err != nil {
		return nil, rep, err
	}
	wantVoterDigest, err := ComputeVoterSetDigestFromConfig(cfg)
	if err != nil {
		return nil, rep, err
	}
	if !bytes.Equal(idRec.ClusterBytes, cfg.ClusterID[:]) ||
		string(idRec.LocalNodeBytes) != localNodeID ||
		idRec.VoterSetDigest != wantVoterDigest {
		return nil, rep, model.NewError(model.ErrCorruption, model.CategoryCorruption, "identity",
			"consensus directory identity/voter-set mismatches configured node/cluster")
	}

	voters := voterMap(cfg)
	rawHS, err := readWholeRegularFile(fsys, filepath.Join(cleanDir, HardStateFileName), HardStateTotalBase+wire.MaxIdentityBytes)
	if err != nil {
		return nil, rep, err
	}
	hs, err := DecodeHardState(rawHS, idRec.DigestSHA256, voters)
	if err != nil {
		return nil, rep, err
	}

	rawMan, err := readWholeRegularFile(fsys, filepath.Join(cleanDir, ManifestFileName), ManifestV2Size)
	if err != nil {
		return nil, rep, err
	}
	man, err := DecodeManifestAny(rawMan, idRec.DigestSHA256)
	if err != nil {
		return nil, rep, err
	}
	if man.BaseTerm > hs.CurrentTerm {
		return nil, rep, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "manifest.base_term",
			"manifest base term %d exceeds durable current_term %d", man.BaseTerm, hs.CurrentTerm)
	}
	if man.Snapshot.HasSnapshot() && man.Snapshot.Term > hs.CurrentTerm {
		return nil, rep, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "manifest.snapshot_term",
			"manifest snapshot term %d exceeds durable current_term %d", man.Snapshot.Term, hs.CurrentTerm)
	}

	var maxSnapGen uint64 = man.Snapshot.Generation
	var orphanSnaps []uint64
	foundSelectedSnap := !man.Snapshot.HasSnapshot()
	for _, sg := range allSnapGens {
		if sg > maxSnapGen {
			maxSnapGen = sg
		}
		if man.Snapshot.HasSnapshot() && sg == man.Snapshot.Generation {
			foundSelectedSnap = true
		} else {
			orphanSnaps = append(orphanSnaps, sg)
		}
	}
	sort.Slice(orphanSnaps, func(i, j int) bool { return orphanSnaps[i] < orphanSnaps[j] })
	if !foundSelectedSnap {
		return nil, rep, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "snapshot.selected",
			"selected snapshot file %s is missing", SnapshotFileName(man.Snapshot.Generation))
	}
	if man.Snapshot.HasSnapshot() {
		snapPath := filepath.Join(cleanDir, SnapshotFileName(man.Snapshot.Generation))
		if err := verifySnapshotFileBytes(fsys, snapPath, man.Snapshot); err != nil {
			return nil, rep, err
		}
	}

	var maxGen uint64 = man.SelectedGeneration
	var orphans []uint64
	foundSelectedLog := false
	for _, g := range allLogGens {
		if g > maxGen {
			maxGen = g
		}
		if g == man.SelectedGeneration {
			foundSelectedLog = true
		} else {
			orphans = append(orphans, g)
		}
	}
	sort.Slice(orphans, func(i, j int) bool { return orphans[i] < orphans[j] })
	if !foundSelectedLog {
		return nil, rep, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "log.selected",
			"selected generation file %s is missing", LogFileName(man.SelectedGeneration))
	}

	logPath := filepath.Join(cleanDir, LogFileName(man.SelectedGeneration))
	openFlags := os.O_RDWR
	if readOnly {
		openFlags = os.O_RDONLY
	}
	logFile, err := fsys.OpenFile(logPath, openFlags, 0o600)
	if err != nil {
		return nil, rep, err
	}
	closeLog := true
	defer func() {
		if closeLog && logFile != nil {
			_ = logFile.Close()
		}
	}()

	info, err := logFile.Stat()
	if err != nil {
		return nil, rep, model.WrapError(model.ErrIO, model.CategoryStorage, "log.stat", "failed stating selected generation log", err)
	}
	totalSize := info.Size()
	if totalSize < LogHeaderSize {
		return nil, rep, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "log.header",
			"selected log shorter than 72-byte header (%d)", totalSize)
	}
	var hdrBuf [LogHeaderSize]byte
	if _, err := io.ReadFull(logFile, hdrBuf[:]); err != nil {
		return nil, rep, model.WrapError(model.ErrIO, model.CategoryStorage, "log.header", "failed reading log header", err)
	}
	logHdr, err := DecodeLogHeader(hdrBuf[:], idRec.DigestSHA256, man.SelectedGeneration, man.BaseIndex, man.BaseTerm)
	if err != nil {
		return nil, rep, err
	}

	scan := ScanLogReader(logFile, totalSize, logHdr, hs.CurrentTerm, cfg.Limits, maxEnt, maxB)
	rep.ClusterID = cfg.ClusterID.String()
	rep.NodeID = localNodeID
	rep.SelectedGeneration = man.SelectedGeneration
	rep.CurrentTerm = hs.CurrentTerm
	rep.VotedFor = hs.VotedFor
	rep.BaseIndex = man.BaseIndex
	rep.BaseTerm = man.BaseTerm
	rep.ScanStatus = scan.Status
	rep.OrphanGenerations = orphans
	rep.OrphanSnapshots = orphanSnaps
	if man.Snapshot.HasSnapshot() {
		rep.SnapshotGeneration = man.Snapshot.Generation
		rep.SnapshotIndex = man.Snapshot.Index
		rep.SnapshotTerm = man.Snapshot.Term
		rep.SnapshotLength = man.Snapshot.Length
		rep.SnapshotSHA256Hex = fmt.Sprintf("%x", man.Snapshot.SHA256)
	}

	switch scan.Status {
	case ScanCleanEOF:
		if !readOnly {
			if err := logFile.Sync(); err != nil {
				return nil, rep, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "log.sync", "failed syncing verified log on open", err)
			}
			if err := fsys.SyncDir(cleanDir); err != nil {
				return nil, rep, err
			}
		}
	case ScanIncompleteTail:
		if readOnly {
			rep.TruncatedTailBytes = scan.DiscardBytes
			return nil, rep, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "log.tail",
				"incomplete trailing bytes detected (%d bytes at offset %d): %s", scan.DiscardBytes, scan.InvalidOffset, scan.Reason)
		}
		// Verify length unchanged under lock before repairing trailing partial record.
		reStat, rerr := logFile.Stat()
		if rerr != nil || reStat.Size() != totalSize {
			return nil, rep, model.NewError(model.ErrStorageFailure, model.CategoryStorage, "log.tail",
				"selected log size changed unexpectedly before incomplete tail repair")
		}
		if err := logFile.Truncate(scan.ValidEndOffset); err != nil {
			return nil, rep, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "log.truncate",
				"failed truncating incomplete trailing log record", err)
		}
		if err := logFile.Sync(); err != nil {
			return nil, rep, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "log.sync",
				"failed syncing truncated log after tail repair", err)
		}
		if err := fsys.SyncDir(cleanDir); err != nil {
			return nil, rep, err
		}
		rep.TruncatedTailBytes = scan.DiscardBytes
	case ScanLimitExceeded:
		return nil, rep, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryStorage, "log.cap",
			"selected log exceeded memory/entry retention bounds: %s", scan.Reason)
	case ScanIOError:
		return nil, rep, model.WrapError(model.ErrIO, model.CategoryStorage, "log.scan", scan.Reason, scan.UnderlyingError)
	default:
		return nil, rep, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "log.scan",
			"corrupt selected log at offset %d: %s", scan.InvalidOffset, scan.Reason)
	}

	if man.Snapshot.HasSnapshot() {
		snapTerm, ok := TermAt(man.BaseIndex, man.BaseTerm, scan.Entries, man.Snapshot.Index)
		if !ok || snapTerm != man.Snapshot.Term {
			return nil, rep, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "manifest.snapshot_match",
				"selected snapshot (%d,%d) inconsistent with log term (%d, present=%v)",
				man.Snapshot.Index, man.Snapshot.Term, snapTerm, ok)
		}
	}

	if _, err := logFile.Seek(scan.ValidEndOffset, io.SeekStart); err != nil {
		return nil, rep, model.WrapError(model.ErrIO, model.CategoryStorage, "log.seek", "failed seeking to validated log end", err)
	}
	lastPos := LastPosition(man.BaseIndex, man.BaseTerm, scan.Entries)
	rep.LastLogIndex = lastPos.Index
	rep.LastLogTerm = lastPos.Term

	closeLog = false
	releaseLock = false
	st := &Store{
		dir:            cleanDir,
		fs:             fsys,
		lock:           lockHandle,
		cfg:            cfg,
		localNodeID:    localNodeID,
		voters:         voters,
		identityDigest: idRec.DigestSHA256,
		voterDigest:    wantVoterDigest,
		hardState:      hs,
		manifest:       man,
		logHeader:      logHdr,
		logFile:        logFile,
		appendOffset:   scan.ValidEndOffset,
		entries:        scan.Entries,
		retainedB:      scan.RetainedBytes,
		maxSeenGen:     maxGen,
		maxSeenSnapGen: maxSnapGen,
		maxEntries:     maxEnt,
		maxBytes:       maxB,
		logPins:        make(map[uint64]int),
		snapPins:       make(map[uint64]int),
		reservedLogs:   make(map[uint64]bool),
		reservedSnaps:  make(map[uint64]bool),
		healthy:        true,
	}
	if !readOnly && opts.EnableStartupCleanup && (len(orphans) > 0 || len(orphanSnaps) > 0 || rep.LeftoverTempFileSeen) {
		// Directory durability barrier already ran above during Open; reclaim only approved canonical orphans.
		_, _ = st.ReclaimRetiredGenerations()
	}
	return st, rep, nil
}

func voterMap(cfg config.ClusterConfig) map[string]bool {
	m := make(map[string]bool, len(cfg.Members))
	for _, mem := range cfg.Members {
		m[mem.NodeID] = true
	}
	return m
}

func readWholeRegularFile(fsys fsutil.FS, path string, maxBytes int) ([]byte, error) {
	f, err := fsys.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "stat", "failed stating file", err)
	}
	if info.Size() > int64(maxBytes) {
		return nil, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "file_size",
			"file size %d exceeds maximum %d", info.Size(), maxBytes)
	}
	raw, err := io.ReadAll(io.LimitReader(f, int64(maxBytes)+1))
	if err != nil {
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "read", "failed reading file", err)
	}
	if len(raw) > maxBytes {
		return nil, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "file_size",
			"file length exceeds maximum %d", maxBytes)
	}
	return raw, nil
}

func stageAndInstallNoReplace(fsys fsutil.FS, finalPath, tmpPath string, data []byte) error {
	f, err := fsys.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if _, err := fsutil.WriteAll(f, data); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "sync", "failed syncing staged init file", err)
	}
	if err := f.Close(); err != nil {
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "close", "failed closing staged init file", err)
	}
	return fsys.RenameNoReplace(tmpPath, finalPath)
}

func (s *Store) checkUsableLocked() error {
	if s.closed {
		return model.NewError(model.ErrIO, model.CategoryStorage, "store", "consensus store is closed")
	}
	if !s.healthy {
		return model.WrapError(model.ErrPoisoned, model.CategoryStorage, "store",
			"consensus store is poisoned after prior ambiguous failure; close and reopen", s.poisonErr)
	}
	return nil
}

func (s *Store) poisonLocked(err error) error {
	s.healthy = false
	if s.poisonErr == nil {
		s.poisonErr = err
	}
	return err
}

func (s *Store) nextTempPathLocked(baseName string) (string, error) {
	const maxTempPathProbes = 4096
	for i := 0; i < maxTempPathProbes; i++ {
		s.tempSeq++
		p := filepath.Join(s.dir, fmt.Sprintf("%s.tmp.%d", baseName, s.tempSeq))
		if _, err := s.fs.Lstat(p); err != nil {
			if os.IsNotExist(err) {
				return p, nil
			}
			return "", model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "temp.lstat",
				"failed probing temporary file path", err)
		}
	}
	return "", model.NewError(model.ErrStorageFailure, model.CategoryStorage, "temp.lstat",
		"exhausted temporary file probe attempts")
}

// UpdateHardState atomically replaces hardstate.bin on disk before updating in-memory state.
// Same-term transitions cannot regress CurrentTerm or clear/alter a non-empty VotedFor.
func (s *Store) UpdateHardState(term uint64, votedFor string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return err
	}
	want := HardState{
		CurrentTerm: term,
		VotePresent: votedFor != "",
		VotedFor:    votedFor,
	}
	if err := ValidateHardStateConstraints(want, s.voters); err != nil {
		return err
	}

	cur := s.hardState
	if want.CurrentTerm < cur.CurrentTerm {
		return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "current_term",
			"refusing term regression %d < durable %d", want.CurrentTerm, cur.CurrentTerm)
	}
	if want.CurrentTerm == cur.CurrentTerm {
		if want.Equal(cur) {
			return nil
		}
		if cur.VotePresent && (!want.VotePresent || want.VotedFor != cur.VotedFor) {
			return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "voted_for",
				"refusing illegal same-term vote change in term %d (%q -> %q)", cur.CurrentTerm, cur.VotedFor, want.VotedFor)
		}
	}

	raw, err := EncodeHardState(s.identityDigest, want, s.voters)
	if err != nil {
		return err
	}
	tmpPath, err := s.nextTempPathLocked(HardStateFileName)
	if err != nil {
		return s.poisonLocked(err)
	}
	f, err := s.fs.OpenFile(tmpPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return s.poisonLocked(err)
	}
	if _, err := fsutil.WriteAll(f, raw); err != nil {
		_ = f.Close()
		return s.poisonLocked(err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return s.poisonLocked(model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "hardstate.sync", "failed syncing hardstate temp file", err))
	}
	if err := f.Close(); err != nil {
		return s.poisonLocked(model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "hardstate.close", "failed closing hardstate temp file", err))
	}
	finalPath := filepath.Join(s.dir, HardStateFileName)
	if err := s.fs.RenameReplace(tmpPath, finalPath); err != nil {
		return s.poisonLocked(err)
	}
	if err := s.fs.SyncDir(s.dir); err != nil {
		return s.poisonLocked(err)
	}
	s.hardState = want
	return nil
}

// AppendEntries appends contiguous entries at the end of the currently selected log generation,
// writes them at the verified appendOffset, Sync()s, and publishes them into memory.
func (s *Store) AppendEntries(entries []wire.LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil
	}
	last := LastPosition(s.manifest.BaseIndex, s.manifest.BaseTerm, s.entries)
	expectedIdx := last.Index + 1
	prevTerm := last.Term

	var addBytes int64
	for _, e := range entries {
		if e.Index != expectedIdx || e.Index > MaxRepresentableLogIndex {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "append.index",
				"append entry index %d mismatches expected %d or exceeds max representable index", e.Index, expectedIdx)
		}
		if e.Term < prevTerm || e.Term > s.hardState.CurrentTerm {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "append.term",
				"append entry term %d violates bounds (%d..%d)", e.Term, prevTerm, s.hardState.CurrentTerm)
		}
		if err := ValidateEntryPayload(e, s.cfg.Limits, s.hardState.CurrentTerm); err != nil {
			return err
		}
		addBytes += int64(len(e.Payload))
		expectedIdx++
		prevTerm = e.Term
	}
	if len(s.entries)+len(entries) > s.maxEntries || s.retainedB+addBytes > s.maxBytes {
		return model.FormatCodedError(model.ErrLimitExceeded, model.CategoryBackpressure, "log.capacity",
			"append exceeds local consensus log capacity (entries=%d+%d/%d bytes=%d+%d/%d)",
			len(s.entries), len(entries), s.maxEntries, s.retainedB, addBytes, s.maxBytes)
	}

	var batch bytes.Buffer
	for _, e := range entries {
		rec, err := EncodeLogRecord(e, s.cfg.Limits, s.hardState.CurrentTerm)
		if err != nil {
			return err
		}
		batch.Write(rec)
	}
	raw := batch.Bytes()
	if int64(len(raw)) > math.MaxInt64-s.appendOffset {
		return model.NewError(model.ErrLimitExceeded, model.CategoryStorage, "log.offset", "append overflows int64 file offset")
	}

	if _, err := s.logFile.Seek(s.appendOffset, io.SeekStart); err != nil {
		return s.poisonLocked(model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "log.seek", "failed seeking append offset", err))
	}
	if _, err := fsutil.WriteAll(s.logFile, raw); err != nil {
		return s.poisonLocked(err)
	}
	if err := s.logFile.Sync(); err != nil {
		return s.poisonLocked(model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "log.sync", "failed syncing appended log records", err))
	}

	s.appendOffset += int64(len(raw))
	s.retainedB += addBytes
	s.mutationRev++
	for _, e := range entries {
		s.entries = append(s.entries, wire.LogEntry{
			Index:   e.Index,
			Term:    e.Term,
			Kind:    e.Kind,
			Payload: bytes.Clone(e.Payload),
		})
	}
	return nil
}

// ReplaceSuffix creates a fresh crash-safe log generation containing retained prefix
// [base+1 .. conflictIndex-1] followed by replacement suffix entries, syncs the new file,
// syncs the directory, atomically selects it in raft-manifest.bin, syncs the directory,
// switches the open handle, and only then closes the superseded generation file handle.
func (s *Store) ReplaceSuffix(conflictIndex uint64, entries []wire.LogEntry) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return err
	}
	if len(entries) == 0 {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "replace.entries",
			"suffix replacement requires at least one entry")
	}
	last := LastPosition(s.manifest.BaseIndex, s.manifest.BaseTerm, s.entries)
	if conflictIndex <= s.manifest.BaseIndex || conflictIndex > last.Index {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "replace.conflict_index",
			"conflict_index %d outside retained range %d..%d", conflictIndex, s.manifest.BaseIndex+1, last.Index)
	}
	if s.manifest.Snapshot.HasSnapshot() && conflictIndex <= s.manifest.Snapshot.Index {
		return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryConsistency, "replace.snapshot_protected",
			"refusing suffix replacement at %d at or below selected snapshot %d", conflictIndex, s.manifest.Snapshot.Index)
	}

	keepCount := int(conflictIndex - s.manifest.BaseIndex - 1)
	prefix := s.entries[:keepCount]
	prefixEnd := LastPosition(s.manifest.BaseIndex, s.manifest.BaseTerm, prefix)
	expectedIdx := conflictIndex
	prevTerm := prefixEnd.Term
	var newRetainedB int64
	for _, e := range prefix {
		newRetainedB += int64(len(e.Payload))
	}
	for _, e := range entries {
		if e.Index != expectedIdx || e.Index > MaxRepresentableLogIndex {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "replace.index",
				"replacement entry index %d mismatches expected %d or overflows max index", e.Index, expectedIdx)
		}
		if e.Term < prevTerm || e.Term > s.hardState.CurrentTerm {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "replace.term",
				"replacement entry term %d violates bounds (%d..%d)", e.Term, prevTerm, s.hardState.CurrentTerm)
		}
		if err := ValidateEntryPayload(e, s.cfg.Limits, s.hardState.CurrentTerm); err != nil {
			return err
		}
		newRetainedB += int64(len(e.Payload))
		expectedIdx++
		prevTerm = e.Term
	}
	if keepCount+len(entries) > s.maxEntries || newRetainedB > s.maxBytes {
		return model.NewError(model.ErrLimitExceeded, model.CategoryBackpressure, "log.capacity",
			"suffix replacement exceeds local consensus log capacity")
	}
	if s.maxSeenGen == math.MaxUint64 {
		return model.NewError(model.ErrLimitExceeded, model.CategoryStorage, "log.generation",
			"generation counter exhausted before wraparound")
	}
	newGen := s.maxSeenGen + 1
	s.maxSeenGen = newGen

	newHdr := LogHeader{
		Version:        FormatVersion,
		IdentityDigest: s.identityDigest,
		Generation:     newGen,
		BaseIndex:      s.manifest.BaseIndex,
		BaseTerm:       s.manifest.BaseTerm,
	}
	newHdrBytes, err := EncodeLogHeader(newHdr)
	if err != nil {
		return err
	}

	var buf bytes.Buffer
	buf.Write(newHdrBytes)
	for _, e := range prefix {
		rec, err := EncodeLogRecord(e, s.cfg.Limits, s.hardState.CurrentTerm)
		if err != nil {
			return err
		}
		buf.Write(rec)
	}
	for _, e := range entries {
		rec, err := EncodeLogRecord(e, s.cfg.Limits, s.hardState.CurrentTerm)
		if err != nil {
			return err
		}
		buf.Write(rec)
	}
	newLogBytes := buf.Bytes()

	finalLogName := LogFileName(newGen)
	finalLogPath := filepath.Join(s.dir, finalLogName)
	tmpLogPath, err := s.nextTempPathLocked(finalLogName)
	if err != nil {
		return s.poisonLocked(err)
	}

	newLogF, err := s.fs.OpenFile(tmpLogPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return s.poisonLocked(err)
	}
	if _, err := fsutil.WriteAll(newLogF, newLogBytes); err != nil {
		_ = newLogF.Close()
		return s.poisonLocked(err)
	}
	if err := newLogF.Sync(); err != nil {
		_ = newLogF.Close()
		return s.poisonLocked(model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "replace.log_sync", "failed syncing replacement log generation", err))
	}
	if err := newLogF.Close(); err != nil {
		return s.poisonLocked(model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "replace.log_close", "failed closing replacement log generation", err))
	}
	if err := s.fs.RenameNoReplace(tmpLogPath, finalLogPath); err != nil {
		return s.poisonLocked(err)
	}
	// Directory entry for new generation MUST be durable before manifest selects it!
	if err := s.fs.SyncDir(s.dir); err != nil {
		return s.poisonLocked(err)
	}

	newMan := Manifest{
		Version:            s.manifest.Version,
		IdentityDigest:     s.identityDigest,
		SelectedGeneration: newGen,
		BaseIndex:          s.manifest.BaseIndex,
		BaseTerm:           s.manifest.BaseTerm,
		Snapshot:           s.manifest.Snapshot,
	}
	if err := s.writeManifestAtomicLocked(newMan); err != nil {
		return err
	}

	// Open the newly selected generation handle cleanly and publish in memory before closing the old handle.
	activeF, err := s.fs.OpenFile(finalLogPath, os.O_RDWR, 0o600)
	if err != nil {
		return s.poisonLocked(err)
	}
	endOff := int64(len(newLogBytes))
	if _, err := activeF.Seek(endOff, io.SeekStart); err != nil {
		_ = activeF.Close()
		return s.poisonLocked(model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "replace.seek", "failed seeking active replacement log", err))
	}

	oldF := s.logFile
	combined := make([]wire.LogEntry, 0, keepCount+len(entries))
	combined = append(combined, cloneLogEntries(prefix)...)
	combined = append(combined, cloneLogEntries(entries)...)

	s.logFile = activeF
	s.manifest = newMan
	s.logHeader = newHdr
	s.appendOffset = endOff
	s.entries = combined
	s.retainedB = newRetainedB
	s.mutationRev++
	if oldF != nil {
		_ = oldF.Close()
	}
	return nil
}

// RemoveUnreferencedGenerations removes only log generation files strictly unequal to the currently
// selected generation after the selection is already durable. Failure to reclaim does not poison
// or invalidate the selected generation.
func (s *Store) RemoveUnreferencedGenerations() ([]uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return nil, err
	}
	names, err := s.fs.ReadDirNames(s.dir)
	if err != nil {
		return nil, err
	}
	var removed []uint64
	for _, n := range names {
		g, ok := ParseLogFileName(n)
		if !ok || g == s.manifest.SelectedGeneration {
			continue
		}
		if rerr := s.fs.Remove(filepath.Join(s.dir, n)); rerr != nil {
			return removed, rerr
		}
		removed = append(removed, g)
	}
	if len(removed) > 0 {
		if serr := s.fs.SyncDir(s.dir); serr != nil {
			return removed, serr
		}
	}
	sort.Slice(removed, func(i, j int) bool { return removed[i] < removed[j] })
	return removed, nil
}

// Close closes the active log handle and releases the exclusive OS directory lock.
// Idempotent on repeated calls.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	var errs []error
	if s.logFile != nil {
		if err := s.logFile.Close(); err != nil {
			errs = append(errs, err)
		}
		s.logFile = nil
	}
	if s.lock != nil {
		if err := s.lock.Close(); err != nil {
			errs = append(errs, err)
		}
		s.lock = nil
	}
	return errors.Join(errs...)
}

func (s *Store) HardState() HardState {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hardState
}

func (s *Store) IdentityDigest() [32]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.identityDigest
}

func (s *Store) VoterSetDigest() [32]byte {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.voterDigest
}

func (s *Store) Generation() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.manifest.SelectedGeneration
}

func (s *Store) BasePos() LogPos {
	s.mu.Lock()
	defer s.mu.Unlock()
	return LogPos{Index: s.manifest.BaseIndex, Term: s.manifest.BaseTerm}
}

func (s *Store) LastPos() LogPos {
	s.mu.Lock()
	defer s.mu.Unlock()
	return LastPosition(s.manifest.BaseIndex, s.manifest.BaseTerm, s.entries)
}

func (s *Store) TermAt(index uint64) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return TermAt(s.manifest.BaseIndex, s.manifest.BaseTerm, s.entries, index)
}

func (s *Store) FirstIndexOfTerm(term uint64) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return FirstIndexOfTerm(s.manifest.BaseIndex, s.entries, term)
}

func (s *Store) LastIndexOfTerm(term uint64) (uint64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return LastIndexOfTerm(s.entries, term)
}

func (s *Store) EntryAt(index uint64) (wire.LogEntry, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !HasEntry(s.manifest.BaseIndex, s.entries, index) {
		return wire.LogEntry{}, false
	}
	e := s.entries[int(index-s.manifest.BaseIndex-1)]
	return wire.LogEntry{
		Index:   e.Index,
		Term:    e.Term,
		Kind:    e.Kind,
		Payload: bytes.Clone(e.Payload),
	}, true
}

func (s *Store) SliceFrom(startIndex uint64, maxCount, maxPayloadBytes int) ([]wire.LogEntry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return SliceFromOwned(s.manifest.BaseIndex, s.entries, startIndex, maxCount, maxPayloadBytes)
}

func (s *Store) PlanAppendReconciliation(commitIndex, leaderTerm, prevIndex, prevTerm uint64, incoming []wire.LogEntry) (ReconcilePlan, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return PlanReconciliation(s.manifest.BaseIndex, s.manifest.BaseTerm, s.entries, commitIndex, leaderTerm, prevIndex, prevTerm, incoming, s.cfg.Limits)
}

func (s *Store) SnapshotLogView() []wire.LogEntry {
	s.mu.Lock()
	defer s.mu.Unlock()
	return cloneLogEntries(s.entries)
}

func (s *Store) Healthy() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.checkUsableLocked()
}

func (s *Store) PoisonErr() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.poisonErr
}

// Keep json import explicitly exercised if external tooling inspects VerificationReport cleanly.
var _ = json.Marshal
