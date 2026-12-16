// Package storage implements VerityDB's synchronous single-node persistent
// MVCC key-value and bounded atomic transaction engine backed by VDBLOC01/VDBLOC02 journals.
package storage

import (
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"veritydb/internal/model"
	"veritydb/internal/storage/journal"
	"veritydb/internal/storage/mvcc"
	"veritydb/internal/transaction"
)

const (
	lockFileName    = "LOCK"
	walFileName     = "local.wal"
	initFileName    = "local.wal.init"
	upgradeFileName = "local.wal.upgrade"

	// DefaultMaxExportBytes caps in-memory diagnostic image allocations at 16 MiB unless overridden.
	DefaultMaxExportBytes = 16 << 20
)

// TestHooks provides deterministic observation and pause seams used solely by tests
// and the test-only subprocess crash harness. Production callers leave Hooks nil.
type TestHooks struct {
	OnBeforeHeaderWrite               func()
	OnAfterInitSyncBeforeClose        func()
	OnBeforeInitRename                func()
	OnAfterInitRenameBeforeDir        func()
	OnAfterWriteInputCopy             func(kind journal.PrimitiveKind)
	OnAfterPrepareBeforeAppend        func(rec journal.Record, candidateVersion uint64)
	OnBeforeAppend                    func(rec journal.Record)
	OnAfterAppendBeforeSync           func(rec journal.Record, newEndOffset int64)
	OnAfterSyncBeforePublish          func(rec journal.Record)
	OnAfterPublishBeforeReturn        func(res WriteResult)
	OnAfterTxnInputCopy               func(cmd model.UserCommand)
	OnBeforeTxnPrepare                func(curVersion uint64, cmd model.UserCommand)
	OnAfterTxnPrepareBeforeAppend     func(res transaction.TerminalResult, frameBytes int)
	OnBeforeTxnAppend                 func(res transaction.TerminalResult)
	OnAfterTxnAppendBeforeSync        func(res transaction.TerminalResult, newEndOffset int64)
	OnAfterTxnSyncBeforePublish       func(res transaction.TerminalResult)
	OnAfterExecutePublishBeforeReturn func(res transaction.TerminalResult)
	OnBeforePublishCheck              func(curRoot, candidateRoot *mvcc.Root) error
	OnReplayTxnResult                 func(index uint64, res transaction.TerminalResult)
	OnBeforeUpgradeStagingCreate      func()
	OnAfterUpgradeHeaderWrite         func()
	OnAfterUpgradeCopyBeforeSync      func()
	OnAfterUpgradeSyncBeforeClose     func()
	OnBeforeUpgradeVerify             func()
	OnBeforeUpgradeRename             func()
	OnAfterUpgradeRenameBeforeDir     func()
	OnAfterUpgradeDirSyncBeforeReopen func()
	OnAfterUpgradeVerifyBeforeReturn  func(rep UpgradeReport)
	OnAfterReadViewCapture            func(viewVersion uint64)
	OnBeforeBatchItemLookup           func(viewVersion uint64, itemIndex int)
	OnAfterExportCapture              func(viewVersion uint64)
}

// LocalOptions configures CreateLocal and OpenLocal.
// FormatVersion defaults to journal.FormatVersion2 when 0; FormatVersion1 may be
// requested explicitly for legacy compatibility fixtures.
type LocalOptions struct {
	FormatVersion        uint16
	ExpectedStoreID      *journal.StoreID
	Limits               *model.Limits
	MaxExportBytes       int
	MaxReadResponseBytes int
	FS                   journal.FS
	Entropy              io.Reader
	Hooks                *TestHooks
}

// VerifyOptions configures read-only VerifyLocal.
type VerifyOptions struct {
	ExpectedStoreID *journal.StoreID
	Limits          *model.Limits
	MaxExportBytes  int
	FS              journal.FS
}

// WriteResult identifies the durable applied index and primitive kind of a write.
type WriteResult struct {
	Index uint64
	Kind  journal.PrimitiveKind
}

// ReadResult represents a coherent Phase 02 compatible Get response.
// MutationIndex is 0 whenever Found == false (never replaced by a tombstone version).
type ReadResult struct {
	Index         uint64
	Found         bool
	Value         []byte
	MutationIndex uint64
}

// RecoveryReport summarizes journal scanning and tail repair performed by OpenLocal.
type RecoveryReport struct {
	StoreID            journal.StoreID
	Header             journal.Header
	OriginalSize       int64
	FinalSize          int64
	ValidRecords       uint64
	AppliedIndex       uint64
	RetentionFloor     uint64
	DistinctKeys       int
	TotalRecords       uint64
	Status             journal.ScanStatus
	RepairedTail       bool
	DiscardedBytes     int64
	SyncBarriersPassed bool
}

// VerificationReport summarizes read-only journal inspection by VerifyLocal.
type VerificationReport struct {
	StoreID                journal.StoreID
	Header                 journal.Header
	HasValidHeader         bool
	FileSize               int64
	ValidEndOffset         int64
	FirstInvalidOffset     int64
	ValidRecords           uint64
	LastValidIndex         uint64
	Status                 journal.ScanStatus
	DiscardBytes           int64
	PrefixDigest           [32]byte
	HasPrefixDigest        bool
	PrefixHistoryDigest    [32]byte
	HasPrefixHistoryDigest bool
	Reason                 string
}

// StoreStatus exposes synchronized operational diagnostics of an open LocalStore.
// Views acquired against this store are in-memory immutable snapshots, not durable recovery snapshots.
type StoreStatus struct {
	StoreID              journal.StoreID
	Healthy              bool
	Closed               bool
	FormatVersion        uint16
	SupportsTransactions bool
	AppliedIndex         uint64
	RetentionFloor       uint64
	EntryCount           int    // Currently present live key count
	DistinctKeys         int    // Historical key count with >= 1 retained record
	TotalRecords         uint64 // Total retained VALUE + TOMBSTONE records
	JournalOffset        int64
	MaxKeyBytes          uint32
	MaxValueBytes        uint32
	TransactionLimit     uint32
	MaxAssertions        uint16
	MaxMutations         uint16
	MaxReadBatchKeys     int
	MaxReadResponseBytes int
	SnapshotPolicy       string
	LastFailureErr       string
}

const phase04SnapshotPolicy = "in_memory_immutable_read_views_only_no_durable_recovery_snapshot"

// LocalStore is a synchronous, single-node, crash-recoverable versioned KV and atomic transaction engine.
// Global lock hierarchy: LOCK (lifetime) -> writeMu -> stateMu.
// Readers acquire stateMu.RLock() solely to check health/bounds and capture *mvcc.Root.
type LocalStore struct {
	dir                  string
	fs                   journal.FS
	lock                 journal.LockHandle
	walFile              journal.File
	header               journal.Header
	txnLimits            model.Limits
	maxExportBytes       int
	maxReadBatchKeys     int
	maxReadResponseBytes int
	hooks                *TestHooks

	writeMu       sync.Mutex
	journalOffset int64 // guarded by writeMu

	stateMu         sync.RWMutex
	healthy         bool
	closed          bool
	poisonErr       error
	root            *mvcc.Root // guarded by stateMu; sole published source of logical state & boundary
	publishedOffset int64
}

func resolveFS(fsys journal.FS) journal.FS {
	if fsys == nil {
		return journal.OSFS{}
	}
	return fsys
}

func resolveMaxExportBytes(v int) (int, error) {
	if v == 0 {
		return DefaultMaxExportBytes, nil
	}
	if v < 0 {
		return 0, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "max_export_bytes", "max_export_bytes must not be negative")
	}
	return v, nil
}

func resolveMaxReadResponseBytes(v int) (int, error) {
	if v == 0 {
		return DefaultMaxReadResponseBytes, nil
	}
	if v < 0 {
		return 0, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "max_read_response_bytes", "max_read_response_bytes must not be negative")
	}
	return v, nil
}

func resolveReadBatchLimit(limits *model.Limits) int {
	if limits != nil {
		return limits.MaxReadBatchKeys
	}
	return model.DefaultMaxReadBatchKeys
}

func cleanValidateDir(dir string) (string, error) {
	if strings.TrimSpace(dir) == "" {
		return "", model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "dir", "store directory path must not be empty")
	}
	if strings.ContainsRune(dir, '\x00') {
		return "", model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "dir", "store directory path must not contain NUL byte")
	}
	if vol := filepath.VolumeName(dir); vol != "" && !filepath.IsAbs(dir) {
		return "", model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "dir",
			"store directory %q must not be drive-relative", dir)
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", model.WrapError(model.ErrIO, model.CategoryStorage, "dir", "failed resolving directory path", err)
	}
	cleaned := filepath.Clean(abs)
	if isRootPath(cleaned) {
		return "", model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "dir",
			"store directory %q must not target filesystem root", cleaned)
	}
	return cleaned, nil
}

func isRootPath(cleaned string) bool {
	if cleaned == "/" || cleaned == `\` {
		return true
	}
	if vol := filepath.VolumeName(cleaned); vol != "" {
		rest := cleaned[len(vol):]
		if rest == "" || rest == `/` || rest == `\` {
			return true
		}
	}
	return false
}

// CreateLocal initializes a brand-new durable local store in dir and returns it ready.
// It never overwrites an existing store or unexpected directory contents.
func CreateLocal(dir string, opts LocalOptions) (*LocalStore, error) {
	cleanedDir, err := cleanValidateDir(dir)
	if err != nil {
		return nil, err
	}
	maxExport, err := resolveMaxExportBytes(opts.MaxExportBytes)
	if err != nil {
		return nil, err
	}
	maxReadResp, err := resolveMaxReadResponseBytes(opts.MaxReadResponseBytes)
	if err != nil {
		return nil, err
	}
	limits := model.DefaultLimits()
	if opts.Limits != nil {
		limits = *opts.Limits
	}
	if err := limits.Validate(); err != nil {
		return nil, err
	}
	if opts.ExpectedStoreID != nil && opts.ExpectedStoreID.IsZero() {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "expected_store_id", "all-zero store_id prohibited")
	}
	formatVer := opts.FormatVersion
	if formatVer == 0 {
		formatVer = journal.FormatVersion2
	}
	if formatVer != journal.FormatVersion1 && formatVer != journal.FormatVersion2 {
		return nil, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "format_version",
			"unsupported journal format version %d (supported: %d, %d)", formatVer, journal.FormatVersion1, journal.FormatVersion2)
	}

	fsys := resolveFS(opts.FS)
	entropy := opts.Entropy
	if entropy == nil {
		entropy = rand.Reader
	}

	createdDir, err := fsys.EnsureDir(cleanedDir, 0o700)
	if err != nil {
		return nil, err
	}

	names, err := fsys.ReadDirNames(cleanedDir)
	if err != nil {
		return nil, err
	}
	if len(names) > 0 {
		return nil, model.FormatCodedError(model.ErrAlreadyExists, model.CategoryStorage, "dir",
			"directory %q is not empty (found %q); CreateLocal requires a fresh directory", filepath.Base(cleanedDir), names[0])
	}

	lockPath := filepath.Join(cleanedDir, lockFileName)
	lock, err := fsys.AcquireLock(lockPath, true)
	if err != nil {
		return nil, err
	}
	defer func() {
		if lock != nil {
			_ = lock.Close()
		}
	}()

	names, err = fsys.ReadDirNames(cleanedDir)
	if err != nil {
		return nil, err
	}
	for _, name := range names {
		if name != lockFileName {
			return nil, model.FormatCodedError(model.ErrAlreadyExists, model.CategoryStorage, "dir",
				"unexpected file %q present during initialization", name)
		}
	}

	var sid journal.StoreID
	if opts.ExpectedStoreID != nil {
		sid = *opts.ExpectedStoreID
	} else {
		sid, err = journal.NewRandomStoreIDFrom(entropy)
		if err != nil {
			return nil, err
		}
	}

	hdr, err := journal.HeaderFromLimits(formatVer, sid, limits)
	if err != nil {
		return nil, err
	}
	hdrBytes, err := journal.EncodeHeader(hdr)
	if err != nil {
		return nil, err
	}
	txnLimits, err := hdr.SemanticLimits()
	if err != nil {
		return nil, err
	}

	if opts.Hooks != nil && opts.Hooks.OnBeforeHeaderWrite != nil {
		opts.Hooks.OnBeforeHeaderWrite()
	}

	initPath := filepath.Join(cleanedDir, initFileName)
	initFile, err := fsys.OpenFile(initPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return nil, err
	}
	initClosed := false
	defer func() {
		if !initClosed && initFile != nil {
			_ = initFile.Close()
		}
	}()

	if _, err := journal.WriteAll(initFile, hdrBytes); err != nil {
		return nil, err
	}
	if err := initFile.Sync(); err != nil {
		return nil, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "init.sync", "failed syncing staging header", err)
	}
	if opts.Hooks != nil && opts.Hooks.OnAfterInitSyncBeforeClose != nil {
		opts.Hooks.OnAfterInitSyncBeforeClose()
	}
	if err := initFile.Close(); err != nil {
		initClosed = true
		return nil, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "init.close", "failed closing staging header", err)
	}
	initClosed = true

	if opts.Hooks != nil && opts.Hooks.OnBeforeInitRename != nil {
		opts.Hooks.OnBeforeInitRename()
	}
	walPath := filepath.Join(cleanedDir, walFileName)
	if err := fsys.RenameNoReplace(initPath, walPath); err != nil {
		return nil, err
	}
	if opts.Hooks != nil && opts.Hooks.OnAfterInitRenameBeforeDir != nil {
		opts.Hooks.OnAfterInitRenameBeforeDir()
	}
	if err := fsys.SyncDir(cleanedDir); err != nil {
		return nil, err
	}
	if createdDir {
		if err := fsys.SyncDir(filepath.Dir(cleanedDir)); err != nil {
			return nil, err
		}
	}

	walFile, err := fsys.OpenFile(walPath, os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	defer func() {
		if walFile != nil {
			_ = walFile.Close()
		}
	}()

	scanRes := journal.ScanReader(walFile, journal.HeaderSize, model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
	if scanRes.Status != journal.ScanCleanEOF || scanRes.Header != hdr || scanRes.ValidEndOffset != journal.HeaderSize {
		return nil, model.NewError(model.ErrCorruption, model.CategoryCorruption, "init.verify",
			fmt.Sprintf("newly created journal failed verification: status=%s reason=%s", scanRes.Status, scanRes.Reason))
	}
	if err := walFile.Sync(); err != nil {
		return nil, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "wal.sync", "failed syncing opened journal", err)
	}
	pos, err := walFile.Seek(journal.HeaderSize, io.SeekStart)
	if err != nil || pos != journal.HeaderSize {
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "wal.seek", "failed positioning new journal", err)
	}

	store := &LocalStore{
		dir:                  cleanedDir,
		fs:                   fsys,
		lock:                 lock,
		walFile:              walFile,
		header:               hdr,
		txnLimits:            txnLimits,
		maxExportBytes:       maxExport,
		maxReadBatchKeys:     limits.MaxReadBatchKeys,
		maxReadResponseBytes: maxReadResp,
		hooks:                opts.Hooks,
		journalOffset:        journal.HeaderSize,
		healthy:              true,
		root:                 mvcc.NewRoot(),
		publishedOffset:      journal.HeaderSize,
	}
	lock = nil
	walFile = nil
	return store, nil
}

// OpenLocal opens an existing local store directory, acquires exclusive ownership,
// replays and verifies local.wal into a private MVCC builder, repairs an eligible
// incomplete append tail if present, freezes the immutable Root, syncs before admission,
// and returns the live store and RecoveryReport.
func OpenLocal(dir string, opts LocalOptions) (*LocalStore, RecoveryReport, error) {
	cleanedDir, err := cleanValidateDir(dir)
	if err != nil {
		return nil, RecoveryReport{}, err
	}
	maxExport, err := resolveMaxExportBytes(opts.MaxExportBytes)
	if err != nil {
		return nil, RecoveryReport{}, err
	}
	maxReadResp, err := resolveMaxReadResponseBytes(opts.MaxReadResponseBytes)
	if err != nil {
		return nil, RecoveryReport{}, err
	}
	if opts.Limits != nil {
		if err := opts.Limits.Validate(); err != nil {
			return nil, RecoveryReport{}, err
		}
	}
	if opts.ExpectedStoreID != nil && opts.ExpectedStoreID.IsZero() {
		return nil, RecoveryReport{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "expected_store_id", "all-zero store_id prohibited")
	}

	fsys := resolveFS(opts.FS)
	if err := fsys.OpenDirChecked(cleanedDir); err != nil {
		return nil, RecoveryReport{}, err
	}

	lockPath := filepath.Join(cleanedDir, lockFileName)
	lock, err := fsys.AcquireLock(lockPath, false)
	if err != nil {
		return nil, RecoveryReport{}, err
	}
	defer func() {
		if lock != nil {
			_ = lock.Close()
		}
	}()

	if err := checkExistingStoreDirFiles(fsys, cleanedDir); err != nil {
		return nil, RecoveryReport{}, err
	}

	walPath := filepath.Join(cleanedDir, walFileName)
	walFile, err := fsys.OpenFile(walPath, os.O_RDWR, 0o600)
	if err != nil {
		return nil, RecoveryReport{}, err
	}
	defer func() {
		if walFile != nil {
			_ = walFile.Close()
		}
	}()

	info, err := walFile.Stat()
	if err != nil {
		return nil, RecoveryReport{}, model.WrapError(model.ErrIO, model.CategoryStorage, "wal.stat", "failed stating journal", err)
	}
	origSize := info.Size()

	builder := mvcc.NewBuilder()
	var replayLimits model.Limits
	var haveLimits bool
	scanRes := journal.ScanReaderChecked(walFile, origSize, model.HardMaxKeyBytes, model.HardMaxValueBytes,
		func(hdr journal.Header) error {
			if err := validateHeaderExpectations(hdr, opts.ExpectedStoreID, opts.Limits); err != nil {
				return err
			}
			var lerr error
			replayLimits, lerr = hdr.SemanticLimits()
			if lerr != nil {
				return lerr
			}
			haveLimits = true
			return nil
		},
		func(rec journal.Record) error {
			if !haveLimits {
				return model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "replay", "missing validated header limits")
			}
			return applyRecordToBuilder(builder, replayLimits, rec, opts.Hooks)
		})

	report := RecoveryReport{
		StoreID:        scanRes.Header.StoreID,
		Header:         scanRes.Header,
		OriginalSize:   origSize,
		FinalSize:      origSize,
		ValidRecords:   scanRes.ValidRecords,
		AppliedIndex:   scanRes.LastValidIndex,
		RetentionFloor: 0,
		Status:         scanRes.Status,
		DiscardedBytes: scanRes.DiscardBytes,
	}

	// Refuse corrupt, unsupported, or I/O-errored journals without truncating or exposing partial state.
	if scanRes.Status != journal.ScanCleanEOF && scanRes.Status != journal.ScanIncompleteTail {
		return nil, report, scanRes.Err
	}

	finalSize := origSize
	if scanRes.Status == journal.ScanIncompleteTail {
		curInfo, serr := walFile.Stat()
		if serr != nil {
			return nil, report, model.WrapError(model.ErrIO, model.CategoryStorage, "wal.stat", "failed re-checking journal size before tail repair", serr)
		}
		if curInfo.Size() != origSize {
			return nil, report, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "wal.size",
				"journal size changed unexpectedly under exclusive lock")
		}
		if err := walFile.Truncate(scanRes.ValidEndOffset); err != nil {
			return nil, report, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "wal.truncate", "failed truncating incomplete append tail", err)
		}
		if err := walFile.Sync(); err != nil {
			return nil, report, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "wal.sync", "failed syncing truncated journal", err)
		}
		finalSize = scanRes.ValidEndOffset
		report.FinalSize = finalSize
		report.RepairedTail = true
		report.DiscardedBytes = origSize - finalSize
	} else {
		// Stabilize any valid complete unacknowledged suffix and directory entry before admission.
		if err := walFile.Sync(); err != nil {
			return nil, report, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "wal.sync", "failed syncing recovered journal", err)
		}
	}

	if err := fsys.SyncDir(cleanedDir); err != nil {
		return nil, report, err
	}
	pos, err := walFile.Seek(scanRes.ValidEndOffset, io.SeekStart)
	if err != nil {
		return nil, report, model.WrapError(model.ErrIO, model.CategoryStorage, "wal.seek", "failed seeking to validated journal end", err)
	}
	if pos != scanRes.ValidEndOffset {
		return nil, report, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "wal.seek",
			"seek returned offset %d, expected %d", pos, scanRes.ValidEndOffset)
	}

	frozenRoot, err := builder.Freeze()
	if err != nil {
		return nil, report, err
	}
	if frozenRoot.Version() != scanRes.LastValidIndex {
		return nil, report, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "mvcc.replay",
			"replayed boundary %d differs from scanner index %d", frozenRoot.Version(), scanRes.LastValidIndex)
	}

	report.SyncBarriersPassed = true
	report.RetentionFloor = frozenRoot.RetentionFloor()
	report.DistinctKeys = frozenRoot.DistinctKeyCount()
	report.TotalRecords = frozenRoot.TotalRecords()

	store := &LocalStore{
		dir:                  cleanedDir,
		fs:                   fsys,
		lock:                 lock,
		walFile:              walFile,
		header:               scanRes.Header,
		txnLimits:            replayLimits,
		maxExportBytes:       maxExport,
		maxReadBatchKeys:     resolveReadBatchLimit(opts.Limits),
		maxReadResponseBytes: maxReadResp,
		hooks:                opts.Hooks,
		journalOffset:        scanRes.ValidEndOffset,
		healthy:              true,
		root:                 frozenRoot,
		publishedOffset:      scanRes.ValidEndOffset,
	}
	lock = nil
	walFile = nil
	return store, report, nil
}

// VerifyLocal performs strictly read-only inspection of dir under exclusive lock.
// It never creates files, truncates tails, rewrites headers, or invokes Sync.
func VerifyLocal(dir string, opts VerifyOptions) (VerificationReport, error) {
	cleanedDir, err := cleanValidateDir(dir)
	if err != nil {
		return VerificationReport{}, err
	}
	maxExport, err := resolveMaxExportBytes(opts.MaxExportBytes)
	if err != nil {
		return VerificationReport{}, err
	}
	if opts.Limits != nil {
		if err := opts.Limits.Validate(); err != nil {
			return VerificationReport{}, err
		}
	}
	if opts.ExpectedStoreID != nil && opts.ExpectedStoreID.IsZero() {
		return VerificationReport{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "expected_store_id", "all-zero store_id prohibited")
	}

	fsys := resolveFS(opts.FS)
	if err := fsys.OpenDirChecked(cleanedDir); err != nil {
		return VerificationReport{}, err
	}

	lockPath := filepath.Join(cleanedDir, lockFileName)
	lock, err := fsys.AcquireLock(lockPath, false)
	if err != nil {
		return VerificationReport{}, err
	}
	defer func() {
		_ = lock.Close()
	}()

	if err := checkExistingStoreDirFiles(fsys, cleanedDir); err != nil {
		return VerificationReport{}, err
	}

	walPath := filepath.Join(cleanedDir, walFileName)
	walFile, err := fsys.OpenFile(walPath, os.O_RDONLY, 0)
	if err != nil {
		return VerificationReport{}, err
	}
	defer func() {
		_ = walFile.Close()
	}()

	info, err := walFile.Stat()
	if err != nil {
		return VerificationReport{}, model.WrapError(model.ErrIO, model.CategoryStorage, "wal.stat", "failed stating journal", err)
	}

	builder := mvcc.NewBuilder()
	var verifyLimits model.Limits
	var haveVerifyLimits bool
	scanRes := journal.ScanReaderChecked(walFile, info.Size(), model.HardMaxKeyBytes, model.HardMaxValueBytes,
		func(hdr journal.Header) error {
			if err := validateHeaderExpectations(hdr, opts.ExpectedStoreID, opts.Limits); err != nil {
				return err
			}
			var lerr error
			verifyLimits, lerr = hdr.SemanticLimits()
			if lerr != nil {
				return lerr
			}
			haveVerifyLimits = true
			return nil
		},
		func(rec journal.Record) error {
			if !haveVerifyLimits {
				return model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "replay", "missing validated header limits")
			}
			return applyRecordToBuilder(builder, verifyLimits, rec, nil)
		})

	rep := VerificationReport{
		StoreID:            scanRes.Header.StoreID,
		Header:             scanRes.Header,
		HasValidHeader:     scanRes.ValidEndOffset >= journal.HeaderSize,
		FileSize:           info.Size(),
		ValidEndOffset:     scanRes.ValidEndOffset,
		FirstInvalidOffset: scanRes.FirstInvalidOffset,
		ValidRecords:       scanRes.ValidRecords,
		LastValidIndex:     scanRes.LastValidIndex,
		Status:             scanRes.Status,
		DiscardBytes:       scanRes.DiscardBytes,
		Reason:             scanRes.Reason,
	}

	if rep.HasValidHeader {
		if diagRoot, ferr := builder.Freeze(); ferr == nil {
			if diagImg, derr := buildDiagnosticImageFromRoot(diagRoot, diagRoot.Version(), maxExport); derr == nil {
				rep.PrefixDigest = diagImg.SHA256
				rep.HasPrefixDigest = true
			}
			if histImg, herr := buildHistoryImageFromRoot(diagRoot, diagRoot.Version(), maxExport); herr == nil {
				rep.PrefixHistoryDigest = histImg.SHA256
				rep.HasPrefixHistoryDigest = true
			}
		}
	}

	switch scanRes.Status {
	case journal.ScanCleanEOF:
		return rep, nil
	case journal.ScanIncompleteTail:
		return rep, model.NewError(model.ErrCorruption, model.CategoryCorruption, "wal.tail", scanRes.Reason)
	default:
		return rep, scanRes.Err
	}
}

func checkExistingStoreDirFiles(fsys journal.FS, dir string) error {
	names, err := fsys.ReadDirNames(dir)
	if err != nil {
		return err
	}
	hasLock := false
	hasWAL := false
	for _, n := range names {
		switch n {
		case lockFileName:
			hasLock = true
		case walFileName:
			hasWAL = true
		case initFileName, upgradeFileName:
			var sizeInfo string
			if st, serr := fsys.Lstat(filepath.Join(dir, n)); serr == nil {
				sizeInfo = fmt.Sprintf(" (size=%d bytes)", st.Size())
			}
			return model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "dir.staging",
				"unresolved staging file %q%s detected; manual inspection required before opening", n, sizeInfo)
		default:
			return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "dir.foreign",
				"unexpected file %q in local store directory", n)
		}
	}
	if !hasWAL {
		return model.NewError(model.ErrNotFound, model.CategoryStorage, "wal", "local.wal not found in directory")
	}
	if !hasLock {
		return model.NewError(model.ErrNotFound, model.CategoryStorage, "lock", "LOCK file not found in directory")
	}
	return nil
}

func validateHeaderExpectations(hdr journal.Header, expectedID *journal.StoreID, expectedLimits *model.Limits) error {
	if expectedID != nil && hdr.StoreID != *expectedID {
		return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "expected_store_id",
			"store identity mismatch: found %s, expected %s", hdr.StoreID.String(), expectedID.String())
	}
	if expectedLimits != nil {
		if hdr.MaxKeyBytes != uint32(expectedLimits.MaxKeyBytes) || hdr.MaxValueBytes != uint32(expectedLimits.MaxValueBytes) {
			return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "limits",
				"persisted limits (key=%d, value=%d) incompatible with requested limits (key=%d, value=%d)",
				hdr.MaxKeyBytes, hdr.MaxValueBytes, expectedLimits.MaxKeyBytes, expectedLimits.MaxValueBytes)
		}
		if hdr.Version == journal.FormatVersion2 {
			if hdr.TransactionLimit != uint32(expectedLimits.MaxCommandBytes) ||
				hdr.MaxAssertions != uint16(expectedLimits.MaxAssertions) ||
				hdr.MaxMutations != uint16(expectedLimits.MaxMutations) {
				return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "limits",
					"persisted v2 transaction limits (tx=%d, assert=%d, mut=%d) incompatible with requested limits (tx=%d, assert=%d, mut=%d)",
					hdr.TransactionLimit, hdr.MaxAssertions, hdr.MaxMutations,
					expectedLimits.MaxCommandBytes, expectedLimits.MaxAssertions, expectedLimits.MaxMutations)
			}
		}
	}
	return nil
}

func applyRecordToBuilder(b *mvcc.Builder, limits model.Limits, rec journal.Record, hooks *TestHooks) error {
	switch rec.Kind {
	case journal.KindPut:
		return b.ApplyPut(rec.Index, rec.Key, rec.Value)
	case journal.KindDelete:
		return b.ApplyDelete(rec.Index, rec.Key)
	case journal.KindTxn:
		if rec.Txn == nil {
			return model.NewError(model.ErrCorruption, model.CategoryCorruption, "record.txn", "KindTxn record missing decoded payload")
		}
		res, err := transaction.ApplyToBuilder(b, rec.Index, *rec.Txn, limits)
		if err != nil {
			return err
		}
		if hooks != nil && hooks.OnReplayTxnResult != nil {
			hooks.OnReplayTxnResult(rec.Index, res)
		}
		return nil
	default:
		return model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "record.kind",
			"unsupported record kind %d", rec.Kind)
	}
}

// Put durably appends a PUT primitive, syncs local.wal, publishes the new immutable
// MVCC Root atomically, and returns WriteResult.
func (s *LocalStore) Put(key, value []byte) (WriteResult, error) {
	if s == nil {
		return WriteResult{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "store", "nil LocalStore")
	}
	if len(key) == 0 {
		return WriteResult{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "key", "key must not be empty")
	}
	if uint64(len(key)) > uint64(s.header.MaxKeyBytes) {
		return WriteResult{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "key",
			"key length %d exceeds persisted limit %d", len(key), s.header.MaxKeyBytes)
	}
	if uint64(len(value)) > uint64(s.header.MaxValueBytes) {
		return WriteResult{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "value",
			"value length %d exceeds persisted limit %d", len(value), s.header.MaxValueBytes)
	}

	// Copy caller buffers before locking so later caller slice mutations cannot alias owned state.
	keyCopy := make([]byte, len(key))
	copy(keyCopy, key)
	valCopy := make([]byte, len(value))
	copy(valCopy, value)
	if s.hooks != nil && s.hooks.OnAfterWriteInputCopy != nil {
		s.hooks.OnAfterWriteInputCopy(journal.KindPut)
	}

	return s.applyWrite(journal.KindPut, keyCopy, valCopy)
}

// Delete durably appends a DELETE primitive (advancing AppliedIndex even if absent),
// syncs local.wal, publishes the updated immutable Root, and returns WriteResult.
func (s *LocalStore) Delete(key []byte) (WriteResult, error) {
	if s == nil {
		return WriteResult{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "store", "nil LocalStore")
	}
	if len(key) == 0 {
		return WriteResult{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "key", "key must not be empty")
	}
	if uint64(len(key)) > uint64(s.header.MaxKeyBytes) {
		return WriteResult{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "key",
			"key length %d exceeds persisted limit %d", len(key), s.header.MaxKeyBytes)
	}
	keyCopy := make([]byte, len(key))
	copy(keyCopy, key)
	if s.hooks != nil && s.hooks.OnAfterWriteInputCopy != nil {
		s.hooks.OnAfterWriteInputCopy(journal.KindDelete)
	}

	return s.applyWrite(journal.KindDelete, keyCopy, nil)
}

func (s *LocalStore) applyWrite(kind journal.PrimitiveKind, keyOwned, valOwned []byte) (WriteResult, error) {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	s.stateMu.RLock()
	closed := s.closed
	healthy := s.healthy
	curRoot := s.root
	poison := s.poisonErr
	s.stateMu.RUnlock()

	if closed {
		return WriteResult{}, model.NewError(model.ErrIO, model.CategoryStorage, "store", "store is closed")
	}
	if !healthy {
		return WriteResult{}, model.WrapError(model.ErrPoisoned, model.CategoryStorage, "store",
			"store is unhealthy after earlier storage failure; close and reopen to recover", poison)
	}
	if curRoot == nil {
		return WriteResult{}, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "mvcc.root",
			"store holds nil MVCC root")
	}

	nextIndex, err := curRoot.NextVersion()
	if err != nil {
		return WriteResult{}, err
	}

	// Prepare private candidate Root before appending or touching disk.
	var nextRoot *mvcc.Root
	switch kind {
	case journal.KindPut:
		nextRoot, err = curRoot.ApplyPut(nextIndex, keyOwned, valOwned)
	case journal.KindDelete:
		nextRoot, err = curRoot.ApplyDelete(nextIndex, keyOwned)
	default:
		return WriteResult{}, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "record.kind",
			"unsupported primitive record kind %d", kind)
	}
	if err != nil {
		return WriteResult{}, err
	}

	rec := journal.Record{
		Index: nextIndex,
		Kind:  kind,
		Key:   keyOwned,
		Value: valOwned,
	}
	frame, err := journal.EncodePrimitiveFrameForHeader(s.header, rec)
	if err != nil {
		return WriteResult{}, err
	}
	nextOffset, err := journal.CheckedAddInt64Offset(s.journalOffset, int64(len(frame)))
	if err != nil {
		return WriteResult{}, err
	}

	if s.hooks != nil && s.hooks.OnAfterPrepareBeforeAppend != nil {
		s.hooks.OnAfterPrepareBeforeAppend(rec, nextRoot.Version())
	}
	if s.hooks != nil && s.hooks.OnBeforeAppend != nil {
		s.hooks.OnBeforeAppend(rec)
	}

	nWritten, writeErr := journal.WriteAll(s.walFile, frame)
	if writeErr != nil {
		s.poison(writeErr)
		return WriteResult{}, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "wal.write",
			fmt.Sprintf("journal write failed at offset %d (wrote %d of %d bytes); outcome uncertain", s.journalOffset, nWritten, len(frame)), writeErr)
	}
	if nWritten != len(frame) {
		invErr := model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "wal.write",
			"WriteAll wrote %d bytes, expected %d", nWritten, len(frame))
		s.poison(invErr)
		return WriteResult{}, invErr
	}
	s.journalOffset = nextOffset

	if s.hooks != nil && s.hooks.OnAfterAppendBeforeSync != nil {
		s.hooks.OnAfterAppendBeforeSync(rec, nextOffset)
	}

	if err := s.walFile.Sync(); err != nil {
		syncErr := model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "wal.sync",
			"journal sync failed after frame write; outcome uncertain", err)
		s.poison(syncErr)
		return WriteResult{}, syncErr
	}

	if s.hooks != nil && s.hooks.OnAfterSyncBeforePublish != nil {
		s.hooks.OnAfterSyncBeforePublish(rec)
	}

	// Atomically publish prepared immutable Root under stateMu after Sync() completes.
	s.stateMu.Lock()
	if s.closed || !s.healthy {
		s.stateMu.Unlock()
		return WriteResult{}, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "store",
			"store closed or poisoned before state publication")
	}
	if s.hooks != nil && s.hooks.OnBeforePublishCheck != nil {
		if pubErr := s.hooks.OnBeforePublishCheck(curRoot, nextRoot); pubErr != nil {
			s.healthy = false
			s.poisonErr = pubErr
			s.stateMu.Unlock()
			return WriteResult{}, pubErr
		}
	}
	if s.root != curRoot || s.root.Version()+1 != nextIndex {
		pubErr := model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "applied_index",
			"unexpected root boundary %d before publishing %d", s.root.Version(), nextIndex)
		s.healthy = false
		s.poisonErr = pubErr
		s.stateMu.Unlock()
		return WriteResult{}, pubErr
	}
	s.root = nextRoot
	s.publishedOffset = nextOffset
	s.stateMu.Unlock()

	res := WriteResult{Index: nextIndex, Kind: kind}
	if s.hooks != nil && s.hooks.OnAfterPublishBeforeReturn != nil {
		s.hooks.OnAfterPublishBeforeReturn(res)
	}
	return res, nil
}

func (s *LocalStore) poison(err error) {
	s.stateMu.Lock()
	s.healthy = false
	if s.poisonErr == nil {
		s.poisonErr = err
	}
	s.stateMu.Unlock()
}

func (s *LocalStore) acquireView(exact bool, requestedVersion uint64) (*ReadView, error) {
	if s == nil {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "store", "nil LocalStore")
	}

	s.stateMu.RLock()
	if s.closed {
		s.stateMu.RUnlock()
		return nil, model.NewError(model.ErrIO, model.CategoryStorage, "store", "store is closed")
	}
	if !s.healthy {
		poison := s.poisonErr
		s.stateMu.RUnlock()
		return nil, model.WrapError(model.ErrPoisoned, model.CategoryStorage, "store",
			"store is unhealthy after earlier storage failure", poison)
	}
	if s.root == nil {
		s.stateMu.RUnlock()
		return nil, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "mvcc.root",
			"store holds nil MVCC root")
	}

	capturedRoot := s.root
	targetVer := capturedRoot.Version()
	if exact {
		targetVer = requestedVersion
	}
	if targetVer > capturedRoot.Version() {
		s.stateMu.RUnlock()
		return nil, model.FormatCodedError(model.ErrVersionNotApplied, model.CategoryConsistency, "version",
			"requested version %d exceeds applied boundary %d", targetVer, capturedRoot.Version())
	}
	if targetVer < capturedRoot.RetentionFloor() {
		s.stateMu.RUnlock()
		return nil, model.FormatCodedError(model.ErrVersionCompacted, model.CategoryConsistency, "version",
			"requested version %d precedes retention floor %d", targetVer, capturedRoot.RetentionFloor())
	}

	view := &ReadView{
		root:                 capturedRoot,
		version:              targetVer,
		retentionFloor:       capturedRoot.RetentionFloor(),
		maxKeyBytes:          s.header.MaxKeyBytes,
		maxReadBatchKeys:     s.maxReadBatchKeys,
		maxReadResponseBytes: s.maxReadResponseBytes,
		maxExportBytes:       s.maxExportBytes,
		hooks:                s.hooks,
	}
	s.stateMu.RUnlock()

	if s.hooks != nil && s.hooks.OnAfterReadViewCapture != nil {
		s.hooks.OnAfterReadViewCapture(targetVer)
	}
	return view, nil
}

// AcquireLatest atomically captures a pinned immutable ReadView at the current AppliedIndex.
func (s *LocalStore) AcquireLatest() (*ReadView, error) {
	return s.acquireView(false, 0)
}

// AcquireAt atomically captures a pinned immutable ReadView at exact boundary version (0 <= version <= AppliedIndex).
// Requests exceeding AppliedIndex fail nonblockingly with ERR_VERSION_NOT_APPLIED.
func (s *LocalStore) AcquireAt(version uint64) (*ReadView, error) {
	return s.acquireView(true, version)
}

// Get returns a coherent Phase 02-compatible latest snapshot of key.
// Note: MutationIndex is 0 whenever Found == false (never replaced by a tombstone version).
func (s *LocalStore) Get(key []byte) (ReadResult, error) {
	if s == nil {
		return ReadResult{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "store", "nil LocalStore")
	}
	if err := validateReadKey(key, s.header.MaxKeyBytes); err != nil {
		return ReadResult{}, err
	}
	vr, err := s.GetLatest(key)
	if err != nil {
		return ReadResult{}, err
	}
	return ReadResult{
		Index:         vr.Version,
		Found:         vr.Item.Found,
		Value:         vr.Item.Value,
		MutationIndex: vr.Item.MutationIndex,
	}, nil
}

// GetLatest captures a single latest root and returns version-aware metadata for key.
func (s *LocalStore) GetLatest(key []byte) (VersionedRead, error) {
	if s == nil {
		return VersionedRead{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "store", "nil LocalStore")
	}
	if err := validateReadKey(key, s.header.MaxKeyBytes); err != nil {
		return VersionedRead{}, err
	}
	view, err := s.AcquireLatest()
	if err != nil {
		return VersionedRead{}, err
	}
	return view.Get(key)
}

// GetAt captures one healthy root and reads key at exact historical boundary version.
func (s *LocalStore) GetAt(key []byte, version uint64) (VersionedRead, error) {
	if s == nil {
		return VersionedRead{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "store", "nil LocalStore")
	}
	if err := validateReadKey(key, s.header.MaxKeyBytes); err != nil {
		return VersionedRead{}, err
	}
	view, err := s.AcquireAt(version)
	if err != nil {
		return VersionedRead{}, err
	}
	return view.Get(key)
}

// GetManyLatest captures a single latest root and reads all keys atomically in order.
func (s *LocalStore) GetManyLatest(keys [][]byte) (BatchRead, error) {
	if s == nil {
		return BatchRead{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "store", "nil LocalStore")
	}
	if err := validateBatchKeys(keys, s.maxReadBatchKeys, s.header.MaxKeyBytes); err != nil {
		return BatchRead{}, err
	}
	view, err := s.AcquireLatest()
	if err != nil {
		return BatchRead{}, err
	}
	return view.GetMany(keys)
}

// GetManyAt captures one healthy root and reads all keys atomically at exact boundary version.
func (s *LocalStore) GetManyAt(keys [][]byte, version uint64) (BatchRead, error) {
	if s == nil {
		return BatchRead{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "store", "nil LocalStore")
	}
	if err := validateBatchKeys(keys, s.maxReadBatchKeys, s.header.MaxKeyBytes); err != nil {
		return BatchRead{}, err
	}
	view, err := s.AcquireAt(version)
	if err != nil {
		return BatchRead{}, err
	}
	return view.GetMany(keys)
}

// Status returns synchronized operational metadata of the LocalStore without
// blocking on active disk I/O.
func (s *LocalStore) Status() StoreStatus {
	if s == nil {
		return StoreStatus{}
	}
	s.stateMu.RLock()
	defer s.stateMu.RUnlock()

	var applied, floor, totalRecs uint64
	var liveCount, distinctKeys int
	if s.root != nil {
		applied = s.root.Version()
		floor = s.root.RetentionFloor()
		liveCount = s.root.LiveCount()
		distinctKeys = s.root.DistinctKeyCount()
		totalRecs = s.root.TotalRecords()
	}
	st := StoreStatus{
		StoreID:              s.header.StoreID,
		Healthy:              s.healthy,
		Closed:               s.closed,
		FormatVersion:        s.header.Version,
		SupportsTransactions: s.header.SupportsTransactions(),
		AppliedIndex:         applied,
		RetentionFloor:       floor,
		EntryCount:           liveCount,
		DistinctKeys:         distinctKeys,
		TotalRecords:         totalRecs,
		JournalOffset:        s.publishedOffset,
		MaxKeyBytes:          s.header.MaxKeyBytes,
		MaxValueBytes:        s.header.MaxValueBytes,
		TransactionLimit:     s.header.TransactionLimit,
		MaxAssertions:        s.header.MaxAssertions,
		MaxMutations:         s.header.MaxMutations,
		MaxReadBatchKeys:     s.maxReadBatchKeys,
		MaxReadResponseBytes: s.maxReadResponseBytes,
		SnapshotPolicy:       phase04SnapshotPolicy,
	}
	if s.poisonErr != nil {
		st.LastFailureErr = s.poisonErr.Error()
	}
	return st
}

// Close serializes with active writes, prevents future admission, closes local.wal,
// and releases LOCK. Previously acquired ReadViews remain independently readable.
// Repeated calls to Close are idempotent.
func (s *LocalStore) Close() error {
	if s == nil {
		return nil
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	s.stateMu.Lock()
	if s.closed {
		s.stateMu.Unlock()
		return nil
	}
	s.closed = true
	s.stateMu.Unlock()

	var closeErr error
	if s.walFile != nil {
		if err := s.walFile.Close(); err != nil {
			closeErr = errors.Join(closeErr, model.WrapError(model.ErrIO, model.CategoryStorage, "wal.close", "failed closing journal", err))
		}
		s.walFile = nil
	}
	if s.lock != nil {
		if err := s.lock.Close(); err != nil {
			closeErr = errors.Join(closeErr, model.WrapError(model.ErrIO, model.CategoryStorage, "lock.close", "failed releasing LOCK", err))
		}
		s.lock = nil
	}
	return closeErr
}
