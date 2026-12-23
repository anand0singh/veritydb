package storage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"veritydb/internal/model"
	"veritydb/internal/storage/journal"
	"veritydb/internal/storage/mvcc"
	"veritydb/internal/transaction"
)

// Execute structurally validates cmd against the store's persisted VDBLOC02 semantic
// limits, evaluates predicates and checked mutations atomically against the preceding
// root under the serialized writer lock, durably appends and syncs one VL02 KindTxn
// frame, and atomically publishes the new immutable root before returning TerminalResult.
//
// Phase 04 Note: ClientID and Sequence are validated and persisted verbatim, but identical
// submissions are NOT deduplicated locally (deduplication begins in Phase 08).
func (s *LocalStore) Execute(ctx context.Context, cmd model.UserCommand) (transaction.TerminalResult, error) {
	return s.executeCommon(ctx, &cmd, nil)
}

// ExecuteBytes decodes canonical VDBC v1 UserTxn bytes strictly under the store's
// persisted VDBLOC02 semantic limits and executes them identically to Execute.
func (s *LocalStore) ExecuteBytes(ctx context.Context, canonical []byte) (transaction.TerminalResult, error) {
	return s.executeCommon(ctx, nil, canonical)
}

func (s *LocalStore) executeCommon(ctx context.Context, cmdPtr *model.UserCommand, rawCanonical []byte) (transaction.TerminalResult, error) {
	if s == nil {
		return transaction.TerminalResult{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "store", "nil LocalStore")
	}
	if ctx != nil && ctx.Err() != nil {
		return transaction.TerminalResult{}, model.WrapError(model.ErrCanceled, model.CategoryCanceled, "ctx",
			"transaction canceled before admission", ctx.Err())
	}

	// Fast lifecycle & format-capability check before validating or locking writeMu.
	s.stateMu.RLock()
	closed := s.closed
	healthy := s.healthy
	poison := s.poisonErr
	s.stateMu.RUnlock()

	if closed {
		return transaction.TerminalResult{}, model.NewError(model.ErrIO, model.CategoryStorage, "store", "store is closed")
	}
	if !healthy {
		return transaction.TerminalResult{}, model.WrapError(model.ErrPoisoned, model.CategoryStorage, "store",
			"store is unhealthy after earlier storage failure; close and reopen to recover", poison)
	}
	if !s.header.SupportsTransactions() {
		return transaction.TerminalResult{}, model.FormatCodedError(model.ErrUpgradeRequired, model.CategoryCompatibility, "format_version",
			"journal format version %d does not support transactions; run local upgrade to VDBLOC02", s.header.Version)
	}

	// Acquire owned normalized command and canonical wire bytes outside writeMu.
	var normCmd model.UserCommand
	var canonicalBytes []byte
	var err error

	if cmdPtr != nil {
		normCmd, err = model.ValidateUserCommand(*cmdPtr, s.txnLimits)
		if err != nil {
			return transaction.TerminalResult{}, err
		}
		canonicalBytes, err = model.EncodeUserCommand(normCmd, s.txnLimits)
		if err != nil {
			return transaction.TerminalResult{}, err
		}
	} else {
		if len(rawCanonical) > s.txnLimits.MaxCommandBytes {
			return transaction.TerminalResult{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "command_bytes",
				"canonical command length %d exceeds persisted limit %d", len(rawCanonical), s.txnLimits.MaxCommandBytes)
		}
		rawOwned := make([]byte, len(rawCanonical))
		copy(rawOwned, rawCanonical)
		normCmd, err = model.DecodeUserCommand(rawOwned, s.txnLimits)
		if err != nil {
			return transaction.TerminalResult{}, err
		}
		canonicalBytes, err = model.EncodeUserCommand(normCmd, s.txnLimits)
		if err != nil {
			return transaction.TerminalResult{}, err
		}
		if !bytes.Equal(canonicalBytes, rawOwned) {
			return transaction.TerminalResult{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "canonical",
				"command bytes are not canonical VDBC encoding")
		}
	}

	if s.hooks != nil && s.hooks.OnAfterTxnInputCopy != nil {
		s.hooks.OnAfterTxnInputCopy(normCmd)
	}

	// Serialize with Put, Delete, and Close via writeMu.
	s.writeMu.Lock()
	defer s.writeMu.Unlock()

	if ctx != nil && ctx.Err() != nil {
		return transaction.TerminalResult{}, model.WrapError(model.ErrCanceled, model.CategoryCanceled, "ctx",
			"transaction canceled before durable write", ctx.Err())
	}

	s.stateMu.RLock()
	closed = s.closed
	healthy = s.healthy
	curRoot := s.root
	poison = s.poisonErr
	s.stateMu.RUnlock()

	if closed {
		return transaction.TerminalResult{}, model.NewError(model.ErrIO, model.CategoryStorage, "store", "store is closed")
	}
	if !healthy {
		return transaction.TerminalResult{}, model.WrapError(model.ErrPoisoned, model.CategoryStorage, "store",
			"store is unhealthy after earlier storage failure; close and reopen to recover", poison)
	}
	if curRoot == nil {
		return transaction.TerminalResult{}, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "mvcc.root",
			"store holds nil MVCC root")
	}

	nextIndex, err := curRoot.NextVersion()
	if err != nil {
		return transaction.TerminalResult{}, err
	}

	if s.hooks != nil && s.hooks.OnBeforeTxnPrepare != nil {
		s.hooks.OnBeforeTxnPrepare(curRoot.Version(), normCmd)
	}

	prep, err := transaction.Prepare(curRoot, nextIndex, normCmd, s.txnLimits)
	if err != nil {
		return transaction.TerminalResult{}, err
	}

	frame, err := journal.EncodeTxnFrame(s.header, nextIndex, canonicalBytes)
	if err != nil {
		return transaction.TerminalResult{}, err
	}
	nextOffset, err := journal.CheckedAddInt64Offset(s.journalOffset, int64(len(frame)))
	if err != nil {
		return transaction.TerminalResult{}, err
	}

	if s.hooks != nil && s.hooks.OnAfterTxnPrepareBeforeAppend != nil {
		s.hooks.OnAfterTxnPrepareBeforeAppend(prep.Result.Clone(), len(frame))
	}
	if s.hooks != nil && s.hooks.OnBeforeTxnAppend != nil {
		s.hooks.OnBeforeTxnAppend(prep.Result.Clone())
	}

	// Irreversible durability boundary: once WriteAll starts, ctx cancellation must not
	// abort midway or suppress post-sync root publication.
	nWritten, writeErr := journal.WriteAll(s.walFile, frame)
	if writeErr != nil {
		s.poison(writeErr)
		return transaction.TerminalResult{}, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "wal.write",
			fmt.Sprintf("transaction write failed at offset %d (wrote %d of %d bytes); outcome uncertain", s.journalOffset, nWritten, len(frame)), writeErr)
	}
	if nWritten != len(frame) {
		invErr := model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "wal.write",
			"WriteAll wrote %d bytes, expected %d", nWritten, len(frame))
		s.poison(invErr)
		return transaction.TerminalResult{}, invErr
	}
	s.journalOffset = nextOffset

	if s.hooks != nil && s.hooks.OnAfterTxnAppendBeforeSync != nil {
		s.hooks.OnAfterTxnAppendBeforeSync(prep.Result.Clone(), nextOffset)
	}

	if err := s.walFile.Sync(); err != nil {
		syncErr := model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "wal.sync",
			"journal sync failed after transaction frame write; outcome uncertain", err)
		s.poison(syncErr)
		return transaction.TerminalResult{}, syncErr
	}

	if s.hooks != nil && s.hooks.OnAfterTxnSyncBeforePublish != nil {
		s.hooks.OnAfterTxnSyncBeforePublish(prep.Result.Clone())
	}

	// Atomically publish nextRoot + boundary under stateMu.Lock() without truncating durable WAL on failure.
	s.stateMu.Lock()
	if s.closed || !s.healthy {
		s.stateMu.Unlock()
		return transaction.TerminalResult{}, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "store",
			"store closed or poisoned before transaction publication")
	}
	if s.hooks != nil && s.hooks.OnBeforePublishCheck != nil {
		if pubErr := s.hooks.OnBeforePublishCheck(curRoot, prep.NextRoot); pubErr != nil {
			s.healthy = false
			s.poisonErr = pubErr
			s.stateMu.Unlock()
			return transaction.TerminalResult{}, pubErr
		}
	}
	if s.root != curRoot || s.root.Version()+1 != nextIndex {
		pubErr := model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "applied_index",
			"unexpected root boundary %d before publishing txn %d", s.root.Version(), nextIndex)
		s.healthy = false
		s.poisonErr = pubErr
		s.stateMu.Unlock()
		return transaction.TerminalResult{}, pubErr
	}
	s.root = prep.NextRoot
	s.publishedOffset = nextOffset
	s.stateMu.Unlock()

	res := prep.Result.Clone()
	if s.hooks != nil && s.hooks.OnAfterExecutePublishBeforeReturn != nil {
		s.hooks.OnAfterExecutePublishBeforeReturn(res.Clone())
	}
	return res, nil
}

// UpgradeOptions configures explicit offline v1 -> v2 journal format upgrade.
type UpgradeOptions struct {
	ExpectedStoreID *journal.StoreID
	Limits          *model.Limits // Optional v2 bounds; if nil, derives safe defaults preserving v1 key/val limits
	MaxExportBytes  int
	FS              journal.FS
	Hooks           *TestHooks
}

// UpgradeOutcome classifies the result of UpgradeLocal.
type UpgradeOutcome string

const (
	UpgradeOutcomeUpgraded       UpgradeOutcome = "UPGRADED"
	UpgradeOutcomeAlreadyV2      UpgradeOutcome = "ALREADY_V2"
	UpgradeOutcomeRepairRequired UpgradeOutcome = "REPAIR_REQUIRED"
)

// UpgradeReport summarizes an explicit offline format upgrade attempt.
type UpgradeReport struct {
	Outcome               UpgradeOutcome
	StoreID               journal.StoreID
	PreviousFormatVersion uint16
	NewFormatVersion      uint16
	AppliedIndex          uint64
	ValidRecords          uint64
	OriginalSize          int64
	NewSize               int64
	TransactionLimit      uint32
	MaxAssertions         uint16
	MaxMutations          uint16
	DiagDigestSHA256      [32]byte
	HistoryDigestSHA256   [32]byte
	AlreadyUpgraded       bool
	OutcomeUncertain      bool
}

// UpgradeLocal explicitly upgrades an existing clean VDBLOC01 store in dir to VDBLOC02
// under exclusive directory ownership (LOCK) using copy-verify-rename-syncDir-reverify.
// It never touches LOCK, refuses torn tails with ErrRepairRequired, and is idempotent on clean v2 stores.
func UpgradeLocal(dir string, opts UpgradeOptions) (UpgradeReport, error) {
	cleanedDir, err := cleanValidateDir(dir)
	if err != nil {
		return UpgradeReport{}, err
	}
	if _, err := resolveMaxExportBytes(opts.MaxExportBytes); err != nil {
		return UpgradeReport{}, err
	}
	if opts.Limits != nil {
		if err := opts.Limits.Validate(); err != nil {
			return UpgradeReport{}, err
		}
	}
	if opts.ExpectedStoreID != nil && opts.ExpectedStoreID.IsZero() {
		return UpgradeReport{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "expected_store_id", "all-zero store_id prohibited")
	}

	fsys := resolveFS(opts.FS)
	if err := fsys.OpenDirChecked(cleanedDir); err != nil {
		return UpgradeReport{}, err
	}

	lockPath := filepath.Join(cleanedDir, lockFileName)
	lock, err := fsys.AcquireLock(lockPath, false)
	if err != nil {
		return UpgradeReport{}, err
	}
	defer func() {
		if lock != nil {
			_ = lock.Close()
		}
	}()

	if err := checkExistingStoreDirFiles(fsys, cleanedDir); err != nil {
		return UpgradeReport{}, err
	}

	walPath := filepath.Join(cleanedDir, walFileName)
	walFile, err := fsys.OpenFile(walPath, os.O_RDONLY, 0)
	if err != nil {
		return UpgradeReport{}, err
	}
	defer func() {
		if walFile != nil {
			_ = walFile.Close()
		}
	}()

	info, err := walFile.Stat()
	if err != nil {
		return UpgradeReport{}, model.WrapError(model.ErrIO, model.CategoryStorage, "wal.stat", "failed stating authoritative journal", err)
	}
	origSize := info.Size()

	origBuilder := mvcc.NewBuilder()
	var origLimits model.Limits
	var haveLimits bool
	origScan := journal.ScanReaderChecked(walFile, origSize, model.HardMaxKeyBytes, model.HardMaxValueBytes,
		func(hdr journal.Header) error {
			if err := validateUpgradeHeaderExpectations(hdr, opts.ExpectedStoreID, opts.Limits); err != nil {
				return err
			}
			var lerr error
			origLimits, lerr = hdr.SemanticLimits()
			if lerr != nil {
				return lerr
			}
			haveLimits = true
			return nil
		},
		func(rec journal.Record) error {
			if !haveLimits {
				return model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "replay", "missing header limits")
			}
			return applyRecordToBuilder(origBuilder, origLimits, rec, opts.Hooks)
		})

	rep := UpgradeReport{
		StoreID:               origScan.Header.StoreID,
		PreviousFormatVersion: origScan.Header.Version,
		AppliedIndex:          origScan.LastValidIndex,
		ValidRecords:          origScan.ValidRecords,
		OriginalSize:          origSize,
	}

	if origScan.Status == journal.ScanIncompleteTail {
		rep.Outcome = UpgradeOutcomeRepairRequired
		return rep, model.FormatCodedError(model.ErrRepairRequired, model.CategoryStorage, "wal.tail",
			"incomplete journal tail (%d bytes at offset %d); repair via OpenLocal before running upgrade", origScan.DiscardBytes, origScan.ValidEndOffset)
	}
	if origScan.Status != journal.ScanCleanEOF {
		return rep, origScan.Err
	}
	if origScan.ValidEndOffset != origSize {
		return rep, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "wal.size",
			"validated journal end %d disagrees with file size %d", origScan.ValidEndOffset, origSize)
	}

	origRoot, err := origBuilder.Freeze()
	if err != nil {
		return rep, err
	}
	origDiagDigest, origHistDigest, err := computeRootStreamingDigests(origRoot)
	if err != nil {
		return rep, err
	}
	rep.DiagDigestSHA256 = origDiagDigest
	rep.HistoryDigestSHA256 = origHistDigest

	if origScan.Header.Version == journal.FormatVersion2 {
		if err := walFile.Close(); err != nil {
			walFile = nil
			return rep, model.WrapError(model.ErrIO, model.CategoryStorage, "wal.close", "failed closing verified v2 journal", err)
		}
		walFile = nil
		rep.Outcome = UpgradeOutcomeAlreadyV2
		rep.NewFormatVersion = journal.FormatVersion2
		rep.NewSize = origSize
		rep.TransactionLimit = origScan.Header.TransactionLimit
		rep.MaxAssertions = origScan.Header.MaxAssertions
		rep.MaxMutations = origScan.Header.MaxMutations
		rep.AlreadyUpgraded = true
		return rep, nil
	}

	if origScan.Header.Version != journal.FormatVersion1 {
		return rep, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "header.version",
			"unsupported source format version %d for upgrade", origScan.Header.Version)
	}

	targetLimits, err := deriveTargetV2Limits(origScan.Header, opts.Limits)
	if err != nil {
		return rep, err
	}
	v2Hdr, err := journal.HeaderFromLimits(journal.FormatVersion2, origScan.Header.StoreID, targetLimits)
	if err != nil {
		return rep, err
	}
	v2HdrBytes, err := journal.EncodeHeader(v2Hdr)
	if err != nil {
		return rep, err
	}

	if opts.Hooks != nil && opts.Hooks.OnBeforeUpgradeStagingCreate != nil {
		opts.Hooks.OnBeforeUpgradeStagingCreate()
	}

	upgradePath := filepath.Join(cleanedDir, upgradeFileName)
	upgradeFile, err := fsys.OpenFile(upgradePath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return rep, err
	}
	upgradeClosed := false
	defer func() {
		if !upgradeClosed && upgradeFile != nil {
			_ = upgradeFile.Close()
		}
	}()

	if _, err := journal.WriteAll(upgradeFile, v2HdrBytes); err != nil {
		return rep, err
	}
	if opts.Hooks != nil && opts.Hooks.OnAfterUpgradeHeaderWrite != nil {
		opts.Hooks.OnAfterUpgradeHeaderWrite()
	}

	// Stream exact legacy suffix bytes [64..origSize) into local.wal.upgrade without full-file buffering.
	if _, err := walFile.Seek(journal.HeaderSize, io.SeekStart); err != nil {
		return rep, model.WrapError(model.ErrIO, model.CategoryStorage, "wal.seek", "failed seeking authoritative v1 suffix", err)
	}
	origSuffixHasher := sha256.New()
	expectedSuffixLen := origSize - journal.HeaderSize
	copiedSuffix, err := streamCopyExact(walFile, upgradeFile, origSuffixHasher, expectedSuffixLen)
	if err != nil {
		return rep, err
	}
	if copiedSuffix != expectedSuffixLen {
		return rep, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "upgrade.copy",
			"copied %d suffix bytes, expected %d", copiedSuffix, expectedSuffixLen)
	}
	var wantSuffixSHA [32]byte
	copy(wantSuffixSHA[:], origSuffixHasher.Sum(nil))

	if err := walFile.Close(); err != nil {
		walFile = nil
		return rep, model.WrapError(model.ErrIO, model.CategoryStorage, "wal.close", "failed closing v1 journal handle", err)
	}
	walFile = nil

	if opts.Hooks != nil && opts.Hooks.OnAfterUpgradeCopyBeforeSync != nil {
		opts.Hooks.OnAfterUpgradeCopyBeforeSync()
	}
	if err := upgradeFile.Sync(); err != nil {
		return rep, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "upgrade.sync",
			"failed syncing staged v2 journal", err)
	}
	if opts.Hooks != nil && opts.Hooks.OnAfterUpgradeSyncBeforeClose != nil {
		opts.Hooks.OnAfterUpgradeSyncBeforeClose()
	}
	if err := upgradeFile.Close(); err != nil {
		upgradeClosed = true
		return rep, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "upgrade.close",
			"failed closing staged v2 journal", err)
	}
	upgradeClosed = true

	if opts.Hooks != nil && opts.Hooks.OnBeforeUpgradeVerify != nil {
		opts.Hooks.OnBeforeUpgradeVerify()
	}

	// Verify candidate file via raw suffix hash + v2 scanner + MVCC replay equivalence prior to replacement.
	if err := verifyCandidateV2File(fsys, upgradePath, v2Hdr, origSize, origScan.ValidRecords, origScan.LastValidIndex, wantSuffixSHA, origDiagDigest, origHistDigest); err != nil {
		return rep, err
	}

	if opts.Hooks != nil && opts.Hooks.OnBeforeUpgradeRename != nil {
		opts.Hooks.OnBeforeUpgradeRename()
	}
	if err := fsys.RenameReplace(upgradePath, walPath); err != nil {
		return rep, err
	}

	// From this point on, directory persistence / reopen errors leave upgrade outcome uncertain.
	rep.OutcomeUncertain = true
	if opts.Hooks != nil && opts.Hooks.OnAfterUpgradeRenameBeforeDir != nil {
		opts.Hooks.OnAfterUpgradeRenameBeforeDir()
	}
	if err := fsys.SyncDir(cleanedDir); err != nil {
		return rep, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "upgrade.sync_dir",
			"directory synchronization failed after v2 replace; actual authoritative journal format is uncertain", err)
	}
	if opts.Hooks != nil && opts.Hooks.OnAfterUpgradeDirSyncBeforeReopen != nil {
		opts.Hooks.OnAfterUpgradeDirSyncBeforeReopen()
	}

	if err := verifyCandidateV2File(fsys, walPath, v2Hdr, origSize, origScan.ValidRecords, origScan.LastValidIndex, wantSuffixSHA, origDiagDigest, origHistDigest); err != nil {
		return rep, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "upgrade.reverify",
			"failed validating authoritative local.wal after upgrade install", err)
	}

	rep.Outcome = UpgradeOutcomeUpgraded
	rep.OutcomeUncertain = false
	rep.NewFormatVersion = journal.FormatVersion2
	rep.NewSize = origSize
	rep.TransactionLimit = v2Hdr.TransactionLimit
	rep.MaxAssertions = v2Hdr.MaxAssertions
	rep.MaxMutations = v2Hdr.MaxMutations
	if opts.Hooks != nil && opts.Hooks.OnAfterUpgradeVerifyBeforeReturn != nil {
		opts.Hooks.OnAfterUpgradeVerifyBeforeReturn(rep)
	}
	return rep, nil
}

func validateUpgradeHeaderExpectations(hdr journal.Header, expectedID *journal.StoreID, targetLimits *model.Limits) error {
	if expectedID != nil && hdr.StoreID != *expectedID {
		return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "expected_store_id",
			"store identity mismatch: found %s, expected %s", hdr.StoreID.String(), expectedID.String())
	}
	if targetLimits != nil {
		if hdr.MaxKeyBytes != uint32(targetLimits.MaxKeyBytes) || hdr.MaxValueBytes != uint32(targetLimits.MaxValueBytes) {
			return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "limits",
				"persisted limits (key=%d, value=%d) incompatible with requested limits (key=%d, value=%d)",
				hdr.MaxKeyBytes, hdr.MaxValueBytes, targetLimits.MaxKeyBytes, targetLimits.MaxValueBytes)
		}
		if hdr.Version == journal.FormatVersion2 {
			return validateHeaderExpectations(hdr, expectedID, targetLimits)
		}
	}
	return nil
}

func deriveTargetV2Limits(v1 journal.Header, requested *model.Limits) (model.Limits, error) {
	if requested != nil {
		out := *requested
		if err := out.Validate(); err != nil {
			return model.Limits{}, err
		}
		return out, nil
	}
	minCmd := 42 + int(v1.MaxKeyBytes) + int(v1.MaxValueBytes)
	if minCmd < 64 {
		minCmd = 64
	}
	txLim := model.DefaultMaxCommandBytes
	if minCmd > txLim {
		txLim = minCmd
	}
	out := model.Limits{
		MaxKeyBytes:      int(v1.MaxKeyBytes),
		MaxValueBytes:    int(v1.MaxValueBytes),
		MaxAssertions:    model.DefaultMaxAssertions,
		MaxMutations:     model.DefaultMaxMutations,
		MaxCommandBytes:  txLim,
		MaxReadBatchKeys: model.DefaultMaxReadBatchKeys,
		MaxScanKeys:      model.DefaultMaxScanKeys,
	}
	if err := out.Validate(); err != nil {
		return model.Limits{}, err
	}
	return out, nil
}

func streamCopyExact(src journal.File, dst journal.File, srcHasher io.Writer, expectedBytes int64) (int64, error) {
	buf := make([]byte, 64*1024)
	var total int64
	zeroReads := 0
	for {
		n, rerr := src.Read(buf)
		if n < 0 || n > len(buf) {
			return total, model.FormatCodedError(model.ErrIO, model.CategoryStorage, "upgrade.copy",
				"impossible source read count %d", n)
		}
		if n > 0 {
			if total+int64(n) > expectedBytes {
				return total, model.NewError(model.ErrCorruption, model.CategoryCorruption, "upgrade.copy",
					"source journal grew beyond verified byte boundary during upgrade")
			}
			_, _ = srcHasher.Write(buf[:n])
			nw, werr := journal.WriteAll(dst, buf[:n])
			if werr != nil {
				return total + int64(nw), werr
			}
			total += int64(n)
			zeroReads = 0
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			return total, model.WrapError(model.ErrIO, model.CategoryStorage, "upgrade.copy",
				"I/O error streaming legacy journal suffix", rerr)
		}
		if n == 0 {
			zeroReads++
			if zeroReads > 8 {
				return total, model.NewError(model.ErrIO, model.CategoryStorage, "upgrade.copy",
					"source journal reader made zero progress")
			}
		}
	}
	return total, nil
}

func computeRootStreamingDigests(root *mvcc.Root) (diagDigest [32]byte, histDigest [32]byte, err error) {
	boundary := root.Version()
	items, err := root.SnapshotAt(boundary)
	if err != nil {
		return diagDigest, histDigest, err
	}
	// Stream VDB-DIAG-01 directly into SHA-256 so arbitrarily large stores verify in O(1) memory.
	dh := sha256.New()
	_, _ = dh.Write([]byte(DiagnosticMagic))
	var tmp [16]byte
	tmp[0] = byte(boundary >> 56)
	tmp[1] = byte(boundary >> 48)
	tmp[2] = byte(boundary >> 40)
	tmp[3] = byte(boundary >> 32)
	tmp[4] = byte(boundary >> 24)
	tmp[5] = byte(boundary >> 16)
	tmp[6] = byte(boundary >> 8)
	tmp[7] = byte(boundary)
	cnt := uint64(len(items))
	tmp[8] = byte(cnt >> 56)
	tmp[9] = byte(cnt >> 48)
	tmp[10] = byte(cnt >> 40)
	tmp[11] = byte(cnt >> 32)
	tmp[12] = byte(cnt >> 24)
	tmp[13] = byte(cnt >> 16)
	tmp[14] = byte(cnt >> 8)
	tmp[15] = byte(cnt)
	_, _ = dh.Write(tmp[:])
	for _, it := range items {
		kl := uint32(len(it.Key))
		vl := uint32(len(it.Value))
		mv := it.MutationVersion
		tmp[0] = byte(kl >> 24)
		tmp[1] = byte(kl >> 16)
		tmp[2] = byte(kl >> 8)
		tmp[3] = byte(kl)
		tmp[4] = byte(vl >> 24)
		tmp[5] = byte(vl >> 16)
		tmp[6] = byte(vl >> 8)
		tmp[7] = byte(vl)
		tmp[8] = byte(mv >> 56)
		tmp[9] = byte(mv >> 48)
		tmp[10] = byte(mv >> 40)
		tmp[11] = byte(mv >> 32)
		tmp[12] = byte(mv >> 24)
		tmp[13] = byte(mv >> 16)
		tmp[14] = byte(mv >> 8)
		tmp[15] = byte(mv)
		_, _ = dh.Write(tmp[:])
		_, _ = dh.Write(it.Key)
		_, _ = dh.Write(it.Value)
	}
	copy(diagDigest[:], dh.Sum(nil))

	rv, err := mvcc.NewReadView(root, mvcc.ReadViewOptions{Version: &boundary})
	if err != nil {
		return diagDigest, histDigest, err
	}
	hSum, err := rv.ExportHistoryTo(io.Discard)
	if err != nil {
		return diagDigest, histDigest, err
	}
	histDigest = hSum.SHA256
	return diagDigest, histDigest, nil
}

func verifyCandidateV2File(
	fsys journal.FS,
	path string,
	wantHdr journal.Header,
	wantSize int64,
	wantRecords uint64,
	wantLastIndex uint64,
	wantSuffixSHA [32]byte,
	wantDiagDigest [32]byte,
	wantHistDigest [32]byte,
) error {
	f, err := fsys.OpenFile(path, os.O_RDONLY, 0)
	if err != nil {
		return err
	}
	defer func() {
		_ = f.Close()
	}()

	st, err := f.Stat()
	if err != nil {
		return model.WrapError(model.ErrIO, model.CategoryStorage, "upgrade.verify", "failed stating v2 candidate", err)
	}
	if st.Size() != wantSize {
		return model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "upgrade.verify",
			"v2 candidate size %d != expected %d", st.Size(), wantSize)
	}

	if _, err := f.Seek(journal.HeaderSize, io.SeekStart); err != nil {
		return model.WrapError(model.ErrIO, model.CategoryStorage, "upgrade.verify", "failed seeking v2 suffix", err)
	}
	candHasher := sha256.New()
	buf := make([]byte, 64*1024)
	var readBytes int64
	for {
		n, rerr := f.Read(buf)
		if n < 0 || n > len(buf) {
			return model.FormatCodedError(model.ErrIO, model.CategoryStorage, "upgrade.verify",
				"impossible candidate read count %d", n)
		}
		if n > 0 {
			_, _ = candHasher.Write(buf[:n])
			readBytes += int64(n)
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				break
			}
			return model.WrapError(model.ErrIO, model.CategoryStorage, "upgrade.verify", "error hashing v2 suffix", rerr)
		}
		if n == 0 {
			return model.NewError(model.ErrIO, model.CategoryStorage, "upgrade.verify", "zero-progress hashing v2 suffix")
		}
	}
	if readBytes != wantSize-journal.HeaderSize {
		return model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "upgrade.verify",
			"hashed suffix length %d != expected %d", readBytes, wantSize-journal.HeaderSize)
	}
	var gotSuffixSHA [32]byte
	copy(gotSuffixSHA[:], candHasher.Sum(nil))
	if gotSuffixSHA != wantSuffixSHA {
		return model.NewError(model.ErrCorruption, model.CategoryCorruption, "upgrade.verify",
			"upgraded v2 legacy suffix SHA-256 diverges from authoritative source suffix")
	}

	if err := journal.ReadSeekReset(f); err != nil {
		return err
	}
	candBuilder := mvcc.NewBuilder()
	var candLimits model.Limits
	var haveLimits bool
	scanRes := journal.ScanReaderChecked(f, st.Size(), model.HardMaxKeyBytes, model.HardMaxValueBytes,
		func(hdr journal.Header) error {
			if hdr != wantHdr {
				return model.NewError(model.ErrCorruption, model.CategoryCorruption, "upgrade.verify",
					"upgraded file header does not match target VDBLOC02 header")
			}
			var lerr error
			candLimits, lerr = hdr.SemanticLimits()
			if lerr != nil {
				return lerr
			}
			haveLimits = true
			return nil
		},
		func(rec journal.Record) error {
			if !haveLimits {
				return model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "upgrade.verify", "missing header limits")
			}
			return applyRecordToBuilder(candBuilder, candLimits, rec, nil)
		})
	if scanRes.Status != journal.ScanCleanEOF {
		return model.WrapError(model.ErrCorruption, model.CategoryCorruption, "upgrade.verify",
			fmt.Sprintf("v2 candidate scan status=%s (%s)", scanRes.Status, scanRes.Reason), scanRes.Err)
	}
	if scanRes.ValidEndOffset != wantSize || scanRes.ValidRecords != wantRecords || scanRes.LastValidIndex != wantLastIndex {
		return model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "upgrade.verify",
			"v2 candidate boundary mismatch: end=%d/%d recs=%d/%d idx=%d/%d",
			scanRes.ValidEndOffset, wantSize, scanRes.ValidRecords, wantRecords, scanRes.LastValidIndex, wantLastIndex)
	}
	candRoot, err := candBuilder.Freeze()
	if err != nil {
		return err
	}
	gotDiag, gotHist, err := computeRootStreamingDigests(candRoot)
	if err != nil {
		return err
	}
	if gotDiag != wantDiagDigest || gotHist != wantHistDigest {
		return model.NewError(model.ErrCorruption, model.CategoryCorruption, "upgrade.verify",
			"upgraded v2 MVCC diagnostic digests diverge from v1 logical state")
	}
	return nil
}
