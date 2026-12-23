package clientsession

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"veritydb/internal/config"
	"veritydb/internal/fsutil"
	"veritydb/internal/model"
	"veritydb/internal/session"
)

// Options configures optional filesystem, randomness, and test checkpoint hooks on Store.
type Options struct {
	FS         fsutil.FS
	RandReader io.Reader
	// OnStage is an optional test-only hook invoked at atomic persistence checkpoints
	// ("pending_synced", "result_before_rename", "result_synced", "ack_before_rename", "ack_synced").
	OnStage func(stage string, rec FileRecord)
}

func (o Options) normalized() (fsutil.FS, io.Reader) {
	fsys := o.FS
	if fsys == nil {
		fsys = fsutil.OSFS{}
	}
	rr := o.RandReader
	if rr == nil {
		rr = rand.Reader
	}
	return fsys, rr
}

// StatusView is the safe summary returned by Store.Status without exposing raw command payload bytes.
type StatusView struct {
	ClusterID       string `json:"cluster_id"`
	ClusterDigest   string `json:"cluster_digest"`
	SemanticsEpoch  uint16 `json:"semantics_epoch"`
	ClientID        string `json:"client_id"`
	State           string `json:"state"`
	Generation      uint64 `json:"generation"`
	NextSequence    uint64 `json:"next_sequence"`
	SlotSequence    uint64 `json:"slot_sequence"`
	CommandSHA256   string `json:"command_sha256,omitempty"`
	HasResult       bool   `json:"has_result"`
	ResultSHA256    string `json:"result_sha256,omitempty"`
	OriginalVersion uint64 `json:"original_version,omitempty"`
	ResultCode      string `json:"result_code,omitempty"`
}

// PendingCommand holds an owned copy of the exact canonical command bytes saved in PENDING.
type PendingCommand struct {
	ClientID      model.ClientID
	Sequence      model.Sequence
	CommandSHA256 model.Fingerprint
	CommandBytes  []byte
	Command       model.UserCommand
}

// SavedResult holds an owned copy of a verified durable RESULT_READY outcome.
type SavedResult struct {
	ClientID      model.ClientID
	Sequence      model.Sequence
	NextSequence  uint64
	CommandSHA256 model.Fingerprint
	ResultSHA256  [32]byte
	ResultBytes   []byte
	Result        session.AcceptedResult
}

// Store owns one client session directory via a stable non-replaced session.lock
// and atomically replaced session.bin. All public methods are serialized under mu.
type Store struct {
	mu            sync.Mutex
	dir           string
	fs            fsutil.FS
	lock          fsutil.LockHandle
	clusterID     model.ClusterID
	clusterDigest [32]byte
	limits        model.Limits
	onStage       func(stage string, rec FileRecord)

	current  FileRecord
	tempSeq  uint64
	closed   bool
	poisoned error
}

// Init explicitly creates a new exclusive durable client session directory with a freshly
// generated cryptographically random ClientID in state IDLE at sequence 1.
// Refuses existing files, symlinks, or reinitialization.
func Init(dir string, cfg config.ClusterConfig, opts Options) (*Store, error) {
	cleanDir, err := fsutil.CleanValidateDir(dir)
	if err != nil {
		return nil, err
	}
	cDig, err := config.ClusterIdentityDigest(cfg)
	if err != nil {
		return nil, err
	}
	if err := cfg.Limits.Validate(); err != nil {
		return nil, err
	}
	fsys, rr := opts.normalized()

	var cid model.ClientID
	for attempt := 0; attempt < 8; attempt++ {
		if _, rerr := io.ReadFull(rr, cid[:]); rerr != nil {
			return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "client_id",
				"failed reading cryptographic randomness for new client_id", rerr)
		}
		if !cid.IsZero() {
			break
		}
	}
	if cid.IsZero() {
		return nil, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "client_id",
			"random source failed to produce non-zero client_id")
	}

	createdDir, err := fsys.EnsureDir(cleanDir, 0o700)
	if err != nil {
		return nil, err
	}
	entries, err := fsys.ReadDirNames(cleanDir)
	if err != nil {
		return nil, err
	}
	if len(entries) > 0 {
		return nil, model.FormatCodedError(model.ErrAlreadyExists, model.CategoryStorage, "dir",
			"refusing session init on non-empty directory (%d entries; preserve for inspection)", len(entries))
	}

	lockHandle, err := fsys.AcquireLock(filepath.Join(cleanDir, LockFileName), true)
	if err != nil {
		return nil, err
	}
	releaseLock := true
	defer func() {
		if releaseLock && lockHandle != nil {
			_ = lockHandle.Close()
		}
	}()

	underLock, err := fsys.ReadDirNames(cleanDir)
	if err != nil {
		return nil, err
	}
	for _, name := range underLock {
		if name != LockFileName {
			return nil, model.FormatCodedError(model.ErrAlreadyExists, model.CategoryStorage, "dir",
				"unexpected file %q appeared during session init", name)
		}
	}

	rec := FileRecord{
		Version:       FormatVersion1,
		Epoch:         session.SemanticsEpoch8,
		State:         StateIdle,
		ClusterDigest: cDig,
		ClientID:      cid,
		Generation:    1,
		NextSequence:  1,
		SlotSequence:  0,
	}
	raw, err := EncodeFile(rec, cfg.Limits)
	if err != nil {
		return nil, err
	}
	finalPath := filepath.Join(cleanDir, SessionFileName)
	tmpPath := finalPath + ".init.tmp"
	if err := writeTempAndInstallNoReplace(fsys, tmpPath, finalPath, raw); err != nil {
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

	releaseLock = false
	return &Store{
		dir:           cleanDir,
		fs:            fsys,
		lock:          lockHandle,
		clusterID:     cfg.ClusterID,
		clusterDigest: cDig,
		limits:        cfg.Limits,
		onStage:       opts.OnStage,
		current:       rec,
	}, nil
}

// Open opens and strictly validates an existing durable client session directory under
// exclusive non-blocking session.lock ownership. Never creates a new identity, repairs
// corruption, or promotes temporary sibling files.
func Open(dir string, cfg config.ClusterConfig, opts Options) (*Store, error) {
	cleanDir, err := fsutil.CleanValidateDir(dir)
	if err != nil {
		return nil, err
	}
	cDig, err := config.ClusterIdentityDigest(cfg)
	if err != nil {
		return nil, err
	}
	if err := cfg.Limits.Validate(); err != nil {
		return nil, err
	}
	fsys, _ := opts.normalized()

	if err := fsys.OpenDirChecked(cleanDir); err != nil {
		return nil, err
	}
	lockPath := filepath.Join(cleanDir, LockFileName)
	lockInfo, err := fsys.Lstat(lockPath)
	if err != nil {
		return nil, model.WrapError(model.ErrCorruption, model.CategoryCorruption, "session.lock",
			"missing stable session.lock; refusing open without explicit recovery", err)
	}
	if !lockInfo.Mode().IsRegular() {
		return nil, model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.lock",
			"session.lock must be a regular non-symlink file")
	}

	lockHandle, err := fsys.AcquireLock(lockPath, false)
	if err != nil {
		return nil, err
	}
	releaseLock := true
	defer func() {
		if releaseLock && lockHandle != nil {
			_ = lockHandle.Close()
		}
	}()

	entries, err := fsys.ReadDirNames(cleanDir)
	if err != nil {
		return nil, err
	}
	hasSession := false
	for _, n := range entries {
		switch {
		case n == LockFileName:
		case n == SessionFileName:
			hasSession = true
		case strings.Contains(n, ".tmp"):
			// Orphan temporary files are NEVER promoted automatically; preserved for diagnostics.
		default:
			return nil, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "dir",
				"unexpected file %q in client session directory", n)
		}
	}
	if !hasSession {
		return nil, model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.bin",
			"missing authoritative session.bin; refusing to generate replacement identity or promote temp files")
	}

	sessPath := filepath.Join(cleanDir, SessionFileName)
	info, err := fsys.Lstat(sessPath)
	if err != nil {
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "session.bin", "failed stating session.bin", err)
	}
	if !info.Mode().IsRegular() {
		return nil, model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.bin",
			"session.bin must be a regular non-symlink file")
	}
	if info.Size() < HeaderSize+TrailerSize || info.Size() > MaxFileBytes {
		return nil, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "session.bin",
			"session.bin size %d out of bounds %d..%d", info.Size(), HeaderSize+TrailerSize, MaxFileBytes)
	}

	f, err := fsys.OpenFile(sessPath, os.O_RDONLY, 0)
	if err != nil {
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "session.bin", "failed opening session.bin", err)
	}
	raw, readErr := io.ReadAll(io.LimitReader(f, MaxFileBytes+1))
	closeErr := f.Close()
	if readErr != nil {
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "session.bin", "failed reading session.bin", readErr)
	}
	if closeErr != nil {
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "session.bin", "failed closing session.bin", closeErr)
	}

	rec, err := DecodeFile(raw, cDig, cfg.Limits)
	if err != nil {
		return nil, err
	}

	releaseLock = false
	return &Store{
		dir:           cleanDir,
		fs:            fsys,
		lock:          lockHandle,
		clusterID:     cfg.ClusterID,
		clusterDigest: cDig,
		limits:        cfg.Limits,
		onStage:       opts.OnStage,
		current:       rec,
	}, nil
}

// Close releases the exclusive stable session.lock cleanly.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.lock != nil {
		err := s.lock.Close()
		s.lock = nil
		return err
	}
	return nil
}

func (s *Store) checkUsableLocked() error {
	if s.closed {
		return model.NewError(model.ErrPoisoned, model.CategoryStorage, "session", "session store is closed")
	}
	if s.poisoned != nil {
		return s.poisoned
	}
	return nil
}

// Status returns a sanitized, payload-free summary of the authoritative session state.
func (s *Store) Status() (StatusView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return StatusView{}, err
	}
	r := s.current
	sv := StatusView{
		ClusterID:      s.clusterID.String(),
		ClusterDigest:  hex.EncodeToString(r.ClusterDigest[:]),
		SemanticsEpoch: r.Epoch,
		ClientID:       r.ClientID.String(),
		State:          r.State.String(),
		Generation:     r.Generation,
		NextSequence:   r.NextSequence,
		SlotSequence:   r.SlotSequence,
		HasResult:      r.State == StateResultReady,
	}
	if !isAllZero(r.CommandSHA256[:]) {
		sv.CommandSHA256 = hex.EncodeToString(r.CommandSHA256[:])
	}
	if r.State == StateResultReady {
		sum := sha256.Sum256(r.ResultBytes)
		sv.ResultSHA256 = hex.EncodeToString(sum[:])
		if dec, err := session.DecodeAcceptedResult(r.ResultBytes); err == nil {
			sv.OriginalVersion = dec.OriginalVersion
			sv.ResultCode = string(dec.Code)
		}
	}
	return sv, nil
}

// ClientID returns the persisted logical ClientID.
func (s *Store) ClientID() model.ClientID {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current.ClientID
}

// NextSequence returns the next unused sequence (0 when EXHAUSTED).
func (s *Store) NextSequence() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current.NextSequence
}

// Begin prepares and durably persists a new command in state PENDING.
// Requires IDLE. Returns an error without mutating disk or permitting send if PENDING,
// RESULT_READY, or EXHAUSTED.
func (s *Store) Begin(cmd model.UserCommand) (PendingCommand, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return PendingCommand{}, err
	}
	switch s.current.State {
	case StatePending:
		return PendingCommand{}, model.NewError(model.ErrAlreadyExists, model.CategorySession, "session.state",
			"cannot begin a new command while a PENDING request is unresolved; use resume")
	case StateResultReady:
		return PendingCommand{}, model.NewError(model.ErrAlreadyExists, model.CategorySession, "session.state",
			"cannot begin a new command while RESULT_READY awaits explicit ack-result")
	case StateExhausted:
		return PendingCommand{}, model.NewError(model.ErrLimitExceeded, model.CategorySession, "session.state",
			"client session sequence space exhausted at MaxUint64")
	case StateIdle:
	default:
		return PendingCommand{}, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "session.state", "invalid session state")
	}

	if s.current.NextSequence == 0 {
		return PendingCommand{}, model.NewError(model.ErrLimitExceeded, model.CategorySession, "sequence",
			"session has no unused sequence available")
	}
	// Enforce the persisted logical identity and next sequence unconditionally.
	if !cmd.ClientID.IsZero() && cmd.ClientID != s.current.ClientID {
		return PendingCommand{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "client_id",
			"command client_id disagrees with durable session client_id")
	}
	if cmd.Sequence != 0 && uint64(cmd.Sequence) != s.current.NextSequence {
		return PendingCommand{}, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "sequence",
			"command sequence %d disagrees with durable next_sequence %d", cmd.Sequence, s.current.NextSequence)
	}
	cmd.ClientID = s.current.ClientID
	cmd.Sequence = model.Sequence(s.current.NextSequence)

	norm, err := model.ValidateUserCommand(cmd, s.limits)
	if err != nil {
		return PendingCommand{}, err
	}
	canon, err := model.EncodeUserCommand(norm, s.limits)
	if err != nil {
		return PendingCommand{}, err
	}
	if len(canon) > MaxCommandBytes {
		return PendingCommand{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "command_bytes",
			"command bytes %d exceed session file cap %d", len(canon), MaxCommandBytes)
	}
	nextGen, err := s.nextGenerationLocked()
	if err != nil {
		return PendingCommand{}, err
	}
	fp := model.Fingerprint(sha256.Sum256(canon))
	nextRec := FileRecord{
		Version:       FormatVersion1,
		Epoch:         session.SemanticsEpoch8,
		State:         StatePending,
		ClusterDigest: s.clusterDigest,
		ClientID:      s.current.ClientID,
		Generation:    nextGen,
		NextSequence:  s.current.NextSequence,
		SlotSequence:  s.current.NextSequence,
		CommandSHA256: fp,
		CommandBytes:  canon,
	}
	if err := s.persistLocked(nextRec, "", "pending_synced"); err != nil {
		return PendingCommand{}, err
	}
	return PendingCommand{
		ClientID:      norm.ClientID,
		Sequence:      norm.Sequence,
		CommandSHA256: fp,
		CommandBytes:  bytes.Clone(canon),
		Command:       norm,
	}, nil
}

// LoadPending returns an owned copy of the exact canonical command saved in PENDING.
func (s *Store) LoadPending() (PendingCommand, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return PendingCommand{}, err
	}
	if s.current.State != StatePending {
		return PendingCommand{}, model.FormatCodedError(model.ErrNotFound, model.CategorySession, "session.state",
			"session is %s, not PENDING", s.current.State.String())
	}
	cmd, err := model.DecodeUserCommand(s.current.CommandBytes, s.limits)
	if err != nil {
		return PendingCommand{}, err
	}
	return PendingCommand{
		ClientID:      s.current.ClientID,
		Sequence:      model.Sequence(s.current.SlotSequence),
		CommandSHA256: s.current.CommandSHA256,
		CommandBytes:  bytes.Clone(s.current.CommandBytes),
		Command:       cmd,
	}, nil
}

// SaveAcceptedResult atomically transitions PENDING -> RESULT_READY using the verified
// 90-byte canonical VDBRES01 outcome. On any persistence error, poisons this handle until
// reopened under lock so the caller cannot treat sequence progression as durable.
func (s *Store) SaveAcceptedResult(expectedFP model.Fingerprint, resBytes []byte) (SavedResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return SavedResult{}, err
	}
	if s.current.State != StatePending {
		return SavedResult{}, model.FormatCodedError(model.ErrInvalidCommand, model.CategorySession, "session.state",
			"cannot save accepted result while state is %s (want PENDING)", s.current.State.String())
	}
	if expectedFP != s.current.CommandSHA256 {
		return SavedResult{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "command_sha256",
			"accepted result fingerprint disagrees with pending command")
	}
	cmd, err := model.DecodeUserCommand(s.current.CommandBytes, s.limits)
	if err != nil {
		return SavedResult{}, err
	}
	decRes, err := session.DecodeAcceptedResult(resBytes)
	if err != nil {
		return SavedResult{}, err
	}
	if err := decRes.ValidateAgainstCommand(cmd, s.current.CommandSHA256); err != nil {
		return SavedResult{}, err
	}

	var nextSeq uint64
	if s.current.SlotSequence < math.MaxUint64 {
		nextSeq = s.current.SlotSequence + 1
	} else {
		nextSeq = 0 // explicit exhaustion once acknowledged
	}
	nextGen, err := s.nextGenerationLocked()
	if err != nil {
		return SavedResult{}, err
	}
	ownedRes := bytes.Clone(resBytes)
	nextRec := FileRecord{
		Version:       FormatVersion1,
		Epoch:         session.SemanticsEpoch8,
		State:         StateResultReady,
		ClusterDigest: s.clusterDigest,
		ClientID:      s.current.ClientID,
		Generation:    nextGen,
		NextSequence:  nextSeq,
		SlotSequence:  s.current.SlotSequence,
		CommandSHA256: s.current.CommandSHA256,
		CommandBytes:  bytes.Clone(s.current.CommandBytes),
		ResultBytes:   ownedRes,
	}
	if err := s.persistLocked(nextRec, "result_before_rename", "result_synced"); err != nil {
		return SavedResult{}, err
	}
	return SavedResult{
		ClientID:      nextRec.ClientID,
		Sequence:      model.Sequence(nextRec.SlotSequence),
		NextSequence:  nextRec.NextSequence,
		CommandSHA256: nextRec.CommandSHA256,
		ResultSHA256:  sha256.Sum256(ownedRes),
		ResultBytes:   bytes.Clone(ownedRes),
		Result:        decRes,
	}, nil
}

// ReadResult retrieves the locally persisted accepted result in RESULT_READY with zero network RPC.
func (s *Store) ReadResult() (SavedResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return SavedResult{}, err
	}
	if s.current.State != StateResultReady {
		return SavedResult{}, model.FormatCodedError(model.ErrNotFound, model.CategorySession, "session.state",
			"no saved result available (state=%s)", s.current.State.String())
	}
	dec, err := session.DecodeAcceptedResult(s.current.ResultBytes)
	if err != nil {
		return SavedResult{}, err
	}
	owned := bytes.Clone(s.current.ResultBytes)
	return SavedResult{
		ClientID:      s.current.ClientID,
		Sequence:      model.Sequence(s.current.SlotSequence),
		NextSequence:  s.current.NextSequence,
		CommandSHA256: s.current.CommandSHA256,
		ResultSHA256:  sha256.Sum256(owned),
		ResultBytes:   owned,
		Result:        dec,
	}, nil
}

// AcknowledgeReceipt verifies optional expected identity/sequence/result digest and atomically
// clears RESULT_READY to IDLE (or EXHAUSTED if SlotSequence == MaxUint64). Zero network calls.
func (s *Store) AcknowledgeReceipt(expectedSeq uint64, expectedResSHA256 *[32]byte) (StatusView, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkUsableLocked(); err != nil {
		return StatusView{}, err
	}
	if s.current.State != StateResultReady {
		return StatusView{}, model.FormatCodedError(model.ErrInvalidCommand, model.CategorySession, "session.state",
			"ack-result requires RESULT_READY (current=%s)", s.current.State.String())
	}
	if expectedSeq != 0 && expectedSeq != s.current.SlotSequence {
		return StatusView{}, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "sequence",
			"ack-result expected sequence %d disagrees with saved slot %d", expectedSeq, s.current.SlotSequence)
	}
	if expectedResSHA256 != nil {
		got := sha256.Sum256(s.current.ResultBytes)
		if got != *expectedResSHA256 {
			return StatusView{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "result_sha256",
				"ack-result digest disagrees with saved VDBRES01 result")
		}
	}
	nextGen, err := s.nextGenerationLocked()
	if err != nil {
		return StatusView{}, err
	}
	nextState := StateIdle
	if s.current.SlotSequence == math.MaxUint64 || s.current.NextSequence == 0 {
		nextState = StateExhausted
	}
	nextRec := FileRecord{
		Version:       FormatVersion1,
		Epoch:         session.SemanticsEpoch8,
		State:         nextState,
		ClusterDigest: s.clusterDigest,
		ClientID:      s.current.ClientID,
		Generation:    nextGen,
		NextSequence:  s.current.NextSequence,
		SlotSequence:  0,
	}
	if err := s.persistLocked(nextRec, "ack_before_rename", "ack_synced"); err != nil {
		return StatusView{}, err
	}
	return StatusView{
		ClusterID:      s.clusterID.String(),
		ClusterDigest:  hex.EncodeToString(nextRec.ClusterDigest[:]),
		SemanticsEpoch: nextRec.Epoch,
		ClientID:       nextRec.ClientID.String(),
		State:          nextRec.State.String(),
		Generation:     nextRec.Generation,
		NextSequence:   nextRec.NextSequence,
		SlotSequence:   0,
		HasResult:      false,
	}, nil
}

func (s *Store) nextGenerationLocked() (uint64, error) {
	if s.current.Generation == math.MaxUint64 {
		return 0, model.NewError(model.ErrLimitExceeded, model.CategoryStorage, "session.generation",
			"local session file generation exhausted at MaxUint64")
	}
	return s.current.Generation + 1, nil
}

func (s *Store) persistLocked(nextRec FileRecord, beforeRenameStage, afterSyncStage string) error {
	raw, err := EncodeFile(nextRec, s.limits)
	if err != nil {
		return err
	}
	s.tempSeq++
	finalPath := filepath.Join(s.dir, SessionFileName)
	tmpPath := filepath.Join(s.dir, fmt.Sprintf("%s.%d.%d.tmp", SessionFileName, nextRec.Generation, s.tempSeq))

	f, err := s.fs.OpenFile(tmpPath, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "session.temp_create",
			"failed creating temporary session file", err)
	}
	if _, err := fsutil.WriteAll(f, raw); err != nil {
		_ = f.Close()
		_ = s.fs.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = s.fs.Remove(tmpPath)
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "session.temp_sync",
			"failed syncing temporary session file", err)
	}
	if err := f.Close(); err != nil {
		_ = s.fs.Remove(tmpPath)
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "session.temp_close",
			"failed closing temporary session file", err)
	}

	if s.onStage != nil && beforeRenameStage != "" {
		s.onStage(beforeRenameStage, nextRec.Clone())
	}

	if err := s.fs.RenameReplace(tmpPath, finalPath); err != nil {
		_ = s.fs.Remove(tmpPath)
		s.poisoned = model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "session.rename",
			"atomic session file replacement failed; reopen session directory to determine authoritative state", err)
		return s.poisoned
	}
	if err := s.fs.SyncDir(s.dir); err != nil {
		s.poisoned = model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "session.dir_sync",
			"directory sync failed after session rename; durability uncertain until reopened", err)
		return s.poisoned
	}

	s.current = nextRec.Clone()
	if s.onStage != nil && afterSyncStage != "" {
		s.onStage(afterSyncStage, nextRec.Clone())
	}
	return nil
}

func writeTempAndInstallNoReplace(fsys fsutil.FS, tmpPath, finalPath string, data []byte) error {
	f, err := fsys.OpenFile(tmpPath, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	if err != nil {
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "session.temp_create",
			"failed creating initial session temp file", err)
	}
	if _, err := fsutil.WriteAll(f, data); err != nil {
		_ = f.Close()
		_ = fsys.Remove(tmpPath)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = fsys.Remove(tmpPath)
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "session.temp_sync",
			"failed syncing initial session temp file", err)
	}
	if err := f.Close(); err != nil {
		_ = fsys.Remove(tmpPath)
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "session.temp_close",
			"failed closing initial session temp file", err)
	}
	if err := fsys.RenameNoReplace(tmpPath, finalPath); err != nil {
		if errors.Is(err, os.ErrExist) {
			return model.NewError(model.ErrAlreadyExists, model.CategoryStorage, "session.bin",
				"session.bin already exists during init")
		}
		_ = fsys.Remove(tmpPath)
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "session.rename",
			"failed installing initial session.bin", err)
	}
	return nil
}
