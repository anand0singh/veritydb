// Package statemachine implements VerityDB's memory-only replicated transactional
// state machine (Phase 07). It connects the pure Phase 04 transaction evaluator and
// Phase 03 immutable MVCC roots to an owner-authorized committed log feed without
// touching local WAL files (local.wal / internal/storage), Raft logs, or network sockets.
package statemachine

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"sync"
	"sync/atomic"

	"veritydb/internal/model"
	"veritydb/internal/storage/mvcc"
	"veritydb/internal/transaction"
	"veritydb/internal/transport/wire"
)

const (
	// DefaultTranscriptCap bounds in-memory diagnostic applied transcript retention per live incarnation.
	DefaultTranscriptCap = 4096

	// DefaultReplicatedReadResponseBytes caps multi-key HTTP /v1/read payloads (24 MiB covers 256 x 64 KiB base64).
	DefaultReplicatedReadResponseBytes = 24 << 20
)

// EventKind identifies pure state-machine instrumentation lifecycle points.
type EventKind string

const (
	EventApplyPrepared EventKind = "apply_prepared"
	EventRootPublished EventKind = "root_published"
)

// Event records deterministic state-machine instrumentation metadata (opaque values excluded).
type Event struct {
	Incarnation uint64
	Term        uint64
	Index       uint64
	Kind        wire.EntryKind
	DigestHex   string
	EventKind   EventKind
	Reason      string
}

// PublishedState holds one atomically published, mutually consistent root and entry identity.
type PublishedState struct {
	Root        *mvcc.Root
	Boundary    uint64
	AppliedTerm uint64
	EntryKind   wire.EntryKind
	EntryDigest [32]byte
}

// CommitDelivery represents a single owner-authorized committed entry submitted for application.
type CommitDelivery struct {
	Incarnation     uint64
	Generation      uint64
	Index           uint64
	Term            uint64
	Kind            wire.EntryKind
	Payload         []byte
	PayloadSHA256   [32]byte
	CommitWatermark uint64
}

// ApplyCompletion is the immutable completion envelope returned by Machine after publishing root Index.
type ApplyCompletion struct {
	Incarnation    uint64
	Generation     uint64
	Index          uint64
	Term           uint64
	Kind           wire.EntryKind
	PayloadSHA256  [32]byte
	AppliedVersion uint64
	HasTerminal    bool
	Terminal       transaction.TerminalResult
}

// TranscriptRecord captures deterministic applied metadata for replay verification without retaining raw user keys/values.
type TranscriptRecord struct {
	Index            uint64
	Term             uint64
	Kind             wire.EntryKind
	PayloadSHA256    [32]byte
	HasTerminal      bool
	Code             model.BusinessResultCode
	OutcomeVersion   uint64
	HasFailure       bool
	FailureSection   transaction.FailureSection
	FailureIndex     int
	FailureReason    transaction.FailureReason
	EffectiveChanges int
}

// TestHooks provides optional whitebox coordination/fault seams for tests and verityraftfixd.
// Production daemons (verityd) leave Hooks nil.
type TestHooks struct {
	OnBeforePrepare                     func(index uint64, kind wire.EntryKind, term uint64)
	OnAfterPrepareBeforePublish         func(index uint64, prepared *mvcc.Root, res *transaction.TerminalResult)
	OnAfterPublishBeforeReturn          func(index uint64, published *mvcc.Root, res *transaction.TerminalResult)
	InjectErrorBeforePublish            func(index uint64) error
	InjectInvalidCompletionAfterPublish func(index uint64) bool
	EventSink                           func(Event)
}

// Options configures a replicated Machine instance.
type Options struct {
	Incarnation          uint64
	Limits               model.Limits
	MaxReadResponseBytes int
	MaxExportBytes       int
	TranscriptCap        int
	Hooks                *TestHooks
}

// Machine is the single-writer replicated state-machine application controller and immutable snapshot provider.
type Machine struct {
	incarnation          uint64
	limits               model.Limits
	maxReadResponseBytes int
	maxExportBytes       int
	transcriptCap        int
	hooks                *TestHooks

	applyMu sync.Mutex // serializes owner-authorized application transitions
	state   atomic.Pointer[PublishedState]

	failMu   sync.RWMutex
	fatalErr error

	trMu          sync.Mutex
	transcript    []TranscriptRecord
	totalApplied  uint64
	lastTerm      uint64
	readViewHooks *mvcc.ReadViewHooks
}

// NewMachine constructs a fresh empty replicated state machine at boundary S(0).
func NewMachine(opts Options) (*Machine, error) {
	if opts.Incarnation == 0 {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "incarnation", "incarnation must be positive")
	}
	lim := opts.Limits
	if lim == (model.Limits{}) {
		lim = model.DefaultLimits()
	}
	if err := lim.Validate(); err != nil {
		return nil, err
	}
	maxReadResp := opts.MaxReadResponseBytes
	if maxReadResp <= 0 {
		maxReadResp = DefaultReplicatedReadResponseBytes
	}
	maxExp := opts.MaxExportBytes
	if maxExp <= 0 {
		maxExp = mvcc.DefaultMaxExportBytes
	}
	trCap := opts.TranscriptCap
	if trCap <= 0 {
		trCap = DefaultTranscriptCap
	}

	m := &Machine{
		incarnation:          opts.Incarnation,
		limits:               lim,
		maxReadResponseBytes: maxReadResp,
		maxExportBytes:       maxExp,
		transcriptCap:        trCap,
		hooks:                opts.Hooks,
	}
	initial := &PublishedState{
		Root:        mvcc.NewRoot(),
		Boundary:    0,
		AppliedTerm: 0,
	}
	m.state.Store(initial)
	return m, nil
}

// Transition evaluates one deterministic committed entry at nextIndex against immutable priorRoot
// without touching disk, wall clocks, process identity, or prior published references.
func Transition(priorRoot *mvcc.Root, nextIndex uint64, kind wire.EntryKind, payload []byte, limits model.Limits) (*mvcc.Root, *transaction.TerminalResult, error) {
	if priorRoot == nil {
		return nil, nil, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "statemachine.root", "nil priorRoot")
	}
	if err := limits.Validate(); err != nil {
		return nil, nil, err
	}
	curVer := priorRoot.Version()
	if curVer == math.MaxUint64 || nextIndex == 0 || nextIndex != curVer+1 {
		return nil, nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "statemachine.index",
			"cannot advance root boundary from %d to %d", curVer, nextIndex)
	}

	switch kind {
	case wire.EntryKindNoop:
		if len(payload) != 0 {
			return nil, nil, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "statemachine.noop",
				"committed system no-op at index %d carries non-empty payload (%d bytes)", nextIndex, len(payload))
		}
		nextRoot, err := priorRoot.ApplyBatch(nextIndex, nil)
		if err != nil {
			return nil, nil, model.WrapError(model.ErrInvariantViolation, model.CategoryInternal, "statemachine.noop",
				"failed advancing boundary for system no-op", err)
		}
		if nextRoot == nil || nextRoot.Version() != nextIndex || nextRoot.TotalRecords() != priorRoot.TotalRecords() {
			return nil, nil, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "statemachine.noop",
				"system no-op transition violated immutability or boundary invariant")
		}
		return nextRoot, nil, nil

	case wire.EntryKindUserTxn:
		cmd, err := model.DecodeUserCommand(payload, limits)
		if err != nil {
			return nil, nil, model.WrapError(model.ErrCorruption, model.CategoryCorruption, "statemachine.payload",
				fmt.Sprintf("invalid committed VDBC payload at index %d", nextIndex), err)
		}
		canon, err := model.EncodeUserCommand(cmd, limits)
		if err != nil {
			return nil, nil, model.WrapError(model.ErrInvariantViolation, model.CategoryInternal, "statemachine.payload",
				fmt.Sprintf("failed canonical re-encode at index %d", nextIndex), err)
		}
		if !bytes.Equal(canon, payload) {
			return nil, nil, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "statemachine.payload",
				"committed VDBC payload at index %d is non-canonical", nextIndex)
		}

		prep, err := transaction.Prepare(priorRoot, nextIndex, cmd, limits)
		if err != nil {
			return nil, nil, model.WrapError(model.ErrInvariantViolation, model.CategoryInternal, "statemachine.prepare",
				fmt.Sprintf("transaction preparation invariant failure at index %d", nextIndex), err)
		}
		if err := validatePreparedCoherence(priorRoot, nextIndex, prep); err != nil {
			return nil, nil, err
		}
		res := prep.Result.Clone()
		return prep.NextRoot, &res, nil

	default:
		return nil, nil, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryCorruption, "statemachine.kind",
			"unsupported committed entry kind %d at index %d", kind, nextIndex)
	}
}

func validatePreparedCoherence(priorRoot *mvcc.Root, nextIndex uint64, prep transaction.Prepared) error {
	if prep.NextRoot == nil || prep.NextRoot.Version() != nextIndex {
		return model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "statemachine.prepare",
			"prepared root boundary mismatch")
	}
	if !prep.Result.Code.IsValid() || uint64(prep.Result.OutcomeVersion) != nextIndex {
		return model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "statemachine.result",
			"prepared result missing valid code or exact outcome version")
	}
	if prep.Result.Code == model.ResultOK {
		if prep.Result.HasFailure || prep.Result.Failure != nil || prep.Result.EffectiveChanges < 0 {
			return model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "statemachine.result",
				"OK transaction carries unexpected failure detail or negative changes")
		}
	} else {
		if !prep.Result.HasFailure || prep.Result.Failure == nil || prep.Result.EffectiveChanges != 0 {
			return model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "statemachine.result",
				"rejected transaction missing failure detail or reporting non-zero effective changes")
		}
		if prep.NextRoot.TotalRecords() != priorRoot.TotalRecords() {
			return model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "statemachine.result",
				"rejected transaction unexpectedly altered history record count")
		}
	}
	return nil
}

// ApplyCommitted verifies delivery authorization and consecutive order, prepares the deterministic
// transition privately against the preceding immutable root, publishes the next root in one atomic store,
// and returns the matching completion metadata. Any internal or integrity error latches FatalErr permanently.
func (m *Machine) ApplyCommitted(del CommitDelivery) (ApplyCompletion, error) {
	if m == nil {
		return ApplyCompletion{}, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "statemachine", "nil Machine")
	}
	m.applyMu.Lock()
	defer m.applyMu.Unlock()

	if ferr := m.FatalErr(); ferr != nil {
		return ApplyCompletion{}, ferr
	}
	if del.Incarnation == 0 || del.Incarnation != m.incarnation {
		return ApplyCompletion{}, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "delivery.incarnation",
			"delivery incarnation %d does not match live machine incarnation %d", del.Incarnation, m.incarnation)
	}
	curState := m.state.Load()
	if curState == nil || curState.Root == nil {
		return ApplyCompletion{}, m.latchFatal(model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "statemachine.state", "missing published state"))
	}
	curVer := curState.Root.Version()
	if curVer == math.MaxUint64 || del.Index == 0 || del.Index != curVer+1 {
		return ApplyCompletion{}, m.latchFatal(model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "delivery.index",
			"non-consecutive delivery index %d (current root boundary %d)", del.Index, curVer))
	}
	if del.CommitWatermark == 0 || del.Index > del.CommitWatermark {
		return ApplyCompletion{}, m.latchFatal(model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "delivery.commit_watermark",
			"delivery index %d exceeds authorized commit watermark %d", del.Index, del.CommitWatermark))
	}

	ownedPayload := bytes.Clone(del.Payload)
	digest := sha256.Sum256(ownedPayload)
	if digest != del.PayloadSHA256 {
		return ApplyCompletion{}, m.latchFatal(model.NewError(model.ErrCorruption, model.CategoryCorruption, "delivery.digest",
			"delivery payload SHA-256 mismatch"))
	}

	if m.hooks != nil && m.hooks.OnBeforePrepare != nil {
		m.hooks.OnBeforePrepare(del.Index, del.Kind, del.Term)
	}

	if m.hooks != nil && m.hooks.InjectErrorBeforePublish != nil {
		if injErr := m.hooks.InjectErrorBeforePublish(del.Index); injErr != nil {
			wrapped := model.WrapError(model.ErrInvariantViolation, model.CategoryInternal, "statemachine.apply",
				fmt.Sprintf("internal application error before publishing index %d", del.Index), injErr)
			return ApplyCompletion{}, m.latchFatal(wrapped)
		}
	}

	nextRoot, resPtr, err := Transition(curState.Root, del.Index, del.Kind, ownedPayload, m.limits)
	if err != nil {
		return ApplyCompletion{}, m.latchFatal(err)
	}

	digestHex := hex.EncodeToString(digest[:8])
	m.emitEvent(Event{
		Incarnation: m.incarnation,
		Term:        del.Term,
		Index:       del.Index,
		Kind:        del.Kind,
		DigestHex:   digestHex,
		EventKind:   EventApplyPrepared,
		Reason:      entryKindReason(del.Kind, resPtr),
	})

	if m.hooks != nil && m.hooks.OnAfterPrepareBeforePublish != nil {
		m.hooks.OnAfterPrepareBeforePublish(del.Index, nextRoot, cloneTermPtr(resPtr))
	}

	nextState := &PublishedState{
		Root:        nextRoot,
		Boundary:    nextRoot.Version(),
		AppliedTerm: del.Term,
		EntryKind:   del.Kind,
		EntryDigest: digest,
	}

	trRec := TranscriptRecord{
		Index:         del.Index,
		Term:          del.Term,
		Kind:          del.Kind,
		PayloadSHA256: digest,
	}
	var outTerm transaction.TerminalResult
	if resPtr != nil {
		outTerm = resPtr.Clone()
		trRec.HasTerminal = true
		trRec.Code = outTerm.Code
		trRec.OutcomeVersion = uint64(outTerm.OutcomeVersion)
		trRec.EffectiveChanges = outTerm.EffectiveChanges
		if outTerm.HasFailure && outTerm.Failure != nil {
			trRec.HasFailure = true
			trRec.FailureSection = outTerm.Failure.Section
			trRec.FailureIndex = outTerm.Failure.Index
			trRec.FailureReason = outTerm.Failure.Reason
		}
	}
	m.appendTranscript(trRec, del.Term)

	// Single linear publication step: readers capture this entire PublishedState atomically.
	m.state.Store(nextState)
	m.emitEvent(Event{
		Incarnation: m.incarnation,
		Term:        del.Term,
		Index:       del.Index,
		Kind:        del.Kind,
		DigestHex:   digestHex,
		EventKind:   EventRootPublished,
		Reason:      entryKindReason(del.Kind, resPtr),
	})

	if m.hooks != nil && m.hooks.OnAfterPublishBeforeReturn != nil {
		m.hooks.OnAfterPublishBeforeReturn(del.Index, nextRoot, cloneTermPtr(resPtr))
	}

	comp := ApplyCompletion{
		Incarnation:    m.incarnation,
		Generation:     del.Generation,
		Index:          del.Index,
		Term:           del.Term,
		Kind:           del.Kind,
		PayloadSHA256:  digest,
		AppliedVersion: nextRoot.Version(),
		HasTerminal:    resPtr != nil,
		Terminal:       outTerm,
	}
	if m.hooks != nil && m.hooks.InjectInvalidCompletionAfterPublish != nil && m.hooks.InjectInvalidCompletionAfterPublish(del.Index) {
		badErr := model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "statemachine.completion",
			"injected corrupted completion after publishing index %d", del.Index)
		_ = m.latchFatal(badErr)
		comp.AppliedVersion = 0 // guarantee mismatch / error propagation without guessing
		return comp, badErr
	}
	return comp, nil
}

func cloneTermPtr(r *transaction.TerminalResult) *transaction.TerminalResult {
	if r == nil {
		return nil
	}
	c := r.Clone()
	return &c
}

func entryKindReason(kind wire.EntryKind, res *transaction.TerminalResult) string {
	if kind == wire.EntryKindNoop {
		return "NOOP"
	}
	if res == nil {
		return "USER_TXN"
	}
	return string(res.Code)
}

func (m *Machine) emitEvent(ev Event) {
	if m.hooks != nil && m.hooks.EventSink != nil {
		m.hooks.EventSink(ev)
	}
}

func (m *Machine) latchFatal(err error) error {
	m.failMu.Lock()
	defer m.failMu.Unlock()
	if m.fatalErr == nil {
		m.fatalErr = err
	}
	return m.fatalErr
}

// MarkFatal fails the state machine closed if an external invariant (such as owner completion verification) breaks.
func (m *Machine) MarkFatal(err error) error {
	if m == nil {
		return err
	}
	if err == nil {
		err = model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "statemachine", "fatal state machine halt")
	}
	return m.latchFatal(err)
}

// FatalErr returns nil while healthy or the latched internal failure once halted.
func (m *Machine) FatalErr() error {
	if m == nil {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "statemachine", "nil Machine")
	}
	m.failMu.RLock()
	defer m.failMu.RUnlock()
	return m.fatalErr
}

// SetReadViewHooks attaches optional ReadView lookup/export hooks for concurrency tests.
func (m *Machine) SetReadViewHooks(hooks *mvcc.ReadViewHooks) {
	m.applyMu.Lock()
	defer m.applyMu.Unlock()
	m.readViewHooks = hooks
}

// Snapshot returns the latest coherently published immutable state metadata and root handle.
func (m *Machine) Snapshot() (PublishedState, error) {
	if ferr := m.FatalErr(); ferr != nil {
		return PublishedState{}, ferr
	}
	st := m.state.Load()
	if st == nil || st.Root == nil {
		return PublishedState{}, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "statemachine", "uninitialized published state")
	}
	return *st, nil
}

// PublishedApplied returns the current published root version without violating coherence on fatal error checks.
func (m *Machine) PublishedApplied() (boundary uint64, appliedTerm uint64, err error) {
	st, err := m.Snapshot()
	if err != nil {
		return 0, 0, err
	}
	return st.Boundary, st.AppliedTerm, nil
}

// AcquireLatest captures an immutable ReadView pinned to the latest published root (or nil/error if fatal).
func (m *Machine) AcquireLatest() (*mvcc.ReadView, error) {
	st, err := m.Snapshot()
	if err != nil {
		return nil, err
	}
	return mvcc.NewReadView(st.Root, mvcc.ReadViewOptions{
		MaxKeyBytes:          uint32(m.limits.MaxKeyBytes),
		MaxReadBatchKeys:     m.limits.MaxReadBatchKeys,
		MaxReadResponseBytes: m.maxReadResponseBytes,
		MaxExportBytes:       m.maxExportBytes,
		Hooks:                m.readViewHooks,
	})
}

// AcquireAt captures an immutable ReadView pinned strictly to exact boundary version <= published boundary.
func (m *Machine) AcquireAt(version uint64) (*mvcc.ReadView, error) {
	st, err := m.Snapshot()
	if err != nil {
		return nil, err
	}
	v := version
	return mvcc.NewReadView(st.Root, mvcc.ReadViewOptions{
		Version:              &v,
		MaxKeyBytes:          uint32(m.limits.MaxKeyBytes),
		MaxReadBatchKeys:     m.limits.MaxReadBatchKeys,
		MaxReadResponseBytes: m.maxReadResponseBytes,
		MaxExportBytes:       m.maxExportBytes,
		Hooks:                m.readViewHooks,
	})
}

// ExportHistoryAt captures a canonical VDB-HISTORY-01 export at exact boundary version without mutating the root.
func (m *Machine) ExportHistoryAt(boundary uint64) (mvcc.HistoryImage, error) {
	rv, err := m.AcquireAt(boundary)
	if err != nil {
		return mvcc.HistoryImage{}, err
	}
	return rv.ExportHistory()
}

// ExportCurrentAt captures a canonical VDB-DIAG-01 export at exact boundary version.
func (m *Machine) ExportCurrentAt(boundary uint64) (mvcc.DiagnosticImage, error) {
	rv, err := m.AcquireAt(boundary)
	if err != nil {
		return mvcc.DiagnosticImage{}, err
	}
	return rv.ExportCurrent()
}

func (m *Machine) appendTranscript(rec TranscriptRecord, term uint64) {
	m.trMu.Lock()
	defer m.trMu.Unlock()
	m.totalApplied++
	m.lastTerm = term
	m.transcript = append(m.transcript, rec)
	if len(m.transcript) > m.transcriptCap {
		drop := len(m.transcript) - m.transcriptCap
		m.transcript = append([]TranscriptRecord(nil), m.transcript[drop:]...)
	}
}

// TranscriptSnapshot returns an owned copy of the bounded recent applied transcript records.
func (m *Machine) TranscriptSnapshot() []TranscriptRecord {
	m.trMu.Lock()
	defer m.trMu.Unlock()
	out := make([]TranscriptRecord, len(m.transcript))
	copy(out, m.transcript)
	return out
}

// EncodeTranscript encodes ordered applied transcript records canonically for deterministic digest comparison.
func EncodeTranscript(recs []TranscriptRecord) []byte {
	buf := make([]byte, 0, 16+len(recs)*80)
	buf = append(buf, "VDB-RSM-TR01"...)
	buf = binary.BigEndian.AppendUint64(buf, uint64(len(recs)))
	for _, r := range recs {
		buf = binary.BigEndian.AppendUint64(buf, r.Index)
		buf = binary.BigEndian.AppendUint64(buf, r.Term)
		buf = append(buf, byte(r.Kind))
		buf = append(buf, r.PayloadSHA256[:]...)
		if r.HasTerminal {
			buf = append(buf, 1)
			buf = binary.BigEndian.AppendUint16(buf, uint16(len(r.Code)))
			buf = append(buf, r.Code...)
			buf = binary.BigEndian.AppendUint64(buf, r.OutcomeVersion)
			buf = binary.BigEndian.AppendUint32(buf, uint32(r.EffectiveChanges))
			if r.HasFailure {
				buf = append(buf, 1)
				buf = binary.BigEndian.AppendUint16(buf, uint16(len(r.FailureSection)))
				buf = append(buf, r.FailureSection...)
				buf = binary.BigEndian.AppendUint32(buf, uint32(r.FailureIndex))
				buf = binary.BigEndian.AppendUint16(buf, uint16(len(r.FailureReason)))
				buf = append(buf, r.FailureReason...)
			} else {
				buf = append(buf, 0)
			}
		} else {
			buf = append(buf, 0)
		}
	}
	return buf
}

// TranscriptDigest computes the canonical SHA-256 digest of a slice of applied transcript records.
func TranscriptDigest(recs []TranscriptRecord) [32]byte {
	return sha256.Sum256(EncodeTranscript(recs))
}
