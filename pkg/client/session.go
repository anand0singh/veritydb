package client

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"veritydb/internal/clientsession"
	"veritydb/internal/model"
)

// RetryPolicy configures bounded same-identity retry scheduling for Session.Resume and Execute.
type RetryPolicy struct {
	TotalTimeout   time.Duration
	AttemptTimeout time.Duration
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	MaxAttempts    int
	Now            func() time.Time
	Sleep          func(ctx context.Context, d time.Duration) error
	JitterFloat    func() float64 // Returns [0.0, 1.0).
}

// DefaultRetryPolicy returns the Phase 12 reference retry policy:
// 750ms attempt, 10s total, 25ms..500ms exponential backoff with jitter, 16 max attempts.
func DefaultRetryPolicy() RetryPolicy {
	return RetryPolicy{
		TotalTimeout:   DefaultTotalTimeout,
		AttemptTimeout: DefaultAttemptTimeout,
		InitialBackoff: DefaultInitialBackoff,
		MaxBackoff:     DefaultMaxBackoff,
		MaxAttempts:    DefaultMaxAttempts,
	}
}

func (p RetryPolicy) normalized() (RetryPolicy, error) {
	if p.TotalTimeout < 0 || p.AttemptTimeout < 0 || p.InitialBackoff < 0 || p.MaxBackoff < 0 || p.MaxAttempts < 0 {
		return RetryPolicy{}, &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidConfig), Field: "retry_policy", Message: "retry durations and max_attempts cannot be negative"}
	}
	if p.TotalTimeout == 0 {
		p.TotalTimeout = DefaultTotalTimeout
	}
	if p.AttemptTimeout == 0 {
		p.AttemptTimeout = DefaultAttemptTimeout
	}
	if p.InitialBackoff == 0 {
		p.InitialBackoff = DefaultInitialBackoff
	}
	if p.MaxBackoff == 0 {
		p.MaxBackoff = DefaultMaxBackoff
	}
	if p.MaxBackoff < p.InitialBackoff {
		p.MaxBackoff = p.InitialBackoff
	}
	if p.MaxAttempts == 0 {
		p.MaxAttempts = DefaultMaxAttempts
	}
	if p.Now == nil {
		p.Now = time.Now
	}
	if p.Sleep == nil {
		p.Sleep = sleepCtx
	}
	if p.JitterFloat == nil {
		p.JitterFloat = rand.Float64
	}
	return p, nil
}

// SessionStatus is a sanitized payload-free summary of the durable VDBCLI08 session state.
type SessionStatus struct {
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

// PendingInfo describes the durable PENDING operation waiting for Resume.
type PendingInfo struct {
	ClientID      ClientID    `json:"-"`
	Sequence      uint64      `json:"sequence"`
	CommandSHA256 Fingerprint `json:"-"`
	commandBytes  []byte
}

// CanonicalBytes returns a defensive copy of the durable pending VDBC command bytes.
func (p PendingInfo) CanonicalBytes() []byte {
	return append([]byte(nil), p.commandBytes...)
}

// SavedReceipt represents a locally persisted VDBRES01 accepted outcome in RESULT_READY.
// Retrieving a SavedReceipt performs zero network RPC and is NOT a fresh strong read.
type SavedReceipt struct {
	ClientID           ClientID
	Sequence           uint64
	NextSequence       uint64
	CommandSHA256      Fingerprint
	ResultSHA256       string
	Code               string
	Status             string
	OriginalVersion    uint64
	HasFailure         bool
	Failure            *FailureDetail
	EffectiveChanges   int
	CanonicalResultB64 string
	resultBytes        []byte
}

// CanonicalResultBytes returns a defensive copy of the 90-byte VDBRES01 receipt.
func (r SavedReceipt) CanonicalResultBytes() []byte {
	return append([]byte(nil), r.resultBytes...)
}

// AttemptRecord records safe per-attempt diagnostics without raw command values.
type AttemptRecord struct {
	AttemptNum     int               `json:"attempt_num"`
	AttemptID      string            `json:"attempt_id"`
	Endpoint       string            `json:"endpoint"`
	HTTPStatus     int               `json:"http_status,omitempty"`
	Classification TxnClassification `json:"classification"`
	Decision       TxnDecision       `json:"decision,omitempty"`
	ErrorCode      string            `json:"error_code,omitempty"`
	CarryingIndex  uint64            `json:"carrying_index,omitempty"`
	OriginalVer    uint64            `json:"original_version,omitempty"`
}

// ResumeResult separates the verified remote outcome from local durable receipt state.
type ResumeResult struct {
	Pending          PendingInfo     `json:"-"`
	Attempts         []AttemptRecord `json:"attempts"`
	FinalOutcome     TxnOutcome      `json:"-"`
	Saved            *SavedReceipt   `json:"-"`
	NeverTransmitted bool            `json:"never_transmitted"`
	StoppedReason    string          `json:"stopped_reason"`
	LocalPersistErr  error           `json:"-"`
}

// Session owns one exclusive durable VDBCLI08 client session directory via OS lock.
// Calls on a single Session are serialized cleanly; Close never acknowledges a receipt.
type Session struct {
	mu     sync.Mutex
	dir    string
	store  *clientsession.Store
	cfg    ClusterConfig
	closed bool
}

// InitSession explicitly creates a new durable session directory bound to cfg.
// Refuses existing files, symlinks, or reinitialization.
func InitSession(dir string, cfg ClusterConfig) (*Session, error) {
	icfg, err := cfg.toInternal()
	if err != nil {
		return nil, err
	}
	st, err := clientsession.Init(dir, icfg, clientsession.Options{})
	if err != nil {
		return nil, mapSessionErr(err)
	}
	return &Session{dir: dir, store: st, cfg: fromInternalConfig(icfg)}, nil
}

// OpenSession opens and validates an existing durable VDBCLI08 session directory under
// exclusive OS lock. Never generates a replacement identity or repairs corruption.
func OpenSession(dir string, cfg ClusterConfig) (*Session, error) {
	icfg, err := cfg.toInternal()
	if err != nil {
		return nil, err
	}
	st, err := clientsession.Open(dir, icfg, clientsession.Options{})
	if err != nil {
		return nil, mapSessionErr(err)
	}
	return &Session{dir: dir, store: st, cfg: fromInternalConfig(icfg)}, nil
}

func mapSessionErr(err error) error {
	if err == nil {
		return nil
	}
	code, _ := model.ErrorCodeOf(err)
	switch code {
	case model.ErrLocked:
		return wrapModelErr(ErrSessionLocked, err)
	case model.ErrAlreadyExists:
		return wrapModelErr(ErrSessionConflict, err)
	case model.ErrLimitExceeded:
		return wrapModelErr(ErrSessionExhausted, err)
	case model.ErrUnsupportedVersion:
		return wrapModelErr(ErrProtocolMismatch, err)
	case model.ErrInvalidConfig, model.ErrInvalidCommand:
		return wrapModelErr(ErrValidation, err)
	default:
		return wrapModelErr(ErrStorageIO, err)
	}
}

// Dir returns the session directory path.
func (s *Session) Dir() string { return s.dir }

// Close is idempotent and releases the exclusive session lock without acknowledging any receipt.
func (s *Session) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	if s.store != nil {
		return mapSessionErr(s.store.Close())
	}
	return nil
}

// ClientID returns the persisted logical ClientID.
func (s *Session) ClientID() ClientID {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.store == nil {
		return ClientID{}
	}
	return ClientID(s.store.ClientID())
}

// NextSequence returns the next unused sequence (0 when EXHAUSTED).
func (s *Session) NextSequence() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.store == nil {
		return 0
	}
	return s.store.NextSequence()
}

// Status returns the sanitized local session state with zero network RPC.
func (s *Session) Status() (SessionStatus, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return SessionStatus{}, &SDKError{Sentinel: ErrClosed, Code: string(model.ErrCanceled), Field: "session", Message: "session is closed"}
	}
	sv, err := s.store.Status()
	if err != nil {
		return SessionStatus{}, mapSessionErr(err)
	}
	return toSessionStatus(sv), nil
}

func toSessionStatus(sv clientsession.StatusView) SessionStatus {
	return SessionStatus{
		ClusterID:       sv.ClusterID,
		ClusterDigest:   sv.ClusterDigest,
		SemanticsEpoch:  sv.SemanticsEpoch,
		ClientID:        sv.ClientID,
		State:           sv.State,
		Generation:      sv.Generation,
		NextSequence:    sv.NextSequence,
		SlotSequence:    sv.SlotSequence,
		CommandSHA256:   sv.CommandSHA256,
		HasResult:       sv.HasResult,
		ResultSHA256:    sv.ResultSHA256,
		OriginalVersion: sv.OriginalVersion,
		ResultCode:      sv.ResultCode,
	}
}

// Begin validates and durably persists cmd in PENDING state before any possible send.
// Refuses when state is PENDING, RESULT_READY, or EXHAUSTED, or when embedded identity disagrees.
func (s *Session) Begin(cmd Command) (PendingInfo, error) {
	if !cmd.Valid() {
		return PendingInfo{}, &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidCommand), Field: "command", Message: "empty or unbuilt command"}
	}
	return s.beginModel(cmd.cmd)
}

// BeginDraft binds a validated DraftCommand to the session's durable (ClientID, NextSequence)
// and durably persists it in PENDING state before any possible send.
func (s *Session) BeginDraft(draft DraftCommand) (PendingInfo, error) {
	if len(draft.assertions)+len(draft.mutations) == 0 {
		return PendingInfo{}, &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidCommand), Field: "command", Message: "empty draft command"}
	}
	return s.beginModel(model.UserCommand{
		Assertions: draft.assertions,
		Mutations:  draft.mutations,
	})
}

// BeginTransfer constructs one atomic transfer using the session's durable identity
// and persists it in PENDING state before any possible send.
func (s *Session) BeginTransfer(srcKey, dstKey []byte, amount int64) (PendingInfo, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return PendingInfo{}, &SDKError{Sentinel: ErrClosed, Code: string(model.ErrCanceled), Field: "session", Message: "session is closed"}
	}
	cid := s.store.ClientID()
	seq := s.store.NextSequence()
	s.mu.Unlock()

	if seq == 0 {
		return PendingInfo{}, &SDKError{Sentinel: ErrSessionExhausted, Code: string(model.ErrLimitExceeded), Field: "sequence", Message: "session sequence exhausted at MaxUint64"}
	}
	cmd, err := NewTransferCommand(ClientID(cid), seq, srcKey, dstKey, amount, s.cfg.Limits)
	if err != nil {
		return PendingInfo{}, err
	}
	return s.Begin(cmd)
}

func (s *Session) beginModel(mcmd model.UserCommand) (PendingInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return PendingInfo{}, &SDKError{Sentinel: ErrClosed, Code: string(model.ErrCanceled), Field: "session", Message: "session is closed"}
	}
	pend, err := s.store.Begin(mcmd)
	if err != nil {
		return PendingInfo{}, mapSessionErr(err)
	}
	return PendingInfo{
		ClientID:      ClientID(pend.ClientID),
		Sequence:      uint64(pend.Sequence),
		CommandSHA256: Fingerprint(pend.CommandSHA256),
		commandBytes:  pend.CommandBytes,
	}, nil
}

// LoadPending returns an owned copy of the durable PENDING command without sending.
func (s *Session) LoadPending() (PendingInfo, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return PendingInfo{}, &SDKError{Sentinel: ErrClosed, Code: string(model.ErrCanceled), Field: "session", Message: "session is closed"}
	}
	pend, err := s.store.LoadPending()
	if err != nil {
		return PendingInfo{}, mapSessionErr(err)
	}
	return PendingInfo{
		ClientID:      ClientID(pend.ClientID),
		Sequence:      uint64(pend.Sequence),
		CommandSHA256: Fingerprint(pend.CommandSHA256),
		commandBytes:  pend.CommandBytes,
	}, nil
}

// Result retrieves the locally saved VDBRES01 accepted outcome in RESULT_READY with zero RPC.
func (s *Session) Result() (SavedReceipt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return SavedReceipt{}, &SDKError{Sentinel: ErrClosed, Code: string(model.ErrCanceled), Field: "session", Message: "session is closed"}
	}
	saved, err := s.store.ReadResult()
	if err != nil {
		return SavedReceipt{}, mapSessionErr(err)
	}
	return toSavedReceipt(saved), nil
}

func toSavedReceipt(saved clientsession.SavedResult) SavedReceipt {
	status := "ok"
	if saved.Result.Code != model.ResultOK {
		status = "rejected"
	}
	var fd *FailureDetail
	if saved.Result.HasFailure {
		fd = &FailureDetail{
			Section: string(saved.Result.FailureSection),
			Index:   saved.Result.FailureIndex,
			Reason:  string(saved.Result.FailureReason),
		}
	}
	return SavedReceipt{
		ClientID:           ClientID(saved.ClientID),
		Sequence:           uint64(saved.Sequence),
		NextSequence:       saved.NextSequence,
		CommandSHA256:      Fingerprint(saved.CommandSHA256),
		ResultSHA256:       hex.EncodeToString(saved.ResultSHA256[:]),
		Code:               string(saved.Result.Code),
		Status:             status,
		OriginalVersion:    saved.Result.OriginalVersion,
		HasFailure:         saved.Result.HasFailure,
		Failure:            fd,
		EffectiveChanges:   saved.Result.EffectiveChanges,
		CanonicalResultB64: base64.StdEncoding.EncodeToString(saved.ResultBytes),
		resultBytes:        append([]byte(nil), saved.ResultBytes...),
	}
}

// AcknowledgeResult verifies optional expected sequence and VDBRES01 SHA-256 hex digest,
// then durably transitions RESULT_READY -> IDLE (or EXHAUSTED at MaxUint64). Zero RPC.
func (s *Session) AcknowledgeResult(expectedSeq uint64, expectedResultSHA256 string) (SessionStatus, error) {
	var wantSum *[32]byte
	if expectedResultSHA256 != "" {
		raw, err := hex.DecodeString(expectedResultSHA256)
		if err != nil || len(raw) != sha256.Size {
			return SessionStatus{}, &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidCommand), Field: "result_sha256", Message: "expected 64-character hex SHA-256"}
		}
		var arr [32]byte
		copy(arr[:], raw)
		wantSum = &arr
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return SessionStatus{}, &SDKError{Sentinel: ErrClosed, Code: string(model.ErrCanceled), Field: "session", Message: "session is closed"}
	}
	sv, err := s.store.AcknowledgeReceipt(expectedSeq, wantSum)
	if err != nil {
		return SessionStatus{}, mapSessionErr(err)
	}
	return toSessionStatus(sv), nil
}

// Execute durably begins cmd (requiring IDLE) and runs Resume without implicitly
// acknowledging the saved receipt. Caller must retrieve/inspect and call AcknowledgeResult.
func (s *Session) Execute(ctx context.Context, cl *Client, cmd Command, policy ...RetryPolicy) (ResumeResult, error) {
	if _, err := s.Begin(cmd); err != nil {
		return ResumeResult{}, err
	}
	return s.Resume(ctx, cl, policy...)
}

// ExecuteDraft durably binds and begins draft (requiring IDLE), then runs Resume
// without implicitly acknowledging the saved receipt.
func (s *Session) ExecuteDraft(ctx context.Context, cl *Client, draft DraftCommand, policy ...RetryPolicy) (ResumeResult, error) {
	if _, err := s.BeginDraft(draft); err != nil {
		return ResumeResult{}, err
	}
	return s.Resume(ctx, cl, policy...)
}

// ExecuteTransfer durably begins an atomic transfer (requiring IDLE) and runs Resume
// without implicitly acknowledging the saved receipt.
func (s *Session) ExecuteTransfer(ctx context.Context, cl *Client, srcKey, dstKey []byte, amount int64, policy ...RetryPolicy) (ResumeResult, error) {
	if _, err := s.BeginTransfer(srcKey, dstKey, amount); err != nil {
		return ResumeResult{}, err
	}
	return s.Resume(ctx, cl, policy...)
}

// Resume loads the durable PENDING command and executes bounded same-identity retries
// across the Client's validated endpoint allowlist.
//
// Invariants enforced:
//   - Never transmits before LoadPending confirms durable PENDING state.
//   - Preserves ClientID, Sequence, and canonical VDBC bytes unchanged across attempts.
//   - Fresh transport attempt_id on every actual send.
//   - Ambiguity (UNKNOWN) is sticky: later NOT_ADMITTED or protocol errors never erase it.
//   - Accepted business rejections follow identical RESULT_READY durability as OK.
//   - Local receipt persistence failure returns ErrResultPersistFailed with Outcome set.
func (s *Session) Resume(ctx context.Context, cl *Client, policy ...RetryPolicy) (ResumeResult, error) {
	if cl == nil {
		return ResumeResult{}, &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidConfig), Field: "client", Message: "client is required"}
	}
	polIn := DefaultRetryPolicy()
	if len(policy) > 0 {
		polIn = policy[0]
	}
	pol, err := polIn.normalized()
	if err != nil {
		return ResumeResult{}, err
	}

	opCtx, done, err := cl.enterOp(ctx)
	if err != nil {
		return ResumeResult{}, err
	}
	defer done()

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return ResumeResult{}, &SDKError{Sentinel: ErrClosed, Code: string(model.ErrCanceled), Field: "session", Message: "session is closed"}
	}
	pendInternal, err := s.store.LoadPending()
	s.mu.Unlock()
	if err != nil {
		return ResumeResult{}, mapSessionErr(err)
	}

	cmd := Command{
		cmd:   pendInternal.Command,
		canon: pendInternal.CommandBytes,
		fp:    Fingerprint(pendInternal.CommandSHA256),
	}
	pendInfo := PendingInfo{
		ClientID:      ClientID(pendInternal.ClientID),
		Sequence:      uint64(pendInternal.Sequence),
		CommandSHA256: Fingerprint(pendInternal.CommandSHA256),
		commandBytes:  append([]byte(nil), pendInternal.CommandBytes...),
	}

	res := ResumeResult{
		Pending:          pendInfo,
		NeverTransmitted: true,
	}

	deadline := pol.Now().Add(pol.TotalTimeout)
	if ctxDL, ok := opCtx.Deadline(); ok && ctxDL.Before(deadline) {
		deadline = ctxDL
	}
	backoff := pol.InitialBackoff
	sawAmbiguous := false
	lastTarget := ""
	cooldownDur := 250 * time.Millisecond

	for attempt := 1; attempt <= pol.MaxAttempts; attempt++ {
		if opCtx.Err() != nil {
			res.StoppedReason = "context_canceled"
			if res.NeverTransmitted {
				return res, &SDKError{Sentinel: ErrCanceled, Code: string(model.ErrCanceled), Field: "retry", Message: "canceled before transmission", ClientID: pendInfo.ClientID.String(), Sequence: pendInfo.Sequence, CommandSHA256: pendInfo.CommandSHA256.String(), Cause: opCtx.Err()}
			}
			return res, &SDKError{Sentinel: ErrUnknownOutcome, Code: string(model.ErrUnknownOutcome), Field: "retry", Message: "canceled after transmission; pending preserved", ClientID: pendInfo.ClientID.String(), Sequence: pendInfo.Sequence, CommandSHA256: pendInfo.CommandSHA256.String(), Cause: opCtx.Err()}
		}
		rem := deadline.Sub(pol.Now())
		if rem <= 0 {
			res.StoppedReason = "total_deadline_expired"
			break
		}
		target := cl.routes.pick(pol.Now(), lastTarget)
		if target == "" {
			res.StoppedReason = "no_configured_endpoints"
			break
		}
		lastTarget = target

		attDur := pol.AttemptTimeout
		if rem < attDur {
			attDur = rem
		}
		attCtx, attCancel := context.WithTimeout(opCtx, attDur)
		attemptID := generateAttemptID("p12")
		out := cl.submitAttemptInternal(attCtx, target, cmd, attemptID)
		attCancel()

		res.NeverTransmitted = false
		res.FinalOutcome = out.Clone()

		rec := AttemptRecord{
			AttemptNum:     attempt,
			AttemptID:      attemptID,
			Endpoint:       target,
			HTTPStatus:     out.HTTPStatus,
			Classification: out.Classification,
			Decision:       out.Decision,
		}
		if out.Error != nil {
			rec.ErrorCode = out.Error.Code
		}
		if out.Result != nil {
			rec.CarryingIndex = out.Result.CarryingEntryIndex
			rec.OriginalVer = out.Result.OriginalVersion
		} else if out.Refusal != nil {
			rec.CarryingIndex = out.Refusal.CarryingEntryIndex
			rec.ErrorCode = out.Refusal.Code
		}
		res.Attempts = append(res.Attempts, rec)

		switch out.Classification {
		case TxnTerminal:
			switch out.Decision {
			case DecisionAcceptedNew, DecisionAcceptedReplay:
				s.mu.Lock()
				if s.closed {
					s.mu.Unlock()
					perr := &SDKError{
						Sentinel:      ErrResultPersistFailed,
						Code:          string(model.ErrStorageFailure),
						Field:         "session.close",
						Message:       "session closed before accepted outcome could be durably saved",
						ClientID:      pendInfo.ClientID.String(),
						Sequence:      pendInfo.Sequence,
						CommandSHA256: pendInfo.CommandSHA256.String(),
					}
					outCopy := out.Clone()
					perr.Outcome = &outCopy
					res.LocalPersistErr = perr
					res.StoppedReason = "local_result_persist_failed"
					return res, perr
				}
				savedInternal, perr := s.store.SaveAcceptedResult(pendInternal.CommandSHA256, out.Result.CanonicalBytes())
				s.mu.Unlock()
				if perr != nil {
					outCopy := out.Clone()
					wrap := &SDKError{
						Sentinel:      ErrResultPersistFailed,
						Code:          string(model.ErrStorageFailure),
						Field:         "session.result_persist",
						Message:       "verified remote outcome was NOT durably saved locally; reopen session to inspect PENDING vs RESULT_READY",
						ClientID:      pendInfo.ClientID.String(),
						Sequence:      pendInfo.Sequence,
						CommandSHA256: pendInfo.CommandSHA256.String(),
						Outcome:       &outCopy,
						Cause:         perr,
					}
					res.LocalPersistErr = wrap
					res.StoppedReason = "local_result_persist_failed"
					return res, wrap
				}
				out.ReceiptDurable = true
				res.FinalOutcome = out.Clone()
				sr := toSavedReceipt(savedInternal)
				res.Saved = &sr
				res.StoppedReason = string(out.Decision)
				if savedInternal.Result.Code != model.ResultOK {
					outCopy := out.Clone()
					return res, &SDKError{
						Sentinel:      ErrBusinessRejected,
						Code:          string(savedInternal.Result.Code),
						Category:      "business_rejection",
						Field:         "transaction",
						Message:       fmt.Sprintf("accepted deterministic rejection %s at original_version=%d (receipt saved durably)", savedInternal.Result.Code, savedInternal.Result.OriginalVersion),
						ClientID:      pendInfo.ClientID.String(),
						Sequence:      pendInfo.Sequence,
						CommandSHA256: pendInfo.CommandSHA256.String(),
						Outcome:       &outCopy,
					}
				}
				return res, nil

			case DecisionIdentityRefused:
				res.StoppedReason = "identity_refused"
				code := string(model.ErrRequestIDConflict)
				var carry uint64
				if out.Refusal != nil {
					code = out.Refusal.Code
					carry = out.Refusal.CarryingEntryIndex
				}
				outCopy := out.Clone()
				return res, &SDKError{
					Sentinel:      ErrIdentityRefused,
					Code:          code,
					Category:      string(model.CategorySession),
					Field:         "session.refusal",
					Message:       fmt.Sprintf("ordered identity refusal %s at carrying index %d", code, carry),
					ClientID:      pendInfo.ClientID.String(),
					Sequence:      pendInfo.Sequence,
					CommandSHA256: pendInfo.CommandSHA256.String(),
					Outcome:       &outCopy,
				}
			}

		case TxnNotAdmitted:
			cl.routes.markCooldown(target, pol.Now().Add(cooldownDur))
			if out.Error != nil {
				switch model.ErrorCode(out.Error.Code) {
				case model.ErrInvalidCommand, model.ErrUnsupportedVersion, model.ErrLimitExceeded, model.ErrInvalidConfig:
					res.StoppedReason = "permanent_not_admitted"
					if sawAmbiguous {
						return res, &SDKError{
							Sentinel:      ErrUnknownOutcome,
							Code:          string(model.ErrUnknownOutcome),
							Category:      string(model.CategoryAmbiguous),
							Field:         "retry",
							Message:       fmt.Sprintf("later nonadmission (%s) cannot erase earlier ambiguous attempt; pending preserved", out.Error.Code),
							ClientID:      pendInfo.ClientID.String(),
							Sequence:      pendInfo.Sequence,
							CommandSHA256: pendInfo.CommandSHA256.String(),
						}
					}
					sent := sentinelForCode(out.Error.Code)
					return res, &SDKError{
						Sentinel:      sent,
						Code:          out.Error.Code,
						Category:      out.Error.Category,
						Field:         out.Error.Field,
						Message:       out.Error.Message,
						ClientID:      pendInfo.ClientID.String(),
						Sequence:      pendInfo.Sequence,
						CommandSHA256: pendInfo.CommandSHA256.String(),
					}
				case model.ErrNotLeader, model.ErrVersionNotApplied, model.ErrOverload, model.ErrNoQuorum, model.ErrPoisoned, model.ErrStorageFailure, model.ErrCanceled:
					// Retryable transient nonadmission. If server provided a configured LeaderHint, jump to it next.
					if out.LeaderHint != "" {
						if _, ok := cl.routes.resolveNode(out.LeaderHint); ok {
							lastTarget = ""
						}
					}
				default:
					res.StoppedReason = "non_retryable_not_admitted"
					if sawAmbiguous {
						return res, &SDKError{
							Sentinel:      ErrUnknownOutcome,
							Code:          string(model.ErrUnknownOutcome),
							Category:      string(model.CategoryAmbiguous),
							Field:         "retry",
							Message:       fmt.Sprintf("later nonadmission (%s) cannot erase earlier ambiguous attempt; pending preserved", out.Error.Code),
							ClientID:      pendInfo.ClientID.String(),
							Sequence:      pendInfo.Sequence,
							CommandSHA256: pendInfo.CommandSHA256.String(),
						}
					}
					return res, &SDKError{
						Sentinel:      ErrNotAdmitted,
						Code:          out.Error.Code,
						Category:      out.Error.Category,
						Field:         out.Error.Field,
						Message:       out.Error.Message,
						ClientID:      pendInfo.ClientID.String(),
						Sequence:      pendInfo.Sequence,
						CommandSHA256: pendInfo.CommandSHA256.String(),
					}
				}
			}

		case TxnUnknown:
			sawAmbiguous = true
			cl.routes.markCooldown(target, pol.Now().Add(cooldownDur))
			if out.ProtocolMismatch {
				res.StoppedReason = "protocol_mismatch"
				return res, &SDKError{
					Sentinel:      ErrUnknownOutcome,
					Code:          string(model.ErrUnsupportedVersion),
					Category:      string(model.CategoryAmbiguous),
					Field:         "protocol",
					Message:       "protocol or identity mismatch encountered; automatic retry halted and pending preserved",
					ClientID:      pendInfo.ClientID.String(),
					Sequence:      pendInfo.Sequence,
					CommandSHA256: pendInfo.CommandSHA256.String(),
					Cause:         ErrProtocolMismatch,
				}
			}
			// Malformed/truncated or transport-ambiguous replies remain eligible for safe same-identity retry
			// while keeping sawAmbiguous sticky for the remainder of the budget.
		}

		if attempt == pol.MaxAttempts {
			res.StoppedReason = "max_attempts_exhausted"
			break
		}
		rem = deadline.Sub(pol.Now())
		if rem <= 0 {
			res.StoppedReason = "total_deadline_expired"
			break
		}
		j := pol.JitterFloat()
		if j < 0 {
			j = 0
		} else if j >= 1 {
			j = 0.999999
		}
		delay := time.Duration(float64(backoff) * (0.5 + 0.5*j))
		if delay > rem {
			delay = rem
		}
		if err := pol.Sleep(opCtx, delay); err != nil {
			res.StoppedReason = "context_canceled"
			return res, &SDKError{
				Sentinel:      ErrUnknownOutcome,
				Code:          string(model.ErrUnknownOutcome),
				Category:      string(model.CategoryAmbiguous),
				Field:         "retry",
				Message:       "canceled during retry backoff; pending preserved",
				ClientID:      pendInfo.ClientID.String(),
				Sequence:      pendInfo.Sequence,
				CommandSHA256: pendInfo.CommandSHA256.String(),
				Cause:         err,
			}
		}
		backoff *= 2
		if backoff > pol.MaxBackoff {
			backoff = pol.MaxBackoff
		}
	}

	if sawAmbiguous {
		return res, &SDKError{
			Sentinel:      ErrUnknownOutcome,
			Code:          string(model.ErrUnknownOutcome),
			Category:      string(model.CategoryAmbiguous),
			Field:         "retry",
			Message:       "retry budget exhausted after ambiguous attempt; pending command preserved",
			ClientID:      pendInfo.ClientID.String(),
			Sequence:      pendInfo.Sequence,
			CommandSHA256: pendInfo.CommandSHA256.String(),
		}
	}
	if !res.NeverTransmitted {
		return res, &SDKError{
			Sentinel:      ErrNotAdmitted,
			Code:          string(model.ErrNotLeader),
			Category:      string(model.CategoryLeadership),
			Field:         "retry",
			Message:       "retry budget exhausted with only explicit nonadmission responses; pending command conservatively preserved",
			ClientID:      pendInfo.ClientID.String(),
			Sequence:      pendInfo.Sequence,
			CommandSHA256: pendInfo.CommandSHA256.String(),
			Cause:         errors.New(res.StoppedReason),
		}
	}
	return res, &SDKError{
		Sentinel:      ErrCanceled,
		Code:          string(model.ErrCanceled),
		Category:      string(model.CategoryCanceled),
		Field:         "retry",
		Message:       "retry budget expired before any transmission",
		ClientID:      pendInfo.ClientID.String(),
		Sequence:      pendInfo.Sequence,
		CommandSHA256: pendInfo.CommandSHA256.String(),
	}
}
