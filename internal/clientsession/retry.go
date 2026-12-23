package clientsession

import (
	"context"
	"math/rand"
	"strings"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/rsmclient"
	"veritydb/internal/session"
	"veritydb/pkg/protocol"
)

const (
	DefaultTotalTimeout   = 10 * time.Second
	DefaultAttemptTimeout = 1 * time.Second
	DefaultInitialBackoff = 50 * time.Millisecond
	DefaultMaxBackoff     = 500 * time.Millisecond
	DefaultMaxAttempts    = 12
)

// RetryPolicy configures bounded same-payload retry behavior for a durable session.
type RetryPolicy struct {
	TotalTimeout   time.Duration
	AttemptTimeout time.Duration
	InitialBackoff time.Duration
	MaxBackoff     time.Duration
	MaxAttempts    int
	Now            func() time.Time
	Sleep          func(ctx context.Context, d time.Duration) error
	JitterFloat    func() float64 // returns [0.0, 1.0)
}

func (p RetryPolicy) normalized() RetryPolicy {
	if p.TotalTimeout <= 0 {
		p.TotalTimeout = DefaultTotalTimeout
	}
	if p.AttemptTimeout <= 0 {
		p.AttemptTimeout = DefaultAttemptTimeout
	}
	if p.InitialBackoff <= 0 {
		p.InitialBackoff = DefaultInitialBackoff
	}
	if p.MaxBackoff <= 0 {
		p.MaxBackoff = DefaultMaxBackoff
	}
	if p.MaxBackoff < p.InitialBackoff {
		p.MaxBackoff = p.InitialBackoff
	}
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = DefaultMaxAttempts
	}
	if p.Now == nil {
		p.Now = time.Now
	}
	if p.Sleep == nil {
		p.Sleep = defaultSleepCtx
	}
	if p.JitterFloat == nil {
		p.JitterFloat = rand.Float64
	}
	return p
}

func defaultSleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// AttemptLog records safe per-attempt metadata without raw payload values.
type AttemptLog struct {
	AttemptNum     int                        `json:"attempt_num"`
	AttemptID      string                     `json:"attempt_id"`
	Endpoint       string                     `json:"endpoint"`
	HTTPStatus     int                        `json:"http_status,omitempty"`
	Classification protocol.TxnClassification `json:"classification"`
	Decision       string                     `json:"decision,omitempty"`
	ErrorCode      model.ErrorCode            `json:"error_code,omitempty"`
	CarryingIndex  uint64                     `json:"carrying_index,omitempty"`
	OriginalVer    uint64                     `json:"original_version,omitempty"`
}

// ResumeResult separates verified remote outcome from local durability persistence status.
type ResumeResult struct {
	Pending          PendingCommand              `json:"-"`
	Attempts         []AttemptLog                `json:"attempts"`
	FinalOutcome     rsmclient.TxnAttemptOutcome `json:"-"`
	Saved            *SavedResult                `json:"-"`
	NeverTransmitted bool                        `json:"never_transmitted"`
	LocalPersistErr  error                       `json:"-"`
	StoppedReason    string                      `json:"stopped_reason"`
}

// Transport abstracts rsmclient calls so unit tests can script deterministic discovery & responses.
type Transport interface {
	DiscoverAdmissionReadyLeader(ctx context.Context, endpoints []string) (rsmclient.StatusResponse, bool)
	SubmitCanonicalBytesOnce(ctx context.Context, endpoint string, cmd model.UserCommand, canon []byte, attemptID string, useStructured bool) rsmclient.TxnAttemptOutcome
}

// ResumePending reads the exact durably saved PENDING command and drives bounded same-payload
// retries across configured endpoints only.
//
// Invariants enforced:
//   - Never transmits before LoadPending() confirms durable PENDING state.
//   - Never mutates ClientID, Sequence, or CommandBytes across attempts.
//   - Assigns a fresh per-attempt correlation ID on every send.
//   - Stops immediately on ACCEPTED_NEW, ACCEPTED_REPLAY, IDENTITY_REFUSED, invalid/unsupported
//     errors, protocol anomalies, or caller cancellation.
//   - Preserves PENDING on UNKNOWN even after a later NOT_LEADER attempt.
//   - Never reports sequence progression complete unless SaveAcceptedResult succeeds durably.
func ResumePending(ctx context.Context, store *Store, tr Transport, endpoints []string, policy RetryPolicy) (ResumeResult, error) {
	if store == nil {
		return ResumeResult{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "store", "session store is required")
	}
	if tr == nil {
		return ResumeResult{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "transport", "transport is required")
	}
	if len(endpoints) == 0 {
		return ResumeResult{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "endpoints", "at least one configured endpoint is required")
	}
	pol := policy.normalized()

	pend, err := store.LoadPending()
	if err != nil {
		return ResumeResult{}, err
	}

	res := ResumeResult{
		Pending:          pend,
		NeverTransmitted: true,
	}

	normEps := make([]string, 0, len(endpoints))
	for _, ep := range endpoints {
		e := strings.TrimSpace(ep)
		if e != "" {
			normEps = append(normEps, e)
		}
	}
	if len(normEps) == 0 {
		return res, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "endpoints", "no non-empty configured endpoints")
	}

	deadline := pol.Now().Add(pol.TotalTimeout)
	epIdx := 0
	backoff := pol.InitialBackoff
	sawAmbiguous := false

	for attempt := 1; attempt <= pol.MaxAttempts; attempt++ {
		if ctx.Err() != nil {
			res.StoppedReason = "context_canceled"
			if res.NeverTransmitted {
				return res, model.WrapError(model.ErrCanceled, model.CategoryCanceled, "retry", "canceled before transmission", ctx.Err())
			}
			return res, model.WrapError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "retry", "canceled after prior transmission; pending preserved", ctx.Err())
		}
		rem := deadline.Sub(pol.Now())
		if rem <= 0 {
			res.StoppedReason = "total_deadline_expired"
			break
		}

		// Advisory leader discovery bounded by attempt timeout (never authorizes a terminal result).
		attDur := pol.AttemptTimeout
		if rem < attDur {
			attDur = rem
		}
		target := normEps[epIdx%len(normEps)]
		epIdx++
		discCtx, discCancel := context.WithTimeout(ctx, attDur)
		if st, ok := tr.DiscoverAdmissionReadyLeader(discCtx, normEps); ok && st.Endpoint != "" {
			target = st.Endpoint
		}
		discCancel()

		if ctx.Err() != nil {
			res.StoppedReason = "context_canceled"
			if res.NeverTransmitted {
				return res, model.WrapError(model.ErrCanceled, model.CategoryCanceled, "retry", "canceled before transmission", ctx.Err())
			}
			return res, model.WrapError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "retry", "canceled after prior transmission; pending preserved", ctx.Err())
		}
		rem = deadline.Sub(pol.Now())
		if rem <= 0 {
			res.StoppedReason = "total_deadline_expired"
			break
		}
		attDur = pol.AttemptTimeout
		if rem < attDur {
			attDur = rem
		}

		attemptID := rsmclient.GenerateAttemptID("p08")
		attCtx, attCancel := context.WithTimeout(ctx, attDur)
		out := tr.SubmitCanonicalBytesOnce(attCtx, target, pend.Command, pend.CommandBytes, attemptID, false)
		attCancel()
		res.NeverTransmitted = false
		res.FinalOutcome = out

		al := AttemptLog{
			AttemptNum:     attempt,
			AttemptID:      attemptID,
			Endpoint:       target,
			HTTPStatus:     out.HTTPStatus,
			Classification: out.Classification,
			Decision:       out.Decision,
		}
		if out.Error != nil {
			al.ErrorCode = out.Error.Code
		}
		if out.Result != nil {
			al.CarryingIndex = uint64(out.Result.CarryingEntryIndex)
			al.OriginalVer = uint64(out.Result.OutcomeVersion)
		} else if out.Refusal != nil {
			al.CarryingIndex = uint64(out.Refusal.CarryingEntryIndex)
			al.ErrorCode = out.Refusal.Code
		}
		res.Attempts = append(res.Attempts, al)

		switch out.Classification {
		case protocol.TxnTerminal:
			switch out.Decision {
			case session.DecisionAcceptedNew, session.DecisionAcceptedReplay:
				saved, perr := store.SaveAcceptedResult(pend.CommandSHA256, out.CanonicalResult)
				if perr != nil {
					res.LocalPersistErr = perr
					res.StoppedReason = "local_result_persist_failed"
					return res, perr
				}
				res.Saved = &saved
				res.StoppedReason = out.Decision
				return res, nil

			case session.DecisionIdentityRefused:
				// Do NOT retry automatically or advance local sequence; preserve PENDING for reconciliation.
				res.StoppedReason = "identity_refused"
				if out.Refusal != nil {
					return res, model.FormatCodedError(out.Refusal.Code, model.CategorySession, "session.refusal",
						"ordered identity refusal at carrying index %d", out.Refusal.CarryingEntryIndex)
				}
				return res, model.NewError(model.ErrRequestIDConflict, model.CategorySession, "session.refusal", "ordered identity refusal")

			default:
				res.StoppedReason = "malformed_terminal_decision"
				return res, model.NewError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "retry",
					"malformed terminal decision from server; pending preserved")
			}

		case protocol.TxnNotAdmitted:
			if out.Error != nil {
				switch out.Error.Code {
				case model.ErrInvalidCommand, model.ErrUnsupportedVersion, model.ErrLimitExceeded, model.ErrInvalidConfig:
					res.StoppedReason = "permanent_not_admitted"
					return res, model.NewError(out.Error.Code, out.Error.Category, out.Error.Field, out.Error.Message)
				case model.ErrNotLeader, model.ErrVersionNotApplied, model.ErrOverload, model.ErrPoisoned, model.ErrStorageFailure, model.ErrCanceled:
					// Retryable transient unavailability if budget remains.
				default:
					res.StoppedReason = "non_retryable_not_admitted"
					return res, model.NewError(out.Error.Code, out.Error.Category, out.Error.Field, out.Error.Message)
				}
			}

		case protocol.TxnUnknown:
			sawAmbiguous = true
			if out.MalformedServer {
				res.StoppedReason = "malformed_server_response"
				return res, model.NewError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "retry",
					"server returned malformed/inconsistent response; pending preserved without advancing")
			}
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
		if err := pol.Sleep(ctx, delay); err != nil {
			res.StoppedReason = "context_canceled"
			return res, model.WrapError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "retry",
				"canceled during retry backoff; pending preserved", err)
		}
		backoff *= 2
		if backoff > pol.MaxBackoff {
			backoff = pol.MaxBackoff
		}
	}

	if sawAmbiguous || !res.NeverTransmitted {
		// Even if the final attempt was NOT_LEADER, an earlier ambiguous attempt may have committed.
		return res, model.NewError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "retry",
			"retry budget exhausted; logical outcome remains UNKNOWN and pending command is preserved")
	}
	return res, model.NewError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "retry",
		"retry budget exhausted before any transmission completed")
}
