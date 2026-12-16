// Package transaction implements VerityDB's pure, deterministic, bounded atomic
// transaction evaluator and single-boundary MVCC transition planner.
//
// It intentionally performs no filesystem I/O, locking, clock reads, or randomness,
// enabling identical execution in local WAL storage and future replicated consensus.
package transaction

import (
	"bytes"
	"math"

	"veritydb/internal/model"
	"veritydb/internal/storage/mvcc"
)

// StateReader exposes read-only lookup at a single applied logical boundary without
// permitting mutation or side effects. Satisfied by *mvcc.Root and *mvcc.Builder.
type StateReader interface {
	Version() uint64
	LookupLatest(key []byte) (mvcc.LookupResult, error)
}

// FailureSection identifies whether a deterministic transaction business failure
// originated in Assertions or Mutations.
type FailureSection string

const (
	SectionAssertion FailureSection = "ASSERTION"
	SectionMutation  FailureSection = "MUTATION"
)

// FailureReason provides a stable machine-readable explanation for a deterministic
// transaction rejection without leaking opaque user values.
type FailureReason string

const (
	ReasonKeyMissing          FailureReason = "KEY_MISSING"
	ReasonKeyPresent          FailureReason = "KEY_PRESENT"
	ReasonValueMismatch       FailureReason = "VALUE_MISMATCH"
	ReasonVersionMismatch     FailureReason = "VERSION_MISMATCH"
	ReasonInvalidIntegerWidth FailureReason = "INVALID_INTEGER_WIDTH"
	ReasonIntComparisonFalse  FailureReason = "INT_COMPARISON_FALSE"
	ReasonIntegerOverflow     FailureReason = "INTEGER_OVERFLOW"
)

// FailureDetail records the exact zero-based location and machine reason for a
// deterministic business rejection. Absence of failure is represented explicitly on
// TerminalResult.HasFailure because index 0 is a valid failing position.
type FailureDetail struct {
	Section FailureSection `json:"section"`
	Index   int            `json:"index"`
	Reason  FailureReason  `json:"reason"`
}

// Clone returns an independent copy of f (or nil if f is nil).
func (f *FailureDetail) Clone() *FailureDetail {
	if f == nil {
		return nil
	}
	cp := *f
	return &cp
}

// TerminalResult represents the deterministic outcome of executing an admitted
// canonical UserCommand against preceding state S(OutcomeVersion - 1).
// Operational errors (structural validation, I/O, poisoning) are returned separately as error.
type TerminalResult struct {
	Code             model.BusinessResultCode `json:"code"`
	OutcomeVersion   model.Version            `json:"outcome_version"`
	HasFailure       bool                     `json:"has_failure"`
	Failure          *FailureDetail           `json:"failure,omitempty"`
	EffectiveChanges int                      `json:"effective_changes"`
}

// Clone returns an owned deep copy of r so caller mutation cannot alias internal pointers.
func (r TerminalResult) Clone() TerminalResult {
	out := r
	out.Failure = r.Failure.Clone()
	return out
}

// Plan holds the deterministic TerminalResult and owned effective MVCC batch operations
// computed by Evaluate against preceding state S(next - 1).
type Plan struct {
	Result   TerminalResult
	BatchOps []mvcc.BatchOp
}

// Clone returns an owned deep copy of Plan.
func (p Plan) Clone() Plan {
	var ops []mvcc.BatchOp
	if len(p.BatchOps) > 0 {
		ops = make([]mvcc.BatchOp, len(p.BatchOps))
		for i, op := range p.BatchOps {
			var valCopy []byte
			if op.Kind == mvcc.KindPut {
				valCopy = cloneNonNilBytes(op.Value)
			}
			ops[i] = mvcc.BatchOp{
				Key:   cloneNonNilBytes(op.Key),
				Kind:  op.Kind,
				Value: valCopy,
			}
		}
	}
	return Plan{
		Result:   p.Result.Clone(),
		BatchOps: ops,
	}
}

// Prepared pairs an immutable candidate MVCC Root at next with its owned TerminalResult.
type Prepared struct {
	NextRoot *mvcc.Root
	Result   TerminalResult
}

func cloneNonNilBytes(b []byte) []byte {
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}

func isNilStateReader(base StateReader) bool {
	if base == nil {
		return true
	}
	switch v := base.(type) {
	case *mvcc.Root:
		return v == nil
	case *mvcc.Builder:
		return v == nil
	default:
		return false
	}
}

func failPlan(next uint64, code model.BusinessResultCode, section FailureSection, idx int, reason FailureReason) Plan {
	return Plan{
		Result: TerminalResult{
			Code:             code,
			OutcomeVersion:   model.Version(next),
			HasFailure:       true,
			Failure:          &FailureDetail{Section: section, Index: idx, Reason: reason},
			EffectiveChanges: 0,
		},
		BatchOps: nil,
	}
}

// Evaluate deterministically evaluates cmd's assertions and plans its distinct mutations
// solely against preceding state base, returning a pure Plan or an internal/admission error.
func Evaluate(base StateReader, next uint64, cmd model.UserCommand, limits model.Limits) (Plan, error) {
	if isNilStateReader(base) {
		return Plan{}, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "transaction.base",
			"preceding state reader must not be nil")
	}
	normCmd, err := model.ValidateUserCommand(cmd, limits)
	if err != nil {
		return Plan{}, err
	}

	curVer := base.Version()
	if curVer == math.MaxUint64 {
		return Plan{}, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "version",
			"version space exhausted at MaxUint64")
	}
	if next != curVer+1 {
		return Plan{}, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "version",
			"nonconsecutive transaction boundary: current=%d next=%d", curVer, next)
	}

	// Phase 1: Evaluate all assertions sequentially against S(curVer) only.
	for i, a := range normCmd.Assertions {
		lr, lerr := base.LookupLatest(a.Key)
		if lerr != nil {
			return Plan{}, lerr
		}
		switch a.Kind {
		case model.AssertExists:
			if lr.Status != mvcc.StatusPresent {
				return failPlan(next, model.ResultAssertionFailed, SectionAssertion, i, ReasonKeyMissing), nil
			}
		case model.AssertAbsent:
			if lr.Status == mvcc.StatusPresent {
				return failPlan(next, model.ResultAssertionFailed, SectionAssertion, i, ReasonKeyPresent), nil
			}
		case model.AssertValueEquals:
			if lr.Status != mvcc.StatusPresent {
				return failPlan(next, model.ResultAssertionFailed, SectionAssertion, i, ReasonKeyMissing), nil
			}
			if !bytes.Equal(lr.Value, a.Value) {
				return failPlan(next, model.ResultAssertionFailed, SectionAssertion, i, ReasonValueMismatch), nil
			}
		case model.AssertVersionEquals:
			// Tombstones are absent under MUTATION_VERSION_EQUAL; only present effective values match.
			if lr.Status != mvcc.StatusPresent {
				return failPlan(next, model.ResultAssertionFailed, SectionAssertion, i, ReasonKeyMissing), nil
			}
			if lr.MutationVersion != uint64(*a.ExpectedVersion) {
				return failPlan(next, model.ResultAssertionFailed, SectionAssertion, i, ReasonVersionMismatch), nil
			}
		case model.AssertIntAtLeast:
			if lr.Status != mvcc.StatusPresent {
				return failPlan(next, model.ResultAssertionFailed, SectionAssertion, i, ReasonKeyMissing), nil
			}
			curInt, decErr := model.DecodeInt64(lr.Value)
			if decErr != nil {
				return failPlan(next, model.ResultAssertionFailed, SectionAssertion, i, ReasonInvalidIntegerWidth), nil
			}
			if curInt < *a.IntValue {
				return failPlan(next, model.ResultAssertionFailed, SectionAssertion, i, ReasonIntComparisonFalse), nil
			}
		case model.AssertIntEquals:
			if lr.Status != mvcc.StatusPresent {
				return failPlan(next, model.ResultAssertionFailed, SectionAssertion, i, ReasonKeyMissing), nil
			}
			curInt, decErr := model.DecodeInt64(lr.Value)
			if decErr != nil {
				return failPlan(next, model.ResultAssertionFailed, SectionAssertion, i, ReasonInvalidIntegerWidth), nil
			}
			if curInt != *a.IntValue {
				return failPlan(next, model.ResultAssertionFailed, SectionAssertion, i, ReasonIntComparisonFalse), nil
			}
		default:
			return Plan{}, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "assertions.kind",
				"unhandled assertion kind 0x%02x", uint8(a.Kind))
		}
	}

	// Phase 2: All assertions passed; plan distinct mutations sequentially against S(curVer).
	ops := make([]mvcc.BatchOp, 0, len(normCmd.Mutations))
	for i, m := range normCmd.Mutations {
		switch m.Kind {
		case model.MutPut:
			ops = append(ops, mvcc.BatchOp{
				Key:   cloneNonNilBytes(m.Key),
				Kind:  mvcc.KindPut,
				Value: cloneNonNilBytes(m.Value),
			})
		case model.MutDelete:
			lr, lerr := base.LookupLatest(m.Key)
			if lerr != nil {
				return Plan{}, lerr
			}
			if lr.Status == mvcc.StatusPresent {
				ops = append(ops, mvcc.BatchOp{
					Key:  cloneNonNilBytes(m.Key),
					Kind: mvcc.KindDelete,
				})
			}
		case model.MutAddInt64:
			lr, lerr := base.LookupLatest(m.Key)
			if lerr != nil {
				return Plan{}, lerr
			}
			if lr.Status != mvcc.StatusPresent {
				return failPlan(next, model.ResultKeyAbsent, SectionMutation, i, ReasonKeyMissing), nil
			}
			curInt, decErr := model.DecodeInt64(lr.Value)
			if decErr != nil {
				return failPlan(next, model.ResultInvalidInteger, SectionMutation, i, ReasonInvalidIntegerWidth), nil
			}
			sum, addErr := model.CheckedAddInt64(curInt, *m.Delta)
			if addErr != nil {
				return failPlan(next, model.ResultIntegerOverflow, SectionMutation, i, ReasonIntegerOverflow), nil
			}
			ops = append(ops, mvcc.BatchOp{
				Key:   cloneNonNilBytes(m.Key),
				Kind:  mvcc.KindPut,
				Value: model.EncodeInt64(sum),
			})
		default:
			return Plan{}, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "mutations.kind",
				"unhandled mutation kind 0x%02x", uint8(m.Kind))
		}
	}

	return Plan{
		Result: TerminalResult{
			Code:             model.ResultOK,
			OutcomeVersion:   model.Version(next),
			HasFailure:       false,
			Failure:          nil,
			EffectiveChanges: len(ops),
		},
		BatchOps: ops,
	}, nil
}

// Prepare computes the pure deterministic transition against immutable base *mvcc.Root
// and constructs the candidate immutable *mvcc.Root at next without mutating base.
func Prepare(base *mvcc.Root, next uint64, cmd model.UserCommand, limits model.Limits) (Prepared, error) {
	if base == nil {
		return Prepared{}, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "mvcc.root",
			"preceding root must not be nil")
	}
	plan, err := Evaluate(base, next, cmd, limits)
	if err != nil {
		return Prepared{}, err
	}
	nextRoot, err := base.ApplyBatch(next, plan.BatchOps)
	if err != nil {
		return Prepared{}, err
	}
	return Prepared{
		NextRoot: nextRoot,
		Result:   plan.Result.Clone(),
	}, nil
}

// ApplyToBuilder executes the identical pure transaction evaluator against private replay builder b
// and atomically advances b to next. Returns an unchanged builder on any error.
func ApplyToBuilder(b *mvcc.Builder, next uint64, cmd model.UserCommand, limits model.Limits) (TerminalResult, error) {
	if b == nil {
		return TerminalResult{}, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "mvcc.builder",
			"replay builder must not be nil")
	}
	plan, err := Evaluate(b, next, cmd, limits)
	if err != nil {
		return TerminalResult{}, err
	}
	if err := b.ApplyBatch(next, plan.BatchOps); err != nil {
		return TerminalResult{}, err
	}
	return plan.Result.Clone(), nil
}
