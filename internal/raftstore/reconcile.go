package raftstore

import (
	"bytes"
	"fmt"
	"math"

	"veritydb/internal/model"
	"veritydb/internal/transport/wire"
)

// LogPos identifies a logical (Index, Term) pair in a Raft log.
type LogPos struct {
	Index uint64
	Term  uint64
}

// LastPosition returns the (Index, Term) of the final durable entry or (baseIndex, baseTerm) when empty.
func LastPosition(baseIndex, baseTerm uint64, entries []wire.LogEntry) LogPos {
	if len(entries) == 0 {
		return LogPos{Index: baseIndex, Term: baseTerm}
	}
	last := entries[len(entries)-1]
	return LogPos{Index: last.Index, Term: last.Term}
}

// HasEntry reports whether index is covered by [baseIndex+1 .. lastIndex].
func HasEntry(baseIndex uint64, entries []wire.LogEntry, index uint64) bool {
	if index <= baseIndex {
		return false
	}
	offset := index - baseIndex - 1
	return offset < uint64(len(entries))
}

// TermAt returns the term for index when index >= baseIndex and <= lastIndex, using
// base-aware checked arithmetic without allocating or indexing out of bounds.
func TermAt(baseIndex, baseTerm uint64, entries []wire.LogEntry, index uint64) (uint64, bool) {
	if index < baseIndex {
		return 0, false
	}
	if index == baseIndex {
		return baseTerm, true
	}
	offset := index - baseIndex - 1
	if offset >= uint64(len(entries)) {
		return 0, false
	}
	return entries[int(offset)].Term, true
}

// FirstIndexOfTerm finds the smallest retained log index > baseIndex carrying term.
func FirstIndexOfTerm(baseIndex uint64, entries []wire.LogEntry, term uint64) (uint64, bool) {
	if term == 0 || len(entries) == 0 {
		return 0, false
	}
	// Entries have nondecreasing terms, so first occurrence can be found cleanly.
	for i := range entries {
		if entries[i].Term == term {
			return entries[i].Index, true
		}
		if entries[i].Term > term {
			break
		}
	}
	_ = baseIndex
	return 0, false
}

// LastIndexOfTerm finds the largest retained log index carrying term (used for leader conflict hints).
func LastIndexOfTerm(entries []wire.LogEntry, term uint64) (uint64, bool) {
	if term == 0 || len(entries) == 0 {
		return 0, false
	}
	for i := len(entries) - 1; i >= 0; i-- {
		if entries[i].Term == term {
			return entries[i].Index, true
		}
		if entries[i].Term < term {
			break
		}
	}
	return 0, false
}

// SliceFromOwned returns up to maxCount entries starting at startIndex totaling <= maxPayloadBytes,
// ensuring at least 1 entry is checked only if it fits within maxPayloadBytes (unless empty).
func SliceFromOwned(baseIndex uint64, entries []wire.LogEntry, startIndex uint64, maxCount int, maxPayloadBytes int) ([]wire.LogEntry, error) {
	if startIndex <= baseIndex {
		return nil, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "start_index",
			"start index %d is at or below base index %d", startIndex, baseIndex)
	}
	offset := startIndex - baseIndex - 1
	if offset > uint64(len(entries)) {
		return nil, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "start_index",
			"start index %d exceeds last index + 1 (%d)", startIndex, baseIndex+uint64(len(entries))+1)
	}
	if offset == uint64(len(entries)) || maxCount == 0 {
		return nil, nil
	}
	if maxCount < 0 {
		maxCount = len(entries)
	}
	var out []wire.LogEntry
	used := 0
	for i := int(offset); i < len(entries) && len(out) < maxCount; i++ {
		e := entries[i]
		if maxPayloadBytes > 0 && used+len(e.Payload) > maxPayloadBytes {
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

// ReconcileAction classifies the pure plan produced for an inbound AppendEntries request.
type ReconcileAction uint8

const (
	ReconcileNoMutation ReconcileAction = iota + 1
	ReconcileAppendSuffix
	ReconcileReplaceSuffix
	ReconcileRejectMissingSuffix
	ReconcileRejectConflictTerm
	ReconcileFailCompactedBase
	ReconcileFailContradiction
	ReconcileFailProtectedCommit
)

// ReconcilePlan is the pure decision for applying req against a local log view.
type ReconcilePlan struct {
	Action        ReconcileAction
	ConflictIndex uint64
	ConflictTerm  uint64
	MutateEntries []wire.LogEntry // Suffix to append (ReconcileAppendSuffix) or replace at ConflictIndex (ReconcileReplaceSuffix).
	VerifiedMatch uint64          // Exact req.PrevLogIndex + uint64(len(req.Entries)) for successful plans.
	Reason        string
}

// PlanReconciliation computes the pure AppendEntries log reconciliation plan without mutating disk or memory.
// It preserves uncommitted divergent suffixes on heartbeats or non-conflicting prefixes, detects
// same-(Index, Term) byte contradictions, and forbids replacing any entry <= commitIndex or <= baseIndex.
// ValidateIncomingEntries enforces Phase 06 structural bounds on an incoming AppendEntries slice
// without mutating storage, rejecting index gaps, overflow, non-monotonic terms, terms > leaderTerm,
// and non-canonical user command bytes.
func ValidateIncomingEntries(leaderTerm, prevIndex, prevTerm uint64, incoming []wire.LogEntry, cmdLimits model.Limits) error {
	if leaderTerm == 0 || (prevIndex == 0) != (prevTerm == 0) || prevTerm > leaderTerm {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "append_entries",
			"invalid AppendEntries term/prev fields")
	}
	if prevIndex > math.MaxUint64-uint64(len(incoming)) {
		return model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "prev_log_index",
			"AppendEntries index range overflows uint64")
	}
	expectedIdx := prevIndex + 1
	lastTerm := prevTerm
	for _, inc := range incoming {
		if inc.Index != expectedIdx || inc.Index == 0 || inc.Index > MaxRepresentableLogIndex {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "entries",
				"non-contiguous or unrepresentable entry index %d (want %d)", inc.Index, expectedIdx)
		}
		if inc.Term == 0 || inc.Term < lastTerm || inc.Term > leaderTerm {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "entries",
				"entry %d term %d violates monotonicity/leader_term bounds (%d..%d)", inc.Index, inc.Term, lastTerm, leaderTerm)
		}
		if err := ValidateEntryPayload(inc, cmdLimits, leaderTerm); err != nil {
			return err
		}
		expectedIdx++
		lastTerm = inc.Term
	}
	return nil
}

func PlanReconciliation(
	baseIndex, baseTerm uint64,
	entries []wire.LogEntry,
	commitIndex uint64,
	leaderTerm uint64,
	prevIndex, prevTerm uint64,
	incoming []wire.LogEntry,
	cmdLimits model.Limits,
) (ReconcilePlan, error) {
	if err := ValidateIncomingEntries(leaderTerm, prevIndex, prevTerm, incoming, cmdLimits); err != nil {
		return ReconcilePlan{}, err
	}

	if prevIndex < baseIndex {
		return ReconcilePlan{
			Action: ReconcileFailCompactedBase,
			Reason: fmt.Sprintf("prev_log_index %d is below local base_index %d", prevIndex, baseIndex),
		}, nil
	}

	lastPos := LastPosition(baseIndex, baseTerm, entries)
	if prevIndex > lastPos.Index {
		return ReconcilePlan{
			Action:        ReconcileRejectMissingSuffix,
			ConflictIndex: lastPos.Index + 1,
			ConflictTerm:  0,
			Reason:        "missing log prefix before prev_log_index",
		}, nil
	}

	localPrevTerm, ok := TermAt(baseIndex, baseTerm, entries, prevIndex)
	if !ok {
		return ReconcilePlan{}, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "term_at",
			"TermAt failed despite bounds check")
	}
	if localPrevTerm != prevTerm {
		firstIdx, hasFirst := FirstIndexOfTerm(baseIndex, entries, localPrevTerm)
		if !hasFirst || firstIdx <= baseIndex {
			firstIdx = prevIndex
		}
		return ReconcilePlan{
			Action:        ReconcileRejectConflictTerm,
			ConflictIndex: firstIdx,
			ConflictTerm:  localPrevTerm,
			Reason:        fmt.Sprintf("term mismatch at prev_log_index %d: local=%d req=%d", prevIndex, localPrevTerm, prevTerm),
		}, nil
	}

	verifiedMatch := prevIndex + uint64(len(incoming))

	for i, inc := range incoming {
		if inc.Index <= lastPos.Index {
			offset := int(inc.Index - baseIndex - 1)
			existing := entries[offset]
			if existing.Term == inc.Term {
				if existing.Kind != inc.Kind || !bytes.Equal(existing.Payload, inc.Payload) {
					return ReconcilePlan{
						Action:        ReconcileFailContradiction,
						ConflictIndex: inc.Index,
						ConflictTerm:  existing.Term,
						Reason:        fmt.Sprintf("fatal log contradiction at (%d, term=%d): content/kind mismatch", inc.Index, inc.Term),
					}, nil
				}
				continue
			}

			// First differing entry term: never overwrite commitIndex or baseIndex.
			if inc.Index <= commitIndex || inc.Index <= baseIndex {
				return ReconcilePlan{
					Action:        ReconcileFailProtectedCommit,
					ConflictIndex: inc.Index,
					ConflictTerm:  existing.Term,
					Reason:        fmt.Sprintf("refusing conflict replacement at protected index %d (commit=%d base=%d)", inc.Index, commitIndex, baseIndex),
				}, nil
			}
			rep := cloneLogEntries(incoming[i:])
			return ReconcilePlan{
				Action:        ReconcileReplaceSuffix,
				ConflictIndex: inc.Index,
				ConflictTerm:  existing.Term,
				MutateEntries: rep,
				VerifiedMatch: verifiedMatch,
			}, nil
		}

		// No conflict on overlapping entries; remaining tail goes strictly past lastPos.Index.
		app := cloneLogEntries(incoming[i:])
		return ReconcilePlan{
			Action:        ReconcileAppendSuffix,
			MutateEntries: app,
			VerifiedMatch: verifiedMatch,
		}, nil
	}

	// All incoming entries (including empty heartbeat) already match durable prefix.
	return ReconcilePlan{
		Action:        ReconcileNoMutation,
		VerifiedMatch: verifiedMatch,
	}, nil
}

func cloneLogEntries(in []wire.LogEntry) []wire.LogEntry {
	out := make([]wire.LogEntry, len(in))
	for i, e := range in {
		out[i] = wire.LogEntry{
			Index:   e.Index,
			Term:    e.Term,
			Kind:    e.Kind,
			Payload: bytes.Clone(e.Payload),
		}
	}
	return out
}
