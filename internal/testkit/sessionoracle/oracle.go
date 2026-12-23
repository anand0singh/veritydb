// Package sessionoracle provides a completely independent Phase 08 serial
// reference oracle and copied-trace invariant checker.
//
// It intentionally imports ZERO code from internal/session, internal/statemachine,
// internal/transaction, internal/storage/mvcc, or internal/clientsession.
package sessionoracle

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/big"

	"veritydb/internal/model"
)

var (
	bigMinInt64 = big.NewInt(-1 << 63)
	bigMaxInt64 = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 63), big.NewInt(1))
)

// KVState holds a simple copied snapshot of one key's current value and last mutation version.
type KVState struct {
	Present bool
	Value   []byte
	Version uint64
}

// AcceptedEntry holds the full original canonical command and independently encoded VDBRES01 bytes.
type AcceptedEntry struct {
	ClientID         model.ClientID
	Sequence         uint64
	OriginalBytes    []byte
	Fingerprint      [32]byte
	OriginalVersion  uint64
	Code             model.BusinessResultCode
	HasFailure       bool
	FailureStage     uint8
	FailurePos       uint16
	FailureReason    uint16
	EffectiveChanges uint16
	ResultBytes      []byte
}

// StepResult is the independently derived outcome of applying one ordered committed entry.
type StepResult struct {
	Index            uint64
	Decision         string // "NOOP" | "ACCEPTED_NEW" | "ACCEPTED_REPLAY" | "IDENTITY_REFUSED"
	RefusalCode      model.ErrorCode
	ExpectedSequence uint64
	Accepted         *AcceptedEntry
	Mutations        int
}

// Oracle is a simple independent reference model using ordinary Go maps and math/big.
type Oracle struct {
	Boundary uint64
	KV       map[string]KVState
	Sessions map[model.ClientID]map[uint64]AcceptedEntry
	LastSeq  map[model.ClientID]uint64
	Limits   model.Limits
}

// New creates an empty Phase 08 reference Oracle at boundary 0.
func New() *Oracle {
	return &Oracle{
		KV:       make(map[string]KVState),
		Sessions: make(map[model.ClientID]map[uint64]AcceptedEntry),
		LastSeq:  make(map[model.ClientID]uint64),
		Limits:   model.DefaultLimits(),
	}
}

// Apply evaluates one committed entry (isNoop or canonical VDBC bytes) strictly in order.
func (o *Oracle) Apply(index uint64, isNoop bool, payload []byte) (StepResult, error) {
	if index != o.Boundary+1 {
		return StepResult{}, fmt.Errorf("oracle non-consecutive index %d (boundary %d)", index, o.Boundary)
	}
	o.Boundary = index
	if isNoop {
		if len(payload) != 0 {
			return StepResult{}, fmt.Errorf("oracle noop carries payload at %d", index)
		}
		return StepResult{Index: index, Decision: "NOOP"}, nil
	}
	cmd, err := model.DecodeUserCommand(payload, o.Limits)
	if err != nil {
		return StepResult{}, fmt.Errorf("oracle decode command at %d: %w", index, err)
	}
	fp := sha256.Sum256(payload)
	last := o.LastSeq[cmd.ClientID]
	seq := uint64(cmd.Sequence)

	if seq <= last {
		ent, ok := o.Sessions[cmd.ClientID][seq]
		if !ok {
			return StepResult{}, fmt.Errorf("oracle invariant: missing accepted record %s/%d", cmd.ClientID, seq)
		}
		if ent.Fingerprint != fp {
			return StepResult{
				Index:       index,
				Decision:    "IDENTITY_REFUSED",
				RefusalCode: model.ErrRequestIDConflict,
			}, nil
		}
		cp := ent
		cp.ResultBytes = bytes.Clone(ent.ResultBytes)
		cp.OriginalBytes = bytes.Clone(ent.OriginalBytes)
		return StepResult{
			Index:    index,
			Decision: "ACCEPTED_REPLAY",
			Accepted: &cp,
		}, nil
	}

	if seq != last+1 {
		return StepResult{
			Index:            index,
			Decision:         "IDENTITY_REFUSED",
			RefusalCode:      model.ErrSequenceGap,
			ExpectedSequence: last + 1,
		}, nil
	}

	// Independent evaluation using math/big for checked integer arithmetic.
	ent := AcceptedEntry{
		ClientID:        cmd.ClientID,
		Sequence:        seq,
		OriginalBytes:   bytes.Clone(payload),
		Fingerprint:     fp,
		OriginalVersion: index,
		Code:            model.ResultOK,
		FailurePos:      0xffff,
	}

	type planned struct {
		key string
		del bool
		val []byte
	}
	var ops []planned

	// Assertions.
	for i, a := range cmd.Assertions {
		ks := o.KV[string(a.Key)]
		switch a.Kind {
		case model.AssertExists:
			if !ks.Present {
				ent = failEntry(ent, model.ResultAssertionFailed, 1, uint16(i), 1)
				goto record
			}
		case model.AssertAbsent:
			if ks.Present {
				ent = failEntry(ent, model.ResultAssertionFailed, 1, uint16(i), 2)
				goto record
			}
		case model.AssertValueEquals:
			if !ks.Present {
				ent = failEntry(ent, model.ResultAssertionFailed, 1, uint16(i), 1)
				goto record
			}
			if !bytes.Equal(ks.Value, a.Value) {
				ent = failEntry(ent, model.ResultAssertionFailed, 1, uint16(i), 3)
				goto record
			}
		case model.AssertVersionEquals:
			if !ks.Present {
				ent = failEntry(ent, model.ResultAssertionFailed, 1, uint16(i), 1)
				goto record
			}
			if ks.Version != uint64(*a.ExpectedVersion) {
				ent = failEntry(ent, model.ResultAssertionFailed, 1, uint16(i), 4)
				goto record
			}
		case model.AssertIntAtLeast, model.AssertIntEquals:
			if !ks.Present {
				ent = failEntry(ent, model.ResultAssertionFailed, 1, uint16(i), 1)
				goto record
			}
			if len(ks.Value) != 8 {
				ent = failEntry(ent, model.ResultAssertionFailed, 1, uint16(i), 5)
				goto record
			}
			cur := big.NewInt(int64(binary.BigEndian.Uint64(ks.Value)))
			want := big.NewInt(*a.IntValue)
			cmp := cur.Cmp(want)
			if (a.Kind == model.AssertIntAtLeast && cmp < 0) || (a.Kind == model.AssertIntEquals && cmp != 0) {
				ent = failEntry(ent, model.ResultAssertionFailed, 1, uint16(i), 6)
				goto record
			}
		default:
			return StepResult{}, fmt.Errorf("oracle unsupported assertion kind %d", a.Kind)
		}
	}

	// Mutations planned privately before mutating o.KV.
	for i, m := range cmd.Mutations {
		ks := o.KV[string(m.Key)]
		switch m.Kind {
		case model.MutPut:
			ops = append(ops, planned{key: string(m.Key), val: bytes.Clone(m.Value)})
		case model.MutDelete:
			if ks.Present {
				ops = append(ops, planned{key: string(m.Key), del: true})
			}
		case model.MutAddInt64:
			if !ks.Present {
				ent = failEntry(ent, model.ResultKeyAbsent, 2, uint16(i), 1)
				goto record
			}
			if len(ks.Value) != 8 {
				ent = failEntry(ent, model.ResultInvalidInteger, 2, uint16(i), 5)
				goto record
			}
			sum := new(big.Int).Add(
				big.NewInt(int64(binary.BigEndian.Uint64(ks.Value))),
				big.NewInt(*m.Delta),
			)
			if sum.Cmp(bigMinInt64) < 0 || sum.Cmp(bigMaxInt64) > 0 {
				ent = failEntry(ent, model.ResultIntegerOverflow, 2, uint16(i), 7)
				goto record
			}
			buf := make([]byte, 8)
			binary.BigEndian.PutUint64(buf, uint64(sum.Int64()))
			ops = append(ops, planned{key: string(m.Key), val: buf})
		default:
			return StepResult{}, fmt.Errorf("oracle unsupported mutation kind %d", m.Kind)
		}
	}

	for _, op := range ops {
		if op.del {
			o.KV[op.key] = KVState{Present: false, Version: index}
		} else {
			o.KV[op.key] = KVState{Present: true, Value: op.val, Version: index}
		}
	}
	ent.EffectiveChanges = uint16(len(ops))

record:
	ent.ResultBytes = encodeIndependentVDBRES01(ent)
	if o.Sessions[cmd.ClientID] == nil {
		o.Sessions[cmd.ClientID] = make(map[uint64]AcceptedEntry)
	}
	o.Sessions[cmd.ClientID][seq] = ent
	o.LastSeq[cmd.ClientID] = seq
	cp := ent
	cp.ResultBytes = bytes.Clone(ent.ResultBytes)
	cp.OriginalBytes = bytes.Clone(ent.OriginalBytes)
	return StepResult{
		Index:     index,
		Decision:  "ACCEPTED_NEW",
		Accepted:  &cp,
		Mutations: int(ent.EffectiveChanges),
	}, nil
}

func failEntry(ent AcceptedEntry, code model.BusinessResultCode, stage uint8, pos uint16, reason uint16) AcceptedEntry {
	ent.Code = code
	ent.HasFailure = true
	ent.FailureStage = stage
	ent.FailurePos = pos
	ent.FailureReason = reason
	ent.EffectiveChanges = 0
	return ent
}

func encodeIndependentVDBRES01(e AcceptedEntry) []byte {
	var codeNum uint16
	switch e.Code {
	case model.ResultOK:
		codeNum = 0
	case model.ResultAssertionFailed:
		codeNum = 1
	case model.ResultKeyAbsent:
		codeNum = 2
	case model.ResultInvalidInteger:
		codeNum = 3
	case model.ResultIntegerOverflow:
		codeNum = 4
	}
	out := make([]byte, 90)
	copy(out[0:8], "VDBRES01")
	binary.BigEndian.PutUint16(out[8:10], 1)
	binary.BigEndian.PutUint16(out[10:12], codeNum)
	copy(out[12:28], e.ClientID[:])
	binary.BigEndian.PutUint64(out[28:36], e.Sequence)
	copy(out[36:68], e.Fingerprint[:])
	binary.BigEndian.PutUint64(out[68:76], e.OriginalVersion)
	out[76] = e.FailureStage
	out[77] = 0
	binary.BigEndian.PutUint16(out[78:80], e.FailurePos)
	binary.BigEndian.PutUint16(out[80:82], e.FailureReason)
	binary.BigEndian.PutUint16(out[82:84], e.EffectiveChanges)
	return out
}

// TraceEvent captures an observable execution event for independent §8.3 checking.
type TraceEvent struct {
	ClientID         model.ClientID
	Sequence         uint64
	PayloadFP        [32]byte
	IsRetry          bool
	ClientHasPending bool // true iff durable PENDING was fsynced before send
	CarryingIndex    uint64
	Committed        bool
	LocalCacheHit    bool
	Decision         string // ACCEPTED_NEW | ACCEPTED_REPLAY | IDENTITY_REFUSED
	RefusalCode      model.ErrorCode
	OriginalVersion  uint64
	MutationsAtIndex int
	HasSessionRecord bool
	ClientNextSeq    uint64 // observed client next_sequence AFTER this event
}

// CheckTrace validates a sequence of TraceEvents against all Phase 08 safety invariants
// (used directly for positive runs and all 8 mandatory negative controls from §8.3).
func CheckTrace(events []TraceEvent) error {
	accepted := make(map[model.ClientID]map[uint64]uint64)     // client -> seq -> originalVersion
	acceptedFP := make(map[model.ClientID]map[uint64][32]byte) // client -> seq -> fingerprint
	seenRetryFP := make(map[[32]byte]model.ClientID)

	for i, ev := range events {
		if !ev.ClientHasPending && !ev.IsRetry && ev.Decision != "" {
			return fmt.Errorf("event[%d]: violation client_send_before_durable_pending", i)
		}
		if ev.LocalCacheHit {
			return fmt.Errorf("event[%d]: violation unauthorized_local_cache_hit", i)
		}
		if ev.IsRetry {
			if prevCID, ok := seenRetryFP[ev.PayloadFP]; ok && prevCID != ev.ClientID {
				return fmt.Errorf("event[%d]: violation new_client_id_after_retry", i)
			}
		} else {
			seenRetryFP[ev.PayloadFP] = ev.ClientID
		}
		if ev.Decision != "" && !ev.Committed {
			return fmt.Errorf("event[%d]: violation uncommitted_carrying_result", i)
		}
		switch ev.Decision {
		case "ACCEPTED_NEW":
			if !ev.HasSessionRecord {
				return fmt.Errorf("event[%d]: violation missing_session_record", i)
			}
			if ev.OriginalVersion != ev.CarryingIndex {
				return fmt.Errorf("event[%d]: violation mismatched_original_version (new %d != %d)", i, ev.OriginalVersion, ev.CarryingIndex)
			}
			if accepted[ev.ClientID] == nil {
				accepted[ev.ClientID] = make(map[uint64]uint64)
				acceptedFP[ev.ClientID] = make(map[uint64][32]byte)
			}
			accepted[ev.ClientID][ev.Sequence] = ev.OriginalVersion
			acceptedFP[ev.ClientID][ev.Sequence] = ev.PayloadFP

		case "ACCEPTED_REPLAY":
			if ev.MutationsAtIndex != 0 {
				return fmt.Errorf("event[%d]: violation duplicate_mutation (%d changes at replay index %d)", i, ev.MutationsAtIndex, ev.CarryingIndex)
			}
			origVer, ok := accepted[ev.ClientID][ev.Sequence]
			if !ok {
				return fmt.Errorf("event[%d]: violation missing_session_record for replay", i)
			}
			if ev.OriginalVersion != origVer || ev.OriginalVersion >= ev.CarryingIndex {
				return fmt.Errorf("event[%d]: violation mismatched_original_version (got %d want %d < %d)", i, ev.OriginalVersion, origVer, ev.CarryingIndex)
			}
			if acceptedFP[ev.ClientID][ev.Sequence] != ev.PayloadFP {
				return fmt.Errorf("event[%d]: replay fingerprint mismatch", i)
			}

		case "IDENTITY_REFUSED":
			if ev.MutationsAtIndex != 0 {
				return fmt.Errorf("event[%d]: violation duplicate_mutation on refusal", i)
			}
			if ev.RefusalCode == model.ErrSequenceGap && ev.ClientNextSeq > ev.Sequence {
				return fmt.Errorf("event[%d]: violation sequence_advance_after_gap (next=%d > gap=%d)", i, ev.ClientNextSeq, ev.Sequence)
			}
		}
	}
	return nil
}
