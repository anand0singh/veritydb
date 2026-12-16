package testkit

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"math/big"
	"sort"

	"veritydb/internal/model"
)

// Independent math/big helpers (zero production arithmetic calls).
var (
	bigMinInt64 = big.NewInt(math.MinInt64)
	bigMaxInt64 = big.NewInt(math.MaxInt64)
	bigTwo64    = new(big.Int).Lsh(big.NewInt(1), 64)
	bigTwo63    = new(big.Int).Lsh(big.NewInt(1), 63)
)

// DecodeBigInt64 decodes an 8-byte two's-complement big-endian buffer using math/big.
func DecodeBigInt64(b []byte) (*big.Int, bool) {
	if len(b) != 8 {
		return nil, false
	}
	u := new(big.Int).SetBytes(b)
	if u.Cmp(bigTwo63) >= 0 {
		u.Sub(u, bigTwo64)
	}
	return u, true
}

// EncodeBigInt64 encodes a range-checked signed big.Int into canonical 8-byte two's complement.
func EncodeBigInt64(v *big.Int) ([]byte, bool) {
	if v == nil || v.Cmp(bigMinInt64) < 0 || v.Cmp(bigMaxInt64) > 0 {
		return nil, false
	}
	u := new(big.Int).Set(v)
	if u.Sign() < 0 {
		u.Add(u, bigTwo64)
	}
	out := make([]byte, 8)
	raw := u.Bytes()
	copy(out[8-len(raw):], raw)
	return out, true
}

// OracleTxnOutcome describes an independent model's terminal result for a local operation.
type OracleTxnOutcome struct {
	Code             model.BusinessResultCode
	OutcomeVersion   uint64
	HasFailure       bool
	FailureSection   string
	FailureIndex     int
	FailureReason    string
	EffectiveChanges int
}

type oracleSlot struct {
	present bool
	val     []byte
	ver     uint64
}

// LocalTxnOracle is an independent, simple snapshot-per-version reference model
// (zero imports of internal/storage, mvcc, or transaction; uses math/big for integers)
// modeling Phase 04's single-node local execution without request deduplication.
type LocalTxnOracle struct {
	limits  model.Limits
	version uint64
	// Explicit per-version state snapshots for naive exact historical lookup without binary search.
	snapshots []map[string]oracleSlot
	histories map[string][]OracleHistoryRecord
}

// NewLocalTxnOracle initializes an empty model starting at version 0.
func NewLocalTxnOracle(limits model.Limits) *LocalTxnOracle {
	return &LocalTxnOracle{
		limits:    limits,
		version:   0,
		snapshots: []map[string]oracleSlot{make(map[string]oracleSlot)},
		histories: make(map[string][]OracleHistoryRecord),
	}
}

func (o *LocalTxnOracle) Version() uint64 {
	return o.version
}

func cloneMapSlots(src map[string]oracleSlot) map[string]oracleSlot {
	dst := make(map[string]oracleSlot, len(src))
	for k, v := range src {
		var vc []byte
		if v.val != nil {
			vc = cloneOwnedNonNil(v.val)
		}
		dst[k] = oracleSlot{present: v.present, val: vc, ver: v.ver}
	}
	return dst
}

// ApplyPrimitivePut advances the model by 1 index for a primitive PUT.
func (o *LocalTxnOracle) ApplyPrimitivePut(key, val []byte) (uint64, error) {
	if len(key) == 0 || len(key) > o.limits.MaxKeyBytes || len(val) > o.limits.MaxValueBytes {
		return 0, fmt.Errorf("oracle primitive put out of bounds")
	}
	o.version++
	next := cloneMapSlots(o.snapshots[o.version-1])
	kStr := string(key)
	valCp := cloneOwnedNonNil(val)
	next[kStr] = oracleSlot{present: true, val: valCp, ver: o.version}
	o.snapshots = append(o.snapshots, next)
	o.histories[kStr] = append(o.histories[kStr], OracleHistoryRecord{
		Version: o.version,
		IsPut:   true,
		Value:   valCp,
	})
	return o.version, nil
}

// ApplyPrimitiveDelete advances the model by 1 index for a primitive DELETE.
func (o *LocalTxnOracle) ApplyPrimitiveDelete(key []byte) (uint64, error) {
	if len(key) == 0 || len(key) > o.limits.MaxKeyBytes {
		return 0, fmt.Errorf("oracle primitive delete out of bounds")
	}
	o.version++
	prev := o.snapshots[o.version-1]
	next := cloneMapSlots(prev)
	kStr := string(key)
	if sl, ok := next[kStr]; ok && sl.present {
		next[kStr] = oracleSlot{present: false, val: nil, ver: o.version}
		o.histories[kStr] = append(o.histories[kStr], OracleHistoryRecord{
			Version: o.version,
			IsPut:   false,
			Value:   nil,
		})
	}
	o.snapshots = append(o.snapshots, next)
	return o.version, nil
}

// ApplyUserCommand evaluates structural validity and transaction semantics independently
// without deduplicating (ClientID, Sequence), matching Phase 04's local contract.
func (o *LocalTxnOracle) ApplyUserCommand(cmd model.UserCommand) (OracleTxnOutcome, error) {
	norm, err := model.ValidateUserCommand(cmd, o.limits)
	if err != nil {
		return OracleTxnOutcome{}, err
	}
	if _, err := model.EncodedUserTxnSize(norm, o.limits.MaxCommandBytes); err != nil {
		return OracleTxnOutcome{}, err
	}

	prev := o.snapshots[o.version]
	nextVer := o.version + 1

	// Assertions in slice order against preceding snapshot prev.
	for i, a := range norm.Assertions {
		sl, exists := prev[string(a.Key)]
		switch a.Kind {
		case model.AssertExists:
			if !exists || !sl.present {
				return o.commitNoOp(nextVer, model.ResultAssertionFailed, "ASSERTION", i, "KEY_MISSING"), nil
			}
		case model.AssertAbsent:
			if exists && sl.present {
				return o.commitNoOp(nextVer, model.ResultAssertionFailed, "ASSERTION", i, "KEY_PRESENT"), nil
			}
		case model.AssertValueEquals:
			if !exists || !sl.present {
				return o.commitNoOp(nextVer, model.ResultAssertionFailed, "ASSERTION", i, "KEY_MISSING"), nil
			}
			if !bytes.Equal(sl.val, a.Value) {
				return o.commitNoOp(nextVer, model.ResultAssertionFailed, "ASSERTION", i, "VALUE_MISMATCH"), nil
			}
		case model.AssertVersionEquals:
			if !exists || !sl.present {
				return o.commitNoOp(nextVer, model.ResultAssertionFailed, "ASSERTION", i, "KEY_MISSING"), nil
			}
			if sl.ver != uint64(*a.ExpectedVersion) {
				return o.commitNoOp(nextVer, model.ResultAssertionFailed, "ASSERTION", i, "VERSION_MISMATCH"), nil
			}
		case model.AssertIntAtLeast:
			if !exists || !sl.present {
				return o.commitNoOp(nextVer, model.ResultAssertionFailed, "ASSERTION", i, "KEY_MISSING"), nil
			}
			cur, ok := DecodeBigInt64(sl.val)
			if !ok {
				return o.commitNoOp(nextVer, model.ResultAssertionFailed, "ASSERTION", i, "INVALID_INTEGER_WIDTH"), nil
			}
			if cur.Cmp(big.NewInt(*a.IntValue)) < 0 {
				return o.commitNoOp(nextVer, model.ResultAssertionFailed, "ASSERTION", i, "INT_COMPARISON_FALSE"), nil
			}
		case model.AssertIntEquals:
			if !exists || !sl.present {
				return o.commitNoOp(nextVer, model.ResultAssertionFailed, "ASSERTION", i, "KEY_MISSING"), nil
			}
			cur, ok := DecodeBigInt64(sl.val)
			if !ok {
				return o.commitNoOp(nextVer, model.ResultAssertionFailed, "ASSERTION", i, "INVALID_INTEGER_WIDTH"), nil
			}
			if cur.Cmp(big.NewInt(*a.IntValue)) != 0 {
				return o.commitNoOp(nextVer, model.ResultAssertionFailed, "ASSERTION", i, "INT_COMPARISON_FALSE"), nil
			}
		}
	}

	// Mutations planned in order against preceding snapshot prev using math/big.
	type plannedChange struct {
		key   string
		isPut bool
		val   []byte
	}
	var planned []plannedChange
	for i, m := range norm.Mutations {
		kStr := string(m.Key)
		sl, exists := prev[kStr]
		switch m.Kind {
		case model.MutPut:
			planned = append(planned, plannedChange{key: kStr, isPut: true, val: cloneOwnedNonNil(m.Value)})
		case model.MutDelete:
			if exists && sl.present {
				planned = append(planned, plannedChange{key: kStr, isPut: false})
			}
		case model.MutAddInt64:
			if !exists || !sl.present {
				return o.commitNoOp(nextVer, model.ResultKeyAbsent, "MUTATION", i, "KEY_MISSING"), nil
			}
			cur, ok := DecodeBigInt64(sl.val)
			if !ok {
				return o.commitNoOp(nextVer, model.ResultInvalidInteger, "MUTATION", i, "INVALID_INTEGER_WIDTH"), nil
			}
			sum := new(big.Int).Add(cur, big.NewInt(*m.Delta))
			enc, ok := EncodeBigInt64(sum)
			if !ok {
				return o.commitNoOp(nextVer, model.ResultIntegerOverflow, "MUTATION", i, "INTEGER_OVERFLOW"), nil
			}
			planned = append(planned, plannedChange{key: kStr, isPut: true, val: enc})
		}
	}

	o.version = nextVer
	nextSnap := cloneMapSlots(prev)
	for _, pc := range planned {
		if pc.isPut {
			nextSnap[pc.key] = oracleSlot{present: true, val: pc.val, ver: nextVer}
			o.histories[pc.key] = append(o.histories[pc.key], OracleHistoryRecord{
				Version: nextVer,
				IsPut:   true,
				Value:   pc.val,
			})
		} else {
			nextSnap[pc.key] = oracleSlot{present: false, val: nil, ver: nextVer}
			o.histories[pc.key] = append(o.histories[pc.key], OracleHistoryRecord{
				Version: nextVer,
				IsPut:   false,
				Value:   nil,
			})
		}
	}
	o.snapshots = append(o.snapshots, nextSnap)
	return OracleTxnOutcome{
		Code:             model.ResultOK,
		OutcomeVersion:   nextVer,
		HasFailure:       false,
		EffectiveChanges: len(planned),
	}, nil
}

func (o *LocalTxnOracle) commitNoOp(nextVer uint64, code model.BusinessResultCode, section string, idx int, reason string) OracleTxnOutcome {
	o.version = nextVer
	o.snapshots = append(o.snapshots, cloneMapSlots(o.snapshots[o.version-1]))
	return OracleTxnOutcome{
		Code:             code,
		OutcomeVersion:   nextVer,
		HasFailure:       true,
		FailureSection:   section,
		FailureIndex:     idx,
		FailureReason:    reason,
		EffectiveChanges: 0,
	}
}

// LookupAt reads key from the captured exact snapshot at version without binary search.
func (o *LocalTxnOracle) LookupAt(version uint64, key []byte) (OracleMVCCResult, error) {
	if version > o.version {
		return OracleMVCCResult{}, model.NewError(model.ErrVersionNotApplied, model.CategoryConsistency, "version", "future version")
	}
	snap := o.snapshots[version]
	sl, ok := snap[string(key)]
	if !ok {
		return OracleMVCCResult{Version: version, Status: OracleStatusNeverMutated}, nil
	}
	if sl.present {
		return OracleMVCCResult{
			Version:       version,
			Status:        OracleStatusPresent,
			Found:         true,
			Value:         cloneOwnedNonNil(sl.val),
			MutationIndex: sl.ver,
		}, nil
	}
	return OracleMVCCResult{
		Version:          version,
		Status:           OracleStatusDeleted,
		Deleted:          true,
		TombstoneVersion: sl.ver,
	}, nil
}

// DiagDigestAt computes canonical VDB-DIAG-01 SHA-256 at version.
func (o *LocalTxnOracle) DiagDigestAt(version uint64) ([32]byte, error) {
	if version > o.version {
		return [32]byte{}, fmt.Errorf("future version %d", version)
	}
	snap := o.snapshots[version]
	var liveKeys []string
	for k, sl := range snap {
		if sl.present {
			liveKeys = append(liveKeys, k)
		}
	}
	sort.Slice(liveKeys, func(i, j int) bool {
		return bytes.Compare([]byte(liveKeys[i]), []byte(liveKeys[j])) < 0
	})
	var raw []byte
	raw = append(raw, "VDB-DIAG-01"...)
	raw = binary.BigEndian.AppendUint64(raw, version)
	raw = binary.BigEndian.AppendUint64(raw, uint64(len(liveKeys)))
	for _, k := range liveKeys {
		sl := snap[k]
		raw = binary.BigEndian.AppendUint32(raw, uint32(len(k)))
		raw = binary.BigEndian.AppendUint32(raw, uint32(len(sl.val)))
		raw = binary.BigEndian.AppendUint64(raw, sl.ver)
		raw = append(raw, k...)
		raw = append(raw, sl.val...)
	}
	return sha256.Sum256(raw), nil
}

// HistoryDigestAt computes canonical VDB-HISTORY-01 SHA-256 up to boundary version.
func (o *LocalTxnOracle) HistoryDigestAt(version uint64) ([32]byte, error) {
	if version > o.version {
		return [32]byte{}, fmt.Errorf("future version %d", version)
	}
	var keys []string
	for k, recs := range o.histories {
		has := false
		for _, r := range recs {
			if r.Version <= version {
				has = true
				break
			}
		}
		if has {
			keys = append(keys, k)
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		return bytes.Compare([]byte(keys[i]), []byte(keys[j])) < 0
	})
	var raw []byte
	raw = append(raw, "VDB-HISTORY-01"...)
	raw = binary.BigEndian.AppendUint64(raw, version)
	raw = binary.BigEndian.AppendUint64(raw, 0)
	raw = binary.BigEndian.AppendUint64(raw, uint64(len(keys)))
	for _, k := range keys {
		var sub []OracleHistoryRecord
		for _, r := range o.histories[k] {
			if r.Version <= version {
				sub = append(sub, r)
			}
		}
		raw = binary.BigEndian.AppendUint32(raw, uint32(len(k)))
		raw = append(raw, k...)
		raw = binary.BigEndian.AppendUint64(raw, uint64(len(sub)))
		for _, r := range sub {
			raw = binary.BigEndian.AppendUint64(raw, r.Version)
			if r.IsPut {
				raw = append(raw, 1)
				raw = binary.BigEndian.AppendUint32(raw, uint32(len(r.Value)))
				raw = append(raw, r.Value...)
			} else {
				raw = append(raw, 2)
				raw = binary.BigEndian.AppendUint32(raw, 0)
			}
		}
	}
	return sha256.Sum256(raw), nil
}
