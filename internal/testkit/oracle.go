package testkit

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math"

	"veritydb/internal/model"
)

// OracleRecord represents one versioned entry in the specification-only oracle.
type OracleRecord struct {
	Version   model.Version
	Tombstone bool
	Value     []byte
}

// OracleReadItem is one key's view inside an OracleSnapshot.
type OracleReadItem struct {
	Key             []byte
	Present         bool
	Value           []byte
	MutationVersion model.OptionalVersion
}

// OracleSnapshot represents an atomic multi-key read at one boundary Version.
type OracleSnapshot struct {
	Version model.Version
	Items   []OracleReadItem
}

type oracleSessionEntry struct {
	Fingerprint    model.Fingerprint
	ResultCode     model.BusinessResultCode
	OutcomeVersion model.Version
}

type oracleSession struct {
	LastSeq model.Sequence
	Results map[model.Sequence]oracleSessionEntry
}

// TransferSpecOracle is a pure, in-memory, test-only reference model illustrating
// VerityDB's specification rules (stateAt(v), pre-state assertions, private delta,
// atomic publication, and replicated session deduplication). It is NOT a
// storage engine, transaction engine, or consensus implementation.
type TransferSpecOracle struct {
	version  model.Version
	history  map[string][]OracleRecord
	sessions map[model.ClientID]*oracleSession
}

// NewTransferSpecOracle creates an empty oracle at Version(0).
func NewTransferSpecOracle() *TransferSpecOracle {
	return &TransferSpecOracle{
		version:  0,
		history:  make(map[string][]OracleRecord),
		sessions: make(map[model.ClientID]*oracleSession),
	}
}

// CurrentVersion returns the oracle's current applied boundary.
func (o *TransferSpecOracle) CurrentVersion() model.Version {
	return o.version
}

// ApplySystemNoop advances the boundary without mutating user records or sessions.
func (o *TransferSpecOracle) ApplySystemNoop() model.Version {
	o.version++
	return o.version
}

// ApplyUserCommand evaluates cmd deterministically against stateAt(o.version)
// and advances the oracle boundary by 1.
func (o *TransferSpecOracle) ApplyUserCommand(cmd model.UserCommand, limits model.Limits) (model.BusinessResultCode, model.Version, error) {
	norm, err := model.ValidateUserCommand(cmd, limits)
	if err != nil {
		return "", 0, err
	}
	fp, err := model.CommandFingerprint(norm, limits)
	if err != nil {
		return "", 0, err
	}

	sess, exists := o.sessions[norm.ClientID]
	if !exists {
		if norm.Sequence != 1 {
			return "", 0, model.NewError(model.ErrSequenceGap, model.CategorySession, "sequence",
				fmt.Sprintf("first sequence for client must be 1, got %d", norm.Sequence))
		}
		sess = &oracleSession{LastSeq: 0, Results: make(map[model.Sequence]oracleSessionEntry)}
		o.sessions[norm.ClientID] = sess
	} else {
		if prev, seen := sess.Results[norm.Sequence]; seen {
			if prev.Fingerprint != fp {
				return "", 0, model.NewError(model.ErrRequestIDConflict, model.CategorySession, "sequence",
					"same client_id and sequence submitted with different canonical payload")
			}
			// Duplicate: boundary advances, original outcome and OutcomeVersion are preserved.
			o.version++
			return prev.ResultCode, prev.OutcomeVersion, nil
		}
		if norm.Sequence != sess.LastSeq+1 {
			return "", 0, model.NewError(model.ErrSequenceGap, model.CategorySession, "sequence",
				fmt.Sprintf("expected sequence %d, got %d", sess.LastSeq+1, norm.Sequence))
		}
	}

	prevVer := o.version
	nextVer := o.version + 1
	resCode, delta := o.evaluateAgainst(prevVer, norm)
	o.version = nextVer

	if resCode == model.ResultOK {
		for kStr, rec := range delta {
			rec.Version = nextVer
			o.history[kStr] = append(o.history[kStr], rec)
		}
	}

	sess.LastSeq = norm.Sequence
	sess.Results[norm.Sequence] = oracleSessionEntry{
		Fingerprint:    fp,
		ResultCode:     resCode,
		OutcomeVersion: nextVer,
	}
	return resCode, nextVer, nil
}

func (o *TransferSpecOracle) lookupAt(v model.Version, key []byte) (present bool, val []byte, mutVer model.OptionalVersion) {
	if v == 0 {
		return false, nil, model.NoVersion()
	}
	recs := o.history[string(key)]
	var found *OracleRecord
	for i := range recs {
		if recs[i].Version <= v {
			found = &recs[i]
		} else {
			break
		}
	}
	if found == nil {
		return false, nil, model.NoVersion()
	}
	if found.Tombstone {
		return false, nil, model.SomeVersion(found.Version)
	}
	cp := make([]byte, len(found.Value))
	copy(cp, found.Value)
	return true, cp, model.SomeVersion(found.Version)
}

func (o *TransferSpecOracle) evaluateAgainst(v model.Version, cmd model.UserCommand) (model.BusinessResultCode, map[string]OracleRecord) {
	for _, a := range cmd.Assertions {
		present, val, mutVer := o.lookupAt(v, a.Key)
		switch a.Kind {
		case model.AssertExists:
			if !present {
				return model.ResultAssertionFailed, nil
			}
		case model.AssertAbsent:
			if present {
				return model.ResultAssertionFailed, nil
			}
		case model.AssertValueEquals:
			if !present || !bytes.Equal(val, a.Value) {
				return model.ResultAssertionFailed, nil
			}
		case model.AssertVersionEquals:
			if !present || !mutVer.Valid || mutVer.Value != *a.ExpectedVersion {
				return model.ResultAssertionFailed, nil
			}
		case model.AssertIntAtLeast:
			if !present || len(val) != 8 {
				return model.ResultAssertionFailed, nil
			}
			cur := int64(binary.BigEndian.Uint64(val))
			if cur < *a.IntValue {
				return model.ResultAssertionFailed, nil
			}
		case model.AssertIntEquals:
			if !present || len(val) != 8 {
				return model.ResultAssertionFailed, nil
			}
			cur := int64(binary.BigEndian.Uint64(val))
			if cur != *a.IntValue {
				return model.ResultAssertionFailed, nil
			}
		}
	}

	delta := make(map[string]OracleRecord, len(cmd.Mutations))
	for _, m := range cmd.Mutations {
		present, val, _ := o.lookupAt(v, m.Key)
		switch m.Kind {
		case model.MutPut:
			cp := make([]byte, len(m.Value))
			copy(cp, m.Value)
			delta[string(m.Key)] = OracleRecord{Tombstone: false, Value: cp}
		case model.MutDelete:
			if present {
				delta[string(m.Key)] = OracleRecord{Tombstone: true}
			}
		case model.MutAddInt64:
			if !present {
				return model.ResultKeyAbsent, nil
			}
			if len(val) != 8 {
				return model.ResultInvalidInteger, nil
			}
			cur := int64(binary.BigEndian.Uint64(val))
			d := *m.Delta
			if (d > 0 && cur > math.MaxInt64-d) || (d < 0 && cur < math.MinInt64-d) {
				return model.ResultIntegerOverflow, nil
			}
			sum := cur + d
			delta[string(m.Key)] = OracleRecord{Tombstone: false, Value: model.EncodeInt64(sum)}
		}
	}
	return model.ResultOK, delta
}

// ReadAt performs a specification multi-key read at exact boundary v.
func (o *TransferSpecOracle) ReadAt(v model.Version, keys ...[]byte) (OracleSnapshot, error) {
	if v > o.version {
		return OracleSnapshot{}, model.NewError(model.ErrVersionNotApplied, model.CategoryConsistency, "version",
			fmt.Sprintf("requested version %d exceeds applied %d", v, o.version))
	}
	items := make([]OracleReadItem, len(keys))
	for i, k := range keys {
		present, val, mutVer := o.lookupAt(v, k)
		kCopy := make([]byte, len(k))
		copy(kCopy, k)
		items[i] = OracleReadItem{
			Key:             kCopy,
			Present:         present,
			Value:           val,
			MutationVersion: mutVer,
		}
	}
	return OracleSnapshot{Version: v, Items: items}, nil
}

// MajorityQuorumsIntersect verifies the pure combinatorial property that every
// pair of >=2-voter subsets in a 3-voter cluster shares at least 1 voter.
// (This verifies set arithmetic only, NOT Raft leader election safety.)
func MajorityQuorumsIntersect() bool {
	voters := []int{0, 1, 2}
	var quorums [][]int
	for mask := 0; mask < (1 << len(voters)); mask++ {
		var q []int
		for i := range voters {
			if mask&(1<<i) != 0 {
				q = append(q, voters[i])
			}
		}
		if len(q) >= 2 {
			quorums = append(quorums, q)
		}
	}
	for _, q1 := range quorums {
		for _, q2 := range quorums {
			shared := false
			for _, a := range q1 {
				for _, b := range q2 {
					if a == b {
						shared = true
					}
				}
			}
			if !shared {
				return false
			}
		}
	}
	return len(quorums) == 4
}
