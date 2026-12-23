// Package readoracle provides VerityDB's independent Phase 09 prefix oracle
// and bounded client-history linearizability checker. It intentionally imports
// zero production MVCC, transaction evaluator, session table, or readsvc packages.
package readoracle

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"sort"

	"veritydb/internal/model"
	"veritydb/pkg/protocol"
)

// KeyState mirrors one key's exact metadata at an oracle boundary.
type KeyState struct {
	Status           string // NEVER_MUTATED | PRESENT | DELETED
	Found            bool
	Value            []byte
	MutationVersion  uint64
	Deleted          bool
	TombstoneVersion uint64
}

// AcceptedRecord stores an independent copy of an accepted transaction's terminal result.
type AcceptedRecord struct {
	Seq             uint64
	Fingerprint     [32]byte
	OriginalVersion uint64
	Code            model.BusinessResultCode
	Effective       int
}

// Snapshot is an independent deep-copied view of keys and sessions at one logical boundary.
type Snapshot struct {
	Boundary uint64
	Keys     map[string]KeyState
	Sessions map[model.ClientID]map[uint64]AcceptedRecord
}

func cloneSnapshot(src Snapshot, newBoundary uint64) Snapshot {
	keys := make(map[string]KeyState, len(src.Keys))
	for k, v := range src.Keys {
		cp := v
		if v.Value != nil {
			cp.Value = bytes.Clone(v.Value)
		}
		keys[k] = cp
	}
	sess := make(map[model.ClientID]map[uint64]AcceptedRecord, len(src.Sessions))
	for cid, m := range src.Sessions {
		inner := make(map[uint64]AcceptedRecord, len(m))
		for seq, rec := range m {
			inner[seq] = rec
		}
		sess[cid] = inner
	}
	return Snapshot{Boundary: newBoundary, Keys: keys, Sessions: sess}
}

// Oracle maintains an independent sequential prefix history from genesis (0).
type Oracle struct {
	snaps []Snapshot
}

// New constructs an independent oracle initialized at empty genesis boundary 0.
func New() *Oracle {
	return &Oracle{
		snaps: []Snapshot{{
			Boundary: 0,
			Keys:     make(map[string]KeyState),
			Sessions: make(map[model.ClientID]map[uint64]AcceptedRecord),
		}},
	}
}

// LatestBoundary returns the highest applied oracle boundary.
func (o *Oracle) LatestBoundary() uint64 {
	return o.snaps[len(o.snaps)-1].Boundary
}

// ApplyNoop appends an empty internal no-op (leadership or read barrier) advancing boundary by 1.
func (o *Oracle) ApplyNoop(index uint64) error {
	prev := o.snaps[len(o.snaps)-1]
	if index != prev.Boundary+1 {
		return fmt.Errorf("oracle noop non-consecutive index %d (want %d)", index, prev.Boundary+1)
	}
	o.snaps = append(o.snaps, cloneSnapshot(prev, index))
	return nil
}

// ApplyResult describes the independent sequential classification of a committed user command.
type ApplyResult struct {
	Decision        string // ACCEPTED_NEW | ACCEPTED_REPLAY | IDENTITY_REFUSED
	RefusalCode     model.ErrorCode
	Code            model.BusinessResultCode
	OriginalVersion uint64
	Effective       int
}

// ApplyUserCommand executes cmd sequentially against the latest oracle state using Phase 08 rules.
func (o *Oracle) ApplyUserCommand(index uint64, cmd model.UserCommand, rawCanon []byte) (ApplyResult, error) {
	prev := o.snaps[len(o.snaps)-1]
	if index != prev.Boundary+1 {
		return ApplyResult{}, fmt.Errorf("oracle txn non-consecutive index %d (want %d)", index, prev.Boundary+1)
	}
	next := cloneSnapshot(prev, index)
	fp := sha256.Sum256(rawCanon)
	seq := uint64(cmd.Sequence)

	cmap := next.Sessions[cmd.ClientID]
	if rec, exists := cmap[seq]; exists {
		if rec.Fingerprint == fp {
			o.snaps = append(o.snaps, next)
			return ApplyResult{
				Decision:        "ACCEPTED_REPLAY",
				Code:            rec.Code,
				OriginalVersion: rec.OriginalVersion,
				Effective:       rec.Effective,
			}, nil
		}
		o.snaps = append(o.snaps, next)
		return ApplyResult{
			Decision:    "IDENTITY_REFUSED",
			RefusalCode: model.ErrRequestIDConflict,
		}, nil
	}
	var maxSeq uint64
	for s := range cmap {
		if s > maxSeq {
			maxSeq = s
		}
	}
	if seq != maxSeq+1 {
		o.snaps = append(o.snaps, next)
		return ApplyResult{
			Decision:    "IDENTITY_REFUSED",
			RefusalCode: model.ErrSequenceGap,
		}, nil
	}

	// Evaluate assertions sequentially (independent of internal/transaction).
	code := model.ResultOK
	for _, a := range cmd.Assertions {
		ks := prev.Keys[string(a.Key)]
		switch a.Kind {
		case model.AssertExists:
			if !ks.Found {
				code = model.ResultAssertionFailed
			}
		case model.AssertAbsent:
			if ks.Found {
				code = model.ResultAssertionFailed
			}
		case model.AssertValueEquals:
			if !ks.Found || !bytes.Equal(ks.Value, a.Value) {
				code = model.ResultAssertionFailed
			}
		case model.AssertVersionEquals:
			if !ks.Found || a.ExpectedVersion == nil || ks.MutationVersion != uint64(*a.ExpectedVersion) {
				code = model.ResultAssertionFailed
			}
		case model.AssertIntAtLeast:
			if !ks.Found || a.IntValue == nil {
				code = model.ResultAssertionFailed
			} else {
				iv, ok := oracleParseInt64(ks.Value)
				if !ok || iv < *a.IntValue {
					code = model.ResultAssertionFailed
				}
			}
		case model.AssertIntEquals:
			if !ks.Found || a.IntValue == nil {
				code = model.ResultAssertionFailed
			} else {
				iv, ok := oracleParseInt64(ks.Value)
				if !ok || iv != *a.IntValue {
					code = model.ResultAssertionFailed
				}
			}
		default:
			return ApplyResult{}, fmt.Errorf("oracle unsupported assertion kind %v", a.Kind)
		}
		if code != model.ResultOK {
			break
		}
	}

	effective := 0
	if code == model.ResultOK {
		// Staged mutations evaluated on working map (intra-txn read-your-writes).
		for _, m := range cmd.Mutations {
			ks := next.Keys[string(m.Key)]
			switch m.Kind {
			case model.MutPut:
				next.Keys[string(m.Key)] = KeyState{
					Status:          "PRESENT",
					Found:           true,
					Value:           bytes.Clone(m.Value),
					MutationVersion: index,
				}
				effective++
			case model.MutDelete:
				if ks.Found {
					next.Keys[string(m.Key)] = KeyState{
						Status:           "DELETED",
						Deleted:          true,
						TombstoneVersion: index,
					}
					effective++
				}
			case model.MutAddInt64:
				if !ks.Found {
					code = model.ResultKeyAbsent
					break
				}
				if m.Delta == nil {
					code = model.ResultInvalidInteger
					break
				}
				iv, ok := oracleParseInt64(ks.Value)
				if !ok {
					code = model.ResultInvalidInteger
					break
				}
				sum, ov := checkedAddInt64(iv, *m.Delta)
				if ov {
					code = model.ResultIntegerOverflow
					break
				}
				next.Keys[string(m.Key)] = KeyState{
					Status:          "PRESENT",
					Found:           true,
					Value:           oracleFormatInt64(sum),
					MutationVersion: index,
				}
				effective++
			}
			if code != model.ResultOK {
				// Atomic rollback of user mutations on rejection.
				next.Keys = cloneSnapshot(prev, index).Keys
				effective = 0
				break
			}
		}
	}

	if next.Sessions[cmd.ClientID] == nil {
		next.Sessions[cmd.ClientID] = make(map[uint64]AcceptedRecord)
	}
	next.Sessions[cmd.ClientID][seq] = AcceptedRecord{
		Seq:             seq,
		Fingerprint:     fp,
		OriginalVersion: index,
		Code:            code,
		Effective:       effective,
	}
	o.snaps = append(o.snaps, next)
	return ApplyResult{
		Decision:        "ACCEPTED_NEW",
		Code:            code,
		OriginalVersion: index,
		Effective:       effective,
	}, nil
}

func oracleParseInt64(raw []byte) (int64, bool) {
	if len(raw) != 8 {
		return 0, false
	}
	return int64(binary.BigEndian.Uint64(raw)), true
}

func oracleFormatInt64(v int64) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], uint64(v))
	return buf[:]
}

func checkedAddInt64(a, b int64) (int64, bool) {
	if (b > 0 && a > (1<<63-1)-b) || (b < 0 && a < (-1<<63)-b) {
		return 0, true
	}
	return a + b, false
}

// ReadAt returns the exact expected KeyState slice at boundary version in input key order.
func (o *Oracle) ReadAt(version uint64, keys [][]byte) ([]KeyState, error) {
	if version >= uint64(len(o.snaps)) {
		return nil, fmt.Errorf("oracle version %d out of range (max %d)", version, len(o.snaps)-1)
	}
	snap := o.snaps[version]
	out := make([]KeyState, len(keys))
	for i, k := range keys {
		ks, ok := snap.Keys[string(k)]
		if !ok {
			out[i] = KeyState{Status: "NEVER_MUTATED"}
			continue
		}
		if ks.Value != nil {
			ks.Value = bytes.Clone(ks.Value)
		}
		out[i] = ks
	}
	return out, nil
}

// VerifyReadV2Response validates an exact ReadV2Response against the independent oracle at its reported SnapshotVersion.
func (o *Oracle) VerifyReadV2Response(resp protocol.ReadV2Response, keys [][]byte, minAllowedIndex, maxAllowedIndex uint64) error {
	cut := uint64(resp.SnapshotVersion)
	if cut > o.LatestBoundary() {
		return fmt.Errorf("response snapshot_version %d exceeds known committed oracle boundary %d", cut, o.LatestBoundary())
	}
	if cut < minAllowedIndex {
		return fmt.Errorf("response snapshot_version %d precedes minimum required index %d", cut, minAllowedIndex)
	}
	if maxAllowedIndex > 0 && cut > maxAllowedIndex {
		return fmt.Errorf("response snapshot_version %d exceeds maximum allowed index %d", cut, maxAllowedIndex)
	}
	if resp.Mode == "LINEARIZABLE" {
		if resp.Barrier == nil || uint64(resp.Barrier.BarrierIndex) != cut {
			return errors.New("LINEARIZABLE response missing matching barrier_index")
		}
	}
	want, err := o.ReadAt(cut, keys)
	if err != nil {
		return err
	}
	if len(resp.Items) != len(keys) {
		return fmt.Errorf("response item count %d != requested %d", len(resp.Items), len(keys))
	}
	for i, it := range resp.Items {
		gotKey, err := base64.StdEncoding.DecodeString(it.Key)
		if err != nil || !bytes.Equal(gotKey, keys[i]) {
			return fmt.Errorf("item[%d] key mismatch", i)
		}
		w := want[i]
		if it.Status != w.Status || it.Found != w.Found || it.Deleted != w.Deleted ||
			uint64(it.MutationVersion) != w.MutationVersion || uint64(it.TombstoneVersion) != w.TombstoneVersion {
			return fmt.Errorf("item[%d] metadata mismatch at cutoff %d: got=%+v want=%+v", i, cut, it, w)
		}
		if w.Found {
			if it.Value == nil {
				return fmt.Errorf("item[%d] missing value", i)
			}
			gotVal, err := base64.StdEncoding.DecodeString(*it.Value)
			if err != nil || !bytes.Equal(gotVal, w.Value) {
				return fmt.Errorf("item[%d] value mismatch at cutoff %d: got=%x want=%x", i, cut, gotVal, w.Value)
			}
		} else if it.Value != nil {
			return fmt.Errorf("item[%d] absent key carries value", i)
		}
	}
	return nil
}

// SortedKeys helper returns deterministically sorted map keys for diagnostics.
func SortedKeys(m map[string]KeyState) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
