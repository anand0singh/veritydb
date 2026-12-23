package readoracle

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sort"

	"veritydb/internal/model"
)

// CheckerStatus distinguishes conclusive linearizability verdicts from search-budget exhaustion.
type CheckerStatus string

const (
	StatusPass         CheckerStatus = "PASS"
	StatusFail         CheckerStatus = "FAIL"
	StatusInconclusive CheckerStatus = "INCONCLUSIVE"
)

// OpKind distinguishes strong read vs transaction invocations in the bounded history checker.
type OpKind string

const (
	OpReadStrong OpKind = "READ_STRONG"
	OpTxn        OpKind = "TXN"
)

// ObservedKeyValue captures only the client-observed value/presence (ignoring reported snapshotVersion
// so the checker cannot be fooled by a forged version label).
type ObservedKeyValue struct {
	Found bool
	Value []byte
}

// HistoryOp represents one completed strong operation with causal invocation/response sequence coordinates.
type HistoryOp struct {
	ID       int
	Kind     OpKind
	InvokeAt int64 // logical monotonic causal sequence (from single harness)
	ReturnAt int64 // logical monotonic causal sequence (ReturnAt > InvokeAt)

	// Read fields
	Keys     [][]byte
	Observed []ObservedKeyValue

	// Transaction fields
	Cmd         model.UserCommand
	RawCanon    []byte
	GotDecision string // ACCEPTED_NEW | ACCEPTED_REPLAY | IDENTITY_REFUSED
	GotCode     model.BusinessResultCode
	GotRefusal  model.ErrorCode
}

// CheckResult holds the bounded linearizability checker verdict and diagnostic counterexample.
type CheckResult struct {
	Status       CheckerStatus
	LinearOrder  []int // valid op ID order when Status == PASS
	StatesWalked int
	Detail       string
}

type simState struct {
	keys     map[string][]byte // nil entry absent -> deleted from map
	sessions map[model.ClientID]map[uint64]AcceptedRecord
}

func newSimState() simState {
	return simState{
		keys:     make(map[string][]byte),
		sessions: make(map[model.ClientID]map[uint64]AcceptedRecord),
	}
}

func (s simState) clone() simState {
	k := make(map[string][]byte, len(s.keys))
	for key, val := range s.keys {
		k[key] = bytes.Clone(val)
	}
	sess := make(map[model.ClientID]map[uint64]AcceptedRecord, len(s.sessions))
	for cid, m := range s.sessions {
		im := make(map[uint64]AcceptedRecord, len(m))
		for seq, rec := range m {
			im[seq] = rec
		}
		sess[cid] = im
	}
	return simState{keys: k, sessions: sess}
}

func (s simState) digest(doneMask uint64) [32]byte {
	h := sha256.New()
	var buf [8]byte
	for i := 0; i < 8; i++ {
		buf[i] = byte(doneMask >> (8 * i))
	}
	h.Write(buf[:])
	ks := make([]string, 0, len(s.keys))
	for k := range s.keys {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	for _, k := range ks {
		h.Write([]byte{0})
		h.Write([]byte(k))
		h.Write([]byte{1})
		h.Write(s.keys[k])
	}
	cids := make([]model.ClientID, 0, len(s.sessions))
	for cid := range s.sessions {
		cids = append(cids, cid)
	}
	sort.Slice(cids, func(i, j int) bool { return bytes.Compare(cids[i][:], cids[j][:]) < 0 })
	for _, cid := range cids {
		h.Write([]byte{2})
		h.Write(cid[:])
		seqs := make([]uint64, 0, len(s.sessions[cid]))
		for sq := range s.sessions[cid] {
			seqs = append(seqs, sq)
		}
		sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
		for _, sq := range seqs {
			rec := s.sessions[cid][sq]
			fmt.Fprintf(h, "|%d:%s:%s", sq, rec.Code, hex.EncodeToString(rec.Fingerprint[:8]))
		}
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func applyOpToSim(st simState, op HistoryOp) (simState, bool) {
	if op.Kind == OpReadStrong {
		if len(op.Keys) != len(op.Observed) {
			return st, false
		}
		for i, k := range op.Keys {
			val, found := st.keys[string(k)]
			if found != op.Observed[i].Found {
				return st, false
			}
			if found && !bytes.Equal(val, op.Observed[i].Value) {
				return st, false
			}
		}
		return st, true
	}

	// OpTxn
	next := st.clone()
	fp := sha256.Sum256(op.RawCanon)
	seq := uint64(op.Cmd.Sequence)
	cmap := next.sessions[op.Cmd.ClientID]

	if rec, exists := cmap[seq]; exists {
		if rec.Fingerprint == fp {
			if op.GotDecision != "ACCEPTED_REPLAY" || op.GotCode != rec.Code {
				return st, false
			}
			return next, true
		}
		if op.GotDecision != "IDENTITY_REFUSED" || op.GotRefusal != model.ErrRequestIDConflict {
			return st, false
		}
		return next, true
	}
	var maxSeq uint64
	for s := range cmap {
		if s > maxSeq {
			maxSeq = s
		}
	}
	if seq != maxSeq+1 {
		if op.GotDecision != "IDENTITY_REFUSED" || op.GotRefusal != model.ErrSequenceGap {
			return st, false
		}
		return next, true
	}

	code := model.ResultOK
	for _, a := range op.Cmd.Assertions {
		val, found := st.keys[string(a.Key)]
		switch a.Kind {
		case model.AssertExists:
			if !found {
				code = model.ResultAssertionFailed
			}
		case model.AssertAbsent:
			if found {
				code = model.ResultAssertionFailed
			}
		case model.AssertValueEquals:
			if !found || !bytes.Equal(val, a.Value) {
				code = model.ResultAssertionFailed
			}
		case model.AssertIntAtLeast:
			if !found || a.IntValue == nil {
				code = model.ResultAssertionFailed
			} else if iv, ok := oracleParseInt64(val); !ok || iv < *a.IntValue {
				code = model.ResultAssertionFailed
			}
		case model.AssertIntEquals:
			if !found || a.IntValue == nil {
				code = model.ResultAssertionFailed
			} else if iv, ok := oracleParseInt64(val); !ok || iv != *a.IntValue {
				code = model.ResultAssertionFailed
			}
		default:
			return st, false
		}
		if code != model.ResultOK {
			break
		}
	}
	if code == model.ResultOK {
		for _, m := range op.Cmd.Mutations {
			switch m.Kind {
			case model.MutPut:
				next.keys[string(m.Key)] = bytes.Clone(m.Value)
			case model.MutDelete:
				delete(next.keys, string(m.Key))
			case model.MutAddInt64:
				val, found := next.keys[string(m.Key)]
				if !found {
					code = model.ResultKeyAbsent
					break
				}
				if m.Delta == nil {
					code = model.ResultInvalidInteger
					break
				}
				iv, ok := oracleParseInt64(val)
				if !ok {
					code = model.ResultInvalidInteger
					break
				}
				sum, ov := checkedAddInt64(iv, *m.Delta)
				if ov {
					code = model.ResultIntegerOverflow
					break
				}
				next.keys[string(m.Key)] = oracleFormatInt64(sum)
			}
			if code != model.ResultOK {
				next.keys = st.clone().keys
				break
			}
		}
	}
	if op.GotDecision != "ACCEPTED_NEW" || op.GotCode != code {
		return st, false
	}
	if next.sessions[op.Cmd.ClientID] == nil {
		next.sessions[op.Cmd.ClientID] = make(map[uint64]AcceptedRecord)
	}
	next.sessions[op.Cmd.ClientID][seq] = AcceptedRecord{
		Seq:         seq,
		Fingerprint: fp,
		Code:        code,
	}
	return next, true
}

// CheckLinearizability performs a memoized DFS over all sequential orderings consistent
// with causal real-time nonoverlap (opA.ReturnAt < opB.InvokeAt => A must precede B).
// If maxStates is reached without finding a witness or exhausting the search space,
// it returns StatusInconclusive — NEVER StatusPass.
func CheckLinearizability(ops []HistoryOp, maxStates int) CheckResult {
	n := len(ops)
	if n == 0 {
		return CheckResult{Status: StatusPass}
	}
	if n > 63 {
		return CheckResult{Status: StatusInconclusive, Detail: fmt.Sprintf("history length %d exceeds uint64 bitmask bound 63", n)}
	}
	if maxStates <= 0 {
		maxStates = 50000
	}

	// Build precedence bitmasks: prereq[j] has bit i set iff ops[i] completed strictly before ops[j] started.
	prereq := make([]uint64, n)
	for i := 0; i < n; i++ {
		for j := 0; j < n; j++ {
			if i != j && ops[i].ReturnAt < ops[j].InvokeAt {
				prereq[j] |= uint64(1) << i
			}
		}
	}

	fullMask := (uint64(1) << n) - 1
	visited := make(map[[32]byte]bool)
	order := make([]int, 0, n)
	states := 0
	exhausted := false

	var dfs func(done uint64, st simState) bool
	dfs = func(done uint64, st simState) bool {
		if done == fullMask {
			return true
		}
		if states >= maxStates {
			exhausted = true
			return false
		}
		states++
		sig := st.digest(done)
		if visited[sig] {
			return false
		}
		visited[sig] = true

		for i := 0; i < n; i++ {
			bit := uint64(1) << i
			if done&bit != 0 {
				continue
			}
			if done&prereq[i] != prereq[i] {
				continue
			}
			nextSt, ok := applyOpToSim(st, ops[i])
			if !ok {
				continue
			}
			order = append(order, ops[i].ID)
			if dfs(done|bit, nextSt) {
				return true
			}
			order = order[:len(order)-1]
			if exhausted {
				return false
			}
		}
		return false
	}

	if dfs(0, newSimState()) {
		return CheckResult{Status: StatusPass, LinearOrder: order, StatesWalked: states}
	}
	if exhausted {
		return CheckResult{Status: StatusInconclusive, StatesWalked: states, Detail: fmt.Sprintf("search budget %d exhausted", maxStates)}
	}
	return CheckResult{Status: StatusFail, StatesWalked: states, Detail: "no valid sequential linearization matches real-time precedence and semantics"}
}
