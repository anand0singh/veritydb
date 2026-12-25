// Package p14verify implements VerityDB Phase 14's independent reference checkers:
//   - Bounded exhaustive real-time linearizability checker with optional/ambiguous
//     candidate operations, collision-free canonical memoization, budget exhaustion
//     (INCONCLUSIVE), and an unpruned brute-force permutation cross-check oracle.
//   - White-box committed-prefix and read-barrier witness checker.
//   - Exact integer-nanosecond statistical aggregator (nearest-rank p95).
//   - Independent campaign trial classifier, manifest SHA-256 auditor, and
//     summary recomputer.
//
// Independence boundary: p14verify imports ONLY the Go standard library,
// internal/model (canonical command input grammar), and internal/testkit/sessionoracle.
// It imports ZERO production engine, Raft, storage, state-machine, snapshot,
// compaction, session, readsvc, server, or SDK packages.
package p14verify

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math/big"
	"sort"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/testkit/sessionoracle"
)

// Verdict classifies a bounded checker outcome. INCONCLUSIVE is never PASS.
type Verdict string

const (
	VerdictPass         Verdict = "PASS"
	VerdictFail         Verdict = "FAIL"
	VerdictInconclusive Verdict = "INCONCLUSIVE"
	VerdictBlocked      Verdict = "BLOCKED"
)

// OpKind identifies an operation kind in the abstract real-time history checker.
type OpKind string

const (
	OpReadStrong    OpKind = "READ_STRONG"
	OpReadLocal     OpKind = "READ_LOCAL"
	OpReadAtVersion OpKind = "READ_AT_VERSION"
	OpTxn           OpKind = "TXN"
	OpTxnAmbiguous  OpKind = "TXN_AMBIGUOUS"
)

// KeyStatus matches the Phase 03/07 ternary read contract without importing mvcc.
type KeyStatus string

const (
	KeyNeverMutated KeyStatus = "NEVER_MUTATED"
	KeyPresent      KeyStatus = "PRESENT"
	KeyDeleted      KeyStatus = "DELETED"
)

// KeyView is a client-observed single-key value at one read cut.
type KeyView struct {
	Status     KeyStatus `json:"status"`
	Value      []byte    `json:"value,omitempty"`
	HasVersion bool      `json:"has_version,omitempty"`
	Version    uint64    `json:"version,omitempty"`
}

// HistoryOp describes one logical invocation on a single coordinator monotonic order.
// InvokeAt and ReturnAt are strictly ordered event indices (ReturnAt > InvokeAt for
// completed operations). For OpTxnAmbiguous, ReturnAt may be the timeout/cancel event
// index or 0 if unbounded; UpperBoundAt optionally limits the latest legal placement
// (e.g., when a subsequent committed witness bounds placement).
type HistoryOp struct {
	ID           int
	Label        string
	Kind         OpKind
	InvokeAt     int64
	ReturnAt     int64
	UpperBoundAt int64 // optional; 0 means unbounded

	// Read fields.
	Keys         [][]byte
	Observed     []KeyView
	RequestedVer uint64 // OpReadAtVersion
	MinVer       uint64 // optional floor
	ActualCut    uint64 // OpReadLocal / OpReadAtVersion diagnostic cut

	// Transaction fields.
	RawCanon    []byte
	GotDecision string // ACCEPTED_NEW | ACCEPTED_REPLAY | IDENTITY_REFUSED
	GotCode     model.BusinessResultCode
	GotRefusal  model.ErrorCode
}

// CheckBudget bounds backtracking state expansions and wall duration.
type CheckBudget struct {
	MaxStates   int
	MaxDuration time.Duration
	// CheckVersions enables version-sensitive assertion/read checks. Leave false
	// for pure black-box histories where internal no-ops/retries shift numeric versions.
	CheckVersions bool
}

// DefaultBudget returns the FTTDB-P14-01 §4.2 reference defaults.
func DefaultBudget() CheckBudget {
	return CheckBudget{
		MaxStates:     250_000,
		MaxDuration:   5 * time.Second,
		CheckVersions: false,
	}
}

// CheckResult holds the verdict, witness order (when PASS), and search telemetry.
type CheckResult struct {
	Verdict      Verdict `json:"verdict"`
	LinearOrder  []int   `json:"linear_order,omitempty"`
	OmittedIDs   []int   `json:"omitted_ids,omitempty"`
	StatesWalked int     `json:"states_walked"`
	MemoHits     int     `json:"memo_hits"`
	Detail       string  `json:"detail"`
}

type absSlot struct {
	status  KeyStatus
	value   []byte
	version uint64
}

type absAccepted struct {
	fp          [32]byte
	code        model.BusinessResultCode
	hasFailure  bool
	origVersion uint64
	resultBytes []byte
}

type absState struct {
	step     uint64
	keys     map[string]absSlot
	sessions map[model.ClientID]map[uint64]absAccepted
	lastSeq  map[model.ClientID]uint64
}

// InitState supplies an optional starting abstract state (e.g. post-bootstrap accounts).
type InitState struct {
	Keys     map[string]KeyView
	Sessions map[model.ClientID]map[uint64]sessionoracle.AcceptedEntry
}

func makeAbsState(init *InitState) absState {
	st := absState{
		keys:     make(map[string]absSlot),
		sessions: make(map[model.ClientID]map[uint64]absAccepted),
		lastSeq:  make(map[model.ClientID]uint64),
	}
	if init == nil {
		return st
	}
	for k, v := range init.Keys {
		st.keys[k] = absSlot{status: v.Status, value: bytes.Clone(v.Value), version: v.Version}
	}
	for cid, seqMap := range init.Sessions {
		m := make(map[uint64]absAccepted, len(seqMap))
		var maxS uint64
		for sq, ent := range seqMap {
			m[sq] = absAccepted{
				fp:          ent.Fingerprint,
				code:        ent.Code,
				hasFailure:  ent.HasFailure,
				origVersion: ent.OriginalVersion,
				resultBytes: bytes.Clone(ent.ResultBytes),
			}
			if sq > maxS {
				maxS = sq
			}
		}
		st.sessions[cid] = m
		st.lastSeq[cid] = maxS
	}
	return st
}

func (s absState) clone() absState {
	keys := make(map[string]absSlot, len(s.keys))
	for k, v := range s.keys {
		keys[k] = absSlot{status: v.status, value: bytes.Clone(v.value), version: v.version}
	}
	sess := make(map[model.ClientID]map[uint64]absAccepted, len(s.sessions))
	for cid, m := range s.sessions {
		im := make(map[uint64]absAccepted, len(m))
		for sq, rec := range m {
			im[sq] = absAccepted{
				fp:          rec.fp,
				code:        rec.code,
				hasFailure:  rec.hasFailure,
				origVersion: rec.origVersion,
				resultBytes: bytes.Clone(rec.resultBytes),
			}
		}
		sess[cid] = im
	}
	ls := make(map[model.ClientID]uint64, len(s.lastSeq))
	for cid, sq := range s.lastSeq {
		ls[cid] = sq
	}
	return absState{step: s.step, keys: keys, sessions: sess, lastSeq: ls}
}

// canonicalMemoKey produces an exact, injective byte serialization of (doneMask, skippedMask,
// keys, sessions, lastSeq) — zero bare hash pruning, zero accidental collision risk.
func (s absState) canonicalMemoKey(doneMask, skippedMask uint64, checkVersions bool) string {
	var b bytes.Buffer
	var u64 [8]byte
	binary.BigEndian.PutUint64(u64[:], doneMask)
	b.Write(u64[:])
	binary.BigEndian.PutUint64(u64[:], skippedMask)
	b.Write(u64[:])
	if checkVersions {
		binary.BigEndian.PutUint64(u64[:], s.step)
		b.Write(u64[:])
	}

	ks := make([]string, 0, len(s.keys))
	for k := range s.keys {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	binary.BigEndian.PutUint64(u64[:], uint64(len(ks)))
	b.Write(u64[:])
	for _, k := range ks {
		v := s.keys[k]
		binary.BigEndian.PutUint64(u64[:], uint64(len(k)))
		b.Write(u64[:])
		b.WriteString(k)
		b.WriteByte(byte(len(v.status)))
		b.WriteString(string(v.status))
		binary.BigEndian.PutUint64(u64[:], uint64(len(v.value)))
		b.Write(u64[:])
		b.Write(v.value)
		if checkVersions {
			binary.BigEndian.PutUint64(u64[:], v.version)
			b.Write(u64[:])
		}
	}

	cids := make([]model.ClientID, 0, len(s.sessions))
	for cid := range s.sessions {
		cids = append(cids, cid)
	}
	sort.Slice(cids, func(i, j int) bool { return bytes.Compare(cids[i][:], cids[j][:]) < 0 })
	binary.BigEndian.PutUint64(u64[:], uint64(len(cids)))
	b.Write(u64[:])
	for _, cid := range cids {
		b.Write(cid[:])
		binary.BigEndian.PutUint64(u64[:], s.lastSeq[cid])
		b.Write(u64[:])
		m := s.sessions[cid]
		seqs := make([]uint64, 0, len(m))
		for sq := range m {
			seqs = append(seqs, sq)
		}
		sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
		binary.BigEndian.PutUint64(u64[:], uint64(len(seqs)))
		b.Write(u64[:])
		for _, sq := range seqs {
			rec := m[sq]
			binary.BigEndian.PutUint64(u64[:], sq)
			b.Write(u64[:])
			b.Write(rec.fp[:])
			b.WriteByte(byte(len(rec.code)))
			b.WriteString(string(rec.code))
			if rec.hasFailure {
				b.WriteByte(1)
			} else {
				b.WriteByte(0)
			}
			if checkVersions {
				binary.BigEndian.PutUint64(u64[:], rec.origVersion)
				b.Write(u64[:])
			}
		}
	}
	return b.String()
}

var (
	bigMinI64 = big.NewInt(-1 << 63)
	bigMaxI64 = new(big.Int).Sub(new(big.Int).Lsh(big.NewInt(1), 63), big.NewInt(1))
	bigTwo63  = new(big.Int).Lsh(big.NewInt(1), 63)
	bigTwo64  = new(big.Int).Lsh(big.NewInt(1), 64)
)

func decodeBigBE(b []byte) (*big.Int, bool) {
	if len(b) != 8 {
		return nil, false
	}
	u := new(big.Int).SetBytes(b)
	if u.Cmp(bigTwo63) >= 0 {
		u.Sub(u, bigTwo64)
	}
	return u, true
}

func encodeBigBE(v *big.Int) ([]byte, bool) {
	if v == nil || v.Cmp(bigMinI64) < 0 || v.Cmp(bigMaxI64) > 0 {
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

func evalAssertionsAndMutations(st absState, cmd model.UserCommand, checkVersions bool) (model.BusinessResultCode, bool, map[string]absSlot, error) {
	for _, a := range cmd.Assertions {
		slot, ok := st.keys[string(a.Key)]
		present := ok && slot.status == KeyPresent
		switch a.Kind {
		case model.AssertAbsent:
			if present {
				return model.ResultAssertionFailed, true, nil, nil
			}
		case model.AssertExists:
			if !present {
				return model.ResultAssertionFailed, true, nil, nil
			}
		case model.AssertValueEquals:
			if !present || !bytes.Equal(slot.value, a.Value) {
				return model.ResultAssertionFailed, true, nil, nil
			}
		case model.AssertVersionEquals:
			if !checkVersions {
				return "", false, nil, errors.New("version-sensitive assertion requires CheckVersions=true or prefix witness")
			}
			if a.ExpectedVersion == nil || slot.version != uint64(*a.ExpectedVersion) {
				return model.ResultAssertionFailed, true, nil, nil
			}
		case model.AssertIntEquals:
			if !present || a.IntValue == nil {
				return model.ResultAssertionFailed, true, nil, nil
			}
			cur, ok := decodeBigBE(slot.value)
			if !ok || cur.Cmp(big.NewInt(*a.IntValue)) != 0 {
				return model.ResultAssertionFailed, true, nil, nil
			}
		case model.AssertIntAtLeast:
			if !present || a.IntValue == nil {
				return model.ResultAssertionFailed, true, nil, nil
			}
			cur, ok := decodeBigBE(slot.value)
			if !ok || cur.Cmp(big.NewInt(*a.IntValue)) < 0 {
				return model.ResultAssertionFailed, true, nil, nil
			}
		default:
			return "", false, nil, fmt.Errorf("unsupported assertion kind %d", a.Kind)
		}
	}

	nextVer := st.step + 1
	delta := make(map[string]absSlot, len(cmd.Mutations))
	for _, m := range cmd.Mutations {
		k := string(m.Key)
		slot, ok := st.keys[k]
		present := ok && slot.status == KeyPresent
		switch m.Kind {
		case model.MutPut:
			delta[k] = absSlot{status: KeyPresent, value: bytes.Clone(m.Value), version: nextVer}
		case model.MutDelete:
			if present {
				delta[k] = absSlot{status: KeyDeleted, value: nil, version: nextVer}
			}
			// Deleting an absent or already deleted key is an accepted no-op tombstone rule.
		case model.MutAddInt64:
			if !present {
				return model.ResultKeyAbsent, true, nil, nil
			}
			cur, ok := decodeBigBE(slot.value)
			if !ok || m.Delta == nil {
				return model.ResultInvalidInteger, true, nil, nil
			}
			sum := new(big.Int).Add(cur, big.NewInt(*m.Delta))
			enc, ok := encodeBigBE(sum)
			if !ok {
				return model.ResultIntegerOverflow, true, nil, nil
			}
			delta[k] = absSlot{status: KeyPresent, value: enc, version: nextVer}
		default:
			return "", false, nil, fmt.Errorf("unsupported mutation kind %d", m.Kind)
		}
	}
	return model.ResultOK, false, delta, nil
}

func applyTxn(st absState, op HistoryOp, cmd model.UserCommand, checkVersions bool) (absState, bool, string, error) {
	fp := sha256.Sum256(op.RawCanon)
	seq := uint64(cmd.Sequence)
	last := st.lastSeq[cmd.ClientID]

	var decision string
	var code model.BusinessResultCode
	var refusal model.ErrorCode
	next := st.clone()
	next.step++

	if seq <= last {
		rec, ok := next.sessions[cmd.ClientID][seq]
		if !ok {
			return absState{}, false, "", fmt.Errorf("invariant: missing accepted record %s/%d", cmd.ClientID, seq)
		}
		if rec.fp != fp {
			decision = "IDENTITY_REFUSED"
			refusal = model.ErrRequestIDConflict
		} else {
			decision = "ACCEPTED_REPLAY"
			code = rec.code
		}
	} else if seq != last+1 {
		decision = "IDENTITY_REFUSED"
		refusal = model.ErrSequenceGap
	} else {
		bizCode, hasFail, delta, err := evalAssertionsAndMutations(st, cmd, checkVersions)
		if err != nil {
			return absState{}, false, "", err
		}
		decision = "ACCEPTED_NEW"
		code = bizCode
		if !hasFail {
			for k, sv := range delta {
				next.keys[k] = sv
			}
		}
		if next.sessions[cmd.ClientID] == nil {
			next.sessions[cmd.ClientID] = make(map[uint64]absAccepted)
		}
		next.sessions[cmd.ClientID][seq] = absAccepted{
			fp:          fp,
			code:        bizCode,
			hasFailure:  hasFail,
			origVersion: next.step,
		}
		next.lastSeq[cmd.ClientID] = seq
	}

	if op.Kind == OpTxnAmbiguous {
		return next, true, "", nil
	}
	if op.GotDecision != decision {
		return absState{}, false, fmt.Sprintf("decision mismatch want=%s got=%s", op.GotDecision, decision), nil
	}
	if decision == "IDENTITY_REFUSED" {
		if op.GotRefusal != refusal {
			return absState{}, false, fmt.Sprintf("refusal mismatch want=%s got=%s", op.GotRefusal, refusal), nil
		}
	} else if op.GotCode != code {
		return absState{}, false, fmt.Sprintf("code mismatch want=%s got=%s", op.GotCode, code), nil
	}
	return next, true, "", nil
}

func matchesStrongRead(st absState, op HistoryOp, checkVersions bool) (bool, string) {
	if len(op.Keys) != len(op.Observed) {
		return false, fmt.Sprintf("read %d key/observed length mismatch %d vs %d", op.ID, len(op.Keys), len(op.Observed))
	}
	for i, k := range op.Keys {
		obs := op.Observed[i]
		slot, ok := st.keys[string(k)]
		wantStatus := KeyNeverMutated
		var wantVal []byte
		var wantVer uint64
		if ok {
			wantStatus = slot.status
			wantVal = slot.value
			wantVer = slot.version
		}
		if obs.Status != wantStatus {
			return false, fmt.Sprintf("key[%d]=%q status mismatch obs=%s want=%s", i, string(k), obs.Status, wantStatus)
		}
		if obs.Status == KeyPresent && !bytes.Equal(obs.Value, wantVal) {
			return false, fmt.Sprintf("key[%d]=%q value mismatch", i, string(k))
		}
		if checkVersions && obs.HasVersion && obs.Version != wantVer {
			return false, fmt.Sprintf("key[%d]=%q version mismatch obs=%d want=%d", i, string(k), obs.Version, wantVer)
		}
	}
	return true, ""
}

func validateHistoryInputs(ops []HistoryOp, checkVersions bool) ([]model.UserCommand, []uint64, error) {
	if len(ops) > 62 {
		return nil, nil, fmt.Errorf("history size %d exceeds bitset limit 62", len(ops))
	}
	lim := model.DefaultLimits()
	cmds := make([]model.UserCommand, len(ops))
	for i, op := range ops {
		switch op.Kind {
		case OpReadStrong:
			if op.ReturnAt <= op.InvokeAt {
				return nil, nil, fmt.Errorf("op %d invalid interval [%d,%d)", op.ID, op.InvokeAt, op.ReturnAt)
			}
			if len(op.Keys) != len(op.Observed) {
				return nil, nil, fmt.Errorf("op %d keys/observed length mismatch", op.ID)
			}
		case OpReadLocal, OpReadAtVersion:
			return nil, nil, fmt.Errorf("op %d mode %s excluded from strong linearizability grammar; check via CheckPrefixWitness", op.ID, op.Kind)
		case OpTxn:
			if op.ReturnAt <= op.InvokeAt {
				return nil, nil, fmt.Errorf("op %d invalid interval [%d,%d)", op.ID, op.InvokeAt, op.ReturnAt)
			}
			cmd, err := model.DecodeUserCommand(op.RawCanon, lim)
			if err != nil {
				return nil, nil, fmt.Errorf("op %d decode canonical command: %w", op.ID, err)
			}
			if !checkVersions {
				for _, a := range cmd.Assertions {
					if a.Kind == model.AssertVersionEquals {
						return nil, nil, fmt.Errorf("op %d version-sensitive assertion requires CheckVersions=true or prefix witness", op.ID)
					}
				}
			}
			cmds[i] = cmd
		case OpTxnAmbiguous:
			cmd, err := model.DecodeUserCommand(op.RawCanon, lim)
			if err != nil {
				return nil, nil, fmt.Errorf("op %d decode ambiguous command: %w", op.ID, err)
			}
			if !checkVersions {
				for _, a := range cmd.Assertions {
					if a.Kind == model.AssertVersionEquals {
						return nil, nil, fmt.Errorf("op %d version-sensitive assertion requires CheckVersions=true or prefix witness", op.ID)
					}
				}
			}
			cmds[i] = cmd
		default:
			return nil, nil, fmt.Errorf("op %d unsupported kind %q", op.ID, op.Kind)
		}
	}

	// Real-time precedence: completed A strictly precedes B iff A.ReturnAt <= B.InvokeAt.
	// OpTxnAmbiguous has no definite completion bound for forcing later ops to wait.
	preds := make([]uint64, len(ops))
	for j, b := range ops {
		for i, a := range ops {
			if i == j || a.Kind == OpTxnAmbiguous {
				continue
			}
			if a.ReturnAt <= b.InvokeAt {
				preds[j] |= 1 << uint(i)
			}
		}
	}
	return cmds, preds, nil
}

// CheckLinearizable decides whether ops admits a legal serial order respecting
// real-time precedence and optional placement/omission of OpTxnAmbiguous calls.
// Returns VerdictInconclusive if state or time budget is exceeded.
func CheckLinearizable(init *InitState, ops []HistoryOp, budget CheckBudget) CheckResult {
	if budget.MaxStates <= 0 {
		budget.MaxStates = DefaultBudget().MaxStates
	}
	if budget.MaxDuration <= 0 {
		budget.MaxDuration = DefaultBudget().MaxDuration
	}
	if len(ops) == 0 {
		return CheckResult{Verdict: VerdictPass, Detail: "empty history"}
	}
	cmds, preds, err := validateHistoryInputs(ops, budget.CheckVersions)
	if err != nil {
		return CheckResult{Verdict: VerdictBlocked, Detail: err.Error()}
	}

	n := len(ops)
	var reqMask uint64
	var ambIndices []int
	for i, op := range ops {
		if op.Kind == OpTxnAmbiguous {
			ambIndices = append(ambIndices, i)
		} else {
			reqMask |= 1 << uint(i)
		}
	}

	deadline := time.Now().Add(budget.MaxDuration)
	failedMemo := make(map[string]struct{})
	var statesWalked, memoHits int
	var order []int
	var lastPrune string

	var dfs func(st absState, doneMask, skippedMask uint64) (bool, bool) // (found, exhausted)
	dfs = func(st absState, doneMask, skippedMask uint64) (bool, bool) {
		if (doneMask & reqMask) == reqMask {
			return true, false
		}
		statesWalked++
		if statesWalked > budget.MaxStates {
			return false, true
		}
		if statesWalked&255 == 0 && time.Now().After(deadline) {
			return false, true
		}

		mKey := st.canonicalMemoKey(doneMask, skippedMask, budget.CheckVersions)
		if _, seen := failedMemo[mKey]; seen {
			memoHits++
			return false, false
		}

		// Completed required predecessors must all be placed; skipped optional ops never block.
		activePlaced := doneMask
		for i := 0; i < n; i++ {
			bit := uint64(1) << uint(i)
			if (doneMask&bit) != 0 || (skippedMask&bit) != 0 {
				continue
			}
			if (preds[i] &^ activePlaced) != 0 {
				continue
			}
			op := ops[i]
			if op.Kind == OpReadStrong {
				ok, reason := matchesStrongRead(st, op, budget.CheckVersions)
				if !ok {
					lastPrune = reason
					continue
				}
				order = append(order, op.ID)
				found, exh := dfs(st, doneMask|bit, skippedMask)
				if found || exh {
					return found, exh
				}
				order = order[:len(order)-1]
				continue
			}

			// Transaction (completed or ambiguous inclusion branch).
			nextSt, ok, reason, err := applyTxn(st, op, cmds[i], budget.CheckVersions)
			if err != nil {
				lastPrune = err.Error()
				continue
			}
			if ok {
				order = append(order, op.ID)
				found, exh := dfs(nextSt, doneMask|bit, skippedMask)
				if found || exh {
					return found, exh
				}
				order = order[:len(order)-1]
			} else {
				lastPrune = reason
			}

			// If ambiguous, also explore legal omission branch (never executed).
			if op.Kind == OpTxnAmbiguous {
				found, exh := dfs(st, doneMask, skippedMask|bit)
				if found || exh {
					return found, exh
				}
			}
		}

		failedMemo[mKey] = struct{}{}
		return false, false
	}

	initAbs := makeAbsState(init)
	found, exh := dfs(initAbs, 0, 0)
	if exh {
		return CheckResult{
			Verdict:      VerdictInconclusive,
			StatesWalked: statesWalked,
			MemoHits:     memoHits,
			Detail:       fmt.Sprintf("search budget exhausted (max_states=%d max_duration=%s)", budget.MaxStates, budget.MaxDuration),
		}
	}
	if !found {
		return CheckResult{
			Verdict:      VerdictFail,
			StatesWalked: statesWalked,
			MemoHits:     memoHits,
			Detail:       fmt.Sprintf("no legal serial witness exists (last_prune=%s)", lastPrune),
		}
	}
	placed := make(map[int]bool, len(order))
	for _, id := range order {
		placed[id] = true
	}
	var omitted []int
	for _, idx := range ambIndices {
		if !placed[ops[idx].ID] {
			omitted = append(omitted, ops[idx].ID)
		}
	}
	return CheckResult{
		Verdict:      VerdictPass,
		LinearOrder:  order,
		OmittedIDs:   omitted,
		StatesWalked: statesWalked,
		MemoHits:     memoHits,
		Detail:       "valid serial witness found",
	}
}

// CheckBruteForce is a completely unpruned permutation-and-subset oracle for small
// histories (<= 7 ops) used to cross-check CheckLinearizable memoization and edge logic.
func CheckBruteForce(init *InitState, ops []HistoryOp, checkVersions bool) CheckResult {
	if len(ops) == 0 {
		return CheckResult{Verdict: VerdictPass, Detail: "empty history"}
	}
	if len(ops) > 7 {
		return CheckResult{Verdict: VerdictBlocked, Detail: fmt.Sprintf("brute force capped at 7 ops (got %d)", len(ops))}
	}
	cmds, preds, err := validateHistoryInputs(ops, checkVersions)
	if err != nil {
		return CheckResult{Verdict: VerdictBlocked, Detail: err.Error()}
	}
	var req []int
	var amb []int
	for i, op := range ops {
		if op.Kind == OpTxnAmbiguous {
			amb = append(amb, i)
		} else {
			req = append(req, i)
		}
	}
	states := 0
	var checkSubset func(sub []int) (bool, []int)
	checkSubset = func(sub []int) (bool, []int) {
		used := make([]bool, len(sub))
		perm := make([]int, 0, len(sub))
		var gen func() bool
		gen = func() bool {
			if len(perm) == len(sub) {
				states++
				var placed uint64
				st := makeAbsState(init)
				for _, idx := range perm {
					if (preds[idx] &^ placed) != 0 {
						return false
					}
					op := ops[idx]
					if op.Kind == OpReadStrong {
						if ok, _ := matchesStrongRead(st, op, checkVersions); !ok {
							return false
						}
					} else {
						next, ok, _, aerr := applyTxn(st, op, cmds[idx], checkVersions)
						if aerr != nil || !ok {
							return false
						}
						st = next
					}
					placed |= 1 << uint(idx)
				}
				return true
			}
			for i, idx := range sub {
				if used[i] {
					continue
				}
				used[i] = true
				perm = append(perm, idx)
				if gen() {
					return true
				}
				perm = perm[:len(perm)-1]
				used[i] = false
			}
			return false
		}
		if gen() {
			out := make([]int, len(perm))
			for i, idx := range perm {
				out[i] = ops[idx].ID
			}
			return true, out
		}
		return false, nil
	}

	totalSubsets := 1 << uint(len(amb))
	for mask := 0; mask < totalSubsets; mask++ {
		sub := append([]int(nil), req...)
		var omitted []int
		for j, idx := range amb {
			if (mask & (1 << uint(j))) != 0 {
				sub = append(sub, idx)
			} else {
				omitted = append(omitted, ops[idx].ID)
			}
		}
		if ok, order := checkSubset(sub); ok {
			return CheckResult{
				Verdict:      VerdictPass,
				LinearOrder:  order,
				OmittedIDs:   omitted,
				StatesWalked: states,
				Detail:       "brute-force permutation witness found",
			}
		}
	}
	return CheckResult{
		Verdict:      VerdictFail,
		StatesWalked: states,
		Detail:       "brute force exhausted all subsets and permutations",
	}
}

// PrefixEntry represents one independently established contiguous committed entry.
type PrefixEntry struct {
	Index   uint64 `json:"index"`
	Term    uint64 `json:"term"`
	IsNoop  bool   `json:"is_noop"`
	Payload []byte `json:"payload,omitempty"`
}

// PrefixObservation records one claimed server response to audit against the committed prefix.
type PrefixObservation struct {
	ID               string                   `json:"id"`
	Kind             string                   `json:"kind"` // "TXN" | "READ_STRONG" | "READ_AT_VERSION" | "READ_LOCAL"
	QuorumAuthorized bool                     `json:"quorum_authorized"`
	CarryingIndex    uint64                   `json:"carrying_index,omitempty"`
	CarryingTerm     uint64                   `json:"carrying_term,omitempty"`
	OriginalVersion  uint64                   `json:"original_version,omitempty"`
	Decision         string                   `json:"decision,omitempty"`
	Code             model.BusinessResultCode `json:"code,omitempty"`
	Refusal          model.ErrorCode          `json:"refusal,omitempty"`
	ResultBytes      []byte                   `json:"result_bytes,omitempty"`

	// Read witness fields.
	InvokeFloorIdx uint64    `json:"invoke_floor_idx,omitempty"`
	BarrierIndex   uint64    `json:"barrier_index,omitempty"`
	BarrierTerm    uint64    `json:"barrier_term,omitempty"`
	SelectedCut    uint64    `json:"selected_cut,omitempty"`
	RequestedVer   uint64    `json:"requested_ver,omitempty"`
	MinVer         uint64    `json:"min_ver,omitempty"`
	Keys           [][]byte  `json:"keys,omitempty"`
	Observed       []KeyView `json:"observed,omitempty"`
}

// CheckPrefixWitness independently replays entries via sessionoracle from genesis
// and verifies every claimed server transaction decision and read response.
func CheckPrefixWitness(entries []PrefixEntry, obs []PrefixObservation) error {
	or := sessionoracle.New()
	snapshots := make([]map[string]sessionoracle.KVState, len(entries)+1)
	snapshots[0] = map[string]sessionoracle.KVState{}
	stepResults := make([]sessionoracle.StepResult, len(entries)+1)
	terms := make([]uint64, len(entries)+1)

	for i, e := range entries {
		wantIdx := uint64(i + 1)
		if e.Index != wantIdx {
			return fmt.Errorf("prefix gap/order error: entry[%d].Index=%d want=%d", i, e.Index, wantIdx)
		}
		if i > 0 && e.Term < entries[i-1].Term {
			return fmt.Errorf("non-monotonic term at index %d: %d < %d", e.Index, e.Term, entries[i-1].Term)
		}
		sr, err := or.Apply(e.Index, e.IsNoop, e.Payload)
		if err != nil {
			return fmt.Errorf("oracle replay error at index %d: %w", e.Index, err)
		}
		terms[e.Index] = e.Term
		stepResults[e.Index] = sr
		cp := make(map[string]sessionoracle.KVState, len(or.KV))
		for k, v := range or.KV {
			cp[k] = sessionoracle.KVState{Present: v.Present, Value: bytes.Clone(v.Value), Version: v.Version}
		}
		snapshots[e.Index] = cp
	}

	maxIdx := uint64(len(entries))
	for _, ob := range obs {
		switch ob.Kind {
		case "TXN":
			if !ob.QuorumAuthorized {
				return fmt.Errorf("obs %s: unauthorized txn response without quorum proof", ob.ID)
			}
			if ob.CarryingIndex == 0 || ob.CarryingIndex > maxIdx {
				return fmt.Errorf("obs %s: carrying index %d outside prefix [1,%d]", ob.ID, ob.CarryingIndex, maxIdx)
			}
			if terms[ob.CarryingIndex] != ob.CarryingTerm {
				return fmt.Errorf("obs %s: carrying term mismatch at %d: got %d want %d", ob.ID, ob.CarryingIndex, ob.CarryingTerm, terms[ob.CarryingIndex])
			}
			sr := stepResults[ob.CarryingIndex]
			if sr.Decision != ob.Decision {
				return fmt.Errorf("obs %s: decision mismatch at %d: got %s want %s", ob.ID, ob.CarryingIndex, ob.Decision, sr.Decision)
			}
			switch ob.Decision {
			case "ACCEPTED_NEW":
				if ob.OriginalVersion != ob.CarryingIndex {
					return fmt.Errorf("obs %s: ACCEPTED_NEW original_version %d != carrying_index %d", ob.ID, ob.OriginalVersion, ob.CarryingIndex)
				}
				if sr.Accepted == nil || sr.Accepted.Code != ob.Code || (len(ob.ResultBytes) > 0 && !bytes.Equal(ob.ResultBytes, sr.Accepted.ResultBytes)) {
					return fmt.Errorf("obs %s: ACCEPTED_NEW outcome mismatch at %d", ob.ID, ob.CarryingIndex)
				}
			case "ACCEPTED_REPLAY":
				if sr.Accepted == nil || ob.OriginalVersion >= ob.CarryingIndex || ob.OriginalVersion != sr.Accepted.OriginalVersion {
					return fmt.Errorf("obs %s: ACCEPTED_REPLAY original_version %d invalid for carrying %d (want %d)", ob.ID, ob.OriginalVersion, ob.CarryingIndex, sr.Accepted.OriginalVersion)
				}
				if sr.Accepted.Code != ob.Code || (len(ob.ResultBytes) > 0 && !bytes.Equal(ob.ResultBytes, sr.Accepted.ResultBytes)) {
					return fmt.Errorf("obs %s: ACCEPTED_REPLAY result bytes mismatch at %d", ob.ID, ob.CarryingIndex)
				}
			case "IDENTITY_REFUSED":
				if ob.OriginalVersion != 0 || ob.Refusal != sr.RefusalCode {
					return fmt.Errorf("obs %s: IDENTITY_REFUSED mismatch got=(%d,%s) want=(0,%s)", ob.ID, ob.OriginalVersion, ob.Refusal, sr.RefusalCode)
				}
			default:
				return fmt.Errorf("obs %s: unknown txn decision %q", ob.ID, ob.Decision)
			}

		case "READ_STRONG":
			if !ob.QuorumAuthorized {
				return fmt.Errorf("obs %s: strong read succeeded without quorum authorization", ob.ID)
			}
			if ob.BarrierIndex == 0 || ob.BarrierIndex > maxIdx {
				return fmt.Errorf("obs %s: barrier index %d outside prefix [1,%d]", ob.ID, ob.BarrierIndex, maxIdx)
			}
			if ob.BarrierIndex < ob.InvokeFloorIdx {
				return fmt.Errorf("obs %s: stale barrier index %d precedes invocation floor %d", ob.ID, ob.BarrierIndex, ob.InvokeFloorIdx)
			}
			if !entries[ob.BarrierIndex-1].IsNoop {
				return fmt.Errorf("obs %s: barrier index %d is not a read-barrier noop entry", ob.ID, ob.BarrierIndex)
			}
			if terms[ob.BarrierIndex] != ob.BarrierTerm {
				return fmt.Errorf("obs %s: barrier term mismatch got %d want %d", ob.ID, ob.BarrierTerm, terms[ob.BarrierIndex])
			}
			if ob.SelectedCut != ob.BarrierIndex {
				return fmt.Errorf("obs %s: strong read cut %d != barrier index %d", ob.ID, ob.SelectedCut, ob.BarrierIndex)
			}
			if ob.SelectedCut < ob.MinVer {
				return fmt.Errorf("obs %s: strong read cut %d < min_ver %d", ob.ID, ob.SelectedCut, ob.MinVer)
			}
			if err := verifyCutKeys(ob.ID, snapshots[ob.SelectedCut], ob.Keys, ob.Observed); err != nil {
				return err
			}

		case "READ_AT_VERSION":
			if ob.SelectedCut != ob.RequestedVer || ob.RequestedVer > maxIdx {
				return fmt.Errorf("obs %s: AT_VERSION cut mismatch cut=%d requested=%d max=%d", ob.ID, ob.SelectedCut, ob.RequestedVer, maxIdx)
			}
			if err := verifyCutKeys(ob.ID, snapshots[ob.SelectedCut], ob.Keys, ob.Observed); err != nil {
				return err
			}

		case "READ_LOCAL":
			if ob.SelectedCut > maxIdx || ob.SelectedCut < ob.MinVer {
				return fmt.Errorf("obs %s: LOCAL cut %d invalid (min=%d max=%d)", ob.ID, ob.SelectedCut, ob.MinVer, maxIdx)
			}
			if err := verifyCutKeys(ob.ID, snapshots[ob.SelectedCut], ob.Keys, ob.Observed); err != nil {
				return err
			}

		default:
			return fmt.Errorf("obs %s: unknown observation kind %q", ob.ID, ob.Kind)
		}
	}
	return nil
}

func verifyCutKeys(id string, snap map[string]sessionoracle.KVState, keys [][]byte, obs []KeyView) error {
	if len(keys) != len(obs) {
		return fmt.Errorf("obs %s: key/observed count mismatch %d vs %d", id, len(keys), len(obs))
	}
	for i, k := range keys {
		got := obs[i]
		kv, exists := snap[string(k)]
		wantStatus := KeyNeverMutated
		var wantVal []byte
		var wantVer uint64
		if exists {
			if kv.Present {
				wantStatus = KeyPresent
				wantVal = kv.Value
			} else {
				wantStatus = KeyDeleted
			}
			wantVer = kv.Version
		}
		if got.Status != wantStatus {
			return fmt.Errorf("obs %s key[%d]=%q status mismatch got=%s want=%s", id, i, string(k), got.Status, wantStatus)
		}
		if wantStatus == KeyPresent && !bytes.Equal(got.Value, wantVal) {
			return fmt.Errorf("obs %s key[%d]=%q value mismatch", id, i, string(k))
		}
		if got.HasVersion && got.Version != wantVer {
			return fmt.Errorf("obs %s key[%d]=%q mutation_version mismatch got=%d want=%d", id, i, string(k), got.Version, wantVer)
		}
	}
	return nil
}
