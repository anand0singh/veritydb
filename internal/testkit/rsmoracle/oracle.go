// Package rsmoracle provides an independent specification-only reference evaluator
// and cross-layer distributed RSM trace checker for VerityDB Phase 07.
//
// It intentionally avoids importing production internal/transaction,
// internal/storage*, internal/statemachine, or internal/raft packages so oracle
// verdicts are computed solely from the Phase 03/04/07 specification rules and math/big.
package rsmoracle

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"math"
	"math/big"
	"sort"

	"veritydb/internal/model"
	"veritydb/internal/transport/wire"
)

var (
	bigMinInt64 = big.NewInt(math.MinInt64)
	bigMaxInt64 = big.NewInt(math.MaxInt64)
	bigTwo64    = new(big.Int).Lsh(big.NewInt(1), 64)
	bigTwo63    = new(big.Int).Lsh(big.NewInt(1), 63)
)

// DecodeBigInt64 decodes an 8-byte two's-complement big-endian buffer via math/big.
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

func cloneOwned(b []byte) []byte {
	out := make([]byte, len(b))
	copy(out, b)
	return out
}

// CommittedEntry captures one canonical Raft entry payload stored or committed at Index.
type CommittedEntry struct {
	Index         uint64
	Term          uint64
	Kind          wire.EntryKind
	Payload       []byte
	PayloadSHA256 [32]byte
}

// MakeCommittedEntry builds an immutable CommittedEntry value with precomputed SHA-256.
func MakeCommittedEntry(index, term uint64, kind wire.EntryKind, payload []byte) CommittedEntry {
	return CommittedEntry{
		Index:         index,
		Term:          term,
		Kind:          kind,
		Payload:       cloneOwned(payload),
		PayloadSHA256: sha256.Sum256(payload),
	}
}

func (e CommittedEntry) Equal(other CommittedEntry) bool {
	return e.Index == other.Index &&
		e.Term == other.Term &&
		e.Kind == other.Kind &&
		e.PayloadSHA256 == other.PayloadSHA256 &&
		bytes.Equal(e.Payload, other.Payload)
}

// RefSlot holds one versioned logical key slot inside a boundary snapshot.
type RefSlot struct {
	Present bool
	Value   []byte
	Version uint64
}

// RefHistoryRec holds one effective mutation record in key history order.
type RefHistoryRec struct {
	Version uint64
	IsPut   bool
	Value   []byte
}

// KeyStatus matches Phase 03/07 ternary read status without importing mvcc.
type KeyStatus string

const (
	KeyNeverMutated KeyStatus = "NEVER_MUTATED"
	KeyPresent      KeyStatus = "PRESENT"
	KeyDeleted      KeyStatus = "DELETED"
)

// RefKeyView is the expected single-key observation at one exact boundary.
type RefKeyView struct {
	Status           KeyStatus
	Found            bool
	Value            []byte
	MutationIndex    uint64
	Deleted          bool
	TombstoneVersion uint64
}

// ObservedOutcome mirrors the observable terminal transaction outcome metadata.
type ObservedOutcome struct {
	Status           string // "ok" or "rejected"
	Code             model.BusinessResultCode
	OutcomeVersion   uint64
	HasFailure       bool
	FailureSection   string
	FailureIndex     int
	FailureReason    string
	EffectiveChanges int
}

// Equal reports exact structural equality between two ObservedOutcomes.
func (o ObservedOutcome) Equal(other ObservedOutcome) bool {
	return o.Status == other.Status &&
		o.Code == other.Code &&
		o.OutcomeVersion == other.OutcomeVersion &&
		o.HasFailure == other.HasFailure &&
		o.FailureSection == other.FailureSection &&
		o.FailureIndex == other.FailureIndex &&
		o.FailureReason == other.FailureReason &&
		o.EffectiveChanges == other.EffectiveChanges
}

// RefEntryOutcome captures an entry's expected execution outcome at its applied boundary.
type RefEntryOutcome struct {
	Index         uint64
	Term          uint64
	Kind          wire.EntryKind
	PayloadSHA256 [32]byte
	HasUserResult bool
	Outcome       ObservedOutcome
}

// RefEvaluator independently evaluates ordered committed log entries from genesis S(0)
// using plain maps and math/big.Int, retaining every boundary snapshot S(0..N).
type RefEvaluator struct {
	limits    model.Limits
	version   uint64
	snapshots []map[string]RefSlot
	histories map[string][]RefHistoryRec
	outcomes  map[uint64]RefEntryOutcome
}

// NewRefEvaluator creates an independent genesis state oracle S(0).
func NewRefEvaluator(limits model.Limits) *RefEvaluator {
	if limits == (model.Limits{}) {
		limits = model.DefaultLimits()
	}
	return &RefEvaluator{
		limits:    limits,
		version:   0,
		snapshots: []map[string]RefSlot{make(map[string]RefSlot)},
		histories: make(map[string][]RefHistoryRec),
		outcomes:  make(map[uint64]RefEntryOutcome),
	}
}

func cloneSnapshotsMap(src map[string]RefSlot) map[string]RefSlot {
	dst := make(map[string]RefSlot, len(src))
	for k, sl := range src {
		var valCopy []byte
		if sl.Value != nil {
			valCopy = cloneOwned(sl.Value)
		}
		dst[k] = RefSlot{Present: sl.Present, Value: valCopy, Version: sl.Version}
	}
	return dst
}

// Version returns the evaluator's highest applied boundary index.
func (r *RefEvaluator) Version() uint64 { return r.version }

// OutcomeAt returns the expected outcome record produced at entry index.
func (r *RefEvaluator) OutcomeAt(index uint64) (RefEntryOutcome, bool) {
	out, ok := r.outcomes[index]
	return out, ok
}

// ApplyCommittedPrefix replays entries[1..N] sequentially from genesis, validating consecutive numbering.
func (r *RefEvaluator) ApplyCommittedPrefix(entries []CommittedEntry) error {
	for _, e := range entries {
		if _, err := r.ApplyEntry(e.Index, e.Term, e.Kind, e.Payload); err != nil {
			return err
		}
	}
	return nil
}

// ApplyEntry evaluates one ordered committed entry deterministically against S(index-1).
func (r *RefEvaluator) ApplyEntry(index, term uint64, kind wire.EntryKind, payload []byte) (RefEntryOutcome, error) {
	if index == 0 || index != r.version+1 {
		return RefEntryOutcome{}, fmt.Errorf("oracle: nonconsecutive entry index=%d at version=%d", index, r.version)
	}
	sum := sha256.Sum256(payload)
	prev := r.snapshots[index-1]

	switch kind {
	case wire.EntryKindNoop:
		r.version = index
		r.snapshots = append(r.snapshots, cloneSnapshotsMap(prev))
		rec := RefEntryOutcome{
			Index:         index,
			Term:          term,
			Kind:          kind,
			PayloadSHA256: sum,
			HasUserResult: false,
		}
		r.outcomes[index] = rec
		return rec, nil

	case wire.EntryKindUserTxn:
		cmd, err := model.DecodeUserCommand(payload, r.limits)
		if err != nil {
			return RefEntryOutcome{}, fmt.Errorf("oracle: corrupt user entry at index %d: %w", index, err)
		}
		reenc, err := model.EncodeUserCommand(cmd, r.limits)
		if err != nil {
			return RefEntryOutcome{}, fmt.Errorf("oracle: reencode user entry at index %d: %w", index, err)
		}
		if !bytes.Equal(payload, reenc) {
			return RefEntryOutcome{}, fmt.Errorf("oracle: non-canonical VDBC bytes in entry %d", index)
		}

		// Phase 1: Evaluate assertions strictly against preceding snapshot prev.
		for i, a := range cmd.Assertions {
			sl, exists := prev[string(a.Key)]
			switch a.Kind {
			case model.AssertExists:
				if !exists || !sl.Present {
					return r.recordRejection(index, term, kind, sum, model.ResultAssertionFailed, "ASSERTION", i, "KEY_MISSING"), nil
				}
			case model.AssertAbsent:
				if exists && sl.Present {
					return r.recordRejection(index, term, kind, sum, model.ResultAssertionFailed, "ASSERTION", i, "KEY_PRESENT"), nil
				}
			case model.AssertValueEquals:
				if !exists || !sl.Present {
					return r.recordRejection(index, term, kind, sum, model.ResultAssertionFailed, "ASSERTION", i, "KEY_MISSING"), nil
				}
				if !bytes.Equal(sl.Value, a.Value) {
					return r.recordRejection(index, term, kind, sum, model.ResultAssertionFailed, "ASSERTION", i, "VALUE_MISMATCH"), nil
				}
			case model.AssertVersionEquals:
				if !exists || !sl.Present {
					return r.recordRejection(index, term, kind, sum, model.ResultAssertionFailed, "ASSERTION", i, "KEY_MISSING"), nil
				}
				if sl.Version != uint64(*a.ExpectedVersion) {
					return r.recordRejection(index, term, kind, sum, model.ResultAssertionFailed, "ASSERTION", i, "VERSION_MISMATCH"), nil
				}
			case model.AssertIntAtLeast:
				if !exists || !sl.Present {
					return r.recordRejection(index, term, kind, sum, model.ResultAssertionFailed, "ASSERTION", i, "KEY_MISSING"), nil
				}
				cur, ok := DecodeBigInt64(sl.Value)
				if !ok {
					return r.recordRejection(index, term, kind, sum, model.ResultAssertionFailed, "ASSERTION", i, "INVALID_INTEGER_WIDTH"), nil
				}
				if cur.Cmp(big.NewInt(*a.IntValue)) < 0 {
					return r.recordRejection(index, term, kind, sum, model.ResultAssertionFailed, "ASSERTION", i, "INT_COMPARISON_FALSE"), nil
				}
			case model.AssertIntEquals:
				if !exists || !sl.Present {
					return r.recordRejection(index, term, kind, sum, model.ResultAssertionFailed, "ASSERTION", i, "KEY_MISSING"), nil
				}
				cur, ok := DecodeBigInt64(sl.Value)
				if !ok {
					return r.recordRejection(index, term, kind, sum, model.ResultAssertionFailed, "ASSERTION", i, "INVALID_INTEGER_WIDTH"), nil
				}
				if cur.Cmp(big.NewInt(*a.IntValue)) != 0 {
					return r.recordRejection(index, term, kind, sum, model.ResultAssertionFailed, "ASSERTION", i, "INT_COMPARISON_FALSE"), nil
				}
			default:
				return RefEntryOutcome{}, fmt.Errorf("oracle: unhandled assertion kind %v at index %d", a.Kind, index)
			}
		}

		// Phase 2: Build private mutation delta against prev using math/big.
		type change struct {
			key   string
			isPut bool
			val   []byte
		}
		planned := make([]change, 0, len(cmd.Mutations))
		for i, m := range cmd.Mutations {
			kStr := string(m.Key)
			sl, exists := prev[kStr]
			switch m.Kind {
			case model.MutPut:
				planned = append(planned, change{key: kStr, isPut: true, val: cloneOwned(m.Value)})
			case model.MutDelete:
				if exists && sl.Present {
					planned = append(planned, change{key: kStr, isPut: false})
				}
			case model.MutAddInt64:
				if !exists || !sl.Present {
					return r.recordRejection(index, term, kind, sum, model.ResultKeyAbsent, "MUTATION", i, "KEY_MISSING"), nil
				}
				cur, ok := DecodeBigInt64(sl.Value)
				if !ok {
					return r.recordRejection(index, term, kind, sum, model.ResultInvalidInteger, "MUTATION", i, "INVALID_INTEGER_WIDTH"), nil
				}
				added := new(big.Int).Add(cur, big.NewInt(*m.Delta))
				enc, ok := EncodeBigInt64(added)
				if !ok {
					return r.recordRejection(index, term, kind, sum, model.ResultIntegerOverflow, "MUTATION", i, "INTEGER_OVERFLOW"), nil
				}
				planned = append(planned, change{key: kStr, isPut: true, val: enc})
			default:
				return RefEntryOutcome{}, fmt.Errorf("oracle: unhandled mutation kind %v at index %d", m.Kind, index)
			}
		}

		// Atomic commit of private delta to S(index).
		nextSnap := cloneSnapshotsMap(prev)
		for _, ch := range planned {
			if ch.isPut {
				nextSnap[ch.key] = RefSlot{Present: true, Value: ch.val, Version: index}
				r.histories[ch.key] = append(r.histories[ch.key], RefHistoryRec{
					Version: index,
					IsPut:   true,
					Value:   ch.val,
				})
			} else {
				nextSnap[ch.key] = RefSlot{Present: false, Value: nil, Version: index}
				r.histories[ch.key] = append(r.histories[ch.key], RefHistoryRec{
					Version: index,
					IsPut:   false,
					Value:   nil,
				})
			}
		}
		r.version = index
		r.snapshots = append(r.snapshots, nextSnap)
		rec := RefEntryOutcome{
			Index:         index,
			Term:          term,
			Kind:          kind,
			PayloadSHA256: sum,
			HasUserResult: true,
			Outcome: ObservedOutcome{
				Status:           "ok",
				Code:             model.ResultOK,
				OutcomeVersion:   index,
				EffectiveChanges: len(planned),
			},
		}
		r.outcomes[index] = rec
		return rec, nil

	default:
		return RefEntryOutcome{}, fmt.Errorf("oracle: unsupported log entry kind %v at index %d", kind, index)
	}
}

func (r *RefEvaluator) recordRejection(index, term uint64, kind wire.EntryKind, sum [32]byte, code model.BusinessResultCode, section string, idx int, reason string) RefEntryOutcome {
	r.version = index
	r.snapshots = append(r.snapshots, cloneSnapshotsMap(r.snapshots[index-1]))
	rec := RefEntryOutcome{
		Index:         index,
		Term:          term,
		Kind:          kind,
		PayloadSHA256: sum,
		HasUserResult: true,
		Outcome: ObservedOutcome{
			Status:           "rejected",
			Code:             code,
			OutcomeVersion:   index,
			HasFailure:       true,
			FailureSection:   section,
			FailureIndex:     idx,
			FailureReason:    reason,
			EffectiveChanges: 0,
		},
	}
	r.outcomes[index] = rec
	return rec
}

// LookupAt performs an exact historical lookup at version <= r.version.
func (r *RefEvaluator) LookupAt(version uint64, key []byte) (RefKeyView, error) {
	if version > r.version {
		return RefKeyView{}, fmt.Errorf("oracle: future version %d > applied %d", version, r.version)
	}
	sl, exists := r.snapshots[version][string(key)]
	if !exists {
		return RefKeyView{Status: KeyNeverMutated}, nil
	}
	if sl.Present {
		return RefKeyView{
			Status:        KeyPresent,
			Found:         true,
			Value:         cloneOwned(sl.Value),
			MutationIndex: sl.Version,
		}, nil
	}
	return RefKeyView{
		Status:           KeyDeleted,
		Deleted:          true,
		TombstoneVersion: sl.Version,
	}, nil
}

// DiagDigestAt independently computes canonical VDB-DIAG-01 SHA-256 at boundary version.
func (r *RefEvaluator) DiagDigestAt(version uint64) ([32]byte, error) {
	if version > r.version {
		return [32]byte{}, fmt.Errorf("oracle: future diag version %d > %d", version, r.version)
	}
	snap := r.snapshots[version]
	var liveKeys []string
	for k, sl := range snap {
		if sl.Present {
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
		raw = binary.BigEndian.AppendUint32(raw, uint32(len(sl.Value)))
		raw = binary.BigEndian.AppendUint64(raw, sl.Version)
		raw = append(raw, k...)
		raw = append(raw, sl.Value...)
	}
	return sha256.Sum256(raw), nil
}

// HistoryDigestAt independently computes canonical VDB-HISTORY-01 SHA-256 at exact cutoff version.
func (r *RefEvaluator) HistoryDigestAt(version uint64) ([32]byte, error) {
	if version > r.version {
		return [32]byte{}, fmt.Errorf("oracle: future history version %d > %d", version, r.version)
	}
	var keys []string
	for k, recs := range r.histories {
		for _, rec := range recs {
			if rec.Version <= version {
				keys = append(keys, k)
				break
			}
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		return bytes.Compare([]byte(keys[i]), []byte(keys[j])) < 0
	})
	var raw []byte
	raw = append(raw, "VDB-HISTORY-01"...)
	raw = binary.BigEndian.AppendUint64(raw, version)
	raw = binary.BigEndian.AppendUint64(raw, 0) // retention_floor fixed at 0 in Phase 07
	raw = binary.BigEndian.AppendUint64(raw, uint64(len(keys)))
	for _, k := range keys {
		var sub []RefHistoryRec
		for _, rec := range r.histories[k] {
			if rec.Version <= version {
				sub = append(sub, rec)
			}
		}
		raw = binary.BigEndian.AppendUint32(raw, uint32(len(k)))
		raw = append(raw, k...)
		raw = binary.BigEndian.AppendUint64(raw, uint64(len(sub)))
		for _, rec := range sub {
			raw = binary.BigEndian.AppendUint64(raw, rec.Version)
			if rec.IsPut {
				raw = append(raw, 1)
				raw = binary.BigEndian.AppendUint32(raw, uint32(len(rec.Value)))
				raw = append(raw, rec.Value...)
			} else {
				raw = append(raw, 2)
				raw = binary.BigEndian.AppendUint32(raw, 0)
			}
		}
	}
	return sha256.Sum256(raw), nil
}

// NodeObservedView captures one node's actual published state and key snapshots for oracle comparison.
type NodeObservedView struct {
	HasDiagDigest    bool
	DiagDigest       [32]byte
	HasHistoryDigest bool
	HistoryDigest    [32]byte
	Lookups          map[string]RefKeyView
	HasLastOutcome   bool
	LastOutcome      ObservedOutcome
}

// NodeRSMState captures one replica's independent durable, Raft, and published state-machine view.
type NodeRSMState struct {
	NodeID           string
	Incarnation      uint64
	Crashed          bool
	Healthy          bool
	ConsumerFailed   bool
	Role             string // "LEADER", "FOLLOWER", "CANDIDATE"
	CurrentTerm      uint64
	LastLogIndex     uint64
	CommitIndex      uint64
	ConsumedIndex    uint64
	PublishedApplied uint64
	AppliedTerm      uint64
	RecoveryTarget   uint64
	LocalReadReady   bool
	Entries          []CommittedEntry
	Observed         *NodeObservedView
}

// TraceEventKind enumerates causal RSM lifecycle boundaries checked by ClusterChecker.
type TraceEventKind string

const (
	EventLeaderElected      TraceEventKind = "leader_elected"
	EventCommitAdvanced     TraceEventKind = "commit_advanced"
	EventApplyPrepared      TraceEventKind = "apply_prepared"
	EventRootPublished      TraceEventKind = "root_published"
	EventConsumerAck        TraceEventKind = "consumer_ack"
	EventClientInvoke       TraceEventKind = "client_invoke"
	EventProposalAdmitted   TraceEventKind = "proposal_admitted"
	EventPreAdmissionReject TraceEventKind = "pre_admission_reject"
	EventWaiterTerminal     TraceEventKind = "waiter_terminal"
	EventWaiterUnknown      TraceEventKind = "waiter_unknown"
	EventClientDelivered    TraceEventKind = "client_delivered"
	EventNodeCrash          TraceEventKind = "node_crash"
	EventNodeRecover        TraceEventKind = "node_recover"
)

// RSMTraceEvent records one observable causal event across Raft, state machine, waiters, or client delivery.
type RSMTraceEvent struct {
	StepSeq       uint64
	Time          uint64
	NodeID        string
	Incarnation   uint64
	Kind          TraceEventKind
	Term          uint64
	Index         uint64
	EntryKind     wire.EntryKind
	PayloadSHA256 [32]byte
	AttemptID     string
	InvocationSeq uint64
	HasOutcome    bool
	Outcome       ObservedOutcome
	Detail        string
}

type nodeIncKey struct {
	nodeID      string
	incarnation uint64
	index       uint64
}

type attemptKey struct {
	nodeID      string
	incarnation uint64
	attemptID   string
}

type attemptRecord struct {
	commandSHA           [32]byte
	invocationSeq        uint64
	precedingDelivered   uint64
	admitted             bool
	preAdmissionRejected bool
	assignedIndex        uint64
	assignedTerm         uint64
	terminalSelected     bool
	terminalOutcome      ObservedOutcome
	unknownSelected      bool
	delivered            bool
}

// ClusterChecker independently verifies cross-layer Phase 07 RSM safety invariants across
// restarts, partitions, root publication, consumer ack, and waiter/client completion.
type ClusterChecker struct {
	voters          map[string]bool
	limits          model.Limits
	eval            *RefEvaluator
	globalCommitted map[uint64]CommittedEntry
	commitTermByIdx map[uint64]uint64
	maxCommitted    uint64
	leadersByTerm   map[uint64]string
	maxIncarnation  map[string]uint64
	lastNodeState   map[string]NodeRSMState
	nodeSawCommit   map[string]map[uint64]bool
	publishedSet    map[nodeIncKey]bool
	ackedSet        map[nodeIncKey]bool
	attempts        map[attemptKey]*attemptRecord
	maxDeliveredIdx uint64
}

// NewClusterChecker initializes an independent cross-layer RSM trace & state checker for voters.
func NewClusterChecker(voterIDs []string, limits model.Limits) *ClusterChecker {
	voters := make(map[string]bool, len(voterIDs))
	saw := make(map[string]map[uint64]bool, len(voterIDs))
	for _, id := range voterIDs {
		voters[id] = true
		saw[id] = make(map[uint64]bool)
	}
	if limits == (model.Limits{}) {
		limits = model.DefaultLimits()
	}
	return &ClusterChecker{
		voters:          voters,
		limits:          limits,
		eval:            NewRefEvaluator(limits),
		globalCommitted: make(map[uint64]CommittedEntry),
		commitTermByIdx: make(map[uint64]uint64),
		leadersByTerm:   make(map[uint64]string),
		maxIncarnation:  make(map[string]uint64),
		lastNodeState:   make(map[string]NodeRSMState),
		nodeSawCommit:   saw,
		publishedSet:    make(map[nodeIncKey]bool),
		ackedSet:        make(map[nodeIncKey]bool),
		attempts:        make(map[attemptKey]*attemptRecord),
	}
}

// MaxCommitted returns the highest globally committed index proven across all checkpoints.
func (c *ClusterChecker) MaxCommitted() uint64 { return c.maxCommitted }

// Evaluator returns the independent state evaluator rebuilt from committed entries.
func (c *ClusterChecker) Evaluator() *RefEvaluator { return c.eval }

// Check validates one coherent cluster state checkpoint paired with ordered step events.
func (c *ClusterChecker) Check(nodes map[string]NodeRSMState, events []RSMTraceEvent) error {
	if len(nodes) != len(c.voters) {
		return fmt.Errorf("checker: expected %d voters, got %d", len(c.voters), len(nodes))
	}
	for id, st := range nodes {
		if !c.voters[id] {
			return fmt.Errorf("checker: unknown node %q", id)
		}
		if err := c.checkIncarnationAndBounds(id, st); err != nil {
			return err
		}
	}

	// Process ordered causal events first so elections, commits, publications, acks, and waiters match causality.
	for _, ev := range events {
		if err := c.checkEvent(ev, nodes); err != nil {
			return err
		}
	}

	// Verify active leaders' commit claims and completeness.
	for id, st := range nodes {
		if !st.Crashed && st.Role == "LEADER" {
			if err := c.checkLeaderState(id, st, nodes); err != nil {
				return err
			}
		}
	}

	// Re-check node commit bounds, protected entries, and observed state-machine equivalence.
	for id, st := range nodes {
		if err := c.checkNodePost(id, st); err != nil {
			return err
		}
	}
	return nil
}

func (c *ClusterChecker) checkIncarnationAndBounds(id string, st NodeRSMState) error {
	if st.Incarnation < c.maxIncarnation[id] {
		return fmt.Errorf("checker[%s]: incarnation regressed %d < %d (P07-REC-10)", id, st.Incarnation, c.maxIncarnation[id])
	}
	if !st.Crashed {
		c.maxIncarnation[id] = st.Incarnation
		if st.ConsumedIndex > st.PublishedApplied || st.PublishedApplied > st.CommitIndex || st.CommitIndex > st.LastLogIndex {
			return fmt.Errorf("checker[%s]: invariant P07-INV-04 violated consumed=%d published=%d commit=%d lastLog=%d",
				id, st.ConsumedIndex, st.PublishedApplied, st.CommitIndex, st.LastLogIndex)
		}
		if st.PublishedApplied > st.ConsumedIndex+1 {
			return fmt.Errorf("checker[%s]: invariant P07-INV-05 violated published=%d > consumed+1 (%d)",
				id, st.PublishedApplied, st.ConsumedIndex+1)
		}
		if uint64(len(st.Entries)) != st.LastLogIndex {
			return fmt.Errorf("checker[%s]: entries len=%d != LastLogIndex=%d", id, len(st.Entries), st.LastLogIndex)
		}
		if st.LocalReadReady && st.RecoveryTarget > 0 && st.ConsumedIndex < st.RecoveryTarget {
			return fmt.Errorf("checker[%s]: local_read_ready=true before consumed=%d reached recovery_target=%d (P07-REC-10)",
				id, st.ConsumedIndex, st.RecoveryTarget)
		}
	} else {
		if st.CommitIndex != 0 || st.PublishedApplied != 0 || st.ConsumedIndex != 0 || st.Role != "FOLLOWER" {
			return fmt.Errorf("checker[%s]: crashed node retains volatile RSM/Raft state (role=%s commit=%d pub=%d con=%d)",
				id, st.Role, st.CommitIndex, st.PublishedApplied, st.ConsumedIndex)
		}
	}

	// Protect committed entries previously seen by this node from truncation or overwrite.
	for idx := uint64(1); idx <= c.maxCommitted; idx++ {
		committed := c.globalCommitted[idx]
		if c.nodeSawCommit[id][idx] {
			if idx > uint64(len(st.Entries)) || !st.Entries[idx-1].Equal(committed) {
				return fmt.Errorf("checker[%s]: committed entry at index %d modified or lost across restarts (P07-INV-20)", id, idx)
			}
		} else if idx <= uint64(len(st.Entries)) && st.Entries[idx-1].Equal(committed) {
			c.nodeSawCommit[id][idx] = true
		}
	}
	return nil
}

func (c *ClusterChecker) checkEvent(ev RSMTraceEvent, nodes map[string]NodeRSMState) error {
	if ev.Incarnation > 0 {
		if prev := c.maxIncarnation[ev.NodeID]; ev.Incarnation < prev {
			return fmt.Errorf("checker[%s]: stale incarnation %d event (%s at idx=%d) after incarnation %d started (P07-REC-10)",
				ev.NodeID, ev.Incarnation, ev.Kind, ev.Index, prev)
		}
	}

	switch ev.Kind {
	case EventNodeRecover:
		if ev.Incarnation <= c.maxIncarnation[ev.NodeID] && c.maxIncarnation[ev.NodeID] > 0 {
			// NodeRecover bumps or confirms new incarnation.
		}
		if ev.Incarnation > c.maxIncarnation[ev.NodeID] {
			c.maxIncarnation[ev.NodeID] = ev.Incarnation
		}

	case EventLeaderElected:
		if prior, exists := c.leadersByTerm[ev.Term]; exists && prior != ev.NodeID {
			return fmt.Errorf("checker: two leaders elected in term %d: %s and %s", ev.Term, prior, ev.NodeID)
		}
		c.leadersByTerm[ev.Term] = ev.NodeID

	case EventCommitAdvanced:
		ls, ok := nodes[ev.NodeID]
		if !ok || ls.Crashed {
			return fmt.Errorf("checker: EventCommitAdvanced from missing/crashed node %q at index %d", ev.NodeID, ev.Index)
		}
		if ev.Index == 0 {
			return nil
		}
		if ev.Index > uint64(len(ls.Entries)) {
			return fmt.Errorf("checker: EventCommitAdvanced index %d exceeds %s log length %d", ev.Index, ev.NodeID, len(ls.Entries))
		}
		if ls.Role == "LEADER" && ev.Index > c.maxCommitted && ls.Entries[ev.Index-1].Term != ls.CurrentTerm {
			return fmt.Errorf("checker: forbidden earlier-term direct commit at index %d (entry term=%d != current term=%d) (P07-REC-03)",
				ev.Index, ls.Entries[ev.Index-1].Term, ls.CurrentTerm)
		}
		if err := c.recordCommittedUpTo(ev.NodeID, ev.Index, ls, nodes); err != nil {
			return err
		}

	case EventApplyPrepared:
		if ev.Index > c.maxCommitted {
			return fmt.Errorf("checker[%s]: prepared uncommitted entry at index %d > maxCommitted=%d (P07-INV-02)",
				ev.NodeID, ev.Index, c.maxCommitted)
		}
		exp := c.globalCommitted[ev.Index]
		if ev.PayloadSHA256 != ([32]byte{}) && ev.PayloadSHA256 != exp.PayloadSHA256 {
			return fmt.Errorf("checker[%s]: prepare payload mismatch at index %d", ev.NodeID, ev.Index)
		}

	case EventRootPublished:
		if ev.Index == 0 || ev.Index > c.maxCommitted {
			return fmt.Errorf("checker[%s]: root published uncommitted/invalid index %d > maxCommitted=%d (P07-INV-02/P07-REC-02)",
				ev.NodeID, ev.Index, c.maxCommitted)
		}
		exp := c.globalCommitted[ev.Index]
		if ev.EntryKind != 0 && ev.EntryKind != exp.Kind {
			return fmt.Errorf("checker[%s]: root publish kind mismatch at index %d", ev.NodeID, ev.Index)
		}
		if ev.PayloadSHA256 != ([32]byte{}) && ev.PayloadSHA256 != exp.PayloadSHA256 {
			return fmt.Errorf("checker[%s]: conflicting entry digest published at index %d (P07-INT-07)", ev.NodeID, ev.Index)
		}
		key := nodeIncKey{nodeID: ev.NodeID, incarnation: ev.Incarnation, index: ev.Index}
		if c.publishedSet[key] {
			return fmt.Errorf("checker[%s]: duplicate publication of index %d within incarnation %d (P07-INV-03)",
				ev.NodeID, ev.Index, ev.Incarnation)
		}
		c.publishedSet[key] = true
		if err := c.ensureEvalUpTo(ev.Index); err != nil {
			return err
		}
		if ev.HasOutcome {
			ref, ok := c.eval.OutcomeAt(ev.Index)
			if !ok || !ref.HasUserResult {
				return fmt.Errorf("checker[%s]: observed user outcome on non-user entry %d (P07-INV-06)", ev.NodeID, ev.Index)
			}
			if !ref.Outcome.Equal(ev.Outcome) {
				return fmt.Errorf("checker[%s]: wrong outcome at published index %d: got %+v want %+v",
					ev.NodeID, ev.Index, ev.Outcome, ref.Outcome)
			}
		}

	case EventConsumerAck:
		if ev.Index == 0 || ev.Index > c.maxCommitted {
			return fmt.Errorf("checker[%s]: ack of uncommitted/invalid index %d", ev.NodeID, ev.Index)
		}
		key := nodeIncKey{nodeID: ev.NodeID, incarnation: ev.Incarnation, index: ev.Index}
		if !c.publishedSet[key] {
			return fmt.Errorf("checker[%s]: consumer ack at index %d without prior root publication (P07-INV-03)", ev.NodeID, ev.Index)
		}
		c.ackedSet[key] = true

	case EventClientInvoke:
		k := attemptKey{nodeID: ev.NodeID, incarnation: ev.Incarnation, attemptID: ev.AttemptID}
		c.attempts[k] = &attemptRecord{
			commandSHA:         ev.PayloadSHA256,
			invocationSeq:      ev.InvocationSeq,
			precedingDelivered: c.maxDeliveredIdx,
		}

	case EventProposalAdmitted:
		k := attemptKey{nodeID: ev.NodeID, incarnation: ev.Incarnation, attemptID: ev.AttemptID}
		rec := c.attempts[k]
		if rec == nil {
			rec = &attemptRecord{commandSHA: ev.PayloadSHA256, precedingDelivered: c.maxDeliveredIdx}
			c.attempts[k] = rec
		}
		if rec.preAdmissionRejected || rec.unknownSelected || rec.terminalSelected {
			return fmt.Errorf("checker[%s]: proposal admitted after completion on attempt %q (P07-INV-14)", ev.NodeID, ev.AttemptID)
		}
		if rec.commandSHA != ([32]byte{}) && ev.PayloadSHA256 != ([32]byte{}) && rec.commandSHA != ev.PayloadSHA256 {
			return fmt.Errorf("checker[%s]: proposal command hash changed on attempt %q", ev.NodeID, ev.AttemptID)
		}
		rec.admitted = true
		rec.assignedIndex = ev.Index
		rec.assignedTerm = ev.Term
		if ev.PayloadSHA256 != ([32]byte{}) {
			rec.commandSHA = ev.PayloadSHA256
		}

	case EventPreAdmissionReject:
		k := attemptKey{nodeID: ev.NodeID, incarnation: ev.Incarnation, attemptID: ev.AttemptID}
		rec := c.attempts[k]
		if rec != nil && (rec.admitted || rec.terminalSelected || rec.unknownSelected) {
			return fmt.Errorf("checker[%s]: pre-admission rejection emitted after admission on attempt %q (P07-INV-16)",
				ev.NodeID, ev.AttemptID)
		}
		if rec == nil {
			rec = &attemptRecord{}
			c.attempts[k] = rec
		}
		rec.preAdmissionRejected = true

	case EventWaiterUnknown:
		k := attemptKey{nodeID: ev.NodeID, incarnation: ev.Incarnation, attemptID: ev.AttemptID}
		rec := c.attempts[k]
		if rec == nil {
			return fmt.Errorf("checker[%s]: unknown waiter completion without proposal %q", ev.NodeID, ev.AttemptID)
		}
		if rec.terminalSelected {
			return fmt.Errorf("checker[%s]: second completion UNKNOWN after TERMINAL on attempt %q (P07-INV-14)", ev.NodeID, ev.AttemptID)
		}
		rec.unknownSelected = true

	case EventWaiterTerminal:
		k := attemptKey{nodeID: ev.NodeID, incarnation: ev.Incarnation, attemptID: ev.AttemptID}
		rec := c.attempts[k]
		if rec == nil || !rec.admitted {
			return fmt.Errorf("checker[%s]: terminal selection without admitted attempt %q (P07-INV-12/13)", ev.NodeID, ev.AttemptID)
		}
		if rec.unknownSelected || rec.terminalSelected || rec.preAdmissionRejected {
			return fmt.Errorf("checker[%s]: duplicate/conflicting completion on attempt %q (P07-INV-14)", ev.NodeID, ev.AttemptID)
		}
		if ev.Index != rec.assignedIndex || ev.Term != rec.assignedTerm {
			return fmt.Errorf("checker[%s]: waiter attempt %q mismatched assigned (term=%d,idx=%d) vs completed (term=%d,idx=%d) (P07-INV-13/P07-INT-07)",
				ev.NodeID, ev.AttemptID, rec.assignedTerm, rec.assignedIndex, ev.Term, ev.Index)
		}
		if ev.Index == 0 || ev.Index > c.maxCommitted {
			return fmt.Errorf("checker[%s]: terminal selection at uncommitted index %d > maxCommitted=%d (P07-INV-12/P07-INT-07)",
				ev.NodeID, ev.Index, c.maxCommitted)
		}
		committed := c.globalCommitted[ev.Index]
		if committed.Term != rec.assignedTerm || committed.PayloadSHA256 != rec.commandSHA {
			return fmt.Errorf("checker[%s]: mismatched waiter entry on attempt %q at index %d (replaced entry) (P07-INV-13/P07-INT-07)",
				ev.NodeID, ev.AttemptID, ev.Index)
		}
		nodeKey := nodeIncKey{nodeID: ev.NodeID, incarnation: ev.Incarnation, index: ev.Index}
		if !c.publishedSet[nodeKey] {
			return fmt.Errorf("checker[%s]: terminal outcome selected at index %d BEFORE root publication (P07-INV-12/P07-INT-07)",
				ev.NodeID, ev.Index)
		}
		if !c.ackedSet[nodeKey] {
			return fmt.Errorf("checker[%s]: terminal outcome selected at index %d BEFORE consumer acknowledgment (P07-INV-12/P07-INT-07)",
				ev.NodeID, ev.Index)
		}
		if err := c.ensureEvalUpTo(ev.Index); err != nil {
			return err
		}
		ref, ok := c.eval.OutcomeAt(ev.Index)
		if !ok || !ref.HasUserResult {
			return fmt.Errorf("checker[%s]: terminal selection on non-user index %d", ev.NodeID, ev.Index)
		}
		if ev.HasOutcome && !ref.Outcome.Equal(ev.Outcome) {
			return fmt.Errorf("checker[%s]: terminal outcome mismatch at index %d: got %+v want %+v",
				ev.NodeID, ev.Index, ev.Outcome, ref.Outcome)
		}
		if rec.precedingDelivered > 0 && ev.Index <= rec.precedingDelivered {
			return fmt.Errorf("checker[%s]: real-time order violated: invoked after %d committed at %d",
				ev.NodeID, rec.precedingDelivered, ev.Index)
		}
		rec.terminalSelected = true
		rec.terminalOutcome = ev.Outcome

	case EventClientDelivered:
		k := attemptKey{nodeID: ev.NodeID, incarnation: ev.Incarnation, attemptID: ev.AttemptID}
		rec := c.attempts[k]
		if rec == nil || !rec.terminalSelected {
			return fmt.Errorf("checker[%s]: client terminal delivery without prior waiter terminal selection for %q (P07-INV-12)",
				ev.NodeID, ev.AttemptID)
		}
		rec.delivered = true
		if rec.assignedIndex > c.maxDeliveredIdx {
			c.maxDeliveredIdx = rec.assignedIndex
		}
	}
	return nil
}

func (c *ClusterChecker) checkLeaderState(id string, st NodeRSMState, nodes map[string]NodeRSMState) error {
	if prior, ok := c.leadersByTerm[st.CurrentTerm]; ok && prior != id {
		return fmt.Errorf("checker: live leader %s term %d conflicts with elected %s", id, st.CurrentTerm, prior)
	}
	for idx := uint64(1); idx <= c.maxCommitted; idx++ {
		if c.commitTermByIdx[idx] > st.CurrentTerm {
			continue
		}
		if idx > uint64(len(st.Entries)) || !st.Entries[idx-1].Equal(c.globalCommitted[idx]) {
			return fmt.Errorf("checker: leader %s missing globally committed entry %d", id, idx)
		}
	}
	if st.CommitIndex > c.maxCommitted {
		if st.Entries[st.CommitIndex-1].Term != st.CurrentTerm {
			return fmt.Errorf("checker: leader %s CommitIndex %d entry term %d != currentTerm %d (P07-REC-03)",
				id, st.CommitIndex, st.Entries[st.CommitIndex-1].Term, st.CurrentTerm)
		}
		return c.recordCommittedUpTo(id, st.CommitIndex, st, nodes)
	}
	return nil
}

func (c *ClusterChecker) recordCommittedUpTo(leaderID string, commitIdx uint64, ls NodeRSMState, nodes map[string]NodeRSMState) error {
	if commitIdx > uint64(len(ls.Entries)) {
		return fmt.Errorf("checker: commitIdx %d > len(entries) %d on %s", commitIdx, len(ls.Entries), leaderID)
	}
	holders := 0
	for vid, v := range nodes {
		if !c.voters[vid] || uint64(len(v.Entries)) < commitIdx {
			continue
		}
		match := true
		for i := uint64(0); i < commitIdx; i++ {
			if !v.Entries[i].Equal(ls.Entries[i]) {
				match = false
				break
			}
		}
		if match {
			holders++
		}
	}
	if holders < 2 {
		return fmt.Errorf("checker: commit up to %d claimed with only %d durable holders (P07-INT-07)", commitIdx, holders)
	}
	for idx := uint64(1); idx <= commitIdx; idx++ {
		cand := ls.Entries[idx-1]
		if existing, exists := c.globalCommitted[idx]; exists {
			if !existing.Equal(cand) {
				return fmt.Errorf("checker: conflicting commitment across history/restart at index %d (%x vs %x) (P07-INT-07)",
					idx, existing.PayloadSHA256[:8], cand.PayloadSHA256[:8])
			}
		} else {
			c.globalCommitted[idx] = cand
			c.commitTermByIdx[idx] = ls.CurrentTerm
		}
		c.nodeSawCommit[leaderID][idx] = true
	}
	if commitIdx > c.maxCommitted {
		c.maxCommitted = commitIdx
	}
	return c.ensureEvalUpTo(c.maxCommitted)
}

func (c *ClusterChecker) checkNodePost(id string, st NodeRSMState) error {
	if st.Crashed {
		return nil
	}
	prev, hasPrev := c.lastNodeState[id]
	if hasPrev && !prev.Crashed && prev.Incarnation == st.Incarnation {
		if st.CommitIndex < prev.CommitIndex || st.ConsumedIndex < prev.ConsumedIndex || st.PublishedApplied < prev.PublishedApplied {
			return fmt.Errorf("checker[%s]: monotonic progress regression within incarnation %d", id, st.Incarnation)
		}
	}
	c.lastNodeState[id] = st

	if st.CommitIndex > c.maxCommitted || st.PublishedApplied > c.maxCommitted {
		return fmt.Errorf("checker[%s]: commit=%d or published=%d exceeds global maxCommitted=%d (P07-REC-02)",
			id, st.CommitIndex, st.PublishedApplied, c.maxCommitted)
	}
	for idx := uint64(1); idx <= st.CommitIndex; idx++ {
		if idx > uint64(len(st.Entries)) || !st.Entries[idx-1].Equal(c.globalCommitted[idx]) {
			return fmt.Errorf("checker[%s]: committed index %d mismatches global committed history", id, idx)
		}
		c.nodeSawCommit[id][idx] = true
	}

	if err := c.ensureEvalUpTo(st.PublishedApplied); err != nil {
		return err
	}
	if st.Observed != nil {
		if err := c.compareNodeObserved(id, st.PublishedApplied, st.Observed); err != nil {
			return err
		}
	}
	return nil
}

func (c *ClusterChecker) ensureEvalUpTo(target uint64) error {
	for c.eval.Version() < target {
		next := c.eval.Version() + 1
		e, ok := c.globalCommitted[next]
		if !ok {
			return fmt.Errorf("checker: missing committed entry at index %d during oracle reconstruction", next)
		}
		if _, err := c.eval.ApplyEntry(e.Index, e.Term, e.Kind, e.Payload); err != nil {
			return err
		}
	}
	return nil
}

func (c *ClusterChecker) compareNodeObserved(id string, b uint64, obs *NodeObservedView) error {
	if obs.HasDiagDigest {
		wantDiag, err := c.eval.DiagDigestAt(b)
		if err != nil {
			return err
		}
		if obs.DiagDigest != wantDiag {
			return fmt.Errorf("checker[%s]: diag VDB-DIAG-01 mismatch at boundary %d: got %s want %s (P07-INV-11/P07-INT-07)",
				id, b, hex.EncodeToString(obs.DiagDigest[:8]), hex.EncodeToString(wantDiag[:8]))
		}
	}
	if obs.HasHistoryDigest {
		wantHist, err := c.eval.HistoryDigestAt(b)
		if err != nil {
			return err
		}
		if obs.HistoryDigest != wantHist {
			return fmt.Errorf("checker[%s]: history VDB-HISTORY-01 mismatch at boundary %d: got %s want %s (P07-INV-11/P07-INT-07)",
				id, b, hex.EncodeToString(obs.HistoryDigest[:8]), hex.EncodeToString(wantHist[:8]))
		}
	}
	for key, gotKV := range obs.Lookups {
		wantKV, err := c.eval.LookupAt(b, []byte(key))
		if err != nil {
			return err
		}
		if gotKV.Status != wantKV.Status ||
			gotKV.Found != wantKV.Found ||
			!bytes.Equal(gotKV.Value, wantKV.Value) ||
			gotKV.MutationIndex != wantKV.MutationIndex ||
			gotKV.Deleted != wantKV.Deleted ||
			gotKV.TombstoneVersion != wantKV.TombstoneVersion {
			return fmt.Errorf("checker[%s]: state mismatch for key %q at boundary %d: got=%+v want=%+v (P07-INT-07)",
				id, key, b, gotKV, wantKV)
		}
	}
	if obs.HasLastOutcome && b > 0 {
		ref, ok := c.eval.OutcomeAt(b)
		if !ok || !ref.HasUserResult || !ref.Outcome.Equal(obs.LastOutcome) {
			return fmt.Errorf("checker[%s]: last applied outcome mismatch at boundary %d: got=%+v want=%+v",
				id, b, obs.LastOutcome, ref.Outcome)
		}
	}
	return nil
}
