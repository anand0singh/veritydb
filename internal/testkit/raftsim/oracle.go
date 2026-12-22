// Package raftsim implements VerityDB's Phase 06 deterministic three-voter Raft
// cluster simulator, independent safety/progress oracle, and Section 9.3
// earlier-term counterexample driver.
package raftsim

import (
	"bytes"
	"crypto/sha256"
	"fmt"

	"veritydb/internal/config"
	"veritydb/internal/raft"
	"veritydb/internal/transport/wire"
)

// SnapshotEntry captures one immutable durable entry read from a simulated node's store.
type SnapshotEntry struct {
	Index   uint64         `json:"index"`
	Term    uint64         `json:"term"`
	Kind    wire.EntryKind `json:"kind"`
	Payload []byte         `json:"-"`
	SHA256  [32]byte       `json:"sha256"`
}

func snapshotEntryFromWire(e wire.LogEntry) SnapshotEntry {
	return SnapshotEntry{
		Index:   e.Index,
		Term:    e.Term,
		Kind:    e.Kind,
		Payload: bytes.Clone(e.Payload),
		SHA256:  sha256.Sum256(e.Payload),
	}
}

func (e SnapshotEntry) Equal(other SnapshotEntry) bool {
	return e.Index == other.Index &&
		e.Term == other.Term &&
		e.Kind == other.Kind &&
		e.SHA256 == other.SHA256 &&
		bytes.Equal(e.Payload, other.Payload)
}

// NodeSnapshot captures one node's independent durable and volatile state at a checkpoint.
type NodeSnapshot struct {
	NodeID         string          `json:"node_id"`
	Incarnation    uint64          `json:"incarnation"`
	Crashed        bool            `json:"crashed,omitempty"`
	Healthy        bool            `json:"healthy"`
	Role           raft.Role       `json:"role"`
	CurrentTerm    uint64          `json:"current_term"`
	VotePresent    bool            `json:"vote_present"`
	VotedFor       string          `json:"voted_for,omitempty"`
	BaseIndex      uint64          `json:"base_index"`
	LastLogIndex   uint64          `json:"last_log_index"`
	LastLogTerm    uint64          `json:"last_log_term"`
	Entries        []SnapshotEntry `json:"entries,omitempty"`
	CommitIndex    uint64          `json:"commit_index"`
	ConsumedIndex  uint64          `json:"consumed_index"`
	ConsumerFailed bool            `json:"consumer_failed,omitempty"`
	LeaderGen      uint64          `json:"leader_gen"`
	TranscriptDig  string          `json:"transcript_digest,omitempty"`
}

// TraceEvent records an observable transition or scripted action in causal order.
type TraceEvent struct {
	StepSeq     uint64             `json:"step_seq"`
	Time        uint64             `json:"time"`
	NodeID      string             `json:"node_id"`
	Incarnation uint64             `json:"incarnation"`
	Action      string             `json:"action"`
	Term        uint64             `json:"term,omitempty"`
	Index       uint64             `json:"index,omitempty"`
	Peer        string             `json:"peer,omitempty"`
	Votes       []string           `json:"votes,omitempty"`
	DiagKind    raft.DiagEventKind `json:"diag_kind,omitempty"`
	Detail      string             `json:"detail,omitempty"`
}

// ClusterCheckpoint pairs step metadata with exact independent node snapshots.
type ClusterCheckpoint struct {
	StepSeq uint64                  `json:"step_seq"`
	Time    uint64                  `json:"time"`
	Label   string                  `json:"label,omitempty"`
	Nodes   map[string]NodeSnapshot `json:"nodes"`
}

// RaftOracle independently verifies Phase 06 Raft protocol, storage, election, log-matching,
// leader-completeness, current-term commitment, and consumer-order invariants without calling
// production quorum or conflict-planning helpers.
type RaftOracle struct {
	voters          map[string]bool
	lastDiskTerm    map[string]uint64
	voted           map[string]map[uint64]string
	leadersByTerm   map[uint64]string
	globalCommitted map[uint64]SnapshotEntry
	commitTermByIdx map[uint64]uint64 // Committing leader's CurrentTerm (used to distinguish stale partitioned old leaders).
	maxCommitted    uint64

	lastIncarnation map[string]uint64
	lastCommit      map[string]uint64
	lastConsumed    map[string]uint64
	nodeSawCommit   map[string]map[uint64]bool
	transcriptByIdx map[uint64]string
}

// NewRaftOracle initializes an independent protocol invariant checker for the configured 3 voters.
func NewRaftOracle(cfg config.ClusterConfig) *RaftOracle {
	v := make(map[string]bool, config.ExpectedVoterCount)
	lastT := make(map[string]uint64, config.ExpectedVoterCount)
	voted := make(map[string]map[uint64]string, config.ExpectedVoterCount)
	saw := make(map[string]map[uint64]bool, config.ExpectedVoterCount)
	for _, m := range cfg.Members {
		v[m.NodeID] = true
		lastT[m.NodeID] = 0
		voted[m.NodeID] = make(map[uint64]string)
		saw[m.NodeID] = make(map[uint64]bool)
	}
	return &RaftOracle{
		voters:          v,
		lastDiskTerm:    lastT,
		voted:           voted,
		leadersByTerm:   make(map[uint64]string),
		globalCommitted: make(map[uint64]SnapshotEntry),
		commitTermByIdx: make(map[uint64]uint64),
		lastIncarnation: make(map[string]uint64),
		lastCommit:      make(map[string]uint64),
		lastConsumed:    make(map[string]uint64),
		nodeSawCommit:   saw,
		transcriptByIdx: make(map[uint64]string),
	}
}

func (o *RaftOracle) MaxCommitted() uint64 { return o.maxCommitted }

func (o *RaftOracle) GlobalCommittedCopy() []SnapshotEntry {
	out := make([]SnapshotEntry, 0, o.maxCommitted)
	for i := uint64(1); i <= o.maxCommitted; i++ {
		out = append(out, o.globalCommitted[i])
	}
	return out
}

// VerifyCheckpoint validates one checkpoint and its newly emitted step events against P06-INV-01..24.
func (o *RaftOracle) VerifyCheckpoint(cp ClusterCheckpoint, stepEvents []TraceEvent) error {
	if len(cp.Nodes) != len(o.voters) {
		return fmt.Errorf("oracle: expected %d voters, got %d", len(o.voters), len(cp.Nodes))
	}
	for id, snap := range cp.Nodes {
		if !o.voters[id] {
			return fmt.Errorf("oracle: unknown voter %q in checkpoint", id)
		}
		if err := o.checkNodeStructure(id, snap); err != nil {
			return err
		}
	}
	if err := o.checkLogMatchingAcrossPeers(cp.Nodes); err != nil {
		return err
	}

	// Process step events first so vote grants and historical elections are recorded cleanly.
	for _, ev := range stepEvents {
		if err := o.verifyEvent(ev, cp.Nodes); err != nil {
			return err
		}
	}

	// Verify leader completeness and leader commitment claims before follower commit bounds.
	for id, snap := range cp.Nodes {
		if snap.Role == raft.RoleLeader {
			if err := o.verifyLeaderState(id, snap, cp.Nodes); err != nil {
				return err
			}
		}
	}

	// Verify per-node commit bounds, protected non-overwrite, and ordered consumer progress.
	for id, snap := range cp.Nodes {
		if err := o.verifyNodeCommitAndConsumer(id, snap); err != nil {
			return err
		}
	}
	return nil
}

func (o *RaftOracle) checkNodeStructure(id string, snap NodeSnapshot) error {
	if snap.BaseIndex != 0 {
		return fmt.Errorf("oracle[%s]: unexpected nonzero base index %d in Phase 06", id, snap.BaseIndex)
	}
	if snap.CurrentTerm < o.lastDiskTerm[id] {
		return fmt.Errorf("oracle[%s]: persistent term regression %d < %d (P06-INV-02)", id, snap.CurrentTerm, o.lastDiskTerm[id])
	}
	o.lastDiskTerm[id] = snap.CurrentTerm

	if snap.VotePresent {
		if snap.CurrentTerm == 0 || !o.voters[snap.VotedFor] {
			return fmt.Errorf("oracle[%s]: invalid vote state term=%d votedFor=%q", id, snap.CurrentTerm, snap.VotedFor)
		}
		if prev, exists := o.voted[id][snap.CurrentTerm]; exists && prev != snap.VotedFor {
			return fmt.Errorf("oracle[%s]: double vote in term %d: previously %q now %q (P06-INV-03)", id, snap.CurrentTerm, prev, snap.VotedFor)
		}
		o.voted[id][snap.CurrentTerm] = snap.VotedFor
	}

	var prevTerm uint64
	for i, e := range snap.Entries {
		wantIdx := uint64(i + 1)
		if e.Index != wantIdx || e.Term == 0 || e.Term < prevTerm || e.Term > snap.CurrentTerm {
			return fmt.Errorf("oracle[%s]: invalid log entry #%d: index=%d term=%d prevTerm=%d curTerm=%d (P06-INV-08)",
				id, i, e.Index, e.Term, prevTerm, snap.CurrentTerm)
		}
		prevTerm = e.Term
	}
	if snap.ConsumedIndex > snap.CommitIndex || snap.CommitIndex > uint64(len(snap.Entries)) {
		return fmt.Errorf("oracle[%s]: index ordering violation consumed=%d commit=%d logLen=%d (P06-INV-18)",
			id, snap.ConsumedIndex, snap.CommitIndex, len(snap.Entries))
	}
	// Protect globally committed entries once present on this node.
	for idx := uint64(1); idx <= o.maxCommitted; idx++ {
		if o.nodeSawCommit[id][idx] {
			if idx > uint64(len(snap.Entries)) || !snap.Entries[idx-1].Equal(o.globalCommitted[idx]) {
				return fmt.Errorf("oracle[%s]: globally committed entry at index %d overwritten or truncated (P06-INV-11/17)", id, idx)
			}
		} else if idx <= uint64(len(snap.Entries)) && snap.Entries[idx-1].Equal(o.globalCommitted[idx]) {
			o.nodeSawCommit[id][idx] = true
		}
	}
	return nil
}

func (o *RaftOracle) checkLogMatchingAcrossPeers(nodes map[string]NodeSnapshot) error {
	ids := make([]string, 0, len(nodes))
	for id := range nodes {
		ids = append(ids, id)
	}
	for i := 0; i < len(ids); i++ {
		for j := i + 1; j < len(ids); j++ {
			a, b := nodes[ids[i]], nodes[ids[j]]
			n := len(a.Entries)
			if len(b.Entries) < n {
				n = len(b.Entries)
			}
			for k := n - 1; k >= 0; k-- {
				if a.Entries[k].Term == b.Entries[k].Term {
					// Raft Log Matching Property: matching (Index, Term) implies entire prefix 1..k+1 identical.
					for p := 0; p <= k; p++ {
						if !a.Entries[p].Equal(b.Entries[p]) {
							return fmt.Errorf("oracle: log matching violation between %s and %s at index %d (matched at %d, term=%d) (P06-INV-09)",
								ids[i], ids[j], p+1, k+1, a.Entries[k].Term)
						}
					}
					break
				}
			}
		}
	}
	return nil
}

func (o *RaftOracle) verifyEvent(ev TraceEvent, nodes map[string]NodeSnapshot) error {
	switch ev.DiagKind {
	case raft.DiagVoteGranted:
		if ev.Term == 0 || !o.voters[ev.NodeID] || !o.voters[ev.Peer] {
			return fmt.Errorf("oracle: invalid vote_granted metadata %+v", ev)
		}
		if prev, exists := o.voted[ev.NodeID][ev.Term]; exists && prev != ev.Peer {
			return fmt.Errorf("oracle: vote_granted contradicts earlier vote in term %d by %s: %q vs %q (P06-INV-03)",
				ev.Term, ev.NodeID, prev, ev.Peer)
		}
		o.voted[ev.NodeID][ev.Term] = ev.Peer

	case raft.DiagLeaderElected:
		if ev.Term == 0 || !o.voters[ev.NodeID] {
			return fmt.Errorf("oracle: invalid leader_elected metadata %+v", ev)
		}
		if prior, exists := o.leadersByTerm[ev.Term]; exists && prior != ev.NodeID {
			return fmt.Errorf("oracle: two leaders in term %d: %q and %q (P06-INV-04)", ev.Term, prior, ev.NodeID)
		}
		// Independently count distinct durable votes recorded for this leader in this term.
		grants := 0
		for voter := range o.voters {
			if o.voted[voter][ev.Term] == ev.NodeID {
				grants++
			}
		}
		if grants < 2 {
			return fmt.Errorf("oracle: leader %s in term %d lacks 2 distinct recorded grants (got %d) (P06-INV-01/04)",
				ev.NodeID, ev.Term, grants)
		}
		o.leadersByTerm[ev.Term] = ev.NodeID
		// Verify leader's durable log contains every globally committed entry (Leader Completeness).
		ls, ok := nodes[ev.NodeID]
		if !ok {
			return fmt.Errorf("oracle: missing leader snapshot %s", ev.NodeID)
		}
		for idx := uint64(1); idx <= o.maxCommitted; idx++ {
			if idx > uint64(len(ls.Entries)) || !ls.Entries[idx-1].Equal(o.globalCommitted[idx]) {
				return fmt.Errorf("oracle: newly elected leader %s in term %d missing global commit at index %d (P06-INV-17)",
					ev.NodeID, ev.Term, idx)
			}
		}
		if ev.Index == 0 || ev.Index > uint64(len(ls.Entries)) ||
			ls.Entries[ev.Index-1].Kind != wire.EntryKindNoop || ls.Entries[ev.Index-1].Term != ev.Term {
			return fmt.Errorf("oracle: leader %s missing mandatory term-%d no-op at index %d (P06-INV-20)",
				ev.NodeID, ev.Term, ev.Index)
		}

	case raft.DiagCommitAdvanced:
		if ev.Detail == "leader_quorum" {
			ls, ok := nodes[ev.NodeID]
			if !ok {
				return fmt.Errorf("oracle: missing snapshot for commit event node %s", ev.NodeID)
			}
			// Independently verify current-term rule & durable majority at ev.Index (even before leader steps down or appends further)!
			if ev.Index == 0 || ev.Index > uint64(len(ls.Entries)) {
				return fmt.Errorf("oracle: leader %s commit event index %d out of log bounds (%d)", ev.NodeID, ev.Index, len(ls.Entries))
			}
			if ls.Entries[ev.Index-1].Term != ev.Term {
				return fmt.Errorf("oracle: leader %s committed index %d from old term %d in term %d (P06-INV-15 violated!)",
					ev.NodeID, ev.Index, ls.Entries[ev.Index-1].Term, ev.Term)
			}
			if err := o.recordGlobalCommitFromLeader(ev.NodeID, ev.Index, ls, nodes); err != nil {
				return err
			}
		}
	}
	return nil
}

func (o *RaftOracle) verifyLeaderState(id string, snap NodeSnapshot, nodes map[string]NodeSnapshot) error {
	if prior, exists := o.leadersByTerm[snap.CurrentTerm]; exists && prior != id {
		return fmt.Errorf("oracle: live leader %s conflicts with historical leader %s in term %d (P06-INV-04)", id, prior, snap.CurrentTerm)
	}
	if _, exists := o.leadersByTerm[snap.CurrentTerm]; !exists {
		return fmt.Errorf("oracle: node %s holds role LEADER in term %d without recorded election event (P06-INV-04)", id, snap.CurrentTerm)
	}
	for idx := uint64(1); idx <= o.maxCommitted; idx++ {
		if o.commitTermByIdx[idx] > snap.CurrentTerm {
			// Partitioned stale leader from an earlier term has not stepped down yet;
			// it will step down on contact and cannot overwrite anything in higher terms.
			continue
		}
		if idx > uint64(len(snap.Entries)) || !snap.Entries[idx-1].Equal(o.globalCommitted[idx]) {
			return fmt.Errorf("oracle: active leader %s (term=%d) missing global commit %d (committed_in_term=%d) (P06-INV-17)",
				id, snap.CurrentTerm, idx, o.commitTermByIdx[idx])
		}
	}
	if snap.CommitIndex > o.maxCommitted {
		if snap.Entries[snap.CommitIndex-1].Term != snap.CurrentTerm {
			return fmt.Errorf("oracle: leader %s CommitIndex=%d has entry term %d != currentTerm %d (P06-INV-15)",
				id, snap.CommitIndex, snap.Entries[snap.CommitIndex-1].Term, snap.CurrentTerm)
		}
		if err := o.recordGlobalCommitFromLeader(id, snap.CommitIndex, snap, nodes); err != nil {
			return err
		}
	}
	return nil
}

func (o *RaftOracle) recordGlobalCommitFromLeader(leaderID string, commitIdx uint64, ls NodeSnapshot, nodes map[string]NodeSnapshot) error {
	if commitIdx > uint64(len(ls.Entries)) {
		return fmt.Errorf("oracle: leader %s commitIdx %d > len(Entries) %d", leaderID, commitIdx, len(ls.Entries))
	}
	// Count distinct voters storing identical prefix 1..commitIdx (or having seen matching prefix cleanly).
	durableHolders := 0
	for voterID, vSnap := range nodes {
		if !o.voters[voterID] || uint64(len(vSnap.Entries)) < commitIdx {
			continue
		}
		match := true
		for i := uint64(0); i < commitIdx; i++ {
			if !vSnap.Entries[i].Equal(ls.Entries[i]) {
				match = false
				break
			}
		}
		if match {
			durableHolders++
		}
	}
	if durableHolders < 2 {
		return fmt.Errorf("oracle: leader %s advanced commit to %d with only %d durable holders (P06-INV-01/15)",
			leaderID, commitIdx, durableHolders)
	}
	for idx := uint64(1); idx <= commitIdx; idx++ {
		cand := ls.Entries[idx-1]
		if existing, exists := o.globalCommitted[idx]; exists {
			if !existing.Equal(cand) {
				return fmt.Errorf("oracle: conflicting commitment at index %d (P06-INV-17)", idx)
			}
		} else {
			o.globalCommitted[idx] = cand
			o.commitTermByIdx[idx] = ls.CurrentTerm
		}
		o.nodeSawCommit[leaderID][idx] = true
	}
	if commitIdx > o.maxCommitted {
		o.maxCommitted = commitIdx
	}
	return nil
}

func (o *RaftOracle) verifyNodeCommitAndConsumer(id string, snap NodeSnapshot) error {
	if snap.Crashed {
		if snap.CommitIndex != 0 || snap.ConsumedIndex != 0 || snap.Role != raft.RoleFollower {
			return fmt.Errorf("oracle[%s]: crashed node snapshot cannot hold volatile state (role=%s commit=%d consumed=%d)",
				id, snap.Role, snap.CommitIndex, snap.ConsumedIndex)
		}
		return nil
	}
	prevInc := o.lastIncarnation[id]
	if snap.Incarnation == prevInc {
		if snap.CommitIndex < o.lastCommit[id] {
			return fmt.Errorf("oracle[%s]: commit regressed within incarnation %d: %d < %d (P06-INV-16)",
				id, snap.Incarnation, snap.CommitIndex, o.lastCommit[id])
		}
		if snap.ConsumedIndex < o.lastConsumed[id] {
			return fmt.Errorf("oracle[%s]: consumed regressed within incarnation %d: %d < %d (P06-INV-18)",
				id, snap.Incarnation, snap.ConsumedIndex, o.lastConsumed[id])
		}
		if snap.ConsumedIndex > o.lastConsumed[id]+1 {
			// A step may drain queued records if driver drains multiple in 1 step, wait: record stepwise checks or exact boundary!
		}
	} else {
		// Fresh incarnation cannot blindly retain/assume stale commit or consumed past globalCommitted cleanly.
		o.lastIncarnation[id] = snap.Incarnation
	}
	o.lastCommit[id] = snap.CommitIndex
	o.lastConsumed[id] = snap.ConsumedIndex

	if snap.CommitIndex > o.maxCommitted {
		return fmt.Errorf("oracle[%s]: node commitIndex=%d exceeds oracle maxCommitted=%d (uncommitted commit!)",
			id, snap.CommitIndex, o.maxCommitted)
	}
	for idx := uint64(1); idx <= snap.CommitIndex; idx++ {
		if idx > uint64(len(snap.Entries)) || !snap.Entries[idx-1].Equal(o.globalCommitted[idx]) {
			return fmt.Errorf("oracle[%s]: committed entry at index %d mismatches global committed prefix", id, idx)
		}
		o.nodeSawCommit[id][idx] = true
	}
	if snap.ConsumedIndex > 0 && snap.TranscriptDig != "" {
		if prevDig, ok := o.transcriptByIdx[snap.ConsumedIndex]; ok {
			if prevDig != snap.TranscriptDig {
				return fmt.Errorf("oracle[%s]: transcript digest mismatch at consumed=%d (%s vs %s)",
					id, snap.ConsumedIndex, snap.TranscriptDig, prevDig)
			}
		} else {
			o.transcriptByIdx[snap.ConsumedIndex] = snap.TranscriptDig
		}
	}
	return nil
}
