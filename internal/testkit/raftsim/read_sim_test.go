package raftsim

import (
	"path/filepath"
	"testing"

	"veritydb/internal/config"
	"veritydb/internal/raft"
	"veritydb/internal/raftstore"
	"veritydb/internal/transport/wire"
)

type detBarrierStore struct {
	hs      raftstore.HardState
	entries []wire.LogEntry
}

func (s *detBarrierStore) HardState() raftstore.HardState { return s.hs }
func (s *detBarrierStore) BasePos() raftstore.LogPos      { return raftstore.LogPos{} }
func (s *detBarrierStore) LastPos() raftstore.LogPos {
	if len(s.entries) == 0 {
		return raftstore.LogPos{}
	}
	last := s.entries[len(s.entries)-1]
	return raftstore.LogPos{Index: last.Index, Term: last.Term}
}
func (s *detBarrierStore) TermAt(index uint64) (uint64, bool) {
	if index == 0 {
		return 0, true
	}
	if int(index) > len(s.entries) {
		return 0, false
	}
	return s.entries[index-1].Term, true
}
func (s *detBarrierStore) FirstIndexOfTerm(term uint64) (uint64, bool) {
	for _, e := range s.entries {
		if e.Term == term {
			return e.Index, true
		}
	}
	return 0, false
}
func (s *detBarrierStore) LastIndexOfTerm(term uint64) (uint64, bool) {
	for i := len(s.entries) - 1; i >= 0; i-- {
		if s.entries[i].Term == term {
			return s.entries[i].Index, true
		}
	}
	return 0, false
}
func (s *detBarrierStore) EntryAt(index uint64) (wire.LogEntry, bool) {
	if index == 0 || int(index) > len(s.entries) {
		return wire.LogEntry{}, false
	}
	return s.entries[index-1], true
}
func (s *detBarrierStore) SliceFrom(start uint64, maxCount, _ int) ([]wire.LogEntry, error) {
	if start == 0 || int(start) > len(s.entries) {
		return nil, nil
	}
	end := int(start) - 1 + maxCount
	if end > len(s.entries) {
		end = len(s.entries)
	}
	out := make([]wire.LogEntry, 0, end-(int(start)-1))
	for _, e := range s.entries[start-1 : end] {
		out = append(out, wire.LogEntry{Index: e.Index, Term: e.Term, Kind: e.Kind, Payload: append([]byte(nil), e.Payload...)})
	}
	return out, nil
}
func (s *detBarrierStore) PlanAppendReconciliation(commitIndex, _, prevIdx, prevTerm uint64, incoming []wire.LogEntry) (raftstore.ReconcilePlan, error) {
	pt, ok := s.TermAt(prevIdx)
	if !ok || pt != prevTerm {
		return raftstore.ReconcilePlan{Action: raftstore.ReconcileRejectMissingSuffix, ConflictIndex: prevIdx}, nil
	}
	for i, e := range incoming {
		curT, exists := s.TermAt(e.Index)
		if exists && curT != e.Term {
			if e.Index <= commitIndex {
				return raftstore.ReconcilePlan{Action: raftstore.ReconcileFailProtectedCommit, Reason: "conflict below commit"}, nil
			}
			return raftstore.ReconcilePlan{Action: raftstore.ReconcileReplaceSuffix, ConflictIndex: e.Index, MutateEntries: incoming[i:], VerifiedMatch: incoming[len(incoming)-1].Index}, nil
		}
		if !exists {
			return raftstore.ReconcilePlan{Action: raftstore.ReconcileAppendSuffix, MutateEntries: incoming[i:], VerifiedMatch: incoming[len(incoming)-1].Index}, nil
		}
	}
	end := prevIdx + uint64(len(incoming))
	return raftstore.ReconcilePlan{Action: raftstore.ReconcileNoMutation, VerifiedMatch: end}, nil
}
func (s *detBarrierStore) UpdateHardState(term uint64, votedFor string) error {
	s.hs = raftstore.HardState{CurrentTerm: term, VotedFor: votedFor, VotePresent: votedFor != ""}
	return nil
}
func (s *detBarrierStore) AppendEntries(entries []wire.LogEntry) error {
	for _, e := range entries {
		s.entries = append(s.entries, wire.LogEntry{Index: e.Index, Term: e.Term, Kind: e.Kind, Payload: append([]byte(nil), e.Payload...)})
	}
	return nil
}
func (s *detBarrierStore) ReplaceSuffix(conflictIndex uint64, entries []wire.LogEntry) error {
	s.entries = s.entries[:conflictIndex-1]
	return s.AppendEntries(entries)
}
func (s *detBarrierStore) Healthy() error { return nil }

// TestP09REC08And09_DeterministicBarrierReplacementAndReplay exercises:
// - Minority-only uncommitted barrier at index 2 term 1 overwritten by successor term 2
// - Delayed AppendEntries response from old leader generation ignored cleanly
// - Deterministic replay of exact same schedule produces identical decisions and barrier indexes.
func TestP09REC08And09_DeterministicBarrierReplacementAndReplay(t *testing.T) {
	run := func(seed uint64) (uint64, bool, uint64) {
		cfg, err := config.LoadFile(filepath.Join("..", "..", "..", "configs", "cluster.local.example.json"))
		if err != nil {
			t.Fatal(err)
		}
		mk := func(id string, inc uint64) (*raft.Engine, *detBarrierStore) {
			st := &detBarrierStore{}
			e, _, err := raft.NewEngine(1, raft.EngineConfig{
				Cluster: cfg, LocalNodeID: id, Incarnation: inc, RandSeed: seed,
				ElectionMinTicks: 150, ElectionMaxTicks: 300, HeartbeatTicks: 50, RetryTicks: 25,
				MaxPendingWaiters: 16, MaxPendingBarriers: 8,
				ConsumerAttached: true, ConsumerMode: "replicated-rsm",
				ResolveWaitersOnApply: true, RequireLeaderNoopApplied: true,
			}, st)
			if err != nil {
				t.Fatal(err)
			}
			return e, st
		}

		n1, s1 := mk("node-1", 1)
		n2, s2 := mk("node-2", 2)
		n3, _ := mk("node-3", 3)

		// Elect node-1 in term 1 with node-2.
		e1 := n1.Tick(350)
		var v12 raft.OutboundRPC
		for _, r := range e1.SendRPCs {
			if r.TargetPeer == "node-2" && r.Method == wire.MethodRequestVote {
				v12 = r
			}
		}
		if v12.AttemptID == 0 {
			t.Fatal("expected RequestVote RPC from node-1 to node-2")
		}
		vr2, _, _ := n2.HandleRequestVote(351, "node-1", *v12.Payload.VoteReq)
		lEff := n1.HandleVoteResponse(352, "node-2", v12.Caller, *v12.Payload.VoteReq, vr2, nil)
		// Commit & apply term-1 leadership noop on node-1 and node-2.
		var a12 raft.OutboundRPC
		for _, r := range lEff.SendRPCs {
			if r.TargetPeer == "node-2" && r.Method == wire.MethodAppendEntries {
				a12 = r
			}
		}
		if a12.AttemptID == 0 {
			t.Fatal("expected AppendEntries RPC from node-1 to node-2")
		}
		ar2, _, _ := n2.HandleAppendEntries(353, "node-1", *a12.Payload.AppendReq)
		cmtHintEff := n1.HandleAppendResponse(354, "node-2", a12.AttemptID, a12.Caller, *a12.Payload.AppendReq, ar2, nil)
		for _, r := range cmtHintEff.SendRPCs {
			if r.TargetPeer == "node-2" && r.Method == wire.MethodAppendEntries {
				ar2h, _, _ := n2.HandleAppendEntries(354, "node-1", *r.Payload.AppendReq)
				n1.HandleAppendResponse(354, "node-2", r.AttemptID, r.Caller, *r.Payload.AppendReq, ar2h, nil)
			}
		}
		rec1, _ := n1.PopNextCommitRecord()
		_, _ = n1.AckCommit(355, rec1.Incarnation, rec1.Index, rec1.Term, rec1.PayloadSHA256, nil)

		// Partition node-1 away. Admit minority-only barrier on node-1 at index 2 term 1.
		tokOld, _, att, oldEff, err := n1.ProposeReadBarrier(360, 0)
		if err != nil || !att || tokOld.Index != 2 || tokOld.Term != 1 {
			t.Fatalf("unexpected old barrier: %+v att=%v err=%v", tokOld, att, err)
		}
		var delayedOldRPC raft.OutboundRPC
		for _, r := range oldEff.SendRPCs {
			if r.TargetPeer == "node-2" && r.Method == wire.MethodAppendEntries {
				delayedOldRPC = r
			}
		}

		// node-2 & node-3 elect node-2 in term 2 and append term-2 leadership noop at index 2!
		e2 := n2.Tick(900)
		var v23 raft.OutboundRPC
		for _, r := range e2.SendRPCs {
			if r.TargetPeer == "node-3" && r.Method == wire.MethodRequestVote {
				v23 = r
			}
		}
		if v23.AttemptID == 0 {
			t.Fatal("expected RequestVote RPC from node-2 to node-3")
		}
		vr3, _, _ := n3.HandleRequestVote(901, "node-2", *v23.Payload.VoteReq)
		l2Eff := n2.HandleVoteResponse(902, "node-3", v23.Caller, *v23.Payload.VoteReq, vr3, nil)
		if n2.Status(902).Role != raft.RoleLeader || n2.Status(902).CurrentTerm != 2 {
			t.Fatalf("expected node-2 leader term 2, got %+v", n2.Status(902))
		}
		// Index 2 on node-2 MUST have term 2 (same index, different term than node-1's uncommitted barrier!).
		if t2, ok := s2.TermAt(2); !ok || t2 != 2 {
			t.Fatalf("expected node-2 index 2 term 2, got %d ok=%v", t2, ok)
		}

		// Deliver delayed RPC reply to node-1 with higher term 2 -> cancels old barrier waiter!
		cancelEff := n1.HandleAppendResponse(910, "node-2", delayedOldRPC.AttemptID, delayedOldRPC.Caller,
			*delayedOldRPC.Payload.AppendReq, wire.AppendEntriesResponse{Term: 2, Success: false}, nil)
		oldAuth := false
		if len(cancelEff.ResolvedBarriers) != 1 {
			t.Fatalf("expected old barrier canceled on term 2 reply, got %+v", cancelEff.ResolvedBarriers)
		}
		oldAuth = cancelEff.ResolvedBarriers[0].Result.Authorized

		// Reconcile node-1's suffix with node-2's term-2 leadership noop at index 2.
		var a21 raft.OutboundRPC
		for _, r := range l2Eff.SendRPCs {
			if r.TargetPeer == "node-1" && r.Method == wire.MethodAppendEntries {
				a21 = r
			}
		}
		if _, _, err := n1.HandleAppendEntries(915, "node-2", *a21.Payload.AppendReq); err != nil {
			t.Fatalf("reconcile node-1 failed: %v", err)
		}
		if t1, ok := s1.TermAt(2); !ok || t1 != 2 {
			t.Fatalf("expected node-1 index 2 replaced with term 2, got %d ok=%v", t1, ok)
		}
		_ = n3
		return tokOld.Index, oldAuth, s1.LastPos().Term
	}

	idx1, auth1, term1 := run(99)
	idx2, auth2, term2 := run(99)
	if idx1 != idx2 || auth1 != auth2 || term1 != term2 {
		t.Fatalf("non-deterministic replay: (%d,%v,%d) vs (%d,%v,%d)", idx1, auth1, term1, idx2, auth2, term2)
	}
	if auth1 {
		t.Fatal("old minority barrier must never be authorized")
	}
}
