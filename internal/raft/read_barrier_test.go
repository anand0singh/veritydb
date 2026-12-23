package raft

import (
	"crypto/sha256"
	"errors"
	"path/filepath"
	"testing"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raftstore"
	"veritydb/internal/transport/wire"
)

type barrierMemStore struct {
	hs      raftstore.HardState
	entries []wire.LogEntry
	failApp error
}

func (s *barrierMemStore) HardState() raftstore.HardState { return s.hs }
func (s *barrierMemStore) BasePos() raftstore.LogPos      { return raftstore.LogPos{} }
func (s *barrierMemStore) LastPos() raftstore.LogPos {
	if len(s.entries) == 0 {
		return raftstore.LogPos{}
	}
	last := s.entries[len(s.entries)-1]
	return raftstore.LogPos{Index: last.Index, Term: last.Term}
}
func (s *barrierMemStore) TermAt(index uint64) (uint64, bool) {
	if index == 0 {
		return 0, true
	}
	if int(index) > len(s.entries) {
		return 0, false
	}
	return s.entries[index-1].Term, true
}
func (s *barrierMemStore) FirstIndexOfTerm(term uint64) (uint64, bool) {
	for _, e := range s.entries {
		if e.Term == term {
			return e.Index, true
		}
	}
	return 0, false
}
func (s *barrierMemStore) LastIndexOfTerm(term uint64) (uint64, bool) {
	for i := len(s.entries) - 1; i >= 0; i-- {
		if s.entries[i].Term == term {
			return s.entries[i].Index, true
		}
	}
	return 0, false
}
func (s *barrierMemStore) EntryAt(index uint64) (wire.LogEntry, bool) {
	if index == 0 || int(index) > len(s.entries) {
		return wire.LogEntry{}, false
	}
	return s.entries[index-1], true
}
func (s *barrierMemStore) SliceFrom(startIndex uint64, maxCount, _ int) ([]wire.LogEntry, error) {
	if startIndex == 0 || int(startIndex) > len(s.entries) {
		return nil, nil
	}
	end := int(startIndex) - 1 + maxCount
	if end > len(s.entries) {
		end = len(s.entries)
	}
	out := make([]wire.LogEntry, 0, end-(int(startIndex)-1))
	for _, e := range s.entries[startIndex-1 : end] {
		out = append(out, wire.LogEntry{Index: e.Index, Term: e.Term, Kind: e.Kind, Payload: append([]byte(nil), e.Payload...)})
	}
	return out, nil
}
func (s *barrierMemStore) PlanAppendReconciliation(uint64, uint64, uint64, uint64, []wire.LogEntry) (raftstore.ReconcilePlan, error) {
	return raftstore.ReconcilePlan{Action: raftstore.ReconcileNoMutation}, nil
}
func (s *barrierMemStore) UpdateHardState(term uint64, votedFor string) error {
	s.hs = raftstore.HardState{CurrentTerm: term, VotedFor: votedFor, VotePresent: votedFor != ""}
	return nil
}
func (s *barrierMemStore) AppendEntries(entries []wire.LogEntry) error {
	if s.failApp != nil {
		return s.failApp
	}
	for _, e := range entries {
		s.entries = append(s.entries, wire.LogEntry{Index: e.Index, Term: e.Term, Kind: e.Kind, Payload: append([]byte(nil), e.Payload...)})
	}
	return nil
}
func (s *barrierMemStore) ReplaceSuffix(conflictIndex uint64, entries []wire.LogEntry) error {
	s.entries = s.entries[:conflictIndex-1]
	return s.AppendEntries(entries)
}
func (s *barrierMemStore) Healthy() error { return nil }

func newReadyLeaderForBarrierTest(t *testing.T, inc uint64) (*Engine, *barrierMemStore) {
	t.Helper()
	cfg, err := config.LoadFile(filepath.Join("..", "..", "configs", "cluster.local.example.json"))
	if err != nil {
		t.Fatal(err)
	}
	st := &barrierMemStore{}
	eng, _, err := NewEngine(1, EngineConfig{
		Cluster:                  cfg,
		LocalNodeID:              "node-1",
		Incarnation:              inc,
		RandSeed:                 42,
		ElectionMinTicks:         150,
		ElectionMaxTicks:         300,
		HeartbeatTicks:           50,
		RetryTicks:               25,
		MaxPendingWaiters:        16,
		MaxPendingBarriers:       8,
		ConsumerAttached:         true,
		ConsumerMode:             "replicated-rsm",
		ResolveWaitersOnApply:    true,
		RequireLeaderNoopApplied: true,
	}, st)
	if err != nil {
		t.Fatal(err)
	}
	// Elect node-1 legally via RequestVote response from node-2.
	eff := eng.Tick(350)
	var voteRPC OutboundRPC
	for _, r := range eff.SendRPCs {
		if r.TargetPeer == "node-2" && r.Method == wire.MethodRequestVote {
			voteRPC = r
			break
		}
	}
	if voteRPC.AttemptID == 0 {
		t.Fatal("expected RequestVote RPC to node-2")
	}
	leadEff := eng.HandleVoteResponse(205, "node-2", voteRPC.Caller, *voteRPC.Payload.VoteReq,
		wire.RequestVoteResponse{Term: 1, VoteGranted: true}, nil)
	if eng.Status(205).Role != RoleLeader {
		t.Fatal("node-1 did not become leader")
	}
	// Before leadership no-op commits/applies, read barrier MUST be refused (P09-BAR-02).
	if _, _, attempted, _, err := eng.ProposeReadBarrier(206, 0); err == nil || attempted {
		t.Fatalf("expected barrier refusal before leader noop applied: attempted=%v err=%v", attempted, err)
	}
	// Replicate leadership noop (index 1) to node-2 -> commit.
	var appRPC OutboundRPC
	for _, r := range leadEff.SendRPCs {
		if r.TargetPeer == "node-2" && r.Method == wire.MethodAppendEntries {
			appRPC = r
			break
		}
	}
	cmtHintEff := eng.HandleAppendResponse(210, "node-2", appRPC.AttemptID, appRPC.Caller, *appRPC.Payload.AppendReq,
		wire.AppendEntriesResponse{Term: 1, Success: true, MatchIndex: 1}, nil)
	// Acknowledge the immediate commit-propagation heartbeat so node-2 is not inflight.
	for _, r := range cmtHintEff.SendRPCs {
		if r.TargetPeer == "node-2" && r.Method == wire.MethodAppendEntries {
			eng.HandleAppendResponse(211, "node-2", r.AttemptID, r.Caller, *r.Payload.AppendReq,
				wire.AppendEntriesResponse{Term: 1, Success: true, MatchIndex: 1}, nil)
		}
	}
	// Still not applied -> STILL refused (P09-BAR-02)!
	if _, _, _, _, err := eng.ProposeReadBarrier(211, 0); err == nil {
		t.Fatal("barrier must be refused while leadership noop committed but unapplied")
	}
	rec, ok := eng.PopNextCommitRecord()
	if !ok || rec.Index != 1 {
		t.Fatalf("expected leadership noop commit record 1, got %+v ok=%v", rec, ok)
	}
	if _, err := eng.AckCommit(212, rec.Incarnation, rec.Index, rec.Term, rec.PayloadSHA256, nil); err != nil {
		t.Fatal(err)
	}
	if !eng.Status(212).LeaderAdmissionReady {
		t.Fatal("expected LeaderAdmissionReady=true")
	}
	return eng, st
}

func TestP09BAR01_03_06_FreshBarriersCorrelationAndCommitVsApply(t *testing.T) {
	eng, st := newReadyLeaderForBarrierTest(t, 10)

	// Admit two concurrent strong read barriers in the same term (identical empty payloads).
	tok1, _, att1, eff1, err := eng.ProposeReadBarrier(220, 0)
	if err != nil || !att1 || tok1.Index != 2 {
		t.Fatalf("barrier 1 failed: tok=%+v att=%v err=%v", tok1, att1, err)
	}
	tok2, _, att2, _, err := eng.ProposeReadBarrier(221, 0)
	if err != nil || !att2 || tok2.Index != 3 || tok2.AttemptID == tok1.AttemptID {
		t.Fatalf("barrier 2 failed: tok=%+v att=%v err=%v", tok2, att2, err)
	}

	// Local append alone MUST NOT authorize (P09-BAR-03).
	if eng.Status(222).CommitIndex != 1 {
		t.Fatalf("commit must still be 1 before quorum, got %d", eng.Status(222).CommitIndex)
	}

	// Deliver quorum match for index 2..3 via matching AppendEntries response.
	var appRPC OutboundRPC
	for _, r := range eff1.SendRPCs {
		if r.TargetPeer == "node-2" && r.Method == wire.MethodAppendEntries {
			appRPC = r
			break
		}
	}
	// Stale/wrong attempt ID must NOT advance commit (P09-BAR-05).
	eng.HandleAppendResponse(225, "node-2", appRPC.AttemptID+999, appRPC.Caller, *appRPC.Payload.AppendReq,
		wire.AppendEntriesResponse{Term: 1, Success: true, MatchIndex: 2}, nil)
	if eng.Status(225).CommitIndex != 1 {
		t.Fatal("uncorrelated AppendEntries reply falsely advanced commit")
	}

	// Real matching reply commits index 2 (still unapplied -> NO authorization!).
	cEff := eng.HandleAppendResponse(226, "node-2", appRPC.AttemptID, appRPC.Caller, *appRPC.Payload.AppendReq,
		wire.AppendEntriesResponse{Term: 1, Success: true, MatchIndex: 2}, nil)
	if len(cEff.ResolvedBarriers) != 0 {
		t.Fatal("committed-but-unapplied barrier MUST NOT authorize")
	}
	// Follow-up reply commits index 3.
	var appRPC2 OutboundRPC
	for _, r := range cEff.SendRPCs {
		if r.TargetPeer == "node-2" && r.Method == wire.MethodAppendEntries && len(r.Payload.AppendReq.Entries) > 0 {
			appRPC2 = r
			break
		}
	}
	if appRPC2.AttemptID == 0 {
		tEff := eng.Tick(400)
		for _, r := range tEff.SendRPCs {
			if r.TargetPeer == "node-2" && r.Method == wire.MethodAppendEntries {
				appRPC2 = r
				break
			}
		}
	}
	if appRPC2.AttemptID == 0 {
		t.Fatal("expected follow-up AppendEntries RPC for index 3")
	}
	eng.HandleAppendResponse(405, "node-2", appRPC2.AttemptID, appRPC2.Caller, *appRPC2.Payload.AppendReq,
		wire.AppendEntriesResponse{Term: 1, Success: true, MatchIndex: 3}, nil)

	// Apply index 2 -> authorizes ONLY barrier 1.
	rec2, ok := eng.PopNextCommitRecord()
	if !ok || rec2.Index != 2 {
		t.Fatalf("expected commit record 2, got %+v", rec2)
	}
	ackEff2, err := eng.AckCommit(229, rec2.Incarnation, rec2.Index, rec2.Term, rec2.PayloadSHA256, nil)
	if err != nil || len(ackEff2.ResolvedBarriers) != 1 || !ackEff2.ResolvedBarriers[0].Result.Authorized ||
		ackEff2.ResolvedBarriers[0].Result.BarrierIndex != 2 || ackEff2.ResolvedBarriers[0].Result.Token.AttemptID != tok1.AttemptID {
		t.Fatalf("unexpected barrier 1 auth: %+v err=%v", ackEff2.ResolvedBarriers, err)
	}

	// Duplicate ack for index 2 rejected safely (P09-VIEW-02).
	if _, err := eng.AckCommit(230, rec2.Incarnation, rec2.Index, rec2.Term, rec2.PayloadSHA256, nil); err == nil {
		t.Fatal("duplicate AckCommit must be rejected")
	}

	// Apply index 3 -> authorizes ONLY barrier 2.
	rec3, ok := eng.PopNextCommitRecord()
	if !ok || rec3.Index != 3 {
		t.Fatalf("expected commit record 3, got %+v", rec3)
	}
	ackEff3, err := eng.AckCommit(231, rec3.Incarnation, rec3.Index, rec3.Term, rec3.PayloadSHA256, nil)
	if err != nil || len(ackEff3.ResolvedBarriers) != 1 || !ackEff3.ResolvedBarriers[0].Result.Authorized ||
		ackEff3.ResolvedBarriers[0].Result.BarrierIndex != 3 || ackEff3.ResolvedBarriers[0].Result.Token.AttemptID != tok2.AttemptID {
		t.Fatalf("unexpected barrier 2 auth: %+v err=%v", ackEff3.ResolvedBarriers, err)
	}

	// Verify both entries are empty no-ops on disk (P09-INV-16).
	for _, idx := range []uint64{2, 3} {
		e, ok := st.EntryAt(idx)
		if !ok || e.Kind != wire.EntryKindNoop || len(e.Payload) != 0 {
			t.Fatalf("barrier entry %d not empty noop: %+v", idx, e)
		}
	}
}

func TestP09BAR07_09_10_StepDownBeforeAuthConservativeAndStorageFailure(t *testing.T) {
	// P09-BAR-07: higher-term event before authorization cancels unresolved waiter.
	eng, _ := newReadyLeaderForBarrierTest(t, 20)
	_, _, _, _, err := eng.ProposeReadBarrier(220, 0)
	if err != nil {
		t.Fatal(err)
	}
	_, sdEff, err := eng.HandleRequestVote(225, "node-2", wire.RequestVoteRequest{
		CandidateTerm: 2, LastLogIndex: 2, LastLogTerm: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(sdEff.ResolvedBarriers) != 1 || sdEff.ResolvedBarriers[0].Result.Authorized {
		t.Fatalf("expected barrier canceled on step-down, got %+v", sdEff.ResolvedBarriers)
	}
	if code, _ := model.ErrorCodeOf(sdEff.ResolvedBarriers[0].Result.Err); code != model.ErrNotLeader {
		t.Fatalf("expected ErrNotLeader on step-down cancellation, got %v", sdEff.ResolvedBarriers[0].Result.Err)
	}

	// Conservative min_version refusal does NOT append a barrier.
	eng2, st2 := newReadyLeaderForBarrierTest(t, 21)
	beforeLast := st2.LastPos().Index
	if _, _, att, _, err := eng2.ProposeReadBarrier(220, 999); err == nil || att {
		t.Fatalf("expected conservative min_version refusal without append, att=%v err=%v", att, err)
	}
	if st2.LastPos().Index != beforeLast {
		t.Fatal("refused min_version unexpectedly appended a barrier")
	}

	// P09-BAR-10: durable append failure fails closed and marks engine unhealthy.
	st2.failApp = errors.New("disk full")
	_, _, att, failEff, err := eng2.ProposeReadBarrier(221, 0)
	if err == nil || !att || eng2.Status(221).Healthy || eng2.Status(221).PendingBarriers != 0 {
		t.Fatalf("expected fail-closed storage error, att=%v healthy=%v pending=%d err=%v",
			att, eng2.Status(221).Healthy, eng2.Status(221).PendingBarriers, err)
	}
	_ = failEff
	_ = sha256.Size
}
