package raft_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raft"
	"veritydb/internal/raftstore"
	"veritydb/internal/transport"
	"veritydb/internal/transport/wire"
)

type rsmHookConsumer struct {
	mu          sync.Mutex
	consumedIdx uint64
	applied     []uint64
	pauseIdx    uint64
	enteredCh   chan uint64
	releaseCh   chan struct{}
	failIdx     uint64
	failErr     error
	badBoundary bool
}

func (c *rsmHookConsumer) ConsumeCommitted(rec raft.CommitRecord) error {
	return c.ConsumeCommittedResult(rec, rec.Index).Err
}

func (c *rsmHookConsumer) ConsumeCommittedResult(rec raft.CommitRecord, commitWatermark uint64) raft.CommitAck {
	c.mu.Lock()
	pauseTarget := c.pauseIdx
	eCh := c.enteredCh
	rCh := c.releaseCh
	c.mu.Unlock()

	if pauseTarget == 0 || rec.Index == pauseTarget {
		if eCh != nil {
			select {
			case eCh <- rec.Index:
			default:
			}
		}
		if rCh != nil && (pauseTarget == 0 || rec.Index == pauseTarget) {
			<-rCh
		}
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	ack := raft.CommitAck{
		Incarnation:    rec.Incarnation,
		Index:          rec.Index,
		Term:           rec.Term,
		PayloadSHA256:  rec.PayloadSHA256,
		AppliedVersion: rec.Index,
	}
	if c.failIdx != 0 && rec.Index == c.failIdx && c.failErr != nil {
		ack.Err = c.failErr
		return ack
	}
	if c.badBoundary {
		ack.AppliedVersion = rec.Index - 1
		return ack
	}
	if rec.Index != c.consumedIdx+1 || rec.Index > commitWatermark {
		ack.Err = errors.New("out-of-order or uncommitted delivery")
		return ack
	}
	c.consumedIdx = rec.Index
	c.applied = append(c.applied, rec.Index)
	if rec.Kind == wire.EntryKindUserTxn {
		ack.Outcome = raft.AppliedTxnOutcome{
			HasResult:        true,
			Code:             model.ResultOK,
			OutcomeVersion:   rec.Index,
			EffectiveChanges: 1,
		}
	}
	return ack
}

func (c *rsmHookConsumer) armPause(idx uint64) (entered <-chan uint64, release func()) {
	c.mu.Lock()
	c.pauseIdx = idx
	eCh := make(chan uint64, 8)
	rCh := make(chan struct{})
	c.enteredCh = eCh
	c.releaseCh = rCh
	c.mu.Unlock()
	var once sync.Once
	return eCh, func() {
		once.Do(func() {
			c.mu.Lock()
			c.pauseIdx = 0
			c.releaseCh = nil
			c.mu.Unlock()
			close(rCh)
		})
	}
}

func (c *rsmHookConsumer) appliedSnapshot() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]uint64, len(c.applied))
	copy(out, c.applied)
	return out
}

func makeRSMUserCmd(t testing.TB, seq uint64, k, v string) []byte {
	t.Helper()
	b, err := model.EncodeUserCommand(model.UserCommand{
		ClientID:  model.ClientID{1, 2, 3},
		Sequence:  model.Sequence(seq),
		Mutations: []model.Mutation{model.NewPutMutation([]byte(k), []byte(v))},
	}, model.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestP07ACK020304ReadinessWaiterApplyAndOrder(t *testing.T) {
	consumers := make([]*rsmHookConsumer, 3)
	for i := range consumers {
		consumers[i] = &rsmHookConsumer{}
	}
	// Pause consumer index 1 across all nodes initially to verify P07-ACK-02!
	var releases [3]func()
	var enterChans [3]<-chan uint64
	for i := range consumers {
		enterChans[i], releases[i] = consumers[i].armPause(1)
	}
	defer func() {
		for _, r := range releases {
			if r != nil {
				r()
			}
		}
	}()

	_, nodes, cleanup := startLiveNodesWithOpts(t, t.TempDir(), config.TimingConfig{
		HeartbeatMS:          25,
		ElectionTimeoutMinMS: 110,
		ElectionTimeoutMaxMS: 190,
	}, func(i int, _ transport.PeerCaller, nc *raft.NodeConfig) {
		nc.Consumer = consumers[i]
		nc.ConsumerMode = "replicated-rsm"
		nc.ResolveWaitersOnApply = true
		nc.RequireLeaderNoopApplied = true
	})
	defer cleanup()

	// Wait until leader is elected and commits its term-1 no-op (while index 1 apply is paused!).
	var leader *liveNode
	var leaderIdx int
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for i, ln := range nodes {
			st, err := ln.node.Status(context.Background())
			if err == nil && st.Role == raft.RoleLeader && st.CommitIndex >= 1 {
				leader = ln
				leaderIdx = i
				break
			}
		}
		if leader != nil {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if leader == nil {
		t.Fatalf("failed to elect leader with committed no-op")
	}

	// Ensure consumer entered index 1 on leader (still paused).
	<-enterChans[leaderIdx]

	// P07-ACK-02: Elected leader with committed-but-unapplied leadership no-op MUST refuse user proposal before admission!
	cmd1 := makeRSMUserCmd(t, 1, "k1", "v1")
	resDenied, err := leader.node.Propose(context.Background(), cmd1, true)
	if err == nil || resDenied.Admitted || resDenied.Outcome != raft.ProposalPreAdmissionDenied {
		t.Fatalf("expected pre-admission refusal before noop apply, got res=%+v err=%v", resDenied, err)
	}
	stPre, _ := leader.node.Status(context.Background())
	if stPre.LeaderAdmissionReady || stPre.LocalReadReady {
		t.Fatalf("leader claimed readiness before noop application: %+v", stPre)
	}

	// Release index 1 across cluster -> leader becomes ready!
	for _, rel := range releases {
		rel()
	}
	deadline = time.Now().Add(3 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		st, err := leader.node.Status(context.Background())
		if err == nil && st.LeaderAdmissionReady && st.LocalReadReady {
			ready = true
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !ready {
		st, _ := leader.node.Status(context.Background())
		t.Fatalf("leader did not become admission & local read ready after noop apply: %+v", st)
	}

	// P07-ACK-04 & P07-APL-02: Pause next user entry (index 2) on leader; commit advances ahead of apply while waiter stays blocked!
	ent2, rel2 := consumers[leaderIdx].armPause(2)
	defer rel2()

	type propOut struct {
		res raft.ProposalResult
		err error
	}
	propCh := make(chan propOut, 1)
	go func() {
		r, e := leader.node.Propose(context.Background(), cmd1, true)
		propCh <- propOut{r, e}
	}()

	<-ent2
	// Known commit is >= 2 while waiter MUST still be unresolved and consumedIndex == 1!
	stLag, _ := leader.node.Status(context.Background())
	if stLag.CommitIndex < 2 || stLag.ConsumedIndex != 1 {
		t.Fatalf("expected commit lag (commit=%d consumed=%d)", stLag.CommitIndex, stLag.ConsumedIndex)
	}
	select {
	case unexpected := <-propCh:
		t.Fatalf("waiter resolved on commit BEFORE apply completed: %+v", unexpected)
	case <-time.After(80 * time.Millisecond):
	}

	// P07-APL-05: Submit another command while worker is paused -> backlog commits while delivery stays strictly 1-at-a-time!
	cmd2 := makeRSMUserCmd(t, 2, "k2", "v2")
	propCh2 := make(chan propOut, 1)
	go func() {
		r, e := leader.node.Propose(context.Background(), cmd2, true)
		propCh2 <- propOut{r, e}
	}()
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st, _ := leader.node.Status(context.Background())
		if st.CommitIndex >= 3 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Resume index 2 -> both waiters resolve ONLY in order 2 then 3 with ProposalApplied & exact TxnOutcome!
	rel2()
	r1 := <-propCh
	r2 := <-propCh2
	if r1.err != nil || r1.res.Outcome != raft.ProposalApplied || !r1.res.TxnOutcome.HasResult || r1.res.TxnOutcome.OutcomeVersion != 2 {
		t.Fatalf("unexpected r1: %+v", r1)
	}
	if r2.err != nil || r2.res.Outcome != raft.ProposalApplied || !r2.res.TxnOutcome.HasResult || r2.res.TxnOutcome.OutcomeVersion != 3 {
		t.Fatalf("unexpected r2: %+v", r2)
	}
	gotApp := consumers[leaderIdx].appliedSnapshot()
	if len(gotApp) < 3 || gotApp[0] != 1 || gotApp[1] != 2 || gotApp[2] != 3 {
		t.Fatalf("non-consecutive application order: %v", gotApp)
	}
	if a, b := leader.node.IngressUsage(); a != 0 || b != 0 {
		t.Fatalf("ingress leak after applied proposals: active=%d bytes=%d", a, b)
	}
}

func TestP07ACK0609CancellationOverloadAndWaiterCleanup(t *testing.T) {
	consumers := make([]*rsmHookConsumer, 3)
	for i := range consumers {
		consumers[i] = &rsmHookConsumer{}
	}
	_, nodes, cleanup := startLiveNodesWithOpts(t, t.TempDir(), config.TimingConfig{
		HeartbeatMS:          25,
		ElectionTimeoutMinMS: 110,
		ElectionTimeoutMaxMS: 190,
	}, func(i int, _ transport.PeerCaller, nc *raft.NodeConfig) {
		nc.Consumer = consumers[i]
		nc.ConsumerMode = "replicated-rsm"
		nc.ResolveWaitersOnApply = true
		nc.RequireLeaderNoopApplied = true
		nc.MaxPendingWaiters = 3
		nc.MaxProposalQueueBytes = 1024
	})
	defer cleanup()

	var leaderIdx int = -1
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for i, ln := range nodes {
			st, err := ln.node.Status(context.Background())
			if err == nil && st.LeaderAdmissionReady {
				leaderIdx = i
				break
			}
		}
		if leaderIdx >= 0 {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if leaderIdx < 0 {
		t.Fatalf("failed to reach ready leader")
	}
	leader := nodes[leaderIdx].node

	// Pause at next commit index so pending waiters accumulate cleanly.
	stNow, _ := leader.Status(context.Background())
	entPause, relPause := consumers[leaderIdx].armPause(stNow.ConsumedIndex + 1)
	defer relPause()

	// Pre-canceled context MUST return NOT_ADMITTED and leave zero reservations.
	cCtx, cCancel := context.WithCancel(context.Background())
	cCancel()
	cmdSmall := makeRSMUserCmd(t, 10, "k", "v")
	if res, err := leader.Propose(cCtx, cmdSmall, true); err == nil || res.Admitted || res.Outcome != raft.ProposalPreAdmissionDenied {
		t.Fatalf("pre-canceled propose expected NOT_ADMITTED, got %+v %v", res, err)
	}

	// Single command larger than MaxProposalQueueBytes (1024) MUST be refused cleanly BEFORE admission!
	cmdTooBig := makeRSMUserCmd(t, 11, "big", string(make([]byte, 1200)))
	if res, err := leader.Propose(context.Background(), cmdTooBig, true); err == nil || res.Admitted || res.Outcome != raft.ProposalPreAdmissionDenied {
		t.Fatalf("oversized ingress expected pre-admission overload, got %+v %v", res, err)
	}

	// Saturate MaxPendingWaiters=3 while apply is paused, then assert 4th returns NOT_ADMITTED overload!
	var wg sync.WaitGroup
	var errCount atomic.Int32
	wg.Add(3)
	for i := 0; i < 3; i++ {
		go func(seq uint64) {
			defer wg.Done()
			_, err := leader.Propose(context.Background(), makeRSMUserCmd(t, seq, "s", "v"), true)
			if err != nil {
				errCount.Add(1)
			}
		}(uint64(20 + i))
	}
	<-entPause
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st, _ := leader.Status(context.Background())
		if st.PendingWaiters >= 2 {
			// Also wait briefly until waiter #3 settles or hits paused owner.
			if a, _ := leader.IngressUsage(); a == 3 {
				break
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	// Make sure all 3 have registered in o.waiters before firing the 4th!
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st, _ := leader.Status(context.Background())
		if st.PendingWaiters == 3 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	res4, err4 := leader.Propose(context.Background(), makeRSMUserCmd(t, 99, "overflow", "1"), true)
	if err4 == nil || res4.Admitted || res4.Outcome != raft.ProposalPreAdmissionDenied {
		t.Fatalf("4th waiter expected pre-admission ErrOverload, got %+v %v", res4, err4)
	}

	relPause()
	wg.Wait()
	if errCount.Load() != 0 {
		t.Fatalf("expected initial 3 admitted proposals to succeed, errCount=%d", errCount.Load())
	}
	if a, b := leader.IngressUsage(); a != 0 || b != 0 {
		t.Fatalf("ingress budget leaked after waiter storm: active=%d bytes=%d", a, b)
	}
}

func TestP07ACK05EngineOverwrittenUncommittedProposalResolvesUnknown(t *testing.T) {
	cfg, err := config.LoadFile("../../configs/cluster.local.example.json")
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	for i := range cfg.Members {
		cfg.Members[i].DataDir = root + "/" + cfg.Members[i].NodeID
	}
	st, err := raftstore.Init(cfg.Members[0].DataDir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	eng, _, err := raft.NewEngine(1, raft.EngineConfig{
		Cluster:                  cfg,
		LocalNodeID:              "node-1",
		Incarnation:              1,
		RandSeed:                 9,
		ElectionMinTicks:         10,
		ElectionMaxTicks:         20,
		HeartbeatTicks:           2,
		RetryTicks:               2,
		ConsumerAttached:         true,
		ResolveWaitersOnApply:    true,
		RequireLeaderNoopApplied: true,
	}, st)
	if err != nil {
		t.Fatal(err)
	}
	// Become leader in term 1 cleanly via self-vote + peer grant:
	effElec := eng.HandleElectionTimer(30, eng.Status(30).TimerGen)
	if len(effElec.SendRPCs) == 0 {
		t.Fatalf("expected election RPCs after election timeout")
	}
	effVote := eng.HandleVoteResponse(31, "node-2", transport.CallerContext{Generation: eng.Status(31).ElectionGen},
		*effElec.SendRPCs[0].Payload.VoteReq,
		wire.RequestVoteResponse{Term: 1, VoteGranted: true}, nil)
	if len(effVote.SendRPCs) == 0 {
		t.Fatalf("expected initial leader AppendEntries RPCs")
	}

	// Fake commit no-op index 1 on term 1 so readiness opens cleanly:
	effCommitNoop := eng.HandleAppendResponse(32, effVote.SendRPCs[0].TargetPeer, effVote.SendRPCs[0].AttemptID,
		transport.CallerContext{Generation: eng.Status(32).LeaderGen},
		*effVote.SendRPCs[0].Payload.AppendReq,
		wire.AppendEntriesResponse{Term: 1, Success: true, MatchIndex: 1}, nil)
	_ = effCommitNoop
	rec1, ok := eng.PopNextCommitRecord()
	if !ok || rec1.Index != 1 {
		t.Fatalf("expected noop rec1")
	}
	if _, err := eng.AckCommitWithResult(18, raft.CommitAck{
		Incarnation: 1, Index: 1, Term: 1, PayloadSHA256: rec1.PayloadSHA256, AppliedVersion: 1,
	}); err != nil {
		t.Fatal(err)
	}

	// Propose X at index 2 (term 1), NOT committed!
	cmdX := makeRSMUserCmd(t, 1, "X", "vx")
	tokX, _, _, _, err := eng.ProposeTracked(19, cmdX, true)
	if err != nil || tokX.Index != 2 {
		t.Fatalf("propose X failed: %v %+v", err, tokX)
	}

	// Higher term leader (node-2, term 2) overwrites index 2 with different command Y and commits through 2 -> waiter MUST be Unknown!
	cmdY := makeRSMUserCmd(t, 2, "Y", "vy")
	resp, effAE, err := eng.HandleAppendEntries(20, "node-2", wire.AppendEntriesRequest{
		LeaderTerm:   2,
		PrevLogIndex: 1,
		PrevLogTerm:  1,
		LeaderCommit: 2,
		Entries: []wire.LogEntry{
			{Index: 2, Term: 2, Kind: wire.EntryKindUserTxn, Payload: cmdY},
		},
	})
	if err != nil || !resp.Success {
		t.Fatalf("AppendEntries overwrite failed: resp=%+v err=%v", resp, err)
	}
	if len(effAE.ResolvedWaiters) != 1 || effAE.ResolvedWaiters[0].Result.Outcome != raft.ProposalUnknown || effAE.ResolvedWaiters[0].Result.Token.Index != 2 {
		t.Fatalf("expected X waiter resolved UNKNOWN on step-down/overwrite, got %+v", effAE.ResolvedWaiters)
	}

	// Verify Y STILL applies normally in committed prefix even after old waiter left!
	rec2, ok := eng.PopNextCommitRecord()
	if !ok || rec2.Index != 2 || sha256.Sum256(rec2.Payload) != sha256.Sum256(cmdY) {
		t.Fatalf("expected committed Y at index 2, got %+v", rec2)
	}
	if _, err := eng.AckCommitWithResult(21, raft.CommitAck{
		Incarnation:    1,
		Index:          2,
		Term:           2,
		PayloadSHA256:  rec2.PayloadSHA256,
		AppliedVersion: 2,
		Outcome: raft.AppliedTxnOutcome{
			HasResult: true, Code: model.ResultOK, OutcomeVersion: 2, EffectiveChanges: 1,
		},
	}); err != nil {
		t.Fatalf("AckCommit Y failed: %v", err)
	}
}
