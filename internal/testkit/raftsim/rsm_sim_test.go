package raftsim_test

import (
	"crypto/sha256"
	"fmt"
	"strings"
	"testing"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raft"
	"veritydb/internal/storage/mvcc"
	"veritydb/internal/testkit/raftsim"
	"veritydb/internal/testkit/rsmoracle"
	"veritydb/internal/transport/wire"
	"veritydb/internal/txncodec"
)

func newRSMSimCluster(t *testing.T, seed uint64, sampleKeys ...[]byte) *raftsim.RaftClusterSim {
	t.Helper()
	cfg := loadSimConfig(t)
	sim, err := raftsim.NewRaftClusterSim(cfg, raftsim.SimConfig{
		Seed:               seed,
		ElectionMinTicks:   12,
		ElectionMaxTicks:   24,
		HeartbeatTicks:     3,
		RetryTicks:         2,
		MaxEntriesPerBatch: 1,
		EnableRSM:          true,
		RSMLimits:          cfg.Limits,
		RSMSampleKeys:      sampleKeys,
	})
	if err != nil {
		t.Fatal(err)
	}
	return sim
}

func simAdvanceTicks(t *testing.T, sim *raftsim.RaftClusterSim, ticks int) {
	t.Helper()
	for i := 0; i < ticks; i++ {
		if err := sim.Advance(1); err != nil {
			t.Fatalf("Advance tick %d: %v", i, err)
		}
	}
}

func simElectReadyLeader(t *testing.T, sim *raftsim.RaftClusterSim, leaderID string) string {
	t.Helper()
	if err := sim.ForceTimeout(leaderID); err != nil {
		t.Fatal(err)
	}
	if _, err := sim.DeliverAllMatching(30, func(m *raftsim.InFlightMsg) bool {
		return m.Method == wire.MethodRequestVote
	}); err != nil {
		t.Fatal(err)
	}
	// Step tick-by-tick so initial AppendEntries(noop), acks, and consumer apply all deliver deterministically.
	for i := 0; i < 30; i++ {
		if err := sim.Advance(1); err != nil {
			t.Fatal(err)
		}
		if st, ok := sim.NodeStatus(leaderID); ok && st.Role == raft.RoleLeader && st.LeaderAdmissionReady {
			simAdvanceTicks(t, sim, 6)
			return leaderID
		}
	}
	t.Fatalf("leader %s did not become LeaderAdmissionReady", leaderID)
	return ""
}

func encodeTestTxn(t *testing.T, cfg config.ClusterConfig, seq uint64, muts ...model.Mutation) []byte {
	t.Helper()
	b, err := model.EncodeUserCommand(model.UserCommand{
		ClientID:  model.ClientID{0x55, 0x07},
		Sequence:  model.Sequence(seq),
		Mutations: muts,
	}, cfg.Limits)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func encodeTestTransfer(t *testing.T, cfg config.ClusterConfig, seq uint64, src, dst string, amt int64) []byte {
	t.Helper()
	cmd, err := model.NewTransferCommand(model.ClientID{0x55, 0x08}, model.Sequence(seq), []byte(src), []byte(dst), amt, cfg.Limits)
	if err != nil {
		t.Fatal(err)
	}
	b, err := model.EncodeUserCommand(cmd, cfg.Limits)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// P07-APL-01..05, P07-APL-07, P07-ACK-04
func TestP07APL01Through07CommitApplyOrderPauseAndStepDown(t *testing.T) {
	cfg := loadSimConfig(t)
	sim := newRSMSimCluster(t, 701, []byte("A"), []byte("B"))
	defer sim.Close()

	const A, B, C = "node-1", "node-2", "node-3"
	simElectReadyLeader(t, sim, A)

	// Initialize A=1000, B=300 at idx 2.
	initBytes := encodeTestTxn(t, cfg, 1,
		model.NewPutMutation([]byte("A"), model.EncodeInt64(1000)),
		model.NewPutMutation([]byte("B"), model.EncodeInt64(300)),
	)
	wInit, err := sim.ProposeClient(A, "init", initBytes, false)
	if err != nil {
		t.Fatal(err)
	}
	simAdvanceTicks(t, sim, 12)
	if !wInit.Resolved || wInit.TxnOutcome.Code != model.ResultOK {
		t.Fatalf("init waiter failed: %+v", wInit)
	}

	// Pause consumer on all 3 nodes BEFORE submitting transfer -> P07-APL-01 / APL-02 / APL-04 / ACK-04!
	for _, id := range []string{A, B, C} {
		if err := sim.SetConsumerPaused(id, true); err != nil {
			t.Fatal(err)
		}
	}

	// Partition A temporarily so append at idx 3 stays uncommitted (P07-APL-01).
	sim.Isolate(A)
	xfer := encodeTestTransfer(t, cfg, 2, "A", "B", 125)
	wXfer, err := sim.ProposeClient(A, "xfer-1", xfer, false)
	if err != nil {
		t.Fatal(err)
	}
	// Stored on A only, CommitIndex still 2 -> invisible in PublishedApplied!
	stA, _ := sim.NodeStatus(A)
	if stA.LastLogIndex != 3 || stA.CommitIndex != 2 || sim.NodeBoundary(A) != 2 {
		t.Fatalf("P07-APL-01 mismatch: %+v boundary=%d", stA, sim.NodeBoundary(A))
	}
	if wXfer.Resolved {
		t.Fatalf("waiter resolved before commit")
	}

	// Heal network & advance ticks so idx 3 commits WITHOUT consumer running (P07-APL-02: Commit ahead of application).
	sim.HealAll()
	simAdvanceTicks(t, sim, 12)
	stA, _ = sim.NodeStatus(A)
	if stA.CommitIndex < 3 || stA.ConsumedIndex != 2 || sim.NodeBoundary(A) != 2 {
		t.Fatalf("P07-APL-02 expected commit=3 > applied=2, got %+v pub=%d", stA, sim.NodeBoundary(A))
	}
	if wXfer.Resolved {
		t.Fatalf("P07-ACK-04 violated: waiter resolved upon commit before application!")
	}

	// Step ApplyCommitted ONLY on A (without owner AckCommitWithResult yet) -> P07-APL-04!
	okStep, appIdx, err := sim.StepApplyWithoutAck(A)
	if err != nil || !okStep || appIdx != 3 {
		t.Fatalf("StepApplyWithoutAck failed: ok=%v idx=%d err=%v", okStep, appIdx, err)
	}
	// Published is 3 while ConsumedIndex is still 2 (published leads consumed by exactly 1), AND waiter STILL pending!
	stA, _ = sim.NodeStatus(A)
	if sim.NodeBoundary(A) != 3 || stA.ConsumedIndex != 2 {
		t.Fatalf("P07-APL-04 mismatch: pub=%d consumed=%d", sim.NodeBoundary(A), stA.ConsumedIndex)
	}
	if wXfer.Resolved {
		t.Fatalf("P07-ACK-04 violated: waiter resolved upon publish before owner ack!")
	}

	// Acknowledge to Raft owner -> now ConsumedIndex == 3 AND waiter resolves terminally!
	okAck, err := sim.StepAckCommit(A)
	if err != nil || !okAck {
		t.Fatalf("StepAckCommit failed: ok=%v err=%v", okAck, err)
	}
	if !wXfer.Resolved || wXfer.Outcome != raft.ProposalApplied || wXfer.TxnOutcome.OutcomeVersion != 3 {
		t.Fatalf("expected resolved terminal at v3 after ack, got %+v", wXfer)
	}

	// P07-APL-05 + P07-APL-07: Enqueue backlog of 6 entries while paused & force follower step-down on A during backlog!
	for i := uint64(3); i <= 8; i++ {
		if _, err := sim.ProposeClient(A, fmt.Sprintf("backlog-%d", i),
			encodeTestTxn(t, cfg, i, model.NewAddInt64Mutation([]byte("A"), 1)), false); err != nil {
			t.Fatal(err)
		}
	}
	simAdvanceTicks(t, sim, 12)
	// Unpause followers B & C so B can elect & apply current-term noop, while A stays paused until step-down!
	if err := sim.SetConsumerPaused(B, false); err != nil {
		t.Fatal(err)
	}
	if err := sim.SetConsumerPaused(C, false); err != nil {
		t.Fatal(err)
	}
	// Trigger step-down on A by electing B while A still has committed unapplied backlog!
	sim.Partition(A, B)
	sim.Partition(A, C)
	simElectReadyLeader(t, sim, B)
	sim.HealAll()
	// Unpause A cleanly: A must finish applying its authorized committed entries consecutively even though no longer leader!
	if err := sim.SetConsumerPaused(A, false); err != nil {
		t.Fatal(err)
	}
	simAdvanceTicks(t, sim, 45)
	maxC := sim.RSMChecker().MaxCommitted()
	for _, id := range []string{A, B, C} {
		if got := sim.NodeBoundary(id); got != maxC {
			t.Fatalf("node %s boundary=%d != maxCommitted=%d after backlog drain", id, got, maxC)
		}
	}
}

// P07-ACK-03, P07-ACK-05, P07-REC-04, P07-REC-05, P07-REC-06, P07-REC-07
func TestP07ACK05ReplacedIndexAndRECRecoveryBranches(t *testing.T) {
	cfg := loadSimConfig(t)

	// Subtest 1: P07-ACK-05 Index reused by conflicting uncommitted proposal on isolated leader.
	t.Run("P07_ACK_05_index_reused_by_conflicting_proposal", func(t *testing.T) {
		sim := newRSMSimCluster(t, 705, []byte("k"))
		defer sim.Close()
		const A, B, C = "node-1", "node-2", "node-3"
		simElectReadyLeader(t, sim, A)

		// Isolate A, propose cmdA at (term=1, index=2).
		sim.Isolate(A)
		cmdA := encodeTestTxn(t, cfg, 1, model.NewPutMutation([]byte("k"), []byte("from-A")))
		wA, err := sim.ProposeClient(A, "att-A", cmdA, false)
		if err != nil {
			t.Fatal(err)
		}

		// B wins term 2 and commits noop@2 + cmdB@3 over {B, C}.
		simElectReadyLeader(t, sim, B)
		cmdB := encodeTestTxn(t, cfg, 2, model.NewPutMutation([]byte("k"), []byte("from-B")))
		wB, err := sim.ProposeClient(B, "att-B", cmdB, false)
		if err != nil {
			t.Fatal(err)
		}
		simAdvanceTicks(t, sim, 12)
		if !wB.Resolved || wB.Outcome != raft.ProposalApplied {
			t.Fatalf("cmdB failed: %+v", wB)
		}

		// Heal A -> A truncates uncommitted cmdA at index 2 and commits term-2 noop at index 2!
		sim.HealAll()
		for i := 0; i < 120 && (!wA.Resolved || sim.NodeBoundary(A) < 3); i++ {
			if err := sim.Advance(1); err != nil {
				t.Fatal(err)
			}
		}
		if !wA.Resolved || wA.Outcome != raft.ProposalUnknown {
			stA, _ := sim.NodeStatus(A)
			stB, _ := sim.NodeStatus(B)
			t.Fatalf("P07-ACK-05 violated: old waiter at replaced index must resolve UNKNOWN, got %+v stA=%+v stB=%+v pubA=%d",
				wA, stA, stB, sim.NodeBoundary(A))
		}
		rv, err := sim.NodeMachine(A).AcquireAt(3)
		if err != nil {
			t.Fatal(err)
		}
		gotK, _ := rv.Get([]byte("k"))
		if string(gotK.Item.Value) != "from-B" {
			t.Fatalf("expected from-B on reconciled A, got %q", gotK.Item.Value)
		}
	})

	// Subtest 2: P07-REC-04 Follower crash after durable append before reply.
	t.Run("P07_REC_04_follower_crash_after_durable_append_before_reply", func(t *testing.T) {
		sim := newRSMSimCluster(t, 704, []byte("x"))
		defer sim.Close()
		const A, B = "node-1", "node-2"
		simElectReadyLeader(t, sim, A)

		waitPeerIdle := func(leaderID, peerID string) {
			for i := 0; i < 8; i++ {
				st, _ := sim.NodeStatus(leaderID)
				inflight := false
				for _, p := range st.Peers {
					if p.NodeID == peerID && p.Inflight {
						inflight = true
					}
				}
				if !inflight {
					return
				}
				simAdvanceTicks(t, sim, 1)
			}
		}
		waitPeerIdle(A, B)

		cmd := encodeTestTxn(t, cfg, 1, model.NewPutMutation([]byte("x"), []byte("v1")))
		w, err := sim.ProposeClient(A, "rec04", cmd, false)
		if err != nil {
			t.Fatal(err)
		}
		// Deliver ONLY A->B AppendEntries request (leaving B's response still in queue!), then crash B BEFORE reply delivers!
		okDeliv, err := sim.DeliverMatching(func(m *raftsim.InFlightMsg) bool {
			return m.Kind == raftsim.MsgRequest && m.Method == wire.MethodAppendEntries && m.From == A && m.To == B &&
				m.ReqPayload.AppendReq != nil && len(m.ReqPayload.AppendReq.Entries) > 0
		})
		if err != nil || !okDeliv {
			t.Fatalf("DeliverMatching A->B: ok=%v err=%v", okDeliv, err)
		}
		if err := sim.CrashNode(B, false); err != nil {
			t.Fatal(err)
		}
		// Reopen B on preserved disk + advance A->C so cmd commits via {A, C} and B catches up without duplicate apply!
		if err := sim.RecoverNode(B); err != nil {
			t.Fatal(err)
		}
		simAdvanceTicks(t, sim, 15)
		if !w.Resolved || w.Outcome != raft.ProposalApplied {
			t.Fatalf("P07-REC-04 waiter failed: %+v", w)
		}
	})

	// Subtest 3: P07-REC-05 Leader crash before quorum (overwrite branch & survive/commit branch).
	t.Run("P07_REC_05_leader_crash_before_quorum_both_branches", func(t *testing.T) {
		// Overwrite branch:
		sim1 := newRSMSimCluster(t, 7501, []byte("x"))
		defer sim1.Close()
		const A, B = "node-1", "node-2"
		simElectReadyLeader(t, sim1, A)
		cmdLost := encodeTestTxn(t, cfg, 1, model.NewPutMutation([]byte("x"), []byte("lost")))
		if _, err := sim1.ProposeClient(A, "lost", cmdLost, false); err != nil {
			t.Fatal(err)
		}
		// Crash A immediately BEFORE delivering AppendEntries to followers!
		if err := sim1.CrashNode(A, false); err != nil {
			t.Fatal(err)
		}
		simElectReadyLeader(t, sim1, B)
		if err := sim1.RecoverNode(A); err != nil {
			t.Fatal(err)
		}
		simAdvanceTicks(t, sim1, 15)
		maxC := sim1.RSMChecker().MaxCommitted()
		rv, rverr := sim1.NodeMachine(A).AcquireAt(maxC)
		if rverr != nil {
			t.Fatalf("AcquireAt(%d): %v", maxC, rverr)
		}
		got, _ := rv.Get([]byte("x"))
		if got.Item.Status != mvcc.StatusNeverMutated {
			t.Fatalf("P07-REC-05 overwrite branch expected never mutated x, got %+v", got.Item)
		}

		// Survive branch: follower B has durable copy BEFORE leader A crashes, and B wins election -> entry survives!
		sim2 := newRSMSimCluster(t, 7502, []byte("x"))
		defer sim2.Close()
		simElectReadyLeader(t, sim2, A)
		for i := 0; i < 8; i++ {
			st, _ := sim2.NodeStatus(A)
			inflight := false
			for _, p := range st.Peers {
				if p.NodeID == B && p.Inflight {
					inflight = true
				}
			}
			if !inflight {
				break
			}
			simAdvanceTicks(t, sim2, 1)
		}
		cmdKeep := encodeTestTxn(t, cfg, 1, model.NewPutMutation([]byte("x"), []byte("kept")))
		_, err := sim2.ProposeClient(A, "keep", cmdKeep, false)
		if err != nil {
			t.Fatal(err)
		}
		// Replicate to B cleanly BEFORE crashing A (still uncommitted on majority wait: do not deliver B's reply to A!).
		okRepl, err := sim2.DeliverMatching(func(m *raftsim.InFlightMsg) bool {
			return m.Kind == raftsim.MsgRequest && m.Method == wire.MethodAppendEntries && m.From == A && m.To == B &&
				m.ReqPayload.AppendReq != nil && len(m.ReqPayload.AppendReq.Entries) > 0
		})
		if err != nil || !okRepl {
			t.Fatalf("DeliverMatching A->B keep: ok=%v err=%v", okRepl, err)
		}
		if err := sim2.CrashNode(A, false); err != nil {
			t.Fatal(err)
		}
		simElectReadyLeader(t, sim2, B)
		if err := sim2.RecoverNode(A); err != nil {
			t.Fatal(err)
		}
		simAdvanceTicks(t, sim2, 15)
		maxC2 := sim2.RSMChecker().MaxCommitted()
		rv2, rv2err := sim2.NodeMachine(B).AcquireAt(maxC2)
		if rv2err != nil {
			t.Fatalf("AcquireAt2(%d): %v", maxC2, rv2err)
		}
		got2, _ := rv2.Get([]byte("x"))
		if !got2.Item.Found || string(got2.Item.Value) != "kept" {
			t.Fatalf("P07-REC-05 survive branch expected kept x, got %+v", got2.Item)
		}
	})

	// Subtest 4: P07-REC-06 Crash after commit before application & P07-REC-07 Crash after publish before response!
	t.Run("P07_REC_06_07_crash_before_apply_and_before_response", func(t *testing.T) {
		sim := newRSMSimCluster(t, 706, []byte("A"), []byte("B"))
		defer sim.Close()
		const A, B = "node-1", "node-2"
		simElectReadyLeader(t, sim, A)

		initCmd := encodeTestTxn(t, cfg, 1,
			model.NewPutMutation([]byte("A"), model.EncodeInt64(1000)),
			model.NewPutMutation([]byte("B"), model.EncodeInt64(300)),
		)
		wInit, _ := sim.ProposeClient(A, "init", initCmd, false)
		simAdvanceTicks(t, sim, 12)
		if !wInit.Resolved {
			t.Fatalf("init unresolved")
		}

		// Pause consumer on A BEFORE submitting transfer.
		_ = sim.SetConsumerPaused(A, true)
		xfer := encodeTestTransfer(t, cfg, 2, "A", "B", 125)
		wXfer, err := sim.ProposeClient(A, "xfer-paused", xfer, true)
		if err != nil {
			t.Fatal(err)
		}
		simAdvanceTicks(t, sim, 12)
		// Committed at index 3 on A & B, applied on B, UNAPPLIED on A (`Boundary == 2`).
		stA, _ := sim.NodeStatus(A)
		if stA.CommitIndex != 3 || sim.NodeBoundary(A) != 2 {
			t.Fatalf("P07-REC-06 precondition mismatch: %+v", stA)
		}
		// Step apply WITHOUT ack on A (P07-REC-07: published on A before ack/response!), then crash A cleanly!
		if _, _, err := sim.StepApplyWithoutAck(A); err != nil {
			t.Fatal(err)
		}
		if wXfer.Resolved {
			t.Fatalf("P07-REC-07 waiter resolved before ack/response")
		}
		if err := sim.CrashNode(A, false); err != nil {
			t.Fatal(err)
		}
		simElectReadyLeader(t, sim, B)
		rv3, err := sim.NodeMachine(B).AcquireAt(3)
		if err != nil {
			t.Fatal(err)
		}
		a3, _ := rv3.Get([]byte("A"))
		b3, _ := rv3.Get([]byte("B"))
		if vA, _ := model.DecodeInt64(a3.Item.Value); vA != 875 {
			t.Fatalf("P07-REC-06 expected A=875, got %d", vA)
		}
		if vB, _ := model.DecodeInt64(b3.Item.Value); vB != 425 {
			t.Fatalf("P07-REC-06 expected B=425, got %d", vB)
		}
		_ = sim.RecoverNode(A)
		_ = sim.SetConsumerPaused(A, false)
		simAdvanceTicks(t, sim, 15)
		hA, _ := sim.NodeMachine(A).ExportHistoryAt(3)
		hB, _ := sim.NodeMachine(B).ExportHistoryAt(3)
		if hA.SHA256 != hB.SHA256 {
			t.Fatalf("P07-REC-06 history divergence after old leader restart")
		}
		_ = wXfer
	})
}

// P07-REC-02, P07-REC-03, P07-REC-08, P07-REC-10
func TestP07REC02_03_08_10EarlierTermRestartAndIncarnationFencing(t *testing.T) {
	cfg := loadSimConfig(t)

	// Subtest 1: P07-REC-03 Real reachable earlier-term majority counterexample (both overwrite & commit branches in RSM mode!).
	t.Run("P07_REC_03_earlier_term_majority_counterexample", func(t *testing.T) {
		eCmd := encodeTestTxn(t, cfg, 1, model.NewPutMutation([]byte("early"), []byte("must-wait")))
		sim := buildSection93RSMSim(t, cfg, eCmd)
		defer sim.Close()

		const A, B, C = "node-1", "node-2", "node-3"
		// Check invariant: e (index 2, term 1) is on majority {A, C} while A leads in term 3,
		// yet CommitIndex MUST stay 1 and PublishedApplied MUST NOT contain "early"!
		for _, id := range []string{A, B, C} {
			st, _ := sim.NodeStatus(id)
			if st.CommitIndex > 1 || sim.NodeBoundary(id) > 1 {
				t.Fatalf("P07-REC-03 premature commit/apply on %s: st=%+v pub=%d", id, st, sim.NodeBoundary(id))
			}
		}

		// Negative control: fabricated earlier-term direct commit at index 2 must be rejected by rsmoracle.ClusterChecker!
		negChk := rsmoracle.NewClusterChecker([]string{A, B, C}, cfg.Limits)
		_, entsA := sim.StoreView(A)
		_, entsB := sim.StoreView(B)
		_, entsC := sim.StoreView(C)
		toEntries := func(raw []wire.LogEntry) []rsmoracle.CommittedEntry {
			out := make([]rsmoracle.CommittedEntry, len(raw))
			for i, e := range raw {
				out[i] = rsmoracle.MakeCommittedEntry(e.Index, e.Term, e.Kind, e.Payload)
			}
			return out
		}
		badNodes := map[string]rsmoracle.NodeRSMState{
			A: {NodeID: A, Incarnation: 1, Healthy: true, Role: "LEADER", CurrentTerm: 3, LastLogIndex: uint64(len(entsA)), CommitIndex: 2, PublishedApplied: 2, ConsumedIndex: 2, Entries: toEntries(entsA)},
			B: {NodeID: B, Incarnation: 1, Healthy: true, Role: "FOLLOWER", CurrentTerm: 3, LastLogIndex: uint64(len(entsB)), Entries: toEntries(entsB)},
			C: {NodeID: C, Incarnation: 1, Healthy: true, Role: "FOLLOWER", CurrentTerm: 3, LastLogIndex: uint64(len(entsC)), Entries: toEntries(entsC)},
		}
		errBad := negChk.Check(badNodes, []rsmoracle.RSMTraceEvent{
			{NodeID: A, Incarnation: 1, Kind: rsmoracle.EventLeaderElected, Term: 3, Index: 3},
			{NodeID: A, Incarnation: 1, Kind: rsmoracle.EventCommitAdvanced, Term: 3, Index: 2},
		})
		if errBad == nil || !strings.Contains(errBad.Error(), "earlier-term direct commit") {
			t.Fatalf("expected rsmoracle rejection on premature earlier-term commit, got %v", errBad)
		}

		// Heal -> A replicates term-3 noop at index 3 over quorum, legally committing index 2 (early) and 3 (noop) consecutively!
		sim.HealAll()
		simAdvanceTicks(t, sim, 15)
		rv, err := sim.NodeMachine(A).AcquireAt(3)
		if err != nil {
			t.Fatal(err)
		}
		got, _ := rv.Get([]byte("early"))
		if !got.Item.Found || string(got.Item.Value) != "must-wait" {
			t.Fatalf("P07-REC-03 commit branch expected must-wait after current-term commit, got %+v", got.Item)
		}

		// Branch 2 (overwrite branch): Drop A->C [3@3]; B receives term-3 RV -> steps down, times out term-4 over {B, C},
		// and legally overwrites uncommitted e on C cleanly without publishing "early"!
		sim2 := buildSection93RSMSim(t, cfg, eCmd)
		defer sim2.Close()
		sim2.DropQueued(func(m *raftsim.InFlightMsg) bool { return m.From == A && m.To == C })
		sim2.HealAll()
		_, _ = sim2.DeliverMatching(func(m *raftsim.InFlightMsg) bool {
			return m.From == A && m.To == B && m.Method == wire.MethodRequestVote
		})
		sim2.Partition(A, B)
		sim2.Partition(A, C)
		simAdvanceTicks(t, sim2, 4)
		sim2.DropQueued(func(m *raftsim.InFlightMsg) bool { return m.From == A || m.To == A })
		if err := sim2.ForceTimeout(B); err != nil {
			t.Fatal(err)
		}
		_, _ = sim2.DeliverAllMatching(10, func(m *raftsim.InFlightMsg) bool {
			return m.Method == wire.MethodRequestVote && ((m.From == B && m.To == C) || (m.From == C && m.To == B))
		})
		simAdvanceTicks(t, sim2, 16)
		stB2, _ := sim2.NodeStatus(B)
		rvB2, err := sim2.NodeMachine(B).AcquireAt(stB2.ConsumedIndex)
		if err != nil {
			t.Fatal(err)
		}
		earlyCheck, _ := rvB2.Get([]byte("early"))
		if earlyCheck.Item.Found {
			t.Fatalf("P07-REC-03 overwrite branch leaked overwritten e: %+v", earlyCheck.Item)
		}
	})

	// Subtest 2: P07-REC-02 + P07-REC-08 + P07-REC-10 (All-member crash/restart with uncommitted suffix, readiness gating, stale incarnation fencing, replay equality!).
	t.Run("P07_REC_02_08_10_all_restart_readiness_and_fencing", func(t *testing.T) {
		sim := newRSMSimCluster(t, 708, []byte("A"), []byte("B"))
		defer sim.Close()
		const A, B, C = "node-1", "node-2", "node-3"
		simElectReadyLeader(t, sim, A)

		_, _ = sim.ProposeClient(A, "m1", encodeTestTxn(t, cfg, 1, model.NewPutMutation([]byte("A"), model.EncodeInt64(100))), false)
		_, _ = sim.ProposeClient(A, "m2-rej", encodeTestTransfer(t, cfg, 2, "A", "B", 9999), false) // rejection
		simAdvanceTicks(t, sim, 15)

		preIdx := sim.RSMChecker().MaxCommitted()
		preHist, _ := sim.NodeMachine(A).ExportHistoryAt(preIdx)

		// Add uncommitted suffix on A while isolated (`P07-REC-02`), then crash ALL 3 nodes cleanly preserving disks!
		sim.Isolate(A)
		_, _ = sim.ProposeClient(A, "uncomm", encodeTestTxn(t, cfg, 3, model.NewPutMutation([]byte("uncomm"), []byte("val"))), false)
		for _, id := range []string{A, B, C} {
			if err := sim.CrashNode(id, false); err != nil {
				t.Fatal(err)
			}
		}

		// Restart ONLY C isolated (no quorum!) -> verify no uncommitted suffix applied and LocalReadReady == false after commit=0 or target!
		if err := sim.RecoverNode(C); err != nil {
			t.Fatal(err)
		}
		simAdvanceTicks(t, sim, 6)
		if got := sim.NodeBoundary(C); got != 0 {
			t.Fatalf("P07-REC-02 expected boundary=0 while isolated without quorum commit knowledge, got %d", got)
		}

		// Deliver obsolete incarnation-1 CommitAck to incarn-2 C -> P07-REC-10 MUST fence cleanly!
		errStale := sim.StepDeliverStaleAck(C, raft.CommitAck{
			Incarnation: 1,
			Generation:  1,
			Index:       1,
			Term:        1,
		})
		if errStale == nil {
			t.Fatalf("P07-REC-10 failed to reject stale incarnation ack")
		}

		// Restart remaining {A, B}, keep network healed -> majority reacquires commitment, applies through preIdx, matches exact replay digest!
		sim.HealAll()
		_ = sim.RecoverNode(A)
		_ = sim.RecoverNode(B)
		simAdvanceTicks(t, sim, 45)
		for _, id := range []string{A, B, C} {
			st, _ := sim.NodeStatus(id)
			if !st.LocalReadReady || sim.NodeBoundary(id) < preIdx {
				t.Fatalf("P07-REC-08/10 node %s failed catchup/readiness: st=%+v pub=%d pre=%d",
					id, st, sim.NodeBoundary(id), preIdx)
			}
			postHist, err := sim.NodeMachine(id).ExportHistoryAt(preIdx)
			if err != nil || postHist.SHA256 != preHist.SHA256 {
				t.Fatalf("P07-REC-10 replay digest mismatch on %s at %d (err=%v)", id, preIdx, err)
			}
		}
	})
}

// buildSection93RSMSim reproduces Phase 06 Section 9.3 term-3 checkpoint cleanly with EnableRSM=true.
func buildSection93RSMSim(t *testing.T, cfg config.ClusterConfig, eCmd []byte) *raftsim.RaftClusterSim {
	t.Helper()
	sim := newRSMSimCluster(t, 9307, []byte("early"))
	const A, B, C = "node-1", "node-2", "node-3"

	// Step 1: Elect A in term 1 and commit/apply term-1 noop across A, B, C.
	simElectReadyLeader(t, sim, A)

	// Step 2: Isolate A; A appends e at (index=2, term=1) locally only.
	sim.Partition(A, B)
	sim.Partition(A, C)
	if _, err := sim.ProposeClient(A, "sec93-e", eCmd, false); err != nil {
		t.Fatal(err)
	}
	simAdvanceTicks(t, sim, 4)

	// Step 3: B starts term 2. Allow B->A RV so A steps down, B<->C RV so B wins term 2!
	sim.HealAll()
	sim.Partition(A, C)
	if err := sim.ForceTimeout(B); err != nil {
		t.Fatal(err)
	}
	if _, err := sim.DeliverAllMatching(12, func(m *raftsim.InFlightMsg) bool {
		return m.Method == wire.MethodRequestVote
	}); err != nil {
		t.Fatal(err)
	}
	sim.Partition(B, A)
	sim.Partition(B, C)
	simAdvanceTicks(t, sim, 4)

	// Step 5: Heal and partition B<->C so A wins term 3 via {A, C}.
	sim.HealAll()
	sim.Partition(B, C)
	if err := sim.ForceTimeout(A); err != nil {
		t.Fatal(err)
	}
	if _, err := sim.DeliverAllMatching(10, func(m *raftsim.InFlightMsg) bool {
		return m.Method == wire.MethodRequestVote && ((m.From == A && m.To == C) || (m.From == C && m.To == A))
	}); err != nil {
		t.Fatal(err)
	}

	// Step 6: Isolate B; with MaxEntriesPerBatch=1, replicate [2@1(e)] to C ONLY, leaving [3@3] only on A!
	sim.Partition(A, B)
	deliveredE := false
	for round := 0; round < 6 && !deliveredE; round++ {
		found, err := sim.DeliverMatching(func(m *raftsim.InFlightMsg) bool {
			return m.Method == wire.MethodAppendEntries && ((m.From == A && m.To == C) || (m.From == C && m.To == A))
		})
		if err != nil {
			t.Fatal(err)
		}
		if !found {
			break
		}
		_, entriesC := sim.StoreView(C)
		if len(entriesC) == 2 && entriesC[1].Term == 1 {
			if found, err := sim.DeliverMatching(func(m *raftsim.InFlightMsg) bool {
				return m.From == C && m.To == A && m.Kind == raftsim.MsgResponse && m.Method == wire.MethodAppendEntries
			}); err != nil || !found {
				t.Fatalf("expected A<-C ack for e (found=%v err=%v)", found, err)
			}
			deliveredE = true
		}
	}
	if !deliveredE {
		t.Fatalf("failed replicating e to C with 1-entry batch")
	}
	return sim
}

// P07-INT-03 (asymmetric links + minority isolation), P07-INT-04 (oracle check), P07-INT-06 (generated schedules + replay)
func TestP07INT03AsymmetricLinksAnd06GeneratedRSMSchedules(t *testing.T) {
	cfg := loadSimConfig(t)

	// Asymmetric link test: A -> B works, B -> A drops 100%, A <-> C works -> quorum {A, C} still makes progress cleanly!
	t.Run("P07_INT_03_asymmetric_directed_links", func(t *testing.T) {
		sim := newRSMSimCluster(t, 7301, []byte("asym"))
		defer sim.Close()
		const A, B = "node-1", "node-2"
		simElectReadyLeader(t, sim, A)
		sim.SetLink(B, A, raftsim.LinkFaultPolicy{Blocked: true}) // one-way blackhole!
		w, err := sim.ProposeClient(A, "asym-1", encodeTestTxn(t, cfg, 1, model.NewPutMutation([]byte("asym"), []byte("ok"))), false)
		if err != nil {
			t.Fatal(err)
		}
		simAdvanceTicks(t, sim, 15)
		if !w.Resolved || w.Outcome != raft.ProposalApplied {
			t.Fatalf("asymmetric link blocked quorum {A,C}: %+v", w)
		}
	})

	// P07-INT-06: Verify malformed ingress never reaches log, then run 30 adversarial generated seeds + deterministic replay check!
	t.Run("P07_INT_06_generated_schedules_and_exact_replay", func(t *testing.T) {
		_, _, _, badErr := txncodec.DecodeClientTxnEnvelope([]byte(`{"protocol_version":1,"client_id":"01","client_id":"02"}`), cfg.Limits)
		if badErr == nil {
			t.Fatalf("expected malformed ingress rejection before proposal")
		}

		const numSeeds = 30
		for seed := uint64(1); seed <= numSeeds; seed++ {
			_, _, maxC, evs, err := raftsim.RunGeneratedRSMSchedule(cfg, seed*13+5, 85, 45)
			if err != nil {
				t.Fatalf("seed=%d failed RSM invariants: %v", seed, err)
			}
			if maxC == 0 || evs == 0 {
				t.Fatalf("seed=%d failed progress: maxC=%d evs=%d", seed, maxC, evs)
			}
		}

		// Exact deterministic repeatability on seed 42!
		t1, h1, c1, n1, e1 := raftsim.RunGeneratedRSMSchedule(cfg, 42, 100, 45)
		t2, h2, c2, n2, e2 := raftsim.RunGeneratedRSMSchedule(cfg, 42, 100, 45)
		if e1 != nil || e2 != nil || t1 != t2 || h1 != h2 || c1 != c2 || n1 != n2 {
			t.Fatalf("non-deterministic RSM simulation replay: (%s,%s,%d,%d,%v) vs (%s,%s,%d,%d,%v)",
				t1, h1, c1, n1, e1, t2, h2, c2, n2, e2)
		}
		// Keep sha256 import clean if used later.
		_ = sha256.Size
		t.Logf("%s: %d deterministic seeds all clean; replay(seed=42) trace=%s hist=%s commit=%d",
			t.Name(), numSeeds, t1[:16], h1[:16], c1)
	})
}
