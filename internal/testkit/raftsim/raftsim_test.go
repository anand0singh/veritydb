package raftsim_test

import (
	"path/filepath"
	"testing"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raft"
	"veritydb/internal/testkit/raftsim"
	"veritydb/internal/transport/wire"
)

func loadSimConfig(t *testing.T) config.ClusterConfig {
	t.Helper()
	cfg, err := config.LoadFile(filepath.Join("..", "..", "..", "configs", "cluster.local.example.json"))
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	return cfg
}

func makeSimCmd(t *testing.T, cfg config.ClusterConfig, seq uint64, k, v string) []byte {
	t.Helper()
	raw, err := model.EncodeUserCommand(model.UserCommand{
		ClientID:  model.ClientID{7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7, 7},
		Sequence:  model.Sequence(seq),
		Mutations: []model.Mutation{model.NewPutMutation([]byte(k), []byte(v))},
	}, cfg.Limits)
	if err != nil {
		t.Fatalf("EncodeUserCommand: %v", err)
	}
	return raw
}

// buildSection93Term3Checkpoint drives A (node-1), B (node-2), C (node-3) strictly through
// legal timers, RequestVotes, and 1-entry AppendEntries to the Section 9.3 term-3 checkpoint
// where e (index 2, term 1) is durable on majority {A, C} while uncommitted (CommitIndex=1).
func buildSection93Term3Checkpoint(t *testing.T, cfg config.ClusterConfig, eCmd []byte) *raftsim.RaftClusterSim {
	t.Helper()
	sim, err := raftsim.NewRaftClusterSim(cfg, raftsim.SimConfig{
		Seed:               9301,
		ElectionMinTicks:   20,
		ElectionMaxTicks:   40,
		HeartbeatTicks:     5,
		RetryTicks:         2,
		MaxEntriesPerBatch: 1, // Authorized local batching knob for Section 9.3 clarity
	})
	if err != nil {
		t.Fatal(err)
	}

	const A, B, C = "node-1", "node-2", "node-3"

	// Step 1: Elect A in term 1 and propagate/commit term-1 no-op across A, B, C.
	if err := sim.ForceTimeout(A); err != nil {
		t.Fatal(err)
	}
	// Deliver A->B & A->C RequestVote and responses cleanly.
	if _, err := sim.DeliverAllMatching(10, func(m *raftsim.InFlightMsg) bool {
		return m.Method == wire.MethodRequestVote
	}); err != nil {
		t.Fatal(err)
	}
	stA, _ := sim.NodeStatus(A)
	if stA.Role != raft.RoleLeader || stA.CurrentTerm != 1 {
		t.Fatalf("expected A leader in term 1, got %+v", stA)
	}
	// Deliver A's initial AppendEntries [1@1] and one heartbeat round so B and C both reach CommitIndex=1.
	if _, err := sim.DeliverAllMatching(20, func(m *raftsim.InFlightMsg) bool {
		return m.Method == wire.MethodAppendEntries
	}); err != nil {
		t.Fatal(err)
	}
	if err := sim.Advance(6); err != nil {
		t.Fatal(err)
	}
	if _, err := sim.DeliverAllMatching(20, func(m *raftsim.InFlightMsg) bool {
		return m.Method == wire.MethodAppendEntries
	}); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{A, B, C} {
		st, _ := sim.NodeStatus(id)
		if st.CommitIndex != 1 || st.LastLogIndex != 1 {
			t.Fatalf("step 1 commit failed on %s: %+v", id, st)
		}
	}

	// Step 2: Isolate A; A appends e at index 2 term 1 locally only!
	sim.Partition(A, B)
	sim.Partition(A, C)
	if _, _, err := sim.Propose(A, eCmd); err != nil {
		t.Fatalf("A Propose(e): %v", err)
	}
	if err := sim.Advance(4); err != nil { // Deliver network drop responses back to A cleanly.
		t.Fatal(err)
	}

	// Step 3: B starts term 2. Allow B->A RequestVote(term=2, last=(1,1)) so A adopts term 2,
	// steps down to Follower, and denies B (A has longer index 2). Deliver B<->C RV so B wins term 2!
	sim.HealAll()
	sim.Partition(A, C) // Keep A<->C separated while A steps down to B's term-2 RequestVote.
	if err := sim.ForceTimeout(B); err != nil {
		t.Fatal(err)
	}
	if _, err := sim.DeliverAllMatching(12, func(m *raftsim.InFlightMsg) bool {
		return m.Method == wire.MethodRequestVote
	}); err != nil {
		t.Fatal(err)
	}
	stA2, _ := sim.NodeStatus(A)
	stB2, _ := sim.NodeStatus(B)
	if stA2.Role != raft.RoleFollower || stA2.CurrentTerm != 2 || stB2.Role != raft.RoleLeader || stB2.CurrentTerm != 2 || stB2.LastLogIndex != 2 {
		t.Fatalf("step 3 mismatch: stA=%+v stB=%+v", stA2, stB2)
	}

	// Block B's term-2 AppendEntries [2@2] from reaching A or C by isolating B and letting drop errors resolve cleanly.
	sim.Partition(B, A)
	sim.Partition(B, C)
	if err := sim.Advance(4); err != nil {
		t.Fatal(err)
	}

	// Step 5: Partition ONLY prevents B->C / C->B? Actually allow A<->B UNBLOCKED during A's term-3 RequestVote send
	// so A->B RequestVote(term=3) stays queued for Branch 2, while delivering ONLY A<->C RequestVote immediately!
	sim.HealAll()
	sim.Partition(B, C)
	if err := sim.ForceTimeout(A); err != nil {
		t.Fatal(err)
	}
	// Deliver ONLY A<->C RequestVote so A wins Term 3; leave A->B RequestVote(term=3) queued in sim!
	if _, err := sim.DeliverAllMatching(10, func(m *raftsim.InFlightMsg) bool {
		return m.Method == wire.MethodRequestVote && ((m.From == A && m.To == C) || (m.From == C && m.To == A))
	}); err != nil {
		t.Fatal(err)
	}
	stA3, _ := sim.NodeStatus(A)
	if stA3.Role != raft.RoleLeader || stA3.CurrentTerm != 3 || stA3.LastLogIndex != 3 {
		t.Fatalf("expected A term-3 leader with [1@1, 2@1(e), 3@3(noop)], got %+v", stA3)
	}

	// Step 6: Isolate B from A's appends; with MaxEntriesPerBatch=1, A tries prev=(2,1) -> C rejects missing 2,
	// A backtracks and sends ONLY [2@1(e)] to C! Deliver A<->C until C stores e and A knows MatchIndex[C]==2, holding [3@3].
	sim.Partition(A, B)
	deliveredE := false
	for round := 0; round < 6 && !deliveredE; round++ {
		if found, err := sim.DeliverMatching(func(m *raftsim.InFlightMsg) bool {
			return m.Method == wire.MethodAppendEntries && ((m.From == A && m.To == C) || (m.From == C && m.To == A))
		}); err != nil {
			t.Fatal(err)
		} else if !found {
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

	// Crucial Section 9.3 checkpoint verification:
	stAChk, _ := sim.NodeStatus(A)
	_, entriesCChk := sim.StoreView(C)
	var matchC uint64
	for _, p := range stAChk.Peers {
		if p.NodeID == C {
			matchC = p.MatchIndex
		}
	}
	if matchC != 2 || len(entriesCChk) != 2 || stAChk.CommitIndex != 1 {
		t.Fatalf("Section 9.3 checkpoint violated: matchC=%d len(C)=%d A.CommitIndex=%d",
			matchC, len(entriesCChk), stAChk.CommitIndex)
	}
	return sim
}

// P06-CMT-04 — Reachable earlier-term majority counterexample (Section 9.3)
func TestP06CMT04ReachableOldTermCounterexample(t *testing.T) {
	cfg := loadSimConfig(t)
	eCmd := makeSimCmd(t, cfg, 1, "counterexample", "value-e")
	const A, B, C = "node-1", "node-2", "node-3"

	// Branch 1: Allow term-3 no-op [3@3] to reach C -> A commits prefix 1..3 (preserving e forever!).
	t.Run("branch1_preserve_e_with_term3_noop", func(t *testing.T) {
		sim := buildSection93Term3Checkpoint(t, cfg, eCmd)
		defer sim.Close()

		if _, err := sim.DeliverAllMatching(10, func(m *raftsim.InFlightMsg) bool {
			return (m.From == A && m.To == C) || (m.From == C && m.To == A)
		}); err != nil {
			t.Fatal(err)
		}
		stA, _ := sim.NodeStatus(A)
		stC, _ := sim.NodeStatus(C)
		if stA.CommitIndex != 3 || stC.CommitIndex != 3 {
			t.Fatalf("Branch 1 must commit through index 3: A=%+v C=%+v", stA, stC)
		}
		// Prove B cannot win C's vote in term 4: deliver A->B term-3 RV so B becomes Follower(3),
		// isolate A, force timeout on B -> term 4 -> C denies B because C holds lastTerm=3 > B's lastTerm=2!
		sim.HealAll()
		_, _ = sim.DeliverMatching(func(m *raftsim.InFlightMsg) bool {
			return m.From == A && m.To == B && m.Method == wire.MethodRequestVote
		})
		sim.Partition(A, B)
		sim.Partition(A, C)
		_ = sim.Advance(4)
		_ = sim.ForceTimeout(B)
		_, _ = sim.DeliverAllMatching(10, func(m *raftsim.InFlightMsg) bool {
			return m.Method == wire.MethodRequestVote && ((m.From == B && m.To == C) || (m.From == C && m.To == B))
		})
		stBAfter, _ := sim.NodeStatus(B)
		if stBAfter.Role == raft.RoleLeader {
			t.Fatalf("B unexpectedly won term 4 against committed C: %+v", stBAfter)
		}
		_, entC := sim.StoreView(C)
		if len(entC) < 2 || entC[1].Term != 1 {
			t.Fatalf("e lost in Branch 1")
		}
		t.Logf("Branch 1 preserved e: commit=3 trace=%s events=%d", sim.TraceDigestHex()[:16], len(sim.Trace()))
	})

	// Branch 2: Block [3@3], isolate A, B legitimately wins term 4 from C and overwrites e on C with 2@2!
	t.Run("branch2_overwrite_e_in_term4", func(t *testing.T) {
		sim := buildSection93Term3Checkpoint(t, cfg, eCmd)
		defer sim.Close()

		// Save checkpoint right at term-3 old-term majority before overwrite for negative oracle test!
		chkCP := sim.Snapshot("term3_checkpoint")

		// Drop A->C queued [3@3]; let B receive the queued A->B RequestVote(term=3) so B steps down to term 3,
		// then isolate A completely and heal B<->C!
		sim.DropQueued(func(m *raftsim.InFlightMsg) bool { return m.From == A && m.To == C })
		sim.HealAll()
		if _, err := sim.DeliverMatching(func(m *raftsim.InFlightMsg) bool {
			return m.From == A && m.To == B && m.Method == wire.MethodRequestVote
		}); err != nil {
			t.Fatal(err)
		}
		sim.Partition(A, B)
		sim.Partition(A, C)
		if err := sim.Advance(4); err != nil {
			t.Fatal(err)
		}
		sim.DropQueued(func(m *raftsim.InFlightMsg) bool { return m.From == A || m.To == A })

		// Now B is Follower(term=3) with last=(2,2) while C has last=(2,1)(e)!
		// B times out cleanly -> starts Term 4 -> C grants B (lastTerm 2 > 1)!
		if err := sim.ForceTimeout(B); err != nil {
			t.Fatal(err)
		}
		if _, err := sim.DeliverAllMatching(10, func(m *raftsim.InFlightMsg) bool {
			return m.Method == wire.MethodRequestVote && ((m.From == B && m.To == C) || (m.From == C && m.To == B))
		}); err != nil {
			t.Fatal(err)
		}
		stB4, _ := sim.NodeStatus(B)
		if stB4.Role != raft.RoleLeader || stB4.CurrentTerm != 4 {
			t.Fatalf("expected B leader in term 4, got %+v", stB4)
		}
		// B replicates 2@2 (overwriting uncommitted e on C!) and 3@4 to C -> commits index 3!
		for step := 0; step < 12; step++ {
			if err := sim.Advance(2); err != nil {
				t.Fatal(err)
			}
		}
		stBFinal, _ := sim.NodeStatus(B)
		_, entC := sim.StoreView(C)
		if stBFinal.CommitIndex < 3 || len(entC) < 2 || entC[1].Term != 2 || entC[1].Kind != wire.EntryKindNoop {
			t.Fatalf("Branch 2 failed replacing uncommitted e on C: stB=%+v entC=%+v", stBFinal, entC)
		}

		// Negative Oracle Check: assert RaftOracle rejects a mutated trace marking e committed at chkCP!
		negOracle := raftsim.NewRaftOracle(cfg)
		badCP := chkCP
		nodesCopy := make(map[string]raftsim.NodeSnapshot, len(chkCP.Nodes))
		for k, v := range chkCP.Nodes {
			nodesCopy[k] = v
		}
		badA := nodesCopy[A]
		badA.CommitIndex = 2 // ILLEGAL old-term direct commit!
		nodesCopy[A] = badA
		badCP.Nodes = nodesCopy
		// Seed prior term-1 & term-3 elections minimally or check direct violation:
		errBad := negOracle.VerifyCheckpoint(badCP, []raftsim.TraceEvent{{
			StepSeq:  1,
			NodeID:   A,
			DiagKind: raft.DiagLeaderElected,
			Term:     3,
			Index:    3,
		}, {
			StepSeq:  2,
			NodeID:   A,
			DiagKind: raft.DiagCommitAdvanced,
			Term:     3,
			Index:    2,
			Detail:   "leader_quorum",
		}})
		if errBad == nil {
			t.Fatalf("independent RaftOracle failed to reject premature old-term commit at checkpoint!")
		}
		t.Logf("Branch 2 legitimate overwrite verified; negative oracle error=%v trace=%s", errBad, sim.TraceDigestHex()[:16])
	})
}

// P06-ELC-12 — Election safety under generated schedules
func TestP06ELC12GeneratedElectionSafety(t *testing.T) {
	cfg := loadSimConfig(t)
	for seed := uint64(1); seed <= 25; seed++ {
		_, evCount, _, err := raftsim.RunGeneratedSchedule(cfg, seed*17+3, 60, 20)
		if err != nil {
			t.Fatalf("seed=%d failed election/safety schedule: %v", seed, err)
		}
		if evCount == 0 {
			t.Fatalf("seed=%d produced empty trace", seed)
		}
	}

	// Synthetic negative trace: duplicate leader in same term must fail RaftOracle!
	o := raftsim.NewRaftOracle(cfg)
	dummyLog := []raftsim.SnapshotEntry{{Index: 1, Term: 2, Kind: wire.EntryKindNoop}}
	cp := raftsim.ClusterCheckpoint{
		Nodes: map[string]raftsim.NodeSnapshot{
			"node-1": {NodeID: "node-1", Incarnation: 1, Healthy: true, Role: raft.RoleLeader, CurrentTerm: 2, VotePresent: true, VotedFor: "node-1", Entries: dummyLog, LeaderGen: 1},
			"node-2": {NodeID: "node-2", Incarnation: 1, Healthy: true, Role: raft.RoleLeader, CurrentTerm: 2, VotePresent: true, VotedFor: "node-2", Entries: dummyLog, LeaderGen: 1},
			"node-3": {NodeID: "node-3", Incarnation: 1, Healthy: true, Role: raft.RoleFollower, CurrentTerm: 2, VotePresent: true, VotedFor: "node-1"},
		},
	}
	err := o.VerifyCheckpoint(cp, []raftsim.TraceEvent{
		{NodeID: "node-1", DiagKind: raft.DiagVoteGranted, Term: 2, Peer: "node-1"},
		{NodeID: "node-3", DiagKind: raft.DiagVoteGranted, Term: 2, Peer: "node-1"},
		{NodeID: "node-1", DiagKind: raft.DiagLeaderElected, Term: 2, Index: 1},
		{NodeID: "node-2", DiagKind: raft.DiagVoteGranted, Term: 2, Peer: "node-2"},
		{NodeID: "node-2", DiagKind: raft.DiagLeaderElected, Term: 2, Index: 1},
	})
	if err == nil {
		t.Fatalf("RaftOracle failed to reject duplicate same-term leader")
	}
}

// P06-CMT-10 — Leader completeness through repeated elections (+ negative trace assertions)
func TestP06CMT10LeaderCompletenessThroughRepeatedElections(t *testing.T) {
	cfg := loadSimConfig(t)
	for seed := uint64(101); seed <= 125; seed++ {
		_, _, maxC, err := raftsim.RunGeneratedSchedule(cfg, seed*31+7, 75, 45)
		if err != nil {
			t.Fatalf("seed=%d failed leader completeness run: %v", seed, err)
		}
		if maxC == 0 {
			t.Fatalf("seed=%d committed 0 entries after 45 healed recovery ticks", seed)
		}
	}

	// Negative oracle suite: mismatched same-index bytes, committed-prefix overwrite, fake self-match, skipped consumer.
	o := raftsim.NewRaftOracle(cfg)
	cmd1 := makeSimCmd(t, cfg, 1, "a", "1")
	cmd2 := makeSimCmd(t, cfg, 2, "a", "2")
	badMatchCP := raftsim.ClusterCheckpoint{
		Nodes: map[string]raftsim.NodeSnapshot{
			"node-1": {NodeID: "node-1", Incarnation: 1, CurrentTerm: 1, Entries: []raftsim.SnapshotEntry{{Index: 1, Term: 1, Kind: wire.EntryKindUserTxn, Payload: cmd1}}},
			"node-2": {NodeID: "node-2", Incarnation: 1, CurrentTerm: 1, Entries: []raftsim.SnapshotEntry{{Index: 1, Term: 1, Kind: wire.EntryKindUserTxn, Payload: cmd2}}},
			"node-3": {NodeID: "node-3", Incarnation: 1, CurrentTerm: 1},
		},
	}
	if err := o.VerifyCheckpoint(badMatchCP, nil); err == nil {
		t.Fatalf("oracle missed same-(Index, Term) mismatched bytes")
	}

	o2 := raftsim.NewRaftOracle(cfg)
	soloCommitCP := raftsim.ClusterCheckpoint{
		Nodes: map[string]raftsim.NodeSnapshot{
			"node-1": {NodeID: "node-1", Incarnation: 1, Role: raft.RoleLeader, CurrentTerm: 1, VotePresent: true, VotedFor: "node-1",
				Entries: []raftsim.SnapshotEntry{{Index: 1, Term: 1, Kind: wire.EntryKindNoop}}, CommitIndex: 1, LeaderGen: 1},
			"node-2": {NodeID: "node-2", Incarnation: 1, CurrentTerm: 1, VotePresent: true, VotedFor: "node-1"},
			"node-3": {NodeID: "node-3", Incarnation: 1, CurrentTerm: 1},
		},
	}
	if err := o2.VerifyCheckpoint(soloCommitCP, []raftsim.TraceEvent{
		{NodeID: "node-1", DiagKind: raft.DiagVoteGranted, Term: 1, Peer: "node-1"},
		{NodeID: "node-2", DiagKind: raft.DiagVoteGranted, Term: 1, Peer: "node-1"},
		{NodeID: "node-1", DiagKind: raft.DiagLeaderElected, Term: 1, Index: 1},
		{NodeID: "node-1", DiagKind: raft.DiagCommitAdvanced, Term: 1, Index: 1, Detail: "leader_quorum"},
	}); err == nil {
		t.Fatalf("oracle missed solo-holder fake commit")
	}

	o3 := raftsim.NewRaftOracle(cfg)
	skipConsumerCP := raftsim.ClusterCheckpoint{
		Nodes: map[string]raftsim.NodeSnapshot{
			"node-1": {NodeID: "node-1", Incarnation: 1, CurrentTerm: 1, Entries: []raftsim.SnapshotEntry{{Index: 1, Term: 1, Kind: wire.EntryKindNoop}}, CommitIndex: 1, ConsumedIndex: 2},
			"node-2": {NodeID: "node-2", Incarnation: 1, CurrentTerm: 1},
			"node-3": {NodeID: "node-3", Incarnation: 1, CurrentTerm: 1},
		},
	}
	if err := o3.VerifyCheckpoint(skipConsumerCP, nil); err == nil {
		t.Fatalf("oracle missed ConsumedIndex > CommitIndex")
	}
}

// P06-INT-10 — Generated fault schedules (>=100 seeds) and exact deterministic replay
func TestP06INT10GeneratedFaultSchedulesAndReplay(t *testing.T) {
	cfg := loadSimConfig(t)
	const totalSeeds = 120
	var totalEvents int
	var convergedCount int

	for seed := uint64(1); seed <= totalSeeds; seed++ {
		_, evs, maxC, err := raftsim.RunGeneratedSchedule(cfg, seed, 80, 50)
		if err != nil {
			t.Fatalf("seed=%d safety violation: %v", seed, err)
		}
		totalEvents += evs
		if maxC > 0 {
			convergedCount++
		}
	}
	if convergedCount < totalSeeds {
		t.Fatalf("expected all %d schedules with stable healed tail to converge, converged=%d", totalSeeds, convergedCount)
	}

	// Exact deterministic replay verification: seed 42 run twice must match byte-for-byte digest and counts.
	d1, n1, c1, err1 := raftsim.RunGeneratedSchedule(cfg, 42, 120, 50)
	d2, n2, c2, err2 := raftsim.RunGeneratedSchedule(cfg, 42, 120, 50)
	if err1 != nil || err2 != nil || d1 != d2 || n1 != n2 || c1 != c2 {
		t.Fatalf("non-deterministic replay on seed 42: (%s,%d,%d,%v) vs (%s,%d,%d,%v)", d1, n1, c1, err1, d2, n2, c2, err2)
	}
	t.Logf("%s: %d seeds all invariant-clean and converged; total_events=%d; replay(seed=42)=%s (%d events, commit=%d)",
		t.Name(), totalSeeds, totalEvents, d1[:16], n1, c1)
}
