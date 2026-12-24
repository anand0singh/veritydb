package raft

import (
	"crypto/sha256"
	"io"
	"path/filepath"
	"testing"

	"veritydb/internal/config"
	"veritydb/internal/raftstore"
	"veritydb/internal/transport"
	"veritydb/internal/transport/wire"
)

func loadCompactRaftCfg(t *testing.T) config.ClusterConfig {
	t.Helper()
	cfg, err := config.LoadFile(filepath.Join("..", "..", "configs", "cluster.local.example.json"))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestP11RFT04_06_07_AutoSnapshotBranchAndCompactionNoMatchFabrication(t *testing.T) {
	cfg := loadCompactRaftCfg(t)
	dir := filepath.Join(t.TempDir(), "n1")
	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := st.UpdateHardState(1, ""); err != nil {
		t.Fatal(err)
	}
	raw := []byte("leader-snap-at-5")
	sum := sha256.Sum256(raw)
	meta, err := st.WriteAndPromoteSnapshotFile(func(w io.Writer) error {
		_, e := w.Write(raw)
		return e
	}, uint64(len(raw)), sum)
	if err != nil {
		t.Fatal(err)
	}
	meta.Index = 5
	meta.Term = 1
	if _, _, err := st.InstallSnapshotPair(meta, 0, nil); err != nil {
		t.Fatal(err)
	}

	eng, _, err := NewEngine(1, EngineConfig{
		Cluster:             cfg,
		LocalNodeID:         "node-1",
		Incarnation:         1,
		RandSeed:            123,
		ElectionMinTicks:    10,
		ElectionMaxTicks:    15,
		HeartbeatTicks:      5,
		RetryTicks:          5,
		ConsumerAttached:    true,
		AutoSnapshotEnabled: true,
	}, st)
	if err != nil {
		t.Fatal(err)
	}
	_ = eng.Tick(20)
	_ = eng.HandleVoteResponse(21, "node-2", transport.CallerContext{Generation: eng.electionGen},
		wire.RequestVoteRequest{CandidateTerm: 2}, wire.RequestVoteResponse{Term: 2, VoteGranted: true}, nil)
	if eng.Status(21).Role != RoleLeader {
		t.Fatalf("expected leader")
	}

	// Simulate lagging node-3 whose nextIndex dropped below BaseIndex=5 (matchIndex=2 < 5).
	p3 := eng.peers["node-3"]
	p3.inflight = false
	p3.snapInflight = false
	p3.matchIndex = 2
	p3.nextIndex = 3
	p3.retryDue = 0

	var eff Effects
	eng.sendAppendToPeerLocked(22, p3, &eff)
	if len(eff.SendSnapshots) != 1 || eff.SendSnapshots[0].TargetPeer != "node-3" || len(eff.SendRPCs) != 0 {
		t.Fatalf("expected automatic snapshot trigger instead of clamped AppendEntries: snaps=%+v rpcs=%+v", eff.SendSnapshots, eff.SendRPCs)
	}
	if !p3.snapInflight || !p3.inflight {
		t.Fatalf("expected peer marked snapInflight/inflight")
	}

	// Local compaction MUST NOT advance remote matchIndex, commitIndex, or consumedIndex.
	matchBefore := eng.peers["node-2"].matchIndex
	commitBefore := eng.Status(22).CommitIndex
	appliedBefore := eng.Status(22).ConsumedIndex
	_ = eng.AdvanceBaseAfterCompaction(23, raftstore.LogPos{Index: 5, Term: 1}, st.LastPos(), 1, 2)
	if eng.peers["node-2"].matchIndex != matchBefore || eng.Status(23).CommitIndex != commitBefore || eng.Status(23).ConsumedIndex != appliedBefore {
		t.Fatalf("local compaction illegally altered match/commit/applied")
	}

	// Clearing failed snapshot attempt releases slot and arms retry backoff without advancing match.
	_ = eng.ClearSnapshotAttempt(24, "node-3", eff.SendSnapshots[0].AttemptID, eff.SendSnapshots[0].LeaderGen, io.ErrUnexpectedEOF)
	if p3.snapInflight || p3.inflight || p3.matchIndex != 2 || p3.retryDue == 0 {
		t.Fatalf("unexpected peer state after failed auto snapshot: %+v", p3)
	}

	// Stale leaderGen installed receipt MUST be ignored!
	_ = eng.HandleInstallSnapshotResponse(25, "node-3", eng.leaderGen-1,
		wire.InstallSnapshotRequest{LeaderTerm: 1, LastIncludedIndex: 5, LastIncludedTerm: 1, Final: true},
		wire.InstallSnapshotResponse{Term: 1, Receipt: wire.ReceiptInstalled}, nil)
	if p3.matchIndex != 2 {
		t.Fatalf("stale leaderGen ReceiptInstalled illegally advanced matchIndex to %d", p3.matchIndex)
	}
}
