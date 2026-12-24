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

func loadInstallTestCfg(t *testing.T) config.ClusterConfig {
	t.Helper()
	cfg, err := config.LoadFile(filepath.Join("..", "..", "configs", "cluster.local.example.json"))
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	return cfg
}

func TestP10INS_BaseAwareEngineVoteAppendAndConflict(t *testing.T) {
	cfg := loadInstallTestCfg(t)
	dir := filepath.Join(t.TempDir(), "n1")
	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	defer st.Close()
	if err := st.UpdateHardState(3, ""); err != nil {
		t.Fatalf("UpdateHardState: %v", err)
	}
	raw := []byte("header-only-base-snapshot")
	sum := sha256.Sum256(raw)
	meta, err := st.WriteAndPromoteSnapshotFile(func(w io.Writer) error {
		_, e := w.Write(raw)
		return e
	}, uint64(len(raw)), sum)
	if err != nil {
		t.Fatalf("WriteAndPromoteSnapshotFile: %v", err)
	}
	meta.Index = 10
	meta.Term = 2
	if _, _, err := st.InstallSnapshotPair(meta, 0, nil); err != nil {
		t.Fatalf("InstallSnapshotPair: %v", err)
	}

	eng, _, err := NewEngine(1, EngineConfig{
		Cluster:          cfg,
		LocalNodeID:      "node-1",
		Incarnation:      1,
		RandSeed:         42,
		ElectionMinTicks: 50,
		ElectionMaxTicks: 100,
		HeartbeatTicks:   10,
		RetryTicks:       10,
		ConsumerAttached: true,
	}, st)
	if err != nil {
		t.Fatalf("NewEngine with nonzero base failed: %v", err)
	}
	s := eng.Status(1)
	if s.BaseIndex != 10 || s.BaseTerm != 2 || s.CommitIndex != 10 || s.ConsumedIndex != 10 || !s.LocalReadReady {
		t.Fatalf("unexpected base-aware initial status: %+v", s)
	}

	// RequestVote freshness against header-only base (10, 2): stale candidate denied, matching/newer granted.
	vrStale, _, err := eng.HandleRequestVote(2, "node-2", wire.RequestVoteRequest{
		CandidateTerm: 3, LastLogIndex: 9, LastLogTerm: 2,
	})
	if err != nil || vrStale.VoteGranted {
		t.Fatalf("stale candidate below header-only base must be denied: %+v err=%v", vrStale, err)
	}
	vrFresh, _, err := eng.HandleRequestVote(3, "node-2", wire.RequestVoteRequest{
		CandidateTerm: 3, LastLogIndex: 10, LastLogTerm: 2,
	})
	if err != nil || !vrFresh.VoteGranted {
		t.Fatalf("matching header-only base candidate must be granted: %+v err=%v", vrFresh, err)
	}

	// AppendEntries with prev < BaseIndex returns ConflictCompactedBoundary without failing closed.
	arLow, _, err := eng.HandleAppendEntries(4, "node-2", wire.AppendEntriesRequest{
		LeaderTerm: 3, PrevLogIndex: 9, PrevLogTerm: 2, LeaderCommit: 10,
	})
	if err != nil || arLow.Success || arLow.ConflictKind != wire.ConflictCompactedBoundary || arLow.ConflictIndex != 10 || arLow.ConflictTerm != 2 {
		t.Fatalf("expected ConflictCompactedBoundary(10,2), got %+v err=%v", arLow, err)
	}
	if !eng.Status(4).Healthy {
		t.Fatalf("engine must stay healthy after ConflictCompactedBoundary reply")
	}

	// AppendEntries with prev == BaseIndex succeeds and advances log cleanly.
	arOk, _, err := eng.HandleAppendEntries(5, "node-2", wire.AppendEntriesRequest{
		LeaderTerm:   3,
		PrevLogIndex: 10,
		PrevLogTerm:  2,
		LeaderCommit: 11,
		Entries:      []wire.LogEntry{{Index: 11, Term: 3, Kind: wire.EntryKindNoop}},
	})
	if err != nil || !arOk.Success || arOk.MatchIndex != 11 {
		t.Fatalf("expected AppendEntries at prev==B to succeed: %+v err=%v", arOk, err)
	}

	// Idempotent already-installed proof matches exactly.
	already, eligible, _, _ := eng.CheckInstallEligibility(6, 10, 2, uint64(len(raw)), sum)
	if !already || eligible {
		t.Fatalf("expected exact idempotent alreadyInstalled=true, got already=%v eligible=%v", already, eligible)
	}

	// Stale S < A rejected; S == C with mismatched term fails closed.
	al2, el2, _, _ := eng.CheckInstallEligibility(7, 9, 2, uint64(len(raw)), sum)
	if al2 || el2 {
		t.Fatalf("expected S < A rejected, got already=%v eligible=%v", al2, el2)
	}
	al3, el3, _, _ := eng.CheckInstallEligibility(8, 11, 1, uint64(len(raw)), sum)
	if al3 || el3 || eng.Status(8).Healthy {
		t.Fatalf("expected committed contradiction at S==C to fail closed: already=%v eligible=%v healthy=%v", al3, el3, eng.Status(8).Healthy)
	}
}

func TestP10XFR_ReceiptStagedNeverAdvancesMatchAndApplyGenFence(t *testing.T) {
	cfg := loadInstallTestCfg(t)
	dir := filepath.Join(t.TempDir(), "lead")
	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	defer st.Close()
	eng, _, err := NewEngine(1, EngineConfig{
		Cluster:          cfg,
		LocalNodeID:      "node-1",
		Incarnation:      1,
		RandSeed:         99,
		ElectionMinTicks: 10,
		ElectionMaxTicks: 15,
		HeartbeatTicks:   5,
		RetryTicks:       5,
		ConsumerAttached: true,
	}, st)
	if err != nil {
		t.Fatalf("NewEngine: %v", err)
	}
	_ = eng.Tick(20)
	// Grant vote from node-2 -> becomes leader in term 1 with noop at index 1.
	_ = eng.HandleVoteResponse(21, "node-2", transport.CallerContext{Generation: eng.electionGen},
		wire.RequestVoteRequest{CandidateTerm: 1}, wire.RequestVoteResponse{Term: 1, VoteGranted: true}, nil)
	if eng.Status(21).Role != RoleLeader {
		t.Fatalf("expected leader role, got %+v", eng.Status(21))
	}

	xid := [16]byte{7}
	req := wire.InstallSnapshotRequest{
		LeaderTerm: 1, LastIncludedIndex: 1, LastIncludedTerm: 1,
		TransferID: xid, TotalBytes: 500, ChunkOffset: 0, Final: false,
	}
	// ReceiptStaged MUST NOT advance matchIndex.
	_ = eng.HandleInstallSnapshotResponse(22, "node-2", eng.leaderGen, req, wire.InstallSnapshotResponse{
		Term: 1, TransferID: xid, NextExpectedOffset: 250, Receipt: wire.ReceiptStaged,
	}, nil)
	if eng.peers["node-2"].matchIndex != 0 {
		t.Fatalf("ReceiptStaged illegally advanced matchIndex to %d", eng.peers["node-2"].matchIndex)
	}
	// ReceiptInstalled with Final=true advances matchIndex to 1.
	reqFinal := req
	reqFinal.Final = true
	_ = eng.HandleInstallSnapshotResponse(23, "node-2", eng.leaderGen, reqFinal, wire.InstallSnapshotResponse{
		Term: 1, TransferID: xid, NextExpectedOffset: 500, Receipt: wire.ReceiptInstalled,
	}, nil)
	if eng.peers["node-2"].matchIndex != 1 {
		t.Fatalf("ReceiptInstalled did not advance matchIndex: got %d want 1", eng.peers["node-2"].matchIndex)
	}

	// Test ComputeNextAfterConflict with ConflictCompactedBoundary does not panic or fabricate match.
	next, contra, _ := ComputeNextAfterConflict(10, 0, 1, 5, wire.AppendEntriesResponse{
		ConflictKind: wire.ConflictCompactedBoundary, ConflictIndex: 3, ConflictTerm: 1,
	}, nil)
	if contra || next != 4 {
		t.Fatalf("unexpected compacted conflict step: next=%d contra=%v", next, contra)
	}

	// Test stale ApplyGen ack ignored cleanly after AdvanceAfterSnapshotInstall.
	genBefore := eng.applyGen
	_ = eng.AdvanceAfterSnapshotInstall(24, raftstore.LogPos{Index: 5, Term: 2}, raftstore.LogPos{Index: 5, Term: 2}, 1, "node-2")
	if eng.applyGen != genBefore+1 {
		t.Fatalf("applyGen did not bump")
	}
	_, err = eng.AckCommitWithResult(25, CommitAck{
		Incarnation: 1, ApplyGen: genBefore, Index: 1, Term: 1,
	})
	if err != nil {
		t.Fatalf("stale ApplyGen ack should be silently ignored, got err=%v", err)
	}
	if eng.Status(25).ConsumedIndex != 5 {
		t.Fatalf("stale ApplyGen ack mutated ConsumedIndex to %d", eng.Status(25).ConsumedIndex)
	}
}
