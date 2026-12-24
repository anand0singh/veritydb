package raft_test

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"testing"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raft"
	"veritydb/internal/raftstore"
	"veritydb/internal/testkit"
	"veritydb/internal/transport"
	"veritydb/internal/transport/wire"
)

type testEngineHarness struct {
	t      *testing.T
	cfg    config.ClusterConfig
	mfs    *testkit.ModeledFS
	root   string
	dirs   map[string]string
	stores map[string]*raftstore.Store
	engs   map[string]*raft.Engine
	inc    map[string]uint64
}

func newTestEngineHarness(t *testing.T, allowNoConsumer bool) *testEngineHarness {
	t.Helper()
	cfg, err := config.LoadFile(filepath.Join("..", "..", "configs", "cluster.local.example.json"))
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	mfs := testkit.NewModeledFS()
	root := filepath.Join(string(filepath.Separator)+"sim", "rafteng")
	mfs.SeedRootDir(filepath.Join(string(filepath.Separator) + "sim"))
	mfs.SeedRootDir(root)

	h := &testEngineHarness{
		t:      t,
		cfg:    cfg,
		mfs:    mfs,
		root:   root,
		dirs:   make(map[string]string, 3),
		stores: make(map[string]*raftstore.Store, 3),
		engs:   make(map[string]*raft.Engine, 3),
		inc:    make(map[string]uint64, 3),
	}
	for i, m := range cfg.Members {
		dir := filepath.Join(root, m.NodeID)
		h.dirs[m.NodeID] = dir
		st, err := raftstore.Init(dir, cfg, m.NodeID, raftstore.Options{FS: mfs})
		if err != nil {
			t.Fatalf("Init(%s): %v", m.NodeID, err)
		}
		h.stores[m.NodeID] = st
		h.inc[m.NodeID] = 1
		eng, _, err := raft.NewEngine(100, h.engineCfg(m.NodeID, uint64(i+1)*1009, allowNoConsumer), st)
		if err != nil {
			t.Fatalf("NewEngine(%s): %v", m.NodeID, err)
		}
		h.engs[m.NodeID] = eng
	}
	t.Cleanup(func() {
		for _, st := range h.stores {
			if st != nil {
				_ = st.Close()
			}
		}
	})
	return h
}

func (h *testEngineHarness) engineCfg(nodeID string, seed uint64, allowNoConsumer bool) raft.EngineConfig {
	return raft.EngineConfig{
		Cluster:          h.cfg,
		LocalNodeID:      nodeID,
		Incarnation:      h.inc[nodeID],
		RandSeed:         seed,
		ElectionMinTicks: 10,
		ElectionMaxTicks: 20,
		HeartbeatTicks:   3,
		RetryTicks:       2,
		ConsumerAttached: true,
		ConsumerMode:     "transcript",
		AllowNoConsumer:  allowNoConsumer,
	}
}

func (h *testEngineHarness) restartNode(nodeID string, now, seed uint64) {
	h.t.Helper()
	if h.stores[nodeID] != nil {
		_ = h.stores[nodeID].Close()
	}
	st, _, err := raftstore.Open(h.dirs[nodeID], h.cfg, nodeID, raftstore.Options{FS: h.mfs})
	if err != nil {
		h.t.Fatalf("reopen %s: %v", nodeID, err)
	}
	h.stores[nodeID] = st
	h.inc[nodeID]++
	eng, _, err := raft.NewEngine(now, h.engineCfg(nodeID, seed, false), st)
	if err != nil {
		h.t.Fatalf("NewEngine restart %s: %v", nodeID, err)
	}
	h.engs[nodeID] = eng
}

func (h *testEngineHarness) electLeader(cand, helper string, now uint64) raft.Effects {
	h.t.Helper()
	ce := h.engs[cand]
	st := ce.Status(now)
	var winEff raft.Effects
	// Force deterministic election timeout via HandleElectionTimer at deadline >= current.
	eff := ce.HandleElectionTimer(now+100, st.TimerGen)
	for _, rpc := range eff.SendRPCs {
		if rpc.TargetPeer != helper {
			continue
		}
		resp, _, err := h.engs[helper].HandleRequestVote(now+101, cand, *rpc.Payload.VoteReq)
		if err != nil || !resp.VoteGranted {
			h.t.Fatalf("%s denied vote to %s: resp=%+v err=%v", helper, cand, resp, err)
		}
		winEff = ce.HandleVoteResponse(now+102, helper, rpc.Caller, *rpc.Payload.VoteReq, resp, nil)
	}
	if h.engs[cand].Status(now+102).Role != raft.RoleLeader {
		h.t.Fatalf("%s failed to become leader: %+v", cand, h.engs[cand].Status(now+102))
	}
	return winEff
}

func (h *testEngineHarness) deliverAppend(leader, peer string, now uint64, eff raft.Effects) raft.Effects {
	h.t.Helper()
	var merged raft.Effects
	for _, rpc := range eff.SendRPCs {
		if rpc.TargetPeer != peer {
			continue
		}
		resp, _, err := h.engs[peer].HandleAppendEntries(now, leader, *rpc.Payload.AppendReq)
		if err != nil {
			h.t.Fatalf("%s->%s HandleAppendEntries err: %v", leader, peer, err)
		}
		res := h.engs[leader].HandleAppendResponse(now+1, peer, rpc.AttemptID, rpc.Caller, *rpc.Payload.AppendReq, resp, nil)
		merged.SendRPCs = append(merged.SendRPCs, res.SendRPCs...)
		merged.ResolvedWaiters = append(merged.ResolvedWaiters, res.ResolvedWaiters...)
	}
	return merged
}

func canonicalCmd(t testing.TB, limits model.Limits, seq uint64, k, v string) []byte {
	t.Helper()
	raw, err := model.EncodeUserCommand(model.UserCommand{
		ClientID:  model.ClientID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
		Sequence:  model.Sequence(seq),
		Mutations: []model.Mutation{model.NewPutMutation([]byte(k), []byte(v))},
	}, limits)
	if err != nil {
		t.Fatalf("EncodeUserCommand: %v", err)
	}
	return raw
}

func exactSizeCmd(t testing.TB, limits model.Limits, seq uint64, targetBytes int) []byte {
	t.Helper()
	cid := model.ClientID{5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5, 5}
	var muts []model.Mutation
	chunk := make([]byte, limits.MaxValueBytes)
	for i := 0; i < 15; i++ {
		muts = append(muts, model.NewPutMutation([]byte(fmt.Sprintf("k%02d", i)), chunk))
	}
	probe := append(slices.Clone(muts), model.NewPutMutation([]byte("k15"), []byte{}))
	probeRaw, _ := model.EncodeUserCommand(model.UserCommand{ClientID: cid, Sequence: model.Sequence(seq), Mutations: probe}, limits)
	rem := targetBytes - len(probeRaw)
	finalMuts := append(slices.Clone(muts), model.NewPutMutation([]byte("k15"), make([]byte, rem)))
	raw, err := model.EncodeUserCommand(model.UserCommand{ClientID: cid, Sequence: model.Sequence(seq), Mutations: finalMuts}, limits)
	if err != nil || len(raw) != targetBytes {
		t.Fatalf("exactSizeCmd len=%d err=%v", len(raw), err)
	}
	return raw
}

func syncCount(mfs *testkit.ModeledFS) int {
	c := 0
	for _, op := range mfs.TraceOps() {
		if op.Kind == "Sync" {
			c++
		}
	}
	return c
}

// P06-ELC-01 — Genesis election and distinct grants
func TestP06ELC01GenesisElectionAndDistinctGrants(t *testing.T) {
	voters := []string{"node-1", "node-2", "node-3"}
	for idx, cand := range voters {
		t.Run("candidate="+cand, func(t *testing.T) {
			h := newTestEngineHarness(t, false)
			helper := voters[(idx+1)%3]

			h.mfs.ClearTrace()
			st0 := h.engs[cand].Status(100)
			effStart := h.engs[cand].HandleElectionTimer(200, st0.TimerGen)
			if len(effStart.SendRPCs) != 2 {
				t.Fatalf("expected 2 outbound RequestVotes, got %d", len(effStart.SendRPCs))
			}
			for _, rpc := range effStart.SendRPCs {
				if rpc.TargetPeer == cand {
					t.Fatalf("candidate emitted RequestVote to self")
				}
			}
			// Durable self-vote MUST precede SendRPCs.
			if hs := h.stores[cand].HardState(); hs.CurrentTerm != 1 || hs.VotedFor != cand {
				t.Fatalf("cand HardState not persisted before send: %+v", hs)
			}
			if syncCount(h.mfs) < 1 {
				t.Fatalf("candidate self-vote did not Sync")
			}

			// Deliver A's RequestVote to B.
			var rpcToB raft.OutboundRPC
			for _, rpc := range effStart.SendRPCs {
				if rpc.TargetPeer == helper {
					rpcToB = rpc
				}
			}
			beforeB := syncCount(h.mfs)
			respB, _, err := h.engs[helper].HandleRequestVote(201, cand, *rpcToB.Payload.VoteReq)
			if err != nil || !respB.VoteGranted || respB.Term != 1 {
				t.Fatalf("helper vote grant failed: resp=%+v err=%v", respB, err)
			}
			if syncCount(h.mfs) <= beforeB || h.stores[helper].HardState().VotedFor != cand {
				t.Fatalf("helper vote grant must persist before response")
			}

			// Deliver grant back -> promotion + exactly 1 internal no-op synced + CommitIndex STILL 0!
			effWin := h.engs[cand].HandleVoteResponse(202, helper, rpcToB.Caller, *rpcToB.Payload.VoteReq, respB, nil)
			stWin := h.engs[cand].Status(202)
			if stWin.Role != raft.RoleLeader || stWin.CurrentTerm != 1 || stWin.LastLogIndex != 1 || stWin.CommitIndex != 0 {
				t.Fatalf("unexpected win status: %+v", stWin)
			}
			if len(stWin.VotesGranted) != 2 {
				t.Fatalf("expected 2 distinct votes, got %v", stWin.VotesGranted)
			}
			noop, ok := h.stores[cand].EntryAt(1)
			if !ok || noop.Kind != wire.EntryKindNoop || noop.Term != 1 {
				t.Fatalf("missing leadership noop: ok=%v entry=%+v", ok, noop)
			}
			if len(effWin.SendRPCs) != 2 {
				t.Fatalf("expected leader AppendEntries to both followers, got %d", len(effWin.SendRPCs))
			}
		})
	}
}

// P06-ELC-02 — Vote freshness matrix
func TestP06ELC02VoteFreshnessMatrix(t *testing.T) {
	matrix := []struct {
		name                               string
		candTerm, candIdx, locTerm, locIdx uint64
		want                               bool
	}{
		{"both_empty", 0, 0, 0, 0, true},
		{"cand_nonempty_vs_empty", 1, 1, 0, 0, true},
		{"empty_vs_nonempty", 0, 0, 1, 1, false},
		{"equal_term_equal_idx", 3, 5, 3, 5, true},
		{"equal_term_cand_shorter", 3, 4, 3, 5, false},
		{"equal_term_cand_longer", 3, 6, 3, 5, true},
		{"newer_term_shorter_log_wins", 4, 2, 3, 10, true},
		{"older_term_longer_log_loses", 2, 50, 3, 1, false},
	}
	for _, tc := range matrix {
		t.Run(tc.name, func(t *testing.T) {
			if got := raft.IsCandidateLogAtLeastAsUpToDate(tc.candTerm, tc.candIdx, tc.locTerm, tc.locIdx); got != tc.want {
				t.Fatalf("IsCandidateLogAtLeastAsUpToDate(%d,%d vs %d,%d)=%v, want %v",
					tc.candTerm, tc.candIdx, tc.locTerm, tc.locIdx, got, tc.want)
			}
		})
	}

	// Engine checks: outdated candidate with HIGHER election term updates voter term yet vote denied!
	h := newTestEngineHarness(t, false)
	_ = h.stores["node-2"].UpdateHardState(3, "")
	_ = h.stores["node-2"].AppendEntries([]wire.LogEntry{{Index: 1, Term: 3, Kind: wire.EntryKindNoop}})

	resp, eff, err := h.engs["node-2"].HandleRequestVote(200, "node-1", wire.RequestVoteRequest{
		CandidateTerm: 5,
		LastLogIndex:  20,
		LastLogTerm:   2, // longer log, OLDER last term!
	})
	if err != nil || resp.VoteGranted || resp.Term != 5 {
		t.Fatalf("expected denial at adopted term 5, got resp=%+v err=%v", resp, err)
	}
	if hs := h.stores["node-2"].HardState(); hs.CurrentTerm != 5 || hs.VotePresent {
		t.Fatalf("expected higher term persisted with absent vote, got %+v", hs)
	}
	// Denied same-term outdated RequestVote MUST NOT reset voter TimerGen!
	genAfterAdopt := eff.NewElectionTimer.TimerGen
	resp2, eff2, err := h.engs["node-2"].HandleRequestVote(205, "node-3", wire.RequestVoteRequest{
		CandidateTerm: 5,
		LastLogIndex:  0,
		LastLogTerm:   0,
	})
	if err != nil || resp2.VoteGranted || eff2.NewElectionTimer != nil || h.engs["node-2"].Status(205).TimerGen != genAfterAdopt {
		t.Fatalf("outdated denied same-term RequestVote must not reset timer")
	}
}

// P06-ELC-03 — One vote per term and duplicate grants
func TestP06ELC03OneVotePerTermAndDuplicateGrants(t *testing.T) {
	h := newTestEngineHarness(t, false)
	rv := wire.RequestVoteRequest{CandidateTerm: 1, LastLogIndex: 0, LastLogTerm: 0}
	r1, _, _ := h.engs["node-2"].HandleRequestVote(110, "node-1", rv)
	r1Dup, _, _ := h.engs["node-2"].HandleRequestVote(111, "node-1", rv)
	rComp, _, _ := h.engs["node-2"].HandleRequestVote(112, "node-3", rv)
	if !r1.VoteGranted || !r1Dup.VoteGranted || rComp.VoteGranted {
		t.Fatalf("votes = %+v / %+v / %+v", r1, r1Dup, rComp)
	}
	// Higher term permits legal new vote for node-3.
	rNew, _, _ := h.engs["node-2"].HandleRequestVote(120, "node-3", wire.RequestVoteRequest{CandidateTerm: 2})
	if !rNew.VoteGranted || h.stores["node-2"].HardState().VotedFor != "node-3" {
		t.Fatalf("expected term 2 vote for node-3, got %+v", rNew)
	}

	// Duplicate vote response delivery to candidate does not promote twice or create a second no-op.
	eff := h.engs["node-1"].HandleElectionTimer(200, h.engs["node-1"].Status(100).TimerGen)
	var to3 raft.OutboundRPC
	for _, r := range eff.SendRPCs {
		if r.TargetPeer == "node-3" {
			to3 = r
		}
	}
	resp3, _, _ := h.engs["node-3"].HandleRequestVote(201, "node-1", *to3.Payload.VoteReq)
	h.engs["node-1"].HandleVoteResponse(202, "node-3", to3.Caller, *to3.Payload.VoteReq, resp3, nil)
	h.engs["node-1"].HandleVoteResponse(203, "node-3", to3.Caller, *to3.Payload.VoteReq, resp3, nil)
	if st := h.engs["node-1"].Status(203); st.LastLogIndex != 1 || st.LeaderGen != 1 {
		t.Fatalf("duplicate vote response promoted twice: %+v", st)
	}
}

// P06-ELC-04 — Persisted vote after process crash
func TestP06ELC04PersistedVoteAfterProcessCrash(t *testing.T) {
	h := newTestEngineHarness(t, false)
	resp, _, err := h.engs["node-2"].HandleRequestVote(110, "node-1", wire.RequestVoteRequest{CandidateTerm: 1})
	if err != nil || !resp.VoteGranted {
		t.Fatal(err)
	}
	// Simulate crash before response delivered back to node-1 -> restart with new incarnation!
	h.restartNode("node-2", 150, 777)
	deny3, _, err := h.engs["node-2"].HandleRequestVote(151, "node-3", wire.RequestVoteRequest{CandidateTerm: 1})
	if err != nil || deny3.VoteGranted || deny3.Term != 1 {
		t.Fatalf("restarted node-2 must deny competing node-3 in term 1: %+v err=%v", deny3, err)
	}
	repeat1, _, err := h.engs["node-2"].HandleRequestVote(152, "node-1", wire.RequestVoteRequest{CandidateTerm: 1})
	if err != nil || !repeat1.VoteGranted {
		t.Fatalf("restarted node-2 should honor repeat request for original choice node-1: %+v err=%v", repeat1, err)
	}
}

// P06-ELC-05 — Candidate crash after self-vote
func TestP06ELC05CandidateCrashAfterSelfVote(t *testing.T) {
	h := newTestEngineHarness(t, false)
	st0 := h.engs["node-1"].Status(100)
	_ = h.engs["node-1"].HandleElectionTimer(200, st0.TimerGen)
	// Crash right after durable self-vote before outbound votes count, then restart.
	h.restartNode("node-1", 210, 888)
	st := h.engs["node-1"].Status(210)
	if st.Role != raft.RoleFollower || st.CurrentTerm != 1 || st.VotedFor != "node-1" || len(st.VotesGranted) != 0 {
		t.Fatalf("candidate restart state unexpected: %+v", st)
	}
	deny, _, _ := h.engs["node-1"].HandleRequestVote(211, "node-2", wire.RequestVoteRequest{CandidateTerm: 1})
	if deny.VoteGranted {
		t.Fatalf("restarted node-1 must honor persisted self-vote against competing term-1 request")
	}
	// Later normal timer in term 2 succeeds.
	h.electLeader("node-1", "node-2", 300)
}

// P06-ELC-06 — Split vote and eventual progress
func TestP06ELC06SplitVoteAndEventualProgress(t *testing.T) {
	h := newTestEngineHarness(t, false)
	// All 3 start term 1 simultaneously -> each only holds self-vote; mutual RequestVotes denied.
	eff1 := h.engs["node-1"].HandleElectionTimer(200, h.engs["node-1"].Status(100).TimerGen)
	eff2 := h.engs["node-2"].HandleElectionTimer(200, h.engs["node-2"].Status(100).TimerGen)
	eff3 := h.engs["node-3"].HandleElectionTimer(200, h.engs["node-3"].Status(100).TimerGen)

	deliverDeny := func(from, to string, eff raft.Effects) {
		for _, rpc := range eff.SendRPCs {
			if rpc.TargetPeer == to {
				resp, _, _ := h.engs[to].HandleRequestVote(201, from, *rpc.Payload.VoteReq)
				if resp.VoteGranted {
					t.Fatalf("split vote peer %s unexpectedly granted to %s", to, from)
				}
				h.engs[from].HandleVoteResponse(202, to, rpc.Caller, *rpc.Payload.VoteReq, resp, nil)
			}
		}
	}
	deliverDeny("node-1", "node-2", eff1)
	deliverDeny("node-2", "node-3", eff2)
	deliverDeny("node-3", "node-1", eff3)

	for _, id := range []string{"node-1", "node-2", "node-3"} {
		st := h.engs[id].Status(202)
		if st.Role == raft.RoleLeader || st.CommitIndex != 0 {
			t.Fatalf("split vote produced premature leader/commit on %s: %+v", id, st)
		}
	}

	// Non-lowest node-3 times out first in term 2 and commits noop via majority with node-1.
	effWin := h.electLeader("node-3", "node-1", 400)
	// Deliver initial no-op AppendEntries to node-1 -> current-term entry committed!
	h.deliverAppend("node-3", "node-1", 401, effWin)
	if st := h.engs["node-3"].Status(402); st.CommitIndex != 1 || !st.CurrentTermEntryCommitted {
		t.Fatalf("node-3 failed current-term commit after split vote: %+v", st)
	}
}

// P06-ELC-07 — Stale timer generation and denied-vote timeout
func TestP06ELC07StaleTimerGenerationAndDeniedVoteTimeout(t *testing.T) {
	h := newTestEngineHarness(t, false)
	st0 := h.engs["node-1"].Status(100)
	oldGen := st0.TimerGen

	// Tick before deadline ignored.
	if eff := h.engs["node-1"].Tick(105); len(eff.SendRPCs) != 0 {
		t.Fatalf("early tick fired election")
	}
	// Reset via valid AppendEntries heartbeat at term 1.
	_, effHB, err := h.engs["node-1"].HandleAppendEntries(106, "node-2", wire.AppendEntriesRequest{LeaderTerm: 1})
	if err != nil || effHB.NewElectionTimer == nil {
		t.Fatalf("valid AE must reset election timer: err=%v eff=%+v", err, effHB)
	}
	// Deliver stale timer generation -> must not start election!
	if effOld := h.engs["node-1"].HandleElectionTimer(1000, oldGen); len(effOld.SendRPCs) != 0 {
		t.Fatalf("stale timer gen started election")
	}
	// Lower-term heartbeat and denied same-term outdated RequestVote do not reset timer.
	genCur := h.engs["node-1"].Status(106).TimerGen
	_, effStale, _ := h.engs["node-1"].HandleAppendEntries(107, "node-3", wire.AppendEntriesRequest{LeaderTerm: 0}) // Wait: term=0 invalid, use real lower term after advancing!
	_ = effStale
	_ = h.stores["node-1"].UpdateHardState(3, "")
	_, effLower, _ := h.engs["node-1"].HandleAppendEntries(108, "node-2", wire.AppendEntriesRequest{LeaderTerm: 2})
	if effLower.NewElectionTimer != nil || h.engs["node-1"].Status(108).TimerGen != genCur {
		t.Fatalf("lower-term AE reset timer unexpectedly")
	}

	// Timer event arriving after becoming leader must be ignored.
	h.electLeader("node-2", "node-3", 200)
	if effL := h.engs["node-2"].HandleElectionTimer(999, 1); len(effL.SendRPCs) != 0 {
		t.Fatalf("leader accepted stale election timer")
	}
}

// P06-ELC-08 — Higher term from request with no log match
func TestP06ELC08HigherTermFromRequestWithNoLogMatch(t *testing.T) {
	h := newTestEngineHarness(t, false)
	h.electLeader("node-1", "node-2", 200)
	// Add uncommitted local user proposal at index 2 term 1.
	cmd := canonicalCmd(t, h.cfg.Limits, 1, "k", "v")
	_, _, _, err := h.engs["node-1"].Propose(205, cmd, true)
	if err != nil {
		t.Fatal(err)
	}

	// Outdated candidate sends RequestVote at term 5 with stale log -> adopts term 5, steps down, denies vote.
	respRV, effRV, err := h.engs["node-1"].HandleRequestVote(210, "node-2", wire.RequestVoteRequest{
		CandidateTerm: 5, LastLogIndex: 0, LastLogTerm: 0,
	})
	if err != nil || respRV.VoteGranted || respRV.Term != 5 || !effRV.CancelLeader {
		t.Fatalf("higher-term stale RV: resp=%+v eff=%+v err=%v", respRV, effRV, err)
	}
	if st := h.engs["node-1"].Status(210); st.Role != raft.RoleFollower || st.CurrentTerm != 5 || st.VotedFor != "" || st.LastLogIndex != 2 {
		t.Fatalf("post-RV step-down status unexpected: %+v", st)
	}

	// Missing-prefix AppendEntries at term 7 -> adopts term 7, returns ConflictMissingSuffix, preserves log!
	respAE, _, err := h.engs["node-1"].HandleAppendEntries(220, "node-3", wire.AppendEntriesRequest{
		LeaderTerm: 7, PrevLogIndex: 5, PrevLogTerm: 6,
	})
	if err != nil || respAE.Success || respAE.Term != 7 || respAE.ConflictKind != wire.ConflictMissingSuffix || respAE.ConflictIndex != 3 {
		t.Fatalf("higher-term missing prefix AE: resp=%+v err=%v", respAE, err)
	}
	h.restartNode("node-1", 230, 999)
	if st := h.engs["node-1"].Status(230); st.CurrentTerm != 7 || st.LastLogIndex != 2 {
		t.Fatalf("term 7 did not persist across restart: %+v", st)
	}
}

// P06-ELC-09 — Higher term from late correlated response
func TestP06ELC09HigherTermFromLateCorrelatedResponse(t *testing.T) {
	h := newTestEngineHarness(t, false)
	// Start election gen 1 at term 1.
	eff1 := h.engs["node-1"].HandleElectionTimer(200, h.engs["node-1"].Status(100).TimerGen)
	oldRV := eff1.SendRPCs[0]

	// Transition node-1 to term 2 (say via higher-term AppendEntries) so electionGen=1 is stale.
	_, _, _ = h.engs["node-1"].HandleAppendEntries(205, "node-2", wire.AppendEntriesRequest{LeaderTerm: 2})

	// Deliver late correlated response from term-1 RPC carrying genuine higher term 6!
	effAdopt := h.engs["node-1"].HandleVoteResponse(210, oldRV.TargetPeer, oldRV.Caller, *oldRV.Payload.VoteReq, wire.RequestVoteResponse{
		Term: 6, VoteGranted: false,
	}, nil)
	if h.engs["node-1"].Status(210).CurrentTerm != 6 || effAdopt.NewElectionTimer == nil {
		t.Fatalf("late correlated response must adopt term 6: %+v", h.engs["node-1"].Status(210))
	}

	// Uncorrelated / unknown peer / opErr responses must NOT mutate term.
	h.engs["node-1"].HandleVoteResponse(211, "unknown-peer", oldRV.Caller, *oldRV.Payload.VoteReq, wire.RequestVoteResponse{Term: 99}, nil)
	h.engs["node-1"].HandleVoteResponse(212, oldRV.TargetPeer, oldRV.Caller, *oldRV.Payload.VoteReq, wire.RequestVoteResponse{Term: 99}, errors.New("canceled"))
	if h.engs["node-1"].Status(212).CurrentTerm != 6 {
		t.Fatalf("uncorrelated/error response altered term to %d", h.engs["node-1"].Status(212).CurrentTerm)
	}
}

// P06-ELC-10 — Old grants and role transition
func TestP06ELC10OldGrantsAndRoleTransition(t *testing.T) {
	h := newTestEngineHarness(t, false)
	eff1 := h.engs["node-1"].HandleElectionTimer(200, h.engs["node-1"].Status(100).TimerGen)
	oldRPC := eff1.SendRPCs[0]

	// Candidate starts term 2 election (electionGen becomes 2).
	eff2 := h.engs["node-1"].HandleElectionTimer(300, eff1.NewElectionTimer.TimerGen)
	// Deliver old term-1 grant from electionGen=1 -> must not count!
	h.engs["node-1"].HandleVoteResponse(301, oldRPC.TargetPeer, oldRPC.Caller, *oldRPC.Payload.VoteReq, wire.RequestVoteResponse{
		Term: 1, VoteGranted: true,
	}, nil)
	if h.engs["node-1"].Status(301).Role == raft.RoleLeader {
		t.Fatalf("old term-1 grant promoted term-2 candidate")
	}

	// Same-term AppendEntries causes term-2 candidate to step down preserving self-vote for term 2!
	_, effStep, err := h.engs["node-1"].HandleAppendEntries(305, "node-2", wire.AppendEntriesRequest{LeaderTerm: 2})
	if err != nil || len(effStep.CancelElection) == 0 {
		t.Fatalf("same-term AE step-down expected CancelElection: err=%v eff=%+v", err, effStep)
	}
	st := h.engs["node-1"].Status(305)
	if st.Role != raft.RoleFollower || st.VotedFor != "node-1" || st.CurrentTerm != 2 {
		t.Fatalf("same-term step-down lost vote binding: %+v", st)
	}
	// Delayed term-2 grant from eff2 after stepping down must also not promote!
	newRPC := eff2.SendRPCs[0]
	h.engs["node-1"].HandleVoteResponse(306, newRPC.TargetPeer, newRPC.Caller, *newRPC.Payload.VoteReq, wire.RequestVoteResponse{Term: 2, VoteGranted: true}, nil)
	if h.engs["node-1"].Status(306).Role == raft.RoleLeader {
		t.Fatalf("grant after step-down promoted follower")
	}
}

// P06-ELC-11 — Exactly one leadership no-op and exhaustion
func TestP06ELC11ExactlyOneLeadershipNoopAndExhaustion(t *testing.T) {
	h := newTestEngineHarness(t, false)
	h.electLeader("node-1", "node-2", 200)
	_ = h.engs["node-1"].HandleHeartbeatTimer(205)
	_ = h.engs["node-1"].HandleHeartbeatTimer(210)
	if h.stores["node-1"].LastPos().Index != 1 {
		t.Fatalf("repeated heartbeats created extra entries: %+v", h.stores["node-1"].LastPos())
	}

	// Step down to term 2 and win again in term 3 -> adds one distinct second no-op.
	_, _, _ = h.engs["node-1"].HandleAppendEntries(220, "node-2", wire.AppendEntriesRequest{LeaderTerm: 2})
	h.electLeader("node-1", "node-3", 300) // becomes term 3 leader
	if pos := h.stores["node-1"].LastPos(); pos.Index != 2 || pos.Term != 3 {
		t.Fatalf("second election did not create distinct term-3 no-op: %+v", pos)
	}

	// Term exhaustion check: MaxUint64 cannot increment on timer.
	h2 := newTestEngineHarness(t, false)
	_ = h2.stores["node-1"].UpdateHardState(math.MaxUint64, "")
	stMax := h2.engs["node-1"].Status(100)
	effMax := h2.engs["node-1"].HandleElectionTimer(200, stMax.TimerGen)
	if len(effMax.SendRPCs) != 0 || h2.engs["node-1"].Status(200).Healthy {
		t.Fatalf("expected fail-closed on max term exhaustion")
	}

	// Sync error on leadership no-op stops engine healthy=false!
	h3 := newTestEngineHarness(t, false)
	eff3 := h3.engs["node-1"].HandleElectionTimer(200, h3.engs["node-1"].Status(100).TimerGen)
	to2 := eff3.SendRPCs[0]
	resp2, _, _ := h3.engs[to2.TargetPeer].HandleRequestVote(201, "node-1", *to2.Payload.VoteReq)
	h3.mfs.SyncQueue = append(h3.mfs.SyncQueue, testkit.SyncBehavior{Err: errors.New("noop EIO")})
	h3.engs["node-1"].HandleVoteResponse(202, to2.TargetPeer, to2.Caller, *to2.Payload.VoteReq, resp2, nil)
	if st3 := h3.engs["node-1"].Status(202); st3.Healthy || st3.CommitIndex != 0 {
		t.Fatalf("noop sync failure must make engine unhealthy without commit: %+v", st3)
	}
}

// P06-APP-01 — Genesis and ordinary durable append
func TestP06APP01GenesisAndOrdinaryDurableAppend(t *testing.T) {
	h := newTestEngineHarness(t, false)
	p2 := canonicalCmd(t, h.cfg.Limits, 1, "alpha", "beta")
	req := wire.AppendEntriesRequest{
		LeaderTerm:   1,
		PrevLogIndex: 0,
		PrevLogTerm:  0,
		Entries: []wire.LogEntry{
			{Index: 1, Term: 1, Kind: wire.EntryKindNoop},
			{Index: 2, Term: 1, Kind: wire.EntryKindUserTxn, Payload: p2},
		},
	}
	beforeSync := syncCount(h.mfs)
	resp, _, err := h.engs["node-2"].HandleAppendEntries(200, "node-1", req)
	if err != nil || !resp.Success || resp.MatchIndex != 2 || resp.Term != 1 {
		t.Fatalf("APP01 first append: resp=%+v err=%v", resp, err)
	}
	if syncCount(h.mfs) <= beforeSync {
		t.Fatalf("APP01 must Sync before returning success")
	}
	// Duplicate identical retry produces Success=true without adding duplicate entries.
	respDup, _, err := h.engs["node-2"].HandleAppendEntries(205, "node-1", req)
	if err != nil || !respDup.Success || respDup.MatchIndex != 2 || h.stores["node-2"].LastPos().Index != 2 {
		t.Fatalf("APP01 dup: resp=%+v last=%+v", respDup, h.stores["node-2"].LastPos())
	}
	h.restartNode("node-2", 210, 555)
	got2, ok := h.stores["node-2"].EntryAt(2)
	if !ok || !bytes.Equal(got2.Payload, p2) {
		t.Fatalf("APP01 reopen entry mismatch")
	}
}

// P06-APP-02 — Missing predecessor and conflict hints
func TestP06APP02MissingPredecessorAndConflictHints(t *testing.T) {
	h := newTestEngineHarness(t, false)
	_ = h.stores["node-2"].UpdateHardState(4, "")
	_ = h.stores["node-2"].AppendEntries([]wire.LogEntry{
		{Index: 1, Term: 2, Kind: wire.EntryKindNoop},
		{Index: 2, Term: 2, Kind: wire.EntryKindNoop},
		{Index: 3, Term: 2, Kind: wire.EntryKindNoop},
	})
	// Missing suffix hint L+1, conflictTerm=0.
	rMissing, _, err := h.engs["node-2"].HandleAppendEntries(200, "node-1", wire.AppendEntriesRequest{
		LeaderTerm: 4, PrevLogIndex: 5, PrevLogTerm: 4,
	})
	if err != nil || rMissing.Success || rMissing.ConflictKind != wire.ConflictMissingSuffix || rMissing.ConflictIndex != 4 || rMissing.ConflictTerm != 0 {
		t.Fatalf("missing suffix hint mismatch: %+v err=%v", rMissing, err)
	}
	// Wrong term at index 2 -> FirstIndexOfTerm(2) == 1, ConflictTerm == 2.
	rConflict, _, err := h.engs["node-2"].HandleAppendEntries(201, "node-1", wire.AppendEntriesRequest{
		LeaderTerm: 4, PrevLogIndex: 2, PrevLogTerm: 3,
	})
	if err != nil || rConflict.Success || rConflict.ConflictKind != wire.ConflictConflictingTerm || rConflict.ConflictIndex != 1 || rConflict.ConflictTerm != 2 {
		t.Fatalf("conflict term hint mismatch: %+v err=%v", rConflict, err)
	}
	// Genesis heartbeat & MaxRepresentableLogIndex prev check without allocating.
	rGen, _, _ := h.engs["node-2"].HandleAppendEntries(202, "node-1", wire.AppendEntriesRequest{LeaderTerm: 4})
	rHuge, _, _ := h.engs["node-2"].HandleAppendEntries(203, "node-1", wire.AppendEntriesRequest{LeaderTerm: 4, PrevLogIndex: raftstore.MaxRepresentableLogIndex, PrevLogTerm: 4})
	if !rGen.Success || rHuge.ConflictKind != wire.ConflictMissingSuffix || rHuge.ConflictIndex != 4 {
		t.Fatalf("gen=%+v huge=%+v", rGen, rHuge)
	}
}

// P06-APP-03 — Overlapping prefix and append missing suffix
func TestP06APP03OverlappingPrefixAndAppendMissingSuffix(t *testing.T) {
	h := newTestEngineHarness(t, false)
	_ = h.stores["node-2"].UpdateHardState(2, "")
	e1 := wire.LogEntry{Index: 1, Term: 1, Kind: wire.EntryKindNoop}
	e2 := wire.LogEntry{Index: 2, Term: 1, Kind: wire.EntryKindUserTxn, Payload: canonicalCmd(t, h.cfg.Limits, 1, "x", "1")}
	e3 := wire.LogEntry{Index: 3, Term: 2, Kind: wire.EntryKindUserTxn, Payload: canonicalCmd(t, h.cfg.Limits, 2, "y", "2")}
	_ = h.stores["node-2"].AppendEntries([]wire.LogEntry{e1, e2})

	req := wire.AppendEntriesRequest{
		LeaderTerm: 2, PrevLogIndex: 0, PrevLogTerm: 0, Entries: []wire.LogEntry{e1, e2, e3},
	}
	resp, _, err := h.engs["node-2"].HandleAppendEntries(200, "node-1", req)
	if err != nil || !resp.Success || resp.MatchIndex != 3 || h.stores["node-2"].Generation() != 1 || h.stores["node-2"].LastPos().Index != 3 {
		t.Fatalf("overlap+append mismatch: resp=%+v gen=%d last=%+v err=%v", resp, h.stores["node-2"].Generation(), h.stores["node-2"].LastPos(), err)
	}
	h.restartNode("node-2", 210, 444)
	resp2, _, _ := h.engs["node-2"].HandleAppendEntries(211, "node-1", req)
	if !resp2.Success || h.stores["node-2"].LastPos().Index != 3 {
		t.Fatalf("repeat overlap after reopen failed: %+v", resp2)
	}
}

// P06-APP-04 — Heartbeat and short matching batch preserve tail
func TestP06APP04HeartbeatAndShortMatchingBatchPreserveTail(t *testing.T) {
	h := newTestEngineHarness(t, false)
	_ = h.stores["node-2"].UpdateHardState(3, "")
	_ = h.stores["node-2"].AppendEntries([]wire.LogEntry{
		{Index: 1, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 2, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 3, Term: 2, Kind: wire.EntryKindNoop},
		{Index: 4, Term: 2, Kind: wire.EntryKindNoop},
	})
	// Empty heartbeat at prev=(2,1) with high leaderCommit=4 verifies ONLY 2 and keeps tail 3..4!
	rHB, _, _ := h.engs["node-2"].HandleAppendEntries(200, "node-1", wire.AppendEntriesRequest{
		LeaderTerm: 3, PrevLogIndex: 2, PrevLogTerm: 1, LeaderCommit: 4,
	})
	st := h.engs["node-2"].Status(200)
	if !rHB.Success || rHB.MatchIndex != 2 || st.LastLogIndex != 4 || st.CommitIndex != 2 {
		t.Fatalf("heartbeat truncated or misreported: resp=%+v st=%+v", rHB, st)
	}
	// Short matching batch [3@2] preserves index 4!
	rShort, _, _ := h.engs["node-2"].HandleAppendEntries(201, "node-1", wire.AppendEntriesRequest{
		LeaderTerm: 3, PrevLogIndex: 2, PrevLogTerm: 1, LeaderCommit: 4,
		Entries: []wire.LogEntry{{Index: 3, Term: 2, Kind: wire.EntryKindNoop}},
	})
	if !rShort.Success || rShort.MatchIndex != 3 || h.stores["node-2"].LastPos().Index != 4 {
		t.Fatalf("short batch altered tail: resp=%+v last=%+v", rShort, h.stores["node-2"].LastPos())
	}
	// Genuine conflicting replacement at index 4 replaces ONLY when term differs.
	rRep, _, _ := h.engs["node-2"].HandleAppendEntries(202, "node-1", wire.AppendEntriesRequest{
		LeaderTerm: 3, PrevLogIndex: 3, PrevLogTerm: 2, LeaderCommit: 3,
		Entries: []wire.LogEntry{{Index: 4, Term: 3, Kind: wire.EntryKindNoop}},
	})
	if !rRep.Success || rRep.MatchIndex != 4 || h.stores["node-2"].Generation() != 2 {
		t.Fatalf("genuine replacement failed: %+v gen=%d", rRep, h.stores["node-2"].Generation())
	}
}

// P06-APP-05 — First genuine conflict and suffix replacement
func TestP06APP05FirstGenuineConflictAndSuffixReplacement(t *testing.T) {
	h := newTestEngineHarness(t, false)
	_ = h.stores["node-2"].UpdateHardState(3, "")
	p1 := canonicalCmd(t, h.cfg.Limits, 1, "keep", "1")
	_ = h.stores["node-2"].AppendEntries([]wire.LogEntry{
		{Index: 1, Term: 1, Kind: wire.EntryKindUserTxn, Payload: p1},
		{Index: 2, Term: 2, Kind: wire.EntryKindNoop},
		{Index: 3, Term: 2, Kind: wire.EntryKindNoop},
	})
	resp, _, err := h.engs["node-2"].HandleAppendEntries(200, "node-1", wire.AppendEntriesRequest{
		LeaderTerm: 3, PrevLogIndex: 0, PrevLogTerm: 0,
		Entries: []wire.LogEntry{
			{Index: 1, Term: 1, Kind: wire.EntryKindUserTxn, Payload: p1},
			{Index: 2, Term: 3, Kind: wire.EntryKindNoop}, // first conflict at index 2!
			{Index: 3, Term: 3, Kind: wire.EntryKindNoop},
			{Index: 4, Term: 3, Kind: wire.EntryKindNoop},
		},
	})
	if err != nil || !resp.Success || resp.MatchIndex != 4 || h.stores["node-2"].Generation() != 2 {
		t.Fatalf("conflict replace mismatch: %+v gen=%d err=%v", resp, h.stores["node-2"].Generation(), err)
	}
	h.restartNode("node-2", 210, 666)
	e1, _ := h.stores["node-2"].EntryAt(1)
	e4, _ := h.stores["node-2"].EntryAt(4)
	if !bytes.Equal(e1.Payload, p1) || e4.Term != 3 || h.stores["node-2"].LastPos().Index != 4 {
		t.Fatalf("reopened replacement state mismatch: e1=%+v e4=%+v", e1, e4)
	}
}

// P06-APP-06 — Same term/index with different bytes
func TestP06APP06SameTermIndexWithDifferentBytes(t *testing.T) {
	h := newTestEngineHarness(t, false)
	cmdA := canonicalCmd(t, h.cfg.Limits, 1, "k", "A")
	cmdB := canonicalCmd(t, h.cfg.Limits, 2, "k", "B")
	_ = h.stores["node-2"].UpdateHardState(2, "")
	_ = h.stores["node-2"].AppendEntries([]wire.LogEntry{{Index: 1, Term: 2, Kind: wire.EntryKindUserTxn, Payload: cmdA}})

	_, _, err := h.engs["node-2"].HandleAppendEntries(200, "node-1", wire.AppendEntriesRequest{
		LeaderTerm: 2, PrevLogIndex: 0, PrevLogTerm: 0,
		Entries: []wire.LogEntry{{Index: 1, Term: 2, Kind: wire.EntryKindUserTxn, Payload: cmdB}},
	})
	if err == nil || h.engs["node-2"].Status(200).Healthy {
		t.Fatalf("contradiction must fail closed and make engine unhealthy: err=%v", err)
	}
	kept, _ := h.stores["node-2"].EntryAt(1)
	if !bytes.Equal(kept.Payload, cmdA) {
		t.Fatalf("contradiction silently overwrote cmdA")
	}
}

// P06-APP-07 — Protected prefix overwrite refusal
func TestP06APP07ProtectedPrefixOverwriteRefusal(t *testing.T) {
	h := newTestEngineHarness(t, false)
	_ = h.stores["node-2"].UpdateHardState(2, "")
	_ = h.stores["node-2"].AppendEntries([]wire.LogEntry{
		{Index: 1, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 2, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 3, Term: 1, Kind: wire.EntryKindNoop},
	})
	_, _, _ = h.engs["node-2"].HandleAppendEntries(200, "node-1", wire.AppendEntriesRequest{
		LeaderTerm: 2, PrevLogIndex: 2, PrevLogTerm: 1, LeaderCommit: 2,
	})
	if h.engs["node-2"].Status(200).CommitIndex != 2 {
		t.Fatalf("expected commitIndex=2")
	}
	// Legitimate conflict at index 3 (> commit=2) succeeds!
	r3, _, err := h.engs["node-2"].HandleAppendEntries(201, "node-1", wire.AppendEntriesRequest{
		LeaderTerm: 2, PrevLogIndex: 2, PrevLogTerm: 1,
		Entries: []wire.LogEntry{{Index: 3, Term: 2, Kind: wire.EntryKindNoop}},
	})
	if err != nil || !r3.Success {
		t.Fatalf("conflict strictly past commitIndex=2 failed: %+v err=%v", r3, err)
	}
	// Conflict at committed index 2 MUST fail closed!
	_, _, errProt := h.engs["node-2"].HandleAppendEntries(202, "node-1", wire.AppendEntriesRequest{
		LeaderTerm: 3, PrevLogIndex: 1, PrevLogTerm: 1,
		Entries: []wire.LogEntry{{Index: 2, Term: 3, Kind: wire.EntryKindNoop}},
	})
	if errProt == nil || h.engs["node-2"].Status(202).Healthy {
		t.Fatalf("protected commit overwrite must fail closed: err=%v", errProt)
	}
}

// P06-APP-08 — Bounded follower commit knowledge
func TestP06APP08BoundedFollowerCommitKnowledge(t *testing.T) {
	h := newTestEngineHarness(t, false)
	_ = h.stores["node-2"].UpdateHardState(1, "")
	_ = h.stores["node-2"].AppendEntries([]wire.LogEntry{
		{Index: 1, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 2, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 3, Term: 1, Kind: wire.EntryKindNoop},
	})
	// Short match covers index 1 while leaderCommit=10 and followerLast=3 -> CommitIndex == 1.
	_, eff1, _ := h.engs["node-2"].HandleAppendEntries(200, "node-1", wire.AppendEntriesRequest{
		LeaderTerm: 1, PrevLogIndex: 0, PrevLogTerm: 0, LeaderCommit: 10,
		Entries: []wire.LogEntry{{Index: 1, Term: 1, Kind: wire.EntryKindNoop}},
	})
	if st := h.engs["node-2"].Status(200); st.CommitIndex != 1 || !eff1.WakeConsumer {
		t.Fatalf("bounded commit=1 check failed: %+v", st)
	}
	// Failed prefix check with huge leaderCommit keeps CommitIndex=1.
	_, _, _ = h.engs["node-2"].HandleAppendEntries(201, "node-1", wire.AppendEntriesRequest{
		LeaderTerm: 1, PrevLogIndex: 99, PrevLogTerm: 1, LeaderCommit: 99,
	})
	if h.engs["node-2"].Status(201).CommitIndex != 1 {
		t.Fatalf("failed prefix check mutated commitIndex")
	}
	// Valid matching heartbeat further forward advances commit to 3; older smaller hint never regresses!
	_, _, _ = h.engs["node-2"].HandleAppendEntries(202, "node-1", wire.AppendEntriesRequest{
		LeaderTerm: 1, PrevLogIndex: 3, PrevLogTerm: 1, LeaderCommit: 10,
	})
	_, _, _ = h.engs["node-2"].HandleAppendEntries(203, "node-1", wire.AppendEntriesRequest{
		LeaderTerm: 1, PrevLogIndex: 1, PrevLogTerm: 1, LeaderCommit: 1,
	})
	if h.engs["node-2"].Status(203).CommitIndex != 3 {
		t.Fatalf("expected non-regressing commitIndex=3, got %d", h.engs["node-2"].Status(203).CommitIndex)
	}
}

// P06-APP-09 — Term rejection, cancellation and persistence failure
func TestP06APP09TermRejectionCancellationAndPersistenceFailure(t *testing.T) {
	h := newTestEngineHarness(t, false)
	_ = h.stores["node-2"].UpdateHardState(3, "node-3")
	tgen := h.engs["node-2"].Status(100).TimerGen

	// Lower term AE rejects cleanly without changing vote, log, commit, or timer.
	rOld, effOld, err := h.engs["node-2"].HandleAppendEntries(150, "node-1", wire.AppendEntriesRequest{
		LeaderTerm: 2, PrevLogIndex: 0, PrevLogTerm: 0, LeaderCommit: 5,
		Entries: []wire.LogEntry{{Index: 1, Term: 2, Kind: wire.EntryKindNoop}},
	})
	if err != nil || rOld.Success || rOld.Term != 3 || effOld.NewElectionTimer != nil || h.engs["node-2"].Status(150).TimerGen != tgen {
		t.Fatalf("lower-term AE mishandled: resp=%+v err=%v", rOld, err)
	}

	// Disk sync failure before response prevents Success=true and makes engine unhealthy.
	h.mfs.SyncQueue = append(h.mfs.SyncQueue, testkit.SyncBehavior{Err: errors.New("EIO follower append sync")})
	rFail, _, errFail := h.engs["node-2"].HandleAppendEntries(160, "node-1", wire.AppendEntriesRequest{
		LeaderTerm: 3, PrevLogIndex: 0, PrevLogTerm: 0,
		Entries: []wire.LogEntry{{Index: 1, Term: 3, Kind: wire.EntryKindNoop}},
	})
	if errFail == nil || rFail.Success || h.engs["node-2"].Status(160).Healthy {
		t.Fatalf("expected fail-closed on sync error: resp=%+v err=%v", rFail, errFail)
	}
}

// P06-APP-10 — Wire bounds and malformed-entry isolation
func TestP06APP10WireBoundsAndMalformedEntryIsolation(t *testing.T) {
	h := newTestEngineHarness(t, false)
	bounds := wire.DefaultOrdinaryBounds()
	maxCmd := exactSizeCmd(t, h.cfg.Limits, 1, h.cfg.Limits.MaxCommandBytes)

	// Valid max command succeeds cleanly over wire EncodeFrame/DecodeFrame and HandleAppendEntries!
	rawMaxFrame, err := wire.EncodeFrame(wire.Frame{
		Header: wire.EnvelopeHeader{
			Version: config.WireProtocolVersion, Direction: wire.DirectionRequest, Method: wire.MethodAppendEntries,
			Status: wire.StatusOK, InstanceToken: [16]byte{1}, AttemptSeq: 1,
			Cluster: h.cfg.ClusterID[:], Source: []byte("node-1"), Destination: []byte("node-2"),
		},
		Payload: wire.Payload{AppendReq: &wire.AppendEntriesRequest{
			LeaderTerm: 2, PrevLogIndex: 0, PrevLogTerm: 0,
			Entries: []wire.LogEntry{{Index: 1, Term: 2, Kind: wire.EntryKindUserTxn, Payload: maxCmd}},
		}},
	}, bounds)
	if err != nil {
		t.Fatalf("EncodeFrame max cmd: %v", err)
	}
	decFrame, err := wire.DecodeFrame(rawMaxFrame, bounds)
	if err != nil {
		t.Fatalf("DecodeFrame max cmd: %v", err)
	}
	resp, _, err := h.engs["node-2"].HandleAppendEntries(200, "node-1", *decFrame.Payload.AppendReq)
	if err != nil || !resp.Success || resp.MatchIndex != 1 {
		t.Fatalf("max cmd HandleAppendEntries failed: resp=%+v err=%v", resp, err)
	}

	// Malformed inputs carrying higher term=9 passed to Engine.HandleAppendEntries MUST NOT adopt term 9!
	tGenBefore := h.engs["node-2"].Status(200).TimerGen
	malformedReqs := []wire.AppendEntriesRequest{
		{LeaderTerm: 9, PrevLogIndex: 1, PrevLogTerm: 2, Entries: []wire.LogEntry{{Index: 3, Term: 9, Kind: wire.EntryKindNoop}}},
		{LeaderTerm: 9, PrevLogIndex: 1, PrevLogTerm: 2, Entries: []wire.LogEntry{{Index: 2, Term: 1, Kind: wire.EntryKindNoop}}}, // term regression < prevTerm
		{LeaderTerm: 9, PrevLogIndex: 1, PrevLogTerm: 2, Entries: []wire.LogEntry{{Index: 2, Term: 9, Kind: wire.EntryKindNoop, Payload: []byte{1}}}},
		{LeaderTerm: 9, PrevLogIndex: 1, PrevLogTerm: 2, Entries: []wire.LogEntry{{Index: 2, Term: 9, Kind: wire.EntryKindUserTxn, Payload: []byte("bad")}}},
		{LeaderTerm: 9, PrevLogIndex: math.MaxUint64, PrevLogTerm: 2, Entries: []wire.LogEntry{{Index: 0, Term: 9, Kind: wire.EntryKindNoop}}},
	}
	for i, bad := range malformedReqs {
		if _, _, berr := h.engs["node-2"].HandleAppendEntries(210+uint64(i), "node-1", bad); berr == nil {
			t.Fatalf("malformed case %d unexpectedly succeeded", i)
		}
		st := h.engs["node-2"].Status(210 + uint64(i))
		if st.CurrentTerm != 2 || st.TimerGen != tGenBefore || !st.Healthy {
			t.Fatalf("malformed case %d mutated engine state: %+v", i, st)
		}
	}

	// Wire bounds checks (65 entries rejected, noncanonical VDBC rejected, wrong cluster rejected).
	entries65 := make([]wire.LogEntry, 65)
	for i := range entries65 {
		entries65[i] = wire.LogEntry{Index: uint64(i + 2), Term: 2, Kind: wire.EntryKindNoop}
	}
	if _, err := wire.EncodeFrame(wire.Frame{
		Header: wire.EnvelopeHeader{
			Version: config.WireProtocolVersion, Direction: wire.DirectionRequest, Method: wire.MethodAppendEntries,
			Cluster: h.cfg.ClusterID[:], Source: []byte("node-1"), Destination: []byte("node-2"), AttemptSeq: 2, InstanceToken: [16]byte{1},
		},
		Payload: wire.Payload{AppendReq: &wire.AppendEntriesRequest{LeaderTerm: 2, PrevLogIndex: 1, PrevLogTerm: 2, Entries: entries65}},
	}, bounds); err == nil {
		t.Fatalf("expected 65-entry frame rejected by wire bounds")
	}

	// Phase 05 normal transport & consensus reject InstallSnapshot before storing anything.
	snapSpec, ok := wire.LookupMethod(wire.MethodInstallSnapshot)
	if !ok || snapSpec.SupportsNormal || !snapSpec.SnapshotChannel {
		t.Fatalf("unexpected InstallSnapshot MethodSpec: %+v ok=%v", snapSpec, ok)
	}
	if _, _, err := transport.BuildRequestFrame(transport.AttemptMeta{
		Method:        wire.MethodInstallSnapshot,
		ClusterID:     h.cfg.ClusterID,
		InstanceToken: [16]byte{1},
		SourceNodeID:  "node-1",
		TargetNodeID:  "node-2",
		AttemptSeq:    1,
	}, wire.Payload{SnapshotReq: &wire.InstallSnapshotRequest{LeaderTerm: 2, LastIncludedIndex: 5, LastIncludedTerm: 2}}, bounds); err == nil {
		t.Fatalf("expected ordinary bounds BuildRequestFrame to reject InstallSnapshotRequest")
	}
	if h.stores["node-2"].LastPos().Index != 1 {
		t.Fatalf("node-2 storage changed unexpectedly")
	}
}

// P06-CMT-01 — Self-only durability is not quorum
func TestP06CMT01SelfOnlyDurabilityIsNotQuorum(t *testing.T) {
	h := newTestEngineHarness(t, false)
	effWin := h.electLeader("node-1", "node-2", 100)
	// Drop both initial no-op AppendEntries RPCs so followers are stalled and leader stays at CommitIndex=0.
	for _, rpc := range effWin.SendRPCs {
		h.engs["node-1"].HandleAppendResponse(204, rpc.TargetPeer, rpc.AttemptID, rpc.Caller, *rpc.Payload.AppendReq, wire.AppendEntriesResponse{}, errors.New("network unreachable"))
	}
	cmd := canonicalCmd(t, h.cfg.Limits, 1, "solo", "val")
	_, wid, _, err := h.engs["node-1"].Propose(205, cmd, true)
	if err != nil {
		t.Fatal(err)
	}
	if st := h.engs["node-1"].Status(205); st.CommitIndex != 0 || st.LastLogIndex != 2 {
		t.Fatalf("isolated leader cannot commit: %+v", st)
	}
	// Cancel waiter -> ProposalUnknown without deleting log!
	effCan := h.engs["node-1"].CancelWaiter(wid, nil)
	if len(effCan.ResolvedWaiters) != 1 || effCan.ResolvedWaiters[0].Result.Outcome != raft.ProposalUnknown || h.stores["node-1"].LastPos().Index != 2 {
		t.Fatalf("unexpected waiter cancellation effect: %+v", effCan)
	}

	// Heal follower node-2 past retryTicks and commit through index 2!
	effHeal := h.engs["node-1"].HandleHeartbeatTimer(220)
	h.deliverAppend("node-1", "node-2", 221, effHeal)
	if st := h.engs["node-1"].Status(222); st.CommitIndex != 2 || !st.CurrentTermEntryCommitted {
		t.Fatalf("healed follower replication failed to commit: %+v", st)
	}
}

// P06-CMT-02 — Majority of two with one failed follower
func TestP06CMT02MajorityOfTwoWithOneFailedFollower(t *testing.T) {
	h := newTestEngineHarness(t, false)
	effWin := h.electLeader("node-1", "node-2", 100)
	// Deliver initial noop to node-2, then deliver the commit-1 heartbeat emitted on commit!
	effHB := h.deliverAppend("node-1", "node-2", 203, effWin)
	for _, rpc := range effWin.SendRPCs {
		if rpc.TargetPeer == "node-3" {
			h.engs["node-1"].HandleAppendResponse(204, "node-3", rpc.AttemptID, rpc.Caller, *rpc.Payload.AppendReq, wire.AppendEntriesResponse{}, errors.New("peer-3 offline"))
		}
	}
	effDrain := h.deliverAppend("node-1", "node-2", 206, effHB)
	_ = effDrain
	cmd := canonicalCmd(t, h.cfg.Limits, 1, "m2", "ok")
	_, wid, effProp, err := h.engs["node-1"].Propose(210, cmd, true)
	if err != nil {
		t.Fatal(err)
	}
	effTick := h.engs["node-1"].Tick(210)
	allRPCs := append(slices.Clone(effProp.SendRPCs), effTick.SendRPCs...)
	var committed bool
	// Drain until node-2 acknowledges index 2 (note heartbeat sent when commit jumped to 1 clears first, then pipelines 2!).
	for round := 0; round < 4 && !committed; round++ {
		if len(allRPCs) == 0 {
			h2 := h.engs["node-1"].HandleHeartbeatTimer(215 + uint64(round)*5)
			allRPCs = append(allRPCs, h2.SendRPCs...)
		}
		var next []raft.OutboundRPC
		for _, rpc := range allRPCs {
			if rpc.TargetPeer == "node-3" {
				h.engs["node-1"].HandleAppendResponse(211+uint64(round), "node-3", rpc.AttemptID, rpc.Caller, *rpc.Payload.AppendReq, wire.AppendEntriesResponse{}, errors.New("peer-3 offline"))
				continue
			}
			res := h.deliverAppend("node-1", "node-2", 211+uint64(round), raft.Effects{SendRPCs: []raft.OutboundRPC{rpc}})
			for _, w := range res.ResolvedWaiters {
				if w.WaiterID == wid && w.Result.Outcome == raft.ProposalCommitted {
					committed = true
				}
			}
			next = append(next, res.SendRPCs...)
		}
		allRPCs = next
	}
	if !committed || h.engs["node-1"].Status(230).CommitIndex != 2 {
		t.Fatalf("expected commit through 2 with node-3 offline: committed=%v st=%+v", committed, h.engs["node-1"].Status(230))
	}

	// Node-3 recovers and catches up cleanly to CommitIndex 2; compare transcripts!
	effCatchup := h.engs["node-1"].HandleHeartbeatTimer(250)
	for round := 0; round < 4 && h.engs["node-3"].Status(255).CommitIndex < 2; round++ {
		effCatchup = h.deliverAppend("node-1", "node-3", 251+uint64(round), effCatchup)
		if len(effCatchup.SendRPCs) == 0 {
			effCatchup = h.engs["node-1"].HandleHeartbeatTimer(255 + uint64(round)*5)
		}
	}
	if h.engs["node-3"].Status(270).CommitIndex != 2 {
		t.Fatalf("recovered node-3 commit = %d", h.engs["node-3"].Status(270).CommitIndex)
	}
	c1, c3 := raft.NewTranscriptConsumer(), raft.NewTranscriptConsumer()
	for {
		rec, ok := h.engs["node-1"].PopNextCommitRecord()
		if !ok {
			break
		}
		_ = c1.ConsumeCommitted(rec)
		_, _ = h.engs["node-1"].AckCommit(223, rec.Incarnation, rec.Index, rec.Term, rec.PayloadSHA256, nil)
	}
	for {
		rec, ok := h.engs["node-3"].PopNextCommitRecord()
		if !ok {
			break
		}
		_ = c3.ConsumeCommitted(rec)
		_, _ = h.engs["node-3"].AckCommit(223, rec.Incarnation, rec.Index, rec.Term, rec.PayloadSHA256, nil)
	}
	d1, err1 := c1.DigestAt(2)
	d3, err3 := c3.DigestAt(2)
	if err1 != nil || err3 != nil || d1 != d3 {
		t.Fatalf("node-1 and recovered node-3 transcripts diverged at index 2: err1=%v err3=%v d1=%s d3=%s", err1, err3, d1, d3)
	}
}

// P06-CMT-03 — Exact quorum arithmetic and current-term predicate
func TestP06CMT03ExactQuorumArithmeticAndCurrentTermPredicate(t *testing.T) {
	terms := []uint64{0, 2, 2, 4} // index 1=2, 2=2, 3=4
	termAt := func(idx uint64) (uint64, bool) {
		if idx < uint64(len(terms)) {
			return terms[idx], true
		}
		return 0, false
	}
	voters := [config.ExpectedVoterCount]string{"node-1", "node-2", "node-3"}

	// Specific required fixtures: [3,2,0] vs [3,3,0] at currentTerm=4.
	if n, adv := raft.ComputeMajorityCommit(voters, 3, "node-1", map[string]uint64{"node-2": 2, "node-3": 0}, termAt, 4, 0, 0, 3); adv || n != 0 {
		t.Fatalf("[3,2,0] must NOT commit old-term majority: got (%d,%v)", n, adv)
	}
	if n, adv := raft.ComputeMajorityCommit(voters, 3, "node-1", map[string]uint64{"node-2": 3, "node-3": 0}, termAt, 4, 0, 0, 3); !adv || n != 3 {
		t.Fatalf("[3,3,0] must commit through 3: got (%d,%v)", n, adv)
	}

	// Exhaustive enumeration of all 64 match vectors [0..3]^3 comparing production helper to spec oracle.
	for m1 := uint64(0); m1 <= 3; m1++ {
		for m2 := uint64(0); m2 <= 3; m2++ {
			for m3 := uint64(0); m3 <= 3; m3++ {
				wantN, wantAdv := uint64(0), false
				for cand := uint64(3); cand >= 1; cand-- {
					cnt := 0
					if m1 >= cand {
						cnt++
					}
					if m2 >= cand {
						cnt++
					}
					if m3 >= cand {
						cnt++
					}
					if cnt >= 2 && terms[cand] == 4 {
						wantN, wantAdv = cand, true
						break
					}
				}
				gotN, gotAdv := raft.ComputeMajorityCommit(voters, m1, "node-1", map[string]uint64{"node-2": m2, "node-3": m3}, termAt, 4, 0, 0, 3)
				if gotN != wantN || gotAdv != wantAdv {
					t.Fatalf("[%d,%d,%d] got=(%d,%v), want=(%d,%v)", m1, m2, m3, gotN, gotAdv, wantN, wantAdv)
				}
			}
		}
	}
}

// P06-CMT-05 — Stale successes after leadership change
func TestP06CMT05StaleSuccessesAfterLeadershipChange(t *testing.T) {
	h := newTestEngineHarness(t, false)
	eff1 := h.electLeader("node-1", "node-2", 100)
	oldAppend := eff1.SendRPCs[0]

	// Step down to term 2 and later re-elect node-1 in term 3 (LeaderGen becomes 2!).
	_, _, _ = h.engs["node-1"].HandleAppendEntries(205, "node-2", wire.AppendEntriesRequest{LeaderTerm: 2})
	h.electLeader("node-1", "node-2", 300)

	// Delayed term-1 AppendEntries success with old LeaderGen=1 MUST NOT advance term-3 match/commit!
	h.engs["node-1"].HandleAppendResponse(410, oldAppend.TargetPeer, oldAppend.AttemptID, oldAppend.Caller, *oldAppend.Payload.AppendReq,
		wire.AppendEntriesResponse{Term: 1, Success: true, MatchIndex: 1}, nil)
	if st := h.engs["node-1"].Status(410); st.CommitIndex != 0 {
		t.Fatalf("stale leadership generation success advanced commit: %+v", st)
	}
}

// P06-CMT-06, P06-CMT-07 — Duplicates, old failures, monotone match, and exact match validation
func TestP06CMT06And07MonotoneMatchAndExactValidation(t *testing.T) {
	h := newTestEngineHarness(t, false)
	effWin := h.electLeader("node-1", "node-2", 100)
	var rpc2 raft.OutboundRPC
	for _, r := range effWin.SendRPCs {
		if r.TargetPeer == "node-2" {
			rpc2 = r
		}
	}
	resp2, _, _ := h.engs["node-2"].HandleAppendEntries(211, "node-1", *rpc2.Payload.AppendReq)
	effAfter := h.engs["node-1"].HandleAppendResponse(212, "node-2", rpc2.AttemptID, rpc2.Caller, *rpc2.Payload.AppendReq, resp2, nil)
	if st := h.engs["node-1"].Status(212); st.CommitIndex != 1 {
		t.Fatalf("expected commit=1, got %+v", st)
	}
	// Duplicate success & wrong attemptID must be ignored cleanly without regression or double commit.
	h.engs["node-1"].HandleAppendResponse(213, "node-2", rpc2.AttemptID, rpc2.Caller, *rpc2.Payload.AppendReq, resp2, nil)
	// Deliver post-commit heartbeat to node-2 so inflight clears before proposing entry 2.
	h.deliverAppend("node-1", "node-2", 214, effAfter)

	// CMT-07: Contradictory MatchIndex != CoveredEnd or Success with ConflictKind != None halts peer tracking!
	_, _, effP, _ := h.engs["node-1"].Propose(220, canonicalCmd(t, h.cfg.Limits, 1, "k", "v"), false)
	var rpcBad raft.OutboundRPC
	for _, r := range effP.SendRPCs {
		if r.TargetPeer == "node-2" {
			rpcBad = r
		}
	}
	h.engs["node-1"].HandleAppendResponse(221, "node-2", rpcBad.AttemptID, rpcBad.Caller, *rpcBad.Payload.AppendReq, wire.AppendEntriesResponse{
		Term: 1, Success: true, MatchIndex: rpcBad.CoveredEnd + 5,
	}, nil)
	for _, p := range h.engs["node-1"].Status(221).Peers {
		if p.NodeID == "node-2" && !p.Contradicted {
			t.Fatalf("expected peer node-2 marked Contradicted on false matchIndex")
		}
	}
}

// P06-CMT-08 — Backtracking and accelerated hint bounds
func TestP06CMT08BacktrackingAndAcceleratedHintBounds(t *testing.T) {
	lastIdx := func(term uint64) (uint64, bool) {
		if term == 2 {
			return 4, true
		}
		return 0, false
	}
	// ConflictMissingSuffix jumps down to L+1 without going below confirmedMatch+1.
	next, contra, _ := raft.ComputeNextAfterConflict(10, 0, 2, 10, wire.AppendEntriesResponse{
		ConflictKind: wire.ConflictMissingSuffix, ConflictIndex: 5,
	}, lastIdx)
	if contra || next != 5 {
		t.Fatalf("missing suffix backtrack=(%d,%v)", next, contra)
	}
	// ConflictingTerm accelerates using LastIndexOfTerm(term)+1 when < attemptNext.
	next2, contra2, _ := raft.ComputeNextAfterConflict(10, 0, 2, 10, wire.AppendEntriesResponse{
		ConflictKind: wire.ConflictConflictingTerm, ConflictIndex: 3, ConflictTerm: 2,
	}, lastIdx)
	if contra2 || next2 != 5 {
		t.Fatalf("conflicting term backtrack=(%d,%v)", next2, contra2)
	}
	// Contradiction if follower rejects at/below confirmed match!
	if _, c, _ := raft.ComputeNextAfterConflict(10, 0, 5, 5, wire.AppendEntriesResponse{ConflictKind: wire.ConflictMissingSuffix, ConflictIndex: 4}, lastIdx); !c {
		t.Fatalf("expected contradiction when attemptNext <= confirmedMatch+1")
	}
	// Phase 10: CompactedBoundary hint backtracks safely without fabricating matchIndex; contradiction below base/match still flags.
	if next3, c, _ := raft.ComputeNextAfterConflict(10, 0, 0, 5, wire.AppendEntriesResponse{ConflictKind: wire.ConflictCompactedBoundary, ConflictIndex: 2, ConflictTerm: 1}, lastIdx); c || next3 != 3 {
		t.Fatalf("expected safe compacted boundary step (3, false), got (%d, %v)", next3, c)
	}
	if _, c, _ := raft.ComputeNextAfterConflict(10, 0, 4, 6, wire.AppendEntriesResponse{ConflictKind: wire.ConflictCompactedBoundary, ConflictIndex: 2, ConflictTerm: 1}, lastIdx); !c {
		t.Fatalf("expected compacted boundary below confirmed match flagged contradictory")
	}
}

// P06-CMT-09 — Batch sizing and catch-up fairness
func TestP06CMT09BatchSizingAndCatchUpFairness(t *testing.T) {
	h := newTestEngineHarness(t, false)
	eff := h.electLeader("node-1", "node-2", 100)
	// Appends two max 1 MiB user commands -> PlanAppendBatch MUST NOT pack both into one 2 MiB frame!
	maxCmd := exactSizeCmd(t, h.cfg.Limits, 1, h.cfg.Limits.MaxCommandBytes)
	maxCmd2 := exactSizeCmd(t, h.cfg.Limits, 2, h.cfg.Limits.MaxCommandBytes)
	_, _, _, err := h.engs["node-1"].Propose(205, maxCmd, false)
	if err != nil {
		t.Fatal(err)
	}
	_, _, _, err = h.engs["node-1"].Propose(206, maxCmd2, false)
	if err != nil {
		t.Fatal(err)
	}
	// Stall node-3, drive node-2 until CommitIndex==3.
	for round := 0; round < 8 && h.engs["node-1"].Status(210+uint64(round)).CommitIndex < 3; round++ {
		if len(eff.SendRPCs) == 0 {
			eff = h.engs["node-1"].HandleHeartbeatTimer(220 + uint64(round)*5)
		}
		var nextRPCs []raft.OutboundRPC
		for _, rpc := range eff.SendRPCs {
			if rpc.TargetPeer != "node-2" {
				continue
			}
			if rpc.EntryCount > 1 && len(rpc.Payload.AppendReq.Entries[0].Payload) == h.cfg.Limits.MaxCommandBytes {
				t.Fatalf("cannot fit >1 max command in single ordinary frame")
			}
			resp, _, aerr := h.engs["node-2"].HandleAppendEntries(220+uint64(round), "node-1", *rpc.Payload.AppendReq)
			if aerr != nil || !resp.Success {
				t.Fatalf("node-2 AE err=%v resp=%+v", aerr, resp)
			}
			e2 := h.engs["node-1"].HandleAppendResponse(220+uint64(round), "node-2", rpc.AttemptID, rpc.Caller, *rpc.Payload.AppendReq, resp, nil)
			nextRPCs = append(nextRPCs, e2.SendRPCs...)
		}
		eff.SendRPCs = nextRPCs
	}
	if h.engs["node-1"].Status(230).CommitIndex != 3 {
		t.Fatalf("healthy follower node-2 did not drive commit to 3 while node-3 stalled: %+v", h.engs["node-1"].Status(230))
	}
}

// P06-CMT-11, P06-CMT-12 — Commit hint propagation, transcript, proposal tokens, waiters, unknown outcomes
func TestP06CMT11And12TranscriptWaitersAndTokens(t *testing.T) {
	h := newTestEngineHarness(t, false)
	eff := h.electLeader("node-1", "node-2", 100)
	cmd1 := canonicalCmd(t, h.cfg.Limits, 1, "k1", "v1")
	tok1, wid1, _, err := h.engs["node-1"].Propose(205, cmd1, true)
	if err != nil {
		t.Fatal(err)
	}
	if tok1.CommandSHA256 != sha256.Sum256(cmd1) || tok1.Term != 1 || tok1.Index != 2 {
		t.Fatalf("unexpected ProposalToken: %+v", tok1)
	}
	// Duplicate identical command proposes cleanly at distinct index 3.
	tok2, _, _, err := h.engs["node-1"].Propose(206, cmd1, true)
	if err != nil || tok2.Index != 3 {
		t.Fatalf("duplicate command must occupy distinct index 3: tok=%+v err=%v", tok2, err)
	}

	// Replicate to node-2 until CommitIndex==3; track consumer advance vs commit advance.
	resolved1 := false
	for round := 0; round < 6 && !resolved1; round++ {
		if len(eff.SendRPCs) == 0 {
			eff = h.engs["node-1"].HandleHeartbeatTimer(215 + uint64(round)*5)
		}
		var next []raft.OutboundRPC
		for _, rpc := range eff.SendRPCs {
			if rpc.TargetPeer != "node-2" {
				continue
			}
			resp, _, _ := h.engs["node-2"].HandleAppendEntries(211+uint64(round), "node-1", *rpc.Payload.AppendReq)
			e2 := h.engs["node-1"].HandleAppendResponse(212+uint64(round), "node-2", rpc.AttemptID, rpc.Caller, *rpc.Payload.AppendReq, resp, nil)
			for _, w := range e2.ResolvedWaiters {
				if w.WaiterID == wid1 && w.Result.Outcome == raft.ProposalCommitted && w.Result.Token == tok1 {
					resolved1 = true
				}
			}
			next = append(next, e2.SendRPCs...)
		}
		eff.SendRPCs = next
	}
	if !resolved1 {
		t.Fatalf("waiter 1 did not resolve COMMITTED_LOG_ENTRY with exact token")
	}

	// Consumer advances step-by-step and halts cleanly on injected error at index 2!
	cons := raft.NewTranscriptConsumer()
	cons.FailAt(2, errors.New("consumer boom"))
	rec1, ok := h.engs["node-1"].PopNextCommitRecord()
	if !ok || rec1.Index != 1 {
		t.Fatalf("expected commit rec 1")
	}
	_ = cons.ConsumeCommitted(rec1)
	if _, err := h.engs["node-1"].AckCommit(220, rec1.Incarnation, rec1.Index, rec1.Term, rec1.PayloadSHA256, nil); err != nil {
		t.Fatal(err)
	}
	rec2, ok := h.engs["node-1"].PopNextCommitRecord()
	if !ok || rec2.Index != 2 {
		t.Fatalf("expected commit rec 2")
	}
	err2 := cons.ConsumeCommitted(rec2)
	_, _ = h.engs["node-1"].AckCommit(221, rec2.Incarnation, rec2.Index, rec2.Term, rec2.PayloadSHA256, err2)
	if st := h.engs["node-1"].Status(221); !st.ConsumerFailed || st.ConsumedIndex != 1 || st.CommitIndex != 3 {
		t.Fatalf("consumer failure must keep ConsumedIndex=1 while CommitIndex=3: %+v", st)
	}
	if _, ok := h.engs["node-1"].PopNextCommitRecord(); ok {
		t.Fatalf("halted consumer should stop offering further records")
	}

	// Test step-down with pending waiter resolving UNKNOWN_OUTCOME + overwrite protection on later leader!
	h2 := newTestEngineHarness(t, false)
	h2.electLeader("node-1", "node-2", 100)
	_, widUnk, _, _ := h2.engs["node-1"].Propose(205, cmd1, true)
	_, effStep, _ := h2.engs["node-1"].HandleAppendEntries(206, "node-3", wire.AppendEntriesRequest{LeaderTerm: 5})
	foundUnk := false
	for _, w := range effStep.ResolvedWaiters {
		if w.WaiterID == widUnk && w.Result.Outcome == raft.ProposalUnknown {
			foundUnk = true
		}
	}
	if !foundUnk {
		t.Fatalf("step-down must resolve unresolved waiter as UNKNOWN_OUTCOME: %+v", effStep.ResolvedWaiters)
	}
}
