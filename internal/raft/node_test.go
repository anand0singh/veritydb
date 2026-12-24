package raft_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raft"
	"veritydb/internal/raftstore"
	"veritydb/internal/transport"
	"veritydb/internal/transport/httppeer"
	"veritydb/internal/transport/wire"
)

type liveNode struct {
	id     string
	dir    string
	store  *raftstore.Store
	ident  *transport.ClusterIdentity
	caller *httppeer.Client
	srv    *httppeer.Server
	cons   *raft.TranscriptConsumer
	node   *raft.Node
}

func startThreeLiveNodes(t *testing.T, root string) (config.ClusterConfig, []*liveNode, func()) {
	return startLiveNodesWithOpts(t, root, config.TimingConfig{
		HeartbeatMS:          30,
		ElectionTimeoutMinMS: 120,
		ElectionTimeoutMaxMS: 220,
	}, nil)
}

func startLiveNodesWithOpts(
	t testing.TB,
	root string,
	timing config.TimingConfig,
	customize func(i int, baseCaller transport.PeerCaller, nc *raft.NodeConfig),
) (config.ClusterConfig, []*liveNode, func()) {
	t.Helper()
	baseCfg, err := config.LoadFile(filepath.Join("..", "..", "configs", "cluster.local.example.json"))
	if err != nil {
		t.Fatal(err)
	}
	baseCfg.Timing = timing

	listeners := make([]net.Listener, 3)
	for i := 0; i < 3; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[i] = ln
		baseCfg.Members[i].PeerAddr = ln.Addr().String()
		baseCfg.Members[i].DataDir = filepath.Join(root, baseCfg.Members[i].NodeID)
	}

	out := make([]*liveNode, 3)
	for i, m := range baseCfg.Members {
		st, err := raftstore.Init(m.DataDir, baseCfg, m.NodeID, raftstore.Options{})
		if err != nil {
			t.Fatalf("Init %s: %v", m.NodeID, err)
		}
		ident, err := transport.NewClusterIdentity(baseCfg, m.NodeID)
		if err != nil {
			t.Fatal(err)
		}
		alloc, err := transport.NewAttemptAllocator()
		if err != nil {
			t.Fatal(err)
		}
		caller, err := httppeer.NewClient(ident, alloc, httppeer.ClientOptions{})
		if err != nil {
			t.Fatal(err)
		}
		cons := raft.NewTranscriptConsumer()
		nc := raft.NodeConfig{
			Cluster:      baseCfg,
			LocalNodeID:  m.NodeID,
			Incarnation:  1,
			Store:        st,
			Caller:       caller,
			Consumer:     cons,
			ConsumerMode: "transcript",
		}
		if customize != nil {
			customize(i, caller, &nc)
		}
		nd, err := raft.NewNode(nc)
		if err != nil {
			t.Fatal(err)
		}
		srv, err := httppeer.NewServer(ident, nd, httppeer.ServerOptions{})
		if err != nil {
			t.Fatal(err)
		}
		srv.BindListener(listeners[i])
		go func(s *httppeer.Server) { _ = s.Serve() }(srv)
		out[i] = &liveNode{
			id:     m.NodeID,
			dir:    m.DataDir,
			store:  st,
			ident:  ident,
			caller: caller,
			srv:    srv,
			cons:   cons,
			node:   nd,
		}
	}

	cleanup := func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		for _, ln := range out {
			if ln != nil && ln.srv != nil {
				_ = ln.srv.Shutdown(ctx)
			}
			if ln != nil && ln.node != nil {
				_ = ln.node.Close(ctx)
			}
			if ln != nil && ln.caller != nil {
				_ = ln.caller.Close()
			}
			if ln != nil && ln.store != nil {
				_ = ln.store.Close()
			}
		}
	}
	return baseCfg, out, cleanup
}

func waitForReadyLeader(t *testing.T, nodes []*liveNode, timeout time.Duration) *liveNode {
	t.Helper()
	deadline := time.Now().Add(timeout)
	ticker := time.NewTicker(15 * time.Millisecond)
	defer ticker.Stop()
	for time.Now().Before(deadline) {
		for _, ln := range nodes {
			ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
			st, err := ln.node.Status(ctx)
			cancel()
			if err == nil && st.Role == raft.RoleLeader && st.CurrentTermEntryCommitted {
				return ln
			}
		}
		<-ticker.C
	}
	t.Fatalf("timed out waiting for committed leader")
	return nil
}

func TestNodeLifecycleElectionProposeAndProbe(t *testing.T) {
	cfg, nodes, cleanup := startThreeLiveNodes(t, t.TempDir())
	defer cleanup()

	leader := waitForReadyLeader(t, nodes, 5*time.Second)
	for i := uint64(1); i <= 4; i++ {
		cmd := canonicalCmd(t, cfg.Limits, i, fmt.Sprintf("key-%d", i), fmt.Sprintf("val-%d", i))
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		res, err := leader.node.Propose(ctx, cmd, true)
		cancel()
		if err != nil || res.Outcome != raft.ProposalCommitted {
			t.Fatalf("Propose(%d) failed: res=%+v err=%v", i, res, err)
		}
	}

	// Verify Probe and unsupported InstallSnapshot through real HandlePeerRequest without perturbing term!
	stBefore, _ := nodes[1].node.Status(context.Background())
	probeReply, err := nodes[1].node.HandlePeerRequest(context.Background(), transport.InboundRequest{
		SourceNodeID:  nodes[0].id,
		ClusterID:     cfg.ClusterID,
		Method:        wire.MethodProbe,
		InstanceToken: [16]byte{1},
		AttemptSeq:    1,
		Payload:       wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("ping")}},
	})
	if err != nil || probeReply.Status != wire.StatusOK || string(probeReply.Payload.ProbeResp.Challenge) != "ping" {
		t.Fatalf("Probe reply mismatch: %+v err=%v", probeReply, err)
	}
	// Phase 10: malformed/empty InstallSnapshot returns StatusOK with ReceiptRejected without perturbing term.
	snapReply, err := nodes[1].node.HandlePeerRequest(context.Background(), transport.InboundRequest{
		SourceNodeID:  nodes[0].id,
		ClusterID:     cfg.ClusterID,
		Method:        wire.MethodInstallSnapshot,
		InstanceToken: [16]byte{1},
		AttemptSeq:    2,
		Payload:       wire.Payload{SnapshotReq: &wire.InstallSnapshotRequest{LeaderTerm: 1, LastIncludedIndex: 1, LastIncludedTerm: 1}},
	})
	if err != nil || snapReply.Status != wire.StatusOK || snapReply.Payload.SnapshotResp == nil || snapReply.Payload.SnapshotResp.Receipt != wire.ReceiptRejected {
		t.Fatalf("InstallSnapshot reply = %+v err=%v, want OK/ReceiptRejected", snapReply, err)
	}
	stAfter, _ := nodes[1].node.Status(context.Background())
	if stAfter.CurrentTerm != stBefore.CurrentTerm {
		t.Fatalf("Probe or unsupported method altered term: %d -> %d", stBefore.CurrentTerm, stAfter.CurrentTerm)
	}

	// Wait for leader transcript consumption through CommitIndex and verify lock releases after Close!
	leaderSt, _ := leader.node.Status(context.Background())
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st, _ := leader.node.Status(context.Background())
		if st.ConsumedIndex >= leaderSt.CommitIndex {
			break
		}
		<-time.After(15 * time.Millisecond)
	}
	stFinal, _ := leader.node.Status(context.Background())
	if stFinal.ConsumedIndex < 5 {
		t.Fatalf("leader consumer lag incomplete: %+v", stFinal)
	}
	if len(leader.node.RecentEvents()) == 0 {
		t.Fatalf("expected non-empty RecentEvents")
	}

	// Verify cleanup/Close releases directory lock cleanly so store can reopen.
	cleanup()
	stRe, _, err := raftstore.Open(nodes[0].dir, cfg, nodes[0].id, raftstore.Options{})
	if err != nil {
		t.Fatalf("reopen after Node.Close failed (lock leak?): %v", err)
	}
	_ = stRe.Close()
}

func TestNodeSlowAndFailingConsumerIsolation(t *testing.T) {
	cfg, nodes, cleanup := startThreeLiveNodes(t, t.TempDir())
	defer cleanup()

	leader := waitForReadyLeader(t, nodes, 5*time.Second)

	// Pick a follower and pause its consumer BEFORE proposing entries 2 and 3.
	var follower *liveNode
	for _, ln := range nodes {
		if ln.id != leader.id {
			follower = ln
			break
		}
	}
	enteredCh, release := follower.cons.Pause()
	defer release()

	// Advance leader commit so follower consumer enters Pause on index 2 (or 1 if still catching up).
	cmd1 := canonicalCmd(t, cfg.Limits, 1, "c1", "v1")
	res1, err := leader.node.Propose(context.Background(), cmd1, true)
	if err != nil || res1.Outcome != raft.ProposalCommitted {
		t.Fatalf("Propose 1: %+v err=%v", res1, err)
	}

	// Wait until follower consumer blocks inside Pause.
	select {
	case <-enteredCh:
	case <-time.After(2 * time.Second):
		t.Fatalf("follower consumer did not enter paused callback")
	}

	// While follower's consumer goroutine is paused/blocked, propose another command and confirm
	// consensus commits and follower's Status remains responsive without blocking owner!
	cmd2 := canonicalCmd(t, cfg.Limits, 2, "c2", "v2")
	res2, err := leader.node.Propose(context.Background(), cmd2, true)
	if err != nil || res2.Outcome != raft.ProposalCommitted {
		t.Fatalf("Propose 2 blocked by slow follower consumer: %+v err=%v", res2, err)
	}
	fCtx, fCancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	fSt, fErr := follower.node.Status(fCtx)
	fCancel()
	if fErr != nil || fSt.CommitIndex <= fSt.ConsumedIndex {
		t.Fatalf("expected responsive follower with CommitIndex > ConsumedIndex while paused: st=%+v err=%v", fSt, fErr)
	}

	// Set consumer to fail on the next index after unblocking!
	nextIdx := res2.Token.Index + 1
	follower.cons.FailAt(nextIdx, errors.New("injected consumer error"))
	release()

	// Wait briefly until consumer consumes up to res2.Token.Index.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st, _ := follower.node.Status(context.Background())
		if st.ConsumedIndex >= res2.Token.Index {
			break
		}
		<-time.After(15 * time.Millisecond)
	}

	// Propose entry at nextIdx -> leader & follower commit it, yet follower ConsumedIndex freezes and ConsumerFailed=true!
	cmd3 := canonicalCmd(t, cfg.Limits, 3, "c3", "v3")
	res3, err := leader.node.Propose(context.Background(), cmd3, true)
	if err != nil || res3.Outcome != raft.ProposalCommitted || res3.Token.Index != nextIdx {
		t.Fatalf("Propose 3: %+v err=%v", res3, err)
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		st, _ := follower.node.Status(context.Background())
		if st.ConsumerFailed && st.CommitIndex >= nextIdx {
			break
		}
		<-time.After(15 * time.Millisecond)
	}
	finalSt, _ := follower.node.Status(context.Background())
	if !finalSt.ConsumerFailed || finalSt.ConsumedIndex != res2.Token.Index || finalSt.CommitIndex < nextIdx {
		t.Fatalf("consumer failure did not freeze ConsumedIndex cleanly: %+v", finalSt)
	}
}

func TestNodeCancelProposalWithoutDeletingLog(t *testing.T) {
	cfg, nodes, cleanup := startThreeLiveNodes(t, t.TempDir())
	defer cleanup()

	leader := waitForReadyLeader(t, nodes, 5*time.Second)
	// Stop both followers so quorum cannot commit, then submit Propose with short timeout ctx.
	stopCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	for _, ln := range nodes {
		if ln.id != leader.id {
			_ = ln.srv.Shutdown(stopCtx)
			_ = ln.node.Close(stopCtx)
		}
	}

	cmd := canonicalCmd(t, cfg.Limits, 10, "canceled", "entry")
	propCtx, propCancel := context.WithTimeout(context.Background(), 120*time.Millisecond)
	defer propCancel()
	res, err := leader.node.Propose(propCtx, cmd, true)
	if err == nil || res.Outcome != raft.ProposalUnknown {
		t.Fatalf("expected deadline UNKNOWN_OUTCOME without quorum: res=%+v err=%v", res, err)
	}
	st, _ := leader.node.Status(context.Background())
	if st.LastLogIndex < 2 || st.CommitIndex >= st.LastLogIndex {
		t.Fatalf("canceled admitted entry must remain durable and uncommitted: %+v", st)
	}
	if _, err := model.DecodeUserCommand(cmd, cfg.Limits); err != nil {
		t.Fatal(err)
	}
}

type blockingAppendCaller struct {
	inner     transport.PeerCaller
	blockPeer string
	blockOnce sync.Once
	entered   chan struct{}
	release   chan struct{}
}

func (b *blockingAppendCaller) Call(ctx context.Context, peerID string, caller transport.CallerContext, method wire.Method, req wire.Payload) (transport.CallResult, error) {
	if method == wire.MethodAppendEntries && peerID == b.blockPeer {
		blockedHere := false
		b.blockOnce.Do(func() {
			blockedHere = true
			close(b.entered)
		})
		if blockedHere {
			select {
			case <-b.release:
			case <-ctx.Done():
				return transport.CallResult{}, ctx.Err()
			}
		}
	}
	return b.inner.Call(ctx, peerID, caller, method, req)
}

func (b *blockingAppendCaller) Identity() *transport.ClusterIdentity { return b.inner.Identity() }
func (b *blockingAppendCaller) Token() [16]byte                      { return b.inner.Token() }
func (b *blockingAppendCaller) Diagnostics() transport.DiagnosticsSnapshot {
	return b.inner.Diagnostics()
}
func (b *blockingAppendCaller) Close() error { return b.inner.Close() }

func TestNodeOutboundRPCSemSaturationRecovery(t *testing.T) {
	caller := &blockingAppendCaller{
		blockPeer: "node-2",
		entered:   make(chan struct{}),
		release:   make(chan struct{}),
	}
	var releaseOnce sync.Once
	unlockRPC := func() { releaseOnce.Do(func() { close(caller.release) }) }
	defer unlockRPC()

	_, nodes, cleanup := startLiveNodesWithOpts(t, t.TempDir(), config.TimingConfig{
		HeartbeatMS:          25,
		ElectionTimeoutMinMS: 220,
		ElectionTimeoutMaxMS: 360,
	}, func(i int, baseCaller transport.PeerCaller, nc *raft.NodeConfig) {
		nc.Incarnation = uint64(i + 10)
		nc.RandSeed = uint64(i + 55)
		nc.RetryMS = 25
		nc.RPCTimeout = 1500 * time.Millisecond
		if i == 0 {
			caller.inner = baseCaller
			nc.Caller = caller
			nc.MaxOutboundRPCs = 1
			nc.ElectionMinMS = 80
			nc.ElectionMaxMS = 120
		} else {
			nc.ElectionMinMS = 320
			nc.ElectionMaxMS = 480
		}
	})
	defer cleanup()

	select {
	case <-caller.entered:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for AppendEntries to saturate rpcSem=1")
	}

	// Verify node-3 was NOT stranded Inflight=true when rpcSem=1 saturated on node-2.
	<-time.After(40 * time.Millisecond)
	st1, err := nodes[0].node.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	for _, ps := range st1.Peers {
		if ps.NodeID == "node-3" && ps.Inflight {
			t.Fatalf("peer node-3 remained stuck Inflight=true after rpcSem saturation: %+v", ps)
		}
	}

	unlockRPC()

	// After unblocking, backoff retry recovers replication to node-3 cleanly!
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		st, err := nodes[0].node.Status(context.Background())
		if err == nil && st.Role == raft.RoleLeader && st.CommitIndex >= 1 {
			allCaughtUp := true
			for _, ps := range st.Peers {
				if ps.MatchIndex < 1 {
					allCaughtUp = false
				}
			}
			if allCaughtUp {
				return
			}
		}
		<-time.After(20 * time.Millisecond)
	}
	finalSt, _ := nodes[0].node.Status(context.Background())
	t.Fatalf("replication stalled after rpcSem saturation unblocked: %+v", finalSt)
}

type blockingConsumer struct {
	entered atomic.Bool
	release chan struct{}
}

func (b *blockingConsumer) ConsumeCommitted(rec raft.CommitRecord) error {
	if b.entered.CompareAndSwap(false, true) {
		<-b.release
	}
	return nil
}

func TestNodeCloseTimeoutRetryAndAdmissionCancelNoWaiterLeak(t *testing.T) {
	bCons := &blockingConsumer{release: make(chan struct{})}
	var releasedOnce sync.Once
	unlockCons := func() { releasedOnce.Do(func() { close(bCons.release) }) }
	defer unlockCons()

	baseCfg, nodes, cleanup := startLiveNodesWithOpts(t, t.TempDir(), config.TimingConfig{
		HeartbeatMS:          25,
		ElectionTimeoutMinMS: 100,
		ElectionTimeoutMaxMS: 180,
	}, func(i int, _ transport.PeerCaller, nc *raft.NodeConfig) {
		nc.Incarnation = uint64(i + 20)
		nc.RandSeed = uint64(i + 77)
		if i == 2 {
			nc.Consumer = bCons
		}
	})
	defer func() {
		unlockCons()
		cleanup()
	}()

	leader := waitForReadyLeader(t, nodes, 5*time.Second)

	// Cancel a pre-cancelled Propose cleanly and assert PendingWaiters stays 0.
	cCtx, cCancel := context.WithCancel(context.Background())
	cCancel()
	cmd := canonicalCmd(t, baseCfg.Limits, 1, "cancel", "fast")
	_, _ = leader.node.Propose(cCtx, cmd, true)
	stLeader, err := leader.node.Status(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if stLeader.PendingWaiters != 0 {
		t.Fatalf("expected 0 PendingWaiters after cancelled propose, got %d", stLeader.PendingWaiters)
	}

	// Wait for node-3 consumer to block inside ConsumeCommitted.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && !bCons.entered.Load() {
		<-time.After(15 * time.Millisecond)
	}
	if !bCons.entered.Load() {
		t.Fatalf("node-3 blocking consumer never received commit")
	}

	// First Close with short timeout MUST fail, and second retry MUST ALSO block/fail (never false nil!).
	short1, cancel1 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	err1 := nodes[2].node.Close(short1)
	cancel1()
	if !errors.Is(err1, context.DeadlineExceeded) {
		t.Fatalf("first Close while consumer blocked returned %v, want DeadlineExceeded", err1)
	}
	short2, cancel2 := context.WithTimeout(context.Background(), 20*time.Millisecond)
	err2 := nodes[2].node.Close(short2)
	cancel2()
	if !errors.Is(err2, context.DeadlineExceeded) {
		t.Fatalf("retry Close after prior timeout falsely returned %v instead of DeadlineExceeded", err2)
	}

	// Unblock consumer; retry Close succeeds cleanly.
	unlockCons()
	bg, cancelBg := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelBg()
	if err := nodes[2].node.Close(bg); err != nil {
		t.Fatalf("final Close after unblock failed: %v", err)
	}
}
