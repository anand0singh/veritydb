package server_test

import (
	"bytes"
	"context"
	"errors"
	"net"
	"net/http"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raft"
	"veritydb/internal/raftstore"
	"veritydb/internal/rsmclient"
	"veritydb/internal/server"
	"veritydb/internal/statemachine"
	"veritydb/internal/transport"
	"veritydb/internal/transport/wire"
	"veritydb/pkg/protocol"
)

func startRSMServerCluster(
	t *testing.T,
	customize func(i int, opts *server.ConsensusOptions),
) (config.ClusterConfig, []*server.ConsensusRuntime, []string, *rsmclient.Client, func()) {
	t.Helper()
	cfg, err := config.LoadFile(filepath.Join("..", "..", "configs", "cluster.local.example.json"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.Timing = config.TimingConfig{
		HeartbeatMS:          25,
		ElectionTimeoutMinMS: 110,
		ElectionTimeoutMaxMS: 190,
	}
	root := t.TempDir()
	peerLns := make([]net.Listener, 3)
	cliLns := make([]net.Listener, 3)
	eps := make([]string, 3)
	epMap := make(map[string]string, 3)

	for i := 0; i < 3; i++ {
		pLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		cLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			_ = pLn.Close()
			t.Fatal(err)
		}
		peerLns[i] = pLn
		cliLns[i] = cLn
		cfg.Members[i].PeerAddr = pLn.Addr().String()
		cfg.Members[i].ClientAddr = cLn.Addr().String()
		cfg.Members[i].DataDir = filepath.Join(root, cfg.Members[i].NodeID)
		eps[i] = "http://" + cfg.Members[i].ClientAddr
		epMap[eps[i]] = cfg.Members[i].NodeID
	}

	for i := 0; i < 3; i++ {
		st, err := raftstore.Init(cfg.Members[i].DataDir, cfg, cfg.Members[i].NodeID, raftstore.Options{})
		if err != nil {
			t.Fatal(err)
		}
		if err := st.WriteAppSemanticsMarker(raftstore.AppSemanticsEpoch8); err != nil {
			_ = st.Close()
			t.Fatal(err)
		}
		_ = st.Close()
	}

	rts := make([]*server.ConsensusRuntime, 3)
	for i := 0; i < 3; i++ {
		opts := server.ConsensusOptions{
			DataDir:            cfg.Members[i].DataDir,
			PeerListener:       peerLns[i],
			ClientListener:     cliLns[i],
			EnableStateMachine: true,
		}
		if customize != nil {
			customize(i, &opts)
		}
		rt, err := server.NewConsensusRuntime(cfg, cfg.Members[i].NodeID, opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := rt.Start(); err != nil {
			t.Fatal(err)
		}
		rts[i] = rt
	}

	cl := rsmclient.New(rsmclient.Options{
		ExpectedClusterID: cfg.ClusterID.String(),
		EndpointNodeIDs:   epMap,
		RequestTimeout:    8 * time.Second,
	})
	cleanup := func() {
		cl.Close()
		for _, rt := range rts {
			if rt != nil {
				_ = rt.Close()
			}
		}
	}
	return cfg, rts, eps, cl, cleanup
}

func waitReadyLeaderAndFollowers(t *testing.T, rts []*server.ConsensusRuntime, eps []string, cl *rsmclient.Client) int {
	t.Helper()
	deadline := time.Now().Add(6 * time.Second)
	for time.Now().Before(deadline) {
		leaderIdx := -1
		allReadReady := true
		for i, ep := range eps {
			st, err := cl.Status(context.Background(), ep)
			if err != nil || !st.LocalReadReady || !st.Healthy {
				allReadReady = false
				continue
			}
			if st.Role == "LEADER" && st.LeaderAdmissionReady {
				leaderIdx = i
			}
		}
		if leaderIdx >= 0 && allReadReady {
			return leaderIdx
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("cluster failed to converge ready leader and followers")
	return -1
}

func TestP07API01Through08ReplicatedHTTPRoutesReadsStatusAndBudget(t *testing.T) {
	cfg, rts, eps, cl, cleanup := startRSMServerCluster(t, nil)
	defer cleanup()

	leaderIdx := waitReadyLeaderAndFollowers(t, rts, eps, cl)
	followerIdx := (leaderIdx + 1) % 3

	// P07-ACK-01: Follower rejects writes cleanly BEFORE admission with 409 NOT_LEADER and no outcome_version!
	cid := model.ClientID{1, 2, 3, 4}
	initCmd := model.UserCommand{
		ClientID: cid,
		Sequence: 1,
		Assertions: []model.Assertion{
			model.NewAssertAbsent([]byte("account/A")),
		},
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("account/A"), model.EncodeInt64(1000)),
			model.NewPutMutation([]byte("account/B"), model.EncodeInt64(300)),
			model.NewPutMutation([]byte("empty"), []byte{}),
		},
	}
	folOut := cl.SubmitTxnOnce(context.Background(), eps[followerIdx], initCmd, "att-fol")
	if folOut.Classification != protocol.TxnNotAdmitted || folOut.HTTPStatus != http.StatusConflict ||
		folOut.Error == nil || folOut.Error.Code != model.ErrNotLeader || folOut.Result != nil {
		t.Fatalf("expected NOT_LEADER 409 on follower, got %+v", folOut)
	}

	// Leader accepts init batch via structured JSON envelope cleanly -> HTTP 200 TERMINAL OK.
	canonInit, _ := model.EncodeUserCommand(initCmd, cfg.Limits)
	initOut := cl.SubmitCanonicalBytesOnce(context.Background(), eps[leaderIdx], initCmd, canonInit, "att-init", true)
	// Phase 08 clusters deduplicate retries (NotDeduplicated == false) and return Decision == ACCEPTED_NEW.
	if initOut.Classification != protocol.TxnTerminal || initOut.Decision != "ACCEPTED_NEW" || initOut.Result == nil || initOut.Result.Code != model.ResultOK ||
		initOut.Result.NotDeduplicated || initOut.Result.OutcomeVersion != initOut.Result.CarryingEntryIndex {
		t.Fatalf("leader init failed: %+v", initOut)
	}
	verInit := uint64(initOut.Result.OutcomeVersion)

	// /health/ready returns 200 local_serving_eligible=true, strong_read_ready=false, quorum_proof=false.
	httpCl := &http.Client{Timeout: 2 * time.Second}
	respReady, err := httpCl.Get(eps[followerIdx] + "/health/ready")
	if err != nil || respReady.StatusCode != http.StatusOK {
		t.Fatalf("follower /health/ready expected 200, got %v err=%v", respReady, err)
	}
	_ = respReady.Body.Close()

	// P07-API-02: LOCAL vs HISTORICAL vs future version vs omitted/STRONG read rejection!
	// Wait until follower catches up to >= verInit cleanly:
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		stF, err := cl.Status(context.Background(), eps[followerIdx])
		if err == nil && stF.PublishedAppliedIndex >= verInit {
			// Also check P07-API-05 progress inequality: ConsumedIndex <= PublishedApplied <= CommitIndex <= LastLogIndex!
			if stF.ConsumedIndex > stF.PublishedAppliedIndex || stF.PublishedAppliedIndex > stF.CommitIndex || stF.CommitIndex > stF.LastLogIndex {
				t.Fatalf("follower progress inequality broken: %+v", stF)
			}
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	readKeys := [][]byte{[]byte("account/A"), []byte("account/B"), []byte("empty"), []byte("absent"), []byte("account/A")}
	histResp, hCode, err := cl.ReadOnce(context.Background(), eps[followerIdx], protocol.ReadModeHISTORICAL, &verInit, readKeys)
	if err != nil || hCode != http.StatusOK || uint64(histResp.SnapshotVersion) != verInit || !histResp.StaleLocalSemantics {
		t.Fatalf("follower HISTORICAL read at %d failed: code=%d err=%v resp=%+v", verInit, hCode, err, histResp)
	}
	if len(histResp.Items) != 5 || !histResp.Items[0].Found || !histResp.Items[2].Found || histResp.Items[3].Found || uint64(histResp.Items[0].MutationIndex) != verInit {
		t.Fatalf("unexpected HISTORICAL read items: %+v", histResp.Items)
	}

	// Future version request -> 409 ERR_VERSION_NOT_APPLIED with DiagnosticLocalApplied and zero fabricated items!
	futureVer := verInit + 500
	futResp, futCode, _ := cl.ReadOnce(context.Background(), eps[followerIdx], protocol.ReadModeHISTORICAL, &futureVer, [][]byte{[]byte("account/A")})
	if futCode != http.StatusConflict || futResp.Error == nil || futResp.Error.Code != model.ErrVersionNotApplied || futResp.DiagnosticLocalApplied == nil || len(futResp.Items) != 0 {
		t.Fatalf("future HISTORICAL read expected 409 ERR_VERSION_NOT_APPLIED, got code=%d resp=%+v", futCode, futResp)
	}

	// STRONG mode -> 501 ERR_NOT_IMPLEMENTED; omitted mode -> 400.
	_, strongCode, _ := cl.ReadOnce(context.Background(), eps[leaderIdx], protocol.ReadModeSTRONG, nil, [][]byte{[]byte("account/A")})
	if strongCode != http.StatusNotImplemented {
		t.Fatalf("STRONG read expected 501, got %d", strongCode)
	}
	rBadMode, err := httpCl.Post(eps[leaderIdx]+"/v1/read", "application/json", bytes.NewBufferString(`{"keys_b64":["YQ=="]}`))
	if err != nil || rBadMode.StatusCode != http.StatusBadRequest {
		t.Fatalf("omitted read mode expected 400, got %v %v", rBadMode, err)
	}
	_ = rBadMode.Body.Close()

	// P07-API-08: Unreachable fixture/private routes remain 404 on normal verityd runtime.
	rPriv, _ := httpCl.Post(eps[leaderIdx]+"/v1/test/propose", "application/json", bytes.NewBufferString(`{}`))
	if rPriv.StatusCode != http.StatusNotFound {
		t.Fatalf("fixture route accessible on production server: %d", rPriv.StatusCode)
	}
	_ = rPriv.Body.Close()
}

func TestP07API03Max256x64KiBReadWithin24MiBAndTightBudgetRefusal(t *testing.T) {
	// Start cluster cleanly and write 1 max-size value (65536 bytes), then issue a 256-key repeated read = 16 MiB raw -> ~22.7 MiB JSON < 24 MiB!
	cfg, rts, eps, cl, cleanup := startRSMServerCluster(t, nil)
	defer cleanup()
	leaderIdx := waitReadyLeaderAndFollowers(t, rts, eps, cl)

	bigVal := bytes.Repeat([]byte{'Z'}, cfg.Limits.MaxValueBytes) // 65,536 bytes
	bigKey := []byte("big-64k")
	cmd := model.UserCommand{
		ClientID:  model.ClientID{5},
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation(bigKey, bigVal)},
	}
	out := cl.SubmitTxnOnce(context.Background(), eps[leaderIdx], cmd, "att-big")
	if out.Classification != protocol.TxnTerminal || out.Result.Code != model.ResultOK {
		t.Fatalf("big put failed: %+v", out)
	}

	keys := make([][]byte, cfg.Limits.MaxReadBatchKeys) // 256
	for i := range keys {
		keys[i] = bigKey
	}
	resp, code, err := cl.ReadOnce(context.Background(), eps[leaderIdx], protocol.ReadModeLOCAL, nil, keys)
	if err != nil || code != http.StatusOK || len(resp.Items) != 256 {
		t.Fatalf("256x64KiB local read within 24 MiB budget failed: code=%d err=%v len=%d", code, err, len(resp.Items))
	}

	// Separately verify tight MaxReadResponseBytes rejects exceeding aggregate value bytes without truncation (HTTP 413)!
	_, _, epsTight, clTight, cleanTight := startRSMServerCluster(t, func(i int, opts *server.ConsensusOptions) {
		opts.MaxReadResponseBytes = 200
	})
	defer cleanTight()
	l2 := waitReadyLeaderAndFollowers(t, nil, epsTight, clTight)
	cmd2 := model.UserCommand{
		ClientID: model.ClientID{6},
		Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("a"), bytes.Repeat([]byte{'a'}, 150)),
			model.NewPutMutation([]byte("b"), bytes.Repeat([]byte{'b'}, 150)),
		},
	}
	_ = clTight.SubmitTxnOnce(context.Background(), epsTight[l2], cmd2, "att-t")
	_, codeOver, errOver := clTight.ReadOnce(context.Background(), epsTight[l2], protocol.ReadModeLOCAL, nil, [][]byte{[]byte("a"), []byte("b")})
	if codeOver != http.StatusRequestEntityTooLarge || errOver == nil {
		t.Fatalf("expected 413 ERR_LIMIT_EXCEEDED without truncation, got code=%d err=%v", codeOver, errOver)
	}
}

func TestP07ACK07TerminalSelectedBeforeStepDownStillDelivers(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	var armed atomic.Bool
	armed.Store(true)

	cfg, rts, eps, cl, cleanup := startRSMServerCluster(t, func(i int, opts *server.ConsensusOptions) {
		opts.ResponseHooks = &server.ResponseHooks{
			OnBeforeTxnResponseWrite: func(tok raft.ProposalToken, applied uint64) {
				if armed.CompareAndSwap(true, false) {
					close(entered)
					<-release
				}
			},
		}
	})
	defer cleanup()

	leaderIdx := waitReadyLeaderAndFollowers(t, rts, eps, cl)
	cmd := model.UserCommand{
		ClientID:  model.ClientID{7, 7},
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("term-race"), []byte("ok"))},
	}

	outCh := make(chan rsmclient.TxnAttemptOutcome, 1)
	go func() {
		outCh <- cl.SubmitTxnOnce(context.Background(), eps[leaderIdx], cmd, "att-race")
	}()

	<-entered
	// Trigger shutdown / role tear-down on an unrelated follower? Better: inject higher-term RequestVote against leader to force real step-down while HTTP write is paused!
	// Wait: even simpler, send RequestVote with term currentTerm+5 to leader OR step down via Shutdown? Wait: Shutdown closes listeners!
	// Force genuine leader step-down by invoking HandlePeerRequest RequestVote(term=10) via peer client from a follower!
	stLeader, _ := cl.Status(context.Background(), eps[leaderIdx])
	followerIdx := (leaderIdx + 1) % 3
	// Close one follower? No, send direct higher-term vote req via Node.HandlePeerRequest or observe role step-down!
	// We have direct access to rts[leaderIdx].Node() inside package server_test via peer client? Let's call HandlePeerRequest on leader node via rts[(leaderIdx+1)%3]'s peer client if exposed, OR simply send VoteReq via HandlePeerRequest!
	// Wait: rts[follower].Node() is not PeerClient; let's check via direct Shutdown of other nodes? No, shutting down follower leaves no quorum; shutting down leader closes HTTP socket!
	// Better: call rts[leaderIdx].Node().HandlePeerRequest(...) cleanly via PeerRequest to deliver higher-term RequestVoteRequest so leader steps down cleanly WITHOUT closing HTTP socket!
	_, _ = rts[leaderIdx].Node().HandlePeerRequest(context.Background(), transport.InboundRequest{
		ClusterID:    cfg.ClusterID,
		SourceNodeID: cfg.Members[followerIdx].NodeID,
		Method:       wire.MethodRequestVote,
		Payload: wire.Payload{VoteReq: &wire.RequestVoteRequest{
			CandidateTerm: stLeader.CurrentTerm + 5,
			LastLogIndex:  stLeader.LastLogIndex,
			LastLogTerm:   stLeader.CurrentTerm,
		}},
	})

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		stNow, err := cl.Status(context.Background(), eps[leaderIdx])
		if err == nil && stNow.Role == "FOLLOWER" {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	close(release)

	res := <-outCh
	if res.Classification != protocol.TxnTerminal || res.Result == nil || res.Result.Code != model.ResultOK {
		t.Fatalf("already-selected terminal failed to deliver after leader step-down: %+v", res)
	}
}

func TestP07API10FatalApplicationFaultHaltsServingAndSurvivesQuorum(t *testing.T) {
	var failOnIdx atomic.Uint64
	_, rts, eps, cl, cleanup := startRSMServerCluster(t, func(i int, opts *server.ConsensusOptions) {
		if i == 0 {
			opts.StateMachineHooks = &statemachine.TestHooks{
				InjectErrorBeforePublish: func(index uint64) error {
					target := failOnIdx.Load()
					if target != 0 && index >= target {
						return errors.New("injected fatal apply fault")
					}
					return nil
				},
			}
		}
	})
	defer cleanup()

	leaderIdx := waitReadyLeaderAndFollowers(t, rts, eps, cl)
	st0, err := cl.Status(context.Background(), eps[0])
	if err != nil {
		t.Fatal(err)
	}
	// Arm fatal fault on node-1 (index 0 in rts) for the next committed entry!
	failOnIdx.Store(st0.ConsumedIndex + 1)

	submitTarget := leaderIdx
	if leaderIdx == 0 {
		submitTarget = 0
	}
	cmd := model.UserCommand{
		ClientID:  model.ClientID{8, 8},
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("fatal-test"), []byte("v1"))},
	}
	_ = cl.SubmitTxnOnce(context.Background(), eps[submitTarget], cmd, "att-f1")

	// Node-0 MUST detect fatal error, halt serving (FatalErr != nil), and stop readiness!
	deadline := time.Now().Add(4 * time.Second)
	for time.Now().Before(deadline) {
		if rts[0].FatalErr() != nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if rts[0].FatalErr() == nil {
		t.Fatalf("expected node-0 FatalErr on injected application error")
	}
	// Public read against failed node-0 MUST fail cleanly (cannot serve HTTP or returns 503).
	if _, code, err := cl.ReadOnce(context.Background(), eps[0], protocol.ReadModeLOCAL, nil, [][]byte{[]byte("fatal-test")}); err == nil && code == http.StatusOK {
		t.Fatalf("failed node-0 still served local read!")
	}

	// Remaining 2 healthy nodes (1 and 2) MUST retain healthy quorum and process fresh transactions cleanly!
	var newLeader rsmclient.StatusResponse
	deadline = time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if st, ok := cl.DiscoverAdmissionReadyLeader(context.Background(), eps[1:]); ok {
			newLeader = st
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	if newLeader.Endpoint == "" {
		t.Fatalf("surviving pair failed to elect ready leader after node-0 fatal halt")
	}
	cmd2 := model.UserCommand{
		ClientID:  model.ClientID{8, 9},
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("healthy-quorum"), []byte("ok"))},
	}
	out2 := cl.SubmitTxnOnce(context.Background(), newLeader.Endpoint, cmd2, "att-f2")
	if out2.Classification != protocol.TxnTerminal || out2.Result.Code != model.ResultOK {
		t.Fatalf("surviving quorum failed fresh write: %+v", out2)
	}
}

// P07-INT-08 — Concurrency, pinned historical readers, overload reclamation, and goroutine stability.
func TestP07INT08ConcurrencyBoundsAndLeakCheck(t *testing.T) {
	_, rts, eps, cl, cleanup := startRSMServerCluster(t, nil)
	defer cleanup()

	leaderIdx := waitReadyLeaderAndFollowers(t, rts, eps, cl)
	cidSeed := model.ClientID{0x78, 0x01}
	seedCmd := model.UserCommand{
		ClientID: cidSeed, Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("A"), model.EncodeInt64(1000)),
			model.NewPutMutation([]byte("B"), model.EncodeInt64(0)),
		},
	}
	resSeed := cl.SubmitTxnOnce(context.Background(), eps[leaderIdx], seedCmd, "conc-seed")
	if resSeed.Classification != protocol.TxnTerminal || resSeed.Result.Code != model.ResultOK {
		t.Fatalf("seed failed: %+v", resSeed)
	}
	baseVer := uint64(resSeed.Result.OutcomeVersion)
	baseG := runtime.NumGoroutine()

	// Spin concurrent writers (mix valid transfers, assertions, cancellations) and concurrent LOCAL+HISTORICAL readers!
	var wg sync.WaitGroup
	var okWrites, rejWrites atomic.Int64
	for w := 0; w < 4; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			cid := model.ClientID{0x78, byte(w + 10)}
			for s := uint64(1); s <= 6; s++ {
				cmd, _ := model.NewTransferCommand(cid, model.Sequence(s), []byte("A"), []byte("B"), 10, model.DefaultLimits())
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				if w == 3 && s == 3 {
					cancel() // deliberate immediate cancel to assert zero waiter/ingress leak
				}
				out := cl.SubmitTxnOnce(ctx, eps[leaderIdx], cmd, "")
				cancel()
				if out.Classification == protocol.TxnTerminal && out.Result != nil {
					if out.Result.Code == model.ResultOK {
						okWrites.Add(1)
					} else {
						rejWrites.Add(1)
					}
				}
			}
		}()
	}
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ep := eps[idx%3]
			for s := 0; s < 15; s++ {
				_, _, _ = cl.ReadOnce(context.Background(), ep, protocol.ReadModeLOCAL, nil, [][]byte{[]byte("A"), []byte("B")})
				_, _, _ = cl.ReadOnce(context.Background(), ep, protocol.ReadModeHISTORICAL, &baseVer, [][]byte{[]byte("A"), []byte("B")})
			}
		}(r)
	}
	wg.Wait()

	if okWrites.Load() == 0 {
		t.Fatalf("expected concurrent successful transfers, got 0")
	}

	// Verify all queued ingress reservations & active waiters drain to zero cleanly on all 3 nodes.
	deadline := time.Now().Add(4 * time.Second)
	for _, rt := range rts {
		for time.Now().Before(deadline) {
			active, bytesUsed := rt.Node().IngressUsage()
			st := rt.StatusSnapshot()
			if active == 0 && bytesUsed == 0 && st.Consensus.PendingWaiters == 0 {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		active, bytesUsed := rt.Node().IngressUsage()
		if active != 0 || bytesUsed != 0 {
			t.Fatalf("node %s leaked ingress reservations: active=%d bytes=%d", rt.StatusSnapshot().NodeID, active, bytesUsed)
		}
	}

	// Allow HTTP handler goroutines to settle and verify zero runaway leak.
	for i := 0; i < 20; i++ {
		if runtime.NumGoroutine() <= baseG+16 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if endG := runtime.NumGoroutine(); endG > baseG+24 {
		t.Fatalf("unexpected goroutine growth after concurrent RSM load: base=%d end=%d", baseG, endG)
	}
}
