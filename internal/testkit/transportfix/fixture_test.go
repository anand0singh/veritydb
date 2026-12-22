package transportfix_test

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"testing"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/server"
	"veritydb/internal/testkit/transportfix"
	"veritydb/internal/transport"
	"veritydb/internal/transport/httppeer"
	"veritydb/internal/transport/wire"
)

func fixtureTestConfig(t *testing.T) config.ClusterConfig {
	t.Helper()
	lns := make([]net.Listener, 6)
	addrs := make([]string, 6)
	for i := 0; i < 6; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns[i] = ln
		addrs[i] = ln.Addr().String()
	}
	for _, ln := range lns {
		_ = ln.Close()
	}
	raw := fmt.Sprintf(`{
	  "schema_version": 1,
	  "cluster_id": "11111111-1111-4111-8111-111111111111",
	  "members": [
	    {"node_id": "node-1", "peer_addr": %q, "client_addr": %q, "data_dir": "d1"},
	    {"node_id": "node-2", "peer_addr": %q, "client_addr": %q, "data_dir": "d2"},
	    {"node_id": "node-3", "peer_addr": %q, "client_addr": %q, "data_dir": "d3"}
	  ],
	  "transport": {
	    "attempt_timeout_ms": 150,
	    "handler_budget_ms": 120,
	    "response_header_timeout_ms": 120,
	    "snapshot_attempt_budget_ms": 1500,
	    "shutdown_timeout_ms": 400
	  }
	}`, addrs[0], addrs[1], addrs[2], addrs[3], addrs[4], addrs[5])
	cfg, err := config.ParseBytes([]byte(raw), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestP05RPC10ScriptedFixtureAllMethodsAndGates(t *testing.T) {
	cfg := fixtureTestConfig(t)
	h := transportfix.NewScriptedHandler()
	h.SetVoteReply(wire.RequestVoteResponse{Term: 4, VoteGranted: true})
	h.SetAppendReply(wire.AppendEntriesResponse{Term: 4, Success: true, MatchIndex: 1})
	h.SetSnapshotReply(wire.InstallSnapshotResponse{Term: 4, Receipt: wire.ReceiptInstalled})

	rt2, err := server.NewTransportRuntime(cfg, "node-2", server.RuntimeOptions{PeerHandler: h})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt2.Start(); err != nil {
		t.Fatal(err)
	}
	defer rt2.Close()

	rt1, err := server.NewTransportRuntime(cfg, "node-1", server.RuntimeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt1.Start(); err != nil {
		t.Fatal(err)
	}
	defer rt1.Close()

	// 1. RequestVote granted (fixture)
	vRes, err := rt1.PeerClient().Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodRequestVote,
		wire.Payload{VoteReq: &wire.RequestVoteRequest{CandidateTerm: 4, LastLogIndex: 0, LastLogTerm: 0}})
	if err != nil || !vRes.Payload.VoteResp.VoteGranted || vRes.Payload.VoteResp.Term != 4 {
		t.Fatalf("fixture RequestVote grant failed: res=%+v err=%v", vRes, err)
	}

	// 2. RequestVote denied at higher term
	h.SetVoteReply(wire.RequestVoteResponse{Term: 9, VoteGranted: false})
	vDeny, err := rt1.PeerClient().Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodRequestVote,
		wire.Payload{VoteReq: &wire.RequestVoteRequest{CandidateTerm: 4}})
	if err != nil || vDeny.Payload.VoteResp.VoteGranted || vDeny.Payload.VoteResp.Term != 9 {
		t.Fatalf("fixture RequestVote deny failed: res=%+v err=%v", vDeny, err)
	}

	// 3. AppendEntries success & conflict variant
	aRes, err := rt1.PeerClient().Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodAppendEntries,
		wire.Payload{AppendReq: &wire.AppendEntriesRequest{
			LeaderTerm: 4, PrevLogIndex: 0, PrevLogTerm: 0,
			Entries: []wire.LogEntry{{Index: 1, Term: 4, Kind: wire.EntryKindNoop}},
		}})
	if err != nil || !aRes.Payload.AppendResp.Success || aRes.Payload.AppendResp.MatchIndex != 1 {
		t.Fatalf("fixture AppendEntries success failed: res=%+v err=%v", aRes, err)
	}
	h.SetAppendReply(wire.AppendEntriesResponse{Term: 5, Success: false, ConflictKind: wire.ConflictMissingSuffix, ConflictIndex: 1})
	aFail, err := rt1.PeerClient().Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodAppendEntries,
		wire.Payload{AppendReq: &wire.AppendEntriesRequest{LeaderTerm: 5, PrevLogIndex: 1, PrevLogTerm: 4}})
	if err != nil || aFail.Payload.AppendResp.Success || aFail.Payload.AppendResp.ConflictKind != wire.ConflictMissingSuffix {
		t.Fatalf("fixture AppendEntries conflict failed: res=%+v err=%v", aFail, err)
	}

	// 4. InstallSnapshot over /peer/v1/snapshot-chunk
	snapBytes := []byte("fixture-snapshot-chunk")
	sRes, err := rt1.PeerClient().Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodInstallSnapshot,
		wire.Payload{SnapshotReq: &wire.InstallSnapshotRequest{
			LeaderTerm: 4, LastIncludedIndex: 10, LastIncludedTerm: 4,
			TransferID: [16]byte{5}, TotalBytes: uint64(len(snapBytes)),
			ChunkSHA256: sha256.Sum256(snapBytes), Final: true, ChunkData: snapBytes,
		}})
	if err != nil || sRes.Payload.SnapshotResp.Receipt != wire.ReceiptInstalled {
		t.Fatalf("fixture InstallSnapshot failed: res=%+v err=%v", sRes, err)
	}

	// 5. Status override (e.g. StatusOverloaded)
	h.SetMethodStatus(wire.MethodProbe, wire.StatusOverloaded)
	if _, err := rt1.PeerClient().Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("ov")}}); !errors.Is(err, transport.SentinelError(transport.ErrOverloaded)) {
		t.Fatalf("expected ErrOverloaded, got %v", err)
	}
	h.SetMethodStatus(wire.MethodProbe, wire.StatusOK)

	invs := h.Invocations()
	if len(invs) != 6 || !invs[0].Fixture {
		t.Fatalf("expected 6 Fixture=true invocations, got %d (%+v)", len(invs), invs)
	}
}

func TestFaultProxyConfinementAndSuppression(t *testing.T) {
	// Refuse non-loopback proxy target.
	if _, err := transportfix.StartFaultProxy("10.1.2.3:7101", 0); err == nil {
		t.Fatalf("FaultProxy allowed non-loopback target")
	}

	cfg := fixtureTestConfig(t)
	h := transportfix.NewScriptedHandler()
	rt2, err := server.NewTransportRuntime(cfg, "node-2", server.RuntimeOptions{PeerHandler: h})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt2.Start(); err != nil {
		t.Fatal(err)
	}
	defer rt2.Close()

	fp, err := transportfix.StartFaultProxy(rt2.PeerAddr(), cfg.Transport.MaxOrdinaryFrameBytes)
	if err != nil {
		t.Fatal(err)
	}
	defer fp.Close()

	// Point node-1's client config at FaultProxy for node-2 (envelopes still carry node-1 -> node-2!).
	cfgViaProxy := cfg
	cfgViaProxy.Members[1].PeerAddr = fp.Addr()
	id1, err := transport.NewClusterIdentity(cfgViaProxy, "node-1")
	if err != nil {
		t.Fatal(err)
	}
	alloc1, _ := transport.NewAttemptAllocator()
	cl1, err := httppeer.NewClient(id1, alloc1, httppeer.ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cl1.Close()

	reached := make(chan struct{}, 1)
	if err := fp.AddRule(&transportfix.ProxyRule{
		Action:        transportfix.ProxySuppressResponse,
		RemainingUses: 1,
		Reached:       reached,
	}); err != nil {
		t.Fatal(err)
	}

	_, callErr := cl1.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("drop-reply")}})
	select {
	case <-reached:
	case <-time.After(time.Second):
		t.Fatalf("proxy never forwarded request to node-2")
	}
	var te *transport.TransportError
	if !errors.As(callErr, &te) || !te.DeliveryUncertain {
		t.Fatalf("expected DeliveryUncertain error on suppressed reply, got %v", callErr)
	}
	if len(h.Invocations()) != 1 {
		t.Fatalf("expected receiver invocation despite suppressed reply, got %d", len(h.Invocations()))
	}
	// Subsequent request passes through proxy cleanly once rule is consumed!
	res, err := cl1.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("after-heal")}})
	if err != nil || string(res.Payload.ProbeResp.Challenge) != "after-heal" {
		t.Fatalf("post-rule proxy probe failed: res=%+v err=%v", res, err)
	}
}
