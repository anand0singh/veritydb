package httppeer_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/transport"
	"veritydb/internal/transport/httppeer"
	"veritydb/internal/transport/wire"
)

func benchClusterConfig(b *testing.B) config.ClusterConfig {
	b.Helper()
	lns := make([]net.Listener, 6)
	addrs := make([]string, 6)
	for i := 0; i < 6; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			b.Fatal(err)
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
	    "attempt_timeout_ms": 1000,
	    "handler_budget_ms": 800,
	    "response_header_timeout_ms": 800,
	    "snapshot_attempt_budget_ms": 5000,
	    "max_inflight_per_peer": 16,
	    "max_admitted_peer_requests": 32,
	    "max_peer_connections": 64
	  }
	}`, addrs[0], addrs[1], addrs[2], addrs[3], addrs[4], addrs[5])
	cfg, err := config.ParseBytes([]byte(raw), b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	return cfg
}

func startBenchServerAndClient(b *testing.B, cfg config.ClusterConfig, h transport.PeerHandler) (*httppeer.Server, *httppeer.Client) {
	b.Helper()
	id2, _ := transport.NewClusterIdentity(cfg, "node-2")
	srv, err := httppeer.NewServer(id2, h, httppeer.ServerOptions{})
	if err != nil {
		b.Fatal(err)
	}
	if _, err := srv.Bind(); err != nil {
		b.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve() }()
	b.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		<-done
	})

	id1, _ := transport.NewClusterIdentity(cfg, "node-1")
	alloc, _ := transport.NewAttemptAllocator()
	cl, err := httppeer.NewClient(id1, alloc, httppeer.ClientOptions{})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = cl.Close() })
	return srv, cl
}

func BenchmarkHTTPPeerTransport(b *testing.B) {
	cfg := benchClusterConfig(b)
	_, cl := startBenchServerAndClient(b, cfg, httppeer.NormalPeerHandler{})

	probePay := wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("bench-loopback-probe")}}
	// Warm up connection pool once before measuring reused concurrency loops.
	if _, err := cl.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe, probePay); err != nil {
		b.Fatalf("warmup probe: %v", err)
	}

	for _, conc := range []int{1, 2, 4} {
		b.Run(fmt.Sprintf("ProbeReused_c%d", conc), func(b *testing.B) {
			b.ReportAllocs()
			b.ResetTimer()
			var rem atomic.Int64
			rem.Store(int64(b.N))
			var wg sync.WaitGroup
			wg.Add(conc)
			for w := 0; w < conc; w++ {
				go func() {
					defer wg.Done()
					for rem.Add(-1) >= 0 {
						if _, err := cl.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe, probePay); err != nil {
							b.Error(err)
							return
						}
					}
				}()
			}
			wg.Wait()
		})
	}

	b.Run("AppendUnsupportedReused_10Entries", func(b *testing.B) {
		cid := model.ClientID{1}
		var entries []wire.LogEntry
		for i := 0; i < 10; i++ {
			cmd, _ := model.EncodeUserCommand(model.UserCommand{
				ClientID: cid, Sequence: model.Sequence(i + 1),
				Mutations: []model.Mutation{{Kind: model.MutPut, Key: []byte("k"), Value: []byte("v")}},
			}, model.DefaultLimits())
			entries = append(entries, wire.LogEntry{Index: uint64(i + 1), Term: 1, Kind: wire.EntryKindUserTxn, Payload: cmd})
		}
		appPay := wire.Payload{AppendReq: &wire.AppendEntriesRequest{LeaderTerm: 1, Entries: entries}}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			_, err := cl.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodAppendEntries, appPay)
			if !errors.Is(err, transport.SentinelError(transport.ErrRemoteUnsupported)) {
				b.Fatal(err)
			}
		}
	})

	b.Run("SnapshotFixture_1MiBChunk", func(b *testing.B) {
		cfgSnap := benchClusterConfig(b)
		_, clSnap := startBenchServerAndClient(b, cfgSnap, handlerFunc(func(_ context.Context, req transport.InboundRequest) (transport.OutboundReply, error) {
			return transport.OutboundReply{
				Status: wire.StatusOK,
				Payload: wire.Payload{SnapshotResp: &wire.InstallSnapshotResponse{
					Term: 1, TransferID: req.Payload.SnapshotReq.TransferID,
					NextExpectedOffset: req.Payload.SnapshotReq.TotalBytes, Receipt: wire.ReceiptInstalled,
				}},
			}, nil
		}))
		chunk := bytes.Repeat([]byte{0x3c}, 1024*1024)
		sum := sha256.Sum256(chunk)
		snapPay := wire.Payload{SnapshotReq: &wire.InstallSnapshotRequest{
			LeaderTerm: 1, LastIncludedIndex: 10, LastIncludedTerm: 1,
			TransferID: [16]byte{9}, TotalBytes: uint64(len(chunk)),
			ChunkSHA256: sum, Final: true, ChunkData: chunk,
		}}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := clSnap.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodInstallSnapshot, snapPay); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// TestP05INT09SaturationAndResourcePeaks saturates server admission slots (12 normal + 4 control reserve = 16),
// verifies bounded overload rejections without exceeding configured caps, releases held work,
// and proves zero-leak quiescence plus subsequent successful requests.
func TestP05INT09SaturationAndResourcePeaks(t *testing.T) {
	cfg := testClusterConfig(t, func(c *config.ClusterConfig) {
		c.Transport.AttemptTimeoutMS = 500
		c.Transport.HandlerBudgetMS = 450
		c.Transport.ResponseHeaderTimeoutMS = 450
		c.Transport.MaxAdmittedPeerRequests = 8
		c.Transport.ControlReserveSlots = 2 // 6 normal + 2 control
		c.Transport.MaxInflightPerPeer = 4
		c.Transport.MaxPeerConnections = 16
	})

	hold := make(chan struct{})
	entered := make(chan struct{}, 16)
	srv := startPeerServer(t, cfg, "node-2", handlerFunc(func(ctx context.Context, req transport.InboundRequest) (transport.OutboundReply, error) {
		if req.Method == wire.MethodProbe && string(req.Payload.ProbeReq.Challenge) == "sat-hold" {
			entered <- struct{}{}
			select {
			case <-hold:
			case <-ctx.Done():
				return transport.OutboundReply{Status: wire.StatusReceiverDeadline}, nil
			}
		}
		return httppeer.NormalPeerHandler{}.HandlePeerRequest(ctx, req)
	}))

	cl1 := newPeerClient(t, cfg, "node-1", httppeer.ClientOptions{})
	cl3 := newPeerClient(t, cfg, "node-3", httppeer.ClientOptions{})

	var wg sync.WaitGroup
	// Hold 4 requests from node-1 + 2 requests from node-3 = 6/6 normal slots saturated!
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = cl1.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe,
				wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("sat-hold")}})
		}()
	}
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = cl3.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe,
				wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("sat-hold")}})
		}()
	}
	for i := 0; i < 6; i++ {
		<-entered
	}

	// Also occupy the 2 control reserve slots using cooperative RequestVote holds via separate hold? No, test extra normal via cl3 -> MUST hit ErrOverloaded (since normal=6/6 and reserve is for <=4KiB? Wait: Probe is small control too! So 2 more from cl3 take reserve=2/2, then 9th fails!)
	var overloads atomic.Int64
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := cl3.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe,
				wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("sat-hold")}})
			if errors.Is(err, transport.SentinelError(transport.ErrOverloaded)) {
				overloads.Add(1)
			}
		}()
	}
	for i := 0; i < 2; i++ {
		<-entered
	}

	deadline := time.Now().Add(time.Second)
	for overloads.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if overloads.Load() < 2 {
		t.Fatalf("expected >= 2 bounded ErrOverloaded rejections under saturation, got %d", overloads.Load())
	}

	close(hold)
	wg.Wait()

	d := srv.DiagnosticsSnapshot(cl1.Diagnostics())
	if d.PeakInflightIn > int64(cfg.Transport.MaxAdmittedPeerRequests) {
		t.Fatalf("PeakInflightIn %d exceeded MaxAdmittedPeerRequests %d", d.PeakInflightIn, cfg.Transport.MaxAdmittedPeerRequests)
	}
	if d.PeakAdmittedBytes > int64(cfg.Transport.MaxPeerAdmittedBytes) {
		t.Fatalf("PeakAdmittedBytes %d exceeded MaxPeerAdmittedBytes %d", d.PeakAdmittedBytes, cfg.Transport.MaxPeerAdmittedBytes)
	}
	if d.InflightIncoming != 0 || d.InflightOutgoing != 0 || d.AdmittedBytes != 0 {
		t.Fatalf("leaked resources after saturation release: %+v", d)
	}

	// Verify healthy recovery call succeeds after saturation.
	res, err := cl1.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("post-sat-ok")}})
	if err != nil || string(res.Payload.ProbeResp.Challenge) != "post-sat-ok" {
		t.Fatalf("post-saturation recovery probe failed: res=%+v err=%v", res, err)
	}
}
