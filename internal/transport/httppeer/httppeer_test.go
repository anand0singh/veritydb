package httppeer_test

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/transport"
	"veritydb/internal/transport/httppeer"
	"veritydb/internal/transport/wire"
)

func testClusterConfig(t *testing.T, modify func(*config.ClusterConfig)) config.ClusterConfig {
	t.Helper()
	// Allocate 6 fresh loopback TCP ports cleanly for isolated parallel tests.
	lns := make([]net.Listener, 6)
	addrs := make([]string, 6)
	for i := 0; i < 6; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("alloc ephemeral port: %v", err)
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
	    "attempt_timeout_ms": 200,
	    "handler_budget_ms": 180,
	    "snapshot_attempt_budget_ms": 1500,
	    "dial_timeout_ms": 100,
	    "response_header_timeout_ms": 150,
	    "shutdown_timeout_ms": 500
	  }
	}`, addrs[0], addrs[1], addrs[2], addrs[3], addrs[4], addrs[5])

	cfg, err := config.ParseBytes([]byte(raw), t.TempDir())
	if err != nil {
		t.Fatalf("ParseBytes: %v", err)
	}
	if modify != nil {
		modify(&cfg)
	}
	return cfg
}

type handlerFunc func(ctx context.Context, req transport.InboundRequest) (transport.OutboundReply, error)

func (f handlerFunc) HandlePeerRequest(ctx context.Context, req transport.InboundRequest) (transport.OutboundReply, error) {
	return f(ctx, req)
}

func startPeerServer(t *testing.T, cfg config.ClusterConfig, nodeID string, h transport.PeerHandler) *httppeer.Server {
	t.Helper()
	id, err := transport.NewClusterIdentity(cfg, nodeID)
	if err != nil {
		t.Fatalf("NewClusterIdentity(%s): %v", nodeID, err)
	}
	srv, err := httppeer.NewServer(id, h, httppeer.ServerOptions{})
	if err != nil {
		t.Fatalf("NewServer(%s): %v", nodeID, err)
	}
	if _, err := srv.Bind(); err != nil {
		t.Fatalf("Bind(%s): %v", nodeID, err)
	}
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve()
	}()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		<-done
	})
	return srv
}

func newPeerClient(t *testing.T, cfg config.ClusterConfig, nodeID string, opts httppeer.ClientOptions) *httppeer.Client {
	t.Helper()
	id, err := transport.NewClusterIdentity(cfg, nodeID)
	if err != nil {
		t.Fatalf("NewClusterIdentity(%s): %v", nodeID, err)
	}
	alloc, err := transport.NewAttemptAllocator()
	if err != nil {
		t.Fatalf("NewAttemptAllocator: %v", err)
	}
	cl, err := httppeer.NewClient(id, alloc, opts)
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	t.Cleanup(func() { _ = cl.Close() })
	return cl
}

func TestP05CFG04HTTPDialerZeroOnSelfAndUnknown(t *testing.T) {
	cfg := testClusterConfig(t, nil)
	_ = startPeerServer(t, cfg, "node-2", httppeer.NormalPeerHandler{})

	var dials atomic.Int64
	cl := newPeerClient(t, cfg, "node-1", httppeer.ClientOptions{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			dials.Add(1)
			return (&net.Dialer{Timeout: time.Second}).DialContext(ctx, network, addr)
		},
	})

	req := wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("ping")}}
	if _, err := cl.Call(context.Background(), "node-1", transport.CallerContext{}, wire.MethodProbe, req); !errors.Is(err, transport.SentinelError(transport.ErrUnknownTarget)) {
		t.Fatalf("self call err = %v", err)
	}
	if _, err := cl.Call(context.Background(), "node-99", transport.CallerContext{}, wire.MethodProbe, req); !errors.Is(err, transport.SentinelError(transport.ErrUnknownTarget)) {
		t.Fatalf("unknown target err = %v", err)
	}
	if dials.Load() != 0 {
		t.Fatalf("self/unknown call triggered %d network dials", dials.Load())
	}

	res, err := cl.Call(context.Background(), "node-2", transport.CallerContext{Generation: 1}, wire.MethodProbe, req)
	if err != nil || !bytes.Equal(res.Payload.ProbeResp.Challenge, []byte("ping")) {
		t.Fatalf("valid remote call after rejections failed: res=%+v err=%v", res, err)
	}
}

func TestP05CFG05ClusterMismatchAndUnknownSource(t *testing.T) {
	cfg := testClusterConfig(t, nil)
	var dispatches atomic.Int64
	srv := startPeerServer(t, cfg, "node-2", handlerFunc(func(ctx context.Context, req transport.InboundRequest) (transport.OutboundReply, error) {
		dispatches.Add(1)
		return httppeer.NormalPeerHandler{}.HandlePeerRequest(ctx, req)
	}))

	n2, _ := cfg.MemberByNodeID("node-2")
	url := "http://" + n2.PeerAddr + wire.RoutePeerRPC
	httpCl := &http.Client{Timeout: time.Second}

	badCluster := append([]byte(nil), cfg.ClusterID[:]...)
	badCluster[0] ^= 0xff

	sendRaw := func(cluster, src, dst []byte, method wire.Method, pay wire.Payload) (*http.Response, []byte) {
		raw, err := wire.EncodeFrame(wire.Frame{
			Header: wire.EnvelopeHeader{
				Version: wire.Version, Direction: wire.DirectionRequest, Method: method,
				InstanceToken: [16]byte{1, 2, 3}, AttemptSeq: 1,
				Cluster: cluster, Source: src, Destination: dst,
			},
			Payload: pay,
		}, wire.DefaultGenericBounds())
		if err != nil {
			t.Fatalf("encode raw: %v", err)
		}
		req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(raw))
		req.Header.Set("Content-Type", wire.MediaTypePeerV1)
		resp, err := httpCl.Do(req)
		if err != nil {
			t.Fatalf("http Do: %v", err)
		}
		body, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp, body
	}

	cid := cfg.ClusterID
	probePay := wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("secret-probe")}}
	votePay := wire.Payload{VoteReq: &wire.RequestVoteRequest{CandidateTerm: 2}}

	cases := []struct {
		name    string
		cluster []byte
		src     string
		dst     string
		method  wire.Method
		pay     wire.Payload
	}{
		{"wrong_cluster_probe", badCluster, "node-1", "node-2", wire.MethodProbe, probePay},
		{"wrong_cluster_vote", badCluster, "node-1", "node-2", wire.MethodRequestVote, votePay},
		{"unknown_source_probe", cid[:], "rogue-node", "node-2", wire.MethodProbe, probePay},
		{"self_as_source_vote", cid[:], "node-2", "node-2", wire.MethodRequestVote, votePay},
		{"wrong_destination_node3", cid[:], "node-1", "node-3", wire.MethodProbe, probePay},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, body := sendRaw(tc.cluster, []byte(tc.src), []byte(tc.dst), tc.method, tc.pay)
			if resp.StatusCode != http.StatusForbidden {
				t.Fatalf("%s status = %d, want 403", tc.name, resp.StatusCode)
			}
			if strings.Contains(string(body), tc.src) || strings.Contains(string(body), tc.dst) {
				t.Fatalf("%s error echoed identity in body: %q", tc.name, string(body))
			}
		})
	}
	if dispatches.Load() != 0 {
		t.Fatalf("handler dispatched %d times on rejected identities", dispatches.Load())
	}

	// Control probe passes after rejections and listener stays healthy.
	cl := newPeerClient(t, cfg, "node-1", httppeer.ClientOptions{})
	if _, err := cl.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe, probePay); err != nil {
		t.Fatalf("healthy control probe failed: %v", err)
	}
	if d := srv.DiagnosticsSnapshot(cl.Diagnostics()); d.InboundMismatches != 5 {
		t.Fatalf("InboundMismatches = %d, want 5", d.InboundMismatches)
	}
}

func TestP05CFG06RouteAndSnapshotIsolation(t *testing.T) {
	cfg := testClusterConfig(t, nil)
	var dispatches atomic.Int64
	_ = startPeerServer(t, cfg, "node-2", handlerFunc(func(ctx context.Context, req transport.InboundRequest) (transport.OutboundReply, error) {
		dispatches.Add(1)
		return httppeer.NormalPeerHandler{}.HandlePeerRequest(ctx, req)
	}))
	n2, _ := cfg.MemberByNodeID("node-2")
	httpCl := &http.Client{Timeout: time.Second}
	cid := cfg.ClusterID

	// Send InstallSnapshot frame to ordinary /peer/v1/rpc route -> rejected before dispatch.
	snapPay := make([]byte, 8)
	snapFrame, err := wire.EncodeFrame(wire.Frame{
		Header: wire.EnvelopeHeader{
			Version: wire.Version, Direction: wire.DirectionRequest, Method: wire.MethodInstallSnapshot,
			InstanceToken: [16]byte{1}, AttemptSeq: 1, Cluster: cid[:], Source: []byte("node-1"), Destination: []byte("node-2"),
		},
		Payload: wire.Payload{SnapshotReq: &wire.InstallSnapshotRequest{
			LeaderTerm: 1, LastIncludedIndex: 1, LastIncludedTerm: 1,
			TransferID: [16]byte{2}, TotalBytes: 8, ChunkOffset: 0,
			ChunkSHA256: sha256.Sum256(snapPay), Final: true, ChunkData: snapPay,
		}},
	}, wire.DefaultSnapshotBounds())
	if err != nil {
		t.Fatalf("encode snapshot: %v", err)
	}
	req1, _ := http.NewRequest(http.MethodPost, "http://"+n2.PeerAddr+wire.RoutePeerRPC, bytes.NewReader(snapFrame))
	req1.Header.Set("Content-Type", wire.MediaTypePeerV1)
	resp1, err := httpCl.Do(req1)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp1.Body.Close()
	if resp1.StatusCode != http.StatusBadRequest {
		t.Fatalf("snapshot on ordinary route status = %d, want 400", resp1.StatusCode)
	}

	// Send Probe frame to /peer/v1/snapshot-chunk route -> rejected before dispatch.
	probeFrame, _ := wire.EncodeFrame(wire.Frame{
		Header: wire.EnvelopeHeader{
			Version: wire.Version, Direction: wire.DirectionRequest, Method: wire.MethodProbe,
			InstanceToken: [16]byte{1}, AttemptSeq: 2, Cluster: cid[:], Source: []byte("node-1"), Destination: []byte("node-2"),
		},
		Payload: wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("hi")}},
	}, wire.DefaultOrdinaryBounds())
	req2, _ := http.NewRequest(http.MethodPost, "http://"+n2.PeerAddr+wire.RouteSnapshotChunk, bytes.NewReader(probeFrame))
	req2.Header.Set("Content-Type", wire.MediaTypePeerV1)
	resp2, err := httpCl.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp2.Body.Close()
	if resp2.StatusCode != http.StatusBadRequest {
		t.Fatalf("probe on snapshot route status = %d, want 400", resp2.StatusCode)
	}

	if dispatches.Load() != 0 {
		t.Fatalf("cross-route requests reached handler (%d dispatches)", dispatches.Load())
	}
}

func TestP05CFG07RedirectAndProxyConfinement(t *testing.T) {
	var target2Hits atomic.Int64
	srv2 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		target2Hits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer srv2.Close()

	srv1 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, srv2.URL+wire.RoutePeerRPC, http.StatusTemporaryRedirect)
	}))
	defer srv1.Close()

	var proxyHits atomic.Int64
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proxyHits.Add(1)
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer proxySrv.Close()

	// Note: deliberately do not call t.Parallel() because this verifies HTTP_PROXY immunity.
	t.Setenv("HTTP_PROXY", proxySrv.URL)
	t.Setenv("HTTPS_PROXY", proxySrv.URL)
	t.Setenv("http_proxy", proxySrv.URL)

	cfg := testClusterConfig(t, func(c *config.ClusterConfig) {
		c.Members[1].PeerAddr = strings.TrimPrefix(srv1.URL, "http://")
	})
	cl := newPeerClient(t, cfg, "node-1", httppeer.ClientOptions{})

	_, err := cl.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe, wire.Payload{
		ProbeReq: &wire.ProbeRequest{Challenge: []byte("no-redirect")},
	})
	if !errors.Is(err, transport.SentinelError(transport.ErrHTTPRejected)) {
		t.Fatalf("expected ErrHTTPRejected on redirect, got %v", err)
	}
	if target2Hits.Load() != 0 {
		t.Fatalf("redirect target received %d hits, want 0", target2Hits.Load())
	}
	if proxyHits.Load() != 0 {
		t.Fatalf("HTTP_PROXY received %d hits, want 0", proxyHits.Load())
	}
}

func TestP05FRM05HTTPSStreamingCapsAndAdmittedBytes(t *testing.T) {
	// Tight frame cap config so oversized streaming is fast and unmistakable.
	cfg := testClusterConfig(t, nil)
	var dispatches atomic.Int64
	srv := startPeerServer(t, cfg, "node-2", handlerFunc(func(ctx context.Context, req transport.InboundRequest) (transport.OutboundReply, error) {
		dispatches.Add(1)
		return httppeer.NormalPeerHandler{}.HandlePeerRequest(ctx, req)
	}))
	n2, _ := cfg.MemberByNodeID("node-2")
	httpCl := &http.Client{Timeout: 2 * time.Second}
	url := "http://" + n2.PeerAddr + wire.RoutePeerRPC

	// Declared Content-Length > MaxOrdinaryFrameBytes -> 413 prior to read
	oversized := bytes.Repeat([]byte("A"), 2048)
	reqBig, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(oversized))
	reqBig.Header.Set("Content-Type", wire.MediaTypePeerV1)
	reqBig.ContentLength = int64(cfg.Transport.MaxOrdinaryFrameBytes + 1)
	// Raw TCP write so stdlib Client doesn't mismatch Content-Length vs actual bytes on short write.
	conn, err := net.DialTimeout("tcp", n2.PeerAddr, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = fmt.Fprintf(conn, "POST %s HTTP/1.1\r\nHost: %s\r\nContent-Type: %s\r\nContent-Length: %d\r\n\r\n",
		wire.RoutePeerRPC, n2.PeerAddr, wire.MediaTypePeerV1, cfg.Transport.MaxOrdinaryFrameBytes+1)
	resp, err := http.ReadResponse(bufio.NewReader(conn), reqBig)
	_ = conn.Close()
	if err != nil {
		t.Fatalf("ReadResponse declared oversized: %v", err)
	}
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("declared oversized status = %d, want 413", resp.StatusCode)
	}
	_ = resp.Body.Close()

	// Chunked body exceeding cap -> 413 and releases byte budget
	chunkedReader := io.LimitReader(infiniteZeroReader{}, int64(cfg.Transport.MaxOrdinaryFrameBytes+128))
	reqChunk, _ := http.NewRequest(http.MethodPost, url, chunkedReader)
	reqChunk.Header.Set("Content-Type", wire.MediaTypePeerV1)
	reqChunk.ContentLength = -1 // force chunked
	respChunk, err := httpCl.Do(reqChunk)
	if err != nil {
		t.Fatalf("chunked oversized Do: %v", err)
	}
	_ = respChunk.Body.Close()
	if respChunk.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("chunked oversized status = %d, want 413", respChunk.StatusCode)
	}
	if dispatches.Load() != 0 {
		t.Fatalf("handler unexpectedly invoked %d times", dispatches.Load())
	}
	if d := srv.DiagnosticsSnapshot(transport.DiagnosticsSnapshot{}); d.AdmittedBytes != 0 || d.InflightIncoming != 0 {
		t.Fatalf("byte/slot leak after oversized rejections: %+v", d)
	}
}

type infiniteZeroReader struct{}

func (infiniteZeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

func TestP05FRM06HTTPMediaTypeEncodingMethod(t *testing.T) {
	cfg := testClusterConfig(t, nil)
	var dispatches atomic.Int64
	_ = startPeerServer(t, cfg, "node-2", handlerFunc(func(ctx context.Context, req transport.InboundRequest) (transport.OutboundReply, error) {
		dispatches.Add(1)
		return httppeer.NormalPeerHandler{}.HandlePeerRequest(ctx, req)
	}))
	n2, _ := cfg.MemberByNodeID("node-2")
	cid := cfg.ClusterID
	validBytes, _ := wire.EncodeFrame(wire.Frame{
		Header: wire.EnvelopeHeader{
			Version: wire.Version, Direction: wire.DirectionRequest, Method: wire.MethodProbe,
			InstanceToken: [16]byte{1}, AttemptSeq: 1, Cluster: cid[:], Source: []byte("node-1"), Destination: []byte("node-2"),
		},
		Payload: wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("ok")}},
	}, wire.DefaultOrdinaryBounds())

	httpCl := &http.Client{Timeout: time.Second}
	tests := []struct {
		name     string
		method   string
		path     string
		ct       string
		ce       string
		wantCode int
	}{
		{"wrong_method_get", http.MethodGet, wire.RoutePeerRPC, wire.MediaTypePeerV1, "", http.StatusMethodNotAllowed},
		{"missing_ct", http.MethodPost, wire.RoutePeerRPC, "", "", http.StatusUnsupportedMediaType},
		{"ct_with_params", http.MethodPost, wire.RoutePeerRPC, wire.MediaTypePeerV1 + "; charset=utf-8", "", http.StatusUnsupportedMediaType},
		{"compressed_gzip", http.MethodPost, wire.RoutePeerRPC, wire.MediaTypePeerV1, "gzip", http.StatusUnsupportedMediaType},
		{"unexpected_query", http.MethodPost, wire.RoutePeerRPC + "?foo=1", wire.MediaTypePeerV1, "", http.StatusBadRequest},
		{"wrong_route_v2", http.MethodPost, "/peer/v2/rpc", wire.MediaTypePeerV1, "", http.StatusNotFound},
		{"double_slash_path", http.MethodPost, "//peer/v1/rpc", wire.MediaTypePeerV1, "", http.StatusBadRequest},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			req, _ := http.NewRequest(tc.method, "http://"+n2.PeerAddr+tc.path, bytes.NewReader(validBytes))
			if tc.ct != "" {
				req.Header.Set("Content-Type", tc.ct)
			}
			if tc.ce != "" {
				req.Header.Set("Content-Encoding", tc.ce)
			}
			resp, err := httpCl.Do(req)
			if err != nil {
				t.Fatalf("%s Do: %v", tc.name, err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != tc.wantCode {
				t.Fatalf("%s status = %d, want %d", tc.name, resp.StatusCode, tc.wantCode)
			}
		})
	}
	if dispatches.Load() != 0 {
		t.Fatalf("bad HTTP envelopes dispatched handler %d times", dispatches.Load())
	}

	// Valid control with Content-Encoding: identity succeeds.
	reqOK, _ := http.NewRequest(http.MethodPost, "http://"+n2.PeerAddr+wire.RoutePeerRPC, bytes.NewReader(validBytes))
	reqOK.Header.Set("Content-Type", wire.MediaTypePeerV1)
	reqOK.Header.Set("Content-Encoding", "identity")
	respOK, err := httpCl.Do(reqOK)
	if err != nil {
		t.Fatal(err)
	}
	_ = respOK.Body.Close()
	if respOK.StatusCode != http.StatusOK {
		t.Fatalf("identity control status = %d, want 200", respOK.StatusCode)
	}
}

func TestP05LIF03ConcurrentOutOfOrderCompletion(t *testing.T) {
	cfg := testClusterConfig(t, nil)
	firstEntered := make(chan struct{})
	releaseFirst := make(chan struct{})

	_ = startPeerServer(t, cfg, "node-2", handlerFunc(func(ctx context.Context, req transport.InboundRequest) (transport.OutboundReply, error) {
		ch := req.Payload.ProbeReq.Challenge
		if string(ch) == "slow-1" {
			close(firstEntered)
			select {
			case <-releaseFirst:
			case <-ctx.Done():
				return transport.OutboundReply{Status: wire.StatusReceiverDeadline}, nil
			}
		}
		return httppeer.NormalPeerHandler{}.HandlePeerRequest(ctx, req)
	}))

	cl := newPeerClient(t, cfg, "node-1", httppeer.ClientOptions{})
	var mu sync.Mutex
	var completionOrder []string

	resCh1 := make(chan transport.CallResult, 1)
	errCh1 := make(chan error, 1)
	go func() {
		r, err := cl.Call(context.Background(), "node-2", transport.CallerContext{Generation: 10}, wire.MethodProbe,
			wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("slow-1")}})
		if err == nil {
			mu.Lock()
			completionOrder = append(completionOrder, "first")
			mu.Unlock()
		}
		resCh1 <- r
		errCh1 <- err
	}()

	<-firstEntered

	// Issue second request on same peer while first is blocked: MUST finish first!
	r2, err2 := cl.Call(context.Background(), "node-2", transport.CallerContext{Generation: 20}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("fast-2")}})
	if err2 != nil || string(r2.Payload.ProbeResp.Challenge) != "fast-2" || r2.Attempt.Caller.Generation != 20 {
		t.Fatalf("second request failed: res=%+v err=%v", r2, err2)
	}
	mu.Lock()
	completionOrder = append(completionOrder, "second")
	mu.Unlock()

	close(releaseFirst)
	r1 := <-resCh1
	err1 := <-errCh1
	if err1 != nil || string(r1.Payload.ProbeResp.Challenge) != "slow-1" || r1.Attempt.Caller.Generation != 10 {
		t.Fatalf("first request failed: res=%+v err=%v", r1, err1)
	}
	if r1.Attempt.AttemptSeq == r2.Attempt.AttemptSeq {
		t.Fatalf("concurrent calls shared AttemptSeq %d", r1.Attempt.AttemptSeq)
	}
	if strings.Join(completionOrder, ",") != "second,first" {
		t.Fatalf("completionOrder = %v, want [second first]", completionOrder)
	}
}

func TestP05LIF04And05ParentDeadlineAndLostResponseUncertainty(t *testing.T) {
	cfg := testClusterConfig(t, func(c *config.ClusterConfig) {
		c.Transport.AttemptTimeoutMS = 120
		c.Transport.ResponseHeaderTimeoutMS = 100
		c.Transport.HandlerBudgetMS = 110
	})
	var handlerMarks atomic.Int64
	entered := make(chan struct{}, 2)
	gate := make(chan struct{})

	srv := startPeerServer(t, cfg, "node-2", handlerFunc(func(ctx context.Context, req transport.InboundRequest) (transport.OutboundReply, error) {
		handlerMarks.Add(1)
		entered <- struct{}{}
		<-gate // Blocks intentionally past caller deadline, ignoring ctx to force sender timeout after execution!
		return httppeer.NormalPeerHandler{}.HandlePeerRequest(ctx, req)
	}))
	cl := newPeerClient(t, cfg, "node-1", httppeer.ClientOptions{})

	// Pre-canceled context makes zero network calls.
	canceledCtx, cancelNow := context.WithCancel(context.Background())
	cancelNow()
	if _, err := cl.Call(canceledCtx, "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("never-sent")}}); !errors.Is(err, context.Canceled) {
		t.Fatalf("pre-canceled call expected context.Canceled, got %v", err)
	}
	if handlerMarks.Load() != 0 {
		t.Fatalf("pre-canceled call executed remotely")
	}

	// Shorter caller deadline (35ms < 120ms budget) while receiver executes & delays reply -> DeliveryUncertain=true!
	shortCtx, cancelShort := context.WithTimeout(context.Background(), 35*time.Millisecond)
	defer cancelShort()
	_, err := cl.Call(shortCtx, "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("gate-hold")}})
	<-entered
	var te *transport.TransportError
	if !errors.As(err, &te) || te.Code != transport.ErrTimeout || !errors.Is(err, context.DeadlineExceeded) || !te.DeliveryUncertain {
		t.Fatalf("delayed handler timeout mismatch: err=%v (te=%+v)", err, te)
	}
	if handlerMarks.Load() != 1 {
		t.Fatalf("handler marker missing after timeout")
	}

	close(gate)
	// Allow goroutine exit cleanly.
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if d := srv.DiagnosticsSnapshot(cl.Diagnostics()); d.InflightIncoming == 0 && d.InflightOutgoing == 0 {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestP05LIF07SaturationControlReserveAndIsolation(t *testing.T) {
	cfg := testClusterConfig(t, func(c *config.ClusterConfig) {
		c.Transport.MaxAdmittedPeerRequests = 4
		c.Transport.ControlReserveSlots = 1 // 3 normal + 1 control reserve
		c.Transport.MaxInflightPerPeer = 2
		c.Transport.AttemptTimeoutMS = 400
		c.Transport.HandlerBudgetMS = 350
		c.Transport.ResponseHeaderTimeoutMS = 350
	})
	holdGate := make(chan struct{})
	n2Entered := make(chan struct{}, 8)

	// Peer node-2 accepts normal requests and holds RequestVote only if not Probe-control-check.
	srv2 := startPeerServer(t, cfg, "node-2", handlerFunc(func(ctx context.Context, req transport.InboundRequest) (transport.OutboundReply, error) {
		if req.Method == wire.MethodRequestVote {
			return transport.OutboundReply{Status: wire.StatusUnsupportedCapability}, nil
		}
		if req.Method == wire.MethodProbe && string(req.Payload.ProbeReq.Challenge) == "hold" {
			n2Entered <- struct{}{}
			select {
			case <-holdGate:
			case <-ctx.Done():
			}
		}
		return httppeer.NormalPeerHandler{}.HandlePeerRequest(ctx, req)
	}))
	_ = startPeerServer(t, cfg, "node-3", httppeer.NormalPeerHandler{})

	cl1 := newPeerClient(t, cfg, "node-1", httppeer.ClientOptions{})
	cl3 := newPeerClient(t, cfg, "node-3", httppeer.ClientOptions{})

	// Saturate node-2's 3 normal slots (2 from cl1 + 1 from cl3).
	var wg sync.WaitGroup
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = cl1.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("hold")}})
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		_, _ = cl3.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("hold")}})
	}()
	for i := 0; i < 3; i++ {
		<-n2Entered
	}

	// Outbound call #3 on cl1 to node-2 hits per-peer cap (2) immediately -> ErrOverloaded, while cl1->node-3 still succeeds!
	if _, err := cl1.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("extra")}}); !errors.Is(err, transport.SentinelError(transport.ErrOverloaded)) {
		t.Fatalf("per-peer saturation expected ErrOverloaded, got %v", err)
	}
	if _, err := cl1.Call(context.Background(), "node-3", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("isolated-n3")}}); err != nil {
		t.Fatalf("isolated peer node-3 failed during node-2 saturation: %v", err)
	}

	// Small-control request (RequestVote) from node-3 uses control reserve slot on node-2 even while 3/3 normal slots are busy!
	_, voteErr := cl3.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodRequestVote,
		wire.Payload{VoteReq: &wire.RequestVoteRequest{CandidateTerm: 1}})
	if !errors.Is(voteErr, transport.SentinelError(transport.ErrRemoteUnsupported)) {
		t.Fatalf("small control RequestVote through reserve failed: err=%v (want StatusUnsupportedCapability)", voteErr)
	}

	close(holdGate)
	wg.Wait()

	d := srv2.DiagnosticsSnapshot(cl1.Diagnostics())
	if d.PeakInflightIn > int64(cfg.Transport.MaxAdmittedPeerRequests) || d.AdmittedBytes != 0 || d.InflightIncoming != 0 {
		t.Fatalf("post-saturation invariants violated: %+v", d)
	}

	// Follow-up Probe must succeed after saturation drains.
	if _, err := cl1.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("recovered")}}); err != nil {
		t.Fatalf("post-saturation Probe failed: %v", err)
	}
}

func TestP05LIF10AndRPC10SlowMalformedAndNormalUnsupported(t *testing.T) {
	cfg := testClusterConfig(t, func(c *config.ClusterConfig) {
		c.Transport.AttemptTimeoutMS = 120
		c.Transport.ResponseHeaderTimeoutMS = 80
		c.Transport.SnapshotAttemptBudgetMS = 1200
	})
	_ = startPeerServer(t, cfg, "node-3", httppeer.NormalPeerHandler{})
	cl := newPeerClient(t, cfg, "node-1", httppeer.ClientOptions{})

	// 1. Against real NormalPeerHandler on node-3: Probe succeeds; RequestVote/AppendEntries/InstallSnapshot return StatusUnsupportedCapability.
	if _, err := cl.Call(context.Background(), "node-3", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("normal")}}); err != nil {
		t.Fatalf("normal Probe failed: %v", err)
	}
	if _, err := cl.Call(context.Background(), "node-3", transport.CallerContext{}, wire.MethodRequestVote,
		wire.Payload{VoteReq: &wire.RequestVoteRequest{CandidateTerm: 1}}); !errors.Is(err, transport.SentinelError(transport.ErrRemoteUnsupported)) {
		t.Fatalf("normal RequestVote expected ErrRemoteUnsupported, got %v", err)
	}
	if _, err := cl.Call(context.Background(), "node-3", transport.CallerContext{}, wire.MethodAppendEntries,
		wire.Payload{AppendReq: &wire.AppendEntriesRequest{LeaderTerm: 1}}); !errors.Is(err, transport.SentinelError(transport.ErrRemoteUnsupported)) {
		t.Fatalf("normal AppendEntries expected ErrRemoteUnsupported, got %v", err)
	}
	snapData := []byte("snapshot-payload")
	if _, err := cl.Call(context.Background(), "node-3", transport.CallerContext{}, wire.MethodInstallSnapshot,
		wire.Payload{SnapshotReq: &wire.InstallSnapshotRequest{
			LeaderTerm: 1, LastIncludedIndex: 1, LastIncludedTerm: 1,
			TransferID: [16]byte{1}, TotalBytes: uint64(len(snapData)),
			ChunkSHA256: sha256.Sum256(snapData), Final: true, ChunkData: snapData,
		}}); !errors.Is(err, transport.SentinelError(transport.ErrRemoteUnsupported)) {
		t.Fatalf("normal InstallSnapshot expected ErrRemoteUnsupported, got %v", err)
	}

	// 2. Snapshot chunk hitting separate 5s client (> ResponseHeaderTimeout 80ms) proves separate http.Client!
	n2, _ := cfg.MemberByNodeID("node-2")
	cid := cfg.ClusterID
	rawSnapSrv, err := net.Listen("tcp", n2.PeerAddr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = rawSnapSrv.Close() })

	var rawMode atomic.Int32 // 0=delayed-snapshot-ok, 1=stalled-hdr, 2=bad-binary-200, 3=http-500, 4=oversized-resp
	srvErr := make(chan error, 1)
	go func() {
		httpSrv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch rawMode.Load() {
			case 0:
				time.Sleep(150 * time.Millisecond) // exceeds ordinary 80ms ResponseHeaderTimeout!
				rawBody, _ := io.ReadAll(r.Body)
				f, _ := wire.DecodeFrame(rawBody, wire.DefaultSnapshotBounds())
				respBytes, _ := wire.EncodeFrame(wire.Frame{
					Header: wire.EnvelopeHeader{
						Version: wire.Version, Direction: wire.DirectionResponse, Method: wire.MethodInstallSnapshot,
						Status: wire.StatusUnsupportedCapability, InstanceToken: f.Header.InstanceToken, AttemptSeq: f.Header.AttemptSeq,
						Cluster: cid[:], Source: []byte("node-2"), Destination: []byte("node-1"),
					},
				}, wire.DefaultSnapshotBounds())
				w.Header().Set("Content-Type", wire.MediaTypePeerV1)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write(respBytes)
			case 1:
				time.Sleep(250 * time.Millisecond)
			case 2:
				w.Header().Set("Content-Type", wire.MediaTypePeerV1)
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("not-a-valid-binary-frame"))
			case 3:
				w.Header().Set("Content-Type", wire.MediaTypePeerV1)
				w.WriteHeader(http.StatusInternalServerError)
				_, _ = w.Write([]byte("boom"))
			case 4:
				w.Header().Set("Content-Type", wire.MediaTypePeerV1)
				w.Header().Set("Content-Length", strconv.Itoa(cfg.Transport.MaxOrdinaryFrameBytes+64))
				w.WriteHeader(http.StatusOK)
			}
		})}
		srvErr <- httpSrv.Serve(rawSnapSrv)
	}()

	// Case 0: Snapshot call succeeds past ordinary ResponseHeaderTimeoutMS (80ms) using snapshotClient!
	_, err = cl.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodInstallSnapshot,
		wire.Payload{SnapshotReq: &wire.InstallSnapshotRequest{
			LeaderTerm: 1, LastIncludedIndex: 1, LastIncludedTerm: 1,
			TransferID: [16]byte{3}, TotalBytes: uint64(len(snapData)),
			ChunkSHA256: sha256.Sum256(snapData), Final: true, ChunkData: snapData,
		}})
	if !errors.Is(err, transport.SentinelError(transport.ErrRemoteUnsupported)) {
		t.Fatalf("snapshot separate timeout failed (likely shared 80ms header timeout): err=%v", err)
	}

	probeReq := wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("fault-test")}}
	for _, tc := range []struct {
		mode int32
		want transport.TransportErrorCode
	}{
		{1, transport.ErrTimeout},
		{2, transport.ErrMalformedResponse},
		{3, transport.ErrHTTPRejected},
		{4, transport.ErrMalformedResponse},
	} {
		rawMode.Store(tc.mode)
		_, fErr := cl.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe, probeReq)
		var te *transport.TransportError
		if !errors.As(fErr, &te) || te.Code != tc.want {
			t.Fatalf("fault mode %d got err=%v, want %s", tc.mode, fErr, tc.want)
		}
	}
	_ = filepath.Clean(".")
	_ = binary.BigEndian
}

func TestP05LIF06CancellationRaceHTTP(t *testing.T) {
	cfg := testClusterConfig(t, nil)
	releaseMu := sync.Mutex{}
	var releaseGate chan struct{}

	srv := startPeerServer(t, cfg, "node-2", handlerFunc(func(ctx context.Context, req transport.InboundRequest) (transport.OutboundReply, error) {
		releaseMu.Lock()
		ch := releaseGate
		releaseMu.Unlock()
		if ch != nil {
			select {
			case <-ch:
			case <-ctx.Done():
				return transport.OutboundReply{Status: wire.StatusReceiverDeadline}, nil
			}
		}
		return httppeer.NormalPeerHandler{}.HandlePeerRequest(ctx, req)
	}))
	cl := newPeerClient(t, cfg, "node-1", httppeer.ClientOptions{})

	for iter := 0; iter < 10; iter++ {
		gate := make(chan struct{})
		releaseMu.Lock()
		releaseGate = gate
		releaseMu.Unlock()

		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan int, 1)
		go func(i int) {
			want := []byte(fmt.Sprintf("race-%d", i))
			res, err := cl.Call(ctx, "node-2", transport.CallerContext{Generation: uint64(i)}, wire.MethodProbe,
				wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: want}})
			if err == nil && !bytes.Equal(res.Payload.ProbeResp.Challenge, want) {
				t.Errorf("corrupted challenge on race iter %d", i)
			}
			done <- 1
		}(iter)

		time.Sleep(time.Duration(iter%3) * time.Millisecond)
		if iter%2 == 0 {
			close(gate)
			cancel()
		} else {
			cancel()
			close(gate)
		}
		if got := <-done; got != 1 {
			t.Fatalf("unexpected completion count %d", got)
		}
	}

	releaseMu.Lock()
	releaseGate = nil
	releaseMu.Unlock()
	if _, err := cl.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("post-race")}}); err != nil {
		t.Fatalf("post-race probe failed: %v", err)
	}
	deadline := time.Now().Add(500 * time.Millisecond)
	var d transport.DiagnosticsSnapshot
	for {
		d = srv.DiagnosticsSnapshot(cl.Diagnostics())
		if d.InflightIncoming == 0 && d.InflightOutgoing == 0 && d.AdmittedBytes == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("leaked slots/bytes after cancel races: %+v", d)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestP05FRM07HTTPByteOwnershipAndConcurrentIsolation(t *testing.T) {
	cfg := testClusterConfig(t, nil)
	_ = startPeerServer(t, cfg, "node-2", httppeer.NormalPeerHandler{})
	cl := newPeerClient(t, cfg, "node-1", httppeer.ClientOptions{})

	var wg sync.WaitGroup
	for g := 0; g < cfg.Transport.MaxInflightPerPeer; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 8; i++ {
				want := []byte(fmt.Sprintf("http-own-%d-%d", id, i))
				buf := append([]byte(nil), want...)
				res, err := cl.Call(context.Background(), "node-2", transport.CallerContext{Generation: uint64(id)}, wire.MethodProbe,
					wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: buf}})
				// Mutate caller slice immediately after Call returns and check retained response isolation.
				for j := range buf {
					buf[j] ^= 0xff
				}
				if err != nil {
					t.Errorf("concurrent call %d/%d failed: %v", id, i, err)
					return
				}
				if !bytes.Equal(res.Payload.ProbeResp.Challenge, want) {
					t.Errorf("response aliased mutated slice: got %q, want %q", res.Payload.ProbeResp.Challenge, want)
				}
			}
		}(g)
	}
	wg.Wait()

	// Oversized request header (> MaxHTTPHeaderBytes) must be rejected by server (431) without crashing or dispatching.
	n2, _ := cfg.MemberByNodeID("node-2")
	bigHdrReq, _ := http.NewRequest(http.MethodPost, "http://"+n2.PeerAddr+wire.RoutePeerRPC, bytes.NewReader([]byte{1}))
	bigHdrReq.Header.Set("Content-Type", wire.MediaTypePeerV1)
	bigHdrReq.Header.Set("X-Oversized-Pad", strings.Repeat("Z", cfg.Transport.MaxHTTPHeaderBytes+8192))
	httpCl := &http.Client{Timeout: time.Second}
	resp, err := httpCl.Do(bigHdrReq)
	if err != nil {
		t.Fatalf("oversized header request error: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusRequestHeaderFieldsTooLarge {
		t.Fatalf("oversized header status = %d, want 431", resp.StatusCode)
	}
}
