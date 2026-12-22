package server_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/server"
	"veritydb/internal/transport"
	"veritydb/internal/transport/wire"
)

func serverTestConfig(t *testing.T) config.ClusterConfig {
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
	    "attempt_timeout_ms": 200,
	    "handler_budget_ms": 180,
	    "shutdown_timeout_ms": 300
	  }
	}`, addrs[0], addrs[1], addrs[2], addrs[3], addrs[4], addrs[5])
	cfg, err := config.ParseBytes([]byte(raw), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestP05CFG06WrongListenerSeparation(t *testing.T) {
	cfg := serverTestConfig(t)
	rt, err := server.NewTransportRuntime(cfg, "node-1", server.RuntimeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Start(); err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	n1, _ := cfg.MemberByNodeID("node-1")
	httpCl := &http.Client{Timeout: time.Second}

	// Client GET /v1/status sent to PEER listener must fail (404 / 405).
	respPeer, err := httpCl.Get("http://" + n1.PeerAddr + "/v1/status")
	if err != nil {
		t.Fatal(err)
	}
	_ = respPeer.Body.Close()
	if respPeer.StatusCode == http.StatusOK {
		t.Fatalf("peer listener exposed /v1/status")
	}

	// Peer POST /peer/v1/rpc sent to CLIENT listener must fail with 404.
	cid := cfg.ClusterID
	frame, _ := wire.EncodeFrame(wire.Frame{
		Header: wire.EnvelopeHeader{
			Version: wire.Version, Direction: wire.DirectionRequest, Method: wire.MethodProbe,
			InstanceToken: [16]byte{1}, AttemptSeq: 1, Cluster: cid[:], Source: []byte("node-2"), Destination: []byte("node-1"),
		},
		Payload: wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("wrong-listener")}},
	}, wire.DefaultOrdinaryBounds())
	req, _ := http.NewRequest(http.MethodPost, "http://"+n1.ClientAddr+wire.RoutePeerRPC, bytes.NewReader(frame))
	req.Header.Set("Content-Type", wire.MediaTypePeerV1)
	respCli, err := httpCl.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = respCli.Body.Close()
	if respCli.StatusCode != http.StatusNotFound {
		t.Fatalf("client listener accepted/misclassified /peer/v1/rpc with status %d, want 404", respCli.StatusCode)
	}
}

type blockingHandler struct {
	entered chan struct{}
	exited  atomic.Int64
}

func (b *blockingHandler) HandlePeerRequest(ctx context.Context, req transport.InboundRequest) (transport.OutboundReply, error) {
	if req.Method == wire.MethodProbe && string(req.Payload.ProbeReq.Challenge) == "coop-wait" {
		b.entered <- struct{}{}
		<-ctx.Done()
		b.exited.Add(1)
		return transport.OutboundReply{Status: wire.StatusShuttingDown}, nil
	}
	return transport.OutboundReply{
		Status:  wire.StatusOK,
		Payload: wire.Payload{ProbeResp: &wire.ProbeResponse{Challenge: req.Payload.ProbeReq.Challenge}},
	}, nil
}

func TestP05LIF08ShutdownUnderLoadAndRepeatedClose(t *testing.T) {
	cfg := serverTestConfig(t)
	h := &blockingHandler{entered: make(chan struct{}, 2)}
	rt2, err := server.NewTransportRuntime(cfg, "node-2", server.RuntimeOptions{PeerHandler: h})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt2.Start(); err != nil {
		t.Fatal(err)
	}

	rt1, err := server.NewTransportRuntime(cfg, "node-1", server.RuntimeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt1.Start(); err != nil {
		t.Fatal(err)
	}
	defer rt1.Close()

	// Start cooperative blocking inbound request on node-2.
	callDone := make(chan error, 1)
	go func() {
		_, err := rt1.PeerClient().Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe,
			wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("coop-wait")}})
		callDone <- err
	}()
	<-h.entered

	// Invoke Close concurrently from 4 goroutines while active request runs.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = rt2.Close()
		}()
	}
	wg.Wait()
	<-callDone

	if h.exited.Load() != 1 {
		t.Fatalf("cooperative handler did not exit via context cancellation")
	}
	if st := rt2.StatusSnapshot(); st.Live || st.TransportReady {
		t.Fatalf("closed runtime still reported ready: %+v", st)
	}
	// Verify ports were genuinely released (rebindable).
	n2, _ := cfg.MemberByNodeID("node-2")
	rebindPeer, err := net.Listen("tcp", n2.PeerAddr)
	if err != nil {
		t.Fatalf("peer port %s remained bound after Close: %v", n2.PeerAddr, err)
	}
	_ = rebindPeer.Close()
}

type closableListener struct {
	net.Listener
}

func TestP05LIF09StartupRollbackAndUnexpectedListenerExit(t *testing.T) {
	cfg := serverTestConfig(t)
	n1, _ := cfg.MemberByNodeID("node-1")

	// Occupy client_addr before Start(). Peer listener binds first, client bind fails -> peer MUST roll back!
	conflict, err := net.Listen("tcp", n1.ClientAddr)
	if err != nil {
		t.Fatal(err)
	}
	rtFail, err := server.NewTransportRuntime(cfg, "node-1", server.RuntimeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := rtFail.Start(); err == nil {
		t.Fatalf("expected startup failure on client port conflict")
	}
	// Verify peer_addr is NOT left bound after client bind failure.
	checkPeer, err := net.Listen("tcp", n1.PeerAddr)
	if err != nil {
		t.Fatalf("peer listener was NOT rolled back on startup failure: %v", err)
	}
	_ = checkPeer.Close()
	_ = conflict.Close()

	// Induce unexpected listener failure after startup -> TransportReady/Live turn false & FatalErr set.
	peerLn, err := net.Listen("tcp", n1.PeerAddr)
	if err != nil {
		t.Fatal(err)
	}
	rt2, err := server.NewTransportRuntime(cfg, "node-1", server.RuntimeOptions{PeerListener: &closableListener{peerLn}})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt2.Start(); err != nil {
		t.Fatal(err)
	}
	defer rt2.Close()

	_ = peerLn.Close()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		st := rt2.StatusSnapshot()
		if !st.TransportReady && !st.Live && rt2.FatalErr() != nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("runtime failed to clear readiness after unexpected peer listener close: status=%+v fatal=%v", rt2.StatusSnapshot(), rt2.FatalErr())
}

func TestP05INT07TruthfulClientAPIAndUnsupportedRoutes(t *testing.T) {
	cfg := serverTestConfig(t)
	rt, err := server.NewTransportRuntime(cfg, "node-1", server.RuntimeOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if err := rt.Start(); err != nil {
		t.Fatal(err)
	}
	defer rt.Close()

	n1, _ := cfg.MemberByNodeID("node-1")
	base := "http://" + n1.ClientAddr
	httpCl := &http.Client{Timeout: time.Second}

	for _, path := range []string{"/health/live", "/health/transport-ready"} {
		resp, err := httpCl.Get(base + path)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s failed: resp=%v err=%v", path, resp, err)
		}
		_ = resp.Body.Close()
	}

	// /health/ready MUST return 503 with CONSENSUS_NOT_IMPLEMENTED.
	respReady, err := httpCl.Get(base + "/health/ready")
	if err != nil {
		t.Fatal(err)
	}
	bodyReady, _ := io.ReadAll(respReady.Body)
	_ = respReady.Body.Close()
	if respReady.StatusCode != http.StatusServiceUnavailable || !strings.Contains(string(bodyReady), "CONSENSUS_NOT_IMPLEMENTED") {
		t.Fatalf("/health/ready = %d %q", respReady.StatusCode, string(bodyReady))
	}

	// /v1/status returns truthful transport-only metadata without invented Raft fields.
	respSt, err := httpCl.Get(base + "/v1/status")
	if err != nil || respSt.StatusCode != http.StatusOK {
		t.Fatalf("/v1/status failed: %v", err)
	}
	rawSt, _ := io.ReadAll(respSt.Body)
	_ = respSt.Body.Close()
	var st server.ClientStatus
	if err := json.Unmarshal(rawSt, &st); err != nil {
		t.Fatalf("decode ClientStatus: %v", err)
	}
	if st.Mode != "transport-only" || st.ClusterWriteReady || st.StrongReadReady || !st.TransportReady {
		t.Fatalf("unexpected ClientStatus truthfulness flags: %+v", st)
	}
	if strings.Contains(string(rawSt), `"commit_index"`) || strings.Contains(string(rawSt), `"role"`) {
		t.Fatalf("/v1/status exposed forbidden consensus fields: %s", string(rawSt))
	}

	// Well-formed /v1/transactions -> 501 ERR_NOT_IMPLEMENTED; malformed -> 400.
	validCmd, _ := model.EncodeUserCommand(model.UserCommand{
		ClientID:  model.ClientID{1},
		Sequence:  1,
		Mutations: []model.Mutation{{Kind: model.MutPut, Key: []byte("k"), Value: []byte("v")}},
	}, model.DefaultLimits())
	goodTxnBody, _ := json.Marshal(map[string]string{"command_b64": base64.StdEncoding.EncodeToString(validCmd)})
	rTxnOKShape, err := httpCl.Post(base+"/v1/transactions", "application/json", bytes.NewReader(goodTxnBody))
	if err != nil {
		t.Fatal(err)
	}
	_ = rTxnOKShape.Body.Close()
	if rTxnOKShape.StatusCode != http.StatusNotImplemented {
		t.Fatalf("valid /v1/transactions expected 501, got %d", rTxnOKShape.StatusCode)
	}

	badTxnBody := `{"command_b64":"bm90LXZkYmM="}`
	rTxnBadShape, err := httpCl.Post(base+"/v1/transactions", "application/json", bytes.NewReader([]byte(badTxnBody)))
	if err != nil {
		t.Fatal(err)
	}
	_ = rTxnBadShape.Body.Close()
	if rTxnBadShape.StatusCode != http.StatusBadRequest {
		t.Fatalf("malformed /v1/transactions expected 400, got %d", rTxnBadShape.StatusCode)
	}

	// Valid /v1/read -> 501; bad > MaxReadBatchKeys -> 400.
	goodReadBody, _ := json.Marshal(map[string]any{"keys_b64": []string{base64.StdEncoding.EncodeToString([]byte("k"))}})
	rReadOKShape, err := httpCl.Post(base+"/v1/read", "application/json", bytes.NewReader(goodReadBody))
	if err != nil {
		t.Fatal(err)
	}
	_ = rReadOKShape.Body.Close()
	if rReadOKShape.StatusCode != http.StatusNotImplemented {
		t.Fatalf("valid /v1/read expected 501, got %d", rReadOKShape.StatusCode)
	}

	badReadKeys := make([]string, cfg.Limits.MaxReadBatchKeys+1)
	for i := range badReadKeys {
		badReadKeys[i] = "YQ=="
	}
	badReadBody, _ := json.Marshal(map[string]any{"keys_b64": badReadKeys})
	rReadTooMany, err := httpCl.Post(base+"/v1/read", "application/json", bytes.NewReader(badReadBody))
	if err != nil {
		t.Fatal(err)
	}
	_ = rReadTooMany.Body.Close()
	if rReadTooMany.StatusCode != http.StatusBadRequest {
		t.Fatalf("oversized /v1/read batch expected 400, got %d", rReadTooMany.StatusCode)
	}

	// Empty 0-byte key in /v1/read MUST return 400 Bad Request.
	rEmptyKey, err := httpCl.Post(base+"/v1/read", "application/json", strings.NewReader(`{"keys_b64":[""]}`))
	if err != nil {
		t.Fatal(err)
	}
	_ = rEmptyKey.Body.Close()
	if rEmptyKey.StatusCode != http.StatusBadRequest {
		t.Fatalf("empty 0-byte key in /v1/read expected 400, got %d", rEmptyKey.StatusCode)
	}

	// Absolute-form Request-URI MUST be rejected with 400 and Connection: close.
	rawConn, err := net.DialTimeout("tcp", rt.ClientAddr(), time.Second)
	if err != nil {
		t.Fatalf("dial client addr: %v", err)
	}
	defer rawConn.Close()
	_ = rawConn.SetDeadline(time.Now().Add(2 * time.Second))
	_, _ = io.WriteString(rawConn, "GET http://evil.example/v1/status HTTP/1.1\r\nHost: "+rt.ClientAddr()+"\r\n\r\n")
	rawResp, _ := io.ReadAll(rawConn)
	if !strings.Contains(string(rawResp), "400 Bad Request") || !strings.Contains(string(rawResp), "Connection: close") {
		t.Fatalf("expected 400 + Connection: close for absolute-form URI, got %q", string(rawResp))
	}
}
