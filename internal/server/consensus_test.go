package server_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raft"
	"veritydb/internal/raftstore"
	"veritydb/internal/server"
)

func TestConsensusRuntimeLifecycleRollbackAndTruthfulAPI(t *testing.T) {
	cfg, err := config.LoadFile(filepath.Join("..", "..", "configs", "cluster.local.example.json"))
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "node-1")

	// Uninitialized directory must refuse NewConsensusRuntime without creating genesis files.
	if _, err := server.NewConsensusRuntime(cfg, "node-1", server.ConsensusOptions{DataDir: dir}); err == nil {
		t.Fatalf("expected NewConsensusRuntime on uninitialized dir to fail")
	}

	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	// Test startup rollback on occupied client port: exclusive LOCK must be released cleanly!
	busyLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfgBusy := cfg
	cfgBusy.Members[0].ClientAddr = busyLn.Addr().String()
	peerLnTmp, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cfgBusy.Members[0].PeerAddr = peerLnTmp.Addr().String()
	_ = peerLnTmp.Close()

	crBusy, err := server.NewConsensusRuntime(cfgBusy, "node-1", server.ConsensusOptions{DataDir: dir})
	if err != nil {
		_ = busyLn.Close()
		t.Fatalf("NewConsensusRuntime: %v", err)
	}
	if err := crBusy.Start(); err == nil {
		_ = crBusy.Close()
		_ = busyLn.Close()
		t.Fatalf("expected Start on busy ClientAddr port to fail")
	}
	_ = busyLn.Close()

	// After failed Start rollback, directory lock must be released and openable!
	peerLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	clientLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = peerLn.Close()
		t.Fatal(err)
	}
	cfgOK := cfg
	cfgOK.Members[0].PeerAddr = peerLn.Addr().String()
	cfgOK.Members[0].ClientAddr = clientLn.Addr().String()

	cr, err := server.NewConsensusRuntime(cfgOK, "node-1", server.ConsensusOptions{
		DataDir:        dir,
		PeerListener:   peerLn,
		ClientListener: clientLn,
	})
	if err != nil {
		t.Fatalf("NewConsensusRuntime after rollback failed (lock leak?): %v", err)
	}
	if err := cr.Start(); err != nil {
		_ = cr.Close()
		t.Fatalf("Start: %v", err)
	}

	baseURL := "http://" + cr.ClientAddr()
	httpClient := &http.Client{Timeout: 2 * time.Second}

	validCmd, _ := model.EncodeUserCommand(model.UserCommand{
		ClientID:  model.ClientID{1},
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("k"), []byte("v"))},
	}, model.DefaultLimits())
	goodTxnBody, _ := json.Marshal(map[string]string{"command_b64": base64.StdEncoding.EncodeToString(validCmd)})
	goodReadBody, _ := json.Marshal(map[string]any{"keys_b64": []string{base64.StdEncoding.EncodeToString([]byte("k"))}})

	// /health/live and /health/transport-ready -> 200; /health/ready -> 503 STATE_MACHINE_NOT_IMPLEMENTED.
	defer func() { _ = cr.Close() }()
	for _, tc := range []struct {
		path   string
		method string
		body   string
		want   int
	}{
		{"/health/live", http.MethodGet, "", http.StatusOK},
		{"/health/transport-ready", http.MethodGet, "", http.StatusOK},
		{"/health/ready", http.MethodGet, "", http.StatusServiceUnavailable},
		{"/v1/transactions", http.MethodPost, string(goodTxnBody), http.StatusNotImplemented},
		{"/v1/read", http.MethodPost, string(goodReadBody), http.StatusNotImplemented},
		{"/v1/test/propose", http.MethodPost, "{}", http.StatusNotFound},
	} {
		req, _ := http.NewRequest(tc.method, baseURL+tc.path, strings.NewReader(tc.body))
		if tc.method == http.MethodPost {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", tc.method, tc.path, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Fatalf("%s %s status = %d, want %d", tc.method, tc.path, resp.StatusCode, tc.want)
		}
	}

	// /v1/status discloses consensus-only mode, uint64 string fields, and false write/read readiness.
	respSt, err := httpClient.Get(baseURL + "/v1/status")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = respSt.Body.Close() }()
	if respSt.StatusCode != http.StatusOK {
		t.Fatalf("/v1/status = %d", respSt.StatusCode)
	}
	var statusBody server.ClientStatus
	if err := json.NewDecoder(respSt.Body).Decode(&statusBody); err != nil {
		t.Fatalf("decode /v1/status: %v", err)
	}
	if statusBody.Mode != "consensus-only" || statusBody.ClusterWriteReady || statusBody.StrongReadReady || statusBody.Consensus == nil {
		t.Fatalf("unexpected /v1/status: %+v", statusBody)
	}
	if statusBody.Consensus.SelectedGeneration != 1 || statusBody.Consensus.Role == "" || statusBody.Consensus.IdentityDigest == "" {
		t.Fatalf("unexpected consensus summary: %+v", statusBody.Consensus)
	}

	// Graceful shutdown releases lock cleanly.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := cr.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	reopen, _, err := raftstore.Open(dir, cfgOK, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatalf("reopen after Shutdown failed (lock leak?): %v", err)
	}
	_ = reopen.Close()
}

type gatedServerConsumer struct {
	entered atomic.Bool
	release chan struct{}
}

func (g *gatedServerConsumer) ConsumeCommitted(rec raft.CommitRecord) error {
	if g.entered.CompareAndSwap(false, true) {
		<-g.release
	}
	return nil
}

func TestConsensusRuntimeShutdownTimeoutPreservesStoreLock(t *testing.T) {
	cfg, err := config.LoadFile(filepath.Join("..", "..", "configs", "cluster.local.example.json"))
	if err != nil {
		t.Fatal(err)
	}
	cfg.Timing = config.TimingConfig{
		HeartbeatMS:          25,
		ElectionTimeoutMinMS: 100,
		ElectionTimeoutMaxMS: 180,
	}
	root := t.TempDir()
	peerLns := make([]net.Listener, len(cfg.Members))
	clientLns := make([]net.Listener, len(cfg.Members))
	t.Cleanup(func() {
		for _, l := range peerLns {
			if l != nil {
				_ = l.Close()
			}
		}
		for _, l := range clientLns {
			if l != nil {
				_ = l.Close()
			}
		}
	})
	for i := range cfg.Members {
		cfg.Members[i].DataDir = filepath.Join(root, cfg.Members[i].NodeID)
		pLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		peerLns[i] = pLn
		cfg.Members[i].PeerAddr = pLn.Addr().String()

		cLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		clientLns[i] = cLn
		cfg.Members[i].ClientAddr = cLn.Addr().String()
	}
	for i := range cfg.Members {
		st, err := raftstore.Init(cfg.Members[i].DataDir, cfg, cfg.Members[i].NodeID, raftstore.Options{})
		if err != nil {
			t.Fatal(err)
		}
		_ = st.Close()
	}

	gCons := &gatedServerConsumer{release: make(chan struct{})}
	var once sync.Once
	unlock := func() { once.Do(func() { close(gCons.release) }) }
	defer unlock()

	rts := make([]*server.ConsensusRuntime, 3)
	for i, m := range cfg.Members {
		opts := server.ConsensusOptions{
			DataDir:        m.DataDir,
			PeerListener:   peerLns[i],
			ClientListener: clientLns[i],
		}
		if i == 2 {
			opts.Consumer = gCons
		}
		cr, err := server.NewConsensusRuntime(cfg, m.NodeID, opts)
		if err != nil {
			t.Fatal(err)
		}
		if err := cr.Start(); err != nil {
			t.Fatal(err)
		}
		rts[i] = cr
	}
	defer func() {
		unlock()
		for _, cr := range rts {
			_ = cr.Close()
		}
	}()

	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) && !gCons.entered.Load() {
		<-time.After(15 * time.Millisecond)
	}
	if !gCons.entered.Load() {
		t.Fatalf("node-3 gated consumer did not receive commit")
	}

	shortCtx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	err = rts[2].Shutdown(shortCtx)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected Shutdown timeout while consumer blocked, got %v", err)
	}
	// Crucial safety check: Store.Close() MUST NOT run while Node goroutines are still alive.
	if _, _, openErr := raftstore.Open(cfg.Members[2].DataDir, cfg, cfg.Members[2].NodeID, raftstore.Options{}); openErr == nil {
		t.Fatalf("expected LOCK to remain held while Node Shutdown timed out")
	} else if code, _ := model.ErrorCodeOf(openErr); code != model.ErrLocked {
		t.Fatalf("expected ErrLocked while blocked shutdown pending, got %v (%s)", openErr, code)
	}

	unlock()
	okCtx, okCancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer okCancel()
	if err := rts[2].Shutdown(okCtx); err != nil {
		t.Fatalf("second Shutdown after unblock failed: %v", err)
	}
	reopen, _, err := raftstore.Open(cfg.Members[2].DataDir, cfg, cfg.Members[2].NodeID, raftstore.Options{})
	if err != nil {
		t.Fatalf("expected clean Open after completed Shutdown: %v", err)
	}
	_ = reopen.Close()
}
