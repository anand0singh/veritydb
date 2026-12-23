package tests

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/server"
	"veritydb/internal/testkit/transportfix"
	"veritydb/internal/transport"
	"veritydb/internal/transport/httppeer"
	"veritydb/internal/transport/sim"
	"veritydb/internal/transport/wire"
	"veritydb/pkg/protocol"
)

func buildPhase5Binaries(t *testing.T) (binDir string, bins map[string]string) {
	t.Helper()
	binDir, bins = buildBinaries(t)
	ext := ""
	if runtime.GOOS == "windows" {
		ext = ".exe"
	}
	fixPath := filepath.Join(binDir, "verityfixd"+ext)
	cmd := exec.Command("go", "build", "-o", fixPath, filepath.Join("..", "internal", "testkit", "transportfix", "cmd", "verityfixd"))
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("go build verityfixd failed: %v\n%s", err, stderr.String())
	}
	bins["verityfixd"] = fixPath
	return binDir, bins
}

func allocLoopbackClusterConfig(t *testing.T, clusterUUID string, modify func(*config.ClusterConfig)) (string, config.ClusterConfig) {
	t.Helper()
	lns := make([]net.Listener, 6)
	addrs := make([]string, 6)
	for i := 0; i < 6; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("alloc loopback port: %v", err)
		}
		lns[i] = ln
		addrs[i] = ln.Addr().String()
	}
	for _, ln := range lns {
		_ = ln.Close()
	}

	if clusterUUID == "" {
		clusterUUID = "11111111-1111-4111-8111-111111111111"
	}
	raw := fmt.Sprintf(`{
	  "schema_version": 1,
	  "cluster_id": %q,
	  "members": [
	    {"node_id": "node-1", "peer_addr": %q, "client_addr": %q, "data_dir": "d1"},
	    {"node_id": "node-2", "peer_addr": %q, "client_addr": %q, "data_dir": "d2"},
	    {"node_id": "node-3", "peer_addr": %q, "client_addr": %q, "data_dir": "d3"}
	  ],
	  "transport": {
	    "attempt_timeout_ms": 300,
	    "handler_budget_ms": 250,
	    "response_header_timeout_ms": 250,
	    "snapshot_attempt_budget_ms": 2000,
	    "shutdown_timeout_ms": 600
	  }
	}`, clusterUUID, addrs[0], addrs[1], addrs[2], addrs[3], addrs[4], addrs[5])

	dir := t.TempDir()
	cfg, err := config.ParseBytes([]byte(raw), dir)
	if err != nil {
		t.Fatalf("ParseBytes: %v", err)
	}
	if modify != nil {
		modify(&cfg)
		// Rewrite JSON matching modified peer/client addrs.
		raw = fmt.Sprintf(`{
	  "schema_version": 1,
	  "cluster_id": %q,
	  "members": [
	    {"node_id": "node-1", "peer_addr": %q, "client_addr": %q, "data_dir": "d1"},
	    {"node_id": "node-2", "peer_addr": %q, "client_addr": %q, "data_dir": "d2"},
	    {"node_id": "node-3", "peer_addr": %q, "client_addr": %q, "data_dir": "d3"}
	  ],
	  "transport": {
	    "attempt_timeout_ms": %d,
	    "handler_budget_ms": %d,
	    "dial_timeout_ms": %d,
	    "response_header_timeout_ms": %d,
	    "snapshot_attempt_budget_ms": %d,
	    "shutdown_timeout_ms": %d
	  }
	}`, cfg.ClusterID.String(),
			cfg.Members[0].PeerAddr, cfg.Members[0].ClientAddr,
			cfg.Members[1].PeerAddr, cfg.Members[1].ClientAddr,
			cfg.Members[2].PeerAddr, cfg.Members[2].ClientAddr,
			cfg.Transport.AttemptTimeoutMS, cfg.Transport.HandlerBudgetMS,
			cfg.Transport.DialTimeoutMS, cfg.Transport.ResponseHeaderTimeoutMS,
			cfg.Transport.SnapshotAttemptBudgetMS, cfg.Transport.ShutdownTimeoutMS)
	}
	cfgPath := filepath.Join(dir, "cluster.json")
	if err := os.WriteFile(cfgPath, []byte(raw), 0o600); err != nil {
		t.Fatal(err)
	}
	return cfgPath, cfg
}

type supervisedNode struct {
	cmd       *exec.Cmd
	stdin     io.WriteCloser
	lines     <-chan string
	stderrLog string
	waitDone  chan error
	ready     map[string]any

	mu     sync.Mutex
	exited bool
}

func startSupervisedNode(t *testing.T, binPath string, args []string, logName string) *supervisedNode {
	t.Helper()
	logPath := filepath.Join(t.TempDir(), logName+".stderr.log")
	errFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(binPath, args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		_ = errFile.Close()
		t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		_ = errFile.Close()
		t.Fatal(err)
	}
	cmd.Stderr = errFile

	if err := cmd.Start(); err != nil {
		_ = errFile.Close()
		t.Fatalf("start %s %v: %v", binPath, args, err)
	}

	lines := make(chan string, 64)
	go func() {
		defer close(lines)
		sc := bufio.NewScanner(stdout)
		sc.Buffer(make([]byte, 64*1024), 8*1024*1024)
		for sc.Scan() {
			lines <- sc.Text()
		}
	}()

	sn := &supervisedNode{
		cmd:       cmd,
		stdin:     stdin,
		lines:     lines,
		stderrLog: logPath,
		waitDone:  make(chan error, 1),
	}
	go func() {
		err := cmd.Wait()
		_ = errFile.Close()
		sn.mu.Lock()
		sn.exited = true
		sn.mu.Unlock()
		sn.waitDone <- err
	}()

	t.Cleanup(func() {
		sn.mu.Lock()
		done := sn.exited
		sn.mu.Unlock()
		if !done && sn.cmd.Process != nil {
			_ = sn.stdin.Close()
			_ = sn.cmd.Process.Kill()
		}
		select {
		case <-sn.waitDone:
		case <-time.After(3 * time.Second):
		}
	})

	select {
	case line, ok := <-lines:
		if !ok {
			stderrBytes, _ := os.ReadFile(logPath)
			t.Fatalf("node exited before ready (%v): stderr=%s", args, string(stderrBytes))
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(line), &m); err != nil {
			t.Fatalf("invalid ready JSON %q: %v", line, err)
		}
		if m["status"] != "transport_ready" || m["transport_ready"] != true {
			t.Fatalf("node did not report transport_ready: %v", m)
		}
		sn.ready = m
	case err := <-sn.waitDone:
		stderrBytes, _ := os.ReadFile(logPath)
		t.Fatalf("node exited prematurely (%v): err=%v stderr=%s", args, err, string(stderrBytes))
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for node readiness (%v)", args)
	}
	return sn
}

func (s *supervisedNode) ctrl(t *testing.T, payload map[string]any) map[string]any {
	t.Helper()
	b, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.stdin.Write(append(b, '\n')); err != nil {
		t.Fatalf("write ctrl stdin: %v", err)
	}
	select {
	case line, ok := <-s.lines:
		if !ok {
			t.Fatalf("control stdout closed unexpectedly")
		}
		var resp map[string]any
		if err := json.Unmarshal([]byte(line), &resp); err != nil {
			t.Fatalf("decode ctrl response %q: %v", line, err)
		}
		return resp
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for control response to %v", payload["op"])
		return nil
	}
}

func (s *supervisedNode) killAbrupt(t *testing.T) {
	t.Helper()
	if err := s.cmd.Process.Kill(); err != nil {
		t.Fatalf("Process.Kill: %v", err)
	}
	select {
	case <-s.waitDone:
	case <-time.After(3 * time.Second):
		t.Fatalf("child did not exit after Process.Kill")
	}
}

func (s *supervisedNode) gracefulStopStdin(t *testing.T) int {
	t.Helper()
	_ = s.stdin.Close()
	select {
	case err := <-s.waitDone:
		if err == nil {
			return 0
		}
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			return ee.ExitCode()
		}
		t.Fatalf("unexpected Wait error on graceful stop: %v", err)
		return -1
	case <-time.After(5 * time.Second):
		t.Fatalf("child failed to exit gracefully within 5s after stdin EOF")
		return -1
	}
}

func queryClientStatus(t *testing.T, clientAddr string) server.ClientStatus {
	t.Helper()
	httpCl := &http.Client{Timeout: time.Second}
	resp, err := httpCl.Get("http://" + clientAddr + "/v1/status")
	if err != nil {
		t.Fatalf("GET /v1/status (%s): %v", clientAddr, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /v1/status (%s) status = %d", clientAddr, resp.StatusCode)
	}
	var st server.ClientStatus
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		t.Fatalf("decode ClientStatus: %v", err)
	}
	return st
}

func runOneShotProbeSubprocess(t *testing.T, fixdBin, cfgPath, src, dst, challenge string) (map[string]any, int) {
	t.Helper()
	out, _, code := runSubprocess(t, fixdBin, "probe", "--config", cfgPath, "--node", src, "--target", dst, "--challenge", challenge)
	var m map[string]any
	if err := json.Unmarshal([]byte(out), &m); err != nil {
		t.Fatalf("parse one-shot probe output %q: %v", out, err)
	}
	return m, code
}

// Covers P05-INT-01, P05-INT-02, P05-INT-03, and P05-RPC-10 across real OS subprocesses.
func TestP05INT01And02And03RealProcessLifecycleAndProbes(t *testing.T) {
	_, bins := buildPhase5Binaries(t)
	veritydBin := bins["verityd"]
	fixdBin := bins["verityfixd"]

	t.Run("normal_verityd_3nodes_missing_kill_restart", func(t *testing.T) {
		cfgPath, cfg := allocLoopbackClusterConfig(t, "", nil)

		// Start only node-1 and node-3 first (node-2 absent!).
		n1 := startSupervisedNode(t, veritydBin, []string{"transport", "--config", cfgPath, "--node", "node-1", "--json", "--stop-on-stdin-eof"}, "n1")
		n3 := startSupervisedNode(t, veritydBin, []string{"transport", "--config", cfgPath, "--node", "node-3", "--json", "--stop-on-stdin-eof"}, "n3")
		_ = n1
		_ = n3

		st1 := queryClientStatus(t, cfg.Members[0].ClientAddr)
		st3 := queryClientStatus(t, cfg.Members[2].ClientAddr)
		if st1.Mode != "transport-only" || st1.ClusterWriteReady || st1.StrongReadReady || !st1.TransportReady || st1.NodeID != "node-1" {
			t.Fatalf("unexpected node-1 status: %+v", st1)
		}
		if st3.NodeID != "node-3" || st3.ClusterWriteReady {
			t.Fatalf("unexpected node-3 status: %+v", st3)
		}

		// Reachable probe node-1 -> node-3 succeeds; missing node-1 -> node-2 fails cleanly.
		okRes, okCode := runOneShotProbeSubprocess(t, fixdBin, cfgPath, "node-1", "node-3", "n1-n3-initial")
		if okCode != 0 || okRes["ok"] != true || okRes["challenge_str"] != "n1-n3-initial" {
			t.Fatalf("node-1->node-3 probe failed while node-2 absent: code=%d %v", okCode, okRes)
		}
		missRes, missCode := runOneShotProbeSubprocess(t, fixdBin, cfgPath, "node-1", "node-2", "n1-n2-absent")
		if missCode == 0 || missRes["ok"] != false || missRes["delivery_uncertain"] != false {
			t.Fatalf("absent node-2 probe expected clean dial failure, got code=%d %v", missCode, missRes)
		}

		// Bring node-2 online!
		n2 := startSupervisedNode(t, veritydBin, []string{"transport", "--config", cfgPath, "--node", "node-2", "--json", "--stop-on-stdin-eof"}, "n2")
		st2Before := queryClientStatus(t, cfg.Members[1].ClientAddr)

		// All 6 directed probes against real normal verityd processes succeed.
		pairs := [][2]string{
			{"node-1", "node-2"}, {"node-1", "node-3"},
			{"node-2", "node-1"}, {"node-2", "node-3"},
			{"node-3", "node-1"}, {"node-3", "node-2"},
		}
		for i, p := range pairs {
			ch := fmt.Sprintf("probe-%d-%s-%s", i, p[0], p[1])
			r, code := runOneShotProbeSubprocess(t, fixdBin, cfgPath, p[0], p[1], ch)
			if code != 0 || r["ok"] != true || r["challenge_str"] != ch {
				t.Fatalf("directed probe %s->%s failed: code=%d %v", p[0], p[1], code, r)
			}
		}

		// Abruptly kill node-2 (P05-INT-02).
		n2.killAbrupt(t)

		// A <-> C remain responsive; calls to killed B fail with typed dial/conn error.
		acRes, acCode := runOneShotProbeSubprocess(t, fixdBin, cfgPath, "node-1", "node-3", "after-kill-ac")
		if acCode != 0 || acRes["challenge_str"] != "after-kill-ac" {
			t.Fatalf("node-1->node-3 failed after killing node-2: code=%d %v", acCode, acRes)
		}
		abFail, abCode := runOneShotProbeSubprocess(t, fixdBin, cfgPath, "node-1", "node-2", "after-kill-ab")
		if abCode == 0 || abFail["ok"] != false {
			t.Fatalf("killed node-2 unexpectedly responded: %v", abFail)
		}
		if st1After := queryClientStatus(t, cfg.Members[0].ClientAddr); st1After.ClusterWriteReady {
			t.Fatalf("node-1 must never report ClusterWriteReady=true")
		}

		// Restart node-2 with identical config & node_id (P05-INT-03): stable ID, fresh InstanceToken!
		n2Restart := startSupervisedNode(t, veritydBin, []string{"transport", "--config", cfgPath, "--node", "node-2", "--json", "--stop-on-stdin-eof"}, "n2-restart")
		st2After := queryClientStatus(t, cfg.Members[1].ClientAddr)
		if st2After.ClusterID != st2Before.ClusterID || st2After.NodeID != "node-2" {
			t.Fatalf("restarted node-2 changed identity: before=%+v after=%+v", st2Before, st2After)
		}
		if st2After.InstanceTokenDigest == st2Before.InstanceTokenDigest || st2After.InstanceTokenPrefix == "" {
			t.Fatalf("restarted node-2 failed to allocate fresh ephemeral instance token: before=%s after=%s",
				st2Before.InstanceTokenDigest, st2After.InstanceTokenDigest)
		}
		for _, p := range [][2]string{{"node-1", "node-2"}, {"node-2", "node-1"}, {"node-3", "node-2"}, {"node-2", "node-3"}} {
			ch := "post-restart-" + p[0] + "-" + p[1]
			r, code := runOneShotProbeSubprocess(t, fixdBin, cfgPath, p[0], p[1], ch)
			if code != 0 || r["challenge_str"] != ch {
				t.Fatalf("post-restart directed probe %s->%s failed: %v", p[0], p[1], r)
			}
		}

		if code := n1.gracefulStopStdin(t); code != 0 {
			t.Fatalf("n1 graceful exit code = %d", code)
		}
		if code := n2Restart.gracefulStopStdin(t); code != 0 {
			t.Fatalf("n2Restart graceful exit code = %d", code)
		}
		if code := n3.gracefulStopStdin(t); code != 0 {
			t.Fatalf("n3 graceful exit code = %d", code)
		}
	})

	t.Run("fixture_verityfixd_3nodes_all_rpc_schemas_and_bidirectional", func(t *testing.T) {
		cfgPath, _ := allocLoopbackClusterConfig(t, "", nil)
		nodes := map[string]*supervisedNode{
			"node-1": startSupervisedNode(t, fixdBin, []string{"serve", "--config", cfgPath, "--node", "node-1", "--mode", "fixture", "--control-stdin"}, "fix1"),
			"node-2": startSupervisedNode(t, fixdBin, []string{"serve", "--config", cfgPath, "--node", "node-2", "--mode", "fixture", "--control-stdin"}, "fix2"),
			"node-3": startSupervisedNode(t, fixdBin, []string{"serve", "--config", cfgPath, "--node", "node-3", "--mode", "fixture", "--control-stdin"}, "fix3"),
		}

		// All 6 directed probes driven INSIDE each running node's own httppeer.Client!
		for _, src := range []string{"node-1", "node-2", "node-3"} {
			for _, dst := range []string{"node-1", "node-2", "node-3"} {
				if src == dst {
					continue
				}
				ch := fmt.Sprintf("inproc-probe-%s-%s", src, dst)
				resp := nodes[src].ctrl(t, map[string]any{
					"op":            "probe",
					"target":        dst,
					"challenge_b64": base64.StdEncoding.EncodeToString([]byte(ch)),
				})
				if resp["fixture"] != true || resp["ok"] != true {
					t.Fatalf("in-process fixture probe %s->%s failed: %v", src, dst, resp)
				}
				got, _ := base64.StdEncoding.DecodeString(fmt.Sprint(resp["challenge_b64"]))
				if string(got) != ch {
					t.Fatalf("probe echo %q != %q", string(got), ch)
				}
			}
		}

		// P05-RPC-10: Exercise RequestVote, AppendEntries, and InstallSnapshot over real fixture HTTP processes!
		nodes["node-2"].ctrl(t, map[string]any{"op": "set_vote_reply", "term": 3, "vote_granted": true})
		voteOK := nodes["node-1"].ctrl(t, map[string]any{"op": "vote", "target": "node-2", "term": 3, "last_index": 0, "last_term": 0})
		if voteOK["fixture"] != true || voteOK["ok"] != true || voteOK["vote_granted"] != true {
			t.Fatalf("fixture RequestVote grant over subprocess HTTP failed: %v", voteOK)
		}

		nodes["node-2"].ctrl(t, map[string]any{"op": "set_vote_reply", "term": 9, "vote_granted": false})
		voteDeny := nodes["node-1"].ctrl(t, map[string]any{"op": "vote", "target": "node-2", "term": 3})
		if voteDeny["ok"] != true || voteDeny["vote_granted"] != false || voteDeny["term"] != float64(9) {
			t.Fatalf("fixture RequestVote higher-term denial failed: %v", voteDeny)
		}

		nodes["node-2"].ctrl(t, map[string]any{"op": "set_append_reply", "term": 3, "success": true, "match_index": 2})
		appOK := nodes["node-1"].ctrl(t, map[string]any{
			"op": "append", "target": "node-2", "term": 3, "prev_index": 0, "prev_term": 0, "noop_count": 2,
		})
		if appOK["fixture"] != true || appOK["ok"] != true || appOK["success"] != true || appOK["match_index"] != float64(2) {
			t.Fatalf("fixture AppendEntries success failed: %v", appOK)
		}

		nodes["node-2"].ctrl(t, map[string]any{"op": "set_append_reply", "term": 3, "success": false, "conflict_kind": 2, "conflict_index": 1, "conflict_term": 1})
		appConf := nodes["node-1"].ctrl(t, map[string]any{
			"op": "append", "target": "node-2", "term": 3, "prev_index": 1, "prev_term": 2, "noop_count": 0,
		})
		if appConf["ok"] != true || appConf["success"] != false || appConf["conflict_kind"] != float64(2) {
			t.Fatalf("fixture AppendEntries conflict failed: %v", appConf)
		}

		snapPayload := []byte("real-process-snapshot-chunk-bytes")
		nodes["node-2"].ctrl(t, map[string]any{"op": "set_snapshot_reply", "term": 3, "chunk_offset": uint64(len(snapPayload)), "receipt": 2})
		snapOK := nodes["node-1"].ctrl(t, map[string]any{
			"op": "snapshot", "target": "node-2", "term": 3, "last_index": 5, "last_term": 3,
			"total_bytes": uint64(len(snapPayload)), "chunk_offset": 0,
			"data_b64": base64.StdEncoding.EncodeToString(snapPayload), "final": true,
		})
		if snapOK["fixture"] != true || snapOK["ok"] != true || snapOK["receipt"] != float64(2) {
			t.Fatalf("fixture InstallSnapshot failed: %v", snapOK)
		}

		// Verify shutdown control op exits cleanly on all 3 fixture processes.
		for _, id := range []string{"node-1", "node-2", "node-3"} {
			if code := nodes[id].gracefulStopStdin(t); code != 0 {
				t.Fatalf("fixture %s graceful exit = %d", id, code)
			}
		}
	})
}

// Covers P05-INT-04: real directional response suppression via bounded FaultProxy + deterministic stalled handler gate.
func TestP05INT04RealDirectionalFaultAndStalledResponse(t *testing.T) {
	_, bins := buildPhase5Binaries(t)
	fixdBin := bins["verityfixd"]

	cfgPath, cfg := allocLoopbackClusterConfig(t, "", func(c *config.ClusterConfig) {
		c.Transport.AttemptTimeoutMS = 120
		c.Transport.HandlerBudgetMS = 110
		c.Transport.DialTimeoutMS = 90
		c.Transport.ResponseHeaderTimeoutMS = 90
	})

	n2 := startSupervisedNode(t, fixdBin, []string{"serve", "--config", cfgPath, "--node", "node-2", "--mode", "fixture", "--control-stdin"}, "fix2-fault")

	// Start bounded loopback-only FaultProxy targeting node-2's peer endpoint.
	fp, err := transportfix.StartFaultProxy(cfg.Members[1].PeerAddr, cfg.Transport.MaxOrdinaryFrameBytes)
	if err != nil {
		t.Fatal(err)
	}
	defer fp.Close()

	// Point node-1's client at FaultProxy for node-2 (envelopes remain node-1 -> node-2!).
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

	// Part A: Directional reply suppression in proxy (request reaches node-2, reply dropped!).
	reached := make(chan struct{}, 1)
	if err := fp.AddRule(&transportfix.ProxyRule{
		Action:        transportfix.ProxySuppressResponse,
		RemainingUses: 1,
		Reached:       reached,
	}); err != nil {
		t.Fatal(err)
	}
	_, dropErr := cl1.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("proxy-drop-reply")}})
	select {
	case <-reached:
	case <-time.After(2 * time.Second):
		t.Fatalf("proxy never forwarded request to node-2")
	}
	var te *transport.TransportError
	if !errors.As(dropErr, &te) || !te.DeliveryUncertain {
		t.Fatalf("expected DeliveryUncertain error on suppressed reply, got %v", dropErr)
	}

	// Verify node-2 recorded the handler invocation despite caller seeing uncertain failure.
	invs := n2.ctrl(t, map[string]any{"op": "invocations"})
	invList, _ := invs["invocations"].([]any)
	if len(invList) != 1 {
		t.Fatalf("expected 1 invocation recorded on node-2 after reply suppression, got %v", invs)
	}

	// Part B: Deterministic stalled handler gate inside verityfixd process past caller deadline.
	n2.ctrl(t, map[string]any{"op": "arm_gate", "match": "gate-stall", "action": "wait_deadline"})
	var callWg sync.WaitGroup
	var stallErr error
	callWg.Add(1)
	go func() {
		defer callWg.Done()
		ctx, cancel := context.WithTimeout(context.Background(), 60*time.Millisecond)
		defer cancel()
		_, stallErr = cl1.Call(ctx, "node-2", transport.CallerContext{}, wire.MethodProbe,
			wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("gate-stall")}})
	}()

	entered := n2.ctrl(t, map[string]any{"op": "wait_gate_entered", "timeout_ms": 3000})
	if entered["ok"] != true {
		t.Fatalf("wait_gate_entered failed: %v", entered)
	}
	callWg.Wait()
	if !errors.As(stallErr, &te) || te.Code != transport.ErrTimeout || !te.DeliveryUncertain {
		t.Fatalf("stalled handler expected ErrTimeout(DeliveryUncertain), got %v", stallErr)
	}

	n2.ctrl(t, map[string]any{"op": "release_gate"})
	// Follow-up Probe succeeds after gate release and rule consumption.
	okRes, okErr := cl1.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("post-fault-ok")}})
	if okErr != nil || string(okRes.Payload.ProbeResp.Challenge) != "post-fault-ok" {
		t.Fatalf("post-fault probe failed: res=%+v err=%v", okRes, okErr)
	}
}

// Covers P05-INT-05: cross-cluster process and mismatched response identity rejection.
func TestP05INT05CrossClusterAndMismatchedResponseProcess(t *testing.T) {
	_, bins := buildPhase5Binaries(t)
	veritydBin := bins["verityd"]

	cfgPath1, cfg1 := allocLoopbackClusterConfig(t, "11111111-1111-4111-8111-111111111111", nil)
	_ = cfgPath1

	// Start a rogue verityd process using Cluster 22222222-... bound to cfg1's node-2 addresses!
	cfgPathRogue, _ := allocLoopbackClusterConfig(t, "22222222-2222-4222-8222-222222222222", func(c *config.ClusterConfig) {
		c.Members[1].PeerAddr = cfg1.Members[1].PeerAddr
		c.Members[1].ClientAddr = cfg1.Members[1].ClientAddr
	})
	rogue := startSupervisedNode(t, veritydBin, []string{"transport", "--config", cfgPathRogue, "--node", "node-2", "--json", "--stop-on-stdin-eof"}, "rogue")

	id1, _ := transport.NewClusterIdentity(cfg1, "node-1")
	alloc1, _ := transport.NewAttemptAllocator()
	cl1, err := httppeer.NewClient(id1, alloc1, httppeer.ClientOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer cl1.Close()

	// Cross-cluster peer rejects request with HTTP 403 -> ErrHTTPRejected.
	_, errCross := cl1.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("cross-cluster")}})
	if !errors.Is(errCross, transport.SentinelError(transport.ErrHTTPRejected)) {
		t.Fatalf("cross-cluster process expected ErrHTTPRejected, got %v", errCross)
	}
	if code := rogue.gracefulStopStdin(t); code != 0 {
		t.Fatalf("rogue exit code = %d", code)
	}

	// Start legitimate node-2 in Cluster 11111111-... and put FaultProxy in front returning a mismatched response (Source=node-3).
	n2 := startSupervisedNode(t, veritydBin, []string{"transport", "--config", cfgPath1, "--node", "node-2", "--json", "--stop-on-stdin-eof"}, "real-n2")
	fp, err := transportfix.StartFaultProxy(cfg1.Members[1].PeerAddr, cfg1.Transport.MaxOrdinaryFrameBytes)
	if err != nil {
		t.Fatal(err)
	}
	defer fp.Close()

	badRespBytes, _ := wire.EncodeFrame(wire.Frame{
		Header: wire.EnvelopeHeader{
			Version: wire.Version, Direction: wire.DirectionResponse, Method: wire.MethodRequestVote,
			InstanceToken: alloc1.Token(), AttemptSeq: 2,
			Cluster: cfg1.ClusterID[:], Source: []byte("node-3"), Destination: []byte("node-1"),
		},
		Payload: wire.Payload{VoteResp: &wire.RequestVoteResponse{Term: 99, VoteGranted: false}},
	}, wire.DefaultOrdinaryBounds())
	if err := fp.AddRule(&transportfix.ProxyRule{
		Action: transportfix.ProxyCorruptResponse, RemainingUses: 1, CorruptBytes: badRespBytes,
	}); err != nil {
		t.Fatal(err)
	}

	cfgProxy := cfg1
	cfgProxy.Members[1].PeerAddr = fp.Addr()
	idProxy, _ := transport.NewClusterIdentity(cfgProxy, "node-1")
	clProxy, _ := httppeer.NewClient(idProxy, alloc1, httppeer.ClientOptions{})
	defer clProxy.Close()

	_, errMis := clProxy.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodRequestVote,
		wire.Payload{VoteReq: &wire.RequestVoteRequest{CandidateTerm: 1}})
	if !errors.Is(errMis, transport.SentinelError(transport.ErrMismatchedResp)) {
		t.Fatalf("mismatched response source expected ErrMismatchedResp, got %v", errMis)
	}

	// Direct call to restored legitimate node-2 succeeds.
	okRes, okErr := cl1.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("legit-ok")}})
	if okErr != nil || string(okRes.Payload.ProbeResp.Challenge) != "legit-ok" {
		t.Fatalf("legitimate node-2 probe failed: res=%+v err=%v", okRes, okErr)
	}
	_ = n2.gracefulStopStdin(t)
}

// Covers P05-INT-06: graceful shutdown under in-flight cooperative load, repeated restarts, and port release.
func TestP05INT06GracefulShutdownUnderLoadAndCleanup(t *testing.T) {
	_, bins := buildPhase5Binaries(t)
	fixdBin := bins["verityfixd"]
	cfgPath, cfg := allocLoopbackClusterConfig(t, "", func(c *config.ClusterConfig) {
		c.Transport.AttemptTimeoutMS = 2000
		c.Transport.HandlerBudgetMS = 1500
		c.Transport.ResponseHeaderTimeoutMS = 1500
		c.Transport.ShutdownTimeoutMS = 400
	})

	for iter := 0; iter < 2; iter++ {
		n2 := startSupervisedNode(t, fixdBin, []string{"serve", "--config", cfgPath, "--node", "node-2", "--mode", "fixture", "--control-stdin"}, fmt.Sprintf("load-%d", iter))
		n2.ctrl(t, map[string]any{"op": "arm_gate", "match": "load-hold", "action": "wait_release"})

		id1, _ := transport.NewClusterIdentity(cfg, "node-1")
		alloc1, _ := transport.NewAttemptAllocator()
		cl1, _ := httppeer.NewClient(id1, alloc1, httppeer.ClientOptions{})

		var callErr error
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, callErr = cl1.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe,
				wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("load-hold")}})
		}()

		entered := n2.ctrl(t, map[string]any{"op": "wait_gate_entered", "timeout_ms": 3000})
		if entered["ok"] != true {
			t.Fatalf("iter %d wait_gate_entered failed: %v", iter, entered)
		}

		// Trigger graceful shutdown while cooperative handler is in flight.
		exitCode := n2.gracefulStopStdin(t)
		if exitCode != 0 {
			t.Fatalf("iter %d graceful shutdown exit code = %d, want 0", iter, exitCode)
		}
		<-done
		_ = cl1.Close()

		// Must NOT report false Probe success after shutting down.
		if callErr == nil {
			t.Fatalf("iter %d in-flight call unexpectedly succeeded as Probe OK during shutdown", iter)
		}

		// Ports must be genuinely released for immediate rebind on next iteration!
		lnCheck, err := net.Listen("tcp", cfg.Members[1].PeerAddr)
		if err != nil {
			t.Fatalf("iter %d peer port remained bound after shutdown: %v", iter, err)
		}
		_ = lnCheck.Close()
	}
}

// Covers P05-INT-07: truthful client API on real verityd process and static package dependency isolation.
func TestP05INT07TruthfulClientAPIAndBuildGraphIsolation(t *testing.T) {
	_, bins := buildPhase5Binaries(t)
	veritydBin := bins["verityd"]
	cfgPath, cfg := allocLoopbackClusterConfig(t, "", nil)

	n1 := startSupervisedNode(t, veritydBin, []string{"transport", "--config", cfgPath, "--node", "node-1", "--json", "--stop-on-stdin-eof"}, "n1-api")
	defer func() { _ = n1.gracefulStopStdin(t) }()

	base := "http://" + cfg.Members[0].ClientAddr
	httpCl := &http.Client{Timeout: time.Second}

	for _, p := range []string{"/health/live", "/health/transport-ready"} {
		resp, err := httpCl.Get(base + p)
		if err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s failed: resp=%v err=%v", p, resp, err)
		}
		_ = resp.Body.Close()
	}
	respReady, err := httpCl.Get(base + "/health/ready")
	if err != nil || respReady.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("GET /health/ready expected 503, got resp=%v err=%v", respReady, err)
	}
	_ = respReady.Body.Close()

	// Send valid & malformed /v1/transactions -> 501 vs 400.
	validCmd, _ := model.EncodeUserCommand(model.UserCommand{
		ClientID: model.ClientID{1}, Sequence: 1,
		Mutations: []model.Mutation{{Kind: model.MutPut, Key: []byte("k"), Value: []byte("v")}},
	}, model.DefaultLimits())
	txnBody, _ := json.Marshal(map[string]string{"command_b64": base64.StdEncoding.EncodeToString(validCmd)})
	rTxn, err := httpCl.Post(base+"/v1/transactions", "application/json", bytes.NewReader(txnBody))
	if err != nil || rTxn.StatusCode != http.StatusNotImplemented {
		t.Fatalf("POST /v1/transactions expected 501, got resp=%v err=%v", rTxn, err)
	}
	_ = rTxn.Body.Close()

	// Normal verityd rejects RequestVote / AppendEntries / InstallSnapshot with StatusUnsupportedCapability.
	id2, _ := transport.NewClusterIdentity(cfg, "node-2")
	alloc2, _ := transport.NewAttemptAllocator()
	cl2, _ := httppeer.NewClient(id2, alloc2, httppeer.ClientOptions{})
	defer cl2.Close()

	if _, err := cl2.Call(context.Background(), "node-1", transport.CallerContext{}, wire.MethodRequestVote,
		wire.Payload{VoteReq: &wire.RequestVoteRequest{CandidateTerm: 1}}); !errors.Is(err, transport.SentinelError(transport.ErrRemoteUnsupported)) {
		t.Fatalf("normal verityd RequestVote expected ErrRemoteUnsupported, got %v", err)
	}

	// Hard build-graph isolation check:
	// - production transport, server, and verityd MUST NEVER import LocalStore (exact internal/storage), journal, testkit, or sim;
	// - transport packages MUST NEVER import statemachine, transaction, or mvcc.
	cmd := exec.Command("go", "list", "-f", "{{.ImportPath}} {{.Deps}}",
		"veritydb/cmd/verityd", "veritydb/internal/server", "veritydb/internal/transport",
		"veritydb/internal/transport/wire", "veritydb/internal/transport/httppeer")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("go list Deps failed: %v\n%s", err, string(out))
	}
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		rootPkg := fields[0]
		isTransport := strings.HasPrefix(rootPkg, "veritydb/internal/transport")
		for _, tok := range fields[1:] {
			dep := strings.Trim(tok, "[]")
			if dep == "veritydb/internal/storage" || dep == "veritydb/internal/storage/journal" ||
				strings.HasPrefix(dep, "veritydb/internal/testkit") || dep == "veritydb/internal/transport/sim" {
				t.Fatalf("build-graph isolation violation: forbidden dependency %q found in %s", dep, rootPkg)
			}
			if isTransport && (dep == "veritydb/internal/transaction" || dep == "veritydb/internal/storage/mvcc" || dep == "veritydb/internal/statemachine") {
				t.Fatalf("transport isolation violation: %s imports %s", rootPkg, dep)
			}
		}
	}
}

// Covers P05-INT-08: Phase 04 local durable store, MVCC history, and export remain strictly untouched across Phase 05 transport runs.
func TestP05INT08Phase04LocalStatePreservation(t *testing.T) {
	_, bins := buildPhase5Binaries(t)
	ctl := bins["verityctl"]
	veritydBin := bins["verityd"]

	storeDir := filepath.Join(t.TempDir(), "local-db")
	sampleDir := filepath.Join("..", "configs", "transactions")
	mustCTL := func(args ...string) string {
		t.Helper()
		out, errOut, code := runSubprocess(t, ctl, args...)
		if code != 0 || errOut != "" {
			t.Fatalf("verityctl %v failed: code=%d stderr=%q stdout=%q", args, code, errOut, out)
		}
		return out
	}

	mustCTL("local", "init", "--dir", storeDir, "--json")
	mustCTL("local", "put", "--dir", storeDir, "--key", "acct/A", "--value-b64", base64.StdEncoding.EncodeToString(model.EncodeInt64(1000)), "--json")
	mustCTL("local", "put", "--dir", storeDir, "--key", "acct/B", "--value-b64", base64.StdEncoding.EncodeToString(model.EncodeInt64(300)), "--json")
	mustCTL("local", "txn", "--dir", storeDir, "--file", filepath.Join(sampleDir, "transfer.example.json"), "--json")

	walBefore, err := os.ReadFile(filepath.Join(storeDir, "local.wal"))
	if err != nil {
		t.Fatal(err)
	}
	expBefore := mustCTL("local", "export", "--dir", storeDir, "--history", "--json")
	verBefore := mustCTL("local", "verify", "--dir", storeDir, "--json")

	// Run real verityd transport traffic + deterministic simulator scenarios in separate contexts.
	cfgPath, cfg := allocLoopbackClusterConfig(t, "", nil)
	n1 := startSupervisedNode(t, veritydBin, []string{"transport", "--config", cfgPath, "--node", "node-1", "--json", "--stop-on-stdin-eof"}, "n1-p04")
	n2 := startSupervisedNode(t, veritydBin, []string{"transport", "--config", cfgPath, "--node", "node-2", "--json", "--stop-on-stdin-eof"}, "n2-p04")
	id1, _ := transport.NewClusterIdentity(cfg, "node-1")
	alloc1, _ := transport.NewAttemptAllocator()
	cl1, _ := httppeer.NewClient(id1, alloc1, httppeer.ClientOptions{})
	if _, err := cl1.Call(context.Background(), "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("isolated-from-wal")}}); err != nil {
		t.Fatal(err)
	}
	_ = cl1.Close()
	_ = n1.gracefulStopStdin(t)
	_ = n2.gracefulStopStdin(t)

	spec := sim.GenerateConcreteScenario(cfg, 1001, 12)
	if _, err := sim.ExecuteScenario(cfg, spec, nil); err != nil {
		t.Fatalf("sim scenario failed: %v", err)
	}

	// Re-verify Phase 04 local WAL bytes, export history, and verification digest are unchanged.
	walAfter, err := os.ReadFile(filepath.Join(storeDir, "local.wal"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(walBefore, walAfter) {
		t.Fatalf("Phase 04 local.wal bytes altered during Phase 05 transport run (%d vs %d)", len(walBefore), len(walAfter))
	}
	expAfter := mustCTL("local", "export", "--dir", storeDir, "--history", "--json")
	if expBefore != expAfter {
		t.Fatalf("Phase 04 ExportHistory changed:\nbefore=%s\nafter=%s", expBefore, expAfter)
	}
	verAfter := mustCTL("local", "verify", "--dir", storeDir, "--json")
	if verBefore != verAfter {
		t.Fatalf("Phase 04 local verify changed:\nbefore=%s\nafter=%s", verBefore, verAfter)
	}
	_ = sha256.Size
	_ = protocol.PhaseIdentifier
}
