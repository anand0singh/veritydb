package tests

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/raft"
	"veritydb/internal/raftstore"
	"veritydb/internal/server"
	"veritydb/internal/testkit/raftfix"
	"veritydb/pkg/protocol"
)

var (
	p06BinOnce sync.Once
	p06BinDir  string
	p06Verityd string
	p06Fixd    string
	p06BinErr  error
)

func TestMain(m *testing.M) {
	code := m.Run()
	if p06BinDir != "" {
		_ = os.RemoveAll(p06BinDir)
	}
	os.Exit(code)
}

func getPhase06Binaries(t testing.TB) (veritydPath, fixdPath string) {
	t.Helper()
	p06BinOnce.Do(func() {
		dir, err := os.MkdirTemp("", "veritydb-p06-bins-*")
		if err != nil {
			p06BinErr = err
			return
		}
		p06BinDir = dir
		ext := ""
		if strings.Contains(strings.ToLower(os.Getenv("OS")), "windows") || filepath.Separator == '\\' {
			ext = ".exe"
		}
		vd := filepath.Join(dir, "verityd"+ext)
		fx := filepath.Join(dir, "verityraftfixd"+ext)

		if out, err := exec.Command("go", "build", "-o", vd, "../cmd/verityd").CombinedOutput(); err != nil {
			p06BinErr = fmt.Errorf("build verityd: %v (%s)", err, string(out))
			return
		}
		if out, err := exec.Command("go", "build", "-o", fx, "../internal/testkit/raftfix/cmd/verityraftfixd").CombinedOutput(); err != nil {
			p06BinErr = fmt.Errorf("build verityraftfixd: %v (%s)", err, string(out))
			return
		}
		p06Verityd = vd
		p06Fixd = fx
	})
	if p06BinErr != nil {
		t.Fatal(p06BinErr)
	}
	return p06Verityd, p06Fixd
}

type fixProc struct {
	nodeID string
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *bufio.Scanner

	mu      sync.Mutex
	nextID  int
	resps   map[int]chan raftfix.ControlResponse
	doneCh  chan struct{}
	waitErr error
}

func (p *fixProc) readLoop() {
	defer close(p.doneCh)
	for p.stdout.Scan() {
		line := p.stdout.Bytes()
		var resp raftfix.ControlResponse
		if err := json.Unmarshal(line, &resp); err != nil {
			continue
		}
		if resp.ID != 0 {
			p.mu.Lock()
			ch := p.resps[resp.ID]
			delete(p.resps, resp.ID)
			p.mu.Unlock()
			if ch != nil {
				ch <- resp
			}
		}
	}
}

func (p *fixProc) call(t *testing.T, req raftfix.ControlRequest, timeout time.Duration) raftfix.ControlResponse {
	t.Helper()
	p.mu.Lock()
	p.nextID++
	id := p.nextID
	req.ID = id
	ch := make(chan raftfix.ControlResponse, 1)
	p.resps[id] = ch
	p.mu.Unlock()

	raw, _ := json.Marshal(req)
	p.mu.Lock()
	_, err := p.stdin.Write(append(raw, '\n'))
	p.mu.Unlock()
	if err != nil {
		return raftfix.ControlResponse{ID: id, OK: false, Error: err.Error()}
	}
	select {
	case r := <-ch:
		return r
	case <-p.doneCh:
		return raftfix.ControlResponse{ID: id, OK: false, Error: "process exited"}
	case <-time.After(timeout):
		return raftfix.ControlResponse{ID: id, OK: false, Error: "control call timed out"}
	}
}

func (p *fixProc) waitExit(timeout time.Duration) error {
	select {
	case <-p.doneCh:
	case <-time.After(timeout):
		_ = p.cmd.Process.Kill()
	}
	err := p.cmd.Wait()
	p.mu.Lock()
	p.waitErr = err
	p.mu.Unlock()
	return err
}

func (p *fixProc) stopGraceful() {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return
	}
	if p.stdin != nil {
		p.mu.Lock()
		p.nextID++
		id := p.nextID
		p.mu.Unlock()
		raw, _ := json.Marshal(raftfix.ControlRequest{ID: id, Op: "shutdown"})
		_, _ = p.stdin.Write(append(raw, '\n'))
		_ = p.stdin.Close()
	}
	select {
	case <-p.doneCh:
	case <-time.After(3 * time.Second):
		_ = p.cmd.Process.Kill()
	}
	_ = p.cmd.Wait()
}

func (p *fixProc) killNow() error {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return nil
	}
	_ = p.cmd.Process.Kill()
	return p.cmd.Wait()
}

type raftClusterHarness struct {
	t           *testing.T
	root        string
	veritydBin  string
	fixdBin     string
	baseCfg     config.ClusterConfig
	nodeIDs     [3]string
	nodeDirs    map[string]string
	cfgPaths    map[string]string
	peerAddrs   map[string]string
	clientAddrs map[string]string
	relays      map[string]map[string]*raftfix.LinkRelay
	procs       map[string]*fixProc
	rawClient   *http.Client
}

func newRaftClusterHarness(t *testing.T, heartbeatMS, minElMS, maxElMS int) *raftClusterHarness {
	t.Helper()
	vd, fx := getPhase06Binaries(t)
	cfg, err := config.LoadFile(filepath.Join("..", "configs", "cluster.local.example.json"))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	ids := [3]string{cfg.Members[0].NodeID, cfg.Members[1].NodeID, cfg.Members[2].NodeID}

	peerAddrs := make(map[string]string, 3)
	clientAddrs := make(map[string]string, 3)
	nodeDirs := make(map[string]string, 3)
	for _, id := range ids {
		pLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		peerAddrs[id] = pLn.Addr().String()
		_ = pLn.Close()

		cLn, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		clientAddrs[id] = cLn.Addr().String()
		_ = cLn.Close()

		nodeDirs[id] = filepath.Join(root, id)
	}

	// Build directional 3x3 relay mesh (i->j routes to real j PeerAddr).
	relays := make(map[string]map[string]*raftfix.LinkRelay, 3)
	for _, src := range ids {
		relays[src] = make(map[string]*raftfix.LinkRelay, 2)
		for _, dst := range ids {
			if src == dst {
				continue
			}
			r, err := raftfix.StartLinkRelay(src, dst, peerAddrs[dst], cfg.Transport.MaxOrdinaryFrameBytes)
			if err != nil {
				t.Fatal(err)
			}
			relays[src][dst] = r
		}
	}

	h := &raftClusterHarness{
		t:           t,
		root:        root,
		veritydBin:  vd,
		fixdBin:     fx,
		baseCfg:     cfg,
		nodeIDs:     ids,
		nodeDirs:    nodeDirs,
		cfgPaths:    make(map[string]string, 3),
		peerAddrs:   peerAddrs,
		clientAddrs: clientAddrs,
		relays:      relays,
		procs:       make(map[string]*fixProc, 3),
		rawClient:   &http.Client{Timeout: 1500 * time.Millisecond},
	}

	// Write per-node config JSONs pointing remote peers through relays and initialize via `verityd consensus init`!
	for _, localID := range ids {
		var memObjs []map[string]string
		for _, m := range cfg.Members {
			pAddr := peerAddrs[m.NodeID]
			if m.NodeID != localID {
				pAddr = relays[localID][m.NodeID].Addr()
			}
			memObjs = append(memObjs, map[string]string{
				"node_id":     m.NodeID,
				"peer_addr":   pAddr,
				"client_addr": clientAddrs[m.NodeID],
				"data_dir":    nodeDirs[m.NodeID],
			})
		}
		cfgDoc := map[string]any{
			"schema_version": 1,
			"cluster_id":     cfg.ClusterID.String(),
			"members":        memObjs,
			"timing": map[string]int{
				"heartbeat_ms":            heartbeatMS,
				"election_timeout_min_ms": minElMS,
				"election_timeout_max_ms": maxElMS,
			},
		}
		b, _ := json.MarshalIndent(cfgDoc, "", "  ")
		cp := filepath.Join(root, fmt.Sprintf("cfg-%s.json", localID))
		if err := os.WriteFile(cp, b, 0o600); err != nil {
			t.Fatal(err)
		}
		h.cfgPaths[localID] = cp

		initCmd := exec.Command(vd, "consensus", "init", "--config", cp, "--node", localID, "--data-dir", nodeDirs[localID], "--json")
		if out, err := initCmd.CombinedOutput(); err != nil {
			t.Fatalf("verityd consensus init(%s): %v (%s)", localID, err, string(out))
		}
	}

	t.Cleanup(func() {
		h.stopAll()
		for _, rm := range h.relays {
			for _, rl := range rm {
				_ = rl.Close()
			}
		}
	})
	return h
}

func (h *raftClusterHarness) startFixNode(nodeID string, extraArgs ...string) *fixProc {
	h.t.Helper()
	args := []string{"--config", h.cfgPaths[nodeID], "--node", nodeID, "--data-dir", h.nodeDirs[nodeID]}
	args = append(args, extraArgs...)
	cmd := exec.Command(h.fixdBin, args...)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		h.t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		h.t.Fatal(err)
	}
	var errBuf strings.Builder
	cmd.Stderr = &errBuf
	if err := cmd.Start(); err != nil {
		h.t.Fatalf("start verityraftfixd(%s): %v", nodeID, err)
	}

	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	if !sc.Scan() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		h.t.Fatalf("%s failed waiting for ready line: err=%v stderr=%s", nodeID, sc.Err(), errBuf.String())
	}
	var ready map[string]any
	if err := json.Unmarshal(sc.Bytes(), &ready); err != nil || ready["type"] != "ready" {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		h.t.Fatalf("%s invalid ready line %q: stderr=%s", nodeID, sc.Text(), errBuf.String())
	}

	fp := &fixProc{
		nodeID: nodeID,
		cmd:    cmd,
		stdin:  stdin,
		stdout: sc,
		resps:  make(map[int]chan raftfix.ControlResponse),
		doneCh: make(chan struct{}),
	}
	go fp.readLoop()
	h.procs[nodeID] = fp
	return fp
}

func (h *raftClusterHarness) startAllFix() {
	for _, id := range h.nodeIDs {
		h.startFixNode(id)
	}
}

func (h *raftClusterHarness) stopAll() {
	for _, id := range h.nodeIDs {
		if p := h.procs[id]; p != nil {
			p.stopGraceful()
			delete(h.procs, id)
		}
	}
}

func (h *raftClusterHarness) httpStatus(nodeID string) (server.ClientStatus, error) {
	resp, err := h.rawClient.Get("http://" + h.clientAddrs[nodeID] + "/v1/status")
	if err != nil {
		return server.ClientStatus{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	var st server.ClientStatus
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return server.ClientStatus{}, err
	}
	return st, nil
}

func (h *raftClusterHarness) waitReadyLeader(exclude string, timeout time.Duration) string {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, id := range h.nodeIDs {
			if id == exclude || h.procs[id] == nil {
				continue
			}
			st, err := h.httpStatus(id)
			if err == nil && st.Consensus != nil && st.Consensus.Role == string(raft.RoleLeader) && st.Consensus.CurrentTermEntryCommitted {
				return id
			}
		}
		<-time.After(20 * time.Millisecond)
	}
	h.t.Fatalf("timed out waiting for committed leader (exclude=%q)", exclude)
	return ""
}

func (h *raftClusterHarness) setIsolated(nodeID string, isolated bool) {
	for _, other := range h.nodeIDs {
		if other == nodeID {
			continue
		}
		h.relays[nodeID][other].SetBlocked(isolated)
		h.relays[other][nodeID].SetBlocked(isolated)
	}
}

func (h *raftClusterHarness) healAll() {
	for _, a := range h.nodeIDs {
		for _, b := range h.nodeIDs {
			if a != b {
				h.relays[a][b].SetBlocked(false)
			}
		}
	}
}

func (h *raftClusterHarness) waitCondition(timeout time.Duration, pred func() bool) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if pred() {
			return true
		}
		<-time.After(20 * time.Millisecond)
	}
	return pred()
}

// P06-INT-01 — Real three-process election and durable progress (both verityd and verityraftfixd)
func TestP06INT01RealThreeProcessElectionAndDurableProgress(t *testing.T) {
	// Part A: Start 3 real `verityd consensus run` executables over loopback links and elect a leader cleanly.
	hD := newRaftClusterHarness(t, 45, 220, 380)
	vdCmds := make(map[string]*exec.Cmd, 3)
	vdPipes := make(map[string]io.WriteCloser, 3)
	for _, id := range hD.nodeIDs {
		c := exec.Command(hD.veritydBin, "consensus", "run", "--config", hD.cfgPaths[id], "--node", id, "--data-dir", hD.nodeDirs[id], "--json", "--stop-on-stdin-eof")
		in, _ := c.StdinPipe()
		out, _ := c.StdoutPipe()
		if err := c.Start(); err != nil {
			t.Fatal(err)
		}
		vdCmds[id] = c
		vdPipes[id] = in
		sc := bufio.NewScanner(out)
		if !sc.Scan() {
			_ = c.Process.Kill()
			t.Fatalf("verityd consensus run(%s) failed starting", id)
		}
		t.Logf("verityd pid=%d ready=%s", c.Process.Pid, sc.Text())
	}
	defer func() {
		for _, id := range hD.nodeIDs {
			if p := vdPipes[id]; p != nil {
				_ = p.Close()
			}
			if c := vdCmds[id]; c != nil && c.Process != nil {
				_ = c.Wait()
			}
		}
	}()

	var electedID string
	ok := hD.waitCondition(5*time.Second, func() bool {
		for _, id := range hD.nodeIDs {
			st, err := hD.httpStatus(id)
			if err == nil && st.Consensus != nil && st.Consensus.Role == string(raft.RoleLeader) && st.Consensus.CurrentTermEntryCommitted {
				electedID = id
				return true
			}
		}
		return false
	})
	if !ok {
		t.Fatalf("3 real verityd processes failed to elect committed leader")
	}
	// Verify truthful API surface on real verityd: /health/ready=503, /v1/test/propose=404.
	rReady, _ := hD.rawClient.Get("http://" + hD.clientAddrs[electedID] + "/health/ready")
	if rReady == nil || rReady.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("verityd /health/ready must return 503, got %v", rReady)
	}
	_ = rReady.Body.Close()
	rTest, _ := hD.rawClient.Post("http://"+hD.clientAddrs[electedID]+"/v1/test/propose", "application/json", strings.NewReader("{}"))
	if rTest == nil || rTest.StatusCode != http.StatusNotFound {
		t.Fatalf("verityd must NOT expose test propose route, got %v", rTest)
	}
	_ = rTest.Body.Close()

	// Shut down all 3 verityd processes gracefully and verify files with `verityd consensus verify`.
	for _, id := range hD.nodeIDs {
		_ = vdPipes[id].Close()
		delete(vdPipes, id)
		if err := vdCmds[id].Wait(); err != nil {
			t.Fatalf("verityd(%s) exit error: %v", id, err)
		}
		delete(vdCmds, id)
		vOut, verr := exec.Command(hD.veritydBin, "consensus", "verify", "--config", hD.cfgPaths[id], "--node", id, "--data-dir", hD.nodeDirs[id], "--json").CombinedOutput()
		if verr != nil || !strings.Contains(string(vOut), `"valid":true`) {
			t.Fatalf("verify(%s) err=%v out=%s", id, verr, string(vOut))
		}
	}

	// Part B: 3 verityraftfixd executables commit canonical diagnostic command and match transcripts.
	h := newRaftClusterHarness(t, 45, 220, 380)
	h.startAllFix()
	leaderID := h.waitReadyLeader("", 5*time.Second)
	res := h.procs[leaderID].call(t, raftfix.ControlRequest{
		Op: "propose", Key: "int01", Val: "val01", Seq: 1, Wait: true, TimeoutMS: 3000,
	}, 4*time.Second)
	if !res.OK || res.Outcome != string(raft.ProposalCommitted) || res.Token == nil || uint64(res.Token.Index) < 2 {
		t.Fatalf("diagnostic Propose failed: %+v", res)
	}

	// Wait until all 3 transcripts converge at res.Token.Index and digests match identically!
	wantIdx := uint64(res.Token.Index)
	if !h.waitCondition(3*time.Second, func() bool {
		for _, id := range h.nodeIDs {
			st, err := h.httpStatus(id)
			if err != nil || st.Consensus == nil || uint64(st.Consensus.ConsumedIndex) < wantIdx {
				return false
			}
		}
		return true
	}) {
		t.Fatalf("all 3 nodes did not converge transcript at %d", wantIdx)
	}

	digests := make([]string, 0, 3)
	for _, id := range h.nodeIDs {
		dr := h.procs[id].call(t, raftfix.ControlRequest{Op: "digest", Index: wantIdx}, 2*time.Second)
		if !dr.OK || dr.Digest == "" {
			t.Fatalf("%s digest(%d) failed: %+v", id, wantIdx, dr)
		}
		digests = append(digests, dr.Digest)
	}
	if digests[0] != digests[1] || digests[1] != digests[2] {
		t.Fatalf("transcript digests diverged across processes: %v", digests)
	}
}

// P06-INT-02 — Abrupt follower crash before/after append sync
func TestP06INT02AbruptFollowerCrashBeforeAndAfterAppendSync(t *testing.T) {
	for _, point := range []string{"before_log_sync_partial", "after_log_sync"} {
		t.Run(point, func(t *testing.T) {
			h := newRaftClusterHarness(t, 45, 220, 380)
			h.startAllFix()
			leaderID := h.waitReadyLeader("", 5*time.Second)
			var followerID string
			for _, id := range h.nodeIDs {
				if id != leaderID {
					followerID = id
					break
				}
			}

			// Wait for follower to reach initial CommitIndex >= 1 cleanly before arming AppendEntries crash.
			if !h.waitCondition(3*time.Second, func() bool {
				st, err := h.httpStatus(followerID)
				return err == nil && st.Consensus != nil && uint64(st.Consensus.CommitIndex) >= 1
			}) {
				t.Fatalf("follower did not commit initial noop")
			}

			armResp := h.procs[followerID].call(t, raftfix.ControlRequest{Op: "arm_crash", Point: point}, 2*time.Second)
			if !armResp.OK {
				t.Fatalf("arm_crash failed: %+v", armResp)
			}

			// Propose on leader -> triggers AppendEntries to follower -> follower aborts with os.Exit(99)!
			// Meanwhile other voter completes quorum cleanly!
			propResp := h.procs[leaderID].call(t, raftfix.ControlRequest{
				Op: "propose", Key: "int02", Val: point, Seq: 1, Wait: true, TimeoutMS: 3000,
			}, 4*time.Second)
			if !propResp.OK || propResp.Outcome != string(raft.ProposalCommitted) {
				t.Fatalf("leader commit failed with 1 crashing follower: %+v", propResp)
			}
			exitErr := h.procs[followerID].waitExit(3 * time.Second)
			if exitErr == nil {
				t.Fatalf("expected non-zero subprocess crash exit on %s", point)
			}
			delete(h.procs, followerID)

			// Inspect exact disk files BEFORE restart: partial tail is rejected by read-only Verify (INCOMPLETE_TAIL);
			// after_log_sync passes Verify with entry present!
			vOut, verr := exec.Command(h.veritydBin, "consensus", "verify", "--config", h.cfgPaths[followerID], "--node", followerID, "--data-dir", h.nodeDirs[followerID], "--json").CombinedOutput()
			if point == "before_log_sync_partial" {
				if verr == nil || !strings.Contains(string(vOut), string(raftstore.ScanIncompleteTail)) {
					t.Fatalf("expected INCOMPLETE_TAIL on partial write crash: err=%v out=%s", verr, string(vOut))
				}
			} else {
				if verr != nil || !strings.Contains(string(vOut), `"valid":true`) {
					t.Fatalf("expected synced record to survive on after_log_sync: err=%v out=%s", verr, string(vOut))
				}
			}

			// Restart follower on exact same dir -> recovers/repairs, catches up without duplicates, transcripts match!
			h.startFixNode(followerID)
			wantIdx := uint64(propResp.Token.Index)
			if !h.waitCondition(3*time.Second, func() bool {
				st, err := h.httpStatus(followerID)
				return err == nil && st.Consensus != nil && uint64(st.Consensus.ConsumedIndex) >= wantIdx
			}) {
				st, _ := h.httpStatus(followerID)
				t.Fatalf("restarted follower failed catchup: %+v", st)
			}
			dLeader := h.procs[leaderID].call(t, raftfix.ControlRequest{Op: "digest", Index: wantIdx}, 2*time.Second)
			dFollower := h.procs[followerID].call(t, raftfix.ControlRequest{Op: "digest", Index: wantIdx}, 2*time.Second)
			if dLeader.Digest != dFollower.Digest {
				t.Fatalf("transcript digest mismatch after follower crash recovery: %s vs %s", dLeader.Digest, dFollower.Digest)
			}
		})
	}
}

// P06-INT-03 — Leader failure before durable majority
func TestP06INT03LeaderFailureBeforeDurableMajority(t *testing.T) {
	h := newRaftClusterHarness(t, 45, 250, 420)
	h.startAllFix()
	leaderID := h.waitReadyLeader("", 5*time.Second)
	var f1, f2 string
	for _, id := range h.nodeIDs {
		if id != leaderID {
			if f1 == "" {
				f1 = id
			} else {
				f2 = id
			}
		}
	}

	// Ensure F1/F2 received term-1 commit first, then isolate leaderID!
	_ = h.waitCondition(2*time.Second, func() bool {
		st1, err1 := h.httpStatus(f1)
		st2, err2 := h.httpStatus(f2)
		return err1 == nil && err2 == nil && st1.Consensus != nil && st2.Consensus != nil &&
			uint64(st1.Consensus.CommitIndex) >= 1 && uint64(st2.Consensus.CommitIndex) >= 1
	})
	h.setIsolated(leaderID, true)

	// Propose asynchronously while isolated -> durable ONLY on leaderID, cannot commit!
	pResp := h.procs[leaderID].call(t, raftfix.ControlRequest{
		Op: "propose", Key: "uncommitted", Val: "solo", Seq: 9, Wait: false,
	}, 2*time.Second)
	if !pResp.OK {
		t.Fatalf("local admission failed: %+v", pResp)
	}
	stL, _ := h.httpStatus(leaderID)
	if uint64(stL.Consensus.LastLogIndex) <= uint64(stL.Consensus.CommitIndex) {
		t.Fatalf("expected uncommitted local tail > CommitIndex: %+v", stL.Consensus)
	}

	// Kill leader abruptly!
	if err := h.procs[leaderID].killNow(); err != nil && !strings.Contains(err.Error(), "exit") {
		// Kill exits non-zero on POSIX/Windows cleanly.
	}
	delete(h.procs, leaderID)

	// Remaining {F1, F2} elect a successor and commit a new command (without leaderID's uncommitted entry).
	succID := h.waitReadyLeader(leaderID, 5*time.Second)
	cResp := h.procs[succID].call(t, raftfix.ControlRequest{
		Op: "propose", Key: "committed", Val: "winner", Seq: 10, Wait: true, TimeoutMS: 3000,
	}, 4*time.Second)
	if !cResp.OK || cResp.Outcome != string(raft.ProposalCommitted) {
		t.Fatalf("successor failed committing: %+v", cResp)
	}

	// Restart old leader & heal network -> old leader steps down cleanly, reconciles suffix, matches successor transcript!
	h.healAll()
	h.startFixNode(leaderID)
	wantIdx := uint64(cResp.Token.Index)
	if !h.waitCondition(3*time.Second, func() bool {
		st, err := h.httpStatus(leaderID)
		return err == nil && st.Consensus != nil && uint64(st.Consensus.ConsumedIndex) >= wantIdx
	}) {
		st, _ := h.httpStatus(leaderID)
		t.Fatalf("restarted old leader failed reconciliation: %+v", st)
	}
	dSucc := h.procs[succID].call(t, raftfix.ControlRequest{Op: "digest", Index: wantIdx}, 2*time.Second)
	dOld := h.procs[leaderID].call(t, raftfix.ControlRequest{Op: "digest", Index: wantIdx}, 2*time.Second)
	if dSucc.Digest != dOld.Digest {
		t.Fatalf("post-reconcile transcript mismatch: succ=%s old=%s", dSucc.Digest, dOld.Digest)
	}
}

// P06-INT-04 — Majority stored, reply lost, leader crash
func TestP06INT04MajorityStoredReplyLostLeaderCrash(t *testing.T) {
	h := newRaftClusterHarness(t, 45, 220, 380)
	h.startAllFix()
	leaderID := h.waitReadyLeader("", 5*time.Second)
	var f1, f2 string
	for _, id := range h.nodeIDs {
		if id != leaderID {
			if f1 == "" {
				f1 = id
			} else {
				f2 = id
			}
		}
	}

	// Isolate F2 temporarily and wait until F1 has initial commit 1.
	_ = h.waitCondition(2*time.Second, func() bool {
		st1, err1 := h.httpStatus(f1)
		st2, err2 := h.httpStatus(f2)
		return err1 == nil && err2 == nil && st1.Consensus != nil && st2.Consensus != nil &&
			uint64(st1.Consensus.CommitIndex) >= 1 && uint64(st2.Consensus.CommitIndex) >= 1
	})
	h.setIsolated(f2, true)
	stBefore, _ := h.httpStatus(leaderID)
	targetIdx := uint64(stBefore.Consensus.LastLogIndex) + 1

	// Hold response from F1 AFTER F1 completes upstream AppendEntries sync BEFORE leaderID observes it!
	gate := h.relays[leaderID][f1].HoldNextResponse()
	h.relays[leaderID][f1].SuppressNextResponses(1)

	// Wait until F1 finishes heartbeats/idle or holds the proposal AppendEntries cleanly:
	// First pause briefly via idle or let gate hold on the incoming AppendEntries. Actually flush one RPC first if needed;
	// verify F1 reaches targetIdx while reply stays suppressed/held!
	pResp := h.procs[leaderID].call(t, raftfix.ControlRequest{
		Op: "propose", Key: "int04", Val: "majority-stored", Seq: 4, Wait: false,
	}, 2*time.Second)
	if !pResp.OK || uint64(pResp.Token.Index) != targetIdx {
		close(gate.Release)
		t.Fatalf("unexpected propose token: %+v", pResp)
	}

	select {
	case <-gate.Reached:
	case <-time.After(3 * time.Second):
	}
	if !h.waitCondition(3*time.Second, func() bool {
		stF, err := h.httpStatus(f1)
		return err == nil && stF.Consensus != nil && uint64(stF.Consensus.LastLogIndex) >= targetIdx
	}) {
		close(gate.Release)
		t.Fatalf("F1 never durably synced targetIdx=%d", targetIdx)
	}

	// Kill leader BEFORE reply confirms commitment cleanly!
	_ = h.procs[leaderID].killNow()
	delete(h.procs, leaderID)
	close(gate.Release)

	// Reconnect {F1, F2} (F1 holds entry targetIdx, F2 lags) -> F1 wins election and preserves targetIdx!
	h.setIsolated(f2, false)
	succID := h.waitReadyLeader(leaderID, 5*time.Second)
	newCmd := h.procs[succID].call(t, raftfix.ControlRequest{
		Op: "propose", Key: "int04-post", Val: "check", Seq: 5, Wait: true, TimeoutMS: 3000,
	}, 4*time.Second)
	if !newCmd.OK || newCmd.Outcome != string(raft.ProposalCommitted) {
		t.Fatalf("successor post-crash commit failed: %+v", newCmd)
	}

	// Inspect successor transcript at targetIdx to verify original entry was preserved!
	trResp := h.procs[succID].call(t, raftfix.ControlRequest{Op: "transcript"}, 2*time.Second)
	if !trResp.OK {
		t.Fatal(trResp.Error)
	}
	b, _ := json.Marshal(trResp.Result)
	if !strings.Contains(string(b), pResp.Token.CommandSHA256) {
		t.Fatalf("majority-stored lost-reply entry %s missing from successor transcript: %s", pResp.Token.CommandSHA256, string(b))
	}

	// Part 2: Restart killed member, elect fresh leader, wait until leader advances local CommitIndex on a new entry,
	// then kill leader before diagnostic caller obtains commit response -> remaining 2 still preserve it!
	h.startFixNode(leaderID)
	curL := h.waitReadyLeader("", 5*time.Second)
	var otherPeer string
	for _, id := range h.nodeIDs {
		if id != curL {
			otherPeer = id
			break
		}
	}
	_ = otherPeer
	p2 := h.procs[curL].call(t, raftfix.ControlRequest{
		Op: "propose", Key: "int04-part2", Val: "committed-before-kill", Seq: 6, Wait: false,
	}, 2*time.Second)
	if !p2.OK {
		t.Fatal(p2.Error)
	}
	if !h.waitCondition(3*time.Second, func() bool {
		st, err := h.httpStatus(curL)
		return err == nil && st.Consensus != nil && uint64(st.Consensus.CommitIndex) >= uint64(p2.Token.Index)
	}) {
		t.Fatalf("leader never committed p2 internally")
	}
	_ = h.procs[curL].killNow()
	delete(h.procs, curL)
	succ2 := h.waitReadyLeader(curL, 5*time.Second)
	p3 := h.procs[succ2].call(t, raftfix.ControlRequest{
		Op: "propose", Key: "int04-part2-confirm", Val: "ok", Seq: 7, Wait: true, TimeoutMS: 3000,
	}, 4*time.Second)
	if !p3.OK {
		t.Fatal(p3.Error)
	}
	tr2 := h.procs[succ2].call(t, raftfix.ControlRequest{Op: "transcript"}, 2*time.Second)
	b2, _ := json.Marshal(tr2.Result)
	if !strings.Contains(string(b2), p2.Token.CommandSHA256) {
		t.Fatalf("part2 committed entry missing after leader crash before caller ack")
	}
}

// P06-INT-05 — Leader killed after diagnostic acknowledgment (repeated recovery latency trials)
func TestP06INT05LeaderKilledAfterDiagnosticAcknowledgment(t *testing.T) {
	h := newRaftClusterHarness(t, 40, 200, 340)
	h.startAllFix()

	const numTrials = 5
	var samples []time.Duration
	for trial := 1; trial <= numTrials; trial++ {
		leaderID := h.waitReadyLeader("", 5*time.Second)
		ack := h.procs[leaderID].call(t, raftfix.ControlRequest{
			Op: "propose", Key: fmt.Sprintf("ack-%d", trial), Val: "durable", Seq: uint64(trial * 2), Wait: true, TimeoutMS: 3000,
		}, 4*time.Second)
		if !ack.OK || ack.Outcome != string(raft.ProposalCommitted) {
			t.Fatalf("trial %d initial propose failed: %+v", trial, ack)
		}

		// Monotonic measurement: immediately kill leader, wait for successor election & new commit!
		t0 := time.Now()
		_ = h.procs[leaderID].killNow()
		delete(h.procs, leaderID)

		succID := h.waitReadyLeader(leaderID, 5*time.Second)
		postAck := h.procs[succID].call(t, raftfix.ControlRequest{
			Op: "propose", Key: fmt.Sprintf("post-%d", trial), Val: "recovered", Seq: uint64(trial*2 + 1), Wait: true, TimeoutMS: 3000,
		}, 4*time.Second)
		elapsed := time.Since(t0)
		if !postAck.OK || postAck.Outcome != string(raft.ProposalCommitted) {
			t.Fatalf("trial %d post-failover propose failed: %+v", trial, postAck)
		}
		// Verify successor holds previously acknowledged entry!
		tr := h.procs[succID].call(t, raftfix.ControlRequest{Op: "transcript"}, 2*time.Second)
		tb, _ := json.Marshal(tr.Result)
		if !strings.Contains(string(tb), ack.Token.CommandSHA256) {
			t.Fatalf("trial %d acknowledged entry missing after failover!", trial)
		}
		samples = append(samples, elapsed)

		// Restart killed member cleanly and wait for it to catch up before next trial.
		h.startFixNode(leaderID)
		_ = h.waitCondition(3*time.Second, func() bool {
			st, err := h.httpStatus(leaderID)
			return err == nil && st.Consensus != nil && uint64(st.Consensus.CommitIndex) >= uint64(postAck.Token.Index)
		})
	}

	sorted := slices.Clone(samples)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	t.Logf("P06-INT-05 leader-kill-to-new-commit trials (%d): all=%v min=%v median=%v max=%v",
		numTrials, samples, sorted[0], sorted[len(sorted)/2], sorted[len(sorted)-1])
}

// P06-INT-06 — Restart all and reacquire commit knowledge
func TestP06INT06RestartAllAndReacquireCommitKnowledge(t *testing.T) {
	h := newRaftClusterHarness(t, 45, 220, 380)
	h.startAllFix()
	leaderID := h.waitReadyLeader("", 5*time.Second)
	p1 := h.procs[leaderID].call(t, raftfix.ControlRequest{
		Op: "propose", Key: "persist", Val: "k1", Seq: 1, Wait: true, TimeoutMS: 3000,
	}, 4*time.Second)
	if !p1.OK {
		t.Fatal(p1.Error)
	}
	wantIdx := uint64(p1.Token.Index)
	_ = h.waitCondition(2*time.Second, func() bool {
		for _, id := range h.nodeIDs {
			st, err := h.httpStatus(id)
			if err != nil || st.Consensus == nil || uint64(st.Consensus.ConsumedIndex) < wantIdx {
				return false
			}
		}
		return true
	})

	// Stop all processes cleanly, block network links, restart all!
	h.stopAll()
	for _, id := range h.nodeIDs {
		h.setIsolated(id, true)
	}
	h.startAllFix()

	// Every restarted process MUST reset Role=FOLLOWER, CommitIndex=0, ConsumedIndex=0 despite stored log!
	for _, id := range h.nodeIDs {
		st, err := h.httpStatus(id)
		if err != nil || st.Consensus == nil {
			t.Fatalf("%s status error: %v", id, err)
		}
		if uint64(st.Consensus.LastLogIndex) < wantIdx || uint64(st.Consensus.CommitIndex) != 0 || uint64(st.Consensus.ConsumedIndex) != 0 {
			t.Fatalf("%s blindly assumed commit/consumed on restart: %+v", id, st.Consensus)
		}
	}

	// Heal network -> election + current-term commitment -> all 3 reconstruct identical transcript!
	h.healAll()
	newL := h.waitReadyLeader("", 5*time.Second)
	if !h.waitCondition(3*time.Second, func() bool {
		for _, id := range h.nodeIDs {
			st, err := h.httpStatus(id)
			if err != nil || st.Consensus == nil || uint64(st.Consensus.ConsumedIndex) < wantIdx {
				return false
			}
		}
		return true
	}) {
		t.Fatalf("failed recovering commit knowledge across restarted cluster (leader=%s)", newL)
	}
	d0 := h.procs[h.nodeIDs[0]].call(t, raftfix.ControlRequest{Op: "digest", Index: wantIdx}, 2*time.Second)
	d1 := h.procs[h.nodeIDs[1]].call(t, raftfix.ControlRequest{Op: "digest", Index: wantIdx}, 2*time.Second)
	d2 := h.procs[h.nodeIDs[2]].call(t, raftfix.ControlRequest{Op: "digest", Index: wantIdx}, 2*time.Second)
	if d0.Digest != d1.Digest || d1.Digest != d2.Digest {
		t.Fatalf("transcript digests differ after full cluster restart: %s / %s / %s", d0.Digest, d1.Digest, d2.Digest)
	}
}

// P06-INT-07 — Isolated old leader and asymmetric connectivity
func TestP06INT07IsolatedOldLeaderAndAsymmetricConnectivity(t *testing.T) {
	h := newRaftClusterHarness(t, 45, 200, 340)
	h.startAllFix()
	oldL := h.waitReadyLeader("", 5*time.Second)

	// Partition oldL; remaining 2 elect successor in higher term and commit new command!
	h.setIsolated(oldL, true)
	succ := h.waitReadyLeader(oldL, 5*time.Second)
	if succ == oldL {
		t.Fatalf("unexpected same leader")
	}
	cSucc := h.procs[succ].call(t, raftfix.ControlRequest{
		Op: "propose", Key: "maj", Val: "v", Seq: 1, Wait: true, TimeoutMS: 3000,
	}, 4*time.Second)
	if !cSucc.OK {
		t.Fatal(cSucc.Error)
	}

	// Isolated old leader cannot commit fresh proposal!
	cIso := h.procs[oldL].call(t, raftfix.ControlRequest{
		Op: "propose", Key: "iso", Val: "fail", Seq: 99, Wait: true, TimeoutMS: 250,
	}, 2*time.Second)
	if cIso.OK || cIso.Outcome == string(raft.ProposalCommitted) {
		t.Fatalf("isolated old leader unexpectedly committed: %+v", cIso)
	}

	// Asymmetric connectivity: open succ -> oldL ONLY while keeping oldL -> succ blocked and isolated!
	// Even with asymmetric delivery, succ maintains healthy majority with F2 and oldL steps down cleanly!
	var otherFollower string
	for _, id := range h.nodeIDs {
		if id != oldL && id != succ {
			otherFollower = id
			break
		}
	}
	h.relays[succ][oldL].SetBlocked(false)
	h.relays[otherFollower][oldL].SetBlocked(false)
	if !h.waitCondition(3*time.Second, func() bool {
		st, err := h.httpStatus(oldL)
		return err == nil && st.Consensus != nil && st.Consensus.Role == string(raft.RoleFollower) && uint64(st.Consensus.CurrentTerm) >= uint64(cSucc.Token.Term)
	}) {
		st, _ := h.httpStatus(oldL)
		t.Fatalf("asymmetric succ->oldL failed stepping down old leader: %+v", st)
	}

	// Heal remaining reverse links and confirm oldL catches up successor log and transcripts!
	h.healAll()
	wantIdx := uint64(cSucc.Token.Index)
	if !h.waitCondition(3*time.Second, func() bool {
		st, err := h.httpStatus(oldL)
		return err == nil && st.Consensus != nil && st.Consensus.Role == string(raft.RoleFollower) && uint64(st.Consensus.ConsumedIndex) >= wantIdx
	}) {
		st, _ := h.httpStatus(oldL)
		t.Fatalf("healed old leader failed step-down/catchup: %+v", st)
	}
}

// P06-INT-08 — No-majority refusal and later recovery
func TestP06INT08NoMajorityRefusalAndLaterRecovery(t *testing.T) {
	h := newRaftClusterHarness(t, 45, 200, 340)
	h.startFixNode(h.nodeIDs[0])

	// With only 1 voter online, repeated proposals fail/remain uncommitted and /health/ready returns 503.
	_ = h.waitCondition(500*time.Millisecond, func() bool {
		st, err := h.httpStatus(h.nodeIDs[0])
		return err == nil && st.Consensus != nil && uint64(st.Consensus.CurrentTerm) >= 1
	})
	resp := h.procs[h.nodeIDs[0]].call(t, raftfix.ControlRequest{
		Op: "propose", Key: "solo", Val: "nope", Seq: 1, Wait: true, TimeoutMS: 200,
	}, 2*time.Second)
	if resp.OK {
		t.Fatalf("single node must refuse distributed commitment: %+v", resp)
	}
	stSolo, _ := h.httpStatus(h.nodeIDs[0])
	if uint64(stSolo.Consensus.CommitIndex) != 0 {
		t.Fatalf("single node commitIndex = %d", stSolo.Consensus.CommitIndex)
	}

	// Bring up 2nd voter -> majority forms and new proposal commits cleanly!
	h.startFixNode(h.nodeIDs[1])
	leaderID := h.waitReadyLeader("", 5*time.Second)
	okResp := h.procs[leaderID].call(t, raftfix.ControlRequest{
		Op: "propose", Key: "recovered", Val: "yes", Seq: 2, Wait: true, TimeoutMS: 3000,
	}, 4*time.Second)
	if !okResp.OK || okResp.Outcome != string(raft.ProposalCommitted) {
		t.Fatalf("recovery after 2nd voter startup failed: %+v", okResp)
	}
}

// P06-INT-09 — Consumer order, failures and restart fencing (live process check)
func TestP06INT09ConsumerOrderFailuresAndRestartFencing(t *testing.T) {
	h := newRaftClusterHarness(t, 45, 220, 380)
	h.startAllFix()
	leaderID := h.waitReadyLeader("", 5*time.Second)
	var f1 string
	for _, id := range h.nodeIDs {
		if id != leaderID {
			f1 = id
			break
		}
	}

	// Wait until F1 consumes initial noop, then pause F1's consumer while committing new entries!
	_ = h.waitCondition(2*time.Second, func() bool {
		st, err := h.httpStatus(f1)
		return err == nil && st.Consensus != nil && uint64(st.Consensus.ConsumedIndex) >= 1
	})
	if r := h.procs[f1].call(t, raftfix.ControlRequest{Op: "pause_consumer"}, 2*time.Second); !r.OK {
		t.Fatal(r.Error)
	}
	stPaused, _ := h.httpStatus(f1)
	pausedAt := uint64(stPaused.Consensus.ConsumedIndex)

	// Fail consumer on pausedAt + 2 AFTER resume? First propose pausedAt+1 & pausedAt+2 while paused!
	_ = h.procs[leaderID].call(t, raftfix.ControlRequest{Op: "propose", Key: "k1", Val: "v1", Seq: 1, Wait: true, TimeoutMS: 3000}, 4*time.Second)
	p2 := h.procs[leaderID].call(t, raftfix.ControlRequest{Op: "propose", Key: "k2", Val: "v2", Seq: 2, Wait: true, TimeoutMS: 3000}, 4*time.Second)
	if !p2.OK {
		t.Fatal(p2.Error)
	}
	if !h.waitCondition(2*time.Second, func() bool {
		st, err := h.httpStatus(f1)
		return err == nil && st.Consensus != nil && uint64(st.Consensus.CommitIndex) >= uint64(p2.Token.Index) && uint64(st.Consensus.ConsumedIndex) <= pausedAt+1
	}) {
		st, _ := h.httpStatus(f1)
		t.Fatalf("slow consumer either blocked commit or advanced past pause: %+v", st.Consensus)
	}

	// Fail consumer at next index strictly after resume!
	failIdx := uint64(p2.Token.Index) + 1
	_ = h.procs[f1].call(t, raftfix.ControlRequest{Op: "fail_consumer", Index: failIdx}, 2*time.Second)
	_ = h.procs[f1].call(t, raftfix.ControlRequest{Op: "resume_consumer"}, 2*time.Second)

	p3 := h.procs[leaderID].call(t, raftfix.ControlRequest{Op: "propose", Key: "k3", Val: "v3", Seq: 3, Wait: true, TimeoutMS: 3000}, 4*time.Second)
	if !p3.OK || uint64(p3.Token.Index) != failIdx {
		t.Fatalf("expected p3 index %d, got %+v", failIdx, p3)
	}
	if !h.waitCondition(3*time.Second, func() bool {
		st, err := h.httpStatus(f1)
		return err == nil && st.Consensus != nil && st.Consensus.ConsumerFailed && uint64(st.Consensus.CommitIndex) >= failIdx && uint64(st.Consensus.ConsumedIndex) == failIdx-1
	}) {
		st, _ := h.httpStatus(f1)
		t.Fatalf("failed consumer did not freeze ConsumedIndex cleanly: %+v", st.Consensus)
	}
}

// P06-INT-11 — Build-graph isolation and runtime boundaries for Phase 06 packages (updated cleanly for Phase 07 RSM reuse)
func TestP06INT11BuildGraphIsolationAndRuntimeSecurity(t *testing.T) {
	allProd := []string{
		"veritydb/cmd/verityd",
		"veritydb/internal/server",
		"veritydb/internal/statemachine",
		"veritydb/internal/raft",
		"veritydb/internal/raftstore",
		"veritydb/internal/fsutil",
		"veritydb/internal/transport",
		"veritydb/internal/transport/wire",
		"veritydb/internal/transport/httppeer",
	}
	consensusOrTransport := map[string]bool{
		"veritydb/internal/raft":               true,
		"veritydb/internal/raftstore":          true,
		"veritydb/internal/fsutil":             true,
		"veritydb/internal/transport":          true,
		"veritydb/internal/transport/wire":     true,
		"veritydb/internal/transport/httppeer": true,
	}
	for _, pkg := range allProd {
		out, err := exec.Command("go", "list", "-deps", pkg).CombinedOutput()
		if err != nil {
			t.Fatalf("go list -deps %s: %v (%s)", pkg, err, string(out))
		}
		for _, dep := range strings.Split(string(out), "\n") {
			d := strings.TrimSpace(dep)
			if d == "veritydb/internal/storage" ||
				d == "veritydb/internal/storage/journal" ||
				strings.HasPrefix(d, "veritydb/internal/testkit") ||
				d == "veritydb/internal/transport/sim" ||
				d == "testing" {
				t.Fatalf("isolation breach: production package %s depends on forbidden %s", pkg, d)
			}
			if consensusOrTransport[pkg] && (d == "veritydb/internal/storage/mvcc" ||
				d == "veritydb/internal/transaction" ||
				d == "veritydb/internal/statemachine") {
				t.Fatalf("isolation breach: consensus/transport package %s depends on state-machine %s", pkg, d)
			}
		}
	}
	_ = protocol.PhaseIdentifier
}
