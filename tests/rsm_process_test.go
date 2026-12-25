package tests

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/fsutil"
	"veritydb/internal/model"
	"veritydb/internal/raft"
	"veritydb/internal/raftstore"
	"veritydb/internal/rsmclient"
	"veritydb/internal/statemachine"
	"veritydb/internal/storage/mvcc"
	"veritydb/internal/testkit/raftfix"
	"veritydb/internal/testkit/rsmoracle"
	"veritydb/internal/transport/wire"
	"veritydb/pkg/protocol"
)

var (
	p07CtlOnce sync.Once
	p07CtlPath string
	p07CtlErr  error
)

func getPhase07Binaries(t testing.TB) (veritydBin, fixdBin, verityctlBin string) {
	t.Helper()
	vd, fx := getPhase06Binaries(t)
	p07CtlOnce.Do(func() {
		ext := ""
		if strings.Contains(strings.ToLower(os.Getenv("OS")), "windows") || filepath.Separator == '\\' {
			ext = ".exe"
		}
		ctl := filepath.Join(p06BinDir, "verityctl"+ext)
		if out, err := exec.Command("go", "build", "-o", ctl, "../cmd/verityctl").CombinedOutput(); err != nil {
			p07CtlErr = fmt.Errorf("build verityctl: %v (%s)", err, string(out))
			return
		}
		p07CtlPath = ctl
	})
	if p07CtlErr != nil {
		t.Fatal(p07CtlErr)
	}
	return vd, fx, p07CtlPath
}

type rsmServeProc struct {
	nodeID string
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stderr bytes.Buffer
	mu     sync.Mutex
	exited bool
	waitCh chan error
}

func (p *rsmServeProc) killAndWait() (exitTS time.Time, err error) {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return time.Now(), nil
	}
	_ = p.cmd.Process.Kill()
	err = <-p.waitCh
	exitTS = time.Now()
	p.mu.Lock()
	p.exited = true
	p.mu.Unlock()
	return exitTS, err
}

func (p *rsmServeProc) stopGraceful() {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return
	}
	p.mu.Lock()
	exited := p.exited
	p.mu.Unlock()
	if exited {
		return
	}
	if p.stdin != nil {
		_ = p.stdin.Close()
	}
	select {
	case <-p.waitCh:
	case <-time.After(4 * time.Second):
		_ = p.cmd.Process.Kill()
		<-p.waitCh
	}
	p.mu.Lock()
	p.exited = true
	p.mu.Unlock()
}

type rsmClusterHarness struct {
	t           testing.TB
	root        string
	veritydBin  string
	fixdBin     string
	ctlBin      string
	baseCfg     config.ClusterConfig
	nodeIDs     [3]string
	nodeDirs    map[string]string
	cfgPaths    map[string]string
	peerAddrs   map[string]string
	clientAddrs map[string]string
	clientURLs  map[string]string
	relays      map[string]map[string]*raftfix.LinkRelay
	serveProcs  map[string]*rsmServeProc
	fixProcs    map[string]*rsmFixProc
	cl          *rsmclient.Client
}

var (
	uniquePortMu     sync.Mutex
	uniquePortCursor = 18000
)

func reserveUniqueLoopbackAddrs(t testing.TB, count int) []string {
	t.Helper()
	uniquePortMu.Lock()
	defer uniquePortMu.Unlock()
	for attempt := 0; attempt < 400; attempt++ {
		base := uniquePortCursor
		uniquePortCursor += 20
		if uniquePortCursor > 23900 {
			uniquePortCursor = 18000
		}
		lns := make([]net.Listener, 0, count)
		addrs := make([]string, 0, count)
		ok := true
		for i := 0; i < count; i++ {
			ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", base+i))
			if err != nil {
				ok = false
				break
			}
			lns = append(lns, ln)
			addrs = append(addrs, ln.Addr().String())
		}
		for _, ln := range lns {
			_ = ln.Close()
		}
		if ok {
			return addrs
		}
	}
	t.Fatalf("unable to reserve %d unique non-ephemeral loopback ports", count)
	return nil
}

func reserveLoopbackAddr(t testing.TB) string {
	t.Helper()
	return reserveUniqueLoopbackAddrs(t, 1)[0]
}

func newRSMClusterHarness(t testing.TB, withRelays bool, heartbeatMS, minElMS, maxElMS int) *rsmClusterHarness {
	t.Helper()
	vd, fx, ctl := getPhase07Binaries(t)
	cfg, err := config.LoadFile(filepath.Join("..", "configs", "cluster.local.example.json"))
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	ids := [3]string{cfg.Members[0].NodeID, cfg.Members[1].NodeID, cfg.Members[2].NodeID}

	peerAddrs := make(map[string]string, 3)
	clientAddrs := make(map[string]string, 3)
	clientURLs := make(map[string]string, 3)
	nodeDirs := make(map[string]string, 3)
	epMap := make(map[string]string, 3)
	reservedAddrs := reserveUniqueLoopbackAddrs(t, len(ids)*2)
	for i, id := range ids {
		peerAddrs[id] = reservedAddrs[i*2]
		clientAddrs[id] = reservedAddrs[i*2+1]
		clientURLs[id] = "http://" + clientAddrs[id]
		epMap[clientURLs[id]] = id
		nodeDirs[id] = filepath.Join(root, id)
	}

	var relays map[string]map[string]*raftfix.LinkRelay
	if withRelays {
		relays = make(map[string]map[string]*raftfix.LinkRelay, 3)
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
	}

	h := &rsmClusterHarness{
		t:           t,
		root:        root,
		veritydBin:  vd,
		fixdBin:     fx,
		ctlBin:      ctl,
		baseCfg:     cfg,
		nodeIDs:     ids,
		nodeDirs:    nodeDirs,
		cfgPaths:    make(map[string]string, 3),
		peerAddrs:   peerAddrs,
		clientAddrs: clientAddrs,
		clientURLs:  clientURLs,
		relays:      relays,
		serveProcs:  make(map[string]*rsmServeProc, 3),
		fixProcs:    make(map[string]*rsmFixProc, 3),
		cl: rsmclient.New(rsmclient.Options{
			ExpectedClusterID: cfg.ClusterID.String(),
			EndpointNodeIDs:   epMap,
			Limits:            cfg.Limits,
			RequestTimeout:    15 * time.Second,
		}),
	}

	for _, localID := range ids {
		var memObjs []map[string]string
		for _, m := range cfg.Members {
			pAddr := peerAddrs[m.NodeID]
			if withRelays && m.NodeID != localID {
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
		h.cl.Close()
		for _, rm := range h.relays {
			for _, rl := range rm {
				_ = rl.Close()
			}
		}
	})
	return h
}

func (h *rsmClusterHarness) startServeNode(nodeID string) *rsmServeProc {
	h.t.Helper()
	cmd := exec.Command(h.veritydBin, "serve",
		"--config", h.cfgPaths[nodeID],
		"--node", nodeID,
		"--data-dir", h.nodeDirs[nodeID],
		"--json",
		"--stop-on-stdin-eof",
	)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		h.t.Fatal(err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		h.t.Fatal(err)
	}
	proc := &rsmServeProc{
		nodeID: nodeID,
		cmd:    cmd,
		stdin:  stdin,
		waitCh: make(chan error, 1),
	}
	cmd.Stderr = &proc.stderr
	if err := cmd.Start(); err != nil {
		h.t.Fatalf("start verityd serve(%s): %v", nodeID, err)
	}

	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	readyCh := make(chan string, 1)
	go func() {
		if sc.Scan() {
			readyCh <- sc.Text()
		} else {
			close(readyCh)
		}
		for sc.Scan() {
		}
	}()
	go func() {
		proc.waitCh <- cmd.Wait()
	}()

	select {
	case line, ok := <-readyCh:
		if !ok {
			h.t.Fatalf("%s exited before ready: stderr=%s", nodeID, proc.stderr.String())
		}
		var ready map[string]any
		if err := json.Unmarshal([]byte(line), &ready); err != nil || ready["status"] != "ready" || ready["mode"] != "replicated-rsm" {
			_ = cmd.Process.Kill()
			h.t.Fatalf("%s invalid serve ready JSON %q: stderr=%s", nodeID, line, proc.stderr.String())
		}
	case <-time.After(6 * time.Second):
		_ = cmd.Process.Kill()
		h.t.Fatalf("%s timed out starting verityd serve: stderr=%s", nodeID, proc.stderr.String())
	}

	h.serveProcs[nodeID] = proc
	return proc
}

func (h *rsmClusterHarness) startAllServe() {
	for _, id := range h.nodeIDs {
		h.startServeNode(id)
	}
}

type rsmFixProc struct {
	nodeID   string
	cmd      *exec.Cmd
	stdin    io.WriteCloser
	stdout   *bufio.Scanner
	stderr   bytes.Buffer
	mu       sync.Mutex
	nextID   int
	resps    map[int]chan raftfix.ControlResponse
	pausedCh chan raftfix.ControlResponse
	doneCh   chan struct{}
	waitCh   chan error
}

func (h *rsmClusterHarness) startFixRSMNode(nodeID string, extraArgs ...string) *rsmFixProc {
	h.t.Helper()
	args := []string{"-rsm", "--config", h.cfgPaths[nodeID], "--node", nodeID, "--data-dir", h.nodeDirs[nodeID]}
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
	fp := &rsmFixProc{
		nodeID:   nodeID,
		cmd:      cmd,
		stdin:    stdin,
		resps:    make(map[int]chan raftfix.ControlResponse),
		pausedCh: make(chan raftfix.ControlResponse, 16),
		doneCh:   make(chan struct{}),
		waitCh:   make(chan error, 1),
	}
	cmd.Stderr = &fp.stderr
	if err := cmd.Start(); err != nil {
		h.t.Fatalf("start verityraftfixd -rsm(%s): %v", nodeID, err)
	}

	sc := bufio.NewScanner(stdout)
	sc.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	if !sc.Scan() {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		h.t.Fatalf("%s failed waiting for fixd ready line: stderr=%s", nodeID, fp.stderr.String())
	}
	var ready map[string]any
	if err := json.Unmarshal(sc.Bytes(), &ready); err != nil || ready["type"] != "ready" {
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		h.t.Fatalf("%s invalid fixd ready line %q: stderr=%s", nodeID, sc.Text(), fp.stderr.String())
	}
	fp.stdout = sc
	go func() {
		defer close(fp.doneCh)
		for sc.Scan() {
			var resp raftfix.ControlResponse
			if err := json.Unmarshal(sc.Bytes(), &resp); err != nil {
				continue
			}
			if resp.ID != 0 {
				fp.mu.Lock()
				ch := fp.resps[resp.ID]
				delete(fp.resps, resp.ID)
				fp.mu.Unlock()
				if ch != nil {
					ch <- resp
				}
			} else if resp.Type == "rsm_paused" {
				select {
				case fp.pausedCh <- resp:
				default:
				}
			}
		}
	}()
	go func() {
		fp.waitCh <- cmd.Wait()
	}()
	h.fixProcs[nodeID] = fp
	return fp
}

func (p *rsmFixProc) call(t testing.TB, req raftfix.ControlRequest, timeout time.Duration) raftfix.ControlResponse {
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

func (p *rsmFixProc) killNow() {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return
	}
	_ = p.cmd.Process.Kill()
	select {
	case <-p.waitCh:
	case <-time.After(3 * time.Second):
	}
}

func (p *rsmFixProc) stopGraceful() {
	if p == nil || p.cmd == nil || p.cmd.Process == nil {
		return
	}
	if p.stdin != nil {
		raw, _ := json.Marshal(raftfix.ControlRequest{ID: 99999, Op: "shutdown"})
		_, _ = p.stdin.Write(append(raw, '\n'))
		_ = p.stdin.Close()
	}
	select {
	case <-p.doneCh:
	case <-time.After(3 * time.Second):
		_ = p.cmd.Process.Kill()
	}
	select {
	case <-p.waitCh:
	case <-time.After(2 * time.Second):
	}
}

func (h *rsmClusterHarness) stopAll() {
	for id, p := range h.serveProcs {
		p.stopGraceful()
		delete(h.serveProcs, id)
	}
	for id, p := range h.fixProcs {
		p.stopGraceful()
		delete(h.fixProcs, id)
	}
}

func (h *rsmClusterHarness) allClientURLs() []string {
	out := make([]string, 0, len(h.nodeIDs))
	for _, id := range h.nodeIDs {
		out = append(out, h.clientURLs[id])
	}
	return out
}

func (h *rsmClusterHarness) waitReadyLeader(exclude string, timeout time.Duration) rsmclient.StatusResponse {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		var eps []string
		for _, id := range h.nodeIDs {
			if id != exclude {
				eps = append(eps, h.clientURLs[id])
			}
		}
		best, ok := h.cl.DiscoverAdmissionReadyLeader(ctx, eps)
		cancel()
		if ok && best.LeaderAdmissionReady && best.LocalReadReady {
			return best
		}
		<-time.After(20 * time.Millisecond)
	}
	h.t.Fatalf("timed out waiting for admission-ready leader (exclude=%q)", exclude)
	return rsmclient.StatusResponse{}
}

func (h *rsmClusterHarness) waitNodeVersion(nodeID string, minVersion uint64, timeout time.Duration) rsmclient.StatusResponse {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 400*time.Millisecond)
		st, err := h.cl.Status(ctx, h.clientURLs[nodeID])
		cancel()
		if err == nil && st.LocalReadReady && st.PublishedAppliedIndex >= minVersion {
			return st
		}
		<-time.After(20 * time.Millisecond)
	}
	h.t.Fatalf("node %s did not catch up to LocalReadReady & boundary >= %d", nodeID, minVersion)
	return rsmclient.StatusResponse{}
}

func (h *rsmClusterHarness) readExactHistorical(nodeID string, version uint64, keys ...[]byte) protocol.ReplicatedReadResponse {
	h.t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	v := version
	resp, code, err := h.cl.ReadOnce(ctx, h.clientURLs[nodeID], protocol.ReadModeHISTORICAL, &v, keys)
	if err != nil {
		h.t.Fatalf("HISTORICAL read(%s, v=%d) http=%d err=%v", nodeID, version, code, err)
	}
	return resp
}

func assertReadIntBalances(t *testing.T, resp protocol.ReplicatedReadResponse, expectA, expectB int64, expectVer uint64) {
	t.Helper()
	if len(resp.Items) != 2 {
		t.Fatalf("expected 2 items, got %d", len(resp.Items))
	}
	decodeItem := func(idx int) (int64, uint64) {
		it := resp.Items[idx]
		if !it.Found || it.ValueB64 == nil {
			t.Fatalf("item[%d] not found: %+v", idx, it)
		}
		raw, err := base64.StdEncoding.DecodeString(*it.ValueB64)
		if err != nil {
			t.Fatal(err)
		}
		v, err := model.DecodeInt64(raw)
		if err != nil {
			t.Fatal(err)
		}
		return v, uint64(it.MutationIndex)
	}
	gotA, verA := decodeItem(0)
	gotB, verB := decodeItem(1)
	if gotA != expectA || gotB != expectB || verA != expectVer || verB != expectVer || gotA+gotB != 1300 {
		t.Fatalf("balance/version mismatch at snapshot=%d: A=%d@%d B=%d@%d (want %d,%d@%d)",
			uint64(resp.SnapshotVersion), gotA, verA, gotB, verB, expectA, expectB, expectVer)
	}
}

func (h *rsmClusterHarness) setIsolated(nodeID string, isolated bool) {
	for _, other := range h.nodeIDs {
		if other == nodeID {
			continue
		}
		h.relays[nodeID][other].SetBlocked(isolated)
		h.relays[other][nodeID].SetBlocked(isolated)
	}
}

func (h *rsmClusterHarness) healAll() {
	for _, a := range h.nodeIDs {
		for _, b := range h.nodeIDs {
			if a != b {
				h.relays[a][b].SetBlocked(false)
			}
		}
	}
}

// P07-INT-01 / Section 7.2 — Real three-process transfer with abrupt leader crash after acknowledgment.
func TestP07INT01RealThreeProcessTransferAndLeaderKill(t *testing.T) {
	h := newRSMClusterHarness(t, false, 45, 220, 380)
	h.startAllServe()

	leader := h.waitReadyLeader("", 8*time.Second)
	if leader.CurrentTerm < 1 || !leader.LeaderAdmissionReady || leader.PublishedAppliedIndex < 1 {
		t.Fatalf("invalid initial leader state: %+v", leader)
	}

	// Step 1: One initialization batch setting A=1000 and B=300 cleanly.
	cidInit := model.ClientID{0x72, 0x01}
	initCmd := model.UserCommand{
		ClientID: cidInit,
		Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("A"), model.EncodeInt64(1000)),
			model.NewPutMutation([]byte("B"), model.EncodeInt64(300)),
		},
	}
	initCanon, err := model.EncodeUserCommand(initCmd, h.baseCfg.Limits)
	if err != nil {
		t.Fatal(err)
	}
	ctx1, c1 := context.WithTimeout(context.Background(), 5*time.Second)
	resInit := h.cl.SubmitCanonicalBytesOnce(ctx1, leader.Endpoint, initCmd, initCanon, "p07-init", false)
	c1()
	if resInit.Classification != protocol.TxnTerminal || resInit.Result == nil || resInit.Result.Code != model.ResultOK {
		t.Fatalf("init txn failed: %+v", resInit)
	}
	b := uint64(resInit.Result.OutcomeVersion)
	for _, id := range h.nodeIDs {
		h.waitNodeVersion(id, b, 5*time.Second)
		assertReadIntBalances(t, h.readExactHistorical(id, b, []byte("A"), []byte("B")), 1000, 300, b)
	}

	// Step 2: Single fresh canonical transfer of 125 A->B, capture bytes & SHA-256 beforehand.
	cidXfer1 := model.ClientID{0x72, 0x02}
	xfer1, err := model.NewTransferCommand(cidXfer1, 1, []byte("A"), []byte("B"), 125, h.baseCfg.Limits)
	if err != nil {
		t.Fatal(err)
	}
	xfer1Canon, err := model.EncodeUserCommand(xfer1, h.baseCfg.Limits)
	if err != nil {
		t.Fatal(err)
	}
	xfer1SHA := sha256.Sum256(xfer1Canon)

	ctx2, c2 := context.WithTimeout(context.Background(), 5*time.Second)
	resXfer1 := h.cl.SubmitCanonicalBytesOnce(ctx2, leader.Endpoint, xfer1, xfer1Canon, "p07-xfer-125", false)
	c2()
	ackTS := time.Now()
	if resXfer1.Classification != protocol.TxnTerminal || resXfer1.Result == nil || resXfer1.Result.Code != model.ResultOK ||
		resXfer1.Result.NotDeduplicated || resXfer1.Result.EffectiveChanges != 2 ||
		resXfer1.CommandSHA256 != hex.EncodeToString(xfer1SHA[:]) {
		t.Fatalf("125 transfer failed/mismatched: %+v", resXfer1)
	}
	tVer := uint64(resXfer1.Result.OutcomeVersion)
	if tVer <= b || uint64(resXfer1.Result.CarryingEntryIndex) != tVer {
		t.Fatalf("expected t > b (%d vs %d) and carrying==outcome", tVer, b)
	}

	// Step 3: Immediately kill exact serving leader process abruptly (do NOT wait for followers!).
	killIssuedTS := time.Now()
	exitTS, _ := h.serveProcs[leader.NodeID].killAndWait()
	delete(h.serveProcs, leader.NodeID)

	// Step 4: Elect legitimate successor among survivors & verify exact snapshot t and intermediate versions!
	succ := h.waitReadyLeader(leader.NodeID, 8*time.Second)
	electionTS := time.Now()
	if succ.NodeID == leader.NodeID || succ.CurrentTerm <= leader.CurrentTerm {
		t.Fatalf("expected higher-term distinct successor, old=%+v succ=%+v", leader, succ)
	}
	h.waitNodeVersion(succ.NodeID, tVer, 5*time.Second)
	assertReadIntBalances(t, h.readExactHistorical(succ.NodeID, tVer, []byte("A"), []byte("B")), 875, 425, tVer)
	assertReadIntBalances(t, h.readExactHistorical(succ.NodeID, b, []byte("A"), []byte("B")), 1000, 300, b)
	for inter := b + 1; inter < tVer; inter++ {
		assertReadIntBalances(t, h.readExactHistorical(succ.NodeID, inter, []byte("A"), []byte("B")), 1000, 300, b)
	}
	for _, id := range h.nodeIDs {
		if id != leader.NodeID && id != succ.NodeID {
			h.waitNodeVersion(id, tVer, 5*time.Second)
			assertReadIntBalances(t, h.readExactHistorical(id, tVer, []byte("A"), []byte("B")), 875, 425, tVer)
		}
	}

	// Step 5: Prove write service resumed via one fresh distinct canonical transfer 25 B->A.
	cidXfer2 := model.ClientID{0x72, 0x03}
	xfer2, err := model.NewTransferCommand(cidXfer2, 1, []byte("B"), []byte("A"), 25, h.baseCfg.Limits)
	if err != nil {
		t.Fatal(err)
	}
	xfer2Canon, _ := model.EncodeUserCommand(xfer2, h.baseCfg.Limits)
	ctx3, c3 := context.WithTimeout(context.Background(), 5*time.Second)
	resXfer2 := h.cl.SubmitCanonicalBytesOnce(ctx3, succ.Endpoint, xfer2, xfer2Canon, "p07-xfer-back-25", false)
	c3()
	resumedTS := time.Now()
	if resXfer2.Classification != protocol.TxnTerminal || resXfer2.Result == nil || resXfer2.Result.Code != model.ResultOK {
		t.Fatalf("fresh successor write failed: %+v", resXfer2)
	}
	uVer := uint64(resXfer2.Result.OutcomeVersion)
	if uVer <= tVer {
		t.Fatalf("expected u (%d) > t (%d)", uVer, tVer)
	}
	h.waitNodeVersion(succ.NodeID, uVer, 5*time.Second)
	assertReadIntBalances(t, h.readExactHistorical(succ.NodeID, uVer, []byte("A"), []byte("B")), 900, 400, uVer)
	assertReadIntBalances(t, h.readExactHistorical(succ.NodeID, tVer, []byte("A"), []byte("B")), 875, 425, tVer)

	// Step 6: Reopen original leader on its preserved identity & disk with new incarnation, wait catch-up through uVer.
	h.startServeNode(leader.NodeID)
	rejoined := h.waitNodeVersion(leader.NodeID, uVer, 8*time.Second)
	if rejoined.Incarnation <= leader.Incarnation {
		t.Fatalf("expected bumped incarnation on reopened leader: old=%d new=%d", leader.Incarnation, rejoined.Incarnation)
	}
	for _, id := range h.nodeIDs {
		assertReadIntBalances(t, h.readExactHistorical(id, b, []byte("A"), []byte("B")), 1000, 300, b)
		assertReadIntBalances(t, h.readExactHistorical(id, tVer, []byte("A"), []byte("B")), 875, 425, tVer)
		assertReadIntBalances(t, h.readExactHistorical(id, uVer, []byte("A"), []byte("B")), 900, 400, uVer)
	}

	// Step 7: Gracefully stop all 3 nodes; verify clean directories (NO local.wal/snapshots) + disk replay vs rsmoracle!
	h.stopAll()
	var digests [][32]byte
	for _, id := range h.nodeIDs {
		dir := h.nodeDirs[id]
		for _, forbidden := range []string{"local.wal", "local.meta", "snapshot.bin", "snapshot"} {
			if _, err := os.Stat(filepath.Join(dir, forbidden)); err == nil {
				t.Fatalf("forbidden local/snapshot artifact %q found in consensus dir %s", forbidden, dir)
			}
		}
		if _, err := raftstore.Verify(dir, h.baseCfg, id, raftstore.Options{FS: fsutil.OSFS{}}); err != nil {
			t.Fatalf("raftstore.Verify(%s): %v", id, err)
		}
		st, _, err := raftstore.Open(dir, h.baseCfg, id, raftstore.Options{FS: fsutil.OSFS{}})
		if err != nil {
			t.Fatal(err)
		}
		logs := st.SnapshotLogView()
		_ = st.Close()
		if uint64(len(logs)) < uVer {
			t.Fatalf("replica %s log len %d < uVer %d", id, len(logs), uVer)
		}
		m, _ := statemachine.NewMachine(statemachine.Options{Incarnation: 99, Limits: h.baseCfg.Limits})
		eval := rsmoracle.NewRefEvaluator(h.baseCfg.Limits)
		xfer1Count := 0
		for _, e := range logs[:uVer] {
			if e.Kind == wire.EntryKindUserTxn && bytes.Equal(e.Payload, xfer1Canon) {
				xfer1Count++
			}
			if _, err := m.ApplyCommitted(statemachine.CommitDelivery{
				Incarnation: 99, Index: e.Index, Term: e.Term, Kind: e.Kind,
				Payload: e.Payload, PayloadSHA256: sha256.Sum256(e.Payload), CommitWatermark: uVer,
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := eval.ApplyEntry(e.Index, e.Term, e.Kind, e.Payload); err != nil {
				t.Fatal(err)
			}
		}
		if xfer1Count != 1 {
			t.Fatalf("replica %s counted original 125-transfer %d times (want 1)", id, xfer1Count)
		}
		for _, ver := range []uint64{b, tVer, uVer} {
			img, err := m.ExportHistoryAt(ver)
			if err != nil {
				t.Fatal(err)
			}
			want, err := eval.HistoryDigestAt(ver)
			if err != nil {
				t.Fatal(err)
			}
			if img.SHA256 != want {
				t.Fatalf("replica %s VDB-HISTORY-01 digest mismatch vs rsmoracle at v=%d", id, ver)
			}
			if ver == uVer {
				digests = append(digests, img.SHA256)
			}
		}
	}
	if digests[0] != digests[1] || digests[1] != digests[2] {
		t.Fatalf("final history digests diverged across replicas")
	}

	t.Logf("P07-INT-01 PASS b=%d t=%d u=%d ack_to_kill_ms=%.2f exit_ms=%.2f election_ms=%.2f resume_after_kill_ms=%.2f resume_after_exit_ms=%.2f hist=%s",
		b, tVer, uVer,
		float64(killIssuedTS.Sub(ackTS).Microseconds())/1000.0,
		float64(exitTS.Sub(ackTS).Microseconds())/1000.0,
		float64(electionTS.Sub(killIssuedTS).Microseconds())/1000.0,
		float64(resumedTS.Sub(killIssuedTS).Microseconds())/1000.0,
		float64(resumedTS.Sub(exitTS).Microseconds())/1000.0,
		hex.EncodeToString(digests[0][:8]))
}

type failoverTrialSample struct {
	Trial             int     `json:"trial"`
	Outcome           string  `json:"outcome"`
	Reason            string  `json:"reason,omitempty"`
	OldLeader         string  `json:"old_leader"`
	NewLeader         string  `json:"new_leader"`
	TermBefore        uint64  `json:"term_before"`
	TermAfter         uint64  `json:"term_after"`
	InitVer           uint64  `json:"b_ver"`
	OrigXferVer       uint64  `json:"t_ver"`
	ResumedXferVer    uint64  `json:"u_ver"`
	AckToKillMS       float64 `json:"ack_to_kill_ms"`
	ExitLatencyMS     float64 `json:"kill_to_exit_ms"`
	ElectionMS        float64 `json:"election_ready_ms"`
	ResumeAfterKillMS float64 `json:"resume_after_kill_ms"`
	ResumeAfterExitMS float64 `json:"resume_after_exit_ms"`
}

// P07-INT-02 — Repeat >= 10 independent clean failover timing trials with explicit telemetry.
func TestP07INT02FailoverRecoveryTrials(t *testing.T) {
	trials := 10
	if env := os.Getenv("VERITYDB_P07_TRIALS"); env != "" {
		if n, err := strconv.Atoi(env); err == nil && n >= 1 {
			trials = n
		}
	}

	samples := make([]failoverTrialSample, 0, trials)
	var resumeKillVals, resumeExitVals, ackKillVals, electionVals []float64
	passCount := 0

	for i := 1; i <= trials; i++ {
		s := runSingleFailoverTrial(t, i)
		samples = append(samples, s)
		if s.Outcome == "PASS" {
			passCount++
			resumeKillVals = append(resumeKillVals, s.ResumeAfterKillMS)
			resumeExitVals = append(resumeExitVals, s.ResumeAfterExitMS)
			ackKillVals = append(ackKillVals, s.AckToKillMS)
			electionVals = append(electionVals, s.ElectionMS)
		}
	}

	stats := func(vals []float64) map[string]float64 {
		if len(vals) == 0 {
			return map[string]float64{"min": 0, "median": 0, "max": 0}
		}
		cp := append([]float64(nil), vals...)
		sort.Float64s(cp)
		med := cp[len(cp)/2]
		if len(cp)%2 == 0 {
			med = (cp[len(cp)/2-1] + cp[len(cp)/2]) / 2.0
		}
		return map[string]float64{
			"min":    cp[0],
			"median": med,
			"max":    cp[len(cp)-1],
		}
	}

	telemetry := map[string]any{
		"trials_total":       trials,
		"trials_passed":      passCount,
		"trials_failed":      trials - passCount,
		"heartbeat_ms":       45,
		"election_min_ms":    200,
		"election_max_ms":    360,
		"platform":           runtime.GOOS + "/" + runtime.GOARCH,
		"sample_size_caveat": fmt.Sprintf("descriptive statistics over N=%d real loopback verityd trials; percentiles omitted due to small sample size", trials),
		"resume_after_kill":  stats(resumeKillVals),
		"resume_after_exit":  stats(resumeExitVals),
		"ack_to_kill":        stats(ackKillVals),
		"election_ready":     stats(electionVals),
		"raw_samples":        samples,
	}
	rawJSON, _ := json.Marshal(telemetry)
	t.Logf("[P07-INT-02-TELEMETRY] %s", string(rawJSON))
	if passCount != trials {
		t.Fatalf("only %d/%d failover trials succeeded; telemetry=%s", passCount, trials, string(rawJSON))
	}
}

func runSingleFailoverTrial(t *testing.T, trial int) failoverTrialSample {
	t.Helper()
	var sample failoverTrialSample
	sample.Trial = trial
	h := newRSMClusterHarness(t, false, 45, 200, 360)
	h.startAllServe()
	defer h.stopAll()

	leader := h.waitReadyLeader("", 8*time.Second)
	sample.OldLeader = leader.NodeID
	sample.TermBefore = leader.CurrentTerm

	cid1 := model.ClientID{0x81, byte(trial)}
	initCmd := model.UserCommand{
		ClientID: cid1, Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("A"), model.EncodeInt64(1000)),
			model.NewPutMutation([]byte("B"), model.EncodeInt64(300)),
		},
	}
	initBytes, _ := model.EncodeUserCommand(initCmd, h.baseCfg.Limits)
	ctx1, c1 := context.WithTimeout(context.Background(), 5*time.Second)
	r1 := h.cl.SubmitCanonicalBytesOnce(ctx1, leader.Endpoint, initCmd, initBytes, fmt.Sprintf("t%d-init", trial), false)
	c1()
	if r1.Classification != protocol.TxnTerminal || r1.Result == nil || r1.Result.Code != model.ResultOK {
		sample.Outcome = "FAILED"
		sample.Reason = "init failed: " + fmt.Sprint(r1.Error)
		return sample
	}
	sample.InitVer = uint64(r1.Result.OutcomeVersion)

	cid2 := model.ClientID{0x82, byte(trial)}
	x1, _ := model.NewTransferCommand(cid2, 1, []byte("A"), []byte("B"), 125, h.baseCfg.Limits)
	x1Bytes, _ := model.EncodeUserCommand(x1, h.baseCfg.Limits)
	ctx2, c2 := context.WithTimeout(context.Background(), 5*time.Second)
	rx1 := h.cl.SubmitCanonicalBytesOnce(ctx2, leader.Endpoint, x1, x1Bytes, fmt.Sprintf("t%d-x1", trial), false)
	c2()
	ackTS := time.Now()
	if rx1.Classification != protocol.TxnTerminal || rx1.Result == nil || rx1.Result.Code != model.ResultOK {
		sample.Outcome = "FAILED"
		sample.Reason = "orig transfer failed"
		return sample
	}
	sample.OrigXferVer = uint64(rx1.Result.OutcomeVersion)

	killTS := time.Now()
	exitTS, _ := h.serveProcs[leader.NodeID].killAndWait()
	delete(h.serveProcs, leader.NodeID)

	succ := h.waitReadyLeader(leader.NodeID, 8*time.Second)
	electionTS := time.Now()
	sample.NewLeader = succ.NodeID
	sample.TermAfter = succ.CurrentTerm

	h.waitNodeVersion(succ.NodeID, sample.OrigXferVer, 5*time.Second)

	cid3 := model.ClientID{0x83, byte(trial)}
	x2, _ := model.NewTransferCommand(cid3, 1, []byte("B"), []byte("A"), 25, h.baseCfg.Limits)
	x2Bytes, _ := model.EncodeUserCommand(x2, h.baseCfg.Limits)
	ctx3, c3 := context.WithTimeout(context.Background(), 5*time.Second)
	rx2 := h.cl.SubmitCanonicalBytesOnce(ctx3, succ.Endpoint, x2, x2Bytes, fmt.Sprintf("t%d-x2", trial), false)
	c3()
	resumedTS := time.Now()
	if rx2.Classification != protocol.TxnTerminal || rx2.Result == nil || rx2.Result.Code != model.ResultOK {
		sample.Outcome = "FAILED"
		sample.Reason = "resumed write uncertain/failed: " + string(rx2.Classification)
		return sample
	}
	sample.ResumedXferVer = uint64(rx2.Result.OutcomeVersion)
	sample.Outcome = "PASS"
	sample.AckToKillMS = float64(killTS.Sub(ackTS).Microseconds()) / 1000.0
	sample.ExitLatencyMS = float64(exitTS.Sub(killTS).Microseconds()) / 1000.0
	sample.ElectionMS = float64(electionTS.Sub(killTS).Microseconds()) / 1000.0
	sample.ResumeAfterKillMS = float64(resumedTS.Sub(killTS).Microseconds()) / 1000.0
	sample.ResumeAfterExitMS = float64(resumedTS.Sub(exitTS).Microseconds()) / 1000.0
	return sample
}

// P07-INT-03 / P07-API-04 — Real-process partition, no-quorum refusal, and isolated local read policy.
func TestP07INT03RealProcessPartitionNoQuorumAndMinorityRead(t *testing.T) {
	h := newRSMClusterHarness(t, true, 45, 220, 380)
	for _, id := range h.nodeIDs {
		h.startFixRSMNode(id)
	}

	leader := h.waitReadyLeader("", 8*time.Second)
	cid := model.ClientID{0x73, 0x01}
	cInit := model.UserCommand{ClientID: cid, Sequence: 1, Mutations: []model.Mutation{model.NewPutMutation([]byte("p"), []byte("v1"))}}
	cInitB, _ := model.EncodeUserCommand(cInit, h.baseCfg.Limits)
	ctx1, k1 := context.WithTimeout(context.Background(), 4*time.Second)
	r1 := h.cl.SubmitCanonicalBytesOnce(ctx1, leader.Endpoint, cInit, cInitB, "part-init", false)
	k1()
	if r1.Classification != protocol.TxnTerminal {
		t.Fatalf("init failed: %+v", r1)
	}
	v1 := uint64(r1.Result.OutcomeVersion)

	// Isolate leader from surviving majority while keeping HTTP client connection to isolated old leader!
	h.setIsolated(leader.NodeID, true)
	succ := h.waitReadyLeader(leader.NodeID, 8*time.Second)
	cMaj := model.UserCommand{ClientID: cid, Sequence: 2, Mutations: []model.Mutation{model.NewPutMutation([]byte("p"), []byte("v2"))}}
	cMajB, _ := model.EncodeUserCommand(cMaj, h.baseCfg.Limits)
	ctx2, k2 := context.WithTimeout(context.Background(), 4*time.Second)
	r2 := h.cl.SubmitCanonicalBytesOnce(ctx2, succ.Endpoint, cMaj, cMajB, "part-maj", false)
	k2()
	if r2.Classification != protocol.TxnTerminal {
		t.Fatalf("majority commit failed: %+v", r2)
	}
	v2 := uint64(r2.Result.OutcomeVersion)

	// Isolated leader must never return TERMINAL OK for uncommitted write, and its LOCAL read must flag stale_local_semantics!
	cMin := model.UserCommand{ClientID: cid, Sequence: 3, Mutations: []model.Mutation{model.NewPutMutation([]byte("minority"), []byte("bad"))}}
	cMinB, _ := model.EncodeUserCommand(cMin, h.baseCfg.Limits)
	ctx3, k3 := context.WithTimeout(context.Background(), 700*time.Millisecond)
	rMin := h.cl.SubmitCanonicalBytesOnce(ctx3, leader.Endpoint, cMin, cMinB, "part-min", false)
	k3()
	if rMin.Classification == protocol.TxnTerminal {
		t.Fatalf("P07-INT-03 isolated minority returned TERMINAL: %+v", rMin)
	}

	// P07-API-04: Read isolated leader's LOCAL snapshot -> must carry stale_local_semantics=true and older version < v2!
	rLoc, _, err := h.cl.ReadOnce(context.Background(), leader.Endpoint, protocol.ReadModeLOCAL, nil, [][]byte{[]byte("p"), []byte("minority")})
	if err != nil {
		t.Fatalf("LOCAL read on isolated leader failed: %v", err)
	}
	if !rLoc.StaleLocalSemantics || uint64(rLoc.SnapshotVersion) >= v2 || rLoc.Items[1].Found {
		t.Fatalf("P07-API-04 stale local violation: %+v (v1=%d v2=%d)", rLoc, v1, v2)
	}
	// Historical read on isolated leader for successor's newer v2 must be rejected cleanly!
	if _, _, err := h.cl.ReadOnce(context.Background(), leader.Endpoint, protocol.ReadModeHISTORICAL, &v2, [][]byte{[]byte("p")}); err == nil {
		t.Fatalf("isolated leader falsely served future version %d", v2)
	}

	// No quorum: kill one surviving follower too -> only succ remains -> refuses commit!
	var otherFollower string
	for _, id := range h.nodeIDs {
		if id != leader.NodeID && id != succ.NodeID {
			otherFollower = id
			break
		}
	}
	h.fixProcs[otherFollower].killNow()
	delete(h.fixProcs, otherFollower)
	cNoQ := model.UserCommand{ClientID: cid, Sequence: 4, Mutations: []model.Mutation{model.NewPutMutation([]byte("nq"), []byte("no"))}}
	cNoQB, _ := model.EncodeUserCommand(cNoQ, h.baseCfg.Limits)
	ctx4, k4 := context.WithTimeout(context.Background(), 700*time.Millisecond)
	rNoQ := h.cl.SubmitCanonicalBytesOnce(ctx4, succ.Endpoint, cNoQ, cNoQB, "no-quorum", false)
	k4()
	if rNoQ.Classification == protocol.TxnTerminal {
		t.Fatalf("P07-INT-03 single node falsely returned TERMINAL: %+v", rNoQ)
	}

	// Heal & restart follower -> valid majority recovers progress cleanly without force-election!
	h.startFixRSMNode(otherFollower)
	h.healAll()
	newLeader := h.waitReadyLeader("", 8*time.Second)
	// Use a fresh independent client ID for the post-heal availability probe (never reuse after UNKNOWN seq 4).
	cHeal := model.UserCommand{ClientID: model.ClientID{0x73, 0x05}, Sequence: 1, Mutations: []model.Mutation{model.NewPutMutation([]byte("healed"), []byte("yes"))}}
	cHealB, _ := model.EncodeUserCommand(cHeal, h.baseCfg.Limits)
	ctx5, k5 := context.WithTimeout(context.Background(), 5*time.Second)
	rHeal := h.cl.SubmitCanonicalBytesOnce(ctx5, newLeader.Endpoint, cHeal, cHealB, "healed-ok", false)
	k5()
	if rHeal.Classification != protocol.TxnTerminal || rHeal.Result == nil || rHeal.Result.Code != model.ResultOK {
		t.Fatalf("recovered quorum write failed: %+v", rHeal)
	}
}

// P07-INT-04 (concurrent competing transfers) + P07-INT-05 (separate disposable explicit duplicate-limitation demo).
func TestP07INT04CompetingTransfersAnd05DuplicateDemo(t *testing.T) {
	t.Run("P07_INT_04_concurrent_competing_transfers", func(t *testing.T) {
		h := newRSMClusterHarness(t, false, 45, 220, 380)
		h.startAllServe()
		leader := h.waitReadyLeader("", 8*time.Second)

		cid0 := model.ClientID{0x74, 0x01}
		seed := model.UserCommand{
			ClientID: cid0, Sequence: 1,
			Mutations: []model.Mutation{
				model.NewPutMutation([]byte("S"), model.EncodeInt64(1000)),
				model.NewPutMutation([]byte("D1"), model.EncodeInt64(0)),
				model.NewPutMutation([]byte("D2"), model.EncodeInt64(0)),
			},
		}
		seedB, _ := model.EncodeUserCommand(seed, h.baseCfg.Limits)
		ctx0, c0 := context.WithTimeout(context.Background(), 5*time.Second)
		rs := h.cl.SubmitCanonicalBytesOnce(ctx0, leader.Endpoint, seed, seedB, "c-seed", false)
		c0()
		if rs.Classification != protocol.TxnTerminal || rs.Result.Code != model.ResultOK {
			t.Fatalf("seed failed: %+v", rs)
		}

		t1, _ := model.NewTransferCommand(model.ClientID{0x74, 0x02}, 1, []byte("S"), []byte("D1"), 700, h.baseCfg.Limits)
		t2, _ := model.NewTransferCommand(model.ClientID{0x74, 0x03}, 1, []byte("S"), []byte("D2"), 700, h.baseCfg.Limits)
		b1, _ := model.EncodeUserCommand(t1, h.baseCfg.Limits)
		b2, _ := model.EncodeUserCommand(t2, h.baseCfg.Limits)

		resCh := make(chan rsmclient.TxnAttemptOutcome, 2)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resCh <- h.cl.SubmitCanonicalBytesOnce(ctx, leader.Endpoint, t1, b1, "comp-1", false)
		}()
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			resCh <- h.cl.SubmitCanonicalBytesOnce(ctx, leader.Endpoint, t2, b2, "comp-2", false)
		}()
		o1, o2 := <-resCh, <-resCh
		okCount, rejCount := 0, 0
		var okVer, rejVer uint64
		for _, o := range []rsmclient.TxnAttemptOutcome{o1, o2} {
			if o.Classification != protocol.TxnTerminal {
				t.Fatalf("expected TERMINAL on competing transfer, got %+v", o)
			}
			if o.Result.Code == model.ResultOK {
				okCount++
				okVer = uint64(o.Result.OutcomeVersion)
			} else if o.Result.Code == model.ResultAssertionFailed {
				rejCount++
				rejVer = uint64(o.Result.OutcomeVersion)
			}
		}
		if okCount != 1 || rejCount != 1 {
			t.Fatalf("expected exactly 1 OK and 1 ASSERTION_FAILED, got ok=%d rej=%d (%+v, %+v)", okCount, rejCount, o1, o2)
		}
		// Check state at winner boundary okVer and loser boundary rejVer!
		h.waitNodeVersion(leader.NodeID, rejVer, 4*time.Second)
		resp, _, err := h.cl.ReadOnce(context.Background(), leader.Endpoint, protocol.ReadModeHISTORICAL, &rejVer, [][]byte{[]byte("S"), []byte("D1"), []byte("D2")})
		if err != nil {
			t.Fatal(err)
		}
		dec := func(i int) int64 {
			if !resp.Items[i].Found || resp.Items[i].ValueB64 == nil {
				return 0
			}
			raw, _ := base64.StdEncoding.DecodeString(*resp.Items[i].ValueB64)
			v, _ := model.DecodeInt64(raw)
			return v
		}
		sVal, d1Val, d2Val := dec(0), dec(1), dec(2)
		if sVal != 300 || d1Val+d2Val != 700 || sVal+d1Val+d2Val != 1000 {
			t.Fatalf("conservation violated: S=%d D1=%d D2=%d (okVer=%d rejVer=%d)", sVal, d1Val, d2Val, okVer, rejVer)
		}
	})

	// P08-RTY-09 (explicitly replacing Phase 07's P07_INT_05_separate_disposable_duplicate_limitation):
	// Under Phase 08 semantics, repeated identical (ClientID, Sequence) MUST deduplicate and return ACCEPTED_REPLAY!
	t.Run("P08_RTY_09_positive_replay_deduplication", func(t *testing.T) {
		h := newRSMClusterHarness(t, false, 45, 220, 380)
		h.startAllServe()
		leader := h.waitReadyLeader("", 8*time.Second)

		cid := model.ClientID{0x75, 0x01}
		seed := model.UserCommand{
			ClientID: cid, Sequence: 1,
			Mutations: []model.Mutation{
				model.NewPutMutation([]byte("A"), model.EncodeInt64(1000)),
				model.NewPutMutation([]byte("B"), model.EncodeInt64(0)),
			},
		}
		seedB, _ := model.EncodeUserCommand(seed, h.baseCfg.Limits)
		ctx0, c0 := context.WithTimeout(context.Background(), 5*time.Second)
		_ = h.cl.SubmitCanonicalBytesOnce(ctx0, leader.Endpoint, seed, seedB, "dup-seed", false)
		c0()

		dupCmd, _ := model.NewTransferCommand(cid, 2, []byte("A"), []byte("B"), 100, h.baseCfg.Limits)
		dupBytes, _ := model.EncodeUserCommand(dupCmd, h.baseCfg.Limits)

		ctx1, c1 := context.WithTimeout(context.Background(), 5*time.Second)
		r1 := h.cl.SubmitCanonicalBytesOnce(ctx1, leader.Endpoint, dupCmd, dupBytes, "dup-sub-1", false)
		c1()
		if r1.Classification != protocol.TxnTerminal || r1.Decision != "ACCEPTED_NEW" || r1.Result == nil || r1.Result.Code != model.ResultOK || r1.Result.NotDeduplicated {
			t.Fatalf("first submission unexpected: %+v", r1)
		}

		ctx2, c2 := context.WithTimeout(context.Background(), 5*time.Second)
		r2 := h.cl.SubmitCanonicalBytesOnce(ctx2, leader.Endpoint, dupCmd, dupBytes, "dup-sub-2", false)
		c2()
		if r2.Classification != protocol.TxnTerminal || r2.Decision != "ACCEPTED_REPLAY" || r2.Result == nil || r2.Result.Code != model.ResultOK || r2.Result.NotDeduplicated ||
			r2.Result.OutcomeVersion != r1.Result.OutcomeVersion || uint64(r2.Result.CarryingEntryIndex) <= uint64(r1.Result.OutcomeVersion) ||
			!bytes.Equal(r2.CanonicalResult, r1.CanonicalResult) {
			t.Fatalf("duplicate replay submission unexpected: r1=%+v r2=%+v", r1, r2)
		}

		rLoc, _, err := h.cl.ReadOnce(context.Background(), leader.Endpoint, protocol.ReadModeLOCAL, nil, [][]byte{[]byte("A"), []byte("B")})
		if err != nil {
			t.Fatal(err)
		}
		rawA, _ := base64.StdEncoding.DecodeString(*rLoc.Items[0].ValueB64)
		rawB, _ := base64.StdEncoding.DecodeString(*rLoc.Items[1].ValueB64)
		vA, _ := model.DecodeInt64(rawA)
		vB, _ := model.DecodeInt64(rawB)
		if vA != 900 || vB != 100 {
			t.Fatalf("P08-RTY-09 expected A=900, B=100 after deduplicated replay, got A=%d B=%d", vA, vB)
		}
	})
}

// P07-REC-01, P07-REC-04, P07-REC-06, P07-REC-07, P07-REC-09
func TestP07REC01Namespaces04FollowerCrash06CommitKill07PublishKill09Corrupt(t *testing.T) {
	// Subtest 1: P07-REC-01 cross-mode refusal & lock exclusion.
	t.Run("P07_REC_01_namespace_and_lock_exclusion", func(t *testing.T) {
		vd, _, ctl := getPhase07Binaries(t)
		localDir := filepath.Join(t.TempDir(), "local-db")
		if out, err := exec.Command(ctl, "local", "init", "--dir", localDir, "--json").CombinedOutput(); err != nil {
			t.Fatalf("local init: %v (%s)", err, string(out))
		}
		if out, err := exec.Command(ctl, "local", "put", "--dir", localDir, "--key", "lk", "--value", "lv", "--json").CombinedOutput(); err != nil {
			t.Fatalf("local put: %v (%s)", err, string(out))
		}

		// Open local dir with verityd serve -> must refuse cleanly without destroying local.wal!
		h := newRSMClusterHarness(t, false, 45, 220, 380)
		badServe := exec.Command(vd, "serve", "--config", h.cfgPaths[h.nodeIDs[0]], "--node", h.nodeIDs[0], "--data-dir", localDir, "--json")
		if out, err := badServe.CombinedOutput(); err == nil {
			t.Fatalf("verityd serve unexpectedly opened local dir: %s", string(out))
		}
		// Open consensus dir with verityctl local get -> must refuse cleanly!
		badLocal := exec.Command(ctl, "local", "get", "--dir", h.nodeDirs[h.nodeIDs[0]], "--key", "lk", "--json")
		if out, err := badLocal.CombinedOutput(); err == nil {
			t.Fatalf("verityctl local unexpectedly opened consensus dir: %s", string(out))
		}
		// Prove local data intact AND second concurrent verityd serve instance fails lock contention!
		if out, err := exec.Command(ctl, "local", "get", "--dir", localDir, "--key", "lk", "--json").CombinedOutput(); err != nil {
			t.Fatalf("local dir damaged after cross-mode attempt: %v (%s)", err, string(out))
		}
		h.startAllServe()
		leader := h.waitReadyLeader("", 8*time.Second)
		dupCmd := exec.Command(vd, "serve", "--config", h.cfgPaths[leader.NodeID], "--node", leader.NodeID, "--data-dir", h.nodeDirs[leader.NodeID], "--json")
		if _, err := dupCmd.CombinedOutput(); err == nil {
			t.Fatalf("second verityd serve acquired lock on running dir")
		}
	})

	// Subtest 2: P07-REC-04 Follower crash after durable append before reply.
	t.Run("P07_REC_04_follower_crash_after_sync_before_reply", func(t *testing.T) {
		h := newRSMClusterHarness(t, true, 45, 220, 380)
		for _, id := range h.nodeIDs {
			h.startFixRSMNode(id)
		}
		leader := h.waitReadyLeader("", 8*time.Second)
		var victim string
		for _, id := range h.nodeIDs {
			if id != leader.NodeID {
				victim = id
				break
			}
		}
		// Arm CrashFS on victim follower: os.Exit(99) immediately AFTER raft-log Sync() BEFORE RPC reply!
		respArm := h.fixProcs[victim].call(t, raftfix.ControlRequest{Op: "arm_crash", Point: "after_log_sync"}, 2*time.Second)
		if !respArm.OK {
			t.Fatalf("arm_crash failed: %+v", respArm)
		}

		cid := model.ClientID{0x74, 0x04}
		cmd := model.UserCommand{ClientID: cid, Sequence: 1, Mutations: []model.Mutation{model.NewPutMutation([]byte("rec04"), []byte("synced"))}}
		cmdB, _ := model.EncodeUserCommand(cmd, h.baseCfg.Limits)
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		res := h.cl.SubmitCanonicalBytesOnce(ctx, leader.Endpoint, cmd, cmdB, "rec04-att", false)
		cancel()
		if res.Classification != protocol.TxnTerminal || res.Result.Code != model.ResultOK {
			t.Fatalf("expected majority {leader,other} commit even as victim crashed: %+v", res)
		}
		ver := uint64(res.Result.OutcomeVersion)
		select {
		case <-h.fixProcs[victim].doneCh:
		case <-time.After(4 * time.Second):
			t.Fatalf("victim follower did not crash on after_log_sync")
		}
		h.fixProcs[victim].killNow()
		delete(h.fixProcs, victim)

		// Restart victim on preserved disk -> catches up through ver without duplicate entry/apply!
		vProc := h.startFixRSMNode(victim)
		h.waitNodeVersion(victim, ver, 8*time.Second)
		hdL := h.fixProcs[leader.NodeID].call(t, raftfix.ControlRequest{Op: "history_digest", Version: ver}, 3*time.Second)
		hdV := vProc.call(t, raftfix.ControlRequest{Op: "history_digest", Version: ver}, 3*time.Second)
		if !hdL.OK || !hdV.OK || hdL.Digest != hdV.Digest {
			t.Fatalf("P07-REC-04 digest mismatch after victim reboot: L=%+v V=%+v", hdL, hdV)
		}
	})

	// Subtest 3: P07-REC-06 Real-process kill AFTER commit BEFORE publish & P07-REC-07 kill AFTER publish BEFORE response!
	for _, pausePoint := range []string{"before_publish", "after_publish_before_ack", "before_response_write"} {
		pausePoint := pausePoint
		t.Run("pause_kill_"+pausePoint, func(t *testing.T) {
			h := newRSMClusterHarness(t, false, 45, 220, 380)
			for _, id := range h.nodeIDs {
				h.startFixRSMNode(id)
			}
			leader := h.waitReadyLeader("", 8*time.Second)
			cid := model.ClientID{0x76, 0x01}
			initCmd := model.UserCommand{
				ClientID: cid, Sequence: 1,
				Mutations: []model.Mutation{
					model.NewPutMutation([]byte("A"), model.EncodeInt64(1000)),
					model.NewPutMutation([]byte("B"), model.EncodeInt64(300)),
				},
			}
			initB, _ := model.EncodeUserCommand(initCmd, h.baseCfg.Limits)
			ctx0, c0 := context.WithTimeout(context.Background(), 5*time.Second)
			r0 := h.cl.SubmitCanonicalBytesOnce(ctx0, leader.Endpoint, initCmd, initB, "pk-init", false)
			c0()
			if r0.Classification != protocol.TxnTerminal {
				t.Fatalf("init failed: %+v", r0)
			}
			b := uint64(r0.Result.OutcomeVersion)

			lProc := h.fixProcs[leader.NodeID]
			// Arm pause on next entry/response above b.
			if rArm := lProc.call(t, raftfix.ControlRequest{Op: "arm_rsm_pause", Point: pausePoint, Index: b + 1}, 2*time.Second); !rArm.OK {
				t.Fatalf("arm_rsm_pause(%s): %+v", pausePoint, rArm)
			}

			xferCmd, _ := model.NewTransferCommand(cid, 2, []byte("A"), []byte("B"), 125, h.baseCfg.Limits)
			xferB, _ := model.EncodeUserCommand(xferCmd, h.baseCfg.Limits)
			outCh := make(chan rsmclient.TxnAttemptOutcome, 1)
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				outCh <- h.cl.SubmitCanonicalBytesOnce(ctx, leader.Endpoint, xferCmd, xferB, "pk-xfer", false)
			}()

			// Wait until verityraftfixd hits the exact commit/publish/response hook, then abruptly KILL!
			select {
			case ev := <-lProc.pausedCh:
				if ev.Type != "rsm_paused" {
					t.Fatalf("unexpected async event %+v", ev)
				}
			case <-time.After(5 * time.Second):
				t.Fatalf("timed out waiting for pause point %s", pausePoint)
			}
			lProc.killNow()
			delete(h.fixProcs, leader.NodeID)

			clientOut := <-outCh
			if clientOut.Classification == protocol.TxnTerminal {
				t.Fatalf("%s: killed process unexpectedly delivered TERMINAL: %+v", pausePoint, clientOut)
			}

			// Elect successor among surviving pair -> verify exact transfer applied at t = b+1 and precede snapshot b untouched!
			succ := h.waitReadyLeader(leader.NodeID, 8*time.Second)
			tVer := b + 1
			h.waitNodeVersion(succ.NodeID, tVer, 5*time.Second)
			assertReadIntBalances(t, h.readExactHistorical(succ.NodeID, tVer, []byte("A"), []byte("B")), 875, 425, tVer)
			assertReadIntBalances(t, h.readExactHistorical(succ.NodeID, b, []byte("A"), []byte("B")), 1000, 300, b)

			// Reopen killed leader on preserved files -> verify full replay history digest matches successor!
			reopened := h.startFixRSMNode(leader.NodeID)
			h.waitNodeVersion(leader.NodeID, tVer, 8*time.Second)
			hdS := h.fixProcs[succ.NodeID].call(t, raftfix.ControlRequest{Op: "history_digest", Version: tVer}, 3*time.Second)
			hdO := reopened.call(t, raftfix.ControlRequest{Op: "history_digest", Version: tVer}, 3*time.Second)
			if !hdS.OK || !hdO.OK || hdS.Digest != hdO.Digest {
				t.Fatalf("%s: reopened history digest mismatch: S=%+v O=%+v", pausePoint, hdS, hdO)
			}
		})
	}

	// Subtest 4: P07-REC-09 Corrupt selected generation/hardstate fails closed without resetting to healthy empty root!
	t.Run("P07_REC_09_corrupt_files_fail_closed", func(t *testing.T) {
		h := newRSMClusterHarness(t, false, 45, 220, 380)
		// Corrupt hardstate.bin on node-1 disposable directory -> verityd serve must exit non-zero cleanly!
		hsPath := filepath.Join(h.nodeDirs[h.nodeIDs[0]], "hardstate.bin")
		if err := os.WriteFile(hsPath, []byte("corrupt-hardstate-bytes"), 0o600); err != nil {
			t.Fatal(err)
		}
		badCmd := exec.Command(h.veritydBin, "serve", "--config", h.cfgPaths[h.nodeIDs[0]], "--node", h.nodeIDs[0], "--data-dir", h.nodeDirs[h.nodeIDs[0]], "--json")
		if out, err := badCmd.CombinedOutput(); err == nil {
			t.Fatalf("verityd serve started on corrupt hardstate: %s", string(out))
		}

		// Missing selected generation log file on node-2 -> verityd serve must exit non-zero cleanly!
		matches, _ := filepath.Glob(filepath.Join(h.nodeDirs[h.nodeIDs[1]], "raft-log-*.bin"))
		for _, p := range matches {
			_ = os.Remove(p)
		}
		badCmd2 := exec.Command(h.veritydBin, "serve", "--config", h.cfgPaths[h.nodeIDs[1]], "--node", h.nodeIDs[1], "--data-dir", h.nodeDirs[h.nodeIDs[1]], "--json")
		if out, err := badCmd2.CombinedOutput(); err == nil {
			t.Fatalf("verityd serve started with missing selected log generation: %s", string(out))
		}
	})
}

// P07-API-06 (port collision rollback), P07-API-07 (graceful shutdown), P07-API-08 (inaccessible fixture & future surfaces)
func TestP07API06Through08PortRollbackShutdownAndFutureSurfaces(t *testing.T) {
	h := newRSMClusterHarness(t, false, 45, 220, 380)

	// P07-API-06: Occupy node-1 clientAddr -> verityd serve must exit nonzero, release directory lock so retry succeeds!
	ln, err := net.Listen("tcp", h.clientAddrs[h.nodeIDs[0]])
	if err != nil {
		t.Fatal(err)
	}
	collCmd := exec.Command(h.veritydBin, "serve", "--config", h.cfgPaths[h.nodeIDs[0]], "--node", h.nodeIDs[0], "--data-dir", h.nodeDirs[h.nodeIDs[0]], "--json")
	if out, err := collCmd.CombinedOutput(); err == nil {
		_ = ln.Close()
		t.Fatalf("verityd serve succeeded despite client port collision: %s", string(out))
	}
	_ = ln.Close()

	// Retry on exact same validated durable directory -> must acquire lock cleanly & form ready cluster!
	h.startAllServe()
	leader := h.waitReadyLeader("", 8*time.Second)

	// P07-API-08 (updated Phase 09): ClusterWriteReady remains false; StrongReadReady is true only on healthy admission-ready leader.
	if leader.ClusterWriteReady || !leader.StrongReadReady {
		t.Fatalf("P07-API-08/P09 unexpected ready claim: %+v", leader)
	}
	for _, tc := range []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/v1/propose"},
		{http.MethodPost, "/v1/snapshot/install"},
		{http.MethodPost, "/v1/compact"},
		{http.MethodGet, "/v1/history"},
		{http.MethodPost, "/internal/pause"},
	} {
		req, _ := http.NewRequest(tc.method, leader.Endpoint+tc.path, nil)
		resp, err := (&http.Client{Timeout: 2 * time.Second}).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			t.Fatalf("P07-API-08 unsupported route %s %s returned 200 OK", tc.method, tc.path)
		}
	}

	// P07-API-07: Graceful shutdown via stdin EOF completes cleanly on all 3 processes and releases locks!
	h.stopAll()
	if _, err := raftstore.Verify(h.nodeDirs[leader.NodeID], h.baseCfg, leader.NodeID, raftstore.Options{FS: fsutil.OSFS{}}); err != nil {
		t.Fatalf("post-shutdown store verify failed: %v", err)
	}
}

// TestP07CLISubprocessClientWorkflow validates `verityctl client <status|txn|transfer|read>` subprocess UX.
func TestP07CLISubprocessClientWorkflow(t *testing.T) {
	h := newRSMClusterHarness(t, false, 45, 220, 380)
	h.startAllServe()
	leader := h.waitReadyLeader("", 8*time.Second)

	// 1. verityctl client status --config ... --json
	out, stderr, code := runSubprocess(t, h.ctlBin, "client", "status", "--config", h.cfgPaths[h.nodeIDs[0]], "--json")
	if code != 0 || !strings.Contains(out, leader.NodeID) {
		t.Fatalf("client status failed code=%d out=%s err=%s", code, out, stderr)
	}

	// 2. verityctl client txn --file ... (seed accounts X=500, Y=100)
	txnPath := filepath.Join(t.TempDir(), "seed.json")
	seedJSON := map[string]any{
		"client_id": "00112233445566778899aabbccddeeff",
		"sequence":  "1",
		"mutations": []map[string]any{
			{"kind": "PUT", "key": "X", "value_b64": base64.StdEncoding.EncodeToString(model.EncodeInt64(500))},
			{"kind": "PUT", "key": "Y", "value_b64": base64.StdEncoding.EncodeToString(model.EncodeInt64(100))},
		},
	}
	jb, _ := json.Marshal(seedJSON)
	_ = os.WriteFile(txnPath, jb, 0o600)

	out, stderr, code = runSubprocess(t, h.ctlBin, "client", "txn", "--endpoint", leader.Endpoint, "--file", txnPath, "--structured", "--json")
	if code != 0 {
		t.Fatalf("client txn failed code=%d out=%s err=%s", code, out, stderr)
	}
	var seedResp map[string]any
	if err := json.Unmarshal([]byte(out), &seedResp); err != nil {
		t.Fatalf("decode txn json: %v (%s)", err, out)
	}

	// 3. verityctl client transfer -> OK (exit 0) and insufficient funds rejection -> exit 3!
	out, stderr, code = runSubprocess(t, h.ctlBin, "client", "transfer", "--endpoint", leader.Endpoint, "--client-id", "00112233445566778899aabbccddeeff", "--seq", "2", "--src", "X", "--dst", "Y", "--amount", "150", "--json")
	if code != 0 {
		t.Fatalf("client transfer OK failed code=%d out=%s err=%s", code, out, stderr)
	}
	out, stderr, code = runSubprocess(t, h.ctlBin, "client", "transfer", "--endpoint", leader.Endpoint, "--client-id", "00112233445566778899aabbccddeeff", "--seq", "3", "--src", "X", "--dst", "Y", "--amount", "9999", "--json")
	if code != 3 {
		t.Fatalf("expected exit 3 on deterministic business rejection, got %d out=%s err=%s", code, out, stderr)
	}

	// 4. verityctl client read --mode LOCAL --key X --key Y --json
	out, stderr, code = runSubprocess(t, h.ctlBin, "client", "read", "--endpoint", leader.Endpoint, "--mode", "LOCAL", "--key", "X", "--key", "Y", "--json")
	if code != 0 {
		t.Fatalf("client read LOCAL failed code=%d out=%s err=%s", code, out, stderr)
	}
	var rResp protocol.ReplicatedReadResponse
	if err := json.Unmarshal([]byte(out), &rResp); err != nil || len(rResp.Items) != 2 {
		t.Fatalf("invalid client read output: %v (%s)", err, out)
	}
	rawX, _ := base64.StdEncoding.DecodeString(*rResp.Items[0].ValueB64)
	vx, _ := model.DecodeInt64(rawX)
	if vx != 350 {
		t.Fatalf("expected X=350 via CLI read, got %d", vx)
	}
}

// P07-INT-10 — Compile-time import graph & layer boundary audit across Phase 07 deliverables.
func TestP07INT10BoundaryAndIsolationAudit(t *testing.T) {
	repoRoot := filepath.Join("..")

	checkPkg := func(relDir string, forbidden []string, checkTests bool) {
		absDir := filepath.Join(repoRoot, relDir)
		fset := token.NewFileSet()
		err := filepath.WalkDir(absDir, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.IsDir() || !strings.HasSuffix(d.Name(), ".go") {
				return nil
			}
			if !checkTests && strings.HasSuffix(d.Name(), "_test.go") {
				return nil
			}
			f, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
			if err != nil {
				return err
			}
			for _, imp := range f.Imports {
				impPath := strings.Trim(imp.Path.Value, `"`)
				for _, fbd := range forbidden {
					if impPath == fbd || strings.HasPrefix(impPath, fbd+"/") {
						return fmt.Errorf("%s imports forbidden package %q", path, impPath)
					}
				}
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	// Production server & daemon never touch LocalStore/local.wal or testkit/sim/testing.
	checkPkg("cmd/verityd", []string{"veritydb/internal/storage/journal", "veritydb/internal/testkit", "veritydb/internal/transport/sim", "testing"}, false)
	checkPkg("internal/server", []string{"veritydb/internal/storage/journal", "veritydb/internal/testkit", "veritydb/internal/transport/sim", "testing"}, false)
	// Enforce exact zero import of internal/storage (LocalStore) while permitting internal/storage/mvcc!
	for _, dir := range []string{"cmd/verityd", "internal/server", "internal/statemachine", "internal/transaction", "internal/storage/mvcc"} {
		abs := filepath.Join(repoRoot, dir)
		fset := token.NewFileSet()
		_ = filepath.WalkDir(abs, func(path string, d fs.DirEntry, _ error) error {
			if d == nil || d.IsDir() || !strings.HasSuffix(d.Name(), ".go") || strings.HasSuffix(d.Name(), "_test.go") {
				return nil
			}
			f, err := parser.ParseFile(fset, path, nil, parser.ImportsOnly)
			if err != nil {
				t.Fatal(err)
			}
			for _, imp := range f.Imports {
				if strings.Trim(imp.Path.Value, `"`) == "veritydb/internal/storage" {
					t.Fatalf("%s imports forbidden LocalStore package veritydb/internal/storage", path)
				}
			}
			return nil
		})
	}
	checkPkg("internal/statemachine", []string{"veritydb/internal/storage/journal", "veritydb/internal/fsutil", "veritydb/internal/raft", "veritydb/internal/raftstore", "veritydb/internal/testkit"}, false)
	checkPkg("internal/raft", []string{"veritydb/internal/statemachine", "veritydb/internal/transaction", "veritydb/internal/storage", "veritydb/internal/testkit"}, false)
	checkPkg("internal/testkit/rsmoracle", []string{"veritydb/internal/transaction", "veritydb/internal/storage", "veritydb/internal/statemachine", "veritydb/internal/raft"}, false)
}

func init() {
	_ = strconv.IntSize
	_ = mvcc.StatusPresent
	_ = raft.RoleLeader
}
