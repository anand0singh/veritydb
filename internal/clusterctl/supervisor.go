package clusterctl

import (
	"context"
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
	"sync"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/fsutil"
	"veritydb/internal/model"
	"veritydb/internal/raftstore"
	"veritydb/pkg/client"
	"veritydb/pkg/protocol"
)

// RunOptions configures the foreground veritycluster supervisor.
type RunOptions struct {
	VeritydBin    string // Optional explicit path (defaults to sibling of current executable).
	WaitReady     bool
	StartupWait   time.Duration // Default 30s.
	StopTimeout   time.Duration // Default 6s.
	ReadyCallback func(obs ControlResponse)
}

type childProc struct {
	cmd       *exec.Cmd
	stdin     io.WriteCloser
	logFile   *os.File
	done      chan struct{}
	exitErr   error
	exitCode  int
	hasCode   bool
	startedAt time.Time
	pid       int
}

type nodeSlot struct {
	member        MemberPlan
	processState  string // stopped | running | exited | failed
	launchCount   int
	lastExitError string
	lastExitCode  *int
	child         *childProc
}

type transcriptEvent struct {
	TimeUTC     string `json:"time_utc"`
	MonoMS      int64  `json:"mono_ms"`
	Incarnation string `json:"incarnation"`
	Member      string `json:"member"`
	Action      string `json:"action"`
	PID         int    `json:"pid,omitempty"`
	ExitCode    *int   `json:"exit_code,omitempty"`
	Detail      string `json:"detail,omitempty"`
}

// ResolveVeritydBinary resolves the daemon binary strictly next to the running
// executable unless an explicit path is supplied — never searching "." or PATH unexpectedly.
func ResolveVeritydBinary(explicit string) (string, error) {
	ext := ""
	if runtime.GOOS == "windows" {
		ext = ".exe"
	}
	cand := explicit
	if cand == "" {
		self, err := os.Executable()
		if err != nil {
			return "", model.WrapError(model.ErrIO, model.CategoryStorage, "verityd_bin", "failed locating current executable", err)
		}
		cand = filepath.Join(filepath.Dir(self), "verityd"+ext)
	}
	abs, err := filepath.Abs(cand)
	if err != nil {
		return "", err
	}
	info, err := os.Stat(abs)
	if err != nil || info.IsDir() {
		return "", model.FormatCodedError(model.ErrNotFound, model.CategoryStorage, "verityd_bin",
			"verityd executable not found at %q", abs)
	}
	out, err := exec.Command(abs, "version", "--json").Output()
	if err != nil {
		return "", model.WrapError(model.ErrInvalidConfig, model.CategoryCompatibility, "verityd_bin",
			"verityd version probe failed", err)
	}
	var ver map[string]string
	if err := json.Unmarshal(out, &ver); err != nil || ver["component"] != "verityd" {
		return "", model.NewError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "verityd_bin",
			"target binary is not a valid verityd executable")
	}
	if ver["phase"] != protocol.PhaseIdentifier {
		return "", model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "verityd_bin",
			"verityd phase %q != expected %q", ver["phase"], protocol.PhaseIdentifier)
	}
	return abs, nil
}

// Supervisor runs 3 independent verityd serve processes in the foreground using
// verified live *os.Process handles only (never signaling arbitrary PIDs from files).
type Supervisor struct {
	wsAbs       string
	plan        Plan
	cfg         config.ClusterConfig
	cfgPath     string
	veritydBin  string
	incarnation string
	monoStart   time.Time
	stopTimeout time.Duration

	mu          sync.Mutex
	slots       map[string]*nodeSlot
	order       [3]string
	transcriptF *os.File
	shuttingCh  chan struct{}
	downOnce    sync.Once
	sdkClient   *client.Client
}

// Run validates an already-initialized workspace, acquires workspace.lock, starts all
// 3 verityd serve children, exposes the local IPC control socket, optionally waits for
// passive local readiness + real LINEARIZABLE GetMany functional readiness, and runs until
// ctx cancels or IPC "down" arrives. Never deletes data or resets storage.
func Run(ctx context.Context, workspaceDir string, opts RunOptions) error {
	wsAbs, err := fsutil.CleanValidateDir(workspaceDir)
	if err != nil {
		return err
	}
	fsys := fsutil.OSFS{}
	lockPath := filepath.Join(wsAbs, LockFileName)
	if _, err := os.Lstat(lockPath); err != nil {
		return model.WrapError(model.ErrNotFound, model.CategoryStorage, "workspace.lock",
			"workspace not initialized (run `veritycluster init` first)", err)
	}
	lockHandle, err := fsys.AcquireLock(lockPath, false)
	if err != nil {
		return err
	}
	defer func() { _ = lockHandle.Close() }()

	p, cfg, err := LoadPlan(wsAbs)
	if err != nil {
		return err
	}
	st, err := loadWorkspaceState(wsAbs)
	if err != nil {
		return model.WrapError(model.ErrNotFound, model.CategoryStorage, StateFileName,
			"workspace state missing or unreadable; run `veritycluster init --resume`", err)
	}
	if st.Phase != "ready" || st.ClusterID != p.ClusterID || st.PlanDigest != p.PlanDigest {
		return model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "workspace",
			"workspace initialization is incomplete or mismatched; run `veritycluster init --resume`")
	}

	// Read-only verify all 3 member stores before spawning anything (never initializes/resets!).
	for _, m := range cfg.Members {
		if _, verr := raftstore.Verify(m.DataDir, cfg, m.NodeID, raftstore.Options{}); verr != nil {
			return model.WrapError(model.ErrCorruption, model.CategoryCorruption, m.NodeID,
				"member directory failed validation before launch; refusing start without modifying data", verr)
		}
	}

	vbin, err := ResolveVeritydBinary(opts.VeritydBin)
	if err != nil {
		return err
	}
	cfgPath := filepath.Join(wsAbs, ClusterConfigName)
	pubCfg, err := client.LoadClusterConfig(cfgPath)
	if err != nil {
		return err
	}
	sdkCl, err := client.NewClient(client.Options{
		Cluster:        pubCfg,
		AttemptTimeout: 750 * time.Millisecond,
		TotalTimeout:   5 * time.Second,
	})
	if err != nil {
		return err
	}
	defer func() { _ = sdkCl.Close() }()

	if _, err := fsys.EnsureDir(filepath.Join(wsAbs, LogsDirName), 0o700); err != nil {
		return err
	}
	tf, err := os.OpenFile(filepath.Join(wsAbs, LogsDirName, "lifecycle.jsonl"), os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return model.WrapError(model.ErrIO, model.CategoryStorage, "lifecycle.jsonl", "failed opening lifecycle transcript", err)
	}
	defer func() { _ = tf.Close() }()

	inc, err := randomHexToken(8)
	if err != nil {
		return err
	}
	stopTO := opts.StopTimeout
	if stopTO <= 0 {
		stopTO = 6 * time.Second
	}
	startupWait := opts.StartupWait
	if startupWait <= 0 {
		startupWait = 30 * time.Second
	}

	sup := &Supervisor{
		wsAbs:       wsAbs,
		plan:        p,
		cfg:         cfg,
		cfgPath:     cfgPath,
		veritydBin:  vbin,
		incarnation: inc,
		monoStart:   time.Now(),
		stopTimeout: stopTO,
		slots:       make(map[string]*nodeSlot, 3),
		transcriptF: tf,
		shuttingCh:  make(chan struct{}),
		sdkClient:   sdkCl,
	}
	for i, m := range p.Members {
		sup.order[i] = m.NodeID
		sup.slots[m.NodeID] = &nodeSlot{member: m, processState: "stopped"}
	}

	// Start all 3 children; on partial launch failure, stop ONLY children started by us and return error.
	for _, nid := range sup.order {
		if serr := sup.startNode(nid); serr != nil {
			sup.stopAllGraceful()
			return serr
		}
	}

	// Listen on authenticated local control IPC.
	ln, tok, cleanupIPC, err := listenControl(wsAbs, p.ClusterID, inc)
	if err != nil {
		sup.stopAllGraceful()
		return err
	}
	defer cleanupIPC()

	var ipcWG sync.WaitGroup
	ipcWG.Add(1)
	go func() {
		defer ipcWG.Done()
		for {
			conn, aerr := ln.Accept()
			if aerr != nil {
				return
			}
			ipcWG.Add(1)
			go func(c net.Conn) {
				defer ipcWG.Done()
				handleIPCConn(c, tok, sup.handleControl)
			}(conn)
		}
	}()

	if opts.WaitReady {
		if rerr := sup.waitFunctionalReady(ctx, startupWait); rerr != nil {
			sup.stopAllGraceful()
			_ = ln.Close()
			ipcWG.Wait()
			return rerr
		}
	}
	if opts.ReadyCallback != nil {
		opts.ReadyCallback(sup.statusResponse(ctx))
	}

	select {
	case <-ctx.Done():
	case <-sup.shuttingCh:
	}

	sup.stopAllGraceful()
	_ = ln.Close()
	ipcWG.Wait()
	return nil
}

func (s *Supervisor) logEvent(member, action string, pid int, code *int, detail string) {
	ev := transcriptEvent{
		TimeUTC:     time.Now().UTC().Format(time.RFC3339Nano),
		MonoMS:      time.Since(s.monoStart).Milliseconds(),
		Incarnation: s.incarnation,
		Member:      member,
		Action:      action,
		PID:         pid,
		ExitCode:    code,
		Detail:      detail,
	}
	raw, _ := json.Marshal(ev)
	raw = append(raw, '\n')
	_, _ = s.transcriptF.Write(raw)
}

func openBoundedNodeLog(path string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, err
	}
	if info, err := os.Stat(path); err == nil && info.Size() >= MaxNodeLogBytes {
		_ = os.Rename(path, path+".1")
	}
	return os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
}

func (s *Supervisor) startNode(nodeID string) error {
	s.mu.Lock()
	slot, ok := s.slots[nodeID]
	if !ok {
		s.mu.Unlock()
		return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "node_id", "unknown member %q", nodeID)
	}
	if slot.child != nil {
		s.mu.Unlock()
		return model.FormatCodedError(model.ErrAlreadyExists, model.CategoryStorage, nodeID, "member %q is already running", nodeID)
	}
	logF, err := openBoundedNodeLog(slot.member.LogPath)
	if err != nil {
		s.mu.Unlock()
		return model.WrapError(model.ErrIO, model.CategoryStorage, nodeID, "failed opening bounded node log", err)
	}

	args := []string{
		"serve",
		"--config", s.cfgPath,
		"--node", nodeID,
		"--data-dir", slot.member.DataDir,
		"--stop-on-stdin-eof",
		"--json",
	}
	cmd := exec.Command(s.veritydBin, args...)
	cmd.Stdout = logF
	cmd.Stderr = logF
	stdin, err := cmd.StdinPipe()
	if err != nil {
		_ = logF.Close()
		s.mu.Unlock()
		return err
	}
	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = logF.Close()
		slot.processState = "failed"
		slot.lastExitError = err.Error()
		s.logEvent(nodeID, "start_failed", 0, nil, err.Error())
		s.mu.Unlock()
		return model.WrapError(model.ErrIO, model.CategoryStorage, nodeID, "failed launching verityd child", err)
	}

	cp := &childProc{
		cmd:       cmd,
		stdin:     stdin,
		logFile:   logF,
		done:      make(chan struct{}),
		startedAt: time.Now(),
		pid:       cmd.Process.Pid,
	}
	slot.child = cp
	slot.processState = "running"
	slot.launchCount++
	slot.lastExitError = ""
	slot.lastExitCode = nil
	s.logEvent(nodeID, "started", cp.pid, nil, slot.member.ClientAddr)
	s.mu.Unlock()

	go func() {
		werr := cmd.Wait()
		_ = logF.Close()
		cp.exitErr = werr
		if cmd.ProcessState != nil {
			cp.exitCode = cmd.ProcessState.ExitCode()
			cp.hasCode = true
		}
		s.mu.Lock()
		if slot.child == cp {
			slot.child = nil
			if werr != nil {
				slot.processState = "exited"
				slot.lastExitError = werr.Error()
			} else if slot.processState == "running" {
				slot.processState = "stopped"
			}
			var codePtr *int
			if cp.hasCode {
				c := cp.exitCode
				codePtr = &c
				slot.lastExitCode = codePtr
			}
			s.logEvent(nodeID, "exited", cp.pid, codePtr, slot.lastExitError)
		}
		s.mu.Unlock()
		close(cp.done)
	}()

	// Brief startup sanity poll so immediate bind/corrupt errors surface promptly.
	select {
	case <-cp.done:
		return model.FormatCodedError(model.ErrStorageFailure, model.CategoryStorage, nodeID,
			"member %q exited immediately on startup (exit=%d err=%v; inspect %s)", nodeID, cp.exitCode, cp.exitErr, slot.member.LogPath)
	case <-time.After(150 * time.Millisecond):
		return nil
	}
}

func (s *Supervisor) stopNode(nodeID string, abrupt bool) error {
	s.mu.Lock()
	slot, ok := s.slots[nodeID]
	if !ok {
		s.mu.Unlock()
		return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "node_id", "unknown member %q", nodeID)
	}
	cp := slot.child
	if cp == nil {
		s.mu.Unlock()
		return nil
	}
	action := "stop_graceful"
	if abrupt {
		action = "kill_abrupt"
	}
	s.logEvent(nodeID, action+"_req", cp.pid, nil, "")
	s.mu.Unlock()

	if abrupt {
		if err := cp.cmd.Process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
			return err
		}
		_ = cp.stdin.Close()
		<-cp.done
		return nil
	}

	_ = cp.stdin.Close()
	select {
	case <-cp.done:
		return nil
	case <-time.After(s.stopTimeout):
		return model.FormatCodedError(model.ErrCanceled, model.CategoryCanceled, nodeID,
			"graceful stop exceeded %s timeout (child pid=%d still running)", s.stopTimeout, cp.pid)
	}
}

func (s *Supervisor) stopAllGraceful() {
	var wg sync.WaitGroup
	for _, nid := range s.order {
		nid := nid
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := s.stopNode(nid, false); err != nil {
				_ = s.stopNode(nid, true)
			}
		}()
	}
	wg.Wait()
}

func (s *Supervisor) waitFunctionalReady(ctx context.Context, timeout time.Duration) error {
	dl := time.Now().Add(timeout)
	healthCl := &http.Client{
		Transport: &http.Transport{Proxy: nil, DisableKeepAlives: true, ResponseHeaderTimeout: 500 * time.Millisecond},
		Timeout:   600 * time.Millisecond,
	}
	defer healthCl.CloseIdleConnections()

	// Phase 1: Wait until all 3 owned children answer passive /health/ready 200 OK.
	for time.Now().Before(dl) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		allLocal := true
		var lastErr string
		for _, nid := range s.order {
			s.mu.Lock()
			slot := s.slots[nid]
			alive := slot.child != nil
			exitMsg := slot.lastExitError
			addr := slot.member.ClientAddr
			s.mu.Unlock()
			if !alive {
				return model.FormatCodedError(model.ErrStorageFailure, model.CategoryStorage, nid,
					"member %q exited before local readiness (%s)", nid, exitMsg)
			}
			req, _ := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+addr+"/health/ready", nil)
			resp, err := healthCl.Do(req)
			if err != nil {
				allLocal = false
				lastErr = fmt.Sprintf("%s: %v", nid, err)
				continue
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				allLocal = false
				lastErr = fmt.Sprintf("%s: /health/ready HTTP %d", nid, resp.StatusCode)
			}
		}
		if allLocal {
			break
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
		if !time.Now().Before(dl) {
			return model.FormatCodedError(model.ErrVersionUnavailable, model.CategoryLeadership, "startup",
				"timed out waiting for local readiness across 3 members: %s", lastErr)
		}
	}

	// Phase 2: Functional cluster readiness via ONE real LINEARIZABLE GetMany barrier probe.
	// Creates zero user mutations and consumes zero client session sequences.
	for time.Now().Before(dl) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		rem := time.Until(dl)
		if rem > 2*time.Second {
			rem = 2 * time.Second
		}
		pctx, cancel := context.WithTimeout(ctx, rem)
		_, err := s.sdkClient.GetMany(pctx, [][]byte{[]byte("__veritycluster_readiness__")}, client.ReadOptions{
			Mode:    client.ModeLinearizable,
			Timeout: rem,
		})
		cancel()
		if err == nil {
			s.logEvent("cluster", "functional_ready", 0, nil, "linearizable barrier probe succeeded")
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
	return model.NewError(model.ErrNoQuorum, model.CategoryLeadership, "startup",
		"timed out waiting for functional LINEARIZABLE readiness probe")
}

func (s *Supervisor) statusResponse(ctx context.Context) ControlResponse {
	obs := s.sdkClient.StatusAll(ctx)
	byNode := make(map[string]client.NodeStatus, len(obs.Nodes))
	for _, n := range obs.Nodes {
		byNode[n.NodeID] = n
	}

	resp := ControlResponse{
		OK:          true,
		ClusterID:   s.plan.ClusterID,
		Incarnation: s.incarnation,
		LeaderNode:  obs.LeaderNodeID,
		LeaderTerm:  obs.LeaderTerm,
		Ambiguous:   obs.Ambiguous,
		Nodes:       make([]NodeRuntimeView, 0, 3),
	}
	s.mu.Lock()
	for _, nid := range s.order {
		slot := s.slots[nid]
		v := NodeRuntimeView{
			NodeID:        nid,
			ProcessState:  slot.processState,
			LaunchCount:   slot.launchCount,
			ClientAddr:    slot.member.ClientAddr,
			PeerAddr:      slot.member.PeerAddr,
			LogPath:       slot.member.LogPath,
			LastExitError: slot.lastExitError,
			LastExitCode:  slot.lastExitCode,
		}
		if slot.child != nil {
			v.PID = slot.child.pid
		}
		if ns, ok := byNode[nid]; ok {
			v.Reachable = ns.Reachable
			v.Role = ns.Role
			v.Term = ns.CurrentTerm
			v.BaseIndex = ns.BaseIndex
			v.CommitIndex = ns.CommitIndex
			v.AppliedIndex = ns.PublishedAppliedIndex
			v.LocalReadReady = ns.LocalReadReady
			v.AdmissionReady = ns.LeaderAdmissionReady
			v.StatusProbeErr = ns.Error
			v.ClusterID = ns.ClusterID
			v.ReportedNodeID = ns.NodeID
			if nid == obs.LeaderNodeID {
				resp.LeaderAddr = ns.Endpoint
			}
		}
		resp.Nodes = append(resp.Nodes, v)
	}
	s.mu.Unlock()
	return resp
}

func (s *Supervisor) handleControl(req ControlRequest) ControlResponse {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	switch req.Action {
	case "status":
		return s.statusResponse(ctx)
	case "leader":
		st := s.statusResponse(ctx)
		if st.LeaderNode == "" {
			st.OK = false
			st.ErrorCode = string(model.ErrNotLeader)
			st.Error = "no leader observed"
		}
		return st
	case "stop-node":
		if err := s.stopNode(req.NodeID, false); err != nil {
			return ControlResponse{OK: false, ErrorCode: codeOf(err), Error: err.Error()}
		}
		return s.statusResponse(ctx)
	case "kill-node":
		if err := s.stopNode(req.NodeID, true); err != nil {
			return ControlResponse{OK: false, ErrorCode: codeOf(err), Error: err.Error()}
		}
		return s.statusResponse(ctx)
	case "start-node":
		if err := s.startNode(req.NodeID); err != nil {
			return ControlResponse{OK: false, ErrorCode: codeOf(err), Error: err.Error()}
		}
		return s.statusResponse(ctx)
	case "restart-node":
		if err := s.stopNode(req.NodeID, false); err != nil {
			return ControlResponse{OK: false, ErrorCode: codeOf(err), Error: err.Error()}
		}
		if err := s.startNode(req.NodeID); err != nil {
			return ControlResponse{OK: false, ErrorCode: codeOf(err), Error: err.Error()}
		}
		return s.statusResponse(ctx)
	case "down":
		s.downOnce.Do(func() { close(s.shuttingCh) })
		return ControlResponse{OK: true, ClusterID: s.plan.ClusterID, Incarnation: s.incarnation}
	default:
		return ControlResponse{OK: false, ErrorCode: string(model.ErrInvalidCommand), Error: "unknown control action"}
	}
}

func codeOf(err error) string {
	if c, ok := model.ErrorCodeOf(err); ok {
		return string(c)
	}
	return "ERR_OPERATIONAL"
}
