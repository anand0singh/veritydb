package tests

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"sync"
	"testing"
	"time"

	"veritydb/internal/clientsession"
	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/rsmclient"
	"veritydb/internal/session"
	"veritydb/pkg/protocol"
)

func runVerityctlJSON(t testing.TB, ctlBin string, args ...string) (map[string]any, int, string) {
	t.Helper()
	cmd := exec.Command(ctlBin, append(args, "--json")...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	code := 0
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			code = ee.ExitCode()
		} else {
			t.Fatalf("exec verityctl %v failed: %v", args, err)
		}
	}
	var obj map[string]any
	if stdout.Len() > 0 {
		_ = json.Unmarshal(stdout.Bytes(), &obj)
	}
	return obj, code, stderr.String()
}

func readPairInt64(t testing.TB, cl *rsmclient.Client, endpoint string, exactVer *uint64) (a, b int64, verA, verB, snap uint64) {
	t.Helper()
	mode := protocol.ReadModeLOCAL
	if exactVer != nil {
		mode = protocol.ReadModeHISTORICAL
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	resp, status, err := cl.ReadOnce(ctx, endpoint, mode, exactVer, [][]byte{[]byte("account/A"), []byte("account/B")})
	if err != nil || status != http.StatusOK || len(resp.Items) != 2 {
		t.Fatalf("ReadOnce(%s) failed: status=%d err=%v", mode, status, err)
	}
	dec := func(it protocol.ReplicatedReadItemDTO) (int64, uint64) {
		if !it.Found || it.ValueB64 == nil {
			t.Fatalf("account key missing: %+v", it)
		}
		raw, derr := base64.StdEncoding.DecodeString(*it.ValueB64)
		if derr != nil {
			t.Fatal(derr)
		}
		v, derr := model.DecodeInt64(raw)
		if derr != nil {
			t.Fatal(derr)
		}
		return v, uint64(it.MutationIndex)
	}
	ai, va := dec(resp.Items[0])
	bi, vb := dec(resp.Items[1])
	return ai, bi, va, vb, uint64(resp.SnapshotVersion)
}

func waitForBoundary(t testing.TB, cl *rsmclient.Client, ep string, target uint64, timeout time.Duration) {
	t.Helper()
	dl := time.Now().Add(timeout)
	for time.Now().Before(dl) {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		st, err := cl.Status(ctx, ep)
		cancel()
		if err == nil && st.Live && st.Healthy && st.LocalReadReady && st.PublishedAppliedIndex >= target {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("endpoint %s did not reach PublishedAppliedIndex >= %d within %s", ep, target, timeout)
}

func loadHarnessCfg(t testing.TB, h *rsmClusterHarness) config.ClusterConfig {
	t.Helper()
	cfg, err := config.LoadFile(h.cfgPaths[h.nodeIDs[0]])
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

// TestP08INT01AckedTransferKillLeaderRetrySuccessor executes Section 8.1 verbatim over
// three real verityd serve subprocesses and durable verityctl client sessions.
func TestP08INT01AckedTransferKillLeaderRetrySuccessor(t *testing.T) {
	h := newRSMClusterHarness(t, false, 45, 200, 360)
	h.startAllServe()
	leader := h.waitReadyLeader("", 8*time.Second)
	leaderID := leader.NodeID
	cfgPath := h.cfgPaths[leaderID]

	// 1. Initialize A=1000, B=300 using a dedicated initializer client I/1.
	cidInit := model.ClientID{0x08, 0x01, 0x00, 0x01}
	initCmd := model.UserCommand{
		ClientID:  cidInit,
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("account/A"), model.EncodeInt64(1000)), model.NewPutMutation([]byte("account/B"), model.EncodeInt64(300))},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	initOut := h.cl.SubmitTxnOnce(ctx, leader.Endpoint, initCmd, "p08-init")
	cancel()
	if initOut.Classification != protocol.TxnTerminal || initOut.Decision != session.DecisionAcceptedNew || initOut.Result.Code != model.ResultOK {
		t.Fatalf("init failed: %+v", initOut)
	}
	vInit := uint64(initOut.Result.OutcomeVersion)
	a0, b0, _, _, _ := readPairInt64(t, h.cl, leader.Endpoint, &vInit)
	if a0 != 1000 || b0 != 300 {
		t.Fatalf("expected initial 1000/300, got %d/%d", a0, b0)
	}

	// 2. Durable client session C/1 transfers 125 from A -> B via real verityctl subprocess.
	sessDir := filepath.Join(h.root, "client-C")
	initObj, code, errS := runVerityctlJSON(t, h.ctlBin, "session", "init", "--dir", sessDir, "--config", cfgPath)
	if code != 0 {
		t.Fatalf("session init failed code=%d stderr=%s", code, errS)
	}
	cidC, err := model.ParseClientID(initObj["client_id"].(string))
	if err != nil {
		t.Fatal(err)
	}

	beginObj, code, errS := runVerityctlJSON(t, h.ctlBin, "session", "begin", "--dir", sessDir, "--config", cfgPath,
		"--src", "account/A", "--dst", "account/B", "--amount", "125", "--resume")
	if code != 0 || beginObj["decision"] != session.DecisionAcceptedNew || beginObj["state"] != "RESULT_READY" {
		t.Fatalf("session begin+resume failed code=%d obj=%+v stderr=%s", code, beginObj, errS)
	}
	tRespOrig := time.Now()
	origVerStr := beginObj["original_version"].(string)
	origVer, err := strconv.ParseUint(origVerStr, 10, 64)
	if err != nil || origVer == 0 {
		t.Fatalf("invalid original_version %q", origVerStr)
	}
	origResB64 := beginObj["canonical_result_b64"].(string)
	origResBytes, err := base64.StdEncoding.DecodeString(origResB64)
	if err != nil || len(origResBytes) != session.AcceptedResultSize {
		t.Fatalf("invalid canonical_result_b64: len=%d err=%v", len(origResBytes), err)
	}

	// Verify local session.bin saved exact RESULT_READY without contacting server again.
	resObj, code, errS := runVerityctlJSON(t, h.ctlBin, "session", "result", "--dir", sessDir, "--config", cfgPath)
	if code != 0 || resObj["canonical_result_b64"] != origResB64 || resObj["original_version"] != origVerStr {
		t.Fatalf("session result mismatch: code=%d obj=%+v stderr=%s", code, resObj, errS)
	}

	// Kill exact serving leader immediately after verified durable receipt.
	servingLeader := h.waitReadyLeader("", 3*time.Second).NodeID
	tKillReq := time.Now()
	exitTS, _ := h.serveProcs[servingLeader].killAndWait()
	t.Logf("P08-INT-01: killed serving leader %s at T=%d (kill_req->exit=%.2fms)", servingLeader, origVer, exitTS.Sub(tKillReq).Seconds()*1000)

	// 3. Wait for successor among remaining two nodes and issue REAL RPC retry of exact C/1 bytes!
	succ := h.waitReadyLeader(servingLeader, 10*time.Second)
	tSuccReady := time.Now()
	exactC1, err := model.NewTransferCommand(cidC, 1, []byte("account/A"), []byte("account/B"), 125, h.baseCfg.Limits)
	if err != nil {
		t.Fatal(err)
	}
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	replayOut := h.cl.SubmitTxnOnce(ctx2, succ.Endpoint, exactC1, "p08-real-retry")
	cancel2()
	tDupVerified := time.Now()
	if replayOut.Classification != protocol.TxnTerminal ||
		replayOut.Decision != session.DecisionAcceptedReplay ||
		uint64(replayOut.Result.OutcomeVersion) != origVer ||
		uint64(replayOut.Result.CarryingEntryIndex) <= origVer ||
		!bytes.Equal(replayOut.CanonicalResult, origResBytes) ||
		replayOut.NodeID != succ.NodeID {
		t.Fatalf("real RPC retry failed: %+v (want ACCEPTED_REPLAY orig=%d carry>%d node=%s)", replayOut, origVer, origVer, succ.NodeID)
	}
	carryIdx := uint64(replayOut.Result.CarryingEntryIndex)

	// 4. Verify exact historical snapshot at T (875/425 both mutated at T), pre-transfer snapshot (1000/300),
	//    and common survivor boundary R >= carryIdx (still 875/425 with mutation versions still T, sum 1300!).
	aT, bT, vaT, vbT, _ := readPairInt64(t, h.cl, succ.Endpoint, &origVer)
	if aT != 875 || bT != 425 || vaT != origVer || vbT != origVer || aT+bT != 1300 {
		t.Fatalf("snapshot at T=%d wrong: A=%d(v=%d) B=%d(v=%d)", origVer, aT, vaT, bT, vbT)
	}
	aPre, bPre, _, _, _ := readPairInt64(t, h.cl, succ.Endpoint, &vInit)
	if aPre != 1000 || bPre != 300 {
		t.Fatalf("pre-transfer snapshot modified: %d/%d", aPre, bPre)
	}
	for _, id := range h.nodeIDs {
		if id == servingLeader {
			continue
		}
		waitForBoundary(t, h.cl, h.clientURLs[id], carryIdx, 5*time.Second)
		aR, bR, vaR, vbR, _ := readPairInt64(t, h.cl, h.clientURLs[id], &carryIdx)
		if aR != 875 || bR != 425 || vaR != origVer || vbR != origVer {
			t.Fatalf("survivor %s at R=%d shows duplicate mutation: A=%d(v=%d) B=%d(v=%d)", id, carryIdx, aR, vaR, bR, vbR)
		}
	}

	// 5. Explicit ack-result, then fresh 25 back-transfer (B -> A = 900/400)!
	ackObj, code, errS := runVerityctlJSON(t, h.ctlBin, "session", "ack-result", "--dir", sessDir, "--config", cfgPath,
		"--seq", "1", "--result-sha256", resObj["result_sha256"].(string))
	if code != 0 || ackObj["state"] != "IDLE" || ackObj["next_sequence"] != float64(2) {
		t.Fatalf("ack-result failed: code=%d obj=%+v stderr=%s", code, ackObj, errS)
	}
	freshObj, code, errS := runVerityctlJSON(t, h.ctlBin, "session", "begin", "--dir", sessDir, "--config", cfgPath,
		"--src", "account/B", "--dst", "account/A", "--amount", "25", "--resume")
	tFreshVerified := time.Now()
	if code != 0 || freshObj["decision"] != session.DecisionAcceptedNew {
		t.Fatalf("fresh back-transfer failed: code=%d obj=%+v stderr=%s", code, freshObj, errS)
	}
	vFresh, _ := strconv.ParseUint(freshObj["original_version"].(string), 10, 64)
	aF, bF, vaF, vbF, _ := readPairInt64(t, h.cl, succ.Endpoint, &vFresh)
	if aF != 900 || bF != 400 || vaF != vFresh || vbF != vFresh || aF+bF != 1300 {
		t.Fatalf("fresh back-transfer wrong: A=%d(v=%d) B=%d(v=%d)", aF, vaF, bF, vbF)
	}

	// 6. Restart killed leader, verify catch-up to >= vFresh, and repeat OLD C/1 retry once more!
	h.startServeNode(servingLeader)
	waitForBoundary(t, h.cl, h.clientURLs[servingLeader], vFresh, 8*time.Second)
	aRec, bRec, _, _, _ := readPairInt64(t, h.cl, h.clientURLs[servingLeader], &vFresh)
	if aRec != 900 || bRec != 400 {
		t.Fatalf("restarted %s diverged: %d/%d", servingLeader, aRec, bRec)
	}
	ctx3, cancel3 := context.WithTimeout(context.Background(), 5*time.Second)
	oldReplay := h.cl.SubmitTxnOnce(ctx3, succ.Endpoint, exactC1, "p08-old-c1-after-c2")
	cancel3()
	if oldReplay.Classification != protocol.TxnTerminal ||
		oldReplay.Decision != session.DecisionAcceptedReplay ||
		uint64(oldReplay.Result.OutcomeVersion) != origVer ||
		!bytes.Equal(oldReplay.CanonicalResult, origResBytes) {
		t.Fatalf("old C/1 retry after C/2 failed: %+v", oldReplay)
	}

	ev := map[string]any{
		"test":                        "P08-INT-01",
		"killed_leader":               servingLeader,
		"successor_leader":            succ.NodeID,
		"original_version_T":          origVer,
		"duplicate_carrying_index":    carryIdx,
		"fresh_version":               vFresh,
		"kill_to_succ_ready_ms":       tSuccReady.Sub(tKillReq).Seconds() * 1000,
		"kill_to_duplicate_verify_ms": tDupVerified.Sub(tKillReq).Seconds() * 1000,
		"kill_to_fresh_verify_ms":     tFreshVerified.Sub(tKillReq).Seconds() * 1000,
		"exit_to_duplicate_verify_ms": tDupVerified.Sub(exitTS).Seconds() * 1000,
		"resp_to_kill_req_ms":         tKillReq.Sub(tRespOrig).Seconds() * 1000,
		"note":                        "kill_to_fresh_verify_ms includes intervening historical read verification latency",
	}
	if dir := os.Getenv("VERITYDB_PHASE08_ARTIFACT_DIR"); dir != "" {
		b, _ := json.MarshalIndent(ev, "", "  ")
		_ = os.WriteFile(filepath.Join(dir, "p08_int_01_failover.json"), b, 0o644)
	}
	t.Logf("P08-INT-01 PASS: %+v", ev)
}

// TestP08INT02RecoveryAvailabilityTrials records 10 real-process leader-kill to immediate
// fresh-write recovery trials (no intervening verification delay).
func TestP08INT02RecoveryAvailabilityTrials(t *testing.T) {
	const trials = 10
	type trialRecord struct {
		Trial           int     `json:"trial"`
		KilledLeader    string  `json:"killed_leader"`
		SuccessorLeader string  `json:"successor_leader"`
		OK              bool    `json:"ok"`
		KillToFreshOKMS float64 `json:"kill_to_fresh_ok_ms"`
		ExitToFreshOKMS float64 `json:"exit_to_fresh_ok_ms"`
		Attempts        int     `json:"attempts"`
		Error           string  `json:"error,omitempty"`
	}
	records := make([]trialRecord, 0, trials)
	var freshDurs []float64

	for i := 0; i < trials; i++ {
		h := newRSMClusterHarness(t, false, 45, 200, 360)
		h.startAllServe()
		leader := h.waitReadyLeader("", 8*time.Second)
		leaderID := leader.NodeID

		cid := model.ClientID{0x08, 0x02, byte(i + 1)}
		cmd := model.UserCommand{
			ClientID:  cid,
			Sequence:  1,
			Mutations: []model.Mutation{model.NewPutMutation([]byte("probe"), model.EncodeInt64(int64(i+1)))},
		}
		canon, _ := model.EncodeUserCommand(cmd, h.baseCfg.Limits)

		tKill := time.Now()
		exitTS, _ := h.serveProcs[leaderID].killAndWait()

		var survivors []string
		for _, id := range h.nodeIDs {
			if id != leaderID {
				survivors = append(survivors, id)
			}
		}
		rec := trialRecord{Trial: i + 1, KilledLeader: leaderID}
		dl := tKill.Add(8 * time.Second)
		attempts := 0
		for time.Now().Before(dl) {
			attempts++
			for _, sid := range survivors {
				ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				out := h.cl.SubmitCanonicalBytesOnce(ctx, h.clientURLs[sid], cmd, canon, fmt.Sprintf("t%d-a%d", i+1, attempts), false)
				cancel()
				if out.Classification == protocol.TxnTerminal && out.Decision == session.DecisionAcceptedNew && out.Result.Code == model.ResultOK {
					doneTS := time.Now()
					rec.OK = true
					rec.SuccessorLeader = sid
					rec.Attempts = attempts
					rec.KillToFreshOKMS = doneTS.Sub(tKill).Seconds() * 1000
					rec.ExitToFreshOKMS = doneTS.Sub(exitTS).Seconds() * 1000
					freshDurs = append(freshDurs, rec.KillToFreshOKMS)
					goto trialDone
				}
			}
			time.Sleep(30 * time.Millisecond)
		}
		rec.Attempts = attempts
		rec.Error = "timed out waiting for fresh write after kill"
	trialDone:
		records = append(records, rec)
		if !rec.OK {
			t.Errorf("trial %d failed: %+v", rec.Trial, rec)
		}
	}

	sort.Float64s(freshDurs)
	summary := map[string]any{
		"trials":       records,
		"sample_count": len(records),
		"passed":       len(freshDurs),
	}
	if len(freshDurs) > 0 {
		summary["kill_to_fresh_min_ms"] = freshDurs[0]
		summary["kill_to_fresh_median_ms"] = freshDurs[len(freshDurs)/2]
		summary["kill_to_fresh_max_ms"] = freshDurs[len(freshDurs)-1]
	}
	if dir := os.Getenv("VERITYDB_PHASE08_ARTIFACT_DIR"); dir != "" {
		b, _ := json.MarshalIndent(summary, "", "  ")
		_ = os.WriteFile(filepath.Join(dir, "p08_int_02_recovery_trials.json"), b, 0o644)
	}
	if len(freshDurs) > 0 {
		t.Logf("P08-INT-02: %d/%d trials passed, kill_to_fresh_ms min=%.2f med=%.2f max=%.2f",
			len(freshDurs), trials, freshDurs[0], freshDurs[len(freshDurs)/2], freshDurs[len(freshDurs)-1])
	}
}

// TestP08INT03And04ResponseLossClientCrashAndRejectedReplay exercises:
//   - P08-INT-03: real HTTP response gate drops response AFTER server committed & applied;
//     client stays PENDING, reopens fresh process handle, resumes exact bytes -> ACCEPTED_REPLAY!
//   - P08-INT-04: business rejection response lost -> another client raises funds -> resumed
//     session still returns original ASSERTION_FAILED VDBRES01 bytes & original version!
func TestP08INT03And04ResponseLossClientCrashAndRejectedReplay(t *testing.T) {
	h := newRSMClusterHarness(t, false, 45, 200, 360)
	h.startAllServe()
	leader := h.waitReadyLeader("", 8*time.Second)
	leaderEP := leader.Endpoint
	cfgPath := h.cfgPaths[leader.NodeID]
	cfg := loadHarnessCfg(t, h)

	// Seed A=100, B=50.
	cidSeed := model.ClientID{0x08, 0x03, 0x01}
	seedCmd := model.UserCommand{
		ClientID:  cidSeed,
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("account/A"), model.EncodeInt64(100)), model.NewPutMutation([]byte("account/B"), model.EncodeInt64(50))},
	}
	ctx0, c0 := context.WithTimeout(context.Background(), 5*time.Second)
	seedOut := h.cl.SubmitTxnOnce(ctx0, leaderEP, seedCmd, "seed")
	c0()
	if seedOut.Classification != protocol.TxnTerminal || seedOut.Result.Code != model.ResultOK {
		t.Fatalf("seed failed: %+v", seedOut)
	}

	var (
		mu          sync.Mutex
		dropNext    = true
		captured    protocol.ReplicatedTxnResponse
		capturedCh  = make(chan struct{}, 2)
		httpForward = &http.Client{Timeout: 5 * time.Second}
	)
	gate := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		req, _ := http.NewRequestWithContext(r.Context(), r.Method, leaderEP+r.URL.RequestURI(), bytes.NewReader(body))
		req.Header.Set("Content-Type", r.Header.Get("Content-Type"))
		resp, err := httpForward.Do(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer func() { _ = resp.Body.Close() }()
		rBytes, _ := io.ReadAll(resp.Body)

		mu.Lock()
		shouldDrop := dropNext && r.Method == http.MethodPost && r.URL.Path == "/v1/transactions" && resp.StatusCode == http.StatusOK
		if shouldDrop {
			dropNext = false
			_ = json.Unmarshal(rBytes, &captured)
			capturedCh <- struct{}{}
		}
		mu.Unlock()
		if shouldDrop {
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, herr := hj.Hijack(); herr == nil {
					_ = conn.Close()
					return
				}
			}
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(resp.StatusCode)
		_, _ = w.Write(rBytes)
	}))
	defer gate.Close()

	// P08-INT-03: Client persists PENDING, sends through response gate -> response dropped after commit!
	sessDir := filepath.Join(h.root, "sess-drop")
	st, err := clientsession.Init(sessDir, cfg, clientsession.Options{})
	if err != nil {
		t.Fatal(err)
	}
	xfer, _ := model.NewTransferCommand(st.ClientID(), 1, []byte("account/A"), []byte("account/B"), 40, cfg.Limits)
	pend, err := st.Begin(xfer)
	if err != nil {
		t.Fatal(err)
	}
	gateCl := rsmclient.New(rsmclient.Options{
		ExpectedClusterID: cfg.ClusterID.String(),
		Limits:            cfg.Limits,
		RequestTimeout:    2 * time.Second,
	})
	defer gateCl.Close()
	ctxDrop, cDrop := context.WithTimeout(context.Background(), 2*time.Second)
	dropOut := gateCl.SubmitCanonicalBytesOnce(ctxDrop, gate.URL, pend.Command, pend.CommandBytes, "drop-1", false)
	cDrop()
	if dropOut.Classification != protocol.TxnUnknown {
		t.Fatalf("expected UNKNOWN after dropped response, got %+v", dropOut)
	}
	<-capturedCh
	origServerBytes, _ := base64.StdEncoding.DecodeString(captured.Result.CanonicalResultB64)
	origServerVer := uint64(captured.Result.OutcomeVersion)
	_ = st.Close()

	resumeObj, code, errS := runVerityctlJSON(t, h.ctlBin, "session", "resume", "--dir", sessDir, "--config", cfgPath)
	if code != 0 || resumeObj["decision"] != session.DecisionAcceptedReplay {
		t.Fatalf("resume after dropped response failed: code=%d obj=%+v stderr=%s", code, resumeObj, errS)
	}
	resumedBytes, _ := base64.StdEncoding.DecodeString(resumeObj["canonical_result_b64"].(string))
	if !bytes.Equal(resumedBytes, origServerBytes) || resumeObj["original_version"] != strconv.FormatUint(origServerVer, 10) {
		t.Fatalf("resumed bytes/version mismatch original server result")
	}
	a1, b1, _, _, _ := readPairInt64(t, h.cl, leaderEP, nil)
	if a1 != 60 || b1 != 90 {
		t.Fatalf("expected single transfer 60/90, got %d/%d", a1, b1)
	}
	localObj, code, errS := runVerityctlJSON(t, h.ctlBin, "session", "result", "--dir", sessDir, "--config", cfgPath)
	if code != 0 || localObj["canonical_result_b64"] != resumeObj["canonical_result_b64"] {
		t.Fatalf("local session result mismatch: code=%d obj=%+v stderr=%s", code, localObj, errS)
	}
	if _, code, errS := runVerityctlJSON(t, h.ctlBin, "session", "ack-result", "--dir", sessDir, "--config", cfgPath); code != 0 {
		t.Fatalf("ack-result failed: code=%d stderr=%s", code, errS)
	}

	// P08-INT-04: Business rejection (transfer 500 > 60) response dropped -> another client adds 1000 -> resume returns original ASSERTION_FAILED!
	mu.Lock()
	dropNext = true
	mu.Unlock()
	st2, err := clientsession.Open(sessDir, cfg, clientsession.Options{})
	if err != nil {
		t.Fatal(err)
	}
	rejCmd, _ := model.NewTransferCommand(st2.ClientID(), 2, []byte("account/A"), []byte("account/B"), 500, cfg.Limits)
	pend2, err := st2.Begin(rejCmd)
	if err != nil {
		t.Fatal(err)
	}
	ctxDrop2, cDrop2 := context.WithTimeout(context.Background(), 2*time.Second)
	dropOut2 := gateCl.SubmitCanonicalBytesOnce(ctxDrop2, gate.URL, pend2.Command, pend2.CommandBytes, "drop-rej-2", false)
	cDrop2()
	if dropOut2.Classification != protocol.TxnUnknown {
		t.Fatalf("expected UNKNOWN after dropped rejection, got %+v", dropOut2)
	}
	<-capturedCh
	origRejBytes, _ := base64.StdEncoding.DecodeString(captured.Result.CanonicalResultB64)
	origRejVer := uint64(captured.Result.OutcomeVersion)
	_ = st2.Close()

	cidTopUp := model.ClientID{0x08, 0x04, 0x99}
	topUpCmd := model.UserCommand{ClientID: cidTopUp, Sequence: 1, Mutations: []model.Mutation{model.NewAddInt64Mutation([]byte("account/A"), 1000)}}
	ctxT, cT := context.WithTimeout(context.Background(), 5*time.Second)
	topOut := h.cl.SubmitTxnOnce(ctxT, leaderEP, topUpCmd, "topup")
	cT()
	if topOut.Classification != protocol.TxnTerminal || topOut.Result.Code != model.ResultOK {
		t.Fatalf("topup failed: %+v", topOut)
	}

	rejObj, code, errS := runVerityctlJSON(t, h.ctlBin, "session", "resume", "--dir", sessDir, "--config", cfgPath)
	if code != 3 || rejObj["decision"] != session.DecisionAcceptedReplay || rejObj["code"] != string(model.ResultAssertionFailed) {
		t.Fatalf("P08-INT-04 expected exit=3 ACCEPTED_REPLAY ASSERTION_FAILED, got code=%d obj=%+v stderr=%s", code, rejObj, errS)
	}
	gotRejBytes, _ := base64.StdEncoding.DecodeString(rejObj["canonical_result_b64"].(string))
	if !bytes.Equal(gotRejBytes, origRejBytes) || rejObj["original_version"] != strconv.FormatUint(origRejVer, 10) {
		t.Fatalf("P08-INT-04 original rejection bytes/version altered")
	}
	aFinal, bFinal, _, _, _ := readPairInt64(t, h.cl, leaderEP, nil)
	if aFinal != 1060 || bFinal != 90 {
		t.Fatalf("P08-INT-04 balances wrong: %d/%d (want 1060/90)", aFinal, bFinal)
	}
}

// TestP08RTY07LegacyPhase07DirectoryRefused verifies verityd serve refuses an unmarked
// legacy consensus directory (--semantics-epoch=0) before listening or mutating bytes.
func TestP08RTY07LegacyPhase07DirectoryRefused(t *testing.T) {
	vd, _, _ := getPhase07Binaries(t)
	root := t.TempDir()
	cfgDir := filepath.Join(root, "node-1")
	cfgPath := filepath.Join(root, "cluster.json")
	rawCfg := map[string]any{
		"schema_version": 1,
		"cluster_id":     "77777777-0707-4707-8707-000000000007",
		"members": []map[string]any{
			{"node_id": "node-1", "peer_addr": reserveLoopbackAddr(t), "client_addr": reserveLoopbackAddr(t), "data_dir": cfgDir},
			{"node_id": "node-2", "peer_addr": reserveLoopbackAddr(t), "client_addr": reserveLoopbackAddr(t), "data_dir": filepath.Join(root, "node-2")},
			{"node_id": "node-3", "peer_addr": reserveLoopbackAddr(t), "client_addr": reserveLoopbackAddr(t), "data_dir": filepath.Join(root, "node-3")},
		},
	}
	b, _ := json.MarshalIndent(rawCfg, "", "  ")
	if err := os.WriteFile(cfgPath, b, 0o600); err != nil {
		t.Fatal(err)
	}

	if out, err := exec.Command(vd, "consensus", "init", "--config", cfgPath, "--node", "node-1", "--semantics-epoch", "0", "--json").CombinedOutput(); err != nil {
		t.Fatalf("legacy consensus init failed: %v (%s)", err, string(out))
	}
	beforeID, err := os.ReadFile(filepath.Join(cfgDir, "identity.bin"))
	if err != nil {
		t.Fatal(err)
	}
	beforeSum := sha256.Sum256(beforeID)

	serveOut, serveErr := exec.Command(vd, "serve", "--config", cfgPath, "--node", "node-1", "--json").CombinedOutput()
	if serveErr == nil {
		t.Fatalf("verityd serve unexpectedly accepted legacy unmarked directory: %s", string(serveOut))
	}
	if !bytes.Contains(serveOut, []byte("ERR_UNSUPPORTED_VERSION")) {
		t.Fatalf("expected ERR_UNSUPPORTED_VERSION on legacy refusal, got: %s", string(serveOut))
	}
	afterID, err := os.ReadFile(filepath.Join(cfgDir, "identity.bin"))
	if err != nil || sha256.Sum256(afterID) != beforeSum {
		t.Fatalf("legacy directory was mutated during refused serve")
	}
	if _, err := os.Stat(filepath.Join(cfgDir, "app-semantics.bin")); !os.IsNotExist(err) {
		t.Fatalf("verityd serve must not opportunistically create app-semantics.bin")
	}
	if out, err := exec.Command(vd, "consensus", "verify", "--config", cfgPath, "--node", "node-1", "--json").CombinedOutput(); err != nil {
		t.Fatalf("consensus verify on legacy directory failed: %v (%s)", err, string(out))
	}
}
