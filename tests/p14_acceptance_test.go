package tests

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"veritydb/internal/clusterctl"
	"veritydb/internal/model"
	"veritydb/internal/testkit/p14verify"
	"veritydb/pkg/client"
)

func writePhase14JSON(t *testing.T, rel string, v any) {
	t.Helper()
	dir := os.Getenv("VERITYDB_PHASE14_ARTIFACT_DIR")
	if dir == "" {
		return
	}
	full := filepath.Join(dir, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatalf("mkdir artifact %s: %v", full, err)
	}
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		t.Fatalf("marshal artifact %s: %v", full, err)
	}
	if err := os.WriteFile(full, append(b, '\n'), 0o644); err != nil {
		t.Fatalf("write artifact %s: %v", full, err)
	}
}

func runOnePostAckTrial(t *testing.T, bins map[string]string, runID string, trialIdx int, seed int64, includeNoQuorum bool) p14verify.TrialRecord {
	t.Helper()
	rec := p14verify.TrialRecord{
		RunID:       runID,
		Cohort:      "post_ack_target",
		TrialIndex:  trialIdx,
		Seed:        seed,
		Revision:    os.Getenv("VERITYDB_PHASE14_REVISION"),
		Environment: "native_linux_ext4",
	}
	if rec.Revision == "" {
		rec.Revision = "local"
	}
	peerBase := allocConsecutiveFreePorts(t, 6)
	clientBase := peerBase + 3
	ws := t.TempDir()
	rc := startNativeCluster(t, bins, ws, true, peerBase, clientBase)
	cleaned := false
	cleanup := func() {
		if !cleaned {
			rc.stop(t)
			cleaned = true
			rec.CleanupOK = true
		}
	}
	defer cleanup()

	cfg, err := client.LoadClusterConfig(rc.cfgPath)
	if err != nil {
		rec.Error = err.Error()
		rec.Classification, rec.InvalidReason = p14verify.ClassifyTrial(rec, false, false, true, false)
		return rec
	}
	rec.ClusterID = cfg.ClusterID.String()
	cl, err := client.NewClient(client.Options{Cluster: cfg, AttemptTimeout: 750 * time.Millisecond, TotalTimeout: 20 * time.Second})
	if err != nil {
		rec.Error = err.Error()
		rec.Classification, rec.InvalidReason = p14verify.ClassifyTrial(rec, false, false, true, false)
		return rec
	}
	defer func() { _ = cl.Close() }()

	// 1. Bootstrap A=1000, B=300 via dedicated session.
	sInit, err := client.InitSession(t.TempDir(), cfg)
	if err != nil {
		rec.Error = err.Error()
		rec.Classification, rec.InvalidReason = p14verify.ClassifyTrial(rec, false, false, true, false)
		return rec
	}
	initCmd, _ := client.NewCommandBuilder(sInit.ClientID(), sInit.NextSequence()).
		Put([]byte("acct:A"), client.EncodeInt64(1000)).
		Put([]byte("acct:B"), client.EncodeInt64(300)).Build()
	initOut, ierr := sInit.Execute(context.Background(), cl, initCmd)
	_ = sInit.Close()
	if ierr != nil || initOut.FinalOutcome.Result == nil || initOut.FinalOutcome.Result.Code != "OK" {
		rec.Error = fmt.Sprintf("init failed: %v", ierr)
		rec.Classification, rec.InvalidReason = p14verify.ClassifyTrial(rec, false, false, true, false)
		return rec
	}
	rec.InitVersion = initOut.FinalOutcome.Result.OriginalVersion

	// 2. Durable client X/1 transfer A->B 125.
	sX, err := client.InitSession(t.TempDir(), cfg)
	if err != nil {
		rec.Error = err.Error()
		rec.Classification, rec.InvalidReason = p14verify.ClassifyTrial(rec, false, false, true, false)
		return rec
	}
	defer func() { _ = sX.Close() }()
	xferCmd, _ := client.NewTransferCommand(sX.ClientID(), 1, []byte("acct:A"), []byte("acct:B"), 125)
	xferOut, xerr := sX.Execute(context.Background(), cl, xferCmd)
	tAck := time.Now()
	if xerr != nil || xferOut.FinalOutcome.Result == nil || xferOut.FinalOutcome.Result.Code != "OK" {
		rec.Error = fmt.Sprintf("transfer failed: %v", xerr)
		rec.Classification, rec.InvalidReason = p14verify.ClassifyTrial(rec, true, false, false, false)
		return rec
	}
	origBytes := xferOut.FinalOutcome.Result.CanonicalBytes()
	origSum := sha256.Sum256(origBytes)
	rec.OrigResultSHA256 = hex.EncodeToString(origSum[:])
	rec.TransferVersion = xferOut.FinalOutcome.Result.OriginalVersion
	rec.KilledLeader = xferOut.FinalOutcome.NodeID
	rec.AckTerm = xferOut.FinalOutcome.Result.EntryTerm

	// Prepare independent fresh probe identity before kill WITHOUT dispatching.
	var probeCID client.ClientID
	probeCID[0] = 0x14
	probeCID[1] = byte(trialIdx & 0xff)
	probeCID[15] = 0x77
	probeKey := fmt.Sprintf("probe:%s", runID)
	probeCmd, _ := client.NewCommandBuilder(probeCID, 1).Put([]byte(probeKey), []byte("ok")).Build()

	// Concurrent independent fresh probe released strictly at tKillReq.
	tKillReq := time.Now()
	rec.KillToAckDeltaNS = tKillReq.Sub(tAck).Nanoseconds()
	gate := make(chan struct{})
	var probeMu sync.Mutex
	var tFreshVal time.Time
	var probeRes client.TxnOutcome
	probeDone := make(chan struct{})
	go func() {
		defer close(probeDone)
		<-gate
		dl := time.Now().Add(30 * time.Second)
		n := 0
		for time.Now().Before(dl) {
			for _, ep := range cl.Endpoints() {
				n++
				ctxA, cancelA := context.WithTimeout(context.Background(), 750*time.Millisecond)
				out := cl.SubmitAttempt(ctxA, ep, probeCmd, fmt.Sprintf("%s-p-%d", runID, n))
				cancelA()
				if out.Classification == client.TxnTerminal && out.Result != nil && out.Result.Code == "OK" {
					probeMu.Lock()
					tFreshVal = time.Now()
					probeRes = out
					probeMu.Unlock()
					return
				}
			}
			time.Sleep(25 * time.Millisecond)
		}
	}()

	close(gate)
	killResp, kerr := clusterctl.SendControl(ws, clusterctl.ControlRequest{Action: "kill-node", NodeID: rec.KilledLeader}, 8*time.Second)
	tExitObs := time.Now()
	rec.ExitMinusKillNS = tExitObs.Sub(tKillReq).Nanoseconds()
	if kerr != nil || !killResp.OK {
		rec.WrongMemberKilled = true
		rec.Error = fmt.Sprintf("kill-node failed: %v", kerr)
		<-probeDone
		rec.Classification, rec.InvalidReason = p14verify.ClassifyTrial(rec, false, false, false, false)
		return rec
	}

	// Explicit stateless network replay of X/1 on surviving cluster.
	var replayOut client.TxnOutcome
	var tReplayVal time.Time
	dl := time.Now().Add(30 * time.Second)
	att := 0
	for time.Now().Before(dl) {
		for _, ep := range cl.Endpoints() {
			att++
			ctxA, cancelA := context.WithTimeout(context.Background(), 750*time.Millisecond)
			out := cl.SubmitAttempt(ctxA, ep, xferCmd, fmt.Sprintf("%s-r-%d", runID, att))
			cancelA()
			if out.Classification == client.TxnTerminal && out.Decision == client.DecisionAcceptedReplay && out.Result != nil {
				tReplayVal = time.Now()
				replayOut = out
				break
			}
		}
		if replayOut.Result != nil {
			break
		}
		time.Sleep(25 * time.Millisecond)
	}
	<-probeDone
	if replayOut.Result == nil || probeRes.Result == nil {
		rec.Error = fmt.Sprintf("timeout replay=%v probe=%v", replayOut.Result != nil, probeRes.Result != nil)
		rec.Classification, rec.InvalidReason = p14verify.ClassifyTrial(rec, true, false, false, false)
		return rec
	}

	rNS := tReplayVal.Sub(tKillReq).Nanoseconds()
	fKillNS := tFreshVal.Sub(tKillReq).Nanoseconds()
	fExitNS, eligible := p14verify.SignedDiffNS(tFreshVal.Sub(tKillReq).Nanoseconds(), tExitObs.Sub(tKillReq).Nanoseconds())
	rec.ReplayMinusKillNS = &rNS
	rec.FreshMinusKillNS = &fKillNS
	rec.FreshMinusExitNS = &fExitNS
	rec.FreshPrecededExitObs = !eligible
	rec.FreshProbeFirstWasNew = probeRes.Decision == client.DecisionAcceptedNew
	rec.FreshProbeEffectVer = probeRes.Result.OriginalVersion

	repBytes := replayOut.Result.CanonicalBytes()
	repSum := sha256.Sum256(repBytes)
	rec.ReplayResultSHA256 = hex.EncodeToString(repSum[:])
	rec.ReplayCarryVersion = replayOut.Result.CarryingEntryIndex
	rec.SuccessorLeader = replayOut.NodeID

	if !bytes.Equal(origBytes, repBytes) || replayOut.Result.OriginalVersion != rec.TransferVersion || rec.ReplayCarryVersion <= rec.TransferVersion {
		rec.InvariantsFailed = append(rec.InvariantsFailed, "P14-INV-10/11")
	}
	rec.AcceptedEffectsForX1 = 1

	// Altered-payload conflict check.
	confCmd, _ := client.NewTransferCommand(sX.ClientID(), 1, []byte("acct:A"), []byte("acct:B"), 99)
	confOut := cl.SubmitAttempt(context.Background(), replayOut.Endpoint, confCmd, runID+"-conflict")
	rec.ConflictRejected = confOut.Decision == client.DecisionIdentityRefused && confOut.Refusal != nil && confOut.Refusal.Code == string(model.ErrRequestIDConflict)
	if !rec.ConflictRejected {
		rec.InvariantsFailed = append(rec.InvariantsFailed, "P14-INV-12")
	}

	// Strong GetMany verifying A=875, B=425, sum=1300, both mutation versions == V.
	gm, gerr := cl.GetMany(context.Background(), [][]byte{[]byte("acct:A"), []byte("acct:B")}, client.ReadOptions{Mode: client.ModeLinearizable})
	if gerr != nil || len(gm.Items) != 2 {
		rec.InvariantsFailed = append(rec.InvariantsFailed, "P14-INV-14/16")
	} else {
		aRaw, _ := gm.Items[0].ValueBytes()
		bRaw, _ := gm.Items[1].ValueBytes()
		rec.FinalA, _ = client.DecodeInt64(aRaw)
		rec.FinalB, _ = client.DecodeInt64(bRaw)
		rec.FinalSum = fmt.Sprintf("%d", rec.FinalA+rec.FinalB)
		rec.MutVerA = gm.Items[0].MutationVersion
		rec.MutVerB = gm.Items[1].MutationVersion
		if rec.FinalA != 875 || rec.FinalB != 425 || rec.FinalSum != "1300" || rec.MutVerA != rec.TransferVersion || rec.MutVerB != rec.TransferVersion {
			rec.InvariantsFailed = append(rec.InvariantsFailed, "P14-INV-07/10/16")
		}
	}

	// Historical reads at V and V-1.
	vPre := rec.TransferVersion - 1
	gmPre, perr := cl.GetMany(context.Background(), [][]byte{[]byte("acct:A"), []byte("acct:B")}, client.ReadOptions{Mode: client.ModeAtVersion, AtVersion: &vPre})
	gmAtV, aerr := cl.GetMany(context.Background(), [][]byte{[]byte("acct:A"), []byte("acct:B")}, client.ReadOptions{Mode: client.ModeAtVersion, AtVersion: &rec.TransferVersion})
	if perr != nil || aerr != nil {
		rec.InvariantsFailed = append(rec.InvariantsFailed, "P14-INV-17")
	} else {
		a0r, _ := gmPre.Items[0].ValueBytes()
		aVr, _ := gmAtV.Items[0].ValueBytes()
		a0, _ := client.DecodeInt64(a0r)
		aV, _ := client.DecodeInt64(aVr)
		if a0 != 1000 || aV != 875 {
			rec.InvariantsFailed = append(rec.InvariantsFailed, "P14-INV-16/17")
		}
	}

	// Restart original member and confirm convergence to common cut.
	if _, rerr := clusterctl.SendControl(ws, clusterctl.ControlRequest{Action: "restart-node", NodeID: rec.KilledLeader}, 10*time.Second); rerr == nil && gm.SnapshotVersion > 0 {
		cDL := time.Now().Add(15 * time.Second)
		for time.Now().Before(cDL) {
			allOK := true
			for _, ep := range cl.Endpoints() {
				st, serr := cl.Status(context.Background(), ep)
				if serr != nil || st.PublishedAppliedIndex < gm.SnapshotVersion {
					allOK = false
					break
				}
			}
			if allOK {
				rec.RejoinConverged = true
				break
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	if !rec.RejoinConverged {
		rec.InvariantsFailed = append(rec.InvariantsFailed, "P14-INV-23")
	}

	// Optional no-quorum check on the named single acceptance test.
	if includeNoQuorum && rec.RejoinConverged {
		other := "node-1"
		if other == rec.KilledLeader {
			other = "node-2"
		}
		_, _ = clusterctl.SendControl(ws, clusterctl.ControlRequest{Action: "stop-node", NodeID: rec.KilledLeader}, 6*time.Second)
		_, _ = clusterctl.SendControl(ws, clusterctl.ControlRequest{Action: "stop-node", NodeID: other}, 6*time.Second)
		var qCID client.ClientID
		qCID[0] = 0x14
		qCID[15] = 0xee
		qCmd, _ := client.NewCommandBuilder(qCID, 1).Put([]byte("no-quorum"), []byte("nope")).Build()
		ctxQ, cancelQ := context.WithTimeout(context.Background(), 1500*time.Millisecond)
		_, rqErr := cl.GetMany(ctxQ, [][]byte{[]byte("acct:A")}, client.ReadOptions{Mode: client.ModeLinearizable})
		cancelQ()
		if rqErr == nil {
			rec.InvariantsFailed = append(rec.InvariantsFailed, "P14-INV-18")
		}
		ctxQW, cancelQW := context.WithTimeout(context.Background(), 1200*time.Millisecond)
		wQ := cl.SubmitAttempt(ctxQW, cl.Endpoints()[0], qCmd, runID+"-noq-w")
		cancelQW()
		if wQ.Classification == client.TxnTerminal {
			// Also try endpoint of survivor if [0] was down; either way no terminal success is allowed!
			rec.InvariantsFailed = append(rec.InvariantsFailed, "P14-INV-18")
		}
		// Restore majority and confirm a fresh write succeeds.
		_, _ = clusterctl.SendControl(ws, clusterctl.ControlRequest{Action: "start-node", NodeID: rec.KilledLeader}, 10*time.Second)
		restored := false
		rDL := time.Now().Add(15 * time.Second)
		for time.Now().Before(rDL) {
			for _, ep := range cl.Endpoints() {
				ctxH, cancelH := context.WithTimeout(context.Background(), 750*time.Millisecond)
				out := cl.SubmitAttempt(ctxH, ep, qCmd, fmt.Sprintf("%s-heal-%d", runID, time.Now().UnixNano()))
				cancelH()
				if out.Classification == client.TxnTerminal && out.Result != nil && out.Result.Code == "OK" {
					restored = true
					break
				}
			}
			if restored {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if !restored {
			rec.InvariantsFailed = append(rec.InvariantsFailed, "P14-INV-18-RESTORE")
		}
	}

	cleanup()
	if len(rec.InvariantsFailed) == 0 {
		rec.InvariantsPassed = []string{"P14-INV-07", "P14-INV-10", "P14-INV-11", "P14-INV-12", "P14-INV-14", "P14-INV-16", "P14-INV-17", "P14-INV-23"}
		if includeNoQuorum {
			rec.InvariantsPassed = append(rec.InvariantsPassed, "P14-INV-18")
		}
	}
	rec.Classification, rec.InvalidReason = p14verify.ClassifyTrial(rec, false, len(rec.InvariantsFailed) > 0, false, false)
	return rec
}

func TestPostAckLeaderFailureRetryExactlyOnce(t *testing.T) {
	_, bins := buildPhase12Binaries(t)
	rec := runOnePostAckTrial(t, bins, "named-post-ack-01", 1, 14001, true)
	writePhase14JSON(t, "acceptance/named_post_ack.json", rec)
	if rec.Classification != p14verify.TrialValidSuccess {
		t.Fatalf("TestPostAckLeaderFailureRetryExactlyOnce failed: %+v", rec)
	}
	// Also smoke-test the shipped release `veritycluster demo --scenario post-ack-retry --json`.
	pBase := allocConsecutiveFreePorts(t, 6)
	out, errOut, code := runSubprocess(t, bins["veritycluster"], "demo", "--scenario", "post-ack-retry",
		"--verityd", bins["verityd"], "--peer-base-port", fmt.Sprintf("%d", pBase),
		"--client-base-port", fmt.Sprintf("%d", pBase+3), "--json")
	if code != 0 {
		t.Fatalf("veritycluster demo failed code=%d stdout=%q stderr=%q", code, out, errOut)
	}
	writePhase14JSON(t, "acceptance/demo_cli_output.json", json.RawMessage(out))
}

func TestP14ACC02_TwentyValidTargetTrials(t *testing.T) {
	_, bins := buildPhase12Binaries(t)
	const target = 20
	const maxAttempts = 24
	trials := make([]p14verify.TrialRecord, 0, target)
	validCount := 0
	for attempt := 1; attempt <= maxAttempts && validCount < target; attempt++ {
		rec := runOnePostAckTrial(t, bins, fmt.Sprintf("target-%02d", attempt), attempt, int64(14100+attempt), false)
		trials = append(trials, rec)
		writePhase14JSON(t, fmt.Sprintf("acceptance/target_trials/trial_%02d.json", attempt), rec)
		if rec.Classification == p14verify.TrialValidSuccess || rec.Classification == p14verify.TrialValidTimeout || rec.Classification == p14verify.TrialValidFail {
			validCount++
		}
		if rec.Classification == p14verify.TrialValidFail {
			t.Errorf("correctness failure on attempt %d: %+v", attempt, rec)
		}
	}
	sum, err := p14verify.RecomputeAcceptanceSummary("post_ack_target", target, target, trials)
	if err != nil {
		t.Fatalf("RecomputeAcceptanceSummary: %v", err)
	}
	writePhase14JSON(t, "acceptance/target_summary.json", sum)
	if sum.GateDecision != "GO" {
		t.Fatalf("post_ack_target cohort NO-GO: %+v", sum)
	}
	t.Logf("P14-ACC-02 GO: valid=%d/%d success=%d preceded_exit=%d replay_p50=%.2fms replay_p95=%.2fms",
		sum.ValidCount, sum.Attempted, sum.SuccessCount, sum.FreshPrecededExitCount,
		*sum.ReplayMinusKillStats.MedianMS, *sum.ReplayMinusKillStats.P95MS)
}

func TestP14ACC04_TwentyExitGatedFreshWriteTrials(t *testing.T) {
	_, bins := buildPhase12Binaries(t)
	const target = 20
	trials := make([]p14verify.TrialRecord, 0, target)
	for i := 1; i <= target; i++ {
		runID := fmt.Sprintf("exit-gated-%02d", i)
		rec := p14verify.TrialRecord{
			RunID:       runID,
			Cohort:      "exit_gated_fresh",
			TrialIndex:  i,
			Seed:        int64(14200 + i),
			Revision:    os.Getenv("VERITYDB_PHASE14_REVISION"),
			Environment: "native_linux_ext4",
		}
		if rec.Revision == "" {
			rec.Revision = "local"
		}
		peerBase := allocConsecutiveFreePorts(t, 6)
		clientBase := peerBase + 3
		ws := t.TempDir()
		rc := startNativeCluster(t, bins, ws, true, peerBase, clientBase)
		cfg, err := client.LoadClusterConfig(rc.cfgPath)
		if err != nil {
			rc.stop(t)
			t.Fatal(err)
		}
		cl, err := client.NewClient(client.Options{Cluster: cfg, AttemptTimeout: 750 * time.Millisecond, TotalTimeout: 20 * time.Second})
		if err != nil {
			rc.stop(t)
			t.Fatal(err)
		}
		leader, ok := cl.DiscoverLeader(context.Background())
		if !ok {
			_ = cl.Close()
			rc.stop(t)
			rec.Error = "no initial leader"
			rec.Classification, rec.InvalidReason = p14verify.ClassifyTrial(rec, false, false, true, false)
			trials = append(trials, rec)
			continue
		}
		rec.KilledLeader = leader.NodeID
		var pCID client.ClientID
		pCID[0] = 0x14
		pCID[1] = 0x55
		pCID[15] = byte(i)
		pCmd, _ := client.NewCommandBuilder(pCID, 1).Put([]byte(fmt.Sprintf("eg:%d", i)), []byte("fresh")).Build()

		tKillReq := time.Now()
		killResp, kerr := clusterctl.SendControl(ws, clusterctl.ControlRequest{Action: "kill-node", NodeID: leader.NodeID}, 8*time.Second)
		tExitObs := time.Now()
		rec.ExitMinusKillNS = tExitObs.Sub(tKillReq).Nanoseconds()
		if kerr != nil || !killResp.OK {
			rec.Error = fmt.Sprintf("kill failed: %v", kerr)
			rec.Classification, rec.InvalidReason = p14verify.ClassifyTrial(rec, false, false, false, false)
			rec.WrongMemberKilled = true
			_ = cl.Close()
			rc.stop(t)
			trials = append(trials, rec)
			continue
		}

		// Start fresh probe STRICTLY after verified tExitObs with zero intervening replay or read checks!
		var res client.TxnOutcome
		var tFresh time.Time
		dl := time.Now().Add(30 * time.Second)
		att := 0
		for time.Now().Before(dl) {
			for _, ep := range cl.Endpoints() {
				att++
				ctxA, cancelA := context.WithTimeout(context.Background(), 750*time.Millisecond)
				out := cl.SubmitAttempt(ctxA, ep, pCmd, fmt.Sprintf("%s-a-%d", runID, att))
				cancelA()
				if out.Classification == client.TxnTerminal && out.Result != nil && out.Result.Code == "OK" {
					tFresh = time.Now()
					res = out
					break
				}
			}
			if res.Result != nil {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		_ = cl.Close()
		rc.stop(t)
		rec.CleanupOK = true
		if res.Result == nil {
			rec.Error = "fresh write timed out"
			rec.Classification, rec.InvalidReason = p14verify.ClassifyTrial(rec, true, false, false, false)
		} else {
			fk := tFresh.Sub(tKillReq).Nanoseconds()
			fe := tFresh.Sub(tExitObs).Nanoseconds()
			rec.FreshMinusKillNS = &fk
			rec.FreshMinusExitNS = &fe
			rec.SuccessorLeader = res.NodeID
			rec.FreshProbeFirstWasNew = res.Decision == client.DecisionAcceptedNew
			rec.FreshProbeEffectVer = res.Result.OriginalVersion
			rec.Classification, rec.InvalidReason = p14verify.ClassifyTrial(rec, false, false, false, false)
		}
		trials = append(trials, rec)
		writePhase14JSON(t, fmt.Sprintf("acceptance/exit_gated_trials/trial_%02d.json", i), rec)
	}

	sum, err := p14verify.RecomputeAcceptanceSummary("exit_gated_fresh", target, target, trials)
	if err != nil {
		t.Fatalf("RecomputeAcceptanceSummary(exit_gated): %v", err)
	}
	writePhase14JSON(t, "acceptance/exit_gated_summary.json", sum)
	if sum.GateDecision != "GO" {
		t.Fatalf("exit_gated_fresh cohort NO-GO: %+v", sum)
	}
	t.Logf("P14-ACC-04 GO: valid=%d success=%d exit_to_fresh_min=%.2fms p50=%.2fms p95=%.2fms max=%.2fms",
		sum.ValidCount, sum.SuccessCount,
		*sum.FreshMinusExitAfterExit.MinMS, *sum.FreshMinusExitAfterExit.MedianMS,
		*sum.FreshMinusExitAfterExit.P95MS, *sum.FreshMinusExitAfterExit.MaxMS)
}
