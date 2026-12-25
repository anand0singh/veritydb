package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"veritydb/internal/clusterctl"
	"veritydb/internal/model"
	"veritydb/pkg/client"
)

type demoReport struct {
	Scenario           string  `json:"scenario"`
	ClusterID          string  `json:"cluster_id"`
	InitVersion        uint64  `json:"init_version"`
	TransferVersion    uint64  `json:"transfer_version"`
	ReplayCarryVersion uint64  `json:"replay_carry_version"`
	KilledLeader       string  `json:"killed_leader"`
	SuccessorLeader    string  `json:"successor_leader"`
	AckTerm            uint64  `json:"ack_term"`
	FinalA             int64   `json:"final_a"`
	FinalB             int64   `json:"final_b"`
	FinalSum           int64   `json:"final_sum"`
	MutVerA            uint64  `json:"mut_ver_a"`
	MutVerB            uint64  `json:"mut_ver_b"`
	HistBeforeA        int64   `json:"hist_before_a"`
	HistBeforeB        int64   `json:"hist_before_b"`
	OrigResultSHA256   string  `json:"orig_result_sha256"`
	ReplayResultSHA256 string  `json:"replay_result_sha256"`
	ResultBytesMatch   bool    `json:"result_bytes_match"`
	ConflictRejected   bool    `json:"conflict_rejected"`
	FreshProbeKey      string  `json:"fresh_probe_key"`
	FreshProbeVersion  uint64  `json:"fresh_probe_version"`
	RejoinConverged    bool    `json:"rejoin_converged"`
	KillMinusAckMS     float64 `json:"kill_minus_ack_ms"`
	ExitMinusKillMS    float64 `json:"exit_minus_kill_ms"`
	ReplayMinusKillMS  float64 `json:"replay_minus_kill_ms"`
	FreshMinusKillMS   float64 `json:"fresh_minus_kill_ms"`
	OK                 bool    `json:"ok"`
}

func runDemo(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("demo", flag.ContinueOnError)
	fs.SetOutput(stderr)
	scenario := fs.String("scenario", "post-ack-retry", "demo scenario name (post-ack-retry)")
	wsFlag := fs.String("workspace", "", "optional disposable workspace path (temp dir created if omitted)")
	veritydBin := fs.String("verityd", "", "optional explicit path to verityd binary")
	peerBase := fs.Int("peer-base-port", 19001, "base loopback peer port")
	clientBase := fs.Int("client-base-port", 19101, "base loopback client port")
	jsonOut := fs.Bool("json", false, "output JSON report")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *scenario != "post-ack-retry" {
		return writeError(stderr, *jsonOut, 2, model.FormatCodedError(
			model.ErrInvalidCommand, model.CategoryValidation, "scenario",
			"supported scenario is %q (got %q)", "post-ack-retry", *scenario))
	}

	ws := *wsFlag
	ownsWS := false
	if ws == "" {
		td, err := os.MkdirTemp("", "veritydb-demo-*")
		if err != nil {
			return writeError(stderr, *jsonOut, 1, err)
		}
		ws = td
		ownsWS = true
	}
	if ownsWS {
		defer func() { _ = os.RemoveAll(ws) }()
	}

	sessDir, err := os.MkdirTemp("", "veritydb-demo-sess-*")
	if err != nil {
		return writeError(stderr, *jsonOut, 1, err)
	}
	defer func() { _ = os.RemoveAll(sessDir) }()

	rep, err := execPostAckDemo(ws, sessDir, *veritydBin, *peerBase, *clientBase)
	if err != nil {
		return writeError(stderr, *jsonOut, 1, err)
	}
	if *jsonOut {
		_ = json.NewEncoder(stdout).Encode(rep)
		return 0
	}
	fmt.Fprintf(stdout, "demo=%s ok=%v cluster=%s killed=%s successor=%s A=%d B=%d sum=%d V=%d carry=%d replay=%.2fms fresh=%.2fms\n",
		rep.Scenario, rep.OK, rep.ClusterID, rep.KilledLeader, rep.SuccessorLeader,
		rep.FinalA, rep.FinalB, rep.FinalSum, rep.TransferVersion, rep.ReplayCarryVersion,
		rep.ReplayMinusKillMS, rep.FreshMinusKillMS)
	return 0
}

func execPostAckDemo(ws, sessRoot, veritydBin string, peerBase, clientBase int) (demoReport, error) {
	var rep demoReport
	rep.Scenario = "post-ack-retry"

	initRes, err := clusterctl.InitWorkspace(ws, clusterctl.PlanOptions{
		PeerBasePort:   peerBase,
		ClientBasePort: clientBase,
	})
	if err != nil {
		return rep, fmt.Errorf("init workspace: %w", err)
	}
	rep.ClusterID = initRes.ClusterID

	ctxSup, cancelSup := context.WithCancel(context.Background())
	defer cancelSup()
	readyCh := make(chan struct{}, 1)
	supErrCh := make(chan error, 1)
	go func() {
		supErrCh <- clusterctl.Run(ctxSup, ws, clusterctl.RunOptions{
			VeritydBin:  veritydBin,
			WaitReady:   true,
			StartupWait: 30 * time.Second,
			StopTimeout: 6 * time.Second,
			ReadyCallback: func(clusterctl.ControlResponse) {
				select {
				case readyCh <- struct{}{}:
				default:
				}
			},
		})
	}()
	defer func() {
		_, _ = clusterctl.SendControl(ws, clusterctl.ControlRequest{Action: "down"}, 8*time.Second)
		cancelSup()
		select {
		case <-supErrCh:
		case <-time.After(10 * time.Second):
		}
	}()

	select {
	case <-readyCh:
	case err := <-supErrCh:
		return rep, fmt.Errorf("supervisor exited before ready: %w", err)
	case <-time.After(35 * time.Second):
		return rep, fmt.Errorf("timed out waiting for cluster readiness")
	}

	cfg, err := client.LoadClusterConfig(initRes.ClusterCfgPath)
	if err != nil {
		return rep, err
	}
	cl, err := client.NewClient(client.Options{Cluster: cfg, AttemptTimeout: 750 * time.Millisecond, TotalTimeout: 20 * time.Second})
	if err != nil {
		return rep, err
	}
	defer func() { _ = cl.Close() }()

	// Bootstrap A=1000, B=300 via dedicated durable session.
	sInit, err := client.InitSession(filepath.Join(sessRoot, "init"), cfg)
	if err != nil {
		return rep, err
	}
	defer func() { _ = sInit.Close() }()
	initCmd, err := client.NewCommandBuilder(sInit.ClientID(), sInit.NextSequence()).
		Put([]byte("acct:A"), client.EncodeInt64(1000)).
		Put([]byte("acct:B"), client.EncodeInt64(300)).
		Build()
	if err != nil {
		return rep, err
	}
	initResTxn, err := sInit.Execute(context.Background(), cl, initCmd)
	if err != nil || initResTxn.FinalOutcome.Result == nil || initResTxn.FinalOutcome.Result.Code != "OK" {
		return rep, fmt.Errorf("bootstrap init failed: %v", err)
	}
	rep.InitVersion = initResTxn.FinalOutcome.Result.OriginalVersion

	// Durable client X prepares transfer A -> B 125.
	sX, err := client.InitSession(filepath.Join(sessRoot, "client-x"), cfg)
	if err != nil {
		return rep, err
	}
	defer func() { _ = sX.Close() }()
	xferCmd, err := client.NewTransferCommand(sX.ClientID(), sX.NextSequence(), []byte("acct:A"), []byte("acct:B"), 125)
	if err != nil {
		return rep, err
	}
	t0 := time.Now()
	xferRes, err := sX.Execute(context.Background(), cl, xferCmd)
	tAck := time.Now()
	if err != nil || xferRes.FinalOutcome.Result == nil || xferRes.FinalOutcome.Result.Code != "OK" {
		return rep, fmt.Errorf("transfer X/1 failed: %v", err)
	}
	origResBytes := xferRes.FinalOutcome.Result.CanonicalBytes()
	origSum := sha256.Sum256(origResBytes)
	rep.OrigResultSHA256 = hex.EncodeToString(origSum[:])
	rep.TransferVersion = xferRes.FinalOutcome.Result.OriginalVersion
	rep.KilledLeader = xferRes.FinalOutcome.NodeID
	rep.AckTerm = xferRes.FinalOutcome.Result.EntryTerm

	// Prepare fresh probe identity before kill WITHOUT dispatching!
	var probeCID client.ClientID
	probeCID[0] = 0x14
	probeCID[1] = 0x99
	probeCID[15] = 0x01
	probeKey := fmt.Sprintf("probe:%d", time.Now().UnixNano())
	rep.FreshProbeKey = probeKey
	probeCmd, err := client.NewCommandBuilder(probeCID, 1).Put([]byte(probeKey), []byte("post-kill-ok")).Build()
	if err != nil {
		return rep, err
	}

	// Abruptly kill exact serving leader and release concurrent fresh probe at kill initiation.
	tKillReq := time.Now()
	gate := make(chan struct{})
	probeDone := make(chan client.TxnOutcome, 1)
	var tFreshVal time.Time
	go func() {
		<-gate
		dl := time.Now().Add(20 * time.Second)
		n := 0
		for time.Now().Before(dl) {
			for _, ep := range cl.Endpoints() {
				n++
				ctxA, cancelA := context.WithTimeout(context.Background(), 750*time.Millisecond)
				out := cl.SubmitAttempt(ctxA, ep, probeCmd, fmt.Sprintf("demo-probe-%d", n))
				cancelA()
				if out.Classification == client.TxnTerminal && out.Result != nil && out.Result.Code == "OK" {
					tFreshVal = time.Now()
					probeDone <- out
					return
				}
			}
			time.Sleep(25 * time.Millisecond)
		}
		probeDone <- client.TxnOutcome{}
	}()

	close(gate)
	killResp, err := clusterctl.SendControl(ws, clusterctl.ControlRequest{Action: "kill-node", NodeID: rep.KilledLeader}, 8*time.Second)
	tExitObs := time.Now()
	if err != nil || !killResp.OK {
		return rep, fmt.Errorf("kill-node %s failed: %v %+v", rep.KilledLeader, err, killResp)
	}

	// Exact stateless network replay across surviving endpoints (never reads local session cache!).
	var replayOut client.TxnOutcome
	var tReplayVal time.Time
	dl := time.Now().Add(20 * time.Second)
	attempt := 0
	for time.Now().Before(dl) {
		for _, ep := range cl.Endpoints() {
			attempt++
			ctxA, cancelA := context.WithTimeout(context.Background(), 750*time.Millisecond)
			out := cl.SubmitAttempt(ctxA, ep, xferCmd, fmt.Sprintf("demo-replay-%d", attempt))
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
	if replayOut.Result == nil {
		return rep, fmt.Errorf("failed obtaining ACCEPTED_REPLAY from surviving cluster")
	}
	repBytes := replayOut.Result.CanonicalBytes()
	repSum := sha256.Sum256(repBytes)
	rep.ReplayResultSHA256 = hex.EncodeToString(repSum[:])
	rep.ResultBytesMatch = bytes.Equal(origResBytes, repBytes)
	rep.ReplayCarryVersion = replayOut.Result.CarryingEntryIndex
	rep.SuccessorLeader = replayOut.NodeID
	if !rep.ResultBytesMatch || replayOut.Result.OriginalVersion != rep.TransferVersion || rep.ReplayCarryVersion <= rep.TransferVersion {
		return rep, fmt.Errorf("replay invariant violation: match=%v orig=%d carry=%d", rep.ResultBytesMatch, replayOut.Result.OriginalVersion, rep.ReplayCarryVersion)
	}

	probeRes := <-probeDone
	if probeRes.Result == nil {
		return rep, fmt.Errorf("concurrent fresh probe timed out")
	}
	rep.FreshProbeVersion = probeRes.Result.OriginalVersion

	// Altered-payload conflict under X/1 must refuse with REQUEST_ID_CONFLICT.
	confCmd, err := client.NewTransferCommand(sX.ClientID(), 1, []byte("acct:A"), []byte("acct:B"), 99)
	if err != nil {
		return rep, err
	}
	confOut := cl.SubmitAttempt(context.Background(), replayOut.Endpoint, confCmd, "demo-conflict-1")
	rep.ConflictRejected = confOut.Decision == client.DecisionIdentityRefused && confOut.Refusal != nil && confOut.Refusal.Code == string(model.ErrRequestIDConflict)
	if !rep.ConflictRejected {
		return rep, fmt.Errorf("expected REQUEST_ID_CONFLICT, got %+v", confOut)
	}

	// Strong GetMany at current barrier + historical before V.
	gm, err := cl.GetMany(context.Background(), [][]byte{[]byte("acct:A"), []byte("acct:B")}, client.ReadOptions{Mode: client.ModeLinearizable})
	if err != nil || len(gm.Items) != 2 {
		return rep, fmt.Errorf("strong GetMany failed: %v", err)
	}
	aRaw, _ := gm.Items[0].ValueBytes()
	bRaw, _ := gm.Items[1].ValueBytes()
	rep.FinalA, _ = client.DecodeInt64(aRaw)
	rep.FinalB, _ = client.DecodeInt64(bRaw)
	rep.FinalSum = rep.FinalA + rep.FinalB
	rep.MutVerA = gm.Items[0].MutationVersion
	rep.MutVerB = gm.Items[1].MutationVersion
	if rep.FinalA != 875 || rep.FinalB != 425 || rep.FinalSum != 1300 || rep.MutVerA != rep.TransferVersion || rep.MutVerB != rep.TransferVersion {
		return rep, fmt.Errorf("post-failover balances/versions wrong: %+v", rep)
	}
	preV := rep.TransferVersion - 1
	gmPre, err := cl.GetMany(context.Background(), [][]byte{[]byte("acct:A"), []byte("acct:B")}, client.ReadOptions{Mode: client.ModeAtVersion, AtVersion: &preV})
	if err != nil || len(gmPre.Items) != 2 {
		return rep, fmt.Errorf("historical AT_VERSION %d failed: %v", preV, err)
	}
	aPre, _ := gmPre.Items[0].ValueBytes()
	bPre, _ := gmPre.Items[1].ValueBytes()
	rep.HistBeforeA, _ = client.DecodeInt64(aPre)
	rep.HistBeforeB, _ = client.DecodeInt64(bPre)

	// Restart original member and confirm convergence to common applied cut.
	if _, err := clusterctl.SendControl(ws, clusterctl.ControlRequest{Action: "restart-node", NodeID: rep.KilledLeader}, 10*time.Second); err != nil {
		return rep, fmt.Errorf("restart-node %s: %w", rep.KilledLeader, err)
	}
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
			rep.RejoinConverged = true
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !rep.RejoinConverged {
		return rep, fmt.Errorf("restarted member did not converge to %d", gm.SnapshotVersion)
	}

	_ = t0
	rep.KillMinusAckMS = tKillReq.Sub(tAck).Seconds() * 1000
	rep.ExitMinusKillMS = tExitObs.Sub(tKillReq).Seconds() * 1000
	rep.ReplayMinusKillMS = tReplayVal.Sub(tKillReq).Seconds() * 1000
	rep.FreshMinusKillMS = tFreshVal.Sub(tKillReq).Seconds() * 1000
	rep.OK = true
	return rep, nil
}
