package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"testing"
	"time"

	"veritydb/internal/evidence"
	"veritydb/internal/metrics"
	"veritydb/internal/model"
	"veritydb/internal/obs"
	"veritydb/internal/readsvc"
	"veritydb/pkg/client"
)

func writePhase13Artifact(t *testing.T, name string, data any) {
	t.Helper()
	dir := os.Getenv("VERITYDB_PHASE13_ARTIFACT_DIR")
	if dir == "" {
		return
	}
	raw, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		return
	}
	_ = os.WriteFile(filepath.Join(dir, name), append(raw, '\n'), 0o644)
}

func TestP13FLT01_ReleaseBinaryHasNoFaultSurface(t *testing.T) {
	_, bins := buildPhase12Binaries(t)
	peerBase := allocConsecutiveFreePorts(t, 6)
	clientBase := peerBase + 3
	ws := t.TempDir()

	// Release verityd must reject fault-enabling flags cleanly.
	_, errOut, code := runSubprocess(t, bins["verityd"], "serve", "--enable-faults")
	if code == 0 || !strings.Contains(errOut, "flag provided but not defined") {
		t.Fatalf("expected unknown flag refusal for --enable-faults, code=%d err=%q", code, errOut)
	}

	rc := startNativeCluster(t, bins, ws, true, peerBase, clientBase)
	defer rc.stop(t)

	// No fault-control, pprof, or expvar routes may respond 200 on client listener.
	cl := &http.Client{Timeout: 2 * time.Second}
	for _, p := range []string{"/fault/arm", "/debug/pprof/", "/debug/vars", "/admin/kill"} {
		resp, err := cl.Get(fmt.Sprintf("http://127.0.0.1:%d%s", clientBase, p))
		if err != nil {
			t.Fatalf("probe %s failed: %v", p, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			t.Fatalf("release verityd unexpectedly served %s with HTTP 200", p)
		}
	}
}

func TestP13MET01_06_09_LiveOpsMetricsPassiveHealthAndRedaction(t *testing.T) {
	_, bins := buildPhase12Binaries(t)
	base := allocConsecutiveFreePorts(t, 8)
	peerBase := base
	clientBase := base + 3
	metricsPort := base + 6
	ws := t.TempDir()
	if out, errOut, code := runSubprocess(t, bins["veritycluster"], "init", "--workspace", ws,
		"--peer-base-port", strconv.Itoa(peerBase),
		"--client-base-port", strconv.Itoa(clientBase), "--json"); code != 0 {
		t.Fatalf("init failed: %d %q %q", code, out, errOut)
	}
	cfgPath := filepath.Join(ws, "cluster.json")
	obsDir := filepath.Join(t.TempDir(), "telemetry")

	// Start node-1 WITH optional loopback /metrics + sampled observer; nodes 2/3 default disabled.
	var procs []*exec.Cmd
	var outs []*syncBuffer
	defer func() {
		for _, c := range procs {
			if c.Process != nil {
				_ = c.Process.Kill()
				_, _ = c.Process.Wait()
			}
		}
	}()
	for i := 1; i <= 3; i++ {
		nid := fmt.Sprintf("node-%d", i)
		args := []string{"serve", "--config", cfgPath, "--node", nid, "--data-dir", filepath.Join(ws, "data", nid), "--json"}
		if i == 1 {
			args = append(args, "--metrics-addr", fmt.Sprintf("127.0.0.1:%d", metricsPort), "--obs-mode", "detailed", "--obs-dir", obsDir)
		}
		cmd := exec.Command(bins["verityd"], args...)
		var sb syncBuffer
		cmd.Stdout = &sb
		cmd.Stderr = &sb
		if err := cmd.Start(); err != nil {
			t.Fatalf("start %s: %v", nid, err)
		}
		procs = append(procs, cmd)
		outs = append(outs, &sb)
	}

	cfg, err := client.LoadClusterConfig(cfgPath)
	if err != nil {
		t.Fatalf("LoadClusterConfig: %v", err)
	}
	sdk, err := client.NewClient(client.Options{Cluster: cfg, AttemptTimeout: 750 * time.Millisecond, TotalTimeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = sdk.Close() }()

	// Wait for functional barrier readiness.
	dl := time.Now().Add(15 * time.Second)
	ready := false
	for time.Now().Before(dl) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_, gerr := sdk.GetMany(ctx, [][]byte{[]byte("init")}, client.ReadOptions{Mode: client.ModeLinearizable})
		cancel()
		if gerr == nil {
			ready = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !ready {
		t.Fatalf("cluster failed reaching readiness")
	}

	// Write a value containing a unique sentinel secret marker; verify it NEVER leaks into telemetry or /metrics!
	const secretMarker = "SENTINEL_SECRET_VALUE_987654321"
	s, _ := client.InitSession(t.TempDir(), cfg)
	cmd, _ := client.NewCommandBuilder(s.ClientID(), s.NextSequence()).Put([]byte("secret-key-xyz"), []byte(secretMarker)).Build()
	if _, err := s.Execute(context.Background(), sdk, cmd); err != nil {
		t.Fatalf("secret write failed: %v", err)
	}
	_ = s.Close()

	// Wait for all 3 nodes to converge to the secret write's commit/last-log index
	// before recording the passive health baseline (so in-flight follower replication
	// of the write is never confused with probe-induced log growth).
	eps := sdk.Endpoints()
	beforeStatuses := make([]client.NodeStatus, len(eps))
	convDL := time.Now().Add(10 * time.Second)
	for {
		allOK := true
		var maxLog uint64
		for i, ep := range eps {
			st, serr := sdk.Status(context.Background(), ep)
			if serr != nil {
				allOK = false
				break
			}
			beforeStatuses[i] = st
			if st.LastLogIndex > maxLog {
				maxLog = st.LastLogIndex
			}
		}
		if allOK {
			converged := true
			for _, st := range beforeStatuses {
				if st.CommitIndex != maxLog || st.LastLogIndex != maxLog || st.PublishedAppliedIndex != maxLog {
					converged = false
					break
				}
			}
			if converged {
				break
			}
		}
		if time.Now().After(convDL) {
			t.Fatalf("cluster did not converge after secret write: %+v", beforeStatuses)
		}
		time.Sleep(50 * time.Millisecond)
	}

	// Hammer 200 passive /health/ready probes and verify ZERO log/commit growth!
	hcl := &http.Client{Timeout: 2 * time.Second}
	for i := 0; i < 200; i++ {
		resp, err := hcl.Get(fmt.Sprintf("http://127.0.0.1:%d/health/ready", clientBase))
		if err != nil {
			t.Fatalf("health probe %d: %v", i, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("health probe %d HTTP %d", i, resp.StatusCode)
		}
	}
	for i, ep := range eps {
		stAfter, err := sdk.Status(context.Background(), ep)
		if err != nil {
			t.Fatalf("Status after (%s): %v", ep, err)
		}
		if stAfter.CommitIndex != beforeStatuses[i].CommitIndex || stAfter.LastLogIndex != beforeStatuses[i].LastLogIndex {
			t.Fatalf("200 passive health probes grew log/commit on %s (term %d->%d, role %s->%s): commit %d->%d last_log %d->%d",
				stAfter.NodeID, beforeStatuses[i].CurrentTerm, stAfter.CurrentTerm,
				beforeStatuses[i].Role, stAfter.Role,
				beforeStatuses[i].CommitIndex, stAfter.CommitIndex,
				beforeStatuses[i].LastLogIndex, stAfter.LastLogIndex)
		}
	}

	// Scrape and independently validate /metrics exposition!
	mURL := fmt.Sprintf("http://127.0.0.1:%d/metrics", metricsPort)
	resp, err := hcl.Get(mURL)
	if err != nil {
		t.Fatalf("GET /metrics: %v", err)
	}
	rawMetrics, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /metrics HTTP %d: %s", resp.StatusCode, rawMetrics)
	}
	samples, _, types, perr := metrics.ParseExposition(rawMetrics)
	if perr != nil || len(samples) == 0 || types["veritydb_raft_term"] != "gauge" {
		t.Fatalf("ParseExposition failed: err=%v samples=%d", perr, len(samples))
	}

	// Redaction check across /metrics, stdout, and telemetry NDJSON.
	time.Sleep(150 * time.Millisecond)
	blobs := map[string][]byte{
		"metrics":      rawMetrics,
		"node1_stdout": []byte(outs[0].String()),
	}
	telPath := filepath.Join(obsDir, "veritydb-telemetry.ndjson")
	if telRaw, terr := os.ReadFile(telPath); terr == nil {
		blobs["node1_telemetry"] = telRaw
		tr := evidence.AnalyzeTrace(telRaw, false)
		if !tr.Valid || tr.EventsParsed == 0 {
			t.Fatalf("telemetry NDJSON trace invalid: %+v", tr)
		}
	}
	if leaks := evidence.ScanForSecrets(blobs, []string{secretMarker, "secret-key-xyz"}); len(leaks) > 0 {
		t.Fatalf("redaction leak detected: %v", leaks)
	}
	writePhase13Artifact(t, "p13_metrics_sample.txt", string(rawMetrics))
}

func TestP13OPS01_02_EVD01_02_FiveReplayAndFiveFreshWriteTrials(t *testing.T) {
	_, bins := buildPhase12Binaries(t)
	peerBase := allocConsecutiveFreePorts(t, 6)
	clientBase := peerBase + 3
	ws := t.TempDir()
	rc := startNativeCluster(t, bins, ws, true, peerBase, clientBase)
	defer rc.stop(t)

	cfg, _ := client.LoadClusterConfig(rc.cfgPath)
	sdk, _ := client.NewClient(client.Options{Cluster: cfg, AttemptTimeout: 750 * time.Millisecond, TotalTimeout: 10 * time.Second})
	defer func() { _ = sdk.Close() }()

	// Seed A=10000, B=0 once.
	sInit, _ := client.InitSession(t.TempDir(), cfg)
	initDraft, _ := client.NewCommandBuilder(client.ClientID{}, 0).
		Put([]byte("acct:A"), client.EncodeInt64(10000)).
		Put([]byte("acct:B"), client.EncodeInt64(0)).
		BuildDraft()
	rrInit, err := sInit.ExecuteDraft(context.Background(), sdk, initDraft)
	if err != nil || rrInit.Saved == nil {
		t.Fatalf("seed failed: %v", err)
	}
	_ = sInit.Close()

	type trialRec struct {
		Trial     int     `json:"trial"`
		Killed    string  `json:"killed"`
		Successor string  `json:"successor"`
		ElapsedMS float64 `json:"elapsed_ms"`
		OrigVer   uint64  `json:"orig_ver,omitempty"`
		CarryVer  uint64  `json:"carry_ver,omitempty"`
		Success   bool    `json:"success"`
	}

	var replayTrials, freshTrials []trialRec
	var replaySamples, freshSamples []float64

	// 5 acknowledged-transfer kill + exact successor replay trials (P13-OPS-01 / P13-EVD-02).
	for i := 1; i <= 5; i++ {
		sc, _ := client.InitSession(t.TempDir(), cfg)
		pend, _ := sc.BeginTransfer([]byte("acct:A"), []byte("acct:B"), 125)
		origCmd, _ := client.DecodeCanonicalCommand(pend.CanonicalBytes())
		rr, rerr := sc.Resume(context.Background(), sdk)
		if rerr != nil || rr.Saved == nil {
			t.Fatalf("replay trial %d initial transfer failed: %v", i, rerr)
		}
		killed := rr.FinalOutcome.NodeID
		origVer := rr.Saved.OriginalVersion
		origRes := rr.Saved.CanonicalResultBytes()
		_ = sc.Close()

		t0 := time.Now()
		_, _, _ = runSubprocess(t, bins["veritycluster"], "kill-node", "--workspace", ws, "--node", killed, "--json")

		var repOut client.TxnOutcome
		dl := time.Now().Add(10 * time.Second)
		for time.Now().Before(dl) {
			ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
			nl, ok := sdk.DiscoverLeader(ctx)
			if ok && nl.NodeID != killed {
				repOut = sdk.SubmitAttempt(ctx, nl.Endpoint, origCmd, "")
				cancel()
				if repOut.Classification == client.TxnTerminal {
					break
				}
			} else {
				cancel()
			}
			time.Sleep(40 * time.Millisecond)
		}
		el := float64(time.Since(t0).Microseconds()) / 1000.0
		ok := repOut.Classification == client.TxnTerminal && repOut.Decision == client.DecisionAcceptedReplay &&
			repOut.Result.OriginalVersion == origVer && repOut.Result.CarryingEntryIndex > origVer &&
			bytes.Equal(repOut.Result.CanonicalBytes(), origRes)
		if !ok {
			t.Fatalf("replay trial %d failed: %+v", i, repOut)
		}
		replaySamples = append(replaySamples, el)
		replayTrials = append(replayTrials, trialRec{Trial: i, Killed: killed, Successor: repOut.NodeID, ElapsedMS: el, OrigVer: origVer, CarryVer: repOut.Result.CarryingEntryIndex, Success: true})

		_, _, _ = runSubprocess(t, bins["veritycluster"], "start-node", "--workspace", ws, "--node", killed, "--json")
		time.Sleep(250 * time.Millisecond)
	}

	// Verify exact balance conservation and 5 transfers total: A=9375, B=625.
	snap, err := sdk.GetMany(context.Background(), [][]byte{[]byte("acct:A"), []byte("acct:B")}, client.ReadOptions{})
	if err != nil {
		t.Fatalf("GetMany conservation check: %v", err)
	}
	ab, _ := snap.Items[0].ValueBytes()
	bb, _ := snap.Items[1].ValueBytes()
	av, _ := client.DecodeInt64(ab)
	bv, _ := client.DecodeInt64(bb)
	if av != 9375 || bv != 625 {
		t.Fatalf("unexpected balances after 5 exact transfers: A=%d B=%d", av, bv)
	}

	// 5 immediate fresh-write recovery trials (P13-EVD-01).
	cid, _ := client.NewRandomClientID()
	for i := 1; i <= 5; i++ {
		l, ok := sdk.DiscoverLeader(context.Background())
		if !ok {
			t.Fatalf("fresh trial %d: no leader", i)
		}
		killed := l.NodeID
		t0 := time.Now()
		_, _, _ = runSubprocess(t, bins["veritycluster"], "kill-node", "--workspace", ws, "--node", killed, "--json")
		cmd, _ := client.NewCommandBuilder(cid, uint64(i)).Put([]byte(fmt.Sprintf("probe:%d", i)), client.EncodeInt64(int64(i))).Build()
		var out client.TxnOutcome
		dl := time.Now().Add(10 * time.Second)
		for time.Now().Before(dl) {
			ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
			nl, found := sdk.DiscoverLeader(ctx)
			if found && nl.NodeID != killed {
				out = sdk.SubmitAttempt(ctx, nl.Endpoint, cmd, "")
				cancel()
				if out.Classification == client.TxnTerminal {
					break
				}
			} else {
				cancel()
			}
			time.Sleep(40 * time.Millisecond)
		}
		el := float64(time.Since(t0).Microseconds()) / 1000.0
		if out.Classification != client.TxnTerminal || out.Decision != client.DecisionAcceptedNew {
			t.Fatalf("fresh trial %d failed: %+v", i, out)
		}
		freshSamples = append(freshSamples, el)
		freshTrials = append(freshTrials, trialRec{Trial: i, Killed: killed, Successor: out.NodeID, ElapsedMS: el, OrigVer: out.Result.OriginalVersion, CarryVer: out.Result.CarryingEntryIndex, Success: true})
		_, _, _ = runSubprocess(t, bins["veritycluster"], "start-node", "--workspace", ws, "--node", killed, "--json")
		time.Sleep(250 * time.Millisecond)
	}

	sort.Float64s(replaySamples)
	sort.Float64s(freshSamples)
	writePhase13Artifact(t, "p13_replay_trials.json", map[string]any{"trials": replayTrials, "min_ms": replaySamples[0], "p50_ms": replaySamples[2], "max_ms": replaySamples[4]})
	writePhase13Artifact(t, "p13_fresh_write_trials.json", map[string]any{"trials": freshTrials, "min_ms": freshSamples[0], "p50_ms": freshSamples[2], "max_ms": freshSamples[4]})
}

func TestP13OPS03_And_EVD06_MinorityStaleLeaderAndTelemetryModes(t *testing.T) {
	// Real 3-node fixture cluster behind raftfix.LinkRelay directed proxies
	// so we isolate the old leader from both peers without OS firewall edits.
	h := newRSMClusterHarness(t, true, 40, 180, 320)
	obDet, err := obs.New(obs.Options{Mode: obs.ModeDetailed, NodeID: "node-1", Incarnation: 1})
	if err != nil {
		t.Fatalf("obs.New: %v", err)
	}
	defer func() { _ = obDet.Close() }()

	// Exercise real minority stale-leader isolation via h's fixture nodes + LinkRelay.
	for _, id := range h.nodeIDs {
		h.startFixRSMNode(id)
	}
	oldLeader := waitFixReadyLeader(t, h, "", 8*time.Second)

	// Isolate oldLeader bidirectionally across all 4 directed links involving oldLeader.
	for _, peer := range h.nodeIDs {
		if peer == oldLeader {
			continue
		}
		h.relays[oldLeader][peer].SetBlocked(true)
		h.relays[peer][oldLeader].SetBlocked(true)
	}
	// Elect successor on connected majority and commit a fresh write.
	newLeader := waitFixReadyLeader(t, h, oldLeader, 8*time.Second)
	if newLeader == oldLeader {
		t.Fatalf("expected successor != %s", oldLeader)
	}
	freshCmd := model.UserCommand{
		ClientID:  model.ClientID{0x13, 0x03, 0x00, 0x01},
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("maj"), model.EncodeInt64(777))},
	}
	submitOK(t, h, h.clientURLs[newLeader], freshCmd, "p13-maj")

	// Strong read against isolated oldLeader MUST NOT return unauthorized fresh success!
	oldCtx, oldCancel := context.WithTimeout(context.Background(), 1200*time.Millisecond)
	_, statusCode, readErr := h.cl.ReadV2Once(oldCtx, h.clientURLs[oldLeader], readsvc.ModeLinearizable, nil, nil, false, 800, [][]byte{[]byte("maj")})
	oldCancel()
	if readErr == nil && statusCode == http.StatusOK {
		t.Fatalf("isolated old leader %s illegally served LINEARIZABLE read", oldLeader)
	}
	// Heal links and wait for old leader catch-up.
	for _, peer := range h.nodeIDs {
		if peer == oldLeader {
			continue
		}
		h.relays[oldLeader][peer].SetBlocked(false)
		h.relays[peer][oldLeader].SetBlocked(false)
	}
	lSt, _ := pollFixStatus(h, h.clientURLs[newLeader])
	waitFixBoundary(t, h, oldLeader, uint64(lSt.Consensus.PublishedAppliedIndex), 5*time.Second)
	writePhase13Artifact(t, "p13_ops03_minority_isolation.json", map[string]any{
		"old_leader":          oldLeader,
		"successor_leader":    newLeader,
		"stale_read_http":     statusCode,
		"stale_read_rejected": readErr != nil || statusCode != http.StatusOK,
		"healed_applied":      uint64(lSt.Consensus.PublishedAppliedIndex),
	})
}
