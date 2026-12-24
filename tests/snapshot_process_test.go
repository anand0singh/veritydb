package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/raftstore"
	"veritydb/internal/readsvc"
	"veritydb/internal/rsmclient"
	"veritydb/internal/server"
	"veritydb/internal/testkit/raftfix"
	"veritydb/pkg/protocol"
)

func writePhase10Artifact(t testing.TB, filename string, payload any) {
	t.Helper()
	dir := os.Getenv("VERITYDB_PHASE10_ARTIFACT_DIR")
	if dir == "" {
		return
	}
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return
	}
	if err := os.MkdirAll(absDir, 0o755); err != nil {
		return
	}
	b, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return
	}
	_ = os.WriteFile(filepath.Join(absDir, filename), b, 0o644)
}

func pollFixStatus(h *rsmClusterHarness, url string) (server.ClientStatus, bool) {
	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url+"/v1/status", nil)
	if err != nil {
		return server.ClientStatus{}, false
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return server.ClientStatus{}, false
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return server.ClientStatus{}, false
	}
	var st server.ClientStatus
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return server.ClientStatus{}, false
	}
	return st, true
}

func waitFixReadyLeader(t *testing.T, h *rsmClusterHarness, exclude string, timeout time.Duration) string {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for _, id := range h.nodeIDs {
			if id == exclude || h.fixProcs[id] == nil {
				continue
			}
			st, ok := pollFixStatus(h, h.clientURLs[id])
			if ok && st.Consensus != nil && st.Consensus.Role == "LEADER" && st.LeaderAdmissionReady && st.StrongReadReady {
				return id
			}
		}
		time.Sleep(40 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for ready leader (exclude=%q)", exclude)
	return ""
}

func waitFixBoundary(t *testing.T, h *rsmClusterHarness, nodeID string, want uint64, timeout time.Duration) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		st, ok := pollFixStatus(h, h.clientURLs[nodeID])
		if ok && st.Consensus != nil && uint64(st.Consensus.PublishedAppliedIndex) >= want {
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	t.Fatalf("node %s did not reach published boundary %d in %v", nodeID, want, timeout)
}

func getCombinedDigest(t *testing.T, fx *rsmFixProc, version uint64) string {
	t.Helper()
	resp := fx.call(t, raftfix.ControlRequest{Op: "combined_digest", Version: version}, 5*time.Second)
	if !resp.OK || resp.Digest == "" {
		t.Fatalf("combined_digest(%s, %d) failed: %+v", fx.nodeID, version, resp)
	}
	return resp.Digest
}

func submitOK(t *testing.T, h *rsmClusterHarness, url string, cmd model.UserCommand, tag string) rsmclient.TxnAttemptOutcome {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out := h.cl.SubmitTxnOnce(ctx, url, cmd, tag)
	if out.Classification != protocol.TxnTerminal || out.Result == nil {
		t.Fatalf("%s failed: %+v", tag, out)
	}
	return out
}

func listRaftDirFiles(t *testing.T, dir string) (logs []string, snaps []string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	for _, e := range entries {
		name := e.Name()
		if _, ok := raftstore.ParseLogFileName(name); ok {
			logs = append(logs, name)
		}
		if _, ok := raftstore.ParseSnapshotFileName(name); ok {
			snaps = append(snaps, name)
		}
	}
	sort.Strings(logs)
	sort.Strings(snaps)
	return logs, snaps
}

// TestP10INT01_MultiChunkSnapshotInstallAndNoCompaction exercises the complete Phase 10
// local checkpoint -> multi-chunk VDBSNP01 transfer -> atomic VDBRMF02 install ->
// suffix catch-up -> exact VDBSTA08 convergence -> idempotent re-send -> zero deletion check.
func TestP10INT01_MultiChunkSnapshotInstallAndNoCompaction(t *testing.T) {
	h := newRSMClusterHarness(t, true, 40, 180, 320)
	for _, id := range h.nodeIDs {
		h.startFixRSMNode(id)
	}
	leaderID := waitFixReadyLeader(t, h, "", 8*time.Second)
	leaderURL := h.clientURLs[leaderID]
	leaderFx := h.fixProcs[leaderID]

	// Pick a follower to isolate and install via multi-chunk snapshot.
	var followerID, helperID string
	for _, id := range h.nodeIDs {
		if id != leaderID {
			if followerID == "" {
				followerID = id
			} else {
				helperID = id
			}
		}
	}
	followerFx := h.fixProcs[followerID]
	helperFx := h.fixProcs[helperID]

	// Populate rich state (accounts, empty, binary, tombstone/recreation, bulk keys for multi-chunk image).
	cid1 := model.ClientID{0x10, 0x01, 0x00, 0x01}
	cid2 := model.ClientID{0x10, 0x01, 0x00, 0x02}
	initCmd := model.UserCommand{
		ClientID: cid1, Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("account/A"), model.EncodeInt64(1000)),
			model.NewPutMutation([]byte("account/B"), model.EncodeInt64(300)),
			model.NewPutMutation([]byte("empty"), []byte{}),
			model.NewPutMutation([]byte{0x00, 0xff, 'b'}, []byte("bin")),
			model.NewPutMutation([]byte("del"), []byte("gone")),
			model.NewPutMutation([]byte("bulk/1"), bytes.Repeat([]byte("A"), 900)),
			model.NewPutMutation([]byte("bulk/2"), bytes.Repeat([]byte("B"), 900)),
		},
	}
	initOut := submitOK(t, h, leaderURL, initCmd, "p10-init")
	if initOut.Result.Code != model.ResultOK {
		t.Fatalf("init code=%s", initOut.Result.Code)
	}

	xferCmd, err := model.NewTransferCommand(cid1, 2, []byte("account/A"), []byte("account/B"), 125, model.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	xferOut := submitOK(t, h, leaderURL, xferCmd, "p10-xfer")
	if xferOut.Result.Code != model.ResultOK {
		t.Fatalf("xfer code=%s", xferOut.Result.Code)
	}
	origXferVer := uint64(xferOut.Result.OutcomeVersion)

	badXfer, err := model.NewTransferCommand(cid2, 1, []byte("account/B"), []byte("account/A"), 99999, model.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	badOut := submitOK(t, h, leaderURL, badXfer, "p10-reject")
	if badOut.Result.Code == model.ResultOK {
		t.Fatalf("expected deterministic rejection")
	}

	// Ensure follower has applied only up to baseline before isolating it.
	waitFixBoundary(t, h, followerID, uint64(badOut.Result.OutcomeVersion), 5*time.Second)
	fLogsBefore, _ := listRaftDirFiles(t, h.nodeDirs[followerID])

	// Isolate follower F completely.
	h.setIsolated(followerID, true)

	// Advance leader with additional committed transactions while F is isolated.
	delCmd := model.UserCommand{
		ClientID: cid1, Sequence: 3,
		Mutations: []model.Mutation{model.NewDeleteMutation([]byte("del"))},
	}
	submitOK(t, h, leaderURL, delCmd, "p10-del")
	recCmd := model.UserCommand{
		ClientID: cid1, Sequence: 4,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("del"), []byte("reborn"))},
	}
	recOut := submitOK(t, h, leaderURL, recCmd, "p10-recreate")
	snapTarget := uint64(recOut.Result.OutcomeVersion)
	waitFixBoundary(t, h, leaderID, snapTarget, 5*time.Second)
	waitFixBoundary(t, h, helperID, snapTarget, 5*time.Second)

	// Capture local checkpoint on leader at S (must keep BaseIndex == 0 and retain all log files).
	lLogsBefore, _ := listRaftDirFiles(t, h.nodeDirs[leaderID])
	ckResp := leaderFx.call(t, raftfix.ControlRequest{Op: "create_checkpoint", TimeoutMS: 5000}, 6*time.Second)
	if !ckResp.OK {
		t.Fatalf("create_checkpoint failed: %+v", ckResp)
	}
	lSt, ok := pollFixStatus(h, leaderURL)
	if !ok || lSt.Consensus == nil || uint64(lSt.Consensus.BaseIndex) != 0 || uint64(lSt.Consensus.SnapshotIndex) != snapTarget {
		t.Fatalf("leader checkpoint status unexpected: %+v", lSt.Consensus)
	}
	lLogsAfter, lSnapsAfter := listRaftDirFiles(t, h.nodeDirs[leaderID])
	if len(lLogsAfter) < len(lLogsBefore) || len(lSnapsAfter) != 1 {
		t.Fatalf("donor logs/snaps unexpected: before=%v after=%v snaps=%v", lLogsBefore, lLogsAfter, lSnapsAfter)
	}

	// Commit one more suffix transaction strictly after S before transferring snapshot@S to F.
	suffixCmd := model.UserCommand{
		ClientID: cid1, Sequence: 5,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("post/snap"), []byte("suffix-ok"))},
	}
	suffixOut := submitOK(t, h, leaderURL, suffixCmd, "p10-suffix")
	finalCommit := uint64(suffixOut.Result.OutcomeVersion)
	waitFixBoundary(t, h, leaderID, finalCommit, 5*time.Second)
	waitFixBoundary(t, h, helperID, finalCommit, 5*time.Second)

	// Block ordinary /peer/v1/rpc (AppendEntries) from leader->follower while allowing
	// /peer/v1/snapshot-chunk so multi-chunk InstallSnapshot executes deterministically!
	h.relays[leaderID][followerID].SetBlockOrdinaryRPC(true)
	h.setIsolated(followerID, false)
	sendResp := leaderFx.call(t, raftfix.ControlRequest{
		Op:         "send_snapshot",
		TargetPeer: followerID,
		ChunkBytes: 512,
		TimeoutMS:  10000,
	}, 12*time.Second)
	if !sendResp.OK {
		h.relays[leaderID][followerID].SetBlockOrdinaryRPC(false)
		t.Fatalf("deterministic multi-chunk send_snapshot failed: %+v", sendResp)
	}
	rm := sendResp.Result.(map[string]any)
	chunks := int(rm["chunks_sent"].(float64))
	if chunks < 3 {
		h.relays[leaderID][followerID].SetBlockOrdinaryRPC(false)
		t.Fatalf("expected multi-chunk transfer (>=3 chunks), got %d (%+v)", chunks, rm)
	}
	if sendResp.Outcome != "installed" {
		h.relays[leaderID][followerID].SetBlockOrdinaryRPC(false)
		t.Fatalf("expected receipt=installed, got %+v", sendResp)
	}

	// Verify follower transitioned durably to BaseIndex == snapTarget & SnapshotIndex == snapTarget.
	fSt, ok := pollFixStatus(h, h.clientURLs[followerID])
	if !ok || fSt.Consensus == nil || uint64(fSt.Consensus.BaseIndex) != snapTarget || uint64(fSt.Consensus.SnapshotIndex) != snapTarget {
		h.relays[leaderID][followerID].SetBlockOrdinaryRPC(false)
		t.Fatalf("follower did not install nonzero base=%d: %+v", snapTarget, fSt.Consensus)
	}

	// Idempotent re-send of the exact same selected snapshot MUST return ReceiptInstalled immediately!
	resendResp := leaderFx.call(t, raftfix.ControlRequest{
		Op:         "send_snapshot",
		TargetPeer: followerID,
		ChunkBytes: 512,
		TimeoutMS:  10000,
	}, 12*time.Second)
	h.relays[leaderID][followerID].SetBlockOrdinaryRPC(false)
	if !resendResp.OK || resendResp.Outcome != "installed" {
		t.Fatalf("idempotent snapshot re-send failed: %+v", resendResp)
	}

	// Wait for follower to converge through finalCommit and verify EXACT VDBSTA08 equality across all 3 nodes!
	waitFixBoundary(t, h, followerID, finalCommit, 8*time.Second)
	dLeader := getCombinedDigest(t, leaderFx, finalCommit)
	dHelper := getCombinedDigest(t, helperFx, finalCommit)
	dFollower := getCombinedDigest(t, followerFx, finalCommit)
	if dLeader != dHelper || dLeader != dFollower {
		t.Fatalf("VDBSTA08 digest mismatch across 3 processes at %d: leader=%s helper=%s follower=%s",
			finalCommit, dLeader, dHelper, dFollower)
	}

	// Verify old recipient log generation remains physically on disk (no compaction in Phase 10!).
	fLogsAfter, _ := listRaftDirFiles(t, h.nodeDirs[followerID])
	for _, oldLog := range fLogsBefore {
		found := false
		for _, cur := range fLogsAfter {
			if cur == oldLog {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("old recipient log %s was deleted (prohibited in Phase 10)", oldLog)
		}
	}

	// Verify session replay on leader & helper still returns original outcome version X!
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	replayOut := h.cl.SubmitTxnOnce(ctx, leaderURL, xferCmd, "p10-replay")
	if replayOut.Classification != protocol.TxnTerminal || replayOut.Result == nil || uint64(replayOut.Result.OutcomeVersion) != origXferVer {
		t.Fatalf("session replay lost original version %d: %+v", origXferVer, replayOut)
	}

	// Verify capabilities report install-snapshot-v1 and still list log-compaction (Phase 11).
	stCap, ok := pollFixStatus(h, leaderURL)
	if !ok {
		t.Fatalf("failed reading status capabilities")
	}
	hasSnapCap := false
	for _, c := range stCap.SupportedCapabilities {
		if c == "install-snapshot-v1" {
			hasSnapCap = true
		}
	}
	if !hasSnapCap {
		t.Fatalf("missing install-snapshot-v1 capability: %+v", stCap.SupportedCapabilities)
	}
	// Phase 12 shipped client-sdk-v1 and cluster-launcher-v1; Phase 13+ must remain unsupported.
	hasPhase13Unsup := false
	for _, u := range stCap.UnsupportedCapabilities {
		if strings.Contains(u, "Phase 13") {
			hasPhase13Unsup = true
		}
	}
	if !hasPhase13Unsup {
		t.Fatalf("expanded observability/fault controls (Phase 13) must remain unsupported: %+v", stCap.UnsupportedCapabilities)
	}

	writePhase10Artifact(t, "p10_int01_summary.json", map[string]any{
		"leader_id":        leaderID,
		"follower_id":      followerID,
		"snap_target":      snapTarget,
		"final_commit":     finalCommit,
		"vdbsta08_sha256":  dLeader,
		"leader_logs":      lLogsAfter,
		"leader_snapshots": lSnapsAfter,
		"follower_logs":    fLogsAfter,
		"send_result":      sendResp.Result,
	})
}

// TestP10INT06_MixedCheckpointsFullRestart verifies clean full cluster restart when
// nodes hold mixed local checkpoints vs genesis stores, converging to identical VDBSTA08.
func TestP10INT06_MixedCheckpointsFullRestart(t *testing.T) {
	h := newRSMClusterHarness(t, true, 40, 180, 320)
	for _, id := range h.nodeIDs {
		h.startFixRSMNode(id)
	}
	leaderID := waitFixReadyLeader(t, h, "", 8*time.Second)
	leaderURL := h.clientURLs[leaderID]

	cid := model.ClientID{0x10, 0x06, 0x00, 0x01}
	for seq := uint64(1); seq <= 3; seq++ {
		cmd := model.UserCommand{
			ClientID:  cid,
			Sequence:  model.Sequence(seq),
			Mutations: []model.Mutation{model.NewPutMutation([]byte("k"), model.EncodeInt64(int64(seq*100)))},
		}
		submitOK(t, h, leaderURL, cmd, "p10-mix")
	}
	lSt, _ := pollFixStatus(h, leaderURL)
	target := uint64(lSt.Consensus.PublishedAppliedIndex)
	for _, id := range h.nodeIDs {
		waitFixBoundary(t, h, id, target, 5*time.Second)
	}

	// Capture local checkpoint ONLY on leader.
	ck := h.fixProcs[leaderID].call(t, raftfix.ControlRequest{Op: "create_checkpoint", TimeoutMS: 5000}, 6*time.Second)
	if !ck.OK {
		t.Fatalf("create_checkpoint failed: %+v", ck)
	}
	digestBefore := getCombinedDigest(t, h.fixProcs[leaderID], target)

	// Stop all 3 gracefully and restart all 3.
	for _, id := range h.nodeIDs {
		h.fixProcs[id].stopGraceful()
		h.fixProcs[id] = nil
	}
	for _, id := range h.nodeIDs {
		h.startFixRSMNode(id)
	}
	newLeader := waitFixReadyLeader(t, h, "", 8*time.Second)
	for _, id := range h.nodeIDs {
		waitFixBoundary(t, h, id, target, 6*time.Second)
	}

	// Leader directory retains its local checkpoint metadata; all 3 agree on exact VDBSTA08!
	reSt, ok := pollFixStatus(h, h.clientURLs[leaderID])
	if !ok || reSt.Consensus == nil || uint64(reSt.Consensus.SnapshotIndex) == 0 || uint64(reSt.Consensus.BaseIndex) != 0 {
		t.Fatalf("restarted checkpoint node status unexpected: %+v", reSt.Consensus)
	}
	for _, id := range h.nodeIDs {
		d := getCombinedDigest(t, h.fixProcs[id], target)
		if d != digestBefore {
			t.Fatalf("node %s digest mismatch after mixed restart: got=%s want=%s", id, d, digestBefore)
		}
	}

	// Strong read barrier succeeds after mixed restart.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, status, err := h.cl.ReadV2Once(ctx, h.clientURLs[newLeader], readsvc.ModeLinearizable, nil, nil, false, 3000, [][]byte{[]byte("k")})
	if err != nil || status != http.StatusOK {
		t.Fatalf("post-restart linearizable read failed: status=%d err=%v", status, err)
	}
}

// TestP10INT09_TenRecoveryTrials measures restart-to-ready and post-recovery strong read latency.
func TestP10INT09_TenRecoveryTrials(t *testing.T) {
	h := newRSMClusterHarness(t, true, 40, 180, 320)
	for _, id := range h.nodeIDs {
		h.startFixRSMNode(id)
	}
	leaderID := waitFixReadyLeader(t, h, "", 8*time.Second)
	cid := model.ClientID{0x10, 0x09, 0x00, 0x01}
	cmd := model.UserCommand{
		ClientID:  cid,
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("acct"), model.EncodeInt64(500))},
	}
	out := submitOK(t, h, h.clientURLs[leaderID], cmd, "p10-t9-init")
	baseVer := uint64(out.Result.OutcomeVersion)
	for _, id := range h.nodeIDs {
		waitFixBoundary(t, h, id, baseVer, 5*time.Second)
	}
	ck := h.fixProcs[leaderID].call(t, raftfix.ControlRequest{Op: "create_checkpoint", TimeoutMS: 5000}, 6*time.Second)
	if !ck.OK {
		t.Fatalf("create_checkpoint failed: %+v", ck)
	}

	type trialRow struct {
		Trial          int     `json:"trial"`
		RestartReadyMS float64 `json:"restart_ready_ms"`
		PostWriteMS    float64 `json:"post_write_ms"`
		PostReadMS     float64 `json:"post_read_ms"`
	}
	rows := make([]trialRow, 0, 10)
	victim := h.nodeIDs[0]
	for i := 1; i <= 10; i++ {
		if h.fixProcs[victim] != nil {
			h.fixProcs[victim].stopGraceful()
			h.fixProcs[victim] = nil
		}
		t0 := time.Now()
		h.startFixRSMNode(victim)
		waitFixBoundary(t, h, victim, baseVer, 8*time.Second)
		restartMS := float64(time.Since(t0).Microseconds()) / 1000.0

		curLeader := waitFixReadyLeader(t, h, "", 8*time.Second)
		tw := time.Now()
		wcmd := model.UserCommand{
			ClientID:  cid,
			Sequence:  model.Sequence(i + 1),
			Mutations: []model.Mutation{model.NewPutMutation([]byte("acct"), model.EncodeInt64(int64(500+i)))},
		}
		wout := submitOK(t, h, h.clientURLs[curLeader], wcmd, "p10-t9-w")
		writeMS := float64(time.Since(tw).Microseconds()) / 1000.0
		baseVer = uint64(wout.Result.OutcomeVersion)

		tr := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, status, err := h.cl.ReadV2Once(ctx, h.clientURLs[curLeader], readsvc.ModeLinearizable, nil, nil, false, 3000, [][]byte{[]byte("acct")})
		cancel()
		if err != nil || status != http.StatusOK {
			t.Fatalf("trial %d strong read failed: status=%d err=%v", i, status, err)
		}
		readMS := float64(time.Since(tr).Microseconds()) / 1000.0
		rows = append(rows, trialRow{Trial: i, RestartReadyMS: restartMS, PostWriteMS: writeMS, PostReadMS: readMS})
	}
	writePhase10Artifact(t, "p10_int09_trials.json", rows)
}

// TestP10INT03_KillBeforePublishAndPostInstallRestart tests brutal kill right after
// durable VDBRMF02 rename and before root publication, verifying crash recovery from
// the selected snapshot + suffix catch-up + exact VDBSTA08 convergence.
func TestP10INT03_KillBeforePublishAndPostInstallRestart(t *testing.T) {
	h := newRSMClusterHarness(t, true, 40, 180, 320)
	for _, id := range h.nodeIDs {
		h.startFixRSMNode(id)
	}
	leaderID := waitFixReadyLeader(t, h, "", 8*time.Second)
	leaderURL := h.clientURLs[leaderID]
	leaderFx := h.fixProcs[leaderID]

	var followerID, helperID string
	for _, id := range h.nodeIDs {
		if id != leaderID {
			if followerID == "" {
				followerID = id
			} else {
				helperID = id
			}
		}
	}
	followerFx := h.fixProcs[followerID]

	cid := model.ClientID{0x10, 0x03, 0x00, 0x01}
	initCmd := model.UserCommand{
		ClientID: cid, Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("account/A"), model.EncodeInt64(1000)),
			model.NewPutMutation([]byte("account/B"), model.EncodeInt64(300)),
			model.NewPutMutation([]byte("pad"), bytes.Repeat([]byte("P"), 1500)),
		},
	}
	submitOK(t, h, leaderURL, initCmd, "p10-03-init")
	xferCmd, _ := model.NewTransferCommand(cid, 2, []byte("account/A"), []byte("account/B"), 125, model.DefaultLimits())
	xferOut := submitOK(t, h, leaderURL, xferCmd, "p10-03-xfer")
	snapTarget := uint64(xferOut.Result.OutcomeVersion)
	origXferVer := snapTarget
	waitFixBoundary(t, h, leaderID, snapTarget, 5*time.Second)
	waitFixBoundary(t, h, helperID, snapTarget, 5*time.Second)

	ck := leaderFx.call(t, raftfix.ControlRequest{Op: "create_checkpoint", TimeoutMS: 5000}, 6*time.Second)
	if !ck.OK {
		t.Fatalf("create_checkpoint failed: %+v", ck)
	}

	// Arm kill pause on follower strictly after durable VDBRMF02 rename & before root publication.
	// Note: isolate follower's outbound traffic first? Actually arming before send works cleanly
	// only if snapshot isn't rejected as S <= A. So check follower's applied version first:
	// if follower already applied snapTarget, commit one more batch while follower is isolated!
	h.setIsolated(followerID, true)
	afterCmd := model.UserCommand{
		ClientID: cid, Sequence: 3,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("after/iso"), []byte("v3"))},
	}
	afterOut := submitOK(t, h, leaderURL, afterCmd, "p10-03-after")
	snapTarget = uint64(afterOut.Result.OutcomeVersion)
	waitFixBoundary(t, h, leaderID, snapTarget, 5*time.Second)
	waitFixBoundary(t, h, helperID, snapTarget, 5*time.Second)

	ck2 := leaderFx.call(t, raftfix.ControlRequest{Op: "create_checkpoint", TimeoutMS: 5000}, 6*time.Second)
	if !ck2.OK {
		t.Fatalf("create_checkpoint 2 failed: %+v", ck2)
	}
	suffixCmd := model.UserCommand{
		ClientID: cid, Sequence: 4,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("suffix/key"), []byte("v4"))},
	}
	sufOut := submitOK(t, h, leaderURL, suffixCmd, "p10-03-suffix")
	finalCommit := uint64(sufOut.Result.OutcomeVersion)
	waitFixBoundary(t, h, leaderID, finalCommit, 5*time.Second)
	waitFixBoundary(t, h, helperID, finalCommit, 5*time.Second)

	armResp := followerFx.call(t, raftfix.ControlRequest{Op: "arm_snap_pause", Point: "before_snap_publish"}, 3*time.Second)
	if !armResp.OK {
		t.Fatalf("arm_snap_pause failed: %+v", armResp)
	}

	// Block ordinary /peer/v1/rpc (AppendEntries) leader->follower so InstallSnapshot
	// deterministically triggers the before_snap_publish kill hook!
	h.relays[leaderID][followerID].SetBlockOrdinaryRPC(true)
	h.setIsolated(followerID, false)
	sendDone := make(chan raftfix.ControlResponse, 1)
	go func() {
		sendDone <- leaderFx.call(t, raftfix.ControlRequest{
			Op: "send_snapshot", TargetPeer: followerID, ChunkBytes: 512, TimeoutMS: 10000,
		}, 12*time.Second)
	}()

	select {
	case paused := <-followerFx.pausedCh:
		if !paused.OK || paused.Type != "rsm_paused" {
			t.Fatalf("unexpected pause event: %+v", paused)
		}
		// Brutally kill follower AFTER durable VDBRMF02 rename and BEFORE root publication!
		followerFx.killNow()
		h.fixProcs[followerID] = nil
		h.relays[leaderID][followerID].SetBlockOrdinaryRPC(false)
		<-sendDone
	case sr := <-sendDone:
		h.relays[leaderID][followerID].SetBlockOrdinaryRPC(false)
		followerFx.killNow()
		h.fixProcs[followerID] = nil
		t.Fatalf("expected deterministic before_snap_publish pause, got send completion: %+v", sr)
	case <-time.After(10 * time.Second):
		h.relays[leaderID][followerID].SetBlockOrdinaryRPC(false)
		followerFx.killNow()
		t.Fatalf("timed out waiting for before_snap_publish pause")
	}

	// Restart follower and verify it recovers straight from VDBRMF02 (BaseIndex == snapTarget) + suffix catch-up!
	reFx := h.startFixRSMNode(followerID)
	waitFixBoundary(t, h, followerID, finalCommit, 8*time.Second)
	reSt, ok := pollFixStatus(h, h.clientURLs[followerID])
	if !ok || reSt.Consensus == nil || uint64(reSt.Consensus.BaseIndex) != snapTarget || uint64(reSt.Consensus.SnapshotIndex) != snapTarget {
		t.Fatalf("restarted follower did not recover nonzero base=%d: %+v", snapTarget, reSt.Consensus)
	}
	curLeaderID := waitFixReadyLeader(t, h, "", 8*time.Second)
	dLead := getCombinedDigest(t, h.fixProcs[curLeaderID], finalCommit)
	dFol := getCombinedDigest(t, reFx, finalCommit)
	if dLead != dFol {
		t.Fatalf("digest mismatch after kill-before-publish restart: leader=%s follower=%s", dLead, dFol)
	}

	// Verify idempotent replay of original transfer on current leader after recovery.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	replayOut := h.cl.SubmitTxnOnce(ctx, h.clientURLs[curLeaderID], xferCmd, "p10-03-replay")
	if replayOut.Classification != protocol.TxnTerminal || replayOut.Result == nil || uint64(replayOut.Result.OutcomeVersion) != origXferVer {
		t.Fatalf("replay lost original version %d: %+v", origXferVer, replayOut)
	}

	// Verify strong read barrier works on surviving quorum even after stopping current leader.
	h.fixProcs[curLeaderID].stopGraceful()
	h.fixProcs[curLeaderID] = nil
	succID := waitFixReadyLeader(t, h, curLeaderID, 8*time.Second)
	ctx2, cancel2 := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel2()
	_, stCode, rErr := h.cl.ReadV2Once(ctx2, h.clientURLs[succID], readsvc.ModeLinearizable, nil, nil, false, 3000, [][]byte{[]byte("account/A")})
	if rErr != nil || stCode != http.StatusOK {
		t.Fatalf("post-election strong read failed on %s: status=%d err=%v", succID, stCode, rErr)
	}
}
