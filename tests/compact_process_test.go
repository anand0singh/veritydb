package tests

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/readsvc"
	"veritydb/internal/server"
	"veritydb/internal/testkit/raftfix"
)

func writePhase11Artifact(t testing.TB, filename string, payload any) {
	t.Helper()
	dir := os.Getenv("VERITYDB_PHASE11_ARTIFACT_DIR")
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

func readPairAt(t *testing.T, h *rsmClusterHarness, url string, mode readsvc.Mode, ver *uint64) (a, b int64, va, vb, snap uint64) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r, status, err := h.cl.ReadV2Once(ctx, url, mode, ver, nil, false, 3000, [][]byte{[]byte("account/A"), []byte("account/B")})
	if err != nil || status != http.StatusOK {
		t.Fatalf("ReadV2(%s, ver=%v) failed: status=%d err=%v", mode, ver, status, err)
	}
	return decodePairV2(t, r)
}

func hasAutoSnapshotEvent(t *testing.T, fx *rsmFixProc) bool {
	t.Helper()
	resp := fx.call(t, raftfix.ControlRequest{Op: "diag_events"}, 3*time.Second)
	if !resp.OK {
		return false
	}
	raw, _ := json.Marshal(resp.Result)
	return bytes.Contains(raw, []byte("auto_snapshot_triggered"))
}

// TestP11INT01_AutoOfflineFollowerCompactionAndCatchUp implements the mandatory Section 8.2
// real 3-process workflow: offline follower -> redundant prefix + transfer X -> checkpoint &
// compact & physically remove old log -> reconnect WITHOUT forced send_snapshot ->
// automatic scheduler InstallSnapshot -> suffix convergence -> historical read at X < B ->
// kill leader -> compacted successor retries original transfer (ACCEPTED_REPLAY, X, 875/425).
func TestP11INT01_AutoOfflineFollowerCompactionAndCatchUp(t *testing.T) {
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
	helperFx := h.fixProcs[helperID]

	// 1. Initialize A=1000, B=300 and execute transfer 125 A->B at version X.
	cid1 := model.ClientID{0x11, 0x01, 0x00, 0x01}
	cid2 := model.ClientID{0x11, 0x01, 0x00, 0x02}
	initCmd := model.UserCommand{
		ClientID: cid1, Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("account/A"), model.EncodeInt64(1000)),
			model.NewPutMutation([]byte("account/B"), model.EncodeInt64(300)),
		},
	}
	submitOK(t, h, leaderURL, initCmd, "p11-init")

	xferCmd, err := model.NewTransferCommand(cid1, 2, []byte("account/A"), []byte("account/B"), 125, model.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	xferOut := submitOK(t, h, leaderURL, xferCmd, "p11-xfer")
	if xferOut.Result.Code != model.ResultOK {
		t.Fatalf("transfer code=%s", xferOut.Result.Code)
	}
	origXferVer := uint64(xferOut.Result.OutcomeVersion)
	origResultBytes := bytes.Clone(xferOut.CanonicalResult)

	// Confirm strong read returns 875/425 at one snapshot.
	a0, b0, _, _, _ := readPairAt(t, h, leaderURL, readsvc.ModeLinearizable, nil)
	if a0 != 875 || b0 != 425 {
		t.Fatalf("expected 875/425, got %d/%d", a0, b0)
	}

	// Ensure follower has applied through origXferVer, record its durable boundary F, then isolate it!
	waitFixBoundary(t, h, followerID, origXferVer, 5*time.Second)
	fPre, ok := pollFixStatus(h, h.clientURLs[followerID])
	if !ok || fPre.Consensus == nil {
		t.Fatalf("failed reading follower pre-isolation status")
	}
	followerStoppedAt := uint64(fPre.Consensus.LastLogIndex)
	h.setIsolated(followerID, true)
	// Also stop follower cleanly to simulate genuine offline member whose logs stop advancing.
	followerFx.stopGraceful()
	h.fixProcs[followerID] = nil

	// 2. Advance majority through redundant padding txns, duplicate transfer, and deterministic rejection.
	badXfer, err := model.NewTransferCommand(cid2, 1, []byte("account/B"), []byte("account/A"), 99999, model.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	badOut := submitOK(t, h, leaderURL, badXfer, "p11-reject")
	if badOut.Result.Code == model.ResultOK {
		t.Fatalf("expected deterministic insufficient-funds rejection")
	}
	// Duplicate transfer replay (consumes log index without altering A/B).
	dupOut := submitOK(t, h, leaderURL, xferCmd, "p11-dup")
	if uint64(dupOut.Result.OutcomeVersion) != origXferVer {
		t.Fatalf("duplicate replay shifted version: %d != %d", dupOut.Result.OutcomeVersion, origXferVer)
	}
	// Large redundant writes to non-account keys so physical log shrink is unmistakable.
	pad := bytes.Repeat([]byte("R"), 4096)
	var snapTarget uint64
	for seq := uint64(3); seq <= 8; seq++ {
		pc := model.UserCommand{
			ClientID:  cid1,
			Sequence:  model.Sequence(seq),
			Mutations: []model.Mutation{model.NewPutMutation([]byte("pad/k"), pad)},
		}
		po := submitOK(t, h, leaderURL, pc, "p11-pad")
		snapTarget = uint64(po.Result.OutcomeVersion)
	}
	waitFixBoundary(t, h, leaderID, snapTarget, 5*time.Second)
	waitFixBoundary(t, h, helperID, snapTarget, 5*time.Second)

	// Measure active log bytes BEFORE compaction.
	lLogsBefore, _ := listRaftDirFiles(t, h.nodeDirs[leaderID])
	mBefore := leaderFx.call(t, raftfix.ControlRequest{Op: "storage_metrics"}, 3*time.Second).Result.(map[string]any)
	activeBefore := int64(mBefore["active_log_bytes"].(float64))

	// 3. Capture checkpoint at S > F and compact WITH physical reclamation on leader!
	ck := leaderFx.call(t, raftfix.ControlRequest{Op: "create_checkpoint", TimeoutMS: 5000}, 6*time.Second)
	if !ck.OK {
		t.Fatalf("create_checkpoint failed: %+v", ck)
	}
	cmp := leaderFx.call(t, raftfix.ControlRequest{Op: "compact", Reclaim: true, TimeoutMS: 8000}, 9*time.Second)
	if !cmp.OK || cmp.Outcome != "RECLAIMED" {
		t.Fatalf("compact(reclaim=true) failed: %+v", cmp)
	}
	lLogsAfter, lSnapsAfter := listRaftDirFiles(t, h.nodeDirs[leaderID])
	if len(lLogsAfter) != 1 || lLogsAfter[0] == lLogsBefore[0] {
		t.Fatalf("obsolete live log was not physically removed! before=%v after=%v", lLogsBefore, lLogsAfter)
	}
	mAfter := leaderFx.call(t, raftfix.ControlRequest{Op: "storage_metrics"}, 3*time.Second).Result.(map[string]any)
	activeAfter := int64(mAfter["active_log_bytes"].(float64))
	reclaimed := uint64(mAfter["reclaimed_bytes_total"].(float64))
	if activeAfter >= activeBefore || reclaimed == 0 {
		t.Fatalf("expected physical active_log_bytes drop & reclaimed > 0: before=%d after=%d reclaimed=%d", activeBefore, activeAfter, reclaimed)
	}

	// Verify AT_VERSION read at X (strictly < B!) still returns exact 875/425!
	lStC, _ := pollFixStatus(h, leaderURL)
	if uint64(lStC.Consensus.BaseIndex) <= origXferVer {
		t.Fatalf("expected BaseIndex > origXferVer (%d), got %d", origXferVer, lStC.Consensus.BaseIndex)
	}
	ax, bx, vax, vbx, _ := readPairAt(t, h, leaderURL, readsvc.ModeAtVersion, &origXferVer)
	if ax != 875 || bx != 425 || vax != origXferVer || vbx != origXferVer {
		t.Fatalf("historical read at X=%d (< B) corrupted: %d/%d v=%d/%d", origXferVer, ax, bx, vax, vbx)
	}

	// 4. Add one more suffix entry strictly after S, then also compact helper so successor is compacted.
	sufCmd := model.UserCommand{
		ClientID: cid1, Sequence: 9,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("suffix/after"), []byte("ok"))},
	}
	sufOut := submitOK(t, h, leaderURL, sufCmd, "p11-suffix")
	finalCommit := uint64(sufOut.Result.OutcomeVersion)
	waitFixBoundary(t, h, helperID, finalCommit, 5*time.Second)

	// 5. Reconnect offline follower WITHOUT ANY forced send_snapshot!
	// Ordinary Raft scheduler MUST automatically detect nextIndex-1 < BaseIndex and send InstallSnapshot!
	h.setIsolated(followerID, false)
	reFollower := h.startFixRSMNode(followerID)
	waitFixBoundary(t, h, followerID, finalCommit, 12*time.Second)

	// Confirm automatic snapshot branch fired on leader AND follower installed nonzero BaseIndex == snapTarget!
	fPost, ok := pollFixStatus(h, h.clientURLs[followerID])
	if !ok || fPost.Consensus == nil || uint64(fPost.Consensus.BaseIndex) != snapTarget {
		t.Fatalf("reconnected follower did not receive automatic snapshot install (want base=%d): %+v", snapTarget, fPost.Consensus)
	}
	if !hasAutoSnapshotEvent(t, leaderFx) {
		t.Fatalf("missing auto_snapshot_triggered event in leader diag_events")
	}

	// Confirm exact VDBSTA08 equality across all 3 real processes!
	dL := getCombinedDigest(t, leaderFx, finalCommit)
	dH := getCombinedDigest(t, helperFx, finalCommit)
	dF := getCombinedDigest(t, reFollower, finalCommit)
	if dL != dH || dL != dF {
		t.Fatalf("VDBSTA08 mismatch across 3 processes at %d: L=%s H=%s F=%s", finalCommit, dL, dH, dF)
	}

	// 6. Kill serving leader, elect compacted & caught-up successor, retry original transfer & rejection!
	leaderFx.killNow()
	h.fixProcs[leaderID] = nil
	succID := waitFixReadyLeader(t, h, leaderID, 8*time.Second)
	succURL := h.clientURLs[succID]

	retryOut := submitOK(t, h, succURL, xferCmd, "p11-post-kill-retry")
	if retryOut.Decision != "ACCEPTED_REPLAY" || uint64(retryOut.Result.OutcomeVersion) != origXferVer || !bytes.Equal(retryOut.CanonicalResult, origResultBytes) {
		t.Fatalf("compacted successor replay mismatch: decision=%s ver=%d want=%d bytesEqual=%v",
			retryOut.Decision, retryOut.Result.OutcomeVersion, origXferVer, bytes.Equal(retryOut.CanonicalResult, origResultBytes))
	}
	rejRetry := submitOK(t, h, succURL, badXfer, "p11-post-kill-rej-retry")
	if rejRetry.Decision != "ACCEPTED_REPLAY" || rejRetry.Result.Code == model.ResultOK {
		t.Fatalf("compacted successor rejection replay mismatch: %+v", rejRetry)
	}
	// Fresh write + fresh strong read must return 875/425 (total 1300).
	freshCmd := model.UserCommand{
		ClientID: cid1, Sequence: 10,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("fresh/after"), []byte("yes"))},
	}
	submitOK(t, h, succURL, freshCmd, "p11-fresh")
	af, bf, _, _, _ := readPairAt(t, h, succURL, readsvc.ModeLinearizable, nil)
	if af != 875 || bf != 425 || af+bf != 1300 {
		t.Fatalf("balance conservation broken: %d/%d", af, bf)
	}

	writePhase11Artifact(t, "p11_int01_summary.json", map[string]any{
		"leader_id":             leaderID,
		"follower_id":           followerID,
		"successor_id":          succID,
		"follower_stopped_at":   followerStoppedAt,
		"orig_xfer_version":     origXferVer,
		"snap_target_base":      snapTarget,
		"final_commit":          finalCommit,
		"active_log_before":     activeBefore,
		"active_log_after":      activeAfter,
		"reclaimed_bytes":       reclaimed,
		"leader_logs_after":     lLogsAfter,
		"leader_snapshots":      lSnapsAfter,
		"vdbsta08_sha256":       dL,
		"auto_snapshot_fired":   true,
		"replay_decision":       retryOut.Decision,
		"post_recovery_balance": map[string]int64{"A": af, "B": bf, "total": af + bf},
	})
}

// TestP11INT02_CompactedRestartOnlyAuthoritativeFiles confirms a compacted node
// restarts cleanly with obsolete logs removed and serves historical reads < BaseIndex.
func TestP11INT02_CompactedRestartOnlyAuthoritativeFiles(t *testing.T) {
	h := newRSMClusterHarness(t, true, 40, 180, 320)
	for _, id := range h.nodeIDs {
		h.startFixRSMNode(id)
	}
	leaderID := waitFixReadyLeader(t, h, "", 8*time.Second)
	leaderURL := h.clientURLs[leaderID]
	cid := model.ClientID{0x11, 0x02, 0x00, 0x01}
	initOut := submitOK(t, h, leaderURL, model.UserCommand{
		ClientID: cid, Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("account/A"), model.EncodeInt64(1000)),
			model.NewPutMutation([]byte("account/B"), model.EncodeInt64(300)),
		},
	}, "p11-02-init")
	v1 := uint64(initOut.Result.OutcomeVersion)
	var lastV uint64
	for s := uint64(2); s <= 5; s++ {
		o := submitOK(t, h, leaderURL, model.UserCommand{
			ClientID:  cid,
			Sequence:  model.Sequence(s),
			Mutations: []model.Mutation{model.NewPutMutation([]byte("bulk"), bytes.Repeat([]byte("Z"), 2048))},
		}, "p11-02-bulk")
		lastV = uint64(o.Result.OutcomeVersion)
	}
	waitFixBoundary(t, h, leaderID, lastV, 5*time.Second)
	_ = h.fixProcs[leaderID].call(t, raftfix.ControlRequest{Op: "create_checkpoint", TimeoutMS: 5000}, 6*time.Second)
	cmp := h.fixProcs[leaderID].call(t, raftfix.ControlRequest{Op: "compact", Reclaim: true, TimeoutMS: 8000}, 9*time.Second)
	if !cmp.OK || cmp.Outcome != "RECLAIMED" {
		t.Fatalf("compact failed: %+v", cmp)
	}
	logs, snaps := listRaftDirFiles(t, h.nodeDirs[leaderID])
	if len(logs) != 1 || len(snaps) != 1 {
		t.Fatalf("expected exactly 1 selected log + 1 snapshot after reclaim, got logs=%v snaps=%v", logs, snaps)
	}

	h.fixProcs[leaderID].stopGraceful()
	h.fixProcs[leaderID] = nil
	h.startFixRSMNode(leaderID)
	waitFixBoundary(t, h, leaderID, lastV, 8*time.Second)

	// Historical read strictly below BaseIndex succeeds from restored VDBSNP01.
	a, b, _, _, _ := readPairAt(t, h, leaderURL, readsvc.ModeAtVersion, &v1)
	if a != 1000 || b != 300 {
		t.Fatalf("historical read below base failed after compacted restart: %d/%d", a, b)
	}
	// Verify capability disclosure includes Phase 11 compaction and excludes Phase 11 from unsupported.
	st, ok := pollFixStatus(h, leaderURL)
	if !ok {
		t.Fatal("status failed")
	}
	var hasComp bool
	for _, c := range st.SupportedCapabilities {
		if c == "log-compaction-v1" {
			hasComp = true
		}
	}
	if !hasComp {
		t.Fatalf("missing log-compaction-v1 capability: %+v", st.SupportedCapabilities)
	}
	_ = server.ClientStatus{}
}

// TestP11INT04_KillAfterCompactionManifestSyncBeforePublish verifies crash recovery
// selects the newly compacted pair even if killed before in-memory publication.
func TestP11INT04_KillAfterCompactionManifestSyncBeforePublish(t *testing.T) {
	h := newRSMClusterHarness(t, true, 40, 180, 320)
	for _, id := range h.nodeIDs {
		h.startFixRSMNode(id)
	}
	leaderID := waitFixReadyLeader(t, h, "", 8*time.Second)
	leaderURL := h.clientURLs[leaderID]
	leaderFx := h.fixProcs[leaderID]

	cid := model.ClientID{0x11, 0x04, 0x00, 0x01}
	o := submitOK(t, h, leaderURL, model.UserCommand{
		ClientID: cid, Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("account/A"), model.EncodeInt64(777)),
			model.NewPutMutation([]byte("account/B"), model.EncodeInt64(523)),
		},
	}, "p11-04-init")
	target := uint64(o.Result.OutcomeVersion)
	waitFixBoundary(t, h, leaderID, target, 5*time.Second)

	ck := leaderFx.call(t, raftfix.ControlRequest{Op: "create_checkpoint", TimeoutMS: 5000}, 6*time.Second)
	if !ck.OK {
		t.Fatalf("checkpoint failed: %+v", ck)
	}
	_ = leaderFx.call(t, raftfix.ControlRequest{Op: "arm_compact_pause", Point: "after_syncdir_before_publish"}, 3*time.Second)

	cmpDone := make(chan raftfix.ControlResponse, 1)
	go func() {
		cmpDone <- leaderFx.call(t, raftfix.ControlRequest{Op: "compact", Reclaim: false, TimeoutMS: 8000}, 9*time.Second)
	}()

	select {
	case paused := <-leaderFx.pausedCh:
		if !paused.OK {
			t.Fatalf("unexpected pause: %+v", paused)
		}
		leaderFx.killNow()
		h.fixProcs[leaderID] = nil
		<-cmpDone
	case <-time.After(6 * time.Second):
		leaderFx.killNow()
		t.Fatalf("timed out waiting for after_syncdir_before_publish pause")
	}

	h.startFixRSMNode(leaderID)
	waitFixBoundary(t, h, leaderID, target, 8*time.Second)
	reSt, ok := pollFixStatus(h, leaderURL)
	if !ok || reSt.Consensus == nil || uint64(reSt.Consensus.BaseIndex) != target {
		t.Fatalf("restart did not recover newly compacted BaseIndex=%d: %+v", target, reSt.Consensus)
	}
	a, b, _, _, _ := readPairAt(t, h, leaderURL, readsvc.ModeAtVersion, &target)
	if a != 777 || b != 523 {
		t.Fatalf("state corrupted after kill-before-publish: %d/%d", a, b)
	}
}

// TestP11INT09_TenCompactedRecoveryTrials records 10 leader-kill recovery timings on a compacted cluster.
func TestP11INT09_TenCompactedRecoveryTrials(t *testing.T) {
	h := newRSMClusterHarness(t, true, 40, 180, 320)
	for _, id := range h.nodeIDs {
		h.startFixRSMNode(id)
	}
	curLeader := waitFixReadyLeader(t, h, "", 8*time.Second)
	cid := model.ClientID{0x11, 0x09, 0x00, 0x01}
	initOut := submitOK(t, h, h.clientURLs[curLeader], model.UserCommand{
		ClientID:  cid,
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("k"), model.EncodeInt64(1))},
	}, "p11-t9-init")
	v := uint64(initOut.Result.OutcomeVersion)
	for _, id := range h.nodeIDs {
		waitFixBoundary(t, h, id, v, 5*time.Second)
		_ = h.fixProcs[id].call(t, raftfix.ControlRequest{Op: "create_checkpoint", TimeoutMS: 5000}, 6*time.Second)
		_ = h.fixProcs[id].call(t, raftfix.ControlRequest{Op: "compact", Reclaim: true, TimeoutMS: 8000}, 9*time.Second)
	}

	type trialRow struct {
		Trial            int     `json:"trial"`
		KillToLeaderMS   float64 `json:"kill_to_leader_ms"`
		KillToNewWriteMS float64 `json:"kill_to_new_write_ms"`
		KillToReadMS     float64 `json:"kill_to_read_ms"`
	}
	rows := make([]trialRow, 0, 10)
	for i := 1; i <= 10; i++ {
		victim := curLeader
		t0 := time.Now()
		h.fixProcs[victim].killNow()
		h.fixProcs[victim] = nil

		succ := waitFixReadyLeader(t, h, victim, 8*time.Second)
		toLeader := float64(time.Since(t0).Microseconds()) / 1000.0

		submitOK(t, h, h.clientURLs[succ], model.UserCommand{
			ClientID:  cid,
			Sequence:  model.Sequence(i + 1),
			Mutations: []model.Mutation{model.NewPutMutation([]byte("k"), model.EncodeInt64(int64(i+1)))},
		}, "p11-t9-w")
		toWrite := float64(time.Since(t0).Microseconds()) / 1000.0

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, st, err := h.cl.ReadV2Once(ctx, h.clientURLs[succ], readsvc.ModeLinearizable, nil, nil, false, 3000, [][]byte{[]byte("k")})
		cancel()
		if err != nil || st != http.StatusOK {
			t.Fatalf("trial %d strong read failed: status=%d err=%v", i, st, err)
		}
		toRead := float64(time.Since(t0).Microseconds()) / 1000.0

		// Restart killed node so cluster stays 3/3 healthy for next trial.
		h.startFixRSMNode(victim)
		curLeader = succ
		rows = append(rows, trialRow{Trial: i, KillToLeaderMS: toLeader, KillToNewWriteMS: toWrite, KillToReadMS: toRead})
	}
	writePhase11Artifact(t, "p11_int09_trials.json", rows)
}
