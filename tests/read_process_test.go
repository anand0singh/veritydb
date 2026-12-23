package tests

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/readsvc"
	"veritydb/internal/rsmclient"
	"veritydb/internal/session"
	"veritydb/internal/testkit/raftfix"
	"veritydb/internal/testkit/readoracle"
	"veritydb/pkg/protocol"
)

func writePhase09Artifact(t testing.TB, filename string, payload any) {
	t.Helper()
	dir := os.Getenv("VERITYDB_PHASE09_ARTIFACT_DIR")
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

func decodePairV2(t testing.TB, resp protocol.ReadV2Response) (a, b int64, verA, verB, snap uint64) {
	t.Helper()
	if len(resp.Items) != 2 {
		t.Fatalf("expected 2 items, got %d", len(resp.Items))
	}
	dec := func(it protocol.ReadV2ItemDTO) (int64, uint64) {
		if !it.Found || it.Value == nil {
			t.Fatalf("expected found account key, got %+v", it)
		}
		raw, err := base64.StdEncoding.DecodeString(*it.Value)
		if err != nil {
			t.Fatal(err)
		}
		v, err := model.DecodeInt64(raw)
		if err != nil {
			t.Fatal(err)
		}
		return v, uint64(it.MutationVersion)
	}
	ai, va := dec(resp.Items[0])
	bi, vb := dec(resp.Items[1])
	return ai, bi, va, vb, uint64(resp.SnapshotVersion)
}

func initAccountsAndBaseline(t testing.TB, h *rsmClusterHarness, leaderURL string) (initVer uint64, baseBarrier uint64) {
	t.Helper()
	cidInit := model.ClientID{0x09, 0x01, 0x00, 0x01}
	initCmd := model.UserCommand{
		ClientID: cidInit,
		Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("account/A"), model.EncodeInt64(1000)),
			model.NewPutMutation([]byte("account/B"), model.EncodeInt64(300)),
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out := h.cl.SubmitTxnOnce(ctx, leaderURL, initCmd, "p09-init")
	if out.Classification != protocol.TxnTerminal || out.Result == nil || out.Result.Code != model.ResultOK {
		t.Fatalf("init failed: %+v", out)
	}
	initVer = uint64(out.Result.OutcomeVersion)

	keys := [][]byte{[]byte("account/A"), []byte("account/B")}
	r, status, err := h.cl.ReadV2Once(ctx, leaderURL, readsvc.ModeLinearizable, nil, nil, false, 3000, keys)
	if err != nil || status != http.StatusOK {
		t.Fatalf("baseline strong read failed: status=%d err=%v", status, err)
	}
	a, b, va, vb, snap := decodePairV2(t, r)
	if a != 1000 || b != 300 || va != initVer || vb != initVer || snap <= initVer {
		t.Fatalf("unexpected baseline: a=%d b=%d va=%d vb=%d snap=%d initVer=%d", a, b, va, vb, snap, initVer)
	}
	return initVer, snap
}

// TestP09INT01And02_IsolatedStaleLeaderVsSuccessorWrite executes Section 7.4 on 3 real verityd processes.
func TestP09INT01And02_IsolatedStaleLeaderVsSuccessorWrite(t *testing.T) {
	h := newRSMClusterHarness(t, true, 40, 180, 320)
	h.startAllServe()
	oldLeader := h.waitReadyLeader("", 8*time.Second)
	oldLeaderID := oldLeader.NodeID
	oldLeaderURL := h.clientURLs[oldLeaderID]
	keys := [][]byte{[]byte("account/A"), []byte("account/B")}

	initVer, baseBarrier := initAccountsAndBaseline(t, h, oldLeaderURL)
	// Ensure all 3 replicas observe baseline before isolating old leader.
	for _, id := range h.nodeIDs {
		waitForBoundary(t, h.cl, h.clientURLs[id], baseBarrier, 5*time.Second)
	}

	// Isolate old leader in BOTH peer directions while keeping it alive and reachable on client port.
	h.setIsolated(oldLeaderID, true)

	// Wait for legal successor election in remaining majority.
	succ := h.waitReadyLeader(oldLeaderID, 8*time.Second)
	succURL := h.clientURLs[succ.NodeID]

	// Execute 125-unit transfer from A to B on successor -> T.
	cidXfer := model.ClientID{0x09, 0x01, 0x00, 0x02}
	xferCmd, err := model.NewTransferCommand(cidXfer, 1, []byte("account/A"), []byte("account/B"), 125, model.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	xferOut := h.cl.SubmitTxnOnce(ctx, succURL, xferCmd, "p09-xfer")
	if xferOut.Classification != protocol.TxnTerminal || xferOut.Result == nil || xferOut.Result.Code != model.ResultOK {
		t.Fatalf("successor transfer failed: %+v", xferOut)
	}
	transferVer := uint64(xferOut.Result.OutcomeVersion)

	// Direct LINEARIZABLE GetMany to isolated old leader (NO redirect/retry!) MUST FAIL!
	oldCtx, oldCancel := context.WithTimeout(context.Background(), 900*time.Millisecond)
	_, oldStatus, oldErr := h.cl.ReadV2Once(oldCtx, oldLeaderURL, readsvc.ModeLinearizable, nil, nil, false, 800, keys)
	oldCancel()
	if oldErr == nil || oldStatus == http.StatusOK {
		t.Fatalf("CRITICAL SAFETY VIOLATION: isolated old leader returned HTTP %d on LINEARIZABLE read!", oldStatus)
	}

	// Separate explicit LOCAL read on isolated old leader returns coherent old 1000/300 labeled LOCAL.
	locResp, locStatus, locErr := h.cl.ReadV2Once(ctx, oldLeaderURL, readsvc.ModeLocal, nil, nil, false, 2000, keys)
	if locErr != nil || locStatus != http.StatusOK {
		t.Fatalf("LOCAL read on healthy isolated old leader failed: status=%d err=%v", locStatus, locErr)
	}
	la, lb, _, _, lSnap := decodePairV2(t, locResp)
	if la != 1000 || lb != 300 || !locResp.StaleAllowed || locResp.Barrier != nil || locResp.Mode != "LOCAL" {
		t.Fatalf("unexpected stale LOCAL response: a=%d b=%d snap=%d resp=%+v", la, lb, lSnap, locResp)
	}

	// AT_VERSION(T) and LOCAL(min=T) on lagging old leader MUST fail with VERSION_NOT_APPLIED (wait=false).
	if _, _, err := h.cl.ReadV2Once(ctx, oldLeaderURL, readsvc.ModeAtVersion, &transferVer, nil, false, 1000, keys); err == nil {
		t.Fatalf("lagging old leader unexpectedly served AT_VERSION(%d)", transferVer)
	}
	if _, _, err := h.cl.ReadV2Once(ctx, oldLeaderURL, readsvc.ModeLocal, nil, &transferVer, false, 1000, keys); err == nil {
		t.Fatalf("lagging old leader unexpectedly served LOCAL(min=%d)", transferVer)
	}

	// P09-INT-02: LINEARIZABLE on successor sees 875/425, mutation versions T, new barrier B > T.
	succStrong, sStatus, sErr := h.cl.ReadV2Once(ctx, succURL, readsvc.ModeLinearizable, nil, &transferVer, false, 3000, keys)
	if sErr != nil || sStatus != http.StatusOK {
		t.Fatalf("successor strong read failed: status=%d err=%v", sStatus, sErr)
	}
	sa, sb, sva, svb, sSnap := decodePairV2(t, succStrong)
	if sa != 875 || sb != 425 || sva != transferVer || svb != transferVer || sSnap <= transferVer {
		t.Fatalf("unexpected successor strong read: a=%d b=%d va=%d vb=%d snap=%d T=%d", sa, sb, sva, svb, sSnap, transferVer)
	}

	// AT_VERSION(T) on successor returns exact historical cut T.
	atResp, atStatus, atErr := h.cl.ReadV2Once(ctx, succURL, readsvc.ModeAtVersion, &transferVer, nil, false, 2000, keys)
	if atErr != nil || atStatus != http.StatusOK {
		t.Fatalf("AT_VERSION(T) failed: status=%d err=%v", atStatus, atErr)
	}
	aa, ab, _, _, aSnap := decodePairV2(t, atResp)
	if aa != 875 || ab != 425 || aSnap != transferVer {
		t.Fatalf("unexpected AT_VERSION(T): a=%d b=%d snap=%d T=%d", aa, ab, aSnap, transferVer)
	}

	// Heal partition and verify all 3 converge to the same committed boundary with identical state!
	h.healAll()
	for _, id := range h.nodeIDs {
		waitForBoundary(t, h.cl, h.clientURLs[id], sSnap, 8*time.Second)
	}
	// Verify cross-replica exact-cut equivalence at transferVer (P09-REC-09).
	for _, id := range h.nodeIDs {
		r, st, err := h.cl.ReadV2Once(ctx, h.clientURLs[id], readsvc.ModeAtVersion, &transferVer, nil, false, 2000, keys)
		if err != nil || st != http.StatusOK {
			t.Fatalf("post-heal AT_VERSION(%d) on %s failed: %d %v", transferVer, id, st, err)
		}
		ra, rb, _, _, _ := decodePairV2(t, r)
		if ra != 875 || rb != 425 {
			t.Fatalf("replica %s mismatch at %d: %d/%d", id, transferVer, ra, rb)
		}
	}

	writePhase09Artifact(t, "p09-int-01-02-stale-leader.json", map[string]any{
		"old_leader_id":             oldLeaderID,
		"old_leader_term_init":      oldLeader.CurrentTerm,
		"successor_id":              succ.NodeID,
		"successor_term":            succ.CurrentTerm,
		"init_version":              initVer,
		"baseline_barrier":          baseBarrier,
		"transfer_version":          transferVer,
		"old_leader_strong_status":  oldStatus,
		"old_leader_strong_err":     oldErr.Error(),
		"old_leader_local_a":        la,
		"old_leader_local_b":        lb,
		"old_leader_local_snapshot": lSnap,
		"successor_strong_a":        sa,
		"successor_strong_b":        sb,
		"successor_strong_barrier":  sSnap,
	})
}

// TestP09INT03_MajorityAndNoQuorum verifies 2/3 majority serves strong reads while 1/3 refuses.
func TestP09INT03_MajorityAndNoQuorum(t *testing.T) {
	h := newRSMClusterHarness(t, false, 40, 180, 320)
	h.startAllServe()
	leader := h.waitReadyLeader("", 8*time.Second)
	initAccountsAndBaseline(t, h, h.clientURLs[leader.NodeID])

	// Pick one follower to stop -> 2/3 majority remains healthy and serves fresh barriers.
	var follower1, follower2 string
	for _, id := range h.nodeIDs {
		if id != leader.NodeID {
			if follower1 == "" {
				follower1 = id
			} else {
				follower2 = id
			}
		}
	}
	h.serveProcs[follower1].stopGraceful()
	delete(h.serveProcs, follower1)

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	l2 := h.waitReadyLeader("", 6*time.Second)
	keys := [][]byte{[]byte("account/A"), []byte("account/B")}
	rMaj, stMaj, errMaj := h.cl.ReadV2Once(ctx, h.clientURLs[l2.NodeID], readsvc.ModeLinearizable, nil, nil, false, 3000, keys)
	if errMaj != nil || stMaj != http.StatusOK {
		t.Fatalf("2/3 majority strong read failed: %d %v", stMaj, errMaj)
	}
	if a, b, _, _, _ := decodePairV2(t, rMaj); a != 1000 || b != 300 {
		t.Fatalf("unexpected 2/3 balances: %d/%d", a, b)
	}

	// Stop second peer -> 1/3 minority MUST refuse strong read.
	h.serveProcs[follower2].stopGraceful()
	delete(h.serveProcs, follower2)
	noQCtx, noQCancel := context.WithTimeout(context.Background(), 800*time.Millisecond)
	_, noQSt, noQErr := h.cl.ReadV2Once(noQCtx, h.clientURLs[l2.NodeID], readsvc.ModeLinearizable, nil, nil, false, 700, keys)
	noQCancel()
	if noQErr == nil || noQSt == http.StatusOK {
		t.Fatalf("1/3 minority unexpectedly succeeded on strong read: status=%d", noQSt)
	}

	// Restart both stopped members -> cluster recovers without data reset.
	h.startServeNode(follower1)
	h.startServeNode(follower2)
	l3 := h.waitReadyLeader("", 10*time.Second)
	rRec, stRec, errRec := h.cl.ReadV2Once(ctx, h.clientURLs[l3.NodeID], readsvc.ModeLinearizable, nil, nil, false, 3000, keys)
	if errRec != nil || stRec != http.StatusOK {
		t.Fatalf("post-recovery strong read failed: %d %v", stRec, errRec)
	}
	if a, b, _, _, _ := decodePairV2(t, rRec); a != 1000 || b != 300 {
		t.Fatalf("unexpected recovered balances: %d/%d", a, b)
	}
}

// TestP09INT04_ApplicationLagAndExactCutRace executes Section 7.5 via real verityraftfixd -rsm subprocesses.
func TestP09INT04_ApplicationLagAndExactCutRace(t *testing.T) {
	h := newRSMClusterHarness(t, false, 40, 180, 320)
	for _, id := range h.nodeIDs {
		h.startFixRSMNode(id)
	}
	leader := h.waitReadyLeader("", 8*time.Second)
	leaderID := leader.NodeID
	leaderURL := h.clientURLs[leaderID]
	fx := h.fixProcs[leaderID]
	keys := [][]byte{[]byte("account/A"), []byte("account/B")}

	_, baseBarrier := initAccountsAndBaseline(t, h, leaderURL)

	// Part A: Pause application worker before publishing next barrier (commit >= B > applied).
	nextB := baseBarrier + 1
	if r := fx.call(t, raftfix.ControlRequest{Op: "arm_rsm_pause", Point: "before_publish", Index: nextB}, 3*time.Second); !r.OK {
		t.Fatalf("arm_rsm_pause failed: %+v", r)
	}

	readDone := make(chan struct {
		resp   protocol.ReadV2Response
		status int
		err    error
	}, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		r, st, err := h.cl.ReadV2Once(ctx, leaderURL, readsvc.ModeLinearizable, nil, nil, false, 4500, keys)
		readDone <- struct {
			resp   protocol.ReadV2Response
			status int
			err    error
		}{r, st, err}
	}()

	// Wait until application worker pauses at nextB.
	select {
	case <-fx.pausedCh:
	case <-time.After(5 * time.Second):
		t.Fatal("leader did not pause at before_publish")
	}
	// Assert read has NOT succeeded while paused (commit >= B > applied).
	select {
	case early := <-readDone:
		t.Fatalf("CRITICAL VIOLATION: strong read returned prematurely during app lag: %+v", early)
	case <-time.After(150 * time.Millisecond):
	}
	if r := fx.call(t, raftfix.ControlRequest{Op: "release_rsm_pause"}, 3*time.Second); !r.OK {
		t.Fatalf("release_rsm_pause failed: %+v", r)
	}
	res := <-readDone
	if res.err != nil || res.status != http.StatusOK || uint64(res.resp.SnapshotVersion) != nextB {
		t.Fatalf("expected strong read to succeed at %d after release, got st=%d err=%v snap=%d",
			nextB, res.status, res.err, res.resp.SnapshotVersion)
	}

	// Part B: Authorize strong read at B2, pause reader before lookup, commit conflicting transfer C > B2,
	// resume reader -> MUST return exact B2 (1000/300), NOT C (875/425)!
	b2 := nextB + 1
	if r := fx.call(t, raftfix.ControlRequest{Op: "arm_rsm_pause", Point: "after_barrier_auth_before_lookup", Index: b2}, 3*time.Second); !r.OK {
		t.Fatalf("arm_rsm_pause after_barrier_auth_before_lookup failed: %+v", r)
	}
	pausedDone := make(chan struct {
		resp   protocol.ReadV2Response
		status int
		err    error
	}, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
		defer cancel()
		r, st, err := h.cl.ReadV2Once(ctx, leaderURL, readsvc.ModeLinearizable, nil, nil, false, 5500, keys)
		pausedDone <- struct {
			resp   protocol.ReadV2Response
			status int
			err    error
		}{r, st, err}
	}()

	select {
	case <-fx.pausedCh:
	case <-time.After(5 * time.Second):
		t.Fatal("reader did not pause at after_barrier_auth_before_lookup")
	}

	// Commit conflicting transfer C > B2 while reader is paused!
	cid := model.ClientID{0x09, 0x04, 0x00, 0x01}
	xfer, err := model.NewTransferCommand(cid, 1, []byte("account/A"), []byte("account/B"), 125, model.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	wCtx, wCancel := context.WithTimeout(context.Background(), 4*time.Second)
	xferOut := h.cl.SubmitTxnOnce(wCtx, leaderURL, xfer, "p09-overlap-write")
	wCancel()
	if xferOut.Classification != protocol.TxnTerminal || xferOut.Result == nil || xferOut.Result.Code != model.ResultOK {
		t.Fatalf("overlapping write failed while reader paused: %+v", xferOut)
	}
	cVer := uint64(xferOut.Result.OutcomeVersion)
	if cVer <= b2 {
		t.Fatalf("expected overlapping write C=%d > B2=%d", cVer, b2)
	}

	if r := fx.call(t, raftfix.ControlRequest{Op: "release_rsm_pause"}, 3*time.Second); !r.OK {
		t.Fatalf("release_rsm_pause failed: %+v", r)
	}
	oldView := <-pausedDone
	if oldView.err != nil || oldView.status != http.StatusOK || uint64(oldView.resp.SnapshotVersion) != b2 {
		t.Fatalf("expected exact B2=%d, got st=%d err=%v snap=%d", b2, oldView.status, oldView.err, oldView.resp.SnapshotVersion)
	}
	oa, ob, _, _, _ := decodePairV2(t, oldView.resp)
	if oa != 1000 || ob != 300 {
		t.Fatalf("reader leaked newer write C=%d into cut B2=%d: got %d/%d", cVer, b2, oa, ob)
	}

	// Subsequent nonoverlapping strong read MUST observe 875/425!
	fCtx, fCancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer fCancel()
	fresh, fSt, fErr := h.cl.ReadV2Once(fCtx, leaderURL, readsvc.ModeLinearizable, nil, nil, false, 3000, keys)
	if fErr != nil || fSt != http.StatusOK {
		t.Fatalf("post-overlap strong read failed: %d %v", fSt, fErr)
	}
	fa, fb, fva, fvb, fSnap := decodePairV2(t, fresh)
	if fa != 875 || fb != 425 || fva != cVer || fvb != cVer || fSnap <= cVer {
		t.Fatalf("post-overlap read mismatch: a=%d b=%d va=%d vb=%d snap=%d C=%d", fa, fb, fva, fvb, fSnap, cVer)
	}

	// Confirm bounded linearizability checker accepts this overlapping read/write history!
	initCmd := model.UserCommand{
		ClientID: model.ClientID{0x09, 0x01, 0x00, 0x01}, Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("account/A"), model.EncodeInt64(1000)),
			model.NewPutMutation([]byte("account/B"), model.EncodeInt64(300)),
		},
	}
	initRaw, _ := model.EncodeUserCommand(initCmd, model.DefaultLimits())
	xferRaw, _ := model.EncodeUserCommand(xfer, model.DefaultLimits())
	ops := []readoracle.HistoryOp{
		{ID: 1, Kind: readoracle.OpTxn, InvokeAt: 1, ReturnAt: 2, Cmd: initCmd, RawCanon: initRaw, GotDecision: "ACCEPTED_NEW", GotCode: model.ResultOK},
		{ID: 2, Kind: readoracle.OpReadStrong, InvokeAt: 3, ReturnAt: 6, Keys: keys, Observed: []readoracle.ObservedKeyValue{
			{Found: true, Value: model.EncodeInt64(1000)},
			{Found: true, Value: model.EncodeInt64(300)},
		}},
		{ID: 3, Kind: readoracle.OpTxn, InvokeAt: 4, ReturnAt: 5, Cmd: xfer, RawCanon: xferRaw, GotDecision: "ACCEPTED_NEW", GotCode: model.ResultOK},
		{ID: 4, Kind: readoracle.OpReadStrong, InvokeAt: 7, ReturnAt: 8, Keys: keys, Observed: []readoracle.ObservedKeyValue{
			{Found: true, Value: model.EncodeInt64(875)},
			{Found: true, Value: model.EncodeInt64(425)},
		}},
	}
	chk := readoracle.CheckLinearizability(ops, 5000)
	if chk.Status != readoracle.StatusPass {
		t.Fatalf("linearizability checker rejected legitimate overlap: %+v", chk)
	}
}

// TestP09INT06And07_KillLeaderRetryFullRestartAndBarrierReplay verifies Phase 08 retry + strong min=T + full 3-node restart.
func TestP09INT06And07_KillLeaderRetryFullRestartAndBarrierReplay(t *testing.T) {
	h := newRSMClusterHarness(t, false, 40, 180, 320)
	h.startAllServe()
	leader := h.waitReadyLeader("", 8*time.Second)
	keys := [][]byte{[]byte("account/A"), []byte("account/B")}
	initAccountsAndBaseline(t, h, h.clientURLs[leader.NodeID])

	cid := model.ClientID{0x09, 0x06, 0x00, 0x01}
	xfer, err := model.NewTransferCommand(cid, 1, []byte("account/A"), []byte("account/B"), 125, model.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	out := h.cl.SubmitTxnOnce(ctx, h.clientURLs[leader.NodeID], xfer, "p09-k-1")
	cancel()
	if out.Classification != protocol.TxnTerminal || out.Result == nil || out.Result.Code != model.ResultOK {
		t.Fatalf("transfer failed: %+v", out)
	}
	origT := uint64(out.Result.OutcomeVersion)
	origBytes := bytes.Clone(out.CanonicalResult)

	// Kill acknowledged leader immediately.
	killedID := leader.NodeID
	h.serveProcs[killedID].killAndWait()
	delete(h.serveProcs, killedID)

	succ := h.waitReadyLeader(killedID, 8*time.Second)
	succURL := h.clientURLs[succ.NodeID]

	// Retry identical transfer on successor -> ACCEPTED_REPLAY with identical VDBRES01 bytes and original T!
	rCtx, rCancel := context.WithTimeout(context.Background(), 5*time.Second)
	replay := h.cl.SubmitTxnOnce(rCtx, succURL, xfer, "p09-k-retry")
	if replay.Classification != protocol.TxnTerminal || replay.Decision != session.DecisionAcceptedReplay ||
		!bytes.Equal(replay.CanonicalResult, origBytes) || uint64(replay.Result.OutcomeVersion) != origT {
		rCancel()
		t.Fatalf("unexpected retry outcome: %+v", replay)
	}
	// Strong GetMany with min_version=T -> fresh barrier > carrying index, single transfer effect (875/425, mutVer=T).
	strongResp, sSt, sErr := h.cl.ReadV2Once(rCtx, succURL, readsvc.ModeLinearizable, nil, &origT, false, 3000, keys)
	rCancel()
	if sErr != nil || sSt != http.StatusOK {
		t.Fatalf("strong min=T read failed: %d %v", sSt, sErr)
	}
	sa, sb, sva, svb, sSnap := decodePairV2(t, strongResp)
	if sa != 875 || sb != 425 || sva != origT || svb != origT || sSnap <= uint64(replay.Result.CarryingEntryIndex) {
		t.Fatalf("unexpected post-retry strong read: a=%d b=%d va=%d vb=%d snap=%d carry=%d T=%d",
			sa, sb, sva, svb, sSnap, replay.Result.CarryingEntryIndex, origT)
	}

	// P09-INT-07 / P09-REC-03: Full 3-node stop and restart with compatible durable directories.
	h.stopAll()
	h.startAllServe()
	postLeader := h.waitReadyLeader("", 10*time.Second)
	postCtx, postCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer postCancel()
	postResp, pSt, pErr := h.cl.ReadV2Once(postCtx, h.clientURLs[postLeader.NodeID], readsvc.ModeLinearizable, nil, &sSnap, true, 4000, keys)
	if pErr != nil || pSt != http.StatusOK {
		t.Fatalf("post-restart strong read failed: %d %v", pSt, pErr)
	}
	pa, pb, pva, pvb, pSnap := decodePairV2(t, postResp)
	if pa != 875 || pb != 425 || pva != origT || pvb != origT || pSnap <= sSnap {
		t.Fatalf("post-restart mismatch: a=%d b=%d va=%d vb=%d snap=%d prev=%d", pa, pb, pva, pvb, pSnap, sSnap)
	}
}

// TestP09INT09_ReadAndWriteRecoveryTrials measures 10 real post-kill strong-read recovery trials.
func TestP09INT09_ReadAndWriteRecoveryTrials(t *testing.T) {
	const numTrials = 10
	type trial struct {
		Trial            int     `json:"trial"`
		KillToReadOKMS   float64 `json:"kill_to_read_ok_ms"`
		KillToWriteOKMS  float64 `json:"kill_to_write_ok_ms"`
		ReadBarrierIndex uint64  `json:"read_barrier_index"`
		OK               bool    `json:"ok"`
	}
	trials := make([]trial, 0, numTrials)
	var readMS, writeMS []float64
	keys := [][]byte{[]byte("account/A"), []byte("account/B")}

	for i := 0; i < numTrials; i++ {
		h := newRSMClusterHarness(t, false, 35, 150, 260)
		h.startAllServe()
		leader := h.waitReadyLeader("", 8*time.Second)
		initAccountsAndBaseline(t, h, h.clientURLs[leader.NodeID])

		killStart := time.Now()
		h.serveProcs[leader.NodeID].killAndWait()
		delete(h.serveProcs, leader.NodeID)

		var remURLs []string
		for _, id := range h.nodeIDs {
			if id != leader.NodeID {
				remURLs = append(remURLs, h.clientURLs[id])
			}
		}
		rCtx, rCancel := context.WithTimeout(context.Background(), 6*time.Second)
		resp, err := h.cl.GetMany(rCtx, remURLs, keys, rsmclient.ReadV2Options{Timeout: 5 * time.Second})
		rCancel()
		if err != nil {
			h.stopAll()
			t.Fatalf("trial %d strong read recovery failed: %v", i+1, err)
		}
		rDur := float64(time.Since(killStart).Microseconds()) / 1000.0
		readMS = append(readMS, rDur)

		// Separate fresh-write trial measurement from ready successor.
		wStart := time.Now()
		cid := model.ClientID{0x09, 0x09, byte(i + 1)}
		cmd := model.UserCommand{
			ClientID:  cid,
			Sequence:  1,
			Mutations: []model.Mutation{model.NewPutMutation([]byte("trial"), model.EncodeInt64(int64(i+1)))},
		}
		succ := h.waitReadyLeader(leader.NodeID, 5*time.Second)
		wCtx, wCancel := context.WithTimeout(context.Background(), 4*time.Second)
		wOut := h.cl.SubmitTxnOnce(wCtx, h.clientURLs[succ.NodeID], cmd, "p09-w")
		wCancel()
		if wOut.Classification != protocol.TxnTerminal || wOut.Result == nil || wOut.Result.Code != model.ResultOK {
			h.stopAll()
			t.Fatalf("trial %d fresh write failed: %+v", i+1, wOut)
		}
		wDur := float64(time.Since(wStart).Microseconds()) / 1000.0
		writeMS = append(writeMS, wDur)

		trials = append(trials, trial{
			Trial:            i + 1,
			KillToReadOKMS:   rDur,
			KillToWriteOKMS:  wDur,
			ReadBarrierIndex: uint64(resp.SnapshotVersion),
			OK:               true,
		})
		h.stopAll()
	}

	sort.Float64s(readMS)
	sort.Float64s(writeMS)
	writePhase09Artifact(t, "p09-int-09-recovery-trials.json", map[string]any{
		"num_trials":             numTrials,
		"kill_to_read_ok_min_ms": readMS[0],
		"kill_to_read_ok_med_ms": readMS[len(readMS)/2],
		"kill_to_read_ok_max_ms": readMS[len(readMS)-1],
		"post_read_write_min_ms": writeMS[0],
		"post_read_write_med_ms": writeMS[len(writeMS)/2],
		"post_read_write_max_ms": writeMS[len(writeMS)-1],
		"trials":                 trials,
	})
}
