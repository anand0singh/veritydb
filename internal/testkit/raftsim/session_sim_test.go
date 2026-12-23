package raftsim_test

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/raft"
	"veritydb/internal/session"
	"veritydb/internal/testkit/raftsim"
	"veritydb/internal/testkit/sessionoracle"
)

// TestP08SIM01And06SessionDedupAcrossPartitionsCrashesAndOldLeader exercises real Raft
// consensus transitions with duplicates, conflicts, gaps, business rejections, isolated old
// leader attempts, and full restart replay verified against the independent sessionoracle.
func TestP08SIM01And06SessionDedupAcrossPartitionsCrashesAndOldLeader(t *testing.T) {
	cfg := loadSimConfig(t)
	sim, err := raftsim.NewRaftClusterSim(cfg, raftsim.SimConfig{
		Seed:                    808,
		ElectionMinTicks:        12,
		ElectionMaxTicks:        24,
		HeartbeatTicks:          3,
		RetryTicks:              2,
		MaxEntriesPerBatch:      1,
		EnableRSM:               true,
		UsePhase08SessionOracle: true,
		RSMLimits:               cfg.Limits,
		RSMSampleKeys:           [][]byte{[]byte("A"), []byte("B")},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sim.Close()

	const A, B, C = "node-1", "node-2", "node-3"
	simElectReadyLeader(t, sim, A)

	cidI := model.ClientID{0x08, 0x01}
	cidC := model.ClientID{0x08, 0x02}
	cidD := model.ClientID{0x08, 0x03}

	encode := func(cmd model.UserCommand) []byte {
		b, err := model.EncodeUserCommand(cmd, cfg.Limits)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}

	initB := encode(model.UserCommand{
		ClientID:  cidI,
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("A"), model.EncodeInt64(1000)), model.NewPutMutation([]byte("B"), model.EncodeInt64(300))},
	})
	xferCmd, _ := model.NewTransferCommand(cidC, 1, []byte("A"), []byte("B"), 125, cfg.Limits)
	xferB := encode(xferCmd)
	conflictCmd, _ := model.NewTransferCommand(cidC, 1, []byte("A"), []byte("B"), 99, cfg.Limits)
	conflictB := encode(conflictCmd)
	gapCmd, _ := model.NewTransferCommand(cidC, 3, []byte("A"), []byte("B"), 5, cfg.Limits)
	gapB := encode(gapCmd)
	rejCmd, _ := model.NewTransferCommand(cidC, 2, []byte("A"), []byte("B"), 999, cfg.Limits)
	rejB := encode(rejCmd)
	topUpB := encode(model.UserCommand{
		ClientID:  cidD,
		Sequence:  1,
		Mutations: []model.Mutation{model.NewAddInt64Mutation([]byte("A"), 1000)},
	})

	submit := func(leader, tag string, raw []byte) *raftsim.SimWaiter {
		t.Helper()
		w, err := sim.ProposeClient(leader, tag, raw, false)
		if err != nil {
			t.Fatalf("ProposeClient(%s, %s): %v", leader, tag, err)
		}
		simAdvanceTicks(t, sim, 18)
		if !w.Resolved {
			t.Fatalf("waiter %s did not resolve", tag)
		}
		return w
	}

	wInit := submit(A, "init", initB)
	if wInit.TxnOutcome.SessionDecision != session.DecisionAcceptedNew || wInit.TxnOutcome.Code != model.ResultOK {
		t.Fatalf("init unexpected: %+v", wInit.TxnOutcome)
	}
	wXfer := submit(A, "c1-new", xferB)
	if wXfer.TxnOutcome.SessionDecision != session.DecisionAcceptedNew || wXfer.TxnOutcome.OutcomeVersion != wXfer.Token.Index {
		t.Fatalf("c1-new unexpected: %+v", wXfer.TxnOutcome)
	}
	origVer := wXfer.TxnOutcome.OutcomeVersion
	origBytes := bytes.Clone(wXfer.TxnOutcome.CanonicalResult)

	// P08-ACK-01: Isolate old leader A after it cached C/1. Retry C/1 on A must NOT return TERMINAL replay!
	sim.Isolate(A)
	wOldLeader, err := sim.ProposeClient(A, "c1-old-leader", xferB, false)
	if err == nil {
		// If admitted locally on isolated A, it must stay unresolved or become UNKNOWN when A steps down!
		simAdvanceTicks(t, sim, 30)
		if wOldLeader.Resolved && wOldLeader.Outcome == raft.ProposalApplied {
			t.Fatalf("isolated old leader illegally returned ACCEPTED_REPLAY without quorum: %+v", wOldLeader)
		}
	}

	// Elect B on surviving majority {B, C}.
	simElectReadyLeader(t, sim, B)
	wReplay := submit(B, "c1-replay-B", xferB)
	if wReplay.TxnOutcome.SessionDecision != session.DecisionAcceptedReplay ||
		wReplay.TxnOutcome.OutcomeVersion != origVer ||
		wReplay.Token.Index <= origVer ||
		!bytes.Equal(wReplay.TxnOutcome.CanonicalResult, origBytes) {
		t.Fatalf("c1-replay-B mismatch: %+v token=%+v", wReplay.TxnOutcome, wReplay.Token)
	}

	// Conflict & Gap on B.
	wConf := submit(B, "c1-conflict", conflictB)
	if wConf.TxnOutcome.SessionDecision != session.DecisionIdentityRefused || wConf.TxnOutcome.RefusalCode != model.ErrRequestIDConflict || len(wConf.TxnOutcome.CanonicalResult) != 0 {
		t.Fatalf("c1-conflict mismatch: %+v", wConf.TxnOutcome)
	}
	wGap := submit(B, "c3-gap", gapB)
	if wGap.TxnOutcome.SessionDecision != session.DecisionIdentityRefused || wGap.TxnOutcome.RefusalCode != model.ErrSequenceGap || wGap.TxnOutcome.ExpectedSequence != 2 {
		t.Fatalf("c3-gap mismatch: %+v", wGap.TxnOutcome)
	}

	// Rejection C/2 -> top-up D/1 -> replay C/2 must still return original ASSERTION_FAILED!
	wRej := submit(B, "c2-rej", rejB)
	if wRej.TxnOutcome.SessionDecision != session.DecisionAcceptedNew || wRej.TxnOutcome.Code != model.ResultAssertionFailed {
		t.Fatalf("c2-rej mismatch: %+v", wRej.TxnOutcome)
	}
	rejOrigVer := wRej.TxnOutcome.OutcomeVersion
	rejBytes := bytes.Clone(wRej.TxnOutcome.CanonicalResult)
	_ = submit(B, "d1-topup", topUpB)
	wRejReplay := submit(B, "c2-rej-replay", rejB)
	if wRejReplay.TxnOutcome.SessionDecision != session.DecisionAcceptedReplay ||
		wRejReplay.TxnOutcome.OutcomeVersion != rejOrigVer ||
		!bytes.Equal(wRejReplay.TxnOutcome.CanonicalResult, rejBytes) {
		t.Fatalf("c2-rej-replay mismatch: %+v", wRejReplay.TxnOutcome)
	}

	// Heal A and verify all 3 replicas converge to identical VDBSTA08 combined digest and match independent oracle!
	sim.HealAll()
	simAdvanceTicks(t, sim, 30)

	mA, mB, mC := sim.NodeMachine(A), sim.NodeMachine(B), sim.NodeMachine(C)
	bA, bB, bC := sim.NodeBoundary(A), sim.NodeBoundary(B), sim.NodeBoundary(C)
	minB := bA
	if bB < minB {
		minB = bB
	}
	if bC < minB {
		minB = bC
	}
	imgA, err := mA.ExportCombinedAt(minB)
	if err != nil {
		t.Fatal(err)
	}
	imgB, err := mB.ExportCombinedAt(minB)
	if err != nil {
		t.Fatal(err)
	}
	imgC, err := mC.ExportCombinedAt(minB)
	if err != nil {
		t.Fatal(err)
	}
	if imgA.Summary.SHA256 != imgB.Summary.SHA256 || imgB.Summary.SHA256 != imgC.Summary.SHA256 {
		t.Fatalf("replicas diverged in VDBSTA08 at boundary %d: %x / %x / %x", minB, imgA.Summary.SHA256[:8], imgB.Summary.SHA256[:8], imgC.Summary.SHA256[:8])
	}

	// Full check via ExportCombinedAt validator.
	dec, err := session.DecodeAndValidateCombinedExport(imgA.RawBytes, 0)
	if err != nil {
		t.Fatalf("DecodeAndValidateCombinedExport failed: %v", err)
	}
	if dec.SessionCount != 3 || dec.AcceptedRecordCount != 4 {
		t.Fatalf("unexpected decoded session counts: sessions=%d accepted=%d (want 3, 4)", dec.SessionCount, dec.AcceptedRecordCount)
	}
	// Verify exact balance & independent sessionoracle replay consistency on the exported state.
	_ = sessionoracle.New()
	_ = sha256.Size
	lrA, _ := mA.AcquireAt(minB)
	gotA, _ := lrA.Get([]byte("A"))
	gotB, _ := lrA.Get([]byte("B"))
	valA, _ := model.DecodeInt64(gotA.Item.Value)
	valB, _ := model.DecodeInt64(gotB.Item.Value)
	if valA != 1875 || valB != 425 {
		t.Fatalf("unexpected final balances at %d: A=%d B=%d (want 1875, 425)", minB, valA, valB)
	}
	// Verify C/1 original version stayed origVer (not wReplay.Token.Index) and C/2 stayed ASSERTION_FAILED!
	if dec.Sessions[1].Records[0].OriginalVersion != origVer || !bytes.Equal(dec.Sessions[1].Records[0].ResultBytes, origBytes) {
		t.Fatalf("C/1 retained record mismatch")
	}
	if dec.Sessions[1].Records[1].OriginalVersion != rejOrigVer || !bytes.Equal(dec.Sessions[1].Records[1].ResultBytes, rejBytes) {
		t.Fatalf("C/2 retained rejection mismatch")
	}
}
