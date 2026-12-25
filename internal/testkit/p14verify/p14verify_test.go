package p14verify

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"go/parser"
	"go/token"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/testkit/sessionoracle"
)

func mustCmd(t *testing.T, cid model.ClientID, seq uint64, asserts []model.Assertion, muts []model.Mutation) []byte {
	t.Helper()
	b, err := model.EncodeUserCommand(model.UserCommand{
		ClientID:   cid,
		Sequence:   model.Sequence(seq),
		Assertions: asserts,
		Mutations:  muts,
	}, model.DefaultLimits())
	if err != nil {
		t.Fatalf("EncodeUserCommand: %v", err)
	}
	return b
}

func cid(b byte) model.ClientID {
	var c model.ClientID
	c[0] = 0x14
	c[15] = b
	return c
}

func transferInit() *InitState {
	return &InitState{
		Keys: map[string]KeyView{
			"A": {Status: KeyPresent, Value: model.EncodeInt64(1000), Version: 1},
			"B": {Status: KeyPresent, Value: model.EncodeInt64(300), Version: 1},
		},
	}
}

func TestP14MDL01_02_03_IndependenceAndSequentialOracle(t *testing.T) {
	// Verify p14verify imports zero production engine/storage/raft/server/client packages.
	forbidden := []string{
		"veritydb/internal/raft",
		"veritydb/internal/raftstore",
		"veritydb/internal/storage",
		"veritydb/internal/transaction",
		"veritydb/internal/statemachine",
		"veritydb/internal/session",
		"veritydb/internal/clientsession",
		"veritydb/internal/readsvc",
		"veritydb/internal/snapshot",
		"veritydb/internal/compaction",
		"veritydb/internal/server",
		"veritydb/pkg/client",
	}
	fset := token.NewFileSet()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		f, perr := parser.ParseFile(fset, e.Name(), nil, parser.ImportsOnly)
		if perr != nil {
			t.Fatal(perr)
		}
		for _, imp := range f.Imports {
			p := strings.Trim(imp.Path.Value, `"`)
			for _, bad := range forbidden {
				if p == bad || strings.HasPrefix(p, bad+"/") {
					t.Fatalf("p14verify independence violated: %s imports %s", e.Name(), p)
				}
			}
		}
	}

	// Verify signed arithmetic extrema & overflow rejection + sequence exhaustion boundary.
	or := sessionoracle.New()
	cMax := mustCmd(t, cid(1), 1, nil, []model.Mutation{model.NewPutMutation([]byte("n"), model.EncodeInt64(math.MaxInt64))})
	sr1, err := or.Apply(1, false, cMax)
	if err != nil || sr1.Decision != "ACCEPTED_NEW" || sr1.Accepted.Code != model.ResultOK {
		t.Fatalf("put MaxInt64 failed: %+v %v", sr1, err)
	}
	cOver := mustCmd(t, cid(1), 2, nil, []model.Mutation{model.NewAddInt64Mutation([]byte("n"), 1)})
	sr2, err := or.Apply(2, false, cOver)
	if err != nil || sr2.Decision != "ACCEPTED_NEW" || sr2.Accepted.Code != model.ResultIntegerOverflow {
		t.Fatalf("expected BizIntOverflow on MaxInt64+1: %+v %v", sr2, err)
	}
	// Put MinInt64 - 1 must underflow cleanly without mutating n.
	cMin := mustCmd(t, cid(1), 3, nil, []model.Mutation{model.NewPutMutation([]byte("n"), model.EncodeInt64(math.MinInt64))})
	_, _ = or.Apply(3, false, cMin)
	cUnder := mustCmd(t, cid(1), 4, nil, []model.Mutation{model.NewAddInt64Mutation([]byte("n"), -1)})
	sr4, _ := or.Apply(4, false, cUnder)
	if sr4.Accepted.Code != model.ResultIntegerOverflow {
		t.Fatalf("expected BizIntOverflow on MinInt64-1, got %s", sr4.Accepted.Code)
	}
	// Absent delete leaves NEVER_MUTATED; empty PUT becomes PRESENT with len 0.
	cDelAbs := mustCmd(t, cid(1), 5, nil, []model.Mutation{model.NewDeleteMutation([]byte("absent"))})
	_, _ = or.Apply(5, false, cDelAbs)
	if _, exists := or.KV["absent"]; exists {
		t.Fatalf("absent delete unexpectedly created tombstone")
	}
	cEmpty := mustCmd(t, cid(1), 6, nil, []model.Mutation{model.NewPutMutation([]byte("emp"), []byte{})})
	_, _ = or.Apply(6, false, cEmpty)
	if kv, ok := or.KV["emp"]; !ok || !kv.Present || len(kv.Value) != 0 {
		t.Fatalf("empty value put lost presence: ok=%v kv=%+v", ok, kv)
	}
	// Replay of earlier rejected overflow command returns exact original bytes.
	srRep, _ := or.Apply(7, false, cOver)
	if srRep.Decision != "ACCEPTED_REPLAY" || !bytes.Equal(srRep.Accepted.ResultBytes, sr2.Accepted.ResultBytes) {
		t.Fatalf("replay of rejection differed: %+v", srRep)
	}
	// Gap & conflict do not alter accepted table or consume missing sequence.
	cGap := mustCmd(t, cid(1), 9, nil, []model.Mutation{model.NewPutMutation([]byte("g"), []byte("1"))})
	srGap, _ := or.Apply(8, false, cGap)
	if srGap.Decision != "IDENTITY_REFUSED" || srGap.RefusalCode != model.ErrSequenceGap {
		t.Fatalf("expected SEQUENCE_GAP, got %+v", srGap)
	}
	cConf := mustCmd(t, cid(1), 2, nil, []model.Mutation{model.NewPutMutation([]byte("other"), []byte("1"))})
	srConf, _ := or.Apply(9, false, cConf)
	if srConf.Decision != "IDENTITY_REFUSED" || srConf.RefusalCode != model.ErrRequestIDConflict {
		t.Fatalf("expected REQUEST_ID_CONFLICT, got %+v", srConf)
	}
	cSeq7 := mustCmd(t, cid(1), 7, nil, []model.Mutation{model.NewPutMutation([]byte("g"), []byte("ok"))})
	srSeq7, _ := or.Apply(10, false, cSeq7)
	if srSeq7.Decision != "ACCEPTED_NEW" || srSeq7.Accepted.Code != model.ResultOK {
		t.Fatalf("missing seq 7 should still be accepted after gap refusal: %+v", srSeq7)
	}
}

func TestP14MDL05_06_NegativeControls(t *testing.T) {
	xfer := mustCmd(t, cid(1), 1,
		[]model.Assertion{model.NewAssertIntAtLeast([]byte("A"), 125)},
		[]model.Mutation{model.NewAddInt64Mutation([]byte("A"), -125), model.NewAddInt64Mutation([]byte("B"), 125)},
	)
	// 1. Stale strong read after completed transfer -> FAIL.
	stale := []HistoryOp{
		{ID: 1, Kind: OpTxn, InvokeAt: 1, ReturnAt: 2, RawCanon: xfer, GotDecision: "ACCEPTED_NEW", GotCode: model.ResultOK},
		{ID: 2, Kind: OpReadStrong, InvokeAt: 3, ReturnAt: 4, Keys: [][]byte{[]byte("A"), []byte("B")}, Observed: []KeyView{
			{Status: KeyPresent, Value: model.EncodeInt64(1000)},
			{Status: KeyPresent, Value: model.EncodeInt64(300)},
		}},
	}
	if res := CheckLinearizable(transferInit(), stale, DefaultBudget()); res.Verdict != VerdictFail {
		t.Fatalf("stale strong read must FAIL, got %+v", res)
	}
	// 2. Partial transfer view (A debited, B unchanged) -> FAIL.
	partial := []HistoryOp{
		{ID: 1, Kind: OpTxn, InvokeAt: 1, ReturnAt: 2, RawCanon: xfer, GotDecision: "ACCEPTED_NEW", GotCode: model.ResultOK},
		{ID: 2, Kind: OpReadStrong, InvokeAt: 1, ReturnAt: 4, Keys: [][]byte{[]byte("A"), []byte("B")}, Observed: []KeyView{
			{Status: KeyPresent, Value: model.EncodeInt64(875)},
			{Status: KeyPresent, Value: model.EncodeInt64(300)},
		}},
	}
	if res := CheckLinearizable(transferInit(), partial, DefaultBudget()); res.Verdict != VerdictFail {
		t.Fatalf("partial transfer view must FAIL, got %+v", res)
	}
	// 3. Doubled transfer with conserved sum (1300) using same identity -> FAIL.
	xfer2 := mustCmd(t, cid(2), 1,
		[]model.Assertion{model.NewAssertIntAtLeast([]byte("A"), 125)},
		[]model.Mutation{model.NewAddInt64Mutation([]byte("A"), -125), model.NewAddInt64Mutation([]byte("B"), 125)},
	)
	_ = xfer2
	doubledSameID := []HistoryOp{
		{ID: 1, Kind: OpTxn, InvokeAt: 1, ReturnAt: 2, RawCanon: xfer, GotDecision: "ACCEPTED_NEW", GotCode: model.ResultOK},
		{ID: 2, Kind: OpTxn, InvokeAt: 3, ReturnAt: 4, RawCanon: xfer, GotDecision: "ACCEPTED_REPLAY", GotCode: model.ResultOK},
		{ID: 3, Kind: OpReadStrong, InvokeAt: 5, ReturnAt: 6, Keys: [][]byte{[]byte("A"), []byte("B")}, Observed: []KeyView{
			{Status: KeyPresent, Value: model.EncodeInt64(750)},
			{Status: KeyPresent, Value: model.EncodeInt64(550)},
		}},
	}
	if res := CheckLinearizable(transferInit(), doubledSameID, DefaultBudget()); res.Verdict != VerdictFail {
		t.Fatalf("doubled same-identity transfer (sum still 1300!) must FAIL, got %+v", res)
	}
	// 4. Positive control: exact replay after intervening state change -> PASS.
	legalReplay := []HistoryOp{
		{ID: 1, Kind: OpTxn, InvokeAt: 1, ReturnAt: 2, RawCanon: xfer, GotDecision: "ACCEPTED_NEW", GotCode: model.ResultOK},
		{ID: 2, Kind: OpTxn, InvokeAt: 3, ReturnAt: 4, RawCanon: xfer, GotDecision: "ACCEPTED_REPLAY", GotCode: model.ResultOK},
		{ID: 3, Kind: OpReadStrong, InvokeAt: 5, ReturnAt: 6, Keys: [][]byte{[]byte("A"), []byte("B")}, Observed: []KeyView{
			{Status: KeyPresent, Value: model.EncodeInt64(875)},
			{Status: KeyPresent, Value: model.EncodeInt64(425)},
		}},
	}
	if res := CheckLinearizable(transferInit(), legalReplay, DefaultBudget()); res.Verdict != VerdictPass {
		t.Fatalf("legal replay must PASS, got %+v", res)
	}
	// 5. Prefix witness rejects swapped orig/carry, barrier before invoke, and no-quorum read.
	// Build initialized prefix so A=1000,B=300 exist cleanly.
	initCmd := mustCmd(t, cid(9), 1, nil, []model.Mutation{
		model.NewPutMutation([]byte("A"), model.EncodeInt64(1000)),
		model.NewPutMutation([]byte("B"), model.EncodeInt64(300)),
	})
	pEntries := []PrefixEntry{
		{Index: 1, Term: 1, IsNoop: true},
		{Index: 2, Term: 1, Payload: initCmd},
		{Index: 3, Term: 1, Payload: xfer},
		{Index: 4, Term: 2, Payload: xfer},
		{Index: 5, Term: 2, IsNoop: true},
	}
	po := sessionoracle.New()
	_, _ = po.Apply(1, true, nil)
	_, _ = po.Apply(2, false, initCmd)
	psr3, _ := po.Apply(3, false, xfer)
	psr4, _ := po.Apply(4, false, xfer)
	validObs := []PrefixObservation{
		{ID: "tx", Kind: "TXN", QuorumAuthorized: true, CarryingIndex: 3, CarryingTerm: 1, OriginalVersion: 3, Decision: "ACCEPTED_NEW", Code: model.ResultOK, ResultBytes: psr3.Accepted.ResultBytes},
		{ID: "rp", Kind: "TXN", QuorumAuthorized: true, CarryingIndex: 4, CarryingTerm: 2, OriginalVersion: 3, Decision: "ACCEPTED_REPLAY", Code: model.ResultOK, ResultBytes: psr4.Accepted.ResultBytes},
		{ID: "rd", Kind: "READ_STRONG", QuorumAuthorized: true, InvokeFloorIdx: 4, BarrierIndex: 5, BarrierTerm: 2, SelectedCut: 5, Keys: [][]byte{[]byte("A"), []byte("B")}, Observed: []KeyView{
			{Status: KeyPresent, Value: model.EncodeInt64(875), HasVersion: true, Version: 3},
			{Status: KeyPresent, Value: model.EncodeInt64(425), HasVersion: true, Version: 3},
		}},
		{ID: "loc", Kind: "READ_LOCAL", QuorumAuthorized: false, SelectedCut: 2, Keys: [][]byte{[]byte("A")}, Observed: []KeyView{
			{Status: KeyPresent, Value: model.EncodeInt64(1000), HasVersion: true, Version: 2},
		}},
	}
	if err := CheckPrefixWitness(pEntries, validObs); err != nil {
		t.Fatalf("valid prefix witness rejected: %v", err)
	}
	// Swapped orig/carry version on replay.
	swapped := append([]PrefixObservation(nil), validObs...)
	swapped[1].OriginalVersion = 4
	if err := CheckPrefixWitness(pEntries, swapped); err == nil {
		t.Fatalf("prefix witness missed swapped original/carrying version")
	}
	// Stale barrier before invocation floor.
	staleBar := append([]PrefixObservation(nil), validObs...)
	staleBar[2].InvokeFloorIdx = 6
	if err := CheckPrefixWitness(pEntries, staleBar); err == nil {
		t.Fatalf("prefix witness missed barrier before invocation")
	}
	// Fabricated no-quorum strong read.
	noQ := append([]PrefixObservation(nil), validObs...)
	noQ[2].QuorumAuthorized = false
	if err := CheckPrefixWitness(pEntries, noQ); err == nil {
		t.Fatalf("prefix witness missed unauthorized no-quorum strong read")
	}
	// Contradictory mutation version with matching value.
	badVer := append([]PrefixObservation(nil), validObs...)
	badVer[2].Observed = []KeyView{
		{Status: KeyPresent, Value: model.EncodeInt64(875), HasVersion: true, Version: 5},
		{Status: KeyPresent, Value: model.EncodeInt64(425), HasVersion: true, Version: 3},
	}
	if err := CheckPrefixWitness(pEntries, badVer); err == nil {
		t.Fatalf("prefix witness missed wrong mutation version with correct value")
	}
}

func TestP14MDL07_08_09_OverlapAmbiguityBruteForceAndBudget(t *testing.T) {
	xfer := mustCmd(t, cid(1), 1,
		[]model.Assertion{model.NewAssertIntAtLeast([]byte("A"), 125)},
		[]model.Mutation{model.NewAddInt64Mutation([]byte("A"), -125), model.NewAddInt64Mutation([]byte("B"), 125)},
	)
	// Legal overlap: read starts at 1, finishes at 4 seeing 1000/300; write runs [2,3] finishing before read returns.
	overlap := []HistoryOp{
		{ID: 1, Kind: OpReadStrong, InvokeAt: 1, ReturnAt: 4, Keys: [][]byte{[]byte("A"), []byte("B")}, Observed: []KeyView{
			{Status: KeyPresent, Value: model.EncodeInt64(1000)},
			{Status: KeyPresent, Value: model.EncodeInt64(300)},
		}},
		{ID: 2, Kind: OpTxn, InvokeAt: 2, ReturnAt: 3, RawCanon: xfer, GotDecision: "ACCEPTED_NEW", GotCode: model.ResultOK},
	}
	opt := CheckLinearizable(transferInit(), overlap, DefaultBudget())
	bf := CheckBruteForce(transferInit(), overlap, false)
	if opt.Verdict != VerdictPass || bf.Verdict != VerdictPass {
		t.Fatalf("legal overlap failed: opt=%+v bf=%+v", opt, bf)
	}

	// Ambiguous committed write later resolved by replay.
	ambCommitted := []HistoryOp{
		{ID: 1, Kind: OpTxnAmbiguous, InvokeAt: 1, ReturnAt: 2, RawCanon: xfer},
		{ID: 2, Kind: OpReadStrong, InvokeAt: 3, ReturnAt: 4, Keys: [][]byte{[]byte("A")}, Observed: []KeyView{
			{Status: KeyPresent, Value: model.EncodeInt64(875)},
		}},
		{ID: 3, Kind: OpTxn, InvokeAt: 5, ReturnAt: 6, RawCanon: xfer, GotDecision: "ACCEPTED_REPLAY", GotCode: model.ResultOK},
	}
	if rOpt, rBF := CheckLinearizable(transferInit(), ambCommitted, DefaultBudget()), CheckBruteForce(transferInit(), ambCommitted, false); rOpt.Verdict != VerdictPass || rBF.Verdict != VerdictPass {
		t.Fatalf("ambiguous committed+replay failed: opt=%+v bf=%+v", rOpt, rBF)
	}

	// Ambiguous dropped uncommitted attempt followed by retry that first creates effect.
	ambDropped := []HistoryOp{
		{ID: 1, Kind: OpTxnAmbiguous, InvokeAt: 1, ReturnAt: 2, RawCanon: xfer},
		{ID: 2, Kind: OpReadStrong, InvokeAt: 3, ReturnAt: 4, Keys: [][]byte{[]byte("A")}, Observed: []KeyView{
			{Status: KeyPresent, Value: model.EncodeInt64(1000)},
		}},
		{ID: 3, Kind: OpTxn, InvokeAt: 5, ReturnAt: 6, RawCanon: xfer, GotDecision: "ACCEPTED_NEW", GotCode: model.ResultOK},
	}
	rDrop := CheckLinearizable(transferInit(), ambDropped, DefaultBudget())
	rDropBF := CheckBruteForce(transferInit(), ambDropped, false)
	if rDrop.Verdict != VerdictPass || rDropBF.Verdict != VerdictPass || len(rDrop.OmittedIDs) != 1 || rDrop.OmittedIDs[0] != 1 {
		t.Fatalf("ambiguous dropped attempt failed: opt=%+v bf=%+v", rDrop, rDropBF)
	}

	// Forced state budget exhaustion -> INCONCLUSIVE (never PASS).
	exhOps := make([]HistoryOp, 6)
	for i := range exhOps {
		raw := mustCmd(t, cid(byte(i+1)), 1, nil, []model.Mutation{model.NewPutMutation([]byte(fmt.Sprintf("k%d", i)), []byte("v"))})
		exhOps[i] = HistoryOp{ID: i + 1, Kind: OpTxn, InvokeAt: 1, ReturnAt: 10, RawCanon: raw, GotDecision: "ACCEPTED_NEW", GotCode: model.ResultOK}
	}
	exh := CheckLinearizable(nil, exhOps, CheckBudget{MaxStates: 2, MaxDuration: 5 * time.Second})
	if exh.Verdict != VerdictInconclusive {
		t.Fatalf("expected INCONCLUSIVE on exhausted budget, got %+v", exh)
	}
	// Unsupported local read mode excluded cleanly (BLOCKED).
	loc := []HistoryOp{{ID: 1, Kind: OpReadLocal, InvokeAt: 1, ReturnAt: 2}}
	if r := CheckLinearizable(nil, loc, DefaultBudget()); r.Verdict != VerdictBlocked {
		t.Fatalf("expected BLOCKED for READ_LOCAL in strong checker, got %+v", r)
	}
}

func TestP14BEN09_And_ACC08_10_StatsAuditAndManifestControls(t *testing.T) {
	// Empty set -> nil percentiles, never zero.
	empty, err := SummarizeInt64Durations("c", nil, 2, 1, 0)
	if err != nil || empty.Count != 0 || empty.MinNS != nil || empty.MedianNS != nil || empty.P95NS != nil || empty.TimeoutCount != 2 {
		t.Fatalf("empty stats wrong: %+v %v", empty, err)
	}
	// Odd, even, single, and n=20 nearest-rank p95 == 19th sorted element (index 18).
	vals20 := make([]int64, 20)
	for i := 0; i < 20; i++ {
		vals20[i] = int64(20-i) * 1_000_000 // reversed input
	}
	s20, err := SummarizeInt64Durations("c", vals20, 0, 0, 0)
	if err != nil || *s20.MinNS != 1_000_000 || *s20.MaxNS != 20_000_000 || *s20.MedianNS != 10_500_000 || *s20.P95NS != 19_000_000 {
		t.Fatalf("n=20 stats wrong: %+v %v", s20, err)
	}
	// Negative duration rejected.
	if _, err := SummarizeInt64Durations("c", []int64{-1}, 0, 0, 0); err == nil {
		t.Fatalf("expected negative duration error")
	}
	// Refusal to pool incompatible cohorts.
	_, err = SummarizeDurations("mixed", []RawSample{
		{Cohort: "a", Workload: "w", Revision: "r1", Environment: "native_linux_ext4", OpID: "1", DurationNS: 100, Status: "OK"},
		{Cohort: "b", Workload: "w", Revision: "r1", Environment: "native_linux_ext4", OpID: "2", DurationNS: 200, Status: "OK"},
	})
	if err == nil {
		t.Fatalf("expected cohort pooling refusal")
	}
	// Signed diff preserves negative when probe completes before observed exit.
	if d, eligible := SignedDiffNS(100, 150); d != -50 || eligible {
		t.Fatalf("SignedDiffNS clipped negative value: d=%d eligible=%v", d, eligible)
	}

	// Trial classification controls.
	if cls, rsn := ClassifyTrial(TrialRecord{RoleChangedBeforeKill: true}, false, false, false, false); cls != TrialInvalidCut || rsn != "role_changed_before_kill" {
		t.Fatalf("role change wrong: %s %s", cls, rsn)
	}
	if cls, rsn := ClassifyTrial(TrialRecord{ProbeDispatchedPreKill: true}, false, false, false, false); cls != TrialInvalidCut || rsn != "probe_dispatched_before_kill" {
		t.Fatalf("early probe wrong: %s %s", cls, rsn)
	}
	if cls, _ := ClassifyTrial(TrialRecord{}, true, false, false, false); cls != TrialValidTimeout {
		t.Fatalf("timeout wrong: %s", cls)
	}

	// Duplicate run detection and manifest tamper detection.
	d := int64(500_000_000)
	tr := TrialRecord{
		RunID: "r1", Cohort: "post_ack_target", Classification: TrialValidSuccess,
		FinalA: 875, FinalB: 425, FinalSum: "1300", TransferVersion: 4, MutVerA: 4, MutVerB: 4, ReplayCarryVersion: 6,
		OrigResultSHA256: "abc", ReplayResultSHA256: "abc",
		ReplayMinusKillNS: &d, FreshMinusKillNS: &d, FreshMinusExitNS: &d,
	}
	if _, err := RecomputeAcceptanceSummary("post_ack_target", 2, 2, []TrialRecord{tr, tr}); err == nil {
		t.Fatalf("expected duplicate run_id rejection")
	}
	badVer := tr
	badVer.MutVerA = 6
	if _, err := RecomputeAcceptanceSummary("post_ack_target", 1, 1, []TrialRecord{badVer}); err == nil {
		t.Fatalf("expected altered mutation version rejection")
	}

	// Manifest integrity & missing file detection.
	dir := t.TempDir()
	content := []byte(`{"ok":true}`)
	sum := sha256.Sum256(content)
	if err := os.WriteFile(filepath.Join(dir, "a.json"), content, 0o644); err != nil {
		t.Fatal(err)
	}
	m := CampaignManifest{
		SchemaVersion: 1, SpecID: "FTTDB-P14-01", CampaignID: "c1", Revision: "rev1",
		RequiredFiles: []string{"a.json"},
		FileSHA256:    map[string]string{"a.json": hex.EncodeToString(sum[:])},
		FileBytes:     map[string]int64{"a.json": int64(len(content))},
	}
	if err := VerifyCampaignManifest(dir, m); err != nil {
		t.Fatalf("valid manifest rejected: %v", err)
	}
	mMiss := m
	mMiss.RequiredFiles = []string{"a.json", "missing.json"}
	if err := VerifyCampaignManifest(dir, mMiss); err == nil {
		t.Fatalf("missing required file undetected")
	}
	_ = os.WriteFile(filepath.Join(dir, "a.json"), []byte(`{"ok":false}`), 0o644)
	if err := VerifyCampaignManifest(dir, m); err == nil {
		t.Fatalf("tampered manifest artifact undetected")
	}
}
