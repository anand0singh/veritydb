package session_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/session"
	"veritydb/internal/storage/mvcc"
	"veritydb/internal/transaction"
)

func makeCID(b byte) model.ClientID {
	var id model.ClientID
	id[0] = 0x10
	id[15] = b
	return id
}

func makeFP(tag string) model.Fingerprint {
	return sha256.Sum256([]byte(tag))
}

func mustEncodeRes(t *testing.T, ar session.AcceptedResult) []byte {
	t.Helper()
	b, err := session.EncodeAcceptedResult(ar)
	if err != nil {
		t.Fatalf("EncodeAcceptedResult: %v", err)
	}
	return b
}

func TestP08STA02AcceptedResultGoldenBytesAndRejections(t *testing.T) {
	cid := makeCID(0xab)
	fp := makeFP("golden-ok")

	okRes := session.AcceptedResult{
		ClientID:         cid,
		Sequence:         1,
		Fingerprint:      fp,
		OriginalVersion:  3,
		Code:             model.ResultOK,
		EffectiveChanges: 2,
	}
	rawOK := mustEncodeRes(t, okRes)
	if len(rawOK) != 90 {
		t.Fatalf("got length %d, want 90", len(rawOK))
	}

	// Independently build the exact 90-byte golden vector by hand.
	want := make([]byte, 90)
	copy(want[0:8], "VDBRES01")
	binary.BigEndian.PutUint16(want[8:10], 1)
	binary.BigEndian.PutUint16(want[10:12], 0) // OK
	copy(want[12:28], cid[:])
	binary.BigEndian.PutUint64(want[28:36], 1)
	copy(want[36:68], fp[:])
	binary.BigEndian.PutUint64(want[68:76], 3)
	want[76] = 0 // none
	want[77] = 0
	binary.BigEndian.PutUint16(want[78:80], 0xffff)
	binary.BigEndian.PutUint16(want[80:82], 0)
	binary.BigEndian.PutUint16(want[82:84], 2)
	if !bytes.Equal(rawOK, want) {
		t.Fatalf("VDBRES01 OK bytes mismatch:\ngot:  %x\nwant: %x", rawOK, want)
	}
	decOK, err := session.DecodeAcceptedResult(rawOK)
	if err != nil || decOK != okRes {
		t.Fatalf("DecodeAcceptedResult(OK) got %+v err=%v", decOK, err)
	}

	// Verify all 4 deterministic failure codes round-trip cleanly with exact numeric tags.
	failures := []struct {
		codeNum   uint16
		stage     uint8
		reasonNum uint16
		ar        session.AcceptedResult
	}{
		{
			codeNum: 1, stage: 1, reasonNum: 6,
			ar: session.AcceptedResult{
				ClientID: cid, Sequence: 2, Fingerprint: makeFP("af"), OriginalVersion: 7,
				Code: model.ResultAssertionFailed, HasFailure: true,
				FailureSection: transaction.SectionAssertion, FailureIndex: 0,
				FailureReason: transaction.ReasonIntComparisonFalse, EffectiveChanges: 0,
			},
		},
		{
			codeNum: 2, stage: 2, reasonNum: 1,
			ar: session.AcceptedResult{
				ClientID: cid, Sequence: 3, Fingerprint: makeFP("ka"), OriginalVersion: 8,
				Code: model.ResultKeyAbsent, HasFailure: true,
				FailureSection: transaction.SectionMutation, FailureIndex: 1,
				FailureReason: transaction.ReasonKeyMissing, EffectiveChanges: 0,
			},
		},
		{
			codeNum: 3, stage: 2, reasonNum: 5,
			ar: session.AcceptedResult{
				ClientID: cid, Sequence: 4, Fingerprint: makeFP("ii"), OriginalVersion: 9,
				Code: model.ResultInvalidInteger, HasFailure: true,
				FailureSection: transaction.SectionMutation, FailureIndex: 0,
				FailureReason: transaction.ReasonInvalidIntegerWidth, EffectiveChanges: 0,
			},
		},
		{
			codeNum: 4, stage: 2, reasonNum: 7,
			ar: session.AcceptedResult{
				ClientID: cid, Sequence: 5, Fingerprint: makeFP("io"), OriginalVersion: 10,
				Code: model.ResultIntegerOverflow, HasFailure: true,
				FailureSection: transaction.SectionMutation, FailureIndex: 1,
				FailureReason: transaction.ReasonIntegerOverflow, EffectiveChanges: 0,
			},
		},
	}

	for _, tc := range failures {
		enc := mustEncodeRes(t, tc.ar)
		if binary.BigEndian.Uint16(enc[10:12]) != tc.codeNum || enc[76] != tc.stage || binary.BigEndian.Uint16(enc[80:82]) != tc.reasonNum {
			t.Fatalf("code=%s numeric header mismatch", tc.ar.Code)
		}
		dec, err := session.DecodeAcceptedResult(enc)
		if err != nil || dec != tc.ar {
			t.Fatalf("code=%s round-trip failed: got %+v err=%v", tc.ar.Code, dec, err)
		}
		reenc, err := session.EncodeAcceptedResult(dec)
		if err != nil || !bytes.Equal(reenc, enc) {
			t.Fatalf("code=%s re-encode bytes differ", tc.ar.Code)
		}
	}

	// Reject malformed/impossible combinations.
	corruptCases := []struct {
		name string
		mut  func([]byte)
	}{
		{"wrong_len", func(b []byte) {}},
		{"bad_magic", func(b []byte) { b[0] = 'X' }},
		{"bad_version", func(b []byte) { binary.BigEndian.PutUint16(b[8:10], 2) }},
		{"bad_code", func(b []byte) { binary.BigEndian.PutUint16(b[10:12], 99) }},
		{"zero_client", func(b []byte) { clear(b[12:28]) }},
		{"zero_seq", func(b []byte) { binary.BigEndian.PutUint64(b[28:36], 0) }},
		{"zero_orig_ver", func(b []byte) { binary.BigEndian.PutUint64(b[68:76], 0) }},
		{"reserved_77", func(b []byte) { b[77] = 1 }},
		{"reserved_89", func(b []byte) { b[89] = 1 }},
		{"ok_with_stage", func(b []byte) { b[76] = 1 }},
		{"ok_bad_pos", func(b []byte) { binary.BigEndian.PutUint16(b[78:80], 0) }},
		{"ok_with_reason", func(b []byte) { binary.BigEndian.PutUint16(b[80:82], 1) }},
		{"bad_stage", func(b []byte) { b[76] = 9 }},
		{"excess_changes", func(b []byte) { binary.BigEndian.PutUint16(b[82:84], 5000) }},
		{"ok_mismatch_fail_reason", func(b []byte) {
			binary.BigEndian.PutUint16(b[10:12], 4) // INTEGER_OVERFLOW
			b[76] = 2
			binary.BigEndian.PutUint16(b[78:80], 0)
			binary.BigEndian.PutUint16(b[80:82], 1) // wrong reason KEY_MISSING
			binary.BigEndian.PutUint16(b[82:84], 0)
		}},
		{"failure_with_changes", func(b []byte) {
			binary.BigEndian.PutUint16(b[10:12], 1)
			b[76] = 1
			binary.BigEndian.PutUint16(b[78:80], 0)
			binary.BigEndian.PutUint16(b[80:82], 6)
			binary.BigEndian.PutUint16(b[82:84], 1)
		}},
	}
	for _, cc := range corruptCases {
		buf := bytes.Clone(rawOK)
		if cc.name == "wrong_len" {
			buf = buf[:89]
		} else {
			cc.mut(buf)
		}
		if _, err := session.DecodeAcceptedResult(buf); err == nil {
			t.Errorf("corrupt case %s unexpectedly succeeded", cc.name)
		}
	}
}

func TestP08SEMNormativeSequenceAndEdgeCases(t *testing.T) {
	lim := model.DefaultLimits()
	cidI := makeCID(0x01)
	cidC := makeCID(0x02)
	cidD := makeCID(0x03)
	cidE := makeCID(0x04)

	// P08-SEM-01: Empty table, unknown C/2 is a gap without allocating.
	tbl0 := session.NewTable()
	cmdC2Gap, err := model.NewTransferCommand(cidC, 2, []byte("A"), []byte("B"), 10, lim)
	if err != nil {
		t.Fatal(err)
	}
	fpC2Gap, _ := model.CommandFingerprint(cmdC2Gap, lim)
	clGap0 := session.Classify(tbl0, cmdC2Gap, fpC2Gap, 1)
	if clGap0.Action != session.ActionRefuseGap || clGap0.ExpectedSequence != 1 || clGap0.RefusalCode != model.ErrSequenceGap {
		t.Fatalf("unknown C/2 got %+v", clGap0)
	}
	if tbl0.Stats().SessionCount != 0 {
		t.Fatalf("gap must not allocate session")
	}

	// Accept I/1 at boundary 2, C/1 at boundary 3.
	cmdI1 := model.UserCommand{
		ClientID:  cidI,
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("A"), model.EncodeInt64(1000)), model.NewPutMutation([]byte("B"), model.EncodeInt64(300))},
	}
	fpI1, _ := model.CommandFingerprint(cmdI1, lim)
	resI1 := mustEncodeRes(t, session.AcceptedResult{ClientID: cidI, Sequence: 1, Fingerprint: fpI1, OriginalVersion: 2, Code: model.ResultOK, EffectiveChanges: 2})
	tbl2, err := tbl0.ApplyNew(cmdI1, fpI1, 2, resI1)
	if err != nil {
		t.Fatal(err)
	}

	cmdC1, _ := model.NewTransferCommand(cidC, 1, []byte("A"), []byte("B"), 125, lim)
	fpC1, _ := model.CommandFingerprint(cmdC1, lim)
	if cl := session.Classify(tbl2, cmdC1, fpC1, 2); cl.Action != session.ActionAcceptNew {
		t.Fatalf("C/1 expected ACCEPT_NEW, got %+v", cl)
	}
	resC1 := mustEncodeRes(t, session.AcceptedResult{ClientID: cidC, Sequence: 1, Fingerprint: fpC1, OriginalVersion: 3, Code: model.ResultOK, EffectiveChanges: 2})
	tbl3, err := tbl2.ApplyNew(cmdC1, fpC1, 3, resC1)
	if err != nil {
		t.Fatal(err)
	}

	// P08-SEM-02: Exact replay of C/1 returns original version 3 and exact bytes.
	clReplay := session.Classify(tbl3, cmdC1, fpC1, 3)
	if clReplay.Action != session.ActionReplayAccepted || clReplay.Matched == nil || clReplay.Matched.OriginalVersion != 3 || !bytes.Equal(clReplay.Matched.ResultBytes, resC1) {
		t.Fatalf("C/1 replay mismatch: %+v", clReplay)
	}

	// P08-SEM-03: Conflict on changed amount, 1 key byte, and reordered assertions.
	cmdC1Amt, _ := model.NewTransferCommand(cidC, 1, []byte("A"), []byte("B"), 100, lim)
	fpC1Amt, _ := model.CommandFingerprint(cmdC1Amt, lim)
	if cl := session.Classify(tbl3, cmdC1Amt, fpC1Amt, 4); cl.Action != session.ActionRefuseConflict || cl.Matched != nil || cl.CachedResult != nil {
		t.Fatalf("amount conflict must return REFUSE_CONFLICT without cached result, got %+v", cl)
	}
	cmdC1Key, _ := model.NewTransferCommand(cidC, 1, []byte("A"), []byte("C"), 125, lim)
	fpC1Key, _ := model.CommandFingerprint(cmdC1Key, lim)
	if cl := session.Classify(tbl3, cmdC1Key, fpC1Key, 4); cl.Action != session.ActionRefuseConflict {
		t.Fatalf("key conflict got %+v", cl)
	}
	// Reordered assertions under accepted identity C/1 also conflict.
	cmdC1Reord := model.UserCommand{
		ClientID:   cidC,
		Sequence:   1,
		Assertions: []model.Assertion{model.NewAssertIntAtLeast([]byte("B"), 0), model.NewAssertIntAtLeast([]byte("A"), 125)},
		Mutations:  cmdC1.Mutations,
	}
	fpC1Reord, _ := model.CommandFingerprint(cmdC1Reord, lim)
	if cl := session.Classify(tbl3, cmdC1Reord, fpC1Reord, 4); cl.Action != session.ActionRefuseConflict {
		t.Fatalf("reordered assertion conflict got %+v", cl)
	}

	// P08-SEM-04: Gap C/3 before C/2 returns expected=2 and leaves last=1.
	cmdC3, _ := model.NewTransferCommand(cidC, 3, []byte("A"), []byte("B"), 5, lim)
	fpC3, _ := model.CommandFingerprint(cmdC3, lim)
	if cl := session.Classify(tbl3, cmdC3, fpC3, 5); cl.Action != session.ActionRefuseGap || cl.ExpectedSequence != 2 {
		t.Fatalf("C/3 gap got %+v", cl)
	}
	if tbl3.LastSequence(cidC) != 1 {
		t.Fatalf("gap altered last sequence")
	}

	// P08-SEM-05: Business rejection C/2 is accepted and immutable even after D/1 adds funds.
	cmdC2Rej, _ := model.NewTransferCommand(cidC, 2, []byte("A"), []byte("B"), 1000, lim)
	fpC2Rej, _ := model.CommandFingerprint(cmdC2Rej, lim)
	resC2Rej := mustEncodeRes(t, session.AcceptedResult{
		ClientID: cidC, Sequence: 2, Fingerprint: fpC2Rej, OriginalVersion: 7,
		Code: model.ResultAssertionFailed, HasFailure: true,
		FailureSection: transaction.SectionAssertion, FailureIndex: 0,
		FailureReason: transaction.ReasonIntComparisonFalse,
	})
	tbl7, err := tbl3.ApplyNew(cmdC2Rej, fpC2Rej, 7, resC2Rej)
	if err != nil {
		t.Fatal(err)
	}
	// D/1 and E/1 (P08-SEM-08: distinct clients with same business intent execute independently).
	cmdD1 := model.UserCommand{ClientID: cidD, Sequence: 1, Mutations: []model.Mutation{model.NewAddInt64Mutation([]byte("A"), 1000)}}
	fpD1, _ := model.CommandFingerprint(cmdD1, lim)
	resD1 := mustEncodeRes(t, session.AcceptedResult{ClientID: cidD, Sequence: 1, Fingerprint: fpD1, OriginalVersion: 8, Code: model.ResultOK, EffectiveChanges: 1})
	tbl8, err := tbl7.ApplyNew(cmdD1, fpD1, 8, resD1)
	if err != nil {
		t.Fatal(err)
	}
	cmdE1 := model.UserCommand{ClientID: cidE, Sequence: 1, Mutations: []model.Mutation{model.NewAddInt64Mutation([]byte("A"), 1000)}}
	fpE1, _ := model.CommandFingerprint(cmdE1, lim)
	if cl := session.Classify(tbl8, cmdE1, fpE1, 8); cl.Action != session.ActionAcceptNew {
		t.Fatalf("distinct client E/1 must be ACCEPT_NEW, got %+v", cl)
	}
	// Retry C/2 after D/1 -> still exact ASSERTION_FAILED at original version 7.
	if cl := session.Classify(tbl8, cmdC2Rej, fpC2Rej, 9); cl.Action != session.ActionReplayAccepted || cl.Matched.OriginalVersion != 7 || cl.CachedResult.Code != model.ResultAssertionFailed {
		t.Fatalf("C/2 rejection replay failed: %+v", cl)
	}
	// C/3 previously refused at gap can now be accepted.
	if cl := session.Classify(tbl8, cmdC3, fpC3, 9); cl.Action != session.ActionAcceptNew {
		t.Fatalf("C/3 after C/2 should be ACCEPT_NEW, got %+v", cl)
	}
	resC3 := mustEncodeRes(t, session.AcceptedResult{ClientID: cidC, Sequence: 3, Fingerprint: fpC3, OriginalVersion: 10, Code: model.ResultOK, EffectiveChanges: 2})
	tbl10, err := tbl8.ApplyNew(cmdC3, fpC3, 10, resC3)
	if err != nil {
		t.Fatal(err)
	}
	// Old C/1 retry still works after C/2 and C/3.
	if cl := session.Classify(tbl10, cmdC1, fpC1, 11); cl.Action != session.ActionReplayAccepted || cl.Matched.OriginalVersion != 3 {
		t.Fatalf("old C/1 retry after C/3 failed: %+v", cl)
	}

	// Verify pinned tbl3 was never mutated by later updates (P08-STA-04).
	if tbl3.LastSequence(cidC) != 1 || tbl3.Stats().AcceptedRecordCount != 2 {
		t.Fatalf("prior immutable Table mutated: last=%d stats=%+v", tbl3.LastSequence(cidC), tbl3.Stats())
	}

	// P08-SEM-10: Corrupt internal session record fails closed with ActionFatal.
	for _, mode := range []string{"drop_last_record", "corrupt_fingerprint", "corrupt_result_sequence", "corrupt_result_magic"} {
		bad := tbl10.CorruptForTest(cidC, mode)
		cl := session.Classify(bad, cmdC1, fpC1, 11)
		if mode == "corrupt_fingerprint" {
			// Corrupt fingerprint disagrees with VDBRES01 embedded fingerprint -> FATAL.
			if cl.Action != session.ActionFatal {
				t.Fatalf("mode %s expected FATAL, got %+v", mode, cl)
			}
		} else if cl.Action != session.ActionFatal {
			t.Fatalf("mode %s expected FATAL, got %+v", mode, cl)
		}
		if err := bad.ValidateFull(11); err == nil {
			t.Fatalf("ValidateFull should reject mode %s", mode)
		}
	}
}

func TestP08SEM09CheckedSequenceExhaustion(t *testing.T) {
	fpA := makeFP("a")
	fpB := makeFP("b")
	maxMinus1 := uint64(math.MaxUint64 - 1)

	if cl := session.ClassifyFromLast(maxMinus1, math.MaxUint64, false, model.Fingerprint{}, fpA); cl.Action != session.ActionAcceptNew {
		t.Fatalf("MaxUint64-1 -> MaxUint64 must ACCEPT_NEW, got %+v", cl)
	}
	if cl := session.ClassifyFromLast(math.MaxUint64, math.MaxUint64, true, fpA, fpA); cl.Action != session.ActionReplayAccepted {
		t.Fatalf("MaxUint64 exact replay failed: %+v", cl)
	}
	if cl := session.ClassifyFromLast(math.MaxUint64, math.MaxUint64, true, fpA, fpB); cl.Action != session.ActionRefuseConflict {
		t.Fatalf("MaxUint64 conflict failed: %+v", cl)
	}
	if cl := session.ClassifyFromLast(math.MaxUint64, 1, false, model.Fingerprint{}, fpB); cl.Action != session.ActionFatal {
		t.Fatalf("missing record <= MaxUint64 must be FATAL, got %+v", cl)
	}
	if cl := session.ClassifyFromLast(0, 0, false, model.Fingerprint{}, fpA); cl.Action != session.ActionFatal {
		t.Fatalf("sequence 0 must be FATAL, got %+v", cl)
	}
	if _, err := model.Sequence(math.MaxUint64).CheckedNext(); err == nil {
		t.Fatalf("MaxUint64.CheckedNext must fail without wrapping")
	}
}

func TestP08STA01CanonicalFingerprintAndP08STA06_07_08CombinedExport(t *testing.T) {
	lim := model.DefaultLimits()
	cid1 := makeCID(0x01)
	cid2 := makeCID(0x02)

	// P08-STA-01: Identical semantics produce identical fingerprints; changed active fields differ.
	cA := model.UserCommand{ClientID: cid1, Sequence: 1, Assertions: []model.Assertion{model.NewAssertAbsent([]byte("x"))}, Mutations: []model.Mutation{model.NewPutMutation([]byte("x"), []byte("v1"))}}
	cB := model.UserCommand{ClientID: cid1, Sequence: 1, Assertions: []model.Assertion{model.NewAssertAbsent([]byte("x"))}, Mutations: []model.Mutation{model.NewPutMutation([]byte("x"), []byte("v1"))}}
	fpA, _ := model.CommandFingerprint(cA, lim)
	fpB, _ := model.CommandFingerprint(cB, lim)
	if fpA != fpB {
		t.Fatalf("identical commands produced different fingerprints")
	}
	cC := model.UserCommand{ClientID: cid1, Sequence: 1, Assertions: []model.Assertion{model.NewAssertAbsent([]byte("x"))}, Mutations: []model.Mutation{model.NewPutMutation([]byte("x"), []byte("v2"))}}
	fpC, _ := model.CommandFingerprint(cC, lim)
	if fpA == fpC {
		t.Fatalf("distinct values must produce distinct fingerprints")
	}

	// Build two equivalent states with reversed client insertion order (P08-STA-06).
	r0 := mvcc.NewRoot()
	r1, err := r0.ApplyPut(1, []byte("k"), []byte("v"))
	if err != nil {
		t.Fatal(err)
	}
	r2, err := r1.ApplyBatch(2, nil) // assertion-only / no-effect boundary
	if err != nil {
		t.Fatal(err)
	}
	r3, err := r2.ApplyPut(3, []byte("m"), []byte("w"))
	if err != nil {
		t.Fatal(err)
	}

	cmd1 := model.UserCommand{ClientID: cid1, Sequence: 1, Mutations: []model.Mutation{model.NewPutMutation([]byte("k"), []byte("v"))}}
	fp1, _ := model.CommandFingerprint(cmd1, lim)
	res1 := mustEncodeRes(t, session.AcceptedResult{ClientID: cid1, Sequence: 1, Fingerprint: fp1, OriginalVersion: 1, Code: model.ResultOK, EffectiveChanges: 1})

	cmd2 := model.UserCommand{ClientID: cid2, Sequence: 1, Mutations: []model.Mutation{model.NewPutMutation([]byte("m"), []byte("w"))}}
	fp2, _ := model.CommandFingerprint(cmd2, lim)
	res2 := mustEncodeRes(t, session.AcceptedResult{ClientID: cid2, Sequence: 1, Fingerprint: fp2, OriginalVersion: 3, Code: model.ResultOK, EffectiveChanges: 1})

	t12, err := session.NewTable().ApplyNew(cmd1, fp1, 1, res1)
	if err != nil {
		t.Fatal(err)
	}
	t12, err = t12.ApplyNew(cmd2, fp2, 3, res2)
	if err != nil {
		t.Fatal(err)
	}

	t21, err := session.NewTable().ApplyNew(cmd2, fp2, 3, res2)
	if err != nil {
		t.Fatal(err)
	}
	t21, err = t21.ApplyNew(cmd1, fp1, 1, res1)
	if err != nil {
		t.Fatal(err)
	}

	img12, err := session.BuildCombinedState(r3, t12, 3, 0)
	if err != nil {
		t.Fatal(err)
	}
	img21, err := session.BuildCombinedState(r3, t21, 3, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(img12.RawBytes, img21.RawBytes) || img12.Summary.SHA256 != img21.Summary.SHA256 {
		t.Fatalf("combined export must be insertion-order independent")
	}

	// Same user history with different session table (no-op vs assertion-only accepted) must differ in VDBSTA08.
	cmdNoEff := model.UserCommand{ClientID: cid1, Sequence: 2, Assertions: []model.Assertion{model.NewAssertExists([]byte("k"))}}
	fpNoEff, _ := model.CommandFingerprint(cmdNoEff, lim)
	resNoEff := mustEncodeRes(t, session.AcceptedResult{ClientID: cid1, Sequence: 2, Fingerprint: fpNoEff, OriginalVersion: 2, Code: model.ResultOK, EffectiveChanges: 0})
	tNoEff, err := t12.ApplyNew(cmdNoEff, fpNoEff, 2, resNoEff)
	if err != nil {
		t.Fatal(err)
	}
	tNoEff, err = tNoEff.ApplyNew(cmd2, fp2, 3, res2)
	if err == nil {
		t.Fatalf("applying duplicate cid2/1 must fail")
	}
	tNoEff2, _ := session.NewTable().ApplyNew(cmd1, fp1, 1, res1)
	tNoEff2, _ = tNoEff2.ApplyNew(cmdNoEff, fpNoEff, 2, resNoEff)
	tNoEff2, _ = tNoEff2.ApplyNew(cmd2, fp2, 3, res2)
	imgNoEff, err := session.BuildCombinedState(r3, tNoEff2, 3, 0)
	if err != nil {
		t.Fatal(err)
	}
	if imgNoEff.Summary.SHA256 == img12.Summary.SHA256 {
		t.Fatalf("different session tables with identical user history must produce distinct VDBSTA08 digests")
	}

	// P08-STA-07: Historical cutoff t=1 omits cid2/1 (version 3) and matches export of r1.
	tOnly1, _ := session.NewTable().ApplyNew(cmd1, fp1, 1, res1)
	imgCut1From3, err := session.BuildCombinedState(r3, t12, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	imgAt1, err := session.BuildCombinedState(r1, tOnly1, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(imgCut1From3.RawBytes, imgAt1.RawBytes) {
		t.Fatalf("cutoff export at t=1 does not match root published at t=1")
	}
	if _, err := session.BuildCombinedState(r1, tOnly1, 2, 0); err == nil {
		t.Fatalf("future boundary export must fail")
	}

	// P08-STA-08: Independent validation succeeds on valid bytes and rejects corruption.
	dec, err := session.DecodeAndValidateCombinedExport(img12.RawBytes, 0)
	if err != nil {
		t.Fatalf("DecodeAndValidateCombinedExport valid failed: %v", err)
	}
	if dec.SessionCount != 2 || dec.AcceptedRecordCount != 2 || dec.SHA256 != img12.Summary.SHA256 {
		t.Fatalf("decoded summary mismatch: %+v", dec)
	}
	// Trailing byte, truncated, wrong magic, wrong epoch, huge session count.
	withTrail := append(bytes.Clone(img12.RawBytes), 0x00)
	if _, err := session.DecodeAndValidateCombinedExport(withTrail, 0); err == nil {
		t.Fatalf("trailing byte must fail")
	}
	if _, err := session.DecodeAndValidateCombinedExport(img12.RawBytes[:len(img12.RawBytes)-1], 0); err == nil {
		t.Fatalf("truncated export must fail")
	}
	badEpoch := bytes.Clone(img12.RawBytes)
	binary.BigEndian.PutUint16(badEpoch[10:12], 7)
	if _, err := session.DecodeAndValidateCombinedExport(badEpoch, 0); err == nil {
		t.Fatalf("wrong epoch must fail")
	}
	badMagic := bytes.Clone(img12.RawBytes)
	badMagic[0] = 'X'
	if _, err := session.DecodeAndValidateCombinedExport(badMagic, 0); err == nil {
		t.Fatalf("wrong magic must fail")
	}
}

func FuzzDecodeAcceptedResult(f *testing.F) {
	cid := makeCID(0x42)
	fp := makeFP("fuzz-res")
	valid, _ := session.EncodeAcceptedResult(session.AcceptedResult{
		ClientID: cid, Sequence: 1, Fingerprint: fp, OriginalVersion: 1, Code: model.ResultOK, EffectiveChanges: 1,
	})
	f.Add(valid)
	f.Add([]byte("VDBRES01"))
	f.Add([]byte{})
	f.Fuzz(func(t *testing.T, data []byte) {
		res, err := session.DecodeAcceptedResult(data)
		if err != nil {
			return
		}
		re, err := session.EncodeAcceptedResult(res)
		if err != nil {
			t.Fatalf("valid decode failed re-encode: %v", err)
		}
		if !bytes.Equal(re, data) {
			t.Fatalf("non-canonical VDBRES01 accepted")
		}
	})
}

func FuzzDecodeCombinedExport(f *testing.F) {
	r0 := mvcc.NewRoot()
	img, _ := session.BuildCombinedState(r0, session.NewTable(), 0, 0)
	f.Add(img.RawBytes)
	f.Add([]byte("VDBSTA08"))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 4096 {
			return
		}
		_, _ = session.DecodeAndValidateCombinedExport(data, 4096)
	})
}
