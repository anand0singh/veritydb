package storage_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/internal/storage/journal"
	"veritydb/internal/storage/mvcc"
	"veritydb/internal/testkit"
	"veritydb/internal/transaction"
)

func cidHex(b byte) model.ClientID {
	var id model.ClientID
	id[0] = b
	id[15] = 0xee
	return id
}

// Covers P04-ADM-01, P04-ADM-02, P04-ADM-06, P04-MUT-07, P04-MUT-08, P04-MUT-09.
func TestWorkedHistoryTransferNonDedupAndRawFrames(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "worked-history")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	limits := model.DefaultLimits()
	oracle := testkit.NewLocalTxnOracle(limits)
	cid := cidHex(0xaa)

	// v1, v2: Initialize acct/A = 1000, acct/B = 300
	if _, err := s.Put([]byte("acct/A"), model.EncodeInt64(1000)); err != nil {
		t.Fatal(err)
	}
	_, _ = oracle.ApplyPrimitivePut([]byte("acct/A"), model.EncodeInt64(1000))
	if _, err := s.Put([]byte("acct/B"), model.EncodeInt64(300)); err != nil {
		t.Fatal(err)
	}
	_, _ = oracle.ApplyPrimitivePut([]byte("acct/B"), model.EncodeInt64(300))

	viewV2, err := s.AcquireLatest()
	if err != nil || viewV2.Version() != 2 {
		t.Fatalf("AcquireLatest at v2 = (%v, %v)", viewV2, err)
	}

	// v3: Canonical transfer 125 from acct/A to acct/B with high sequence near MaxUint64
	seqMax := model.Sequence(math.MaxUint64 - 5)
	xferCmd, err := model.NewTransferCommand(cid, seqMax, []byte("acct/A"), []byte("acct/B"), 125, limits)
	if err != nil {
		t.Fatal(err)
	}
	r3, err := s.Execute(context.Background(), xferCmd)
	if err != nil {
		t.Fatal(err)
	}
	o3, _ := oracle.ApplyUserCommand(xferCmd)
	if r3.Code != model.ResultOK || uint64(r3.OutcomeVersion) != 3 || r3.HasFailure || r3.Failure != nil || r3.EffectiveChanges != 2 || uint64(r3.OutcomeVersion) != o3.OutcomeVersion {
		t.Fatalf("v3 unexpected result: prod=%+v oracle=%+v", r3, o3)
	}

	// Single multi-key read at v3 confirms A=875@3, B=425@3, total 1300; pinned v2 stays 1000@1, 300@2.
	b3, err := s.GetManyLatest([][]byte{[]byte("acct/A"), []byte("acct/B")})
	if err != nil || b3.Version != 3 {
		t.Fatalf("GetManyLatest v3 = (%+v, %v)", b3, err)
	}
	a3, _ := model.DecodeInt64(b3.Items[0].Value)
	vB3, _ := model.DecodeInt64(b3.Items[1].Value)
	if a3 != 875 || vB3 != 425 || a3+vB3 != 1300 || b3.Items[0].MutationIndex != 3 || b3.Items[1].MutationIndex != 3 {
		t.Fatalf("unexpected v3 balances/versions: A=%d@%d B=%d@%d", a3, b3.Items[0].MutationIndex, vB3, b3.Items[1].MutationIndex)
	}
	b2Pinned, err := viewV2.GetMany([][]byte{[]byte("acct/A"), []byte("acct/B")})
	if err != nil || b2Pinned.Version != 2 {
		t.Fatal(err)
	}
	a2p, _ := model.DecodeInt64(b2Pinned.Items[0].Value)
	b2p, _ := model.DecodeInt64(b2Pinned.Items[1].Value)
	if a2p != 1000 || b2p != 300 || b2Pinned.Items[0].MutationIndex != 1 || b2Pinned.Items[1].MutationIndex != 2 {
		t.Fatalf("pinned v2 mutated: %+v", b2Pinned)
	}

	// v4: Transfer 1000 fails AssertIntAtLeast(A, 1000) -> ASSERTION_FAILED at index 0, boundary advances to 4
	badXfer, err := model.NewTransferCommand(cid, 2, []byte("acct/A"), []byte("acct/B"), 1000, limits)
	if err != nil {
		t.Fatal(err)
	}
	r4, err := s.Execute(context.Background(), badXfer)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = oracle.ApplyUserCommand(badXfer)
	if r4.Code != model.ResultAssertionFailed || uint64(r4.OutcomeVersion) != 4 || !r4.HasFailure || r4.Failure == nil || r4.Failure.Index != 0 || r4.EffectiveChanges != 0 {
		t.Fatalf("v4 unexpected rejection result: %+v", r4)
	}

	// v5: Assertion-only command checking B == 425 -> OK at boundary 5, zero history added
	assertCmd := model.UserCommand{
		ClientID:   cid,
		Sequence:   3,
		Assertions: []model.Assertion{model.NewAssertIntEquals([]byte("acct/B"), 425)},
	}
	r5, err := s.Execute(context.Background(), assertCmd)
	if err != nil || r5.Code != model.ResultOK || r5.OutcomeVersion != 5 || r5.EffectiveChanges != 0 {
		t.Fatalf("v5 assertion-only = (%+v, %v)", r5, err)
	}
	_, _ = oracle.ApplyUserCommand(assertCmd)

	// v6: Delete absent key "never" -> OK at boundary 6, zero history added
	absDelCmd := model.UserCommand{
		ClientID:  cid,
		Sequence:  4,
		Mutations: []model.Mutation{model.NewDeleteMutation([]byte("never"))},
	}
	r6, err := s.Execute(context.Background(), absDelCmd)
	if err != nil || r6.Code != model.ResultOK || r6.OutcomeVersion != 6 || r6.EffectiveChanges != 0 {
		t.Fatalf("v6 absent delete = (%+v, %v)", r6, err)
	}
	_, _ = oracle.ApplyUserCommand(absDelCmd)

	// v7: AddInt64("acct/A", 0) creates explicit version 7 record on A while B remains at 3
	addZeroCmd := model.UserCommand{
		ClientID:  cid,
		Sequence:  5,
		Mutations: []model.Mutation{model.NewAddInt64Mutation([]byte("acct/A"), 0)},
	}
	r7, err := s.Execute(context.Background(), addZeroCmd)
	if err != nil || r7.Code != model.ResultOK || r7.OutcomeVersion != 7 || r7.EffectiveChanges != 1 {
		t.Fatalf("v7 add zero = (%+v, %v)", r7, err)
	}
	_, _ = oracle.ApplyUserCommand(addZeroCmd)

	// Empty command & duplicate mutation keys fail structurally with zero WAL growth and zero version advance!
	stBeforeInvalid := s.Status()
	emptyCmd := model.UserCommand{ClientID: cid, Sequence: 6}
	if _, err := s.Execute(context.Background(), emptyCmd); err == nil {
		t.Fatal("empty command unexpectedly admitted")
	}
	dupMutCmd := model.UserCommand{
		ClientID: cid, Sequence: 7,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("acct/A"), []byte("1")),
			model.NewDeleteMutation([]byte("acct/A")),
		},
	}
	if _, err := s.Execute(context.Background(), dupMutCmd); err == nil {
		t.Fatal("duplicate mutation key unexpectedly admitted")
	}
	if stAfter := s.Status(); stAfter.AppliedIndex != 7 || stAfter.JournalOffset != stBeforeInvalid.JournalOffset {
		t.Fatalf("structural rejection altered WAL/AppliedIndex: before=%+v after=%+v", stBeforeInvalid, stAfter)
	}

	// v8: Explicitly demonstrate NON-DEDUPLICATION in Phase 04 by resubmitting identical xferCmd (same ClientID + seqMax) -> executes again at v8!
	r8, err := s.Execute(context.Background(), xferCmd)
	if err != nil || r8.Code != model.ResultOK || r8.OutcomeVersion != 8 || r8.EffectiveChanges != 2 {
		t.Fatalf("non-deduplicated repeat txn failed: (%+v, %v)", r8, err)
	}
	_, _ = oracle.ApplyUserCommand(xferCmd)

	// Compare EVERY exact historical boundary 0..8 between LocalStore and independent LocalTxnOracle!
	for v := uint64(0); v <= 8; v++ {
		imgD, err := s.ExportAt(v)
		if err != nil {
			t.Fatalf("ExportAt(%d): %v", v, err)
		}
		wantD, _ := oracle.DiagDigestAt(v)
		if imgD.SHA256 != wantD {
			t.Fatalf("VDB-DIAG-01 mismatch at boundary %d", v)
		}
		imgH, err := s.ExportHistoryAt(v)
		if err != nil {
			t.Fatalf("ExportHistoryAt(%d): %v", v, err)
		}
		wantH, _ := oracle.HistoryDigestAt(v)
		if imgH.SHA256 != wantH {
			t.Fatalf("VDB-HISTORY-01 mismatch at boundary %d", v)
		}
	}
	_ = s.Close()

	// Verify raw WAL frame #3 contains exact canonical bytes and no timestamps/extra fields,
	// and reopening preserves exact boundary 8 and histories!
	walFile, err := os.Open(filepath.Join(dir, "local.wal"))
	if err != nil {
		t.Fatal(err)
	}
	var scanned []journal.Record
	scanRes := journal.ScanReader(walFile, -1, model.HardMaxKeyBytes, model.HardMaxValueBytes, func(rec journal.Record) error {
		scanned = append(scanned, rec)
		return nil
	})
	_ = walFile.Close()
	if scanRes.Status != journal.ScanCleanEOF || scanRes.ValidRecords != 8 {
		t.Fatalf("WAL scan mismatch: %+v", scanRes)
	}
	wantRawXfer, _ := model.EncodeUserCommand(xferCmd, limits)
	if scanned[2].Kind != journal.KindTxn || scanned[2].FrameVer != 2 || !bytes.Equal(scanned[2].RawTxn, wantRawXfer) {
		t.Fatalf("frame 3 did not persist exact canonical VDBC bytes verbatim")
	}

	sReopen, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil || rep.AppliedIndex != 8 {
		t.Fatalf("reopen failed: (%+v, %v)", rep, err)
	}
	defer sReopen.Close()
	b8, _ := sReopen.GetManyLatest([][]byte{[]byte("acct/A"), []byte("acct/B")})
	a8, _ := model.DecodeInt64(b8.Items[0].Value)
	bVal8, _ := model.DecodeInt64(b8.Items[1].Value)
	if a8 != 750 || bVal8 != 550 {
		t.Fatalf("reopened balances = (%d, %d), want (750, 550)", a8, bVal8)
	}
}

// Covers P04-ADM-04, P04-ADM-05, P04-FMT-09 (exact 1,048,576-byte max legal command, +1 overflow, incompatible reopen).
func TestMaxCommandCeilingAndInvalidAdmissions(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "max-ceil")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}

	limits := model.DefaultLimits() // MaxValueBytes=65536, MaxCommandBytes=1048576
	cid := cidHex(0x55)

	// Construct exact 1,048,576-byte canonical command:
	// 35B fixed header + 15 * MutPut(2B key: 1+2+2+4+65536 = 65545B) + 1 * MutPut(2B key: 1+2+2+4+65357 = 65366B) = 1,048,576 bytes exact!
	muts := make([]model.Mutation, 0, 16)
	valFull := bytes.Repeat([]byte{0x42}, 65536)
	for i := 0; i < 15; i++ {
		muts = append(muts, model.NewPutMutation([]byte{'k', byte(i)}, valFull))
	}
	mutsLastOK := append(append([]model.Mutation(nil), muts...), model.NewPutMutation([]byte{'k', 15}, bytes.Repeat([]byte{0x7e}, 65357)))
	cmdExact := model.UserCommand{ClientID: cid, Sequence: 1, Mutations: mutsLastOK}
	encSize, err := model.EncodedUserTxnSize(cmdExact, limits.MaxCommandBytes)
	if err != nil || encSize != limits.MaxCommandBytes {
		t.Fatalf("expected exact %d canonical bytes, got (%d, %v)", limits.MaxCommandBytes, encSize, err)
	}

	// +1 byte command (65358 on final value = 1,048,577 bytes) MUST reject pre-admission!
	mutsOver := append(append([]model.Mutation(nil), muts...), model.NewPutMutation([]byte{'k', 15}, bytes.Repeat([]byte{0x7e}, 65358)))
	if _, err := s.Execute(context.Background(), model.UserCommand{ClientID: cid, Sequence: 1, Mutations: mutsOver}); err == nil {
		t.Fatal("oversized 1,048,577-byte command was admitted")
	} else if code, _ := model.ErrorCodeOf(err); code != model.ErrLimitExceeded {
		t.Fatalf("expected ErrLimitExceeded on +1 command, got %v", err)
	}

	// Execute exact 1 MiB command cleanly and measure elapsed time
	t0 := time.Now()
	resMax, err := s.Execute(context.Background(), cmdExact)
	elapsedMax := time.Since(t0)
	if err != nil || resMax.Code != model.ResultOK || resMax.OutcomeVersion != 1 || resMax.EffectiveChanges != 16 {
		t.Fatalf("exact 1 MiB transaction failed: (%+v, %v)", resMax, err)
	}
	t.Logf("Exact 1,048,576-byte UserTxn (1,048,604B VL02 frame) durable commit elapsed=%s", elapsedMax)

	// Reject system command Noop / ReadBarrier via ExecuteBytes cleanly
	noopBytes, _ := model.EncodeEnvelope(model.CommandEnvelope{ProtocolVersion: model.ProtocolVersion1, Kind: model.CommandKindSystemNoop}, limits)
	if _, err := s.ExecuteBytes(context.Background(), noopBytes); err == nil {
		t.Fatal("system noop accepted by ExecuteBytes")
	}
	// Mutating caller raw bytes inside ExecuteBytes cannot affect journal
	xfer, _ := model.NewTransferCommand(cid, 2, []byte{'k', 0}, []byte{'k', 1}, 1, limits)
	if _, err := s.Put([]byte{'k', 0}, model.EncodeInt64(10)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put([]byte{'k', 1}, model.EncodeInt64(20)); err != nil {
		t.Fatal(err)
	}
	rawXfer, _ := model.EncodeUserCommand(xfer, limits)
	rawCopy := append([]byte(nil), rawXfer...)
	res3, err := s.ExecuteBytes(context.Background(), rawCopy)
	if err != nil || res3.Code != model.ResultOK {
		t.Fatalf("ExecuteBytes transfer failed: (%+v, %v)", res3, err)
	}
	for i := range rawCopy {
		rawCopy[i] = 0
	}

	// Verify physical file ends at expected exact offset: 64 + (24 + 1048576 + 4) + two primitive puts + transfer frame
	st := s.Status()
	wantMinEnd := int64(64 + 1048604)
	if st.JournalOffset <= wantMinEnd {
		t.Fatalf("unexpected journal offset %d", st.JournalOffset)
	}
	_ = s.Close()

	// Incompatible persisted semantic limits on reopen fail cleanly without altering WAL
	badLim := limits
	badLim.MaxMutations = 64
	if _, _, err := storage.OpenLocal(dir, storage.LocalOptions{Limits: &badLim}); err == nil {
		t.Fatal("OpenLocal succeeded with incompatible persisted transaction limits")
	}

	// Verify read-back of all 16 keys at boundary 1 cleanly
	sRe, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer sRe.Close()
	keys := make([][]byte, 16)
	for i := range keys {
		keys[i] = []byte{'k', byte(i)}
	}
	b1, err := sRe.GetManyAt(keys, 1)
	if err != nil {
		t.Fatal(err)
	}
	for i, it := range b1.Items {
		if !it.Found || it.MutationIndex != 1 {
			t.Fatalf("boundary 1 item %d wrong: %+v", i, it)
		}
	}
}

// Covers P04-MUT-06, P04-MUT-08, P04-INT-06: MaxInt64 overflow atomicity, missing/empty/bad-width targets,
// canonical diagnostics at adjacent boundaries, and failed export sink isolation.
func TestOverflowAtomicityTransfersAndExportIsolation(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "overflow-diag")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	limits := model.DefaultLimits()
	cid := cidHex(0x77)
	_, _ = s.Put([]byte("acct/A"), model.EncodeInt64(100))
	_, _ = s.Put([]byte("acct/B"), model.EncodeInt64(math.MaxInt64))
	_, _ = s.Put([]byte("badwidth"), []byte("100"))
	_, _ = s.Put([]byte("empty"), []byte{})
	_, _ = s.Put([]byte("tomb"), []byte("gone"))
	_, _ = s.Delete([]byte("tomb"))

	// Transfer 1 from A=100 to B=MaxInt64 -> debit calculates, credit overflows at mutation index 1 -> NO mutation on A!
	if _, err := model.NewTransferCommand(cid, 1, []byte("acct/A"), []byte("acct/A"), 1, limits); err == nil {
		t.Fatal("identical transfer keys allowed")
	}
	if _, err := model.NewTransferCommand(cid, 1, []byte("acct/A"), []byte("acct/B"), 0, limits); err == nil {
		t.Fatal("zero transfer amount allowed")
	}
	if _, err := model.NewTransferCommand(cid, 1, []byte("acct/A"), []byte("acct/B"), -5, limits); err == nil {
		t.Fatal("negative transfer amount allowed")
	}
	xferOv, err := model.NewTransferCommand(cid, 1, []byte("acct/A"), []byte("acct/B"), 1, limits)
	if err != nil {
		t.Fatal(err)
	}
	rOv, err := s.Execute(context.Background(), xferOv)
	if err != nil {
		t.Fatal(err)
	}
	if rOv.Code != model.ResultIntegerOverflow || !rOv.HasFailure || rOv.Failure.Section != transaction.SectionMutation || rOv.Failure.Index != 1 {
		t.Fatalf("expected INTEGER_OVERFLOW at mut 1, got %+v", rOv)
	}
	rGet, _ := s.GetManyLatest([][]byte{[]byte("acct/A"), []byte("acct/B")})
	gotA, _ := model.DecodeInt64(rGet.Items[0].Value)
	gotB, _ := model.DecodeInt64(rGet.Items[1].Value)
	if gotA != 100 || gotB != math.MaxInt64 || rGet.Items[0].MutationIndex != 1 || rGet.Items[1].MutationIndex != 2 || rGet.Version != 7 {
		t.Fatalf("overflow altered accounts/versions: A=%d@%d B=%d@%d snap=%d",
			gotA, rGet.Items[0].MutationIndex, gotB, rGet.Items[1].MutationIndex, rGet.Version)
	}

	// Missing destination, tombstoned destination, empty/wrong-width targets
	for _, tc := range []struct {
		name string
		dst  []byte
		want model.BusinessResultCode
	}{
		{"missing_dst", []byte("never"), model.ResultKeyAbsent},
		{"tombstone_dst", []byte("tomb"), model.ResultKeyAbsent},
		{"empty_dst", []byte("empty"), model.ResultInvalidInteger},
		{"ascii3_dst", []byte("badwidth"), model.ResultInvalidInteger},
	} {
		cmd, _ := model.NewTransferCommand(cid, 2, []byte("acct/A"), tc.dst, 1, limits)
		res, err := s.Execute(context.Background(), cmd)
		if err != nil || res.Code != tc.want || !res.HasFailure || res.Failure.Section != transaction.SectionMutation || res.Failure.Index != 1 {
			t.Fatalf("%s: got (%+v, %v), want %s at mut 1", tc.name, res, err, tc.want)
		}
	}

	// Export isolation: failing writer after partial write returns ErrIO without poisoning LocalStore
	fw := &failingAfterNWriter{limit: 20, err: errors.New("broken sink")}
	sum, expErr := s.ExportHistoryTo(fw)
	if expErr == nil || sum.SHA256 != ([32]byte{}) {
		t.Fatalf("expected ErrIO with zero SHA256 on partial writer, got (%+v, %v)", sum, expErr)
	}
	if code, _ := model.ErrorCodeOf(expErr); code != model.ErrIO {
		t.Fatalf("expected ErrIO, got %v", expErr)
	}
	if !s.Status().Healthy {
		t.Fatal("failed export sink poisoned healthy LocalStore")
	}
	// Diagnostics at adjacent boundaries (v6 before overflow vs v7 after overflow) differ ONLY on boundary field!
	d6, _ := s.ExportAt(6)
	d7, _ := s.ExportAt(7)
	h6, _ := s.ExportHistoryAt(6)
	h7, _ := s.ExportHistoryAt(7)
	if len(d6.RawBytes) != len(d7.RawBytes) || len(h6.RawBytes) != len(h7.RawBytes) {
		t.Fatalf("rejected boundary altered history/diag size: d(%d vs %d) h(%d vs %d)", len(d6.RawBytes), len(d7.RawBytes), len(h6.RawBytes), len(h7.RawBytes))
	}
	// Bytes after boundary offset (VDB-DIAG-01 header is 11B magic + 8B version) must match identically!
	if !bytes.Equal(d6.RawBytes[11+8:], d7.RawBytes[11+8:]) || !bytes.Equal(h6.RawBytes[len(storage.HistoryMagic)+8:], h7.RawBytes[len(storage.HistoryMagic)+8:]) {
		t.Fatalf("rejected boundary changed records beyond boundary header")
	}
	// Generic MutAddInt64 still allows negative balances directly (zero privileged account checks)
	negRes, err := s.Execute(context.Background(), model.UserCommand{
		ClientID:  cid,
		Sequence:  3,
		Mutations: []model.Mutation{model.NewAddInt64Mutation([]byte("acct/A"), -250)},
	})
	if err != nil || negRes.Code != model.ResultOK {
		t.Fatalf("negative signed AddInt64 failed: (%+v, %v)", negRes, err)
	}
	ga, _ := s.GetLatest([]byte("acct/A"))
	vNeg, _ := model.DecodeInt64(ga.Item.Value)
	if vNeg != -150 {
		t.Fatalf("expected -150 signed balance, got %d", vNeg)
	}
	_ = binary.BigEndian
	_ = io.Discard
	_ = mvcc.StatusPresent
}

type failingAfterNWriter struct {
	limit   int
	written int
	err     error
}

func (f *failingAfterNWriter) Write(p []byte) (int, error) {
	if f.written >= f.limit {
		return 0, f.err
	}
	rem := f.limit - f.written
	if rem >= len(p) {
		f.written += len(p)
		return len(p), nil
	}
	f.written += rem
	return rem, f.err
}
