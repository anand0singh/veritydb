package storage_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/internal/storage/journal"
	"veritydb/internal/storage/mvcc"
	"veritydb/internal/testkit"
)

// Covers P03-REC-01, P03-INV-12, & P03-INV-14: Opening legacy Phase 02 golden WALs preserves bytes and reconstructs full history.
func TestGoldenPhase02JournalCompatibility(t *testing.T) {
	// Part A: Phase 02's golden_4cmd_wal.hex (PUT a=x, PUT 00ff="", DELETE a, DELETE missing)
	raw4Hex, err := os.ReadFile(filepath.Join("journal", "testdata", "golden_4cmd_wal.hex"))
	if err != nil {
		t.Fatalf("read journal golden_4cmd_wal.hex: %v", err)
	}
	wal4Bytes, err := hex.DecodeString(strings.TrimSpace(string(raw4Hex)))
	if err != nil {
		t.Fatal(err)
	}

	dir4 := filepath.Join(t.TempDir(), "p02-4cmd")
	_ = os.MkdirAll(dir4, 0o700)
	_ = os.WriteFile(filepath.Join(dir4, "LOCK"), nil, 0o600)
	_ = os.WriteFile(filepath.Join(dir4, "local.wal"), wal4Bytes, 0o600)

	s4, rep4, err := storage.OpenLocal(dir4, storage.LocalOptions{})
	if err != nil {
		t.Fatalf("OpenLocal on Phase 02 golden_4cmd_wal: %v", err)
	}
	if rep4.AppliedIndex != 4 || rep4.RepairedTail {
		t.Fatalf("unexpected report: %+v", rep4)
	}
	// Historical boundary 1 sees a="x", boundary 2 sees 00ff="", boundary 3/4 sees a deleted at 3!
	if g1, _ := s4.GetAt([]byte("a"), 1); !g1.Item.Found || string(g1.Item.Value) != "x" {
		t.Fatalf("golden_4cmd boundary 1 a=%+v", g1)
	}
	if g2, _ := s4.GetAt([]byte{0x00, 0xff}, 2); !g2.Item.Found || len(g2.Item.Value) != 0 || g2.Item.Value == nil {
		t.Fatalf("golden_4cmd boundary 2 empty binary=%+v", g2)
	}
	if g4, _ := s4.GetAt([]byte("a"), 4); g4.Item.Found || !g4.Item.Deleted || g4.Item.TombstoneVersion != 3 {
		t.Fatalf("golden_4cmd boundary 4 tombstone a=%+v", g4)
	}
	_ = s4.Close()
	after4Bytes, _ := os.ReadFile(filepath.Join(dir4, "local.wal"))
	if !bytes.Equal(wal4Bytes, after4Bytes) {
		t.Fatal("Phase 03 mutated Phase 02 golden_4cmd_wal bytes on read-only open/access")
	}

	// Part B: Independently PowerShell-constructed 10-cmd Phase 02 compatibility fixture (testdata/phase02_compat_wal.hex)
	rawCompatHex, err := os.ReadFile(filepath.Join("testdata", "phase02_compat_wal.hex"))
	if err != nil {
		t.Fatalf("read testdata/phase02_compat_wal.hex: %v", err)
	}
	compatBytes, err := hex.DecodeString(strings.TrimSpace(string(rawCompatHex)))
	if err != nil {
		t.Fatal(err)
	}
	const wantCompatSHA = "0dec9f8a393a07de7381c6ac5f1b7fdc2ee689eaa12f79860ba46cad1d7004e8"
	gotSha := sha256.Sum256(compatBytes)
	if hex.EncodeToString(gotSha[:]) != wantCompatSHA {
		t.Fatalf("compat fixture sha256 = %x, want %s", gotSha, wantCompatSHA)
	}

	dir10 := filepath.Join(t.TempDir(), "p02-10cmd")
	_ = os.MkdirAll(dir10, 0o700)
	_ = os.WriteFile(filepath.Join(dir10, "LOCK"), nil, 0o600)
	_ = os.WriteFile(filepath.Join(dir10, "local.wal"), compatBytes, 0o600)

	s10, rep10, err := storage.OpenLocal(dir10, storage.LocalOptions{})
	if err != nil {
		t.Fatalf("OpenLocal compat 10-cmd: %v", err)
	}
	if rep10.AppliedIndex != 10 || rep10.DistinctKeys != 3 || rep10.TotalRecords != 8 {
		t.Fatalf("compat 10-cmd summary = %+v", rep10)
	}

	oracle := testkit.NewMVCCOracle()
	oracle.ApplyPut([]byte("a"), []byte("red"))
	oracle.ApplyPut([]byte("b"), []byte{})
	oracle.ApplyPut([]byte("a"), []byte("red"))
	oracle.ApplyDelete([]byte("c"))
	oracle.ApplyDelete([]byte("a"))
	oracle.ApplyDelete([]byte("a"))
	oracle.ApplyPut([]byte("a"), []byte("blue"))
	oracle.ApplyPut([]byte("c"), []byte{0x00, 0xff})
	oracle.ApplyDelete([]byte("b"))
	oracle.ApplyPut([]byte("b"), []byte{0x00})

	for v := uint64(0); v <= 10; v++ {
		wantH, _, _ := oracle.HistoryDigestAt(v)
		gotH, err := s10.ExportHistoryAt(v)
		if err != nil || gotH.SHA256 != wantH {
			t.Fatalf("compat fixture v=%d history digest mismatch: err=%v", v, err)
		}
	}
	_ = s10.Close()

	// Verify file SHA-256 unchanged after read-only open, reads, and exports
	rawAfterRead, _ := os.ReadFile(filepath.Join(dir10, "local.wal"))
	if sha256.Sum256(rawAfterRead) != gotSha {
		t.Fatal("Phase 03 altered clean Phase 02 WAL digest during read-only access")
	}

	// Now reopen, append index 11 via Phase 03, and validate entire WAL with Phase 02 v1 scanner!
	s11, _, err := storage.OpenLocal(dir10, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	w11, err := s11.Put([]byte("d"), []byte("p03-ext"))
	if err != nil || w11.Index != 11 {
		t.Fatalf("append #11 failed: (%+v, %v)", w11, err)
	}
	_ = s11.Close()

	walF, err := os.Open(filepath.Join(dir10, "local.wal"))
	if err != nil {
		t.Fatal(err)
	}
	defer walF.Close()
	scanRes := journal.ScanReader(walF, -1, model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
	if scanRes.Status != journal.ScanCleanEOF || scanRes.ValidRecords != 11 || scanRes.LastValidIndex != 11 {
		t.Fatalf("Phase 02 scanner rejected post-Phase03 WAL: %+v", scanRes)
	}
}

// Covers P03-REC-02 & P03-INV-12: Live vs reopened full-history equivalence against oracle.
func TestReplayFullHistoryEquivalence(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "replay-eq")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}

	oracle := testkit.NewMVCCOracle()
	gen := testkit.NewGenerator(202603)
	keys := [][]byte{[]byte("x"), []byte("y"), {0x00, 0x01}, []byte("yy")}
	for i := 0; i < 30; i++ {
		k := keys[gen.Intn(len(keys))]
		if gen.Intn(3) == 0 {
			_, _ = s.Delete(k)
			oracle.ApplyDelete(k)
		} else {
			v := gen.Bytes(0, 32)
			_, _ = s.Put(k, v)
			oracle.ApplyPut(k, v)
		}
	}

	liveDiag, err := s.ExportCurrent()
	if err != nil {
		t.Fatal(err)
	}
	liveHist, err := s.ExportHistory()
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	s2, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil || rep.AppliedIndex != 30 {
		t.Fatalf("reopen failed: rep=%+v err=%v", rep, err)
	}
	reopenDiag, err := s2.ExportCurrent()
	if err != nil {
		t.Fatal(err)
	}
	reopenHist, err := s2.ExportHistory()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(liveDiag.RawBytes, reopenDiag.RawBytes) || !bytes.Equal(liveHist.RawBytes, reopenHist.RawBytes) {
		t.Fatal("reopened export bytes differ from live state")
	}
	wantDiag, _, _ := oracle.CurrentDigestAt(30)
	wantHist, _, _ := oracle.HistoryDigestAt(30)
	if reopenDiag.SHA256 != wantDiag || reopenHist.SHA256 != wantHist {
		t.Fatal("reopened digests mismatch MVCCOracle")
	}

	// Second reopen without writing preserves identical full history
	_ = s2.Close()
	s3, rep3, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil || rep3.RepairedTail {
		t.Fatal(err)
	}
	defer s3.Close()
	reopenHist2, _ := s3.ExportHistory()
	if reopenHist2.SHA256 != wantHist {
		t.Fatal("second reopen history mismatch")
	}
}

// Covers P03-REC-03: Replay with chunked short reads reusing decoder buffers preserves every earlier record's bytes.
func TestReplayBufferOwnershipAndBuilderFreeze(t *testing.T) {
	mfs := testkit.NewModeledFS()
	mfs.SeedRootDir("/root")
	dir := filepath.Join("/root", "replay-buf")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{FS: mfs})
	if err != nil {
		t.Fatal(err)
	}
	// Identical-length updates to trigger equal-size buffer reuse in any sloppy decoder/builder
	_, _ = s.Put([]byte("bufk"), []byte("AAAA1111"))
	_, _ = s.Put([]byte("bufk"), []byte("BBBB2222"))
	_, _ = s.Put([]byte("bufk"), []byte("CCCC3333"))
	_ = s.Close()

	// Force tiny 7-byte chunked Read behavior across header + frames
	var rq []testkit.ReadBehavior
	for i := 0; i < 64; i++ {
		rq = append(rq, testkit.ReadBehavior{MaxBytes: 7})
	}
	mfs.ReadQueue = rq

	s2, _, err := storage.OpenLocal(dir, storage.LocalOptions{FS: mfs})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	for idx, want := range []string{"", "AAAA1111", "BBBB2222", "CCCC3333"} {
		if idx == 0 {
			continue
		}
		got, err := s2.GetAt([]byte("bufk"), uint64(idx))
		if err != nil || !got.Item.Found || string(got.Item.Value) != want {
			t.Fatalf("version %d corrupted during chunked replay: (%+v, %v), want %q", idx, got, err, want)
		}
	}
}

// Covers P03-REC-04 & P03-INV-13: Exhaustive incomplete-tail cuts preserve all prior MVCC history and allow clean continuation.
func TestEligibleTailPreservesFullHistory(t *testing.T) {
	baseDir := t.TempDir()
	seedDir := filepath.Join(baseDir, "seed")
	s, _ := storage.CreateLocal(seedDir, storage.LocalOptions{})
	oracle := testkit.NewMVCCOracle()
	// Rich multi-version prefix with put, empty, overwrite, delete, absent delete, recreate
	_, _ = s.Put([]byte("a"), []byte("v1"))
	oracle.ApplyPut([]byte("a"), []byte("v1"))
	_, _ = s.Put([]byte("b"), []byte{})
	oracle.ApplyPut([]byte("b"), []byte{})
	_, _ = s.Delete([]byte("a"))
	oracle.ApplyDelete([]byte("a"))
	_, _ = s.Delete([]byte("missing"))
	oracle.ApplyDelete([]byte("missing"))
	_, _ = s.Put([]byte("a"), []byte("v5"))
	oracle.ApplyPut([]byte("a"), []byte("v5"))
	_ = s.Close()

	prefixBytes, _ := os.ReadFile(filepath.Join(seedDir, "local.wal"))
	wantPrefixHist, _, _ := oracle.HistoryDigestAt(5)

	v2Hdr, _ := journal.HeaderFromLimits(journal.FormatVersion2, journal.StoreID{1}, model.DefaultLimits())
	candFrame, _ := journal.EncodePrimitiveFrameForHeader(v2Hdr, journal.Record{
		Index: 6, Kind: journal.KindPut, Key: []byte("tail"), Value: []byte{0xca, 0xfe, 0xba, 0xbe},
	})

	// Cut points covering partial header (1, 12, 23), partial payload (25, 32), partial trailer (len-2)
	cuts := []int{1, 12, 23, 25, 32, len(candFrame) - 2}
	for _, cut := range cuts {
		d := filepath.Join(baseDir, "cut_"+string(rune('0'+cut/10))+string(rune('0'+cut%10)))
		_ = os.MkdirAll(d, 0o700)
		_ = os.WriteFile(filepath.Join(d, "LOCK"), nil, 0o600)
		_ = os.WriteFile(filepath.Join(d, "local.wal"), append(append([]byte(nil), prefixBytes...), candFrame[:cut]...), 0o600)

		sRec, rep, err := storage.OpenLocal(d, storage.LocalOptions{})
		if err != nil {
			t.Fatalf("cut=%d OpenLocal: %v", cut, err)
		}
		if !rep.RepairedTail || rep.AppliedIndex != 5 || rep.DiscardedBytes != int64(cut) {
			t.Fatalf("cut=%d bad report: %+v", cut, rep)
		}
		gotHist, _ := sRec.ExportHistory()
		if gotHist.SHA256 != wantPrefixHist {
			t.Fatalf("cut=%d history digest mismatch after tail repair", cut)
		}
		if gTail, _ := sRec.GetLatest([]byte("tail")); gTail.Item.Status != mvcc.StatusNeverMutated {
			t.Fatalf("cut=%d leaked partial tail key", cut)
		}
		w6, err := sRec.Put([]byte("post"), []byte("6"))
		if err != nil || w6.Index != 6 {
			t.Fatalf("cut=%d post write failed: (%+v, %v)", cut, w6, err)
		}
		_ = sRec.Close()

		// Second clean reopen requires zero repair
		sSecond, rep2, err := storage.OpenLocal(d, storage.LocalOptions{})
		if err != nil || rep2.RepairedTail || rep2.AppliedIndex != 6 {
			t.Fatalf("cut=%d second reopen failed: rep=%+v err=%v", cut, rep2, err)
		}
		_ = sSecond.Close()
	}
}

// Covers P03-REC-05 & P03-INV-13: Complete corrupt frames, bad partial tails, and read I/O errors fail closed without partial store/truncation.
func TestCorruptionAndIOErrorsFailClosedHistory(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "corrupt-mvcc")
	s, _ := storage.CreateLocal(dir, storage.LocalOptions{})
	_, _ = s.Put([]byte("a"), []byte("1"))
	_, _ = s.Put([]byte("b"), []byte("2"))
	_ = s.Close()

	walPath := filepath.Join(dir, "local.wal")
	orig, _ := os.ReadFile(walPath)
	bad := append([]byte(nil), orig...)
	bad[len(bad)-5] ^= 0xff // flip CRC-covered payload byte in frame 2
	_ = os.WriteFile(walPath, bad, 0o600)

	sOpen, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err == nil || sOpen != nil {
		t.Fatalf("corrupt WAL returned store (%+v, %v)", sOpen, err)
	}
	assertStorageErr(t, err, model.ErrCorruption)
	after, _ := os.ReadFile(walPath)
	if !bytes.Equal(bad, after) {
		t.Fatal("OpenLocal truncated or altered corrupt WAL")
	}

	vrep, verr := storage.VerifyLocal(dir, storage.VerifyOptions{})
	if verr == nil || vrep.Status != journal.ScanCorrupt || !vrep.HasPrefixHistoryDigest {
		t.Fatalf("VerifyLocal unexpected: rep=%+v err=%v", vrep, verr)
	}

	// Non-EOF Read error in ModeledFS
	mfs := testkit.NewModeledFS()
	mfs.SeedRootDir("/root")
	md := filepath.Join("/root", "ioerr")
	mfs.PutRawStableFile(filepath.Join(md, "LOCK"), nil)
	mfs.PutRawStableFile(filepath.Join(md, "local.wal"), orig)
	mfs.ReadQueue = []testkit.ReadBehavior{{MaxBytes: 64}, {MaxBytes: 4, Err: errors.New("hardware EIO")}}
	if sIO, _, err := storage.OpenLocal(md, storage.LocalOptions{FS: mfs}); err == nil || sIO != nil {
		t.Fatal("expected read EIO failure")
	} else {
		assertStorageErr(t, err, model.ErrIO)
	}
}

// Covers P03-REC-06: Failed sync with volatile suffix lost poisons live instance while views survive; reopen restores prior history.
func TestFailedSyncVolatileSuffixLostHistory(t *testing.T) {
	mfs := testkit.NewModeledFS()
	mfs.SeedRootDir("/root")
	dir := filepath.Join("/root", "sync-lost-hist")
	s, _ := storage.CreateLocal(dir, storage.LocalOptions{FS: mfs})
	_, _ = s.Put([]byte("k"), []byte("v1"))
	_, _ = s.Put([]byte("k"), []byte("v2"))
	view2, _ := s.AcquireLatest()

	mfs.SyncQueue = []testkit.SyncBehavior{{StabilizeBeforeErr: false, Err: errors.New("sync EIO")}}
	if _, err := s.Delete([]byte("k")); err == nil {
		t.Fatal("expected sync failure")
	} else {
		assertStorageErr(t, err, model.ErrStorageFailure)
	}
	if _, err := s.GetAt([]byte("k"), 2); err == nil {
		t.Fatal("poisoned store must reject reads")
	} else {
		assertStorageErr(t, err, model.ErrPoisoned)
	}
	if r, err := view2.Get([]byte("k")); err != nil || string(r.Item.Value) != "v2" {
		t.Fatalf("retained view failed after poison: (%+v, %v)", r, err)
	}
	_ = s.Close()

	mfs.CrashPowerLoss()
	s2, rep, err := storage.OpenLocal(dir, storage.LocalOptions{FS: mfs})
	if err != nil || rep.AppliedIndex != 2 {
		t.Fatalf("reopen mismatch: rep=%+v err=%v", rep, err)
	}
	defer s2.Close()
	r1, _ := s2.GetAt([]byte("k"), 1)
	r2, _ := s2.GetAt([]byte("k"), 2)
	if string(r1.Item.Value) != "v1" || string(r2.Item.Value) != "v2" {
		t.Fatalf("lost history on reopen: r1=%+v r2=%+v", r1, r2)
	}
}

// Covers P03-REC-07: Failed sync with stabilized complete suffix applies on reopen once at its original index.
func TestFailedSyncCompleteSuffixRetainedHistory(t *testing.T) {
	mfs := testkit.NewModeledFS()
	mfs.SeedRootDir("/root")
	dir := filepath.Join("/root", "sync-ret-hist")
	s, _ := storage.CreateLocal(dir, storage.LocalOptions{FS: mfs})
	_, _ = s.Put([]byte("k"), []byte("v1"))

	mfs.SyncQueue = []testkit.SyncBehavior{{StabilizeBeforeErr: true, Err: errors.New("sync response lost")}}
	if _, err := s.Delete([]byte("k")); err == nil {
		t.Fatal("expected sync error")
	} else {
		assertStorageErr(t, err, model.ErrStorageFailure)
	}
	_ = s.Close()

	mfs.CrashPowerLoss()
	s2, rep, err := storage.OpenLocal(dir, storage.LocalOptions{FS: mfs})
	if err != nil || rep.AppliedIndex != 2 || rep.RepairedTail {
		t.Fatalf("reopen mismatch: rep=%+v err=%v", rep, err)
	}
	defer s2.Close()
	r1, _ := s2.GetAt([]byte("k"), 1)
	r2, _ := s2.GetAt([]byte("k"), 2)
	if !r1.Item.Found || string(r1.Item.Value) != "v1" || r2.Item.Found || !r2.Item.Deleted || r2.Item.TombstoneVersion != 2 {
		t.Fatalf("retained suffix history wrong: r1=%+v r2=%+v", r1, r2)
	}
}

// Covers P03-REC-08 & P03-INV-14: Stale/corrupt diagnostic exports never override local.wal as recovery authority.
func TestExportNotRecoveryAuthority(t *testing.T) {
	base := t.TempDir()
	dir := filepath.Join(base, "auth")
	s, _ := storage.CreateLocal(dir, storage.LocalOptions{})
	_, _ = s.Put([]byte("k"), []byte("stale-v1"))
	staleHist, err := s.ExportHistory()
	if err != nil {
		t.Fatal(err)
	}
	staleFile := filepath.Join(base, "stale.vdbhist")
	_ = os.WriteFile(staleFile, staleHist.RawBytes, 0o600)

	// Advance store after exporting stale image
	_, _ = s.Put([]byte("k"), []byte("newer-v2"))
	_, _ = s.Put([]byte("k2"), []byte("added-v3"))
	wantHist, _ := s.ExportHistory()
	_ = s.Close()

	// Normal reopen ignores external staleFile and reconstructs v3 from local.wal
	s2, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil || rep.AppliedIndex != 3 {
		t.Fatalf("OpenLocal ignored WAL or bad applied index: rep=%+v err=%v", rep, err)
	}
	gotHist, _ := s2.ExportHistory()
	if gotHist.SHA256 != wantHist.SHA256 {
		t.Fatal("reopened store history mismatched local.wal")
	}
	_ = s2.Close()

	// Copying an unrelated/corrupt diagnostic file INTO the store directory fails directory hygiene
	// cleanly rather than overriding local.wal or corrupting recovery!
	_ = os.WriteFile(filepath.Join(dir, "history.db"), []byte("CORRUPT-EXPORT"), 0o600)
	if _, _, err := storage.OpenLocal(dir, storage.LocalOptions{}); err == nil {
		t.Fatal("foreign diagnostic file inside store dir must refuse silently overriding state")
	}
	_ = os.Remove(filepath.Join(dir, "history.db"))
	s3, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s3.Close()
	if cur, _ := s3.ExportHistory(); cur.SHA256 != wantHist.SHA256 {
		t.Fatal("store state altered after foreign diagnostic file refusal")
	}
}

// Covers P03-EXP-01: VDB-DIAG-01 ExportCurrent remains byte-identical across Phase 02 & Phase 03.
func TestLegacyCurrentExportCompatibility(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "diag-compat")
	s, _ := storage.CreateLocal(dir, storage.LocalOptions{})
	defer s.Close()

	legacyOracle := testkit.NewStorageOracle()
	mvccOracle := testkit.NewMVCCOracle()

	_, _ = s.Put([]byte("a"), []byte("1"))
	legacyOracle.ApplyPut([]byte("a"), []byte("1"))
	mvccOracle.ApplyPut([]byte("a"), []byte("1"))

	_, _ = s.Put([]byte("b"), []byte("2"))
	legacyOracle.ApplyPut([]byte("b"), []byte("2"))
	mvccOracle.ApplyPut([]byte("b"), []byte("2"))

	_, _ = s.Delete([]byte("a")) // Tombstoned "a" MUST be omitted from VDB-DIAG-01
	legacyOracle.ApplyDelete([]byte("a"))
	mvccOracle.ApplyDelete([]byte("a"))

	_, _ = s.Delete([]byte("ghost"))
	legacyOracle.ApplyDelete([]byte("ghost"))
	mvccOracle.ApplyDelete([]byte("ghost"))

	img, err := s.ExportCurrent()
	if err != nil {
		t.Fatal(err)
	}
	wantMVCCDiag, wantBytes, _ := mvccOracle.CurrentDigestAt(4)
	if img.SHA256 != legacyOracle.CanonicalDigest() || img.SHA256 != wantMVCCDiag || !bytes.Equal(img.RawBytes, wantBytes) {
		t.Fatalf("VDB-DIAG-01 mismatch vs legacy/MVCC oracles")
	}
	if len(img.Entries) != 1 || string(img.Entries[0].Key) != "b" || img.Entries[0].MutationIndex != 2 {
		t.Fatalf("VDB-DIAG-01 exposed tombstone or wrong entry: %+v", img.Entries)
	}

	// Optional historical VDB-DIAG-01 at boundary 1 omits "b" and includes "a"
	img1, err := s.ExportAt(1)
	if err != nil || img1.AppliedIndex != 1 || len(img1.Entries) != 1 || string(img1.Entries[0].Key) != "a" {
		t.Fatalf("ExportAt(1) unexpected: (%+v, %v)", img1, err)
	}
}

// Covers P03-EXP-02 & P03-INV-15: Independently constructed VDB-HISTORY-01 golden hex bytes for empty v0 & sample.
func TestHistoryExportGoldenAndEmpty(t *testing.T) {
	if len(storage.HistoryMagic) != 14 || storage.HistoryMagic != "VDB-HISTORY-01" {
		t.Fatalf("HistoryMagic %q has len %d, want 14", storage.HistoryMagic, len(storage.HistoryMagic))
	}

	rawEmptyHex, err := os.ReadFile(filepath.Join("testdata", "golden_history_empty.hex"))
	if err != nil {
		t.Fatal(err)
	}
	wantEmpty, _ := hex.DecodeString(strings.TrimSpace(string(rawEmptyHex)))
	if len(wantEmpty) != 38 {
		t.Fatalf("empty fixture len = %d, want 38", len(wantEmpty))
	}
	const wantEmptySha = "d4e16434f09b210c7b4450e5d7566e1ef9be008f183b97aef98e19285f7ec600"

	dir := filepath.Join(t.TempDir(), "exp-golden")
	s, _ := storage.CreateLocal(dir, storage.LocalOptions{})
	defer s.Close()

	h0, err := s.ExportHistory()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(h0.RawBytes, wantEmpty) || hex.EncodeToString(h0.SHA256[:]) != wantEmptySha {
		t.Fatalf("empty VDB-HISTORY-01 mismatch:\ngot:  %x (%x)\nwant: %x (%s)", h0.RawBytes, h0.SHA256, wantEmpty, wantEmptySha)
	}

	// Construct exact sequence matching testdata/golden_history_sample.hex: Put("a",""), Delete("a"), Put("b","x")
	_, _ = s.Put([]byte("a"), []byte{})
	_, _ = s.Delete([]byte("a"))
	_, _ = s.Put([]byte("b"), []byte("x"))

	rawSampleHex, err := os.ReadFile(filepath.Join("testdata", "golden_history_sample.hex"))
	if err != nil {
		t.Fatal(err)
	}
	wantSample, _ := hex.DecodeString(strings.TrimSpace(string(rawSampleHex)))
	const wantSampleSha = "a7e17a23e1c118029f1bd90001b9825c4e9d02631670062440cd8d2d96a6d681"

	h3, err := s.ExportHistory()
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(h3.RawBytes, wantSample) || hex.EncodeToString(h3.SHA256[:]) != wantSampleSha {
		t.Fatalf("sample VDB-HISTORY-01 mismatch:\ngot:  %x (%x)\nwant: %x (%s)", h3.RawBytes, h3.SHA256, wantSample, wantSampleSha)
	}

	// Verify streaming ExportHistoryTo produces byte-for-byte identical output & SHA-256
	var streamBuf bytes.Buffer
	sum, err := s.ExportHistoryTo(&streamBuf)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(streamBuf.Bytes(), h3.RawBytes) || sum.SHA256 != h3.SHA256 || sum.BytesWritten != uint64(len(h3.RawBytes)) {
		t.Fatalf("streaming export mismatch: sum=%+v len=%d", sum, streamBuf.Len())
	}
}

// Covers P03-EXP-03 & P03-INV-15: Historical VDB-HISTORY-01 export omits future keys/records & matches live snapshots at each boundary.
func TestHistoricalExportOmitsFuture(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "exp-prefix")
	s, _ := storage.CreateLocal(dir, storage.LocalOptions{})
	defer s.Close()

	oracle := testkit.NewMVCCOracle()
	var liveSnapshots []storage.HistoryImage
	capture := func() {
		im, err := s.ExportHistory()
		if err != nil {
			t.Fatal(err)
		}
		liveSnapshots = append(liveSnapshots, im)
	}

	capture() // 0
	_, _ = s.Put([]byte("k1"), []byte("a"))
	oracle.ApplyPut([]byte("k1"), []byte("a"))
	capture() // 1
	_, _ = s.Delete([]byte("absent-gap"))
	oracle.ApplyDelete([]byte("absent-gap"))
	capture() // 2
	_, _ = s.Delete([]byte("k1"))
	oracle.ApplyDelete([]byte("k1"))
	capture() // 3
	_, _ = s.Put([]byte("future-only"), []byte("SECRET_FUTURE_BYTES"))
	oracle.ApplyPut([]byte("future-only"), []byte("SECRET_FUTURE_BYTES"))
	capture() // 4
	_, _ = s.Put([]byte("k1"), []byte("recreated"))
	oracle.ApplyPut([]byte("k1"), []byte("recreated"))
	capture() // 5

	for v := uint64(0); v <= 5; v++ {
		gotHist, err := s.ExportHistoryAt(v)
		if err != nil {
			t.Fatalf("ExportHistoryAt(%d): %v", v, err)
		}
		wantSha, wantRaw, _ := oracle.HistoryDigestAt(v)
		if !bytes.Equal(gotHist.RawBytes, liveSnapshots[v].RawBytes) || !bytes.Equal(gotHist.RawBytes, wantRaw) || gotHist.SHA256 != wantSha {
			t.Fatalf("ExportHistoryAt(%d) diverged from live/oracle", v)
		}
		if v < 4 && bytes.Contains(gotHist.RawBytes, []byte("SECRET_FUTURE_BYTES")) {
			t.Fatalf("ExportHistoryAt(%d) leaked future payload bytes!", v)
		}
	}
}

// Covers P03-EXP-04: Bytewise binary sorting (invalid UTF-8, 0x00, 0x7f, 0x80, 0xff, a vs aa) and logical preimage distinction.
func TestExportOrderingAndLogicalDistinction(t *testing.T) {
	buildStore := func(insertReverse bool, extraGap bool) storage.HistoryImage {
		d := filepath.Join(t.TempDir(), "order")
		s, err := storage.CreateLocal(d, storage.LocalOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer s.Close()

		// Identical logical mutations inserted in different orders across independent stores
		// Wait: to keep identical history PER key while testing map hash-order independence, apply same sequence across 2 stores
		// and separately verify strict unsigned byte order using high/null/prefix keys!
		orderedKeys := [][]byte{
			{0x00},
			[]byte("a"),
			[]byte("aa"),
			{0x7f},
			{0x80},
			{0xff, 0x00},
		}
		if insertReverse {
			for i := len(orderedKeys) - 1; i >= 0; i-- {
				_, _ = s.Put(orderedKeys[i], []byte{byte(i)})
			}
		} else {
			for i := 0; i < len(orderedKeys); i++ {
				_, _ = s.Put(orderedKeys[i], []byte{byte(i)})
			}
		}
		if extraGap {
			_, _ = s.Delete([]byte("gap"))
		}
		im, err := s.ExportHistory()
		if err != nil {
			t.Fatal(err)
		}
		return im
	}

	imFwd := buildStore(false, false)
	for i := 0; i < len(imFwd.Keys)-1; i++ {
		if bytes.Compare(imFwd.Keys[i].Key, imFwd.Keys[i+1].Key) >= 0 {
			t.Fatalf("keys not sorted by unsigned bytes: %x >= %x", imFwd.Keys[i].Key, imFwd.Keys[i+1].Key)
		}
	}
	// Two identical stores have distinct StoreIDs -> must yield byte-identical VDB-HISTORY-01 images
	imFwd2 := buildStore(false, false)
	if !bytes.Equal(imFwd.RawBytes, imFwd2.RawBytes) {
		t.Fatal("independent stores with identical sequence yielded differing VDB-HISTORY-01 bytes")
	}

	// Absent-delete boundary shift changes only BoundaryVersion in preimage
	imGap := buildStore(false, true)
	if imGap.BoundaryVersion != imFwd.BoundaryVersion+1 || imGap.TotalRecords != imFwd.TotalRecords || bytes.Equal(imGap.RawBytes, imFwd.RawBytes) {
		t.Fatal("absent-delete gap must distinguish boundary without adding records")
	}

	// Same current value but different historical mutations produce different VDB-HISTORY-01 preimages
	dA := filepath.Join(t.TempDir(), "diffA")
	dB := filepath.Join(t.TempDir(), "diffB")
	sA, _ := storage.CreateLocal(dA, storage.LocalOptions{})
	sB, _ := storage.CreateLocal(dB, storage.LocalOptions{})
	defer sA.Close()
	defer sB.Close()
	_, _ = sA.Put([]byte("k"), []byte("final"))
	_, _ = sA.Put([]byte("k"), []byte("final"))
	_, _ = sB.Delete([]byte("unused"))
	_, _ = sB.Put([]byte("k"), []byte("final"))

	diagA, _ := sA.ExportCurrent()
	diagB, _ := sB.ExportCurrent()
	histA, _ := sA.ExportHistory()
	histB, _ := sB.ExportHistory()
	if !bytes.Equal(diagA.RawBytes, diagB.RawBytes) {
		t.Fatalf("expected identical VDB-DIAG-01 bytes for both boundary-2 final=\"final\" states")
	}
	if bytes.Equal(histA.RawBytes, histB.RawBytes) || histA.SHA256 == histB.SHA256 {
		t.Fatal("expected distinct VDB-HISTORY-01 preimages when past histories differ")
	}
}

type pausingWriter struct {
	buf       bytes.Buffer
	pauseOnce sync.Once
	paused    chan struct{}
	resume    chan struct{}
}

func (pw *pausingWriter) Write(p []byte) (int, error) {
	pw.pauseOnce.Do(func() {
		close(pw.paused)
		select {
		case <-pw.resume:
		case <-time.After(5 * time.Second):
		}
	})
	return pw.buf.Write(p)
}

// Covers P03-EXP-05 & P03-INV-15: Pausing export stream mid-output does not block concurrent writes and yields pure old snapshot.
func TestPinnedExportDuringWrites(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "pin-export")
	s, _ := storage.CreateLocal(dir, storage.LocalOptions{})
	defer s.Close()

	_, _ = s.Put([]byte("k"), []byte("v1"))
	expectedBefore, err := s.ExportHistory()
	if err != nil {
		t.Fatal(err)
	}

	pw := &pausingWriter{
		paused: make(chan struct{}),
		resume: make(chan struct{}),
	}
	var resOnce sync.Once
	resume := func() { resOnce.Do(func() { close(pw.resume) }) }
	t.Cleanup(resume)

	type streamRes struct {
		sum storage.HistoryExportSummary
		err error
	}
	expDone := make(chan streamRes, 1)
	go func() {
		sum, eerr := s.ExportHistoryTo(pw)
		expDone <- streamRes{sum: sum, err: eerr}
	}()

	waitChTimeout(t, pw.paused, "pausingWriter")

	// Execute live writes WHILE export sink is paused! Writer MUST NOT wait for paused export!
	if w2, err := s.Put([]byte("k"), []byte("v2-concurrent")); err != nil || w2.Index != 2 {
		t.Fatalf("concurrent Put blocked or failed while export paused: (%+v, %v)", w2, err)
	}
	if w3, err := s.Put([]byte("new"), []byte("v3")); err != nil || w3.Index != 3 {
		t.Fatalf("concurrent Put #3 failed: (%+v, %v)", w3, err)
	}

	resume()
	sr := <-expDone
	if sr.err != nil {
		t.Fatalf("ExportHistoryTo failed: %v", sr.err)
	}
	if sr.sum.BoundaryVersion != 1 || sr.sum.SHA256 != expectedBefore.SHA256 || !bytes.Equal(pw.buf.Bytes(), expectedBefore.RawBytes) {
		t.Fatalf("pinned stream mixed old and new writes: sum=%+v", sr.sum)
	}
}

type failingExportWriter struct {
	failAfter int
	written   int
	shortZero bool
}

func (f *failingExportWriter) Write(p []byte) (int, error) {
	if f.shortZero {
		return 0, nil
	}
	if f.written >= f.failAfter {
		return 0, errors.New("sink disk full")
	}
	rem := f.failAfter - f.written
	if rem > len(p) {
		f.written += len(p)
		return len(p), nil
	}
	f.written += rem
	return rem, errors.New("short write then EIO")
}

// Covers P03-EXP-06 & P03-INV-16: MaxExportBytes limits and partial/short streaming writer failures do not poison store.
func TestExportLimitsAndSinkFailures(t *testing.T) {
	// Reject below-38-byte empty export limit cleanly without poisoning
	dirEmpty := filepath.Join(t.TempDir(), "exp-small-empty")
	se, err := storage.CreateLocal(dirEmpty, storage.LocalOptions{MaxExportBytes: 20})
	if err != nil {
		t.Fatal(err)
	}
	defer se.Close()
	if _, err := se.ExportHistory(); err == nil {
		t.Fatal("ExportHistory with MaxExportBytes=20 must fail")
	} else {
		assertStorageErr(t, err, model.ErrLimitExceeded)
	}

	dir := filepath.Join(t.TempDir(), "exp-fail-sink")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{MaxExportBytes: 80})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	_, _ = s.Put([]byte("k1"), []byte("payload-exceeding-limit-in-history"))
	_, _ = s.Put([]byte("k1"), []byte("second-record-pushes-over-80-bytes"))
	if _, err := s.ExportHistory(); err == nil {
		t.Fatal("oversized in-memory ExportHistory must fail")
	} else {
		assertStorageErr(t, err, model.ErrLimitExceeded)
	}

	// Nil writer rejected cleanly
	if _, err := s.ExportHistoryTo(nil); err == nil {
		t.Fatal("nil writer must fail")
	} else {
		assertStorageErr(t, err, model.ErrInvalidCommand)
	}

	// Short/failing sink returns ERR_IO with zeroed SHA256 (no false complete digest!)
	badSink := &failingExportWriter{failAfter: 25}
	sum, err := s.ExportHistoryTo(badSink)
	if err == nil {
		t.Fatal("failing export sink must fail")
	}
	assertStorageErr(t, err, model.ErrIO)
	if sum.BytesWritten != 25 || sum.SHA256 != ([32]byte{}) {
		t.Fatalf("incomplete export reported bad summary: %+v", sum)
	}

	// Zero-progress writer fails cleanly without hanging
	zeroSink := &failingExportWriter{shortZero: true}
	if sumZ, err := s.ExportHistoryTo(zeroSink); err == nil || sumZ.SHA256 != ([32]byte{}) {
		t.Fatalf("zero-progress export sink must fail: (%+v, %v)", sumZ, err)
	} else {
		assertStorageErr(t, err, model.ErrIO)
	}

	// Store remains completely healthy for writes and subsequent valid streaming exports!
	w3, err := s.Put([]byte("after-sink-err"), []byte("healthy"))
	if err != nil || w3.Index != 3 {
		t.Fatalf("store poisoned by failed diagnostic export: (%+v, %v)", w3, err)
	}
	var goodSink bytes.Buffer
	goodSum, err := s.ExportHistoryTo(&goodSink)
	if err != nil || goodSum.BoundaryVersion != 3 || goodSum.BytesWritten == 0 {
		t.Fatalf("healthy streaming export after sink errors failed: (%+v, %v)", goodSum, err)
	}
	_ = io.Discard
}
