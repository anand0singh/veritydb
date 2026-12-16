package storage_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/internal/storage/journal"
	"veritydb/internal/testkit"
)

func TestPositiveShortWritesAndZeroProgress(t *testing.T) {
	// 1. Positive short writes over multiple Write calls succeed with 1 frame & 1 Sync
	mfs := testkit.NewModeledFS()
	mfs.SeedRootDir("/root")
	dir := filepath.Join("/root", "shortw")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{FS: mfs})
	if err != nil {
		t.Fatal(err)
	}
	mfs.ClearTrace()
	mfs.WriteQueue = []testkit.WriteBehavior{
		{MaxBytes: 5},
		{MaxBytes: 7},
		{MaxBytes: 4},
	}
	res, err := s.Put([]byte("k"), []byte("val"))
	if err != nil || res.Index != 1 {
		t.Fatalf("short writes failed: (%+v, %v)", res, err)
	}
	syncCount := 0
	for _, op := range mfs.TraceOps() {
		if op.Kind == "Sync" {
			syncCount++
		}
	}
	if syncCount != 1 {
		t.Fatalf("expected 1 Sync after chunked writes, got %d", syncCount)
	}
	_ = s.Close()

	// Reopen verifies exact 1 frame
	s2, rep, err := storage.OpenLocal(dir, storage.LocalOptions{FS: mfs})
	if err != nil || rep.ValidRecords != 1 {
		t.Fatalf("reopen shortw: rep=%+v err=%v", rep, err)
	}
	_ = s2.Close()

	// 2. Zero-progress, impossible counts, and positive write + error poison the store
	intPtr := func(v int) *int { return &v }
	badCases := []struct {
		name  string
		queue []testkit.WriteBehavior
	}{
		{"zero_progress_nil_err", func() []testkit.WriteBehavior {
			q := make([]testkit.WriteBehavior, 10)
			for i := range q {
				q[i] = testkit.WriteBehavior{ExactN: intPtr(0)}
			}
			return q
		}()},
		{"negative_count", []testkit.WriteBehavior{{ExactN: intPtr(-1)}}},
		{"impossible_count_over_len", []testkit.WriteBehavior{{ExactN: intPtr(999999)}}},
		{"positive_prefix_with_error", []testkit.WriteBehavior{{MaxBytes: 10, WriteFirst: true, Err: errors.New("EIO")}}},
	}

	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			f := testkit.NewModeledFS()
			f.SeedRootDir("/root")
			d := filepath.Join("/root", tc.name)
			st, err := storage.CreateLocal(d, storage.LocalOptions{FS: f})
			if err != nil {
				t.Fatal(err)
			}
			f.WriteQueue = tc.queue
			if _, err := st.Put([]byte("a"), []byte("b")); err == nil {
				t.Fatalf("%s: expected write failure", tc.name)
			} else {
				assertStorageErr(t, err, model.ErrStorageFailure)
			}
			if st.Status().Healthy {
				t.Fatalf("%s: store must be poisoned", tc.name)
			}
			// Subsequent writes must be rejected BEFORE reaching disk adapter
			f.ClearTrace()
			if _, err := st.Put([]byte("c"), []byte("d")); err == nil {
				t.Fatalf("%s: poisoned store must reject subsequent write", tc.name)
			} else {
				assertStorageErr(t, err, model.ErrPoisoned)
			}
			if len(f.TraceOps()) != 0 {
				t.Fatalf("%s: poisoned store called disk adapter: %+v", tc.name, f.TraceOps())
			}
			_ = st.Close()
		})
	}
}

func TestAppendErrorBeforeBytesAndMidFrame(t *testing.T) {
	for _, tc := range []struct {
		name     string
		behavior testkit.WriteBehavior
		wantDisc int64
	}{
		{"before_bytes", testkit.WriteBehavior{MaxBytes: 0, WriteFirst: false, Err: errors.New("ENOSPC")}, 0},
		{"mid_header", testkit.WriteBehavior{MaxBytes: 10, WriteFirst: true, Err: errors.New("EIO")}, 10},
		{"mid_payload", testkit.WriteBehavior{MaxBytes: 28, WriteFirst: true, Err: errors.New("EIO")}, 28},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mfs := testkit.NewModeledFS()
			mfs.SeedRootDir("/root")
			dir := filepath.Join("/root", tc.name)
			s, err := storage.CreateLocal(dir, storage.LocalOptions{FS: mfs})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.Put([]byte("seed"), []byte("ok")); err != nil {
				t.Fatal(err)
			}
			mfs.WriteQueue = []testkit.WriteBehavior{tc.behavior}
			if _, err := s.Put([]byte("fail"), []byte("payload")); err == nil {
				t.Fatal("expected write failure")
			} else {
				assertStorageErr(t, err, model.ErrStorageFailure)
			}
			_ = s.Close()

			s2, rep, err := storage.OpenLocal(dir, storage.LocalOptions{FS: mfs})
			if err != nil {
				t.Fatalf("reopen after %s failed: %v", tc.name, err)
			}
			defer s2.Close()
			if rep.AppliedIndex != 1 || rep.DiscardedBytes != tc.wantDisc {
				t.Fatalf("%s: AppliedIndex=%d DiscardedBytes=%d (want 1, %d)", tc.name, rep.AppliedIndex, rep.DiscardedBytes, tc.wantDisc)
			}
		})
	}
}

func TestFailedSyncVolatileSuffixLost(t *testing.T) {
	mfs := testkit.NewModeledFS()
	mfs.SeedRootDir("/root")
	dir := filepath.Join("/root", "sync-lost")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{FS: mfs})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}

	// Fail Sync BEFORE stabilizing record 2
	mfs.SyncQueue = []testkit.SyncBehavior{{StabilizeBeforeErr: false, Err: errors.New("EIO sync")}}
	if _, err := s.Put([]byte("k2"), []byte("v2")); err == nil {
		t.Fatal("expected sync error")
	} else {
		assertStorageErr(t, err, model.ErrStorageFailure)
	}
	// Poisoned instance must reject reads and further writes without hitting disk
	mfs.ClearTrace()
	if _, err := s.Get([]byte("k1")); err == nil {
		t.Fatal("poisoned Get must fail")
	} else {
		assertStorageErr(t, err, model.ErrPoisoned)
	}
	if _, err := s.Put([]byte("k3"), []byte("v3")); err == nil {
		t.Fatal("poisoned Put must fail")
	} else {
		assertStorageErr(t, err, model.ErrPoisoned)
	}
	if len(mfs.TraceOps()) != 0 {
		t.Fatalf("poisoned store accessed disk: %+v", mfs.TraceOps())
	}
	_ = s.Close()

	// Power loss discards volatile record 2; reopen recovers index 1
	mfs.CrashPowerLoss()
	s2, rep, err := storage.OpenLocal(dir, storage.LocalOptions{FS: mfs})
	if err != nil {
		t.Fatalf("reopen failed: %v", err)
	}
	defer s2.Close()
	if rep.AppliedIndex != 1 {
		t.Fatalf("AppliedIndex = %d, want 1", rep.AppliedIndex)
	}
	if r2, _ := s2.Get([]byte("k2")); r2.Found {
		t.Fatalf("lost volatile k2 unexpectedly present")
	}
}

func TestFailedSyncStableSuffixRetained(t *testing.T) {
	mfs := testkit.NewModeledFS()
	mfs.SeedRootDir("/root")
	dir := filepath.Join("/root", "sync-retained")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{FS: mfs})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}

	// Simulate disk stabilizing record 2 before returning sync error!
	mfs.SyncQueue = []testkit.SyncBehavior{{StabilizeBeforeErr: true, Err: errors.New("sync ack lost")}}
	if _, err := s.Put([]byte("k2"), []byte("v2")); err == nil {
		t.Fatal("expected sync error")
	} else {
		assertStorageErr(t, err, model.ErrStorageFailure)
	}
	if s.Status().Healthy {
		t.Fatal("store must be poisoned after ambiguous sync error")
	}
	_ = s.Close()

	// Even after power loss, durable record 2 MUST recover exactly once at index 2
	mfs.CrashPowerLoss()
	s2, rep, err := storage.OpenLocal(dir, storage.LocalOptions{FS: mfs})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer s2.Close()
	if rep.AppliedIndex != 2 || rep.RepairedTail {
		t.Fatalf("expected AppliedIndex=2 without tail repair, got %+v", rep)
	}
	r2, err := s2.Get([]byte("k2"))
	if err != nil || !r2.Found || string(r2.Value) != "v2" || r2.MutationIndex != 2 {
		t.Fatalf("k2 = (%+v, %v)", r2, err)
	}
}

func TestTruncateAndRepairSyncErrors(t *testing.T) {
	createWithTail := func(mfs *testkit.ModeledFS, dir string) {
		mfs.SeedRootDir("/root")
		s, err := storage.CreateLocal(dir, storage.LocalOptions{FS: mfs})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = s.Put([]byte("a"), []byte("1"))
		_ = s.Close()
		walPath := filepath.Join(dir, "local.wal")
		b, _ := mfs.StableBytes(walPath)
		v2Hdr, _ := journal.HeaderFromLimits(journal.FormatVersion2, journal.StoreID{1}, model.DefaultLimits())
		f2, _ := journal.EncodePrimitiveFrameForHeader(v2Hdr, journal.Record{Index: 2, Kind: journal.KindPut, Key: []byte("b"), Value: []byte("2")})
		mfs.PutRawStableFile(walPath, append(b, f2[:10]...))
	}

	// Truncate error
	mfs1 := testkit.NewModeledFS()
	d1 := filepath.Join("/root", "trunc-err")
	createWithTail(mfs1, d1)
	mfs1.TruncateErrs = []error{errors.New("truncate EIO")}
	if _, _, err := storage.OpenLocal(d1, storage.LocalOptions{FS: mfs1}); err == nil {
		t.Fatal("expected truncate failure")
	}
	// Lock must be released so subsequent open succeeds cleanly
	s1, rep1, err := storage.OpenLocal(d1, storage.LocalOptions{FS: mfs1})
	if err != nil || !rep1.RepairedTail || rep1.DiscardedBytes != 10 {
		t.Fatalf("subsequent repair failed: rep=%+v err=%v", rep1, err)
	}
	_ = s1.Close()

	// Repair sync error
	mfs2 := testkit.NewModeledFS()
	d2 := filepath.Join("/root", "repair-sync-err")
	createWithTail(mfs2, d2)
	mfs2.SyncQueue = []testkit.SyncBehavior{{Err: errors.New("repair sync EIO")}}
	if _, _, err := storage.OpenLocal(d2, storage.LocalOptions{FS: mfs2}); err == nil {
		t.Fatal("expected repair sync failure")
	}
	// Lock released; next open repairs & continues
	s2, _, err := storage.OpenLocal(d2, storage.LocalOptions{FS: mfs2})
	if err != nil {
		t.Fatal(err)
	}
	w2, err := s2.Put([]byte("next"), []byte("ok"))
	if err != nil || w2.Index != 2 {
		t.Fatalf("append after repair = (%+v, %v)", w2, err)
	}
	_ = s2.Close()
}

func TestReadIOErrorIsNotEOF(t *testing.T) {
	// Direct ScanReader tests with non-EOF read errors + chunked reads + zero progress
	hdr, _ := journal.EncodeHeader(journal.Header{
		Version: journal.FormatVersion1, Purpose: journal.PurposeLocal, Encoding: journal.EncodingBigEnd,
		StoreID: journal.StoreID{1}, MaxKeyBytes: 1024, MaxValueBytes: 65536, MaxPayloadBytes: 8 + 1024 + 65536,
	})
	f1, _ := journal.EncodeFrame(journal.Record{Index: 1, Kind: journal.KindPut, Key: []byte("a"), Value: []byte("b")}, 1024, 65536)
	full := append(append([]byte(nil), hdr...), f1...)

	// 1. Short chunked reads succeed cleanly
	mfs := testkit.NewModeledFS()
	mfs.SeedRootDir("/root")
	dir := filepath.Join("/root", "ioerr")
	mfs.PutRawStableFile(filepath.Join(dir, "LOCK"), nil)
	mfs.PutRawStableFile(filepath.Join(dir, "local.wal"), full)
	mfs.ReadQueue = []testkit.ReadBehavior{
		{MaxBytes: 13},
		{MaxBytes: 17},
		{MaxBytes: 5},
	}
	s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{FS: mfs})
	if err != nil || rep.AppliedIndex != 1 {
		t.Fatalf("chunked read open failed: rep=%+v err=%v", rep, err)
	}
	_ = s.Close()

	// 2. Partial read + non-EOF error during frame header/body must return ScanIOError, never truncate
	mfs.ReadQueue = []testkit.ReadBehavior{
		{MaxBytes: 64},
		{MaxBytes: 6, Err: errors.New("disk read hardware error")},
	}
	if _, _, err := storage.OpenLocal(dir, storage.LocalOptions{FS: mfs}); err == nil {
		t.Fatal("expected read I/O failure")
	} else {
		assertStorageErr(t, err, model.ErrIO)
	}
	// File unchanged
	after, _ := mfs.StableBytes(filepath.Join(dir, "local.wal"))
	if !bytes.Equal(full, after) {
		t.Fatalf("read I/O error mutated file")
	}

	// 3. Zero-progress reader fails with ErrIO without hanging
	zeroQ := make([]testkit.ReadBehavior, 12)
	zeroInt := 0
	for i := range zeroQ {
		zeroQ[i] = testkit.ReadBehavior{ExactN: &zeroInt}
	}
	mfs.ReadQueue = zeroQ
	if _, _, err := storage.OpenLocal(dir, storage.LocalOptions{FS: mfs}); err == nil {
		t.Fatal("zero-progress reader must fail")
	} else {
		assertStorageErr(t, err, model.ErrIO)
	}
}

func TestStorageFullPermissionAndSyncErrors(t *testing.T) {
	// Modeled ENOSPC, EACCES, and SyncDir error propagation preserving wrapped causes
	mfs := testkit.NewModeledFS()
	mfs.SeedRootDir("/root")

	// Permission-like failure on OpenFile
	dPerm := filepath.Join("/root", "eacces")
	mfs.OpenFileHooks["*"] = []error{os.ErrPermission}
	if _, err := storage.CreateLocal(dPerm, storage.LocalOptions{FS: mfs}); err == nil || !errors.Is(err, os.ErrPermission) {
		t.Fatalf("expected wrapped os.ErrPermission, got %v", err)
	}

	// ENOSPC during Put
	dEnospc := filepath.Join("/root", "enospc")
	s, err := storage.CreateLocal(dEnospc, storage.LocalOptions{FS: mfs})
	if err != nil {
		t.Fatal(err)
	}
	mfs.WriteQueue = []testkit.WriteBehavior{{Err: syscall.ENOSPC}}
	if _, err := s.Put([]byte("k"), []byte("v")); err == nil || !errors.Is(err, syscall.ENOSPC) {
		t.Fatalf("expected wrapped ENOSPC, got %v", err)
	} else {
		assertStorageErr(t, err, model.ErrStorageFailure)
	}
	_ = s.Close()

	// Real non-privileged failure: CreateLocal where parent path is a regular file
	parentFile := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(parentFile, []byte("file"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := storage.CreateLocal(filepath.Join(parentFile, "child"), storage.LocalOptions{}); err == nil {
		t.Fatal("CreateLocal beneath file parent must fail")
	}
}

func TestCleanReopenAfterAcknowledgedWrites(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "clean-reopen")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	sid := s.Status().StoreID
	oracle := testkit.NewStorageOracle()
	for i := 0; i < 10; i++ {
		k := []byte{byte('a' + i%3)}
		v := []byte{byte('0' + i)}
		_, _ = s.Put(k, v)
		oracle.ApplyPut(k, v)
	}
	_, _ = s.Delete([]byte("b"))
	oracle.ApplyDelete([]byte("b"))
	_ = s.Close()

	s2, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if rep.StoreID != sid || rep.AppliedIndex != 11 || rep.DiscardedBytes != 0 || rep.RepairedTail || rep.Status != journal.ScanCleanEOF {
		t.Fatalf("unexpected clean reopen report: %+v", rep)
	}
	img, _ := s2.ExportCurrent()
	if img.SHA256 != oracle.CanonicalDigest() {
		t.Fatal("reopened digest mismatch")
	}
	// Continue writing at index 12 without duplication
	w12, err := s2.Put([]byte("cont"), []byte("yes"))
	if err != nil || w12.Index != 12 {
		t.Fatalf("expected index 12, got (%+v, %v)", w12, err)
	}
	_ = s2.Close()
}

func TestExhaustiveValidTailCutPoints(t *testing.T) {
	baseDir := t.TempDir()
	// Build a clean 1-record baseline WAL
	seedDir := filepath.Join(baseDir, "seed")
	s, err := storage.CreateLocal(seedDir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put([]byte("seed"), []byte{0x01, 0x02}); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	prefixBytes, err := os.ReadFile(filepath.Join(seedDir, "local.wal"))
	if err != nil {
		t.Fatal(err)
	}

	frames := []struct {
		name string
		rec  journal.Record
	}{
		{"put_binary", journal.Record{Index: 2, Kind: journal.KindPut, Key: []byte{0x00, 0xfe}, Value: []byte{0xde, 0xad, 0xbe, 0xef}}},
		{"delete_op", journal.Record{Index: 2, Kind: journal.KindDelete, Key: []byte("seed")}},
	}

	v2Hdr, _ := journal.HeaderFromLimits(journal.FormatVersion2, journal.StoreID{1}, model.DefaultLimits())
	for _, fr := range frames {
		frameBytes, err := journal.EncodePrimitiveFrameForHeader(v2Hdr, fr.rec)
		if err != nil {
			t.Fatal(err)
		}

		// Test every single cut point 0..len(frameBytes)
		for cut := 0; cut <= len(frameBytes); cut++ {
			subDir := filepath.Join(baseDir, fr.name, string(rune('0'+cut/100))+string(rune('0'+(cut/10)%10))+string(rune('0'+cut%10)))
			if err := os.MkdirAll(subDir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(subDir, "LOCK"), nil, 0o600); err != nil {
				t.Fatal(err)
			}
			walData := append(append([]byte(nil), prefixBytes...), frameBytes[:cut]...)
			walPath := filepath.Join(subDir, "local.wal")
			if err := os.WriteFile(walPath, walData, 0o600); err != nil {
				t.Fatal(err)
			}

			vrep, verr := storage.VerifyLocal(subDir, storage.VerifyOptions{})
			if cut == 0 || cut == len(frameBytes) {
				if verr != nil || vrep.Status != journal.ScanCleanEOF {
					t.Fatalf("%s cut=%d: VerifyLocal got (%+v, %v), want CLEAN_EOF", fr.name, cut, vrep, verr)
				}
			} else {
				if verr == nil || vrep.Status != journal.ScanIncompleteTail || vrep.DiscardBytes != int64(cut) {
					t.Fatalf("%s cut=%d: VerifyLocal got (%+v, %v), want INCOMPLETE_TAIL discard=%d", fr.name, cut, vrep, verr, cut)
				}
				// Verify did not mutate the file
				rawAfterVerify, _ := os.ReadFile(walPath)
				if !bytes.Equal(rawAfterVerify, walData) {
					t.Fatalf("%s cut=%d: VerifyLocal mutated file", fr.name, cut)
				}
			}

			// OpenLocal repairs tail iff 0 < cut < len(frameBytes)
			sOpen, orep, oerr := storage.OpenLocal(subDir, storage.LocalOptions{})
			if oerr != nil {
				t.Fatalf("%s cut=%d: OpenLocal failed: %v", fr.name, cut, oerr)
			}
			if cut == 0 {
				if orep.RepairedTail || orep.AppliedIndex != 1 {
					t.Fatalf("%s cut=0 unexpected report: %+v", fr.name, orep)
				}
			} else if cut == len(frameBytes) {
				if orep.RepairedTail || orep.AppliedIndex != 2 {
					t.Fatalf("%s cut=full unexpected report: %+v", fr.name, orep)
				}
			} else {
				if !orep.RepairedTail || orep.DiscardedBytes != int64(cut) || orep.AppliedIndex != 1 || orep.FinalSize != int64(len(prefixBytes)) {
					t.Fatalf("%s cut=%d unexpected repair report: %+v", fr.name, cut, orep)
				}
				// Subsequent write succeeds at index 2
				w2, err := sOpen.Put([]byte("next"), []byte("ok"))
				if err != nil || w2.Index != 2 {
					t.Fatalf("%s cut=%d next write failed: (%+v, %v)", fr.name, cut, w2, err)
				}
			}
			_ = sOpen.Close()
		}
	}
}

func TestContradictoryShortTails(t *testing.T) {
	baseDir := t.TempDir()
	seedDir := filepath.Join(baseDir, "seed")
	s, _ := storage.CreateLocal(seedDir, storage.LocalOptions{})
	_, _ = s.Put([]byte("a"), []byte("1"))
	_ = s.Close()
	prefix, _ := os.ReadFile(filepath.Join(seedDir, "local.wal"))

	v2Hdr, _ := journal.HeaderFromLimits(journal.FormatVersion2, journal.StoreID{1}, model.DefaultLimits())
	validFrame, _ := journal.EncodePrimitiveFrameForHeader(v2Hdr, journal.Record{Index: 2, Kind: journal.KindPut, Key: []byte("b"), Value: []byte("2")})

	cases := []struct {
		name string
		tail []byte
	}{
		{"bad_magic_prefix", []byte("VLX")},
		{"bad_index_byte_in_partial_hdr", func() []byte {
			t := append([]byte(nil), validFrame[:16]...)
			t[15] = 99 // index=99 instead of 2
			return t
		}()},
		{"nonzero_flags_in_partial_hdr", func() []byte {
			t := append([]byte(nil), validFrame[:19]...)
			t[17] = 1
			return t
		}()},
		{"bad_partial_header_crc_prefix", func() []byte {
			t := append([]byte(nil), validFrame[:22]...)
			t[20] ^= 0xff
			return t
		}()},
		{"impossible_put_key_len_in_partial_payload", func() []byte {
			// Full valid header for PUT with L=10 (max key=2), followed by partial payload declaring keyLen=999
			t := append([]byte(nil), validFrame[:28]...)
			binary.BigEndian.PutUint32(t[24:28], 999)
			return t
		}()},
		{"contradictory_partial_trailer_crc", func() []byte {
			t := append([]byte(nil), validFrame[:len(validFrame)-2]...)
			t[len(t)-1] ^= 0xff
			return t
		}()},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := filepath.Join(baseDir, tc.name)
			_ = os.MkdirAll(d, 0o700)
			_ = os.WriteFile(filepath.Join(d, "LOCK"), nil, 0o600)
			walData := append(append([]byte(nil), prefix...), tc.tail...)
			_ = os.WriteFile(filepath.Join(d, "local.wal"), walData, 0o600)

			vrep, verr := storage.VerifyLocal(d, storage.VerifyOptions{})
			if verr == nil || vrep.Status != journal.ScanCorrupt {
				t.Fatalf("%s: VerifyLocal got (%+v, %v), want CORRUPT", tc.name, vrep, verr)
			}
			if _, _, err := storage.OpenLocal(d, storage.LocalOptions{}); err == nil {
				t.Fatalf("%s: OpenLocal must fail closed on contradictory short tail", tc.name)
			}
			after, _ := os.ReadFile(filepath.Join(d, "local.wal"))
			if !bytes.Equal(after, walData) {
				t.Fatalf("%s: contradictory tail was modified!", tc.name)
			}
		})
	}
}

func TestCompleteLastFrameCorruption(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "corrupt-last")
	s, _ := storage.CreateLocal(dir, storage.LocalOptions{})
	_, _ = s.Put([]byte("k1"), []byte("v1"))
	_, _ = s.Put([]byte("k2"), []byte("v2"))
	_ = s.Close()

	walPath := filepath.Join(dir, "local.wal")
	walBytes, _ := os.ReadFile(walPath)
	// Flip byte in payload of complete last frame
	walBytes[len(walBytes)-6] ^= 0x01
	_ = os.WriteFile(walPath, walBytes, 0o600)

	vrep, verr := storage.VerifyLocal(dir, storage.VerifyOptions{})
	if verr == nil || vrep.Status != journal.ScanCorrupt {
		t.Fatalf("VerifyLocal got (%+v, %v), want CORRUPT", vrep, verr)
	}
	if _, _, err := storage.OpenLocal(dir, storage.LocalOptions{}); err == nil {
		t.Fatal("OpenLocal must fail closed on complete corrupt last frame")
	}
	after, _ := os.ReadFile(walPath)
	if !bytes.Equal(after, walBytes) {
		t.Fatal("corrupt complete last frame was truncated!")
	}
}

func TestMiddleCorruptionNoResync(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "corrupt-mid")
	s, _ := storage.CreateLocal(dir, storage.LocalOptions{})
	_, _ = s.Put([]byte("k1"), []byte("VL01-embedded"))
	w2, _ := s.Put([]byte("k2"), []byte("bad"))
	_, _ = s.Put([]byte("k3"), []byte("good"))
	_ = s.Close()
	_ = w2

	walPath := filepath.Join(dir, "local.wal")
	walBytes, _ := os.ReadFile(walPath)
	// Locate frame 2 end offset and corrupt frame 2 payload
	f1, _ := journal.EncodeFrame(journal.Record{Index: 1, Kind: journal.KindPut, Key: []byte("k1"), Value: []byte("VL01-embedded")}, 1024, 65536)
	midOffset := 64 + len(f1)
	walBytes[midOffset+26] ^= 0xff
	_ = os.WriteFile(walPath, walBytes, 0o600)

	vrep, verr := storage.VerifyLocal(dir, storage.VerifyOptions{})
	if verr == nil || vrep.Status != journal.ScanCorrupt || vrep.FirstInvalidOffset != int64(midOffset) || vrep.ValidRecords != 1 {
		t.Fatalf("VerifyLocal unexpected: rep=%+v err=%v", vrep, verr)
	}
	if _, _, err := storage.OpenLocal(dir, storage.LocalOptions{}); err == nil {
		t.Fatal("OpenLocal must fail on middle corruption")
	}
	after, _ := os.ReadFile(walPath)
	if !bytes.Equal(after, walBytes) {
		t.Fatal("middle-corrupted file was modified")
	}
}

func TestCompleteValidUnacknowledgedSuffix(t *testing.T) {
	mfs := testkit.NewModeledFS()
	mfs.SeedRootDir("/root")
	dir := filepath.Join("/root", "unack-valid")
	s, _ := storage.CreateLocal(dir, storage.LocalOptions{FS: mfs})
	_, _ = s.Put([]byte("k1"), []byte("v1"))
	_ = s.Close()

	// Append a complete valid frame 2 directly (as if client crashed before ACK)
	walPath := filepath.Join(dir, "local.wal")
	b, _ := mfs.StableBytes(walPath)
	v2Hdr, _ := journal.HeaderFromLimits(journal.FormatVersion2, journal.StoreID{1}, model.DefaultLimits())
	f2, _ := journal.EncodePrimitiveFrameForHeader(v2Hdr, journal.Record{Index: 2, Kind: journal.KindPut, Key: []byte("k2"), Value: []byte("v2")})
	mfs.PutRawStableFile(walPath, append(b, f2...))
	mfs.ClearTrace()

	s2, rep, err := storage.OpenLocal(dir, storage.LocalOptions{FS: mfs})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if rep.AppliedIndex != 2 || !rep.SyncBarriersPassed {
		t.Fatalf("expected AppliedIndex=2 and SyncBarriersPassed=true, got %+v", rep)
	}
	if !testkit.HasSubsequence(mfs.TraceOps(), "Sync:wal", "SyncDir") {
		t.Fatalf("clean recovery must sync WAL and dir before admission: %+v", mfs.TraceOps())
	}
	r2, _ := s2.Get([]byte("k2"))
	if !r2.Found || string(r2.Value) != "v2" {
		t.Fatalf("complete valid suffix missing after reopen: %+v", r2)
	}
}

func TestReadOnlyVerificationPurity(t *testing.T) {
	mfs := testkit.NewModeledFS()
	mfs.SeedRootDir("/root")
	dir := filepath.Join("/root", "verify-pure")
	s, _ := storage.CreateLocal(dir, storage.LocalOptions{FS: mfs})
	_, _ = s.Put([]byte("k1"), []byte("v1"))
	_ = s.Close()

	walPath := filepath.Join(dir, "local.wal")
	cleanBytes, _ := mfs.StableBytes(walPath)

	// Add incomplete tail and check VerifyLocal makes ZERO Sync/Truncate/OpenWrite calls
	v2Hdr, _ := journal.HeaderFromLimits(journal.FormatVersion2, journal.StoreID{1}, model.DefaultLimits())
	f2, _ := journal.EncodePrimitiveFrameForHeader(v2Hdr, journal.Record{Index: 2, Kind: journal.KindPut, Key: []byte("k2"), Value: []byte("v2")})
	tailWal := append(append([]byte(nil), cleanBytes...), f2[:12]...)
	mfs.PutRawStableFile(walPath, tailWal)
	mfs.ClearTrace()

	vrep, verr := storage.VerifyLocal(dir, storage.VerifyOptions{FS: mfs})
	if verr == nil || vrep.Status != journal.ScanIncompleteTail || !vrep.HasPrefixDigest {
		t.Fatalf("VerifyLocal unexpected: rep=%+v err=%v", vrep, verr)
	}
	for _, op := range mfs.TraceOps() {
		if op.Kind == "Write" || op.Kind == "Truncate" || op.Kind == "Sync" || op.Kind == "SyncDir" {
			t.Fatalf("VerifyLocal performed mutating/sync operation %+v", op)
		}
	}
	after, _ := mfs.StableBytes(walPath)
	if !bytes.Equal(after, tailWal) {
		t.Fatal("VerifyLocal altered file bytes")
	}
}
