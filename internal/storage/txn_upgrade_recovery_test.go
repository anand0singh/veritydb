package storage_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/internal/storage/journal"
	"veritydb/internal/testkit"
	"veritydb/internal/transaction"
)

func loadHexFixture(t *testing.T, rel string) []byte {
	t.Helper()
	raw, err := os.ReadFile(rel)
	if err != nil {
		t.Fatalf("read %s: %v", rel, err)
	}
	b, err := hex.DecodeString(strings.TrimSpace(string(raw)))
	if err != nil {
		t.Fatalf("decode hex %s: %v", rel, err)
	}
	return b
}

// Covers P04-FMT-03 & P04-REC-01: Genuine v1 legacy store remains primitive-compatible without
// implicit upgrade, refuses transactions with ERR_UPGRADE_REQUIRED, and explicitly upgrades to v2 cleanly.
func TestLegacyV1CompatibilityAndExplicitUpgrade(t *testing.T) {
	legacyWAL := loadHexFixture(t, filepath.Join("testdata", "phase03_legacy_v1_wal.hex"))
	manifestBytes, err := os.ReadFile(filepath.Join("testdata", "phase03_legacy_manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var man struct {
		WALSHA256     string `json:"wal_sha256"`
		AppliedIndex  uint64 `json:"applied_index"`
		DiagSHA256    string `json:"diag_sha256"`
		HistorySHA256 string `json:"history_sha256"`
	}
	if err := json.Unmarshal(manifestBytes, &man); err != nil {
		t.Fatal(err)
	}
	sumInit := sha256.Sum256(legacyWAL)
	if hex.EncodeToString(sumInit[:]) != man.WALSHA256 {
		t.Fatalf("phase03_legacy_v1_wal.hex checksum changed!")
	}

	// Also verify P04-FMT-03 empty v1 store behavior
	emptyV1Dir := filepath.Join(t.TempDir(), "empty-v1")
	sEmptyV1, err := storage.CreateLocal(emptyV1Dir, storage.LocalOptions{FormatVersion: journal.FormatVersion1})
	if err != nil {
		t.Fatal(err)
	}
	if st := sEmptyV1.Status(); st.FormatVersion != 1 || st.SupportsTransactions {
		t.Fatalf("empty v1 store status wrong: %+v", st)
	}
	xferDummy, _ := model.NewTransferCommand(cidHex(1), 1, []byte("a"), []byte("b"), 1, model.DefaultLimits())
	if _, exErr := sEmptyV1.Execute(context.Background(), xferDummy); exErr == nil {
		t.Fatal("empty v1 allowed Execute")
	} else if code, _ := model.ErrorCodeOf(exErr); code != model.ErrUpgradeRequired {
		t.Fatalf("expected ERR_UPGRADE_REQUIRED on v1 store, got %v", exErr)
	}
	_ = sEmptyV1.Close()

	// Seed clean disposable directory with exact untouched Phase 03 v1 fixture
	dir := filepath.Join(t.TempDir(), "legacy-compat")
	_ = os.MkdirAll(dir, 0o700)
	_ = os.WriteFile(filepath.Join(dir, "LOCK"), nil, 0o600)
	walPath := filepath.Join(dir, "local.wal")
	_ = os.WriteFile(walPath, legacyWAL, 0o600)

	// Open as v1: exact historical digests match, Status shows format v1, Execute returns ERR_UPGRADE_REQUIRED without touching WAL!
	s1, rep1, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if rep1.Header.Version != 1 || rep1.AppliedIndex != man.AppliedIndex {
		t.Fatalf("v1 open mismatch: %+v", rep1)
	}
	if st := s1.Status(); st.FormatVersion != 1 || st.SupportsTransactions {
		t.Fatalf("v1 status wrong: %+v", st)
	}
	dImg, _ := s1.ExportCurrent()
	hImg, _ := s1.ExportHistory()
	if hex.EncodeToString(dImg.SHA256[:]) != man.DiagSHA256 || hex.EncodeToString(hImg.SHA256[:]) != man.HistorySHA256 {
		t.Fatalf("legacy fixture diagnostic digests mismatched pre-Phase04 capture")
	}
	if _, err := s1.Execute(context.Background(), xferDummy); err == nil {
		t.Fatal("v1 store accepted Execute before upgrade")
	} else if code, _ := model.ErrorCodeOf(err); code != model.ErrUpgradeRequired {
		t.Fatalf("expected ERR_UPGRADE_REQUIRED on nonempty v1 store, got %v", err)
	}
	_ = s1.Close()
	afterNoOp, _ := os.ReadFile(walPath)
	if !bytes.Equal(afterNoOp, legacyWAL) {
		t.Fatal("refused Execute mutated v1 WAL")
	}

	// Primitives still emit VL01 on v1 store
	dirPrimV1 := filepath.Join(t.TempDir(), "legacy-prim")
	_ = os.MkdirAll(dirPrimV1, 0o700)
	_ = os.WriteFile(filepath.Join(dirPrimV1, "LOCK"), nil, 0o600)
	_ = os.WriteFile(filepath.Join(dirPrimV1, "local.wal"), legacyWAL, 0o600)
	sp1, _, _ := storage.OpenLocal(dirPrimV1, storage.LocalOptions{})
	wr8, err := sp1.Put([]byte("v1-extra"), []byte("still-vl01"))
	if err != nil || wr8.Index != 8 {
		t.Fatalf("v1 Put failed: (%+v, %v)", wr8, err)
	}
	_ = sp1.Close()

	// Explicit UpgradeLocal on untouched legacyWAL fixture dir
	upRep, err := storage.UpgradeLocal(dir, storage.UpgradeOptions{})
	if err != nil {
		t.Fatalf("UpgradeLocal failed: %v", err)
	}
	if upRep.Outcome != storage.UpgradeOutcomeUpgraded || upRep.PreviousFormatVersion != 1 || upRep.NewFormatVersion != 2 ||
		upRep.AppliedIndex != 7 || upRep.AlreadyUpgraded || upRep.OutcomeUncertain ||
		hex.EncodeToString(upRep.DiagDigestSHA256[:]) != man.DiagSHA256 ||
		hex.EncodeToString(upRep.HistoryDigestSHA256[:]) != man.HistorySHA256 {
		t.Fatalf("unexpected UpgradeReport: %+v", upRep)
	}
	upgradedBytes, _ := os.ReadFile(walPath)
	if len(upgradedBytes) != len(legacyWAL) || !bytes.Equal(upgradedBytes[64:], legacyWAL[64:]) {
		t.Fatalf("UpgradeLocal altered legacy suffix bytes (len %d vs %d)", len(upgradedBytes), len(legacyWAL))
	}

	// Idempotent second upgrade returns ALREADY_V2 without changing bytes or AppliedIndex!
	upRep2, err := storage.UpgradeLocal(dir, storage.UpgradeOptions{})
	if err != nil || upRep2.Outcome != storage.UpgradeOutcomeAlreadyV2 || !upRep2.AlreadyUpgraded || upRep2.AppliedIndex != 7 {
		t.Fatalf("idempotent second upgrade failed: (%+v, %v)", upRep2, err)
	}
	upgradedBytes2, _ := os.ReadFile(walPath)
	if !bytes.Equal(upgradedBytes, upgradedBytes2) {
		t.Fatal("idempotent second upgrade mutated WAL bytes")
	}

	// Execute transfer at index 8 right after upgrade, reopen, and check every boundary 0..8
	s2, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if st := s2.Status(); st.FormatVersion != 2 || !st.SupportsTransactions || st.AppliedIndex != 7 {
		t.Fatalf("post-upgrade status unexpected: %+v", st)
	}
	tCmd, _ := model.NewTransferCommand(cidHex(0xab), 1, []byte("acct/A"), []byte("acct/B"), 125, model.DefaultLimits())
	tRes, err := s2.Execute(context.Background(), tCmd)
	if err != nil || tRes.Code != model.ResultOK || tRes.OutcomeVersion != 8 {
		t.Fatalf("post-upgrade txn failed: (%+v, %v)", tRes, err)
	}
	_ = s2.Close()

	// Fresh reopen preserves both initial VL01 prefix 1..7 and VL02 txn 8!
	s3, rep3, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil || rep3.AppliedIndex != 8 {
		t.Fatalf("post-upgrade reopen failed: (%+v, %v)", rep3, err)
	}
	defer s3.Close()
	br, _ := s3.GetManyLatest([][]byte{[]byte("acct/A"), []byte("acct/B")})
	gotA, _ := model.DecodeInt64(br.Items[0].Value)
	gotB, _ := model.DecodeInt64(br.Items[1].Value)
	if gotA != 875 || gotB != 425 || br.Items[0].MutationIndex != 8 || br.Items[1].MutationIndex != 8 {
		t.Fatalf("post-upgrade transfer mismatch: A=%d@%d B=%d@%d",
			gotA, br.Items[0].MutationIndex, gotB, br.Items[1].MutationIndex)
	}
	// Historical boundary 7 unchanged
	br7, _ := s3.GetManyAt([][]byte{[]byte("acct/A"), []byte("acct/B")}, 7)
	a7, _ := model.DecodeInt64(br7.Items[0].Value)
	b7, _ := model.DecodeInt64(br7.Items[1].Value)
	if a7 != 1000 || b7 != 300 || br7.Items[0].MutationIndex != 1 || br7.Items[1].MutationIndex != 2 {
		t.Fatalf("pre-upgrade boundary 7 altered: %+v", br7)
	}
}

// Covers P04-REC-02: UpgradeLocal rejects wrong identity, incompatible limits, corrupt WAL,
// incomplete tails (ERR_REPAIR_REQUIRED), orphan staging residue, foreign files, and busy LOCK.
func TestUpgradeUnsafeAndInvalidPreconditions(t *testing.T) {
	legacyWAL := loadHexFixture(t, filepath.Join("testdata", "phase03_legacy_v1_wal.hex"))

	seedDir := func(t *testing.T) (string, []byte) {
		t.Helper()
		d := filepath.Join(t.TempDir(), "u")
		_ = os.MkdirAll(d, 0o700)
		_ = os.WriteFile(filepath.Join(d, "LOCK"), nil, 0o600)
		cp := append([]byte(nil), legacyWAL...)
		_ = os.WriteFile(filepath.Join(d, "local.wal"), cp, 0o600)
		return d, cp
	}

	// 1. Wrong expected store ID
	d1, wal1 := seedDir(t)
	wrongID := journal.StoreID{0xff, 0xee}
	if _, err := storage.UpgradeLocal(d1, storage.UpgradeOptions{ExpectedStoreID: &wrongID}); err == nil {
		t.Fatal("accepted wrong store ID")
	}
	if b, _ := os.ReadFile(filepath.Join(d1, "local.wal")); !bytes.Equal(b, wal1) {
		t.Fatal("WAL modified on wrong store ID")
	}

	// 2. Incompatible limits
	d2, _ := seedDir(t)
	badLim := model.DefaultLimits()
	badLim.MaxKeyBytes = 512
	if _, err := storage.UpgradeLocal(d2, storage.UpgradeOptions{Limits: &badLim}); err == nil {
		t.Fatal("accepted incompatible limits")
	}

	// 3. Corrupt WAL
	d3, _ := seedDir(t)
	walPath3 := filepath.Join(d3, "local.wal")
	corrupt := append([]byte(nil), legacyWAL...)
	corrupt[len(corrupt)-1] ^= 0xff
	_ = os.WriteFile(walPath3, corrupt, 0o600)
	if _, err := storage.UpgradeLocal(d3, storage.UpgradeOptions{}); err == nil {
		t.Fatal("upgraded corrupt WAL")
	}

	// 4. Incomplete tail -> ERR_REPAIR_REQUIRED, untouched WAL, then OpenLocal repairs -> Upgrade succeeds!
	d4, _ := seedDir(t)
	walPath4 := filepath.Join(d4, "local.wal")
	f8, _ := journal.EncodeFrame(journal.Record{Index: 8, Kind: journal.KindPut, Key: []byte("torn"), Value: []byte("123")}, 1024, 65536)
	tornWAL := append(append([]byte(nil), legacyWAL...), f8[:14]...)
	_ = os.WriteFile(walPath4, tornWAL, 0o600)
	rep4, err := storage.UpgradeLocal(d4, storage.UpgradeOptions{})
	if err == nil || rep4.Outcome != storage.UpgradeOutcomeRepairRequired {
		t.Fatalf("expected REPAIR_REQUIRED, got (%+v, %v)", rep4, err)
	}
	if code, _ := model.ErrorCodeOf(err); code != model.ErrRepairRequired {
		t.Fatalf("expected ERR_REPAIR_REQUIRED, got %v", err)
	}
	if b, _ := os.ReadFile(walPath4); !bytes.Equal(b, tornWAL) {
		t.Fatal("UpgradeLocal truncated torn tail implicitly!")
	}
	// Explicit recovery repairs tail
	sRep, _, err := storage.OpenLocal(d4, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_ = sRep.Close()
	if repAfter, err := storage.UpgradeLocal(d4, storage.UpgradeOptions{}); err != nil || repAfter.Outcome != storage.UpgradeOutcomeUpgraded {
		t.Fatalf("upgrade after explicit repair failed: (%+v, %v)", repAfter, err)
	}

	// 5. Leftover local.wal.upgrade is NOT auto-promoted and blocks both OpenLocal and UpgradeLocal
	d5, _ := seedDir(t)
	_ = os.WriteFile(filepath.Join(d5, "local.wal.upgrade"), []byte("garbage-stage"), 0o600)
	if _, _, err := storage.OpenLocal(d5, storage.LocalOptions{}); err == nil {
		t.Fatal("OpenLocal allowed leftover local.wal.upgrade")
	}
	if _, err := storage.UpgradeLocal(d5, storage.UpgradeOptions{}); err == nil {
		t.Fatal("UpgradeLocal overwrote or ignored leftover local.wal.upgrade")
	}

	// 6. Foreign file and competing LOCK owner
	d6, _ := seedDir(t)
	_ = os.WriteFile(filepath.Join(d6, "foreign.txt"), []byte("x"), 0o600)
	if _, err := storage.UpgradeLocal(d6, storage.UpgradeOptions{}); err == nil {
		t.Fatal("UpgradeLocal ignored foreign file")
	}
	d7, _ := seedDir(t)
	sLock, _, err := storage.OpenLocal(d7, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer sLock.Close()
	if _, err := storage.UpgradeLocal(d7, storage.UpgradeOptions{}); err == nil {
		t.Fatal("UpgradeLocal bypassed active LOCK")
	} else if code, _ := model.ErrorCodeOf(err); code != model.ErrLocked {
		t.Fatalf("expected ERR_LOCKED, got %v", err)
	}
}

// Covers P04-REC-03 & P04-REC-06: Simulated ModeledFS fault injection for UpgradeLocal
// (including both pre-SyncDir crash outcomes!) and txn append/sync poisoning.
func TestModeledFSUpgradeOutcomesAndTxnFailures(t *testing.T) {
	legacyWAL := loadHexFixture(t, filepath.Join("testdata", "phase03_legacy_v1_wal.hex"))

	setupMFS := func() (*testkit.ModeledFS, string) {
		mfs := testkit.NewModeledFS()
		mfs.SeedRootDir("/root")
		dir := filepath.Join("/root", "up-mfs")
		mfs.PutRawStableFile(filepath.Join(dir, "LOCK"), nil)
		mfs.PutRawStableFile(filepath.Join(dir, "local.wal"), legacyWAL)
		return mfs, dir
	}

	// 1. Pre-rename staging failures preserve v1 local.wal completely intact
	for _, tc := range []struct {
		name string
		prep func(*testkit.ModeledFS, string)
	}{
		{"staging_open_err", func(m *testkit.ModeledFS, d string) {
			m.AddOpenFileErr(filepath.Join(d, "local.wal.upgrade"), errors.New("EACCES staging"))
		}},
		{"staging_write_err", func(m *testkit.ModeledFS, _ string) {
			m.WriteQueue = []testkit.WriteBehavior{{MaxBytes: 32, WriteFirst: true, Err: errors.New("ENOSPC write")}}
		}},
		{"staging_sync_err", func(m *testkit.ModeledFS, _ string) {
			m.SyncQueue = []testkit.SyncBehavior{{Err: errors.New("EIO staging sync")}}
		}},
		{"rename_err", func(m *testkit.ModeledFS, _ string) {
			m.RenameReplaceErrs = []error{errors.New("EIO rename")}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mfs, dir := setupMFS()
			tc.prep(mfs, dir)
			rep, err := storage.UpgradeLocal(dir, storage.UpgradeOptions{FS: mfs})
			if err == nil || rep.OutcomeUncertain {
				t.Fatalf("%s: expected non-uncertain error, got (%+v, %v)", tc.name, rep, err)
			}
			got, _ := mfs.StableBytes(filepath.Join(dir, "local.wal"))
			if !bytes.Equal(got, legacyWAL) {
				t.Fatalf("%s corrupted authoritative v1 WAL", tc.name)
			}
		})
	}

	// 2. SyncDir failure after RenameReplace returns OutcomeUncertain = true + ErrStorageFailure
	t.Run("sync_dir_err_uncertain", func(t *testing.T) {
		mfs, dir := setupMFS()
		mfs.AddSyncDirErr(dir, errors.New("EIO syncdir"))
		rep, err := storage.UpgradeLocal(dir, storage.UpgradeOptions{FS: mfs})
		if err == nil || !rep.OutcomeUncertain {
			t.Fatalf("expected OutcomeUncertain=true, got (%+v, %v)", rep, err)
		}
		if code, _ := model.ErrorCodeOf(err); code != model.ErrStorageFailure {
			t.Fatalf("expected ERR_STORAGE_FAILURE, got %v", err)
		}
	})

	// 3. Simulated power loss between RenameReplace and SyncDir exercising BOTH allowed outcomes!
	for _, promote := range []bool{false, true} {
		name := "crash_between_rename_and_syncdir_keep_old_v1"
		if promote {
			name = "crash_between_rename_and_syncdir_commit_new_v2"
		}
		t.Run(name, func(t *testing.T) {
			mfs, dir := setupMFS()
			mfs.PromotePendingRenameOnCrash = promote
			triggered := false
			hooks := &storage.TestHooks{
				OnAfterUpgradeRenameBeforeDir: func() {
					triggered = true
					mfs.AddSyncDirErr(dir, errors.New("simulated crash at syncdir"))
				},
			}
			rep, err := storage.UpgradeLocal(dir, storage.UpgradeOptions{FS: mfs, Hooks: hooks})
			if err == nil || !triggered || !rep.OutcomeUncertain {
				t.Fatalf("expected uncertain failure at syncdir: triggered=%v rep=%+v err=%v", triggered, rep, err)
			}
			mfs.CrashPowerLoss()

			sRec, rRep, err := storage.OpenLocal(dir, storage.LocalOptions{FS: mfs})
			if err != nil {
				t.Fatalf("recovery after simulated rename/syncdir crash failed: %v", err)
			}
			defer sRec.Close()
			wantVer := uint16(1)
			if promote {
				wantVer = 2
			}
			if rRep.Header.Version != wantVer || rRep.AppliedIndex != 7 {
				t.Fatalf("expected format v%d index 7, got v%d index %d", wantVer, rRep.Header.Version, rRep.AppliedIndex)
			}
		})
	}

	// 4. Txn write/sync fault poisoning: volatile drop vs complete survival (never partial debit!)
	for _, stabilize := range []bool{false, true} {
		t.Run(func() string {
			if stabilize {
				return "txn_sync_err_complete_survived"
			}
			return "txn_sync_err_volatile_lost"
		}(), func(t *testing.T) {
			mfs := testkit.NewModeledFS()
			mfs.SeedRootDir("/root")
			dir := filepath.Join("/root", "txn-io")
			s, _ := storage.CreateLocal(dir, storage.LocalOptions{FS: mfs})
			_, _ = s.Put([]byte("acct/A"), model.EncodeInt64(1000))
			_, _ = s.Put([]byte("acct/B"), model.EncodeInt64(300))

			mfs.SyncQueue = []testkit.SyncBehavior{{StabilizeBeforeErr: stabilize, Err: errors.New("EIO txn sync")}}
			cmd, _ := model.NewTransferCommand(cidHex(1), 1, []byte("acct/A"), []byte("acct/B"), 125, model.DefaultLimits())
			if _, err := s.Execute(context.Background(), cmd); err == nil {
				t.Fatal("expected sync failure")
			}
			_ = s.Close()
			mfs.CrashPowerLoss()

			s2, rep2, err := storage.OpenLocal(dir, storage.LocalOptions{FS: mfs})
			if err != nil {
				t.Fatal(err)
			}
			defer s2.Close()
			br, _ := s2.GetManyLatest([][]byte{[]byte("acct/A"), []byte("acct/B")})
			a, _ := model.DecodeInt64(br.Items[0].Value)
			b, _ := model.DecodeInt64(br.Items[1].Value)
			if stabilize {
				if rep2.AppliedIndex != 3 || a != 875 || b != 425 {
					t.Fatalf("expected full v3 recovery (875,425), got v=%d (%d,%d)", rep2.AppliedIndex, a, b)
				}
			} else {
				if rep2.AppliedIndex != 2 || a != 1000 || b != 300 {
					t.Fatalf("expected intact v2 recovery (1000,300), got v=%d (%d,%d)", rep2.AppliedIndex, a, b)
				}
			}
		})
	}
}

// Covers P04-REC-05 & P04-INT-03: Seeded multi-type transaction & primitive generator verified
// against independent LocalTxnOracle and full replay equivalence (live outcomes == replay outcomes).
func TestTxnSeededOracleAndLiveVsReplayEquivalence(t *testing.T) {
	limits := model.DefaultLimits()
	keyPool := [][]byte{
		[]byte("k0"), []byte("k1"), []byte("k2"),
		{0x00, 0xff}, []byte("counter"),
	}
	intEdges := []int64{math.MinInt64, -1, 0, 1, 100, math.MaxInt64}

	for _, seed := range []int64{20260401, 20260402} {
		dir := filepath.Join(t.TempDir(), "oracle-seed")
		s, err := storage.CreateLocal(dir, storage.LocalOptions{})
		if err != nil {
			t.Fatal(err)
		}
		oracle := testkit.NewLocalTxnOracle(limits)
		rng := rand.New(rand.NewSource(seed))
		var liveResults []transaction.TerminalResult

		stats := map[model.BusinessResultCode]int{}

		const totalSteps = 80
		for step := 1; step <= totalSteps; step++ {
			cid := cidHex(byte(1 + rng.Intn(3)))
			if step%5 == 1 {
				// Mix in primitive Put / Delete
				k := keyPool[rng.Intn(len(keyPool))]
				if rng.Intn(4) == 0 {
					wr, perr := s.Delete(k)
					if perr != nil {
						t.Fatalf("seed=%d step=%d Delete: %v", seed, step, perr)
					}
					ov, _ := oracle.ApplyPrimitiveDelete(k)
					if wr.Index != ov {
						t.Fatalf("seed=%d step=%d index mismatch: %d vs %d", seed, step, wr.Index, ov)
					}
				} else {
					var val []byte
					switch rng.Intn(4) {
					case 0:
						val = model.EncodeInt64(intEdges[rng.Intn(len(intEdges))])
					case 1:
						val = []byte{}
					case 2:
						val = []byte("nonint")
					default:
						val = []byte{byte(rng.Intn(256)), byte(rng.Intn(256)), 0x00}
					}
					wr, perr := s.Put(k, val)
					if perr != nil {
						t.Fatalf("seed=%d step=%d Put: %v", seed, step, perr)
					}
					ov, _ := oracle.ApplyPrimitivePut(k, val)
					if wr.Index != ov {
						t.Fatalf("seed=%d step=%d index mismatch: %d vs %d", seed, step, wr.Index, ov)
					}
				}
				continue
			}

			// Generate bounded mixed UserCommand (sometimes structurally invalid duplicate key!)
			var asserts []model.Assertion
			ac := rng.Intn(3)
			for i := 0; i < ac; i++ {
				k := keyPool[rng.Intn(len(keyPool))]
				switch rng.Intn(6) {
				case 0:
					asserts = append(asserts, model.NewAssertExists(k))
				case 1:
					asserts = append(asserts, model.NewAssertAbsent(k))
				case 2:
					asserts = append(asserts, model.NewAssertValueEquals(k, []byte{}))
				case 3:
					asserts = append(asserts, model.NewAssertVersionEquals(k, model.Version(rng.Intn(step+2))))
				case 4:
					asserts = append(asserts, model.NewAssertIntAtLeast(k, intEdges[rng.Intn(len(intEdges))]))
				case 5:
					asserts = append(asserts, model.NewAssertIntEquals(k, intEdges[rng.Intn(len(intEdges))]))
				}
			}
			var muts []model.Mutation
			usedM := make(map[string]bool)
			mc := rng.Intn(4)
			if len(asserts) == 0 && mc == 0 {
				mc = 1
			}
			if step%17 == 0 {
				// Intentional invalid duplicate mutation key negative probe (must reject structurally)
				kDup := keyPool[rng.Intn(len(keyPool))]
				cmdBad := model.UserCommand{
					ClientID: cid, Sequence: model.Sequence(step), Assertions: asserts,
					Mutations: []model.Mutation{model.NewDeleteMutation(kDup), model.NewDeleteMutation(kDup)},
				}
				if _, exErr := s.Execute(context.Background(), cmdBad); exErr == nil {
					t.Fatalf("seed=%d duplicate mutation key admitted", seed)
				}
				if _, oErr := oracle.ApplyUserCommand(cmdBad); oErr == nil {
					t.Fatalf("seed=%d oracle admitted duplicate mutation key", seed)
				}
				continue
			}
			for i := 0; i < mc; i++ {
				k := keyPool[rng.Intn(len(keyPool))]
				if usedM[string(k)] {
					continue
				}
				usedM[string(k)] = true
				switch rng.Intn(3) {
				case 0:
					if rng.Intn(2) == 0 {
						muts = append(muts, model.NewPutMutation(k, model.EncodeInt64(intEdges[rng.Intn(len(intEdges))])))
					} else {
						muts = append(muts, model.NewPutMutation(k, []byte("opaque")))
					}
				case 1:
					muts = append(muts, model.NewDeleteMutation(k))
				case 2:
					delta := int64(rng.Intn(5) - 2)
					if rng.Intn(3) == 0 {
						delta = intEdges[rng.Intn(len(intEdges))]
					}
					muts = append(muts, model.NewAddInt64Mutation(k, delta))
				}
			}
			if len(asserts) == 0 && len(muts) == 0 {
				muts = append(muts, model.NewDeleteMutation(keyPool[0]))
			}
			cmd := model.UserCommand{ClientID: cid, Sequence: model.Sequence(step), Assertions: asserts, Mutations: muts}
			res, exErr := s.Execute(context.Background(), cmd)
			if exErr != nil {
				t.Fatalf("seed=%d step=%d Execute: %v", seed, step, exErr)
			}
			oRes, oErr := oracle.ApplyUserCommand(cmd)
			if oErr != nil {
				t.Fatalf("seed=%d step=%d Oracle: %v", seed, step, oErr)
			}
			if res.Code != oRes.Code || uint64(res.OutcomeVersion) != oRes.OutcomeVersion || res.HasFailure != oRes.HasFailure || res.EffectiveChanges != oRes.EffectiveChanges {
				t.Fatalf("seed=%d step=%d result mismatch:\nprod:   %+v\noracle: %+v", seed, step, res, oRes)
			}
			if res.HasFailure && (string(res.Failure.Section) != oRes.FailureSection || res.Failure.Index != oRes.FailureIndex || string(res.Failure.Reason) != oRes.FailureReason) {
				t.Fatalf("seed=%d step=%d failure mismatch:\nprod:   %+v\noracle: %+v", seed, step, res.Failure, oRes)
			}
			stats[res.Code]++
			liveResults = append(liveResults, res)
		}

		// Verify EVERY exact boundary 0..AppliedIndex
		maxV := oracle.Version()
		for v := uint64(0); v <= maxV; v++ {
			imgH, _ := s.ExportHistoryAt(v)
			wantH, _ := oracle.HistoryDigestAt(v)
			if imgH.SHA256 != wantH {
				t.Fatalf("seed=%d boundary=%d history digest mismatch", seed, v)
			}
		}
		_ = s.Close()

		// Reopen and verify ALL replayed transaction results via OnReplayTxnResult AND full history!
		var replayed []transaction.TerminalResult
		s2, rep2, err := storage.OpenLocal(dir, storage.LocalOptions{
			Hooks: &storage.TestHooks{
				OnReplayTxnResult: func(index uint64, res transaction.TerminalResult) {
					replayed = append(replayed, res)
				},
			},
		})
		if err != nil || rep2.AppliedIndex != maxV || rep2.RepairedTail {
			t.Fatalf("seed=%d reopen failed: (%+v, %v)", seed, rep2, err)
		}
		if len(replayed) != len(liveResults) {
			t.Fatalf("seed=%d replay txn count %d != live %d", seed, len(replayed), len(liveResults))
		}
		for i := range liveResults {
			if replayed[i].Code != liveResults[i].Code || replayed[i].OutcomeVersion != liveResults[i].OutcomeVersion ||
				replayed[i].HasFailure != liveResults[i].HasFailure || replayed[i].EffectiveChanges != liveResults[i].EffectiveChanges {
				t.Fatalf("seed=%d replay[%d] %+v != live %+v", seed, i, replayed[i], liveResults[i])
			}
		}
		finalH, _ := s2.ExportHistory()
		wantFinalH, _ := oracle.HistoryDigestAt(maxV)
		if finalH.SHA256 != wantFinalH {
			t.Fatalf("seed=%d final replayed history digest mismatch", seed)
		}
		_ = s2.Close()

		t.Logf("seed=%d steps=%d boundary=%d outcomes=%v", seed, totalSteps, maxV, stats)
	}
}
