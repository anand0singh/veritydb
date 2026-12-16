package storage_test

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/internal/storage/journal"
	"veritydb/internal/testkit"
)

func assertStorageErr(t *testing.T, err error, want model.ErrorCode) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error code %s, got nil", want)
	}
	got, ok := model.ErrorCodeOf(err)
	if !ok || got != want {
		t.Fatalf("expected error code %s, got (%s, %v): %v", want, got, ok, err)
	}
}

type failingReader struct {
	err error
}

func (f failingReader) Read([]byte) (int, error) {
	return 0, f.err
}

func TestPersistedLimitsAndExpectedIdentity(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	customLimits := model.Limits{
		MaxKeyBytes:      128,
		MaxValueBytes:    512,
		MaxAssertions:    16,
		MaxMutations:     16,
		MaxCommandBytes:  4096,
		MaxReadBatchKeys: 32,
		MaxScanKeys:      100,
	}
	s, err := storage.CreateLocal(dir, storage.LocalOptions{Limits: &customLimits})
	if err != nil {
		t.Fatalf("CreateLocal: %v", err)
	}
	sid := s.Status().StoreID
	if _, err := s.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	walBefore, err := os.ReadFile(filepath.Join(dir, "local.wal"))
	if err != nil {
		t.Fatalf("read wal: %v", err)
	}

	// Open with matching limits and expected ID succeeds
	s2, rep, err := storage.OpenLocal(dir, storage.LocalOptions{
		ExpectedStoreID: &sid,
		Limits:          &customLimits,
	})
	if err != nil {
		t.Fatalf("OpenLocal matching failed: %v", err)
	}
	if rep.AppliedIndex != 1 || rep.StoreID != sid {
		t.Fatalf("unexpected recovery report: %+v", rep)
	}
	_ = s2.Close()

	// Open in discover mode (nil Limits, nil ExpectedStoreID) adopts persisted limits
	sDisc, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatalf("OpenLocal discover failed: %v", err)
	}
	if _, err := sDisc.Put(bytes.Repeat([]byte("a"), 129), []byte("v")); err == nil {
		t.Fatalf("discover mode must enforce persisted MaxKeyBytes=128")
	} else {
		assertStorageErr(t, err, model.ErrLimitExceeded)
	}
	_ = sDisc.Close()

	// Wrong expected identity fails without mutating file
	wrongID := sid
	wrongID[0] ^= 0xff
	if _, _, err := storage.OpenLocal(dir, storage.LocalOptions{ExpectedStoreID: &wrongID}); err == nil {
		t.Fatalf("wrong expected StoreID must fail")
	} else {
		assertStorageErr(t, err, model.ErrInvalidConfig)
	}

	// Incompatible limits fail without mutating file
	diffLimits := model.DefaultLimits()
	if _, _, err := storage.OpenLocal(dir, storage.LocalOptions{Limits: &diffLimits}); err == nil {
		t.Fatalf("incompatible limits must fail")
	} else {
		assertStorageErr(t, err, model.ErrInvalidConfig)
	}
	if _, err := storage.VerifyLocal(dir, storage.VerifyOptions{Limits: &diffLimits}); err == nil {
		t.Fatalf("VerifyLocal incompatible limits must fail")
	} else {
		assertStorageErr(t, err, model.ErrInvalidConfig)
	}

	walAfter, err := os.ReadFile(filepath.Join(dir, "local.wal"))
	if err != nil {
		t.Fatalf("read wal after: %v", err)
	}
	if !bytes.Equal(walBefore, walAfter) {
		t.Fatalf("rejected OpenLocal/VerifyLocal mutated local.wal")
	}
}

func TestFreshInitializationAndBarriers(t *testing.T) {
	// 1. Trace barrier order via ModeledFS
	mfs := testkit.NewModeledFS()
	mfs.SeedRootDir("/data")
	dir := filepath.Join("/data", "db1")

	s, err := storage.CreateLocal(dir, storage.LocalOptions{FS: mfs})
	if err != nil {
		t.Fatalf("CreateLocal(ModeledFS): %v", err)
	}
	ops := mfs.TraceOps()
	if !testkit.HasSubsequence(ops,
		"EnsureDir",
		"SyncDir", // parent dir sync
		"AcquireLock:lock",
		"OpenFile:init",
		"Write:init",
		"Sync:init",
		"Close:init",
		"RenameNoReplace:wal",
		"SyncDir", // dir sync
		"OpenFile:wal",
		"Sync:wal",
	) {
		t.Fatalf("CreateLocal trace missing required barrier ordering: %+v", ops)
	}

	// Missing key at boundary 0
	rr, err := s.Get([]byte("missing"))
	if err != nil || rr.Found || rr.Index != 0 || rr.MutationIndex != 0 {
		t.Fatalf("Get on fresh store = (%+v, %v)", rr, err)
	}
	if _, ok := mfs.VisibleBytes(filepath.Join(dir, "local.wal.init")); ok {
		t.Fatalf("staging file local.wal.init remained after CreateLocal")
	}
	_ = s.Close()

	// 2. Real filesystem header, size, identity, and no leftover staging
	realDir := filepath.Join(t.TempDir(), "real-db")
	rs, err := storage.CreateLocal(realDir, storage.LocalOptions{})
	if err != nil {
		t.Fatalf("CreateLocal(real): %v", err)
	}
	if err := rs.Close(); err != nil {
		t.Fatalf("Close(real): %v", err)
	}
	entries, err := os.ReadDir(realDir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("expected exactly LOCK and local.wal in %s, got %+v", realDir, entries)
	}
	walInfo, err := os.Stat(filepath.Join(realDir, "local.wal"))
	if err != nil || walInfo.Size() != journal.HeaderSize {
		t.Fatalf("real local.wal stat = (%+v, %v), want size 64", walInfo, err)
	}
}

func TestMissingAndConflictingDirectoryLifecycle(t *testing.T) {
	base := t.TempDir()

	// Open and verify on missing directory fail
	missing := filepath.Join(base, "does-not-exist")
	if _, _, err := storage.OpenLocal(missing, storage.LocalOptions{}); err == nil {
		t.Fatalf("OpenLocal on missing dir must fail")
	} else {
		assertStorageErr(t, err, model.ErrNotFound)
	}
	if _, err := storage.VerifyLocal(missing, storage.VerifyOptions{}); err == nil {
		t.Fatalf("VerifyLocal on missing dir must fail")
	} else {
		assertStorageErr(t, err, model.ErrNotFound)
	}

	// Directory containing only LOCK fails OpenLocal and VerifyLocal (does not auto-create local.wal)
	lockOnlyDir := filepath.Join(base, "lock-only")
	if err := os.Mkdir(lockOnlyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(lockOnlyDir, "LOCK"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := storage.OpenLocal(lockOnlyDir, storage.LocalOptions{}); err == nil {
		t.Fatalf("OpenLocal on lock-only dir must fail")
	}
	if _, err := storage.VerifyLocal(lockOnlyDir, storage.VerifyOptions{}); err == nil {
		t.Fatalf("VerifyLocal on lock-only dir must fail")
	}
	if _, err := os.Stat(filepath.Join(lockOnlyDir, "local.wal")); !os.IsNotExist(err) {
		t.Fatalf("OpenLocal/VerifyLocal created local.wal in lock-only dir")
	}

	// CreateLocal over existing healthy store refuses overwrite and preserves bytes
	healthyDir := filepath.Join(base, "healthy")
	s, err := storage.CreateLocal(healthyDir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put([]byte("k"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	_ = s.Close()
	origBytes, _ := os.ReadFile(filepath.Join(healthyDir, "local.wal"))

	if _, err := storage.CreateLocal(healthyDir, storage.LocalOptions{}); err == nil {
		t.Fatalf("CreateLocal over healthy store must fail")
	} else {
		assertStorageErr(t, err, model.ErrAlreadyExists)
	}
	afterBytes, _ := os.ReadFile(filepath.Join(healthyDir, "local.wal"))
	if !bytes.Equal(origBytes, afterBytes) {
		t.Fatalf("CreateLocal modified existing local.wal")
	}

	// CreateLocal over unexpected foreign file refuses overwrite
	foreignDir := filepath.Join(base, "foreign")
	if err := os.Mkdir(foreignDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(foreignDir, "raft.wal"), []byte("foreign"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := storage.CreateLocal(foreignDir, storage.LocalOptions{}); err == nil {
		t.Fatalf("CreateLocal over foreign directory must fail")
	} else {
		assertStorageErr(t, err, model.ErrAlreadyExists)
	}

	// OpenLocal on directory with foreign file or missing LOCK fails
	noLockDir := filepath.Join(base, "no-lock")
	s2, err := storage.CreateLocal(noLockDir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_ = s2.Close()
	if err := os.Remove(filepath.Join(noLockDir, "LOCK")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := storage.OpenLocal(noLockDir, storage.LocalOptions{}); err == nil {
		t.Fatalf("OpenLocal without LOCK must fail")
	} else {
		assertStorageErr(t, err, model.ErrNotFound)
	}
	if _, err := os.Stat(filepath.Join(noLockDir, "LOCK")); !os.IsNotExist(err) {
		t.Fatalf("OpenLocal recreated missing LOCK")
	}
}

func TestSameProcessLockExclusion(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "owned")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatalf("CreateLocal: %v", err)
	}

	// Second OpenLocal, CreateLocal, and VerifyLocal in same process must fail with ERR_LOCKED
	if _, _, err := storage.OpenLocal(dir, storage.LocalOptions{}); err == nil {
		t.Fatalf("second OpenLocal must fail while locked")
	} else {
		assertStorageErr(t, err, model.ErrLocked)
	}
	if _, err := storage.CreateLocal(dir, storage.LocalOptions{}); err == nil {
		t.Fatalf("CreateLocal while locked must fail")
	}
	if _, err := storage.VerifyLocal(dir, storage.VerifyOptions{}); err == nil {
		t.Fatalf("VerifyLocal while locked must fail")
	} else {
		assertStorageErr(t, err, model.ErrLocked)
	}

	// Alternate equivalent path spelling (e.g. dir + "/.") must also collide
	altDir := filepath.Join(dir, ".", "..", filepath.Base(dir))
	if _, _, err := storage.OpenLocal(altDir, storage.LocalOptions{}); err == nil {
		t.Fatalf("alternate directory spelling must collide on OS lock")
	} else {
		assertStorageErr(t, err, model.ErrLocked)
	}

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// LOCK inode remains and subsequent OpenLocal succeeds cleanly
	if _, err := os.Stat(filepath.Join(dir, "LOCK")); err != nil {
		t.Fatalf("LOCK missing after clean Close: %v", err)
	}
	s2, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatalf("OpenLocal after Close: %v", err)
	}
	_ = s2.Close()
}

func TestPathSafetyAndSymlinkPolicy(t *testing.T) {
	// Empty and root paths rejected
	if _, err := storage.CreateLocal("", storage.LocalOptions{}); err == nil {
		t.Fatalf("empty path must fail")
	} else {
		assertStorageErr(t, err, model.ErrInvalidConfig)
	}

	// Zero ExpectedStoreID on CreateLocal must fail before creating directory or LOCK
	zeroID := journal.StoreID{}
	zeroDir := filepath.Join(t.TempDir(), "never-created")
	if _, err := storage.CreateLocal(zeroDir, storage.LocalOptions{ExpectedStoreID: &zeroID}); err == nil {
		t.Fatalf("zero ExpectedStoreID must fail CreateLocal")
	} else {
		assertStorageErr(t, err, model.ErrInvalidConfig)
	}
	if _, statErr := os.Stat(zeroDir); !os.IsNotExist(statErr) {
		t.Fatalf("CreateLocal created orphan dir on zero ExpectedStoreID")
	}
	root := string(filepath.Separator)
	if vol := filepath.VolumeName(t.TempDir()); vol != "" {
		root = vol + string(filepath.Separator)
	}
	if _, err := storage.CreateLocal(root, storage.LocalOptions{}); err == nil {
		t.Fatalf("root path must fail")
	} else {
		assertStorageErr(t, err, model.ErrInvalidConfig)
	}

	// Symlink directory, symlink LOCK, and symlink local.wal rejected via ModeledFS
	mfs := testkit.NewModeledFS()
	mfs.SeedRootDir("/base")
	symDir := filepath.Join("/base", "symdir")
	mfs.MarkSymlink(symDir, true)
	if _, err := storage.CreateLocal(symDir, storage.LocalOptions{FS: mfs}); err == nil {
		t.Fatalf("symlink directory must fail")
	} else {
		assertStorageErr(t, err, model.ErrInvalidConfig)
	}

	walSymDir := filepath.Join("/base", "walsym")
	mfs.SeedRootDir(walSymDir)
	mfs.PutRawStableFile(filepath.Join(walSymDir, "LOCK"), nil)
	mfs.MarkSymlink(filepath.Join(walSymDir, "local.wal"), false)
	if _, _, err := storage.OpenLocal(walSymDir, storage.LocalOptions{FS: mfs}); err == nil {
		t.Fatalf("symlink local.wal must fail")
	} else {
		assertStorageErr(t, err, model.ErrInvalidConfig)
	}

	// Real OS symlink check if permitted by current user privileges
	if runtime.GOOS != "windows" {
		tmp := t.TempDir()
		realTarget := filepath.Join(tmp, "target")
		if err := os.Mkdir(realTarget, 0o700); err != nil {
			t.Fatal(err)
		}
		link := filepath.Join(tmp, "link")
		if err := os.Symlink(realTarget, link); err == nil {
			if _, err := storage.CreateLocal(link, storage.LocalOptions{}); err == nil {
				t.Fatalf("real OS symlink dir must fail")
			}
		}
	}
}

func TestInitializationFailureBeforeInstall(t *testing.T) {
	// 1. Entropy failure
	mfs := testkit.NewModeledFS()
	mfs.SeedRootDir("/root")
	dir := filepath.Join("/root", "s1")
	if _, err := storage.CreateLocal(dir, storage.LocalOptions{FS: mfs, Entropy: failingReader{err: errors.New("entropy dead")}}); err == nil {
		t.Fatalf("entropy failure must abort CreateLocal")
	}
	// Lock must be released so an inspection/subsequent check isn't blocked
	if lh, err := mfs.AcquireLock(filepath.Join(dir, "LOCK"), false); err != nil {
		t.Fatalf("lock leaked after entropy failure: %v", err)
	} else {
		_ = lh.Close()
	}

	// 2. Partial header write error leaves staging file and refuses silent overwrite
	mfs2 := testkit.NewModeledFS()
	mfs2.SeedRootDir("/root")
	dir2 := filepath.Join("/root", "s2")
	mfs2.WriteQueue = []testkit.WriteBehavior{
		{MaxBytes: 16, WriteFirst: true, Err: errors.New("short init write")},
	}
	if _, err := storage.CreateLocal(dir2, storage.LocalOptions{FS: mfs2}); err == nil {
		t.Fatalf("short header write must fail CreateLocal")
	}
	if _, ok := mfs2.VisibleBytes(filepath.Join(dir2, "local.wal")); ok {
		t.Fatalf("local.wal must not exist after failed staging write")
	}
	if initBytes, ok := mfs2.VisibleBytes(filepath.Join(dir2, "local.wal.init")); !ok || len(initBytes) != 16 {
		t.Fatalf("expected 16-byte staging residue, got ok=%v len=%d", ok, len(initBytes))
	}
	// Refuses auto-overwrite / open on unresolved staging file
	if _, err := storage.CreateLocal(dir2, storage.LocalOptions{FS: mfs2}); err == nil {
		t.Fatalf("CreateLocal must refuse unresolved staging file")
	}
	if _, _, err := storage.OpenLocal(dir2, storage.LocalOptions{FS: mfs2}); err == nil {
		t.Fatalf("OpenLocal must refuse unresolved staging file")
	} else {
		assertStorageErr(t, err, model.ErrCorruption)
	}

	// 3. Staging sync failure & staging close failure
	for _, tc := range []struct {
		name string
		prep func(*testkit.ModeledFS)
	}{
		{"init_sync_fail", func(f *testkit.ModeledFS) { f.SyncQueue = []testkit.SyncBehavior{{Err: errors.New("sync err")}} }},
		{"init_close_fail", func(f *testkit.ModeledFS) { f.CloseErrs = []error{errors.New("close err")} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := testkit.NewModeledFS()
			f.SeedRootDir("/root")
			tc.prep(f)
			d := filepath.Join("/root", tc.name)
			if _, err := storage.CreateLocal(d, storage.LocalOptions{FS: f}); err == nil {
				t.Fatalf("%s: expected CreateLocal failure", tc.name)
			}
			if lh, err := f.AcquireLock(filepath.Join(d, "LOCK"), false); err != nil {
				t.Fatalf("%s: lock leaked: %v", tc.name, err)
			} else {
				_ = lh.Close()
			}
		})
	}
}

func TestInitializationFailureAtInstallAndDirSync(t *testing.T) {
	// 1. Rename failure leaves staging file and no local.wal
	mfs := testkit.NewModeledFS()
	mfs.SeedRootDir("/root")
	mfs.RenameErrs = []error{errors.New("rename EIO")}
	d1 := filepath.Join("/root", "renfail")
	if _, err := storage.CreateLocal(d1, storage.LocalOptions{FS: mfs}); err == nil {
		t.Fatalf("rename failure must fail CreateLocal")
	}
	if _, ok := mfs.VisibleBytes(filepath.Join(d1, "local.wal")); ok {
		t.Fatalf("local.wal must not exist on rename failure")
	}

	// 2. Rename succeeds but directory sync fails: valid local.wal survives in visible dir,
	// CreateLocal fails honestly, and subsequent OpenLocal validates & stabilizes it!
	mfs2 := testkit.NewModeledFS()
	mfs2.SeedRootDir("/root")
	d2 := filepath.Join("/root", "dirsyncfail")
	mfs2.AddSyncDirErr(d2, errors.New("dir sync EIO"))
	if _, err := storage.CreateLocal(d2, storage.LocalOptions{FS: mfs2}); err == nil {
		t.Fatalf("dir sync failure must fail CreateLocal")
	}
	// Subsequent OpenLocal sees complete local.wal without staging residue and stabilizes it
	s, rep, err := storage.OpenLocal(d2, storage.LocalOptions{FS: mfs2})
	if err != nil {
		t.Fatalf("OpenLocal after failed dir sync failed: %v", err)
	}
	if !rep.SyncBarriersPassed || rep.AppliedIndex != 0 {
		t.Fatalf("unexpected recovery report: %+v", rep)
	}
	_ = s.Close()

	// 3. Power loss after rename before dir sync drops unsynced name: OpenLocal fails cleanly
	mfs3 := testkit.NewModeledFS()
	mfs3.SeedRootDir("/root")
	d3 := filepath.Join("/root", "powerloss")
	mfs3.AddSyncDirErr(d3, errors.New("dir sync interrupted"))
	if _, err := storage.CreateLocal(d3, storage.LocalOptions{FS: mfs3}); err == nil {
		t.Fatalf("expected dir sync fail")
	}
	mfs3.CrashPowerLoss()
	if _, _, err := storage.OpenLocal(d3, storage.LocalOptions{FS: mfs3}); err == nil {
		t.Fatalf("OpenLocal after lost unsynced dir entry must fail")
	}
}

func TestLifecycleCleanupAndCloseSemantics(t *testing.T) {
	// Stat/read failure during OpenLocal must release LOCK
	mfs := testkit.NewModeledFS()
	mfs.SeedRootDir("/root")
	d := filepath.Join("/root", "db")
	s, err := storage.CreateLocal(d, storage.LocalOptions{FS: mfs})
	if err != nil {
		t.Fatal(err)
	}
	_ = s.Close()

	mfs.StatErrs = []error{errors.New("stat EIO")}
	if _, _, err := storage.OpenLocal(d, storage.LocalOptions{FS: mfs}); err == nil {
		t.Fatalf("OpenLocal stat failure must fail")
	}
	if _, err := storage.VerifyLocal(d, storage.VerifyOptions{FS: mfs}); err != nil {
		t.Fatalf("lock leaked after failed OpenLocal: %v", err)
	}

	// Idempotent Close & concurrent Close vs Put/Get
	realDir := filepath.Join(t.TempDir(), "close-race")
	rs, err := storage.CreateLocal(realDir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				_, _ = rs.Put([]byte("k"), []byte("v"))
				_, _ = rs.Get([]byte("k"))
			}
		}(i)
	}
	if err := rs.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := rs.Close(); err != nil {
		t.Fatalf("second idempotent Close failed: %v", err)
	}
	wg.Wait()

	if _, err := rs.Put([]byte("after"), []byte("close")); err == nil {
		t.Fatalf("Put after Close must fail")
	}
	if _, err := rs.Get([]byte("k")); err == nil {
		t.Fatalf("Get after Close must fail")
	}
	// Verify diagnostic digest after Close is still computable via VerifyLocal
	vrep, err := storage.VerifyLocal(realDir, storage.VerifyOptions{})
	if err != nil || !vrep.HasPrefixDigest {
		t.Fatalf("VerifyLocal after concurrent Close failed: rep=%+v err=%v", vrep, err)
	}
	_ = sha256.Sum256(nil)
	_ = io.EOF
}
