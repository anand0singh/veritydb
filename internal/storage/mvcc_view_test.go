package storage_test

import (
	"bytes"
	"errors"
	"path/filepath"
	"sync"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/internal/storage/journal"
	"veritydb/internal/storage/mvcc"
	"veritydb/internal/testkit"
)

// Covers P03-VIEW-01: Acquired latest view remains pinned across overwrites, deletes, and recreations.
func TestViewLatestCaptureRemainsPinned(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "pin-latest")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	_, _ = s.Put([]byte("k"), []byte("v1"))
	v1, err := s.AcquireLatest()
	if err != nil {
		t.Fatal(err)
	}
	origHist, err := v1.ExportHistory()
	if err != nil {
		t.Fatal(err)
	}

	// Mutate key extensively after capturing v1
	_, _ = s.Put([]byte("k"), []byte("v2"))
	_, _ = s.Delete([]byte("k"))
	_, _ = s.Put([]byte("k"), []byte("v4"))
	_, _ = s.Put([]byte("other"), []byte("extra"))

	r1, err := v1.Get([]byte("k"))
	if err != nil || r1.Version != 1 || !r1.Item.Found || string(r1.Item.Value) != "v1" || r1.Item.MutationIndex != 1 {
		t.Fatalf("pinned v1 corrupted: (%+v, %v)", r1, err)
	}
	rOther, err := v1.Get([]byte("other"))
	if err != nil || rOther.Version != 1 || rOther.Item.Status != mvcc.StatusNeverMutated {
		t.Fatalf("pinned v1 saw future key: (%+v, %v)", rOther, err)
	}
	hAfter, err := v1.ExportHistory()
	if err != nil || hAfter.SHA256 != origHist.SHA256 {
		t.Fatalf("pinned v1 history digest shifted: %v", err)
	}

	vNow, err := s.AcquireLatest()
	if err != nil {
		t.Fatal(err)
	}
	rNow, err := vNow.Get([]byte("k"))
	if err != nil || vNow.Version() != 5 || rNow.Item.MutationIndex != 4 || string(rNow.Item.Value) != "v4" {
		t.Fatalf("new latest view mismatch: (%+v, %v)", rNow, err)
	}
}

// Covers P03-VIEW-02 & P03-INV-09: Historical views from a later root omit all future mutations and keys.
func TestViewHistoricalCaptureFromLaterRoot(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "hist-views")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	_, _ = s.Put([]byte("a"), []byte("a1"))  // 1
	_, _ = s.Put([]byte("b"), []byte("b2"))  // 2
	_, _ = s.Delete([]byte("a"))             // 3
	_, _ = s.Put([]byte("c"), []byte("c4"))  // 4
	_, _ = s.Put([]byte("a"), []byte("a5"))  // 5
	_, _ = s.Put([]byte("d"), []byte("d6"))  // 6
	_, _ = s.Delete([]byte("b"))             // 7
	_, _ = s.Put([]byte("z"), []byte("z8"))  // 8
	_, _ = s.Delete([]byte("absent"))        // 9
	_, _ = s.Put([]byte("d"), []byte("d10")) // 10

	v0, err := s.AcquireAt(0)
	if err != nil {
		t.Fatal(err)
	}
	v2, err := s.AcquireAt(2)
	if err != nil {
		t.Fatal(err)
	}
	v3, err := s.AcquireAt(3)
	if err != nil {
		t.Fatal(err)
	}
	v7, err := s.AcquireAt(7)
	if err != nil {
		t.Fatal(err)
	}

	// Continue writing after capturing historical views
	_, _ = s.Put([]byte("c"), []byte("c11"))
	_, _ = s.Put([]byte("future"), []byte("f12"))

	// v2 must not see future key "z" or "c" or "d" or tombstone at 3
	if got, _ := v2.Get([]byte("z")); got.Version != 2 || got.Item.Status != mvcc.StatusNeverMutated {
		t.Fatalf("v2 leaked z: %+v", got)
	}
	if got, _ := v2.Get([]byte("a")); got.Version != 2 || !got.Item.Found || string(got.Item.Value) != "a1" {
		t.Fatalf("v2 saw post-2 change to a: %+v", got)
	}
	if h2, err := v2.ExportHistory(); err != nil || h2.BoundaryVersion != 2 || len(h2.Keys) != 2 || h2.TotalRecords != 2 {
		t.Fatalf("v2 history export leaked future records: err=%v hist=%+v", err, h2)
	}
	if h0, err := v0.ExportHistory(); err != nil || len(h0.RawBytes) != 38 || len(h0.Keys) != 0 {
		t.Fatalf("v0 history export unexpected: len=%d err=%v", len(h0.RawBytes), err)
	}
	if got, _ := v3.Get([]byte("a")); !got.Item.Deleted || got.Item.TombstoneVersion != 3 {
		t.Fatalf("v3 missed tombstone for a: %+v", got)
	}
	if h7, err := v7.ExportHistory(); err != nil || h7.BoundaryVersion != 7 || len(h7.Keys) != 4 || h7.TotalRecords != 7 {
		t.Fatalf("v7 history unexpected: keys=%d total=%d err=%v", len(h7.Keys), h7.TotalRecords, err)
	}
}

// Covers P03-VIEW-03 & P03-INV-08: Caller input buffers copied before admission and isolated across reopens.
func TestViewCallerBufferOwnership(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "caller-buf")
	keyArg := []byte("owned-key")
	valArg := []byte("initial-value")

	var hooksCalled int
	s, err := storage.CreateLocal(dir, storage.LocalOptions{
		Hooks: &storage.TestHooks{
			OnAfterWriteInputCopy: func(kind journal.PrimitiveKind) {
				hooksCalled++
				// Mutate caller buffers right after input copy seam (before writeMu / encode)!
				copy(keyArg, "CORRUPTED")
				copy(valArg, "TAMPERED-VAL!")
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := s.Put(keyArg, valArg); err != nil {
		t.Fatal(err)
	}
	if hooksCalled != 1 {
		t.Fatalf("OnAfterWriteInputCopy hook not triggered")
	}

	// Query using a fresh copy of the original pre-mutation key
	got, err := s.GetLatest([]byte("owned-key"))
	if err != nil || !got.Item.Found || string(got.Item.Value) != "initial-value" {
		t.Fatalf("caller buffer mutation corrupted store: (%+v, %v)", got, err)
	}
	// Mutated keyArg must not be present under "CORRUPTED"
	miss, err := s.GetLatest([]byte("CORRUPTED"))
	if err != nil || miss.Item.Found {
		t.Fatalf("mutated key leaked into store: (%+v, %v)", miss, err)
	}

	// Put a second version with post-return caller mutation
	valArg2 := []byte("second-version")
	if _, err := s.Put([]byte("owned-key"), valArg2); err != nil {
		t.Fatal(err)
	}
	copy(valArg2, "AFTER-RETURN-X")

	_ = s.Close()
	s2, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	r1, _ := s2.GetAt([]byte("owned-key"), 1)
	r2, _ := s2.GetAt([]byte("owned-key"), 2)
	if string(r1.Item.Value) != "initial-value" || string(r2.Item.Value) != "second-version" {
		t.Fatalf("replayed values mismatched: r1=%+v r2=%+v", r1, r2)
	}
}

// Covers P03-VIEW-04 & P03-INV-08: Mutating returned slices (including GetMany duplicate positions) cannot corrupt state.
func TestViewReturnedBufferOwnership(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ret-buf")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	_, _ = s.Put([]byte("secret"), []byte("clean-bytes"))
	beforeHist, _ := s.ExportHistory()
	view, _ := s.AcquireLatest()

	leg, _ := s.Get([]byte("secret"))
	leg.Value[0] = 'X'

	exact, _ := s.GetAt([]byte("secret"), 1)
	exact.Item.Value[1] = 'Y'

	vg, _ := view.Get([]byte("secret"))
	vg.Item.Value[2] = 'Z'

	batch, _ := view.GetMany([][]byte{[]byte("secret"), []byte("secret"), []byte("secret")})
	batch.Items[0].Value[3] = '!'
	if string(batch.Items[1].Value) != "clean-bytes" || string(batch.Items[2].Value) != "clean-bytes" {
		t.Fatalf("duplicate GetMany positions shared mutable buffer: %+v", batch.Items)
	}

	expDiag, _ := view.ExportCurrent()
	expDiag.Entries[0].Key[0] = 'K'
	expDiag.Entries[0].Value[4] = '?'

	expHist, _ := view.ExportHistory()
	expHist.Keys[0].Key[0] = 'Q'
	expHist.Keys[0].Records[0].Value[5] = '%'

	after, _ := s.GetLatest([]byte("secret"))
	afterHist, _ := s.ExportHistory()
	if string(after.Item.Value) != "clean-bytes" || !bytes.Equal(afterHist.RawBytes, beforeHist.RawBytes) {
		t.Fatalf("returned buffer mutation altered store or history! got=%q", after.Item.Value)
	}
}

// Covers P03-VIEW-06 & P03-INV-09: Multi-key non-sorted order, duplicates, empty, missing, tombstoned, oracle match.
func TestViewMultiKeyOrderDuplicatesSingleVersion(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "getmany-order")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	oracle := testkit.NewMVCCOracle()
	ops := []struct {
		put bool
		k   []byte
		v   []byte
	}{
		{true, []byte("z"), []byte("v1")},
		{true, []byte("a"), []byte{}},
		{true, []byte("m"), []byte("mid")},
		{false, []byte("m"), nil},
		{true, []byte("a"), []byte("nonempty")},
	}
	for _, op := range ops {
		if op.put {
			_, _ = s.Put(op.k, op.v)
			oracle.ApplyPut(op.k, op.v)
		} else {
			_, _ = s.Delete(op.k)
			oracle.ApplyDelete(op.k)
		}
	}

	query := [][]byte{[]byte("z"), []byte("absent"), []byte("a"), []byte("m"), []byte("z"), []byte("a")}
	for boundary := uint64(0); boundary <= 5; boundary++ {
		br, err := s.GetManyAt(query, boundary)
		if err != nil {
			t.Fatalf("GetManyAt(%d): %v", boundary, err)
		}
		if br.Version != boundary || len(br.Items) != len(query) {
			t.Fatalf("boundary %d header/count mismatch: %+v", boundary, br)
		}
		for pos, k := range query {
			want, err := oracle.LookupAt(boundary, k)
			if err != nil {
				t.Fatal(err)
			}
			got := br.Items[pos]
			if string(got.Status) != string(want.Status) || got.Found != want.Found || got.Deleted != want.Deleted ||
				got.MutationIndex != want.MutationIndex || got.TombstoneVersion != want.TombstoneVersion || !bytes.Equal(got.Value, want.Value) {
				t.Fatalf("boundary=%d pos=%d key=%s mismatch: got=%+v want=%+v", boundary, pos, k, got, want)
			}
		}
		if boundary >= 1 && !bytes.Equal(br.Items[0].Value, br.Items[4].Value) {
			t.Fatalf("duplicate key positions differed at boundary %d", boundary)
		}
	}
}

// Covers P03-VIEW-07 & P03-INV-16: Batch empty, exact max 256, 257 over limit, middle invalid key, dup overflow, response size budget.
func TestViewWholeBatchValidationLimits(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "batch-limits")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Seed keys with 64 KiB values (reference default max value bytes)
	maxVal := bytes.Repeat([]byte{0xab}, model.DefaultMaxValueBytes)
	_, _ = s.Put([]byte("big"), maxVal)
	_, _ = s.Put([]byte("small"), []byte("ok"))

	// Exact 256 duplicate keys succeeds with zero-drop full 256 * 64 KiB (16 MiB) response!
	keys256 := make([][]byte, 256)
	for i := range keys256 {
		keys256[i] = []byte("big")
	}
	br256, err := s.GetManyLatest(keys256)
	if err != nil || len(br256.Items) != 256 || len(br256.Items[255].Value) != model.DefaultMaxValueBytes {
		t.Fatalf("256x64KiB batch failed: err=%v len=%d", err, len(br256.Items))
	}

	before := s.Status()
	// Zero keys rejected
	if _, err := s.GetManyLatest(nil); err == nil {
		t.Fatal("0-key batch must fail")
	} else {
		assertStorageErr(t, err, model.ErrInvalidCommand)
	}
	if _, err := s.GetManyLatest([][]byte{}); err == nil {
		t.Fatal("empty slice batch must fail")
	} else {
		assertStorageErr(t, err, model.ErrInvalidCommand)
	}

	// Duplicate keys reaching 257 must fail (cannot dedup before counting!)
	keys257 := append(append([][]byte(nil), keys256...), []byte("big"))
	if br, err := s.GetManyLatest(keys257); err == nil || len(br.Items) != 0 {
		t.Fatalf("257-key duplicate batch must fail with zero partial items: (%+v, %v)", br, err)
	} else {
		assertStorageErr(t, err, model.ErrLimitExceeded)
	}

	// Invalid key in middle position rejects whole batch
	midBad := [][]byte{[]byte("small"), {}, []byte("big")}
	if br, err := s.GetManyLatest(midBad); err == nil || len(br.Items) != 0 {
		t.Fatalf("middle empty key must fail whole batch")
	} else {
		assertStorageErr(t, err, model.ErrInvalidCommand)
	}
	midOver := [][]byte{[]byte("small"), bytes.Repeat([]byte("x"), model.DefaultMaxKeyBytes+1), []byte("big")}
	if br, err := s.GetManyLatest(midOver); err == nil || len(br.Items) != 0 {
		t.Fatalf("middle oversized key must fail whole batch")
	} else {
		assertStorageErr(t, err, model.ErrLimitExceeded)
	}

	after := s.Status()
	if after.AppliedIndex != before.AppliedIndex || after.JournalOffset != before.JournalOffset {
		t.Fatalf("rejected batches altered state")
	}

	// Separately configured tight MaxReadResponseBytes rejects exceeding aggregate response without truncation
	dirResp := filepath.Join(t.TempDir(), "resp-cap")
	sResp, err := storage.CreateLocal(dirResp, storage.LocalOptions{MaxReadResponseBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	defer sResp.Close()
	_, _ = sResp.Put([]byte("k"), bytes.Repeat([]byte("z"), 60))
	if br, err := sResp.GetManyLatest([][]byte{[]byte("k"), []byte("k")}); err == nil || len(br.Items) != 0 {
		t.Fatalf("exceeded MaxReadResponseBytes must fail whole batch")
	} else {
		assertStorageErr(t, err, model.ErrLimitExceeded)
	}
}

// Covers P03-VIEW-08 & P03-INV-11: Retained view readable after Close(); zero-value view fails closed; reopen independent.
func TestViewClosedStoreLifetime(t *testing.T) {
	// Zero-value ReadView must fail closed with typed error (never panic or act as stateAt(0))
	var zeroView storage.ReadView
	if zeroView.IsValid() || zeroView.Version() != 0 {
		t.Fatalf("zero-value ReadView must report invalid")
	}
	if _, err := zeroView.Get([]byte("a")); err == nil {
		t.Fatal("zero-value ReadView.Get must fail")
	} else {
		assertStorageErr(t, err, model.ErrInvalidCommand)
	}
	if _, err := zeroView.GetMany([][]byte{[]byte("a")}); err == nil {
		t.Fatal("zero-value ReadView.GetMany must fail")
	}

	dir := filepath.Join(t.TempDir(), "close-lifetime")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = s.Put([]byte("k"), []byte("v1"))
	view, err := s.AcquireLatest()
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// New store admissions fail cleanly while retained view stays valid & lock-free
	if _, err := s.AcquireLatest(); err == nil {
		t.Fatal("AcquireLatest after Close must fail")
	}
	if _, err := s.GetAt([]byte("k"), 1); err == nil {
		t.Fatal("GetAt after Close must fail")
	}
	got, err := view.Get([]byte("k"))
	if err != nil || got.Version != 1 || string(got.Item.Value) != "v1" {
		t.Fatalf("retained view after Close failed: (%+v, %v)", got, err)
	}

	// LOCK must be released; reopen and append at index 2 must leave old view independent at version 1
	s2, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatalf("reopen while view still held failed: %v", err)
	}
	defer s2.Close()
	_, _ = s2.Put([]byte("k"), []byte("v2"))
	gotStillV1, err := view.Get([]byte("k"))
	if err != nil || gotStillV1.Version != 1 || string(gotStillV1.Item.Value) != "v1" {
		t.Fatalf("old view changed after reopen append: (%+v, %v)", gotStillV1, err)
	}
}

// Covers P03-VIEW-09 & P03-INV-11: Retained view readable after ERR_POISONED (lost vs retained suffix on reopen).
func TestViewPoisonedStoreLifetime(t *testing.T) {
	for _, stabilizeOnErr := range []bool{false, true} {
		name := "volatile_lost"
		if stabilizeOnErr {
			name = "stable_retained"
		}
		t.Run(name, func(t *testing.T) {
			mfs := testkit.NewModeledFS()
			mfs.SeedRootDir("/root")
			dir := filepath.Join("/root", name)
			s, err := storage.CreateLocal(dir, storage.LocalOptions{FS: mfs})
			if err != nil {
				t.Fatal(err)
			}
			_, _ = s.Put([]byte("k"), []byte("v1"))
			retainedView, err := s.AcquireLatest()
			if err != nil {
				t.Fatal(err)
			}

			mfs.SyncQueue = []testkit.SyncBehavior{{StabilizeBeforeErr: stabilizeOnErr, Err: errors.New("injected sync err")}}
			if _, err := s.Put([]byte("k"), []byte("v2")); err == nil {
				t.Fatal("expected sync failure")
			} else {
				assertStorageErr(t, err, model.ErrStorageFailure)
			}

			// New admissions fail with ERR_POISONED
			if _, err := s.AcquireLatest(); err == nil {
				t.Fatal("AcquireLatest on poisoned store must fail")
			} else {
				assertStorageErr(t, err, model.ErrPoisoned)
			}
			if _, err := s.GetAt([]byte("k"), 1); err == nil {
				t.Fatal("GetAt on poisoned store must fail")
			} else {
				assertStorageErr(t, err, model.ErrPoisoned)
			}

			// Previously acquired view STILL reads v1 deterministically
			r1, err := retainedView.Get([]byte("k"))
			if err != nil || r1.Version != 1 || string(r1.Item.Value) != "v1" {
				t.Fatalf("retainedView failed after poisoning: (%+v, %v)", r1, err)
			}
			_ = s.Close()

			mfs.CrashPowerLoss()
			s2, rep, err := storage.OpenLocal(dir, storage.LocalOptions{FS: mfs})
			if err != nil {
				t.Fatal(err)
			}
			defer s2.Close()

			wantIdx := uint64(1)
			wantVal := "v1"
			if stabilizeOnErr {
				wantIdx = 2
				wantVal = "v2"
			}
			if rep.AppliedIndex != wantIdx {
				t.Fatalf("reopen idx=%d want %d", rep.AppliedIndex, wantIdx)
			}
			rReopen, _ := s2.GetLatest([]byte("k"))
			if string(rReopen.Item.Value) != wantVal {
				t.Fatalf("reopen val=%q want %q", rReopen.Item.Value, wantVal)
			}
			// Retained view stays bound to v1 even after reopen!
			r1Again, _ := retainedView.Get([]byte("k"))
			if r1Again.Version != 1 || string(r1Again.Item.Value) != "v1" {
				t.Fatalf("retainedView altered after reopen: %+v", r1Again)
			}
		})
	}
}

// Covers P03-VIEW-10: Shared view hammered concurrently by readers while writer advances store.
func TestViewSharedConcurrentReaders(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "shared-view")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	_, _ = s.Put([]byte("hot"), []byte("pinned-1"))
	_, _ = s.Put([]byte("tag"), []byte("fixed-2"))
	view, err := s.AcquireLatest()
	if err != nil {
		t.Fatal(err)
	}
	expectedImg, err := view.ExportHistory()
	if err != nil {
		t.Fatal(err)
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	for r := 0; r < 6; r++ {
		wg.Add(1)
		go func(rid int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
					br, err := view.GetMany([][]byte{[]byte("hot"), []byte("tag"), []byte("hot")})
					if err != nil || br.Version != 2 || string(br.Items[0].Value) != "pinned-1" || string(br.Items[1].Value) != "fixed-2" {
						t.Errorf("reader %d iter %d bad read: (%+v, %v)", rid, i, br, err)
						return
					}
					br.Items[0].Value[0] = byte(rid)
					br.Items[1].Value[0] = byte(i)
					if i%10 == 0 {
						h, err := view.ExportHistory()
						if err != nil || h.SHA256 != expectedImg.SHA256 {
							t.Errorf("reader %d export mismatch: err=%v", rid, err)
							return
						}
					}
				}
			}
		}(r)
	}

	for w := 0; w < 25; w++ {
		if _, err := s.Put([]byte("hot"), []byte("moving")); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
}
