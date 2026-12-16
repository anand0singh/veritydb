package storage_test

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"path/filepath"
	"sort"
	"sync"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/internal/storage/journal"
	"veritydb/internal/testkit"
)

func TestBasicCRUDAndBoundarySemantics(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "crud")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// 1: Put(a, x)
	w1, err := s.Put([]byte("a"), []byte("x"))
	if err != nil || w1.Index != 1 || w1.Kind != journal.KindPut {
		t.Fatalf("w1 = (%+v, %v)", w1, err)
	}
	g1, err := s.Get([]byte("a"))
	if err != nil || !g1.Found || string(g1.Value) != "x" || g1.Index != 1 || g1.MutationIndex != 1 {
		t.Fatalf("g1 = (%+v, %v)", g1, err)
	}

	// 2: Overwrite Put(a, y)
	w2, err := s.Put([]byte("a"), []byte("y"))
	if err != nil || w2.Index != 2 {
		t.Fatalf("w2 = (%+v, %v)", w2, err)
	}
	g2, err := s.Get([]byte("a"))
	if err != nil || !g2.Found || string(g2.Value) != "y" || g2.Index != 2 || g2.MutationIndex != 2 {
		t.Fatalf("g2 = (%+v, %v)", g2, err)
	}

	// 3: Delete(a)
	w3, err := s.Delete([]byte("a"))
	if err != nil || w3.Index != 3 || w3.Kind != journal.KindDelete {
		t.Fatalf("w3 = (%+v, %v)", w3, err)
	}
	g3, err := s.Get([]byte("a"))
	if err != nil || g3.Found || g3.Value != nil || g3.Index != 3 || g3.MutationIndex != 0 {
		t.Fatalf("g3 = (%+v, %v)", g3, err)
	}

	// 4: Delete(a) again (absent delete still advances index)
	w4, err := s.Delete([]byte("a"))
	if err != nil || w4.Index != 4 {
		t.Fatalf("w4 = (%+v, %v)", w4, err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen and verify boundary 4, 4 log frames, no present entries
	s2, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if rep.AppliedIndex != 4 || rep.ValidRecords != 4 {
		t.Fatalf("recovery = %+v", rep)
	}
	g4, err := s2.Get([]byte("a"))
	if err != nil || g4.Found || g4.Index != 4 {
		t.Fatalf("g4 after reopen = (%+v, %v)", g4, err)
	}
}

func TestEmptyAndBinaryValues(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "bin")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}

	oracle := testkit.NewStorageOracle()
	pairs := []struct {
		k []byte
		v []byte
	}{
		{[]byte{0x00, 0xff, 0xfe, 0x00}, []byte{}},          // binary key + empty value
		{[]byte("CaseKey"), []byte{0x00, 0x01, 0x80, 0xff}}, // case distinct
		{[]byte("casekey"), []byte("lower")},
		{[]byte("caf\xc3\xa9"), []byte("nfc")},
		{[]byte("cafe\xcc\x81"), []byte("nfd")},
	}
	for _, p := range pairs {
		w, err := s.Put(p.k, p.v)
		if err != nil {
			t.Fatalf("Put(%x): %v", p.k, err)
		}
		oIdx := oracle.ApplyPut(p.k, p.v)
		if w.Index != oIdx {
			t.Fatalf("index mismatch %d != %d", w.Index, oIdx)
		}
	}
	// Empty key fails before I/O
	if _, err := s.Put([]byte{}, []byte("x")); err == nil {
		t.Fatalf("empty key Put must fail")
	} else {
		assertStorageErr(t, err, model.ErrInvalidCommand)
	}
	_ = s.Close()

	s2, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	img, err := s2.ExportCurrent()
	if err != nil {
		t.Fatal(err)
	}
	if img.SHA256 != oracle.CanonicalDigest() || img.AppliedIndex != oracle.AppliedIndex {
		t.Fatalf("digest mismatch after reopen")
	}
	for _, p := range pairs {
		rr, err := s2.Get(p.k)
		if err != nil || !rr.Found || !bytes.Equal(rr.Value, p.v) {
			t.Fatalf("Get(%x) = (%+v, %v), want %x", p.k, rr, err, p.v)
		}
	}
	miss, err := s2.Get([]byte("never-written"))
	if err != nil || miss.Found || miss.Value != nil {
		t.Fatalf("missing key returned %+v", miss)
	}
}

func TestBoundsAndInvalidAdmission(t *testing.T) {
	mfs := testkit.NewModeledFS()
	mfs.SeedRootDir("/root")
	dir := filepath.Join("/root", "bounds")
	lim := model.Limits{
		MaxKeyBytes: 16, MaxValueBytes: 32, MaxAssertions: 8, MaxMutations: 8,
		MaxCommandBytes: 128, MaxReadBatchKeys: 8, MaxScanKeys: 8,
	}
	s, err := storage.CreateLocal(dir, storage.LocalOptions{FS: mfs, Limits: &lim})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	// Exact boundary 1 and max key/value succeed
	if _, err := s.Put([]byte("a"), []byte{}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put(bytes.Repeat([]byte("k"), 16), bytes.Repeat([]byte("v"), 32)); err != nil {
		t.Fatal(err)
	}
	mfs.ClearTrace()
	beforeOffset := s.Status().JournalOffset

	// Invalid key len 0 and max+1, value len max+1 must fail BEFORE any disk write
	if _, err := s.Put([]byte{}, []byte("v")); err == nil {
		t.Fatal("empty key must fail")
	}
	if _, err := s.Put(bytes.Repeat([]byte("k"), 17), []byte("v")); err == nil {
		t.Fatal("key max+1 must fail")
	} else {
		assertStorageErr(t, err, model.ErrLimitExceeded)
	}
	if _, err := s.Put([]byte("ok"), bytes.Repeat([]byte("v"), 33)); err == nil {
		t.Fatal("value max+1 must fail")
	} else {
		assertStorageErr(t, err, model.ErrLimitExceeded)
	}
	if _, err := s.Delete(bytes.Repeat([]byte("k"), 17)); err == nil {
		t.Fatal("delete key max+1 must fail")
	}
	if len(mfs.TraceOps()) != 0 {
		t.Fatalf("invalid admission caused disk I/O: %+v", mfs.TraceOps())
	}
	if s.Status().AppliedIndex != 2 || s.Status().JournalOffset != beforeOffset {
		t.Fatalf("invalid admission mutated boundary or journal offset")
	}
	// Subsequent valid write still gets index 3
	w3, err := s.Put([]byte("after"), []byte("ok"))
	if err != nil || w3.Index != 3 {
		t.Fatalf("expected index 3 after rejected writes, got (%+v, %v)", w3, err)
	}
}

func TestMutableCallerAndReaderBuffers(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "ownership")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}

	k := []byte("secret-key")
	v := []byte("original-val")
	if _, err := s.Put(k, v); err != nil {
		t.Fatal(err)
	}
	k[0] = 'X'
	v[0] = 'Y'

	rr, err := s.Get([]byte("secret-key"))
	if err != nil || !rr.Found || string(rr.Value) != "original-val" {
		t.Fatalf("Put aliased caller slice: %+v", rr)
	}
	rr.Value[0] = 'Z'

	img, err := s.ExportCurrent()
	if err != nil {
		t.Fatal(err)
	}
	img.Entries[0].Value[0] = 'W'

	rr2, err := s.Get([]byte("secret-key"))
	if err != nil || string(rr2.Value) != "original-val" {
		t.Fatalf("Get/ExportCurrent aliased internal map entry: %+v", rr2)
	}
	_ = s.Close()

	s2, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	rr3, err := s2.Get([]byte("secret-key"))
	if err != nil || string(rr3.Value) != "original-val" {
		t.Fatalf("reopened value mismatch: %+v", rr3)
	}
}

func TestSameValuePutAndAbsentDelete(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "sameval")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}

	w1, _ := s.Put([]byte("k"), []byte("same"))
	d1, _ := s.ExportCurrent()
	w2, _ := s.Put([]byte("k"), []byte("same"))
	d2, _ := s.ExportCurrent()
	w3, _ := s.Delete([]byte("absent"))
	d3, _ := s.ExportCurrent()

	if w1.Index != 1 || w2.Index != 2 || w3.Index != 3 {
		t.Fatalf("indices = (%d, %d, %d)", w1.Index, w2.Index, w3.Index)
	}
	r, _ := s.Get([]byte("k"))
	if r.MutationIndex != 2 || r.Index != 3 {
		t.Fatalf("expected MutationIndex=2 Index=3, got %+v", r)
	}
	if d1.SHA256 == d2.SHA256 || d2.SHA256 == d3.SHA256 {
		t.Fatalf("diagnostic digest must reflect changed boundary/mutation index")
	}
	_ = s.Close()

	s2, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	dReopen, _ := s2.ExportCurrent()
	if dReopen.SHA256 != d3.SHA256 {
		t.Fatalf("reopen digest mismatch")
	}
}

func TestDeterministicExportAndOracle(t *testing.T) {
	// Two separate directories with different StoreIDs executing identical scripts
	d1 := filepath.Join(t.TempDir(), "s1")
	d2 := filepath.Join(t.TempDir(), "s2")
	s1, err := storage.CreateLocal(d1, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	s2, err := storage.CreateLocal(d2, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s1.Close()
	defer s2.Close()

	oracle := testkit.NewStorageOracle()
	ops := []struct {
		put bool
		k   string
		v   string
	}{
		{true, "z", "1"},
		{true, "a", "2"},
		{true, "m", "3"},
		{false, "a", ""},
		{true, "b", ""},
	}
	for _, op := range ops {
		if op.put {
			_, _ = s1.Put([]byte(op.k), []byte(op.v))
			_, _ = s2.Put([]byte(op.k), []byte(op.v))
			oracle.ApplyPut([]byte(op.k), []byte(op.v))
		} else {
			_, _ = s1.Delete([]byte(op.k))
			_, _ = s2.Delete([]byte(op.k))
			oracle.ApplyDelete([]byte(op.k))
		}
	}

	img1, err := s1.ExportCurrent()
	if err != nil {
		t.Fatal(err)
	}
	img2, err := s2.ExportCurrent()
	if err != nil {
		t.Fatal(err)
	}
	if img1.SHA256 != img2.SHA256 || img1.SHA256 != oracle.CanonicalDigest() {
		t.Fatalf("diagnostic digest failed identity-independence or oracle match")
	}
	// Entries must be sorted strictly lexicographically: "b", "m", "z"
	if len(img1.Entries) != 3 || string(img1.Entries[0].Key) != "b" || string(img1.Entries[1].Key) != "m" || string(img1.Entries[2].Key) != "z" {
		t.Fatalf("unexpected export ordering: %+v", img1.Entries)
	}

	// Bounded export limit must fail safely without poisoning the store (including < 27B header on empty store)
	dEmpty := filepath.Join(t.TempDir(), "s-empty-exp")
	sEmpty, err := storage.CreateLocal(dEmpty, storage.LocalOptions{MaxExportBytes: 10})
	if err != nil {
		t.Fatal(err)
	}
	defer sEmpty.Close()
	if _, err := sEmpty.ExportCurrent(); err == nil {
		t.Fatalf("ExportCurrent with MaxExportBytes=10 on empty store must fail")
	} else {
		assertStorageErr(t, err, model.ErrLimitExceeded)
	}

	d3 := filepath.Join(t.TempDir(), "s3")
	s3, err := storage.CreateLocal(d3, storage.LocalOptions{MaxExportBytes: 40})
	if err != nil {
		t.Fatal(err)
	}
	defer s3.Close()
	if _, err := s3.Put([]byte("bigkey"), bytes.Repeat([]byte("v"), 64)); err != nil {
		t.Fatal(err)
	}
	if _, err := s3.ExportCurrent(); err == nil {
		t.Fatalf("oversized ExportCurrent must fail")
	} else {
		assertStorageErr(t, err, model.ErrLimitExceeded)
	}
	if rr, err := s3.Get([]byte("bigkey")); err != nil || !rr.Found {
		t.Fatalf("bounded export failure corrupted store: (%+v, %v)", rr, err)
	}
}

func TestRandomizedModelAndReopenEquivalence(t *testing.T) {
	seeds := []uint64{101, 20202, 99991}
	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
			gen := testkit.NewGenerator(seed)
			oracle := testkit.NewStorageOracle()
			dir := filepath.Join(t.TempDir(), "rand")
			s, err := storage.CreateLocal(dir, storage.LocalOptions{})
			if err != nil {
				t.Fatal(err)
			}

			keyPool := [][]byte{
				[]byte("alpha"),
				[]byte("beta"),
				{0x00, 0xff},
				[]byte("Case"),
				[]byte("case"),
				bytes.Repeat([]byte("x"), 64),
			}

			for step := 1; step <= 60; step++ {
				k := keyPool[gen.Intn(len(keyPool))]
				if gen.Intn(3) == 0 {
					w, err := s.Delete(k)
					if err != nil {
						t.Fatalf("step %d Delete: %v", step, err)
					}
					oIdx := oracle.ApplyDelete(k)
					if w.Index != oIdx {
						t.Fatalf("step %d index %d != oracle %d", step, w.Index, oIdx)
					}
				} else {
					v := gen.Bytes(0, 128)
					w, err := s.Put(k, v)
					if err != nil {
						t.Fatalf("step %d Put: %v", step, err)
					}
					oIdx := oracle.ApplyPut(k, v)
					if w.Index != oIdx {
						t.Fatalf("step %d index %d != oracle %d", step, w.Index, oIdx)
					}
				}

				// Compare all touched keys + ExportCurrent at checkpoints and reopen every 20 steps
				if step%20 == 0 {
					img, err := s.ExportCurrent()
					if err != nil {
						t.Fatalf("step %d ExportCurrent: %v", step, err)
					}
					if img.SHA256 != oracle.CanonicalDigest() {
						t.Fatalf("step %d seed %d digest mismatch", step, seed)
					}
					if err := s.Close(); err != nil {
						t.Fatal(err)
					}
					var rep storage.RecoveryReport
					s, rep, err = storage.OpenLocal(dir, storage.LocalOptions{})
					if err != nil {
						t.Fatalf("step %d reopen failed: %v", step, err)
					}
					if rep.AppliedIndex != oracle.AppliedIndex {
						t.Fatalf("step %d reopen AppliedIndex %d != oracle %d", step, rep.AppliedIndex, oracle.AppliedIndex)
					}
					for _, tk := range oracle.TouchedKeys {
						wantFound, wantVal, wantMut := oracle.Lookup(tk)
						got, err := s.Get(tk)
						if err != nil || got.Found != wantFound || !bytes.Equal(got.Value, wantVal) || got.MutationIndex != wantMut {
							t.Fatalf("step %d key %x mismatch: got=%+v want=(%v,%x,%d) err=%v",
								step, tk, got, wantFound, wantVal, wantMut, err)
						}
					}
				}
			}
			_ = s.Close()
		})
	}
}

func TestSerializedConcurrentWriters(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "concurrent")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}

	type opRec struct {
		idx uint64
		put bool
		k   []byte
		v   []byte
	}
	var mu sync.Mutex
	var recorded []opRec

	var wg sync.WaitGroup
	const workers = 6
	const opsPerWorker = 15
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(wid int) {
			defer wg.Done()
			for i := 0; i < opsPerWorker; i++ {
				k := []byte(fmt.Sprintf("k-%d", (wid+i)%4))
				if i%4 == 3 {
					res, err := s.Delete(k)
					if err != nil {
						t.Errorf("Delete: %v", err)
						return
					}
					mu.Lock()
					recorded = append(recorded, opRec{idx: res.Index, put: false, k: k})
					mu.Unlock()
				} else {
					v := make([]byte, 8)
					binary.BigEndian.PutUint64(v, uint64(wid*100+i))
					res, err := s.Put(k, v)
					if err != nil {
						t.Errorf("Put: %v", err)
						return
					}
					mu.Lock()
					recorded = append(recorded, opRec{idx: res.Index, put: true, k: k, v: v})
					mu.Unlock()
				}
			}
		}(w)
	}
	wg.Wait()
	_ = s.Close()

	sort.Slice(recorded, func(i, j int) bool { return recorded[i].idx < recorded[j].idx })
	if len(recorded) != workers*opsPerWorker {
		t.Fatalf("recorded %d ops, want %d", len(recorded), workers*opsPerWorker)
	}
	oracle := testkit.NewStorageOracle()
	for i, r := range recorded {
		if r.idx != uint64(i+1) {
			t.Fatalf("noncontiguous index %d at pos %d", r.idx, i)
		}
		if r.put {
			oracle.ApplyPut(r.k, r.v)
		} else {
			oracle.ApplyDelete(r.k)
		}
	}

	s2, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if rep.ValidRecords != uint64(len(recorded)) || rep.AppliedIndex != uint64(len(recorded)) {
		t.Fatalf("reopen mismatch: %+v", rep)
	}
	img, err := s2.ExportCurrent()
	if err != nil {
		t.Fatal(err)
	}
	if img.SHA256 != oracle.CanonicalDigest() {
		t.Fatalf("concurrent write digest mismatch against index-ordered oracle")
	}
}

func TestReadDuringBlockedSyncAndPublication(t *testing.T) {
	mfs := testkit.NewModeledFS()
	mfs.SeedRootDir("/root")
	dir := filepath.Join("/root", "blocked")

	s, err := storage.CreateLocal(dir, storage.LocalOptions{FS: mfs})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	if _, err := s.Put([]byte("k"), []byte("old")); err != nil {
		t.Fatal(err)
	}

	inSync := make(chan struct{})
	releaseSync := make(chan struct{})
	mfs.OnSyncBlock = func() {
		close(inSync)
		<-releaseSync
	}

	writeDone := make(chan storage.WriteResult, 1)
	go func() {
		res, err := s.Put([]byte("k"), []byte("new"))
		if err != nil {
			t.Errorf("Put: %v", err)
		}
		writeDone <- res
	}()

	<-inSync
	// Read during blocked Sync must observe coherent old boundary (Index=1, Value="old"), never ("new", 1) or ("old", 2)
	rOld, err := s.Get([]byte("k"))
	if err != nil || !rOld.Found || string(rOld.Value) != "old" || rOld.Index != 1 || rOld.MutationIndex != 1 {
		t.Fatalf("incoherent read during blocked sync: %+v err=%v", rOld, err)
	}
	// Status must not deadlock during blocked sync
	st := s.Status()
	if st.AppliedIndex != 1 || !st.Healthy {
		t.Fatalf("unexpected status during blocked sync: %+v", st)
	}

	// Clear OnSyncBlock and release sync
	mfs.OnSyncBlock = nil
	close(releaseSync)
	res := <-writeDone
	if res.Index != 2 {
		t.Fatalf("write index = %d, want 2", res.Index)
	}
	rNew, err := s.Get([]byte("k"))
	if err != nil || !rNew.Found || string(rNew.Value) != "new" || rNew.Index != 2 || rNew.MutationIndex != 2 {
		t.Fatalf("read after ack = (%+v, %v)", rNew, err)
	}

	// Test Delete blocked between Sync and Publish via TestHooks
	d2 := filepath.Join("/root", "blocked-del")
	inHook := make(chan struct{})
	releaseHook := make(chan struct{})
	sd, err := storage.CreateLocal(d2, storage.LocalOptions{
		FS: mfs,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sd.Put([]byte("x"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	_ = sd.Close()

	sd, _, err = storage.OpenLocal(d2, storage.LocalOptions{
		FS: mfs,
		Hooks: &storage.TestHooks{
			OnAfterSyncBeforePublish: func(rec journal.Record) {
				close(inHook)
				<-releaseHook
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer sd.Close()

	delDone := make(chan struct{})
	go func() {
		_, _ = sd.Delete([]byte("x"))
		close(delDone)
	}()
	<-inHook
	rPrePub, err := sd.Get([]byte("x"))
	if err != nil || !rPrePub.Found || rPrePub.Index != 1 {
		t.Fatalf("read before delete publication = (%+v, %v)", rPrePub, err)
	}
	close(releaseHook)
	<-delDone
	rPostPub, err := sd.Get([]byte("x"))
	if err != nil || rPostPub.Found || rPostPub.Index != 2 {
		t.Fatalf("read after delete publication = (%+v, %v)", rPostPub, err)
	}
}

func TestConcurrentReadExportStatusAndWrites(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "conc-rw")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	stop := make(chan struct{})
	var wg sync.WaitGroup

	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					rr, err := s.Get([]byte("hot"))
					if err != nil {
						t.Errorf("Get: %v", err)
						return
					}
					if rr.Found && rr.MutationIndex > rr.Index {
						t.Errorf("incoherent boundary: mut=%d > idx=%d", rr.MutationIndex, rr.Index)
					}
					img, err := s.ExportCurrent()
					if err != nil {
						t.Errorf("ExportCurrent: %v", err)
						return
					}
					for _, e := range img.Entries {
						if e.MutationIndex > img.AppliedIndex {
							t.Errorf("export entry mut=%d > applied=%d", e.MutationIndex, img.AppliedIndex)
						}
					}
					_ = s.Status()
				}
			}
		}()
	}

	for i := 0; i < 30; i++ {
		if i%5 == 4 {
			if _, err := s.Delete([]byte("hot")); err != nil {
				t.Fatal(err)
			}
		} else {
			if _, err := s.Put([]byte("hot"), []byte(fmt.Sprintf("v-%d", i))); err != nil {
				t.Fatal(err)
			}
		}
	}
	close(stop)
	wg.Wait()
}
