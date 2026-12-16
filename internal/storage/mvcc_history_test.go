package storage_test

import (
	"bytes"
	"math"
	"path/filepath"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/internal/storage/mvcc"
)

// Covers P03-HIST-01 & P03-INV-01: Empty root and exact version 0 semantics.
func TestMVCCEmptyRootAndZero(t *testing.T) {
	if st := (*storage.LocalStore)(nil).Status(); st.Healthy || st.AppliedIndex != 0 {
		t.Fatalf("nil LocalStore.Status() unexpected: %+v", st)
	}
	pure := mvcc.NewRoot()
	if pure.Version() != 0 || pure.RetentionFloor() != 0 || pure.DistinctKeyCount() != 0 || pure.TotalRecords() != 0 {
		t.Fatalf("unexpected empty pure root summary: ver=%d floor=%d keys=%d recs=%d",
			pure.Version(), pure.RetentionFloor(), pure.DistinctKeyCount(), pure.TotalRecords())
	}

	dir := filepath.Join(t.TempDir(), "empty-v0")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	vLatest, err := s.AcquireLatest()
	if err != nil {
		t.Fatal(err)
	}
	vZero, err := s.AcquireAt(0)
	if err != nil {
		t.Fatal(err)
	}
	if vLatest.Version() != 0 || vZero.Version() != 0 || vZero.RetentionFloor() != 0 {
		t.Fatalf("expected version 0, got latest=%d zero=%d", vLatest.Version(), vZero.Version())
	}

	binKeys := [][]byte{{'a'}, {0x00, 0xff}, {'z'}}
	for _, k := range binKeys {
		pr, perr := pure.LookupAt(0, k)
		if perr != nil || pr.Status != mvcc.StatusNeverMutated || pr.Value != nil || pr.MutationVersion != 0 {
			t.Fatalf("pure v0 lookup %x = (%+v, %v)", k, pr, perr)
		}
		rl, lerr := vLatest.Get(k)
		if lerr != nil || rl.Version != 0 || rl.Item.Found || rl.Item.Deleted || rl.Item.Status != mvcc.StatusNeverMutated || rl.Item.MutationIndex != 0 || rl.Item.TombstoneVersion != 0 {
			t.Fatalf("latest v0 lookup %x = (%+v, %v)", k, rl, lerr)
		}
		rz, zerr := vZero.Get(k)
		if zerr != nil || rz.Version != 0 || rz.Item.Found || rz.Item.Status != mvcc.StatusNeverMutated {
			t.Fatalf("exact v0 lookup %x = (%+v, %v)", k, rz, zerr)
		}
	}

	// Put at index 1; exact v0 on the new store and on newly acquired AcquireAt(0) must stay empty.
	if _, err := s.Put([]byte("a"), []byte("present")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put([]byte{0x00, 0xff}, []byte("bin")); err != nil {
		t.Fatal(err)
	}
	vZeroNew, err := s.AcquireAt(0)
	if err != nil {
		t.Fatal(err)
	}
	if vZeroNew.Version() != 0 || vZeroNew.RetentionFloor() != 0 {
		t.Fatalf("AcquireAt(0) treated 0 as latest: version=%d", vZeroNew.Version())
	}
	for _, k := range binKeys {
		rz, err := vZeroNew.Get(k)
		if err != nil || rz.Version != 0 || rz.Item.Found || rz.Item.Deleted || rz.Item.Status != mvcc.StatusNeverMutated {
			t.Fatalf("exact v0 after writes leaked key %x: (%+v, %v)", k, rz, err)
		}
	}
}

// Covers P03-HIST-02 & P03-INV-02: Nonconsecutive overwrites and greatest<=v boundary search.
func TestMVCCOverwriteAndBoundarySearch(t *testing.T) {
	// Pure transitions: target mutated at 2, 5, 8; other key mutated at 1, 3, 4, 6, 7.
	pure := mvcc.NewRoot()
	pure, _ = pure.ApplyPut(1, []byte("other"), []byte("o1"))
	pure, _ = pure.ApplyPut(2, []byte("target"), []byte("v2"))
	pure, _ = pure.ApplyPut(3, []byte("other"), []byte("o3"))
	pure, _ = pure.ApplyPut(4, []byte("other"), []byte("o4"))
	pure, _ = pure.ApplyPut(5, []byte("target"), []byte("v5"))
	pure, _ = pure.ApplyPut(6, []byte("other"), []byte("o6"))
	pure, _ = pure.ApplyPut(7, []byte("other"), []byte("o7"))
	pure, _ = pure.ApplyPut(8, []byte("target"), []byte("v8"))

	dir := filepath.Join(t.TempDir(), "overwrite-bsearch")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	_, _ = s.Put([]byte("other"), []byte("o1"))
	_, _ = s.Put([]byte("target"), []byte("v2"))
	_, _ = s.Put([]byte("other"), []byte("o3"))
	_, _ = s.Put([]byte("other"), []byte("o4"))
	_, _ = s.Put([]byte("target"), []byte("v5"))
	_, _ = s.Put([]byte("other"), []byte("o6"))
	_, _ = s.Put([]byte("other"), []byte("o7"))
	_, _ = s.Put([]byte("target"), []byte("v8"))

	expectations := []struct {
		v      uint64
		status mvcc.LookupStatus
		val    string
		mut    uint64
	}{
		{0, mvcc.StatusNeverMutated, "", 0},
		{1, mvcc.StatusNeverMutated, "", 0},
		{2, mvcc.StatusPresent, "v2", 2},
		{3, mvcc.StatusPresent, "v2", 2},
		{4, mvcc.StatusPresent, "v2", 2},
		{5, mvcc.StatusPresent, "v5", 5},
		{6, mvcc.StatusPresent, "v5", 5},
		{7, mvcc.StatusPresent, "v5", 5},
		{8, mvcc.StatusPresent, "v8", 8},
	}

	for _, exp := range expectations {
		pr, err := pure.LookupAt(exp.v, []byte("target"))
		if err != nil || pr.Status != exp.status || pr.MutationVersion != exp.mut || (exp.status == mvcc.StatusPresent && string(pr.Value) != exp.val) {
			t.Fatalf("pure v=%d got=%+v err=%v want=%+v", exp.v, pr, err, exp)
		}
		sr, err := s.GetAt([]byte("target"), exp.v)
		if err != nil || sr.Version != exp.v || sr.Item.Status != exp.status || sr.Item.MutationIndex != exp.mut {
			t.Fatalf("store GetAt(%d) got=%+v err=%v want=%+v", exp.v, sr, err, exp)
		}
		if exp.status == mvcc.StatusPresent && (!sr.Item.Found || string(sr.Item.Value) != exp.val) {
			t.Fatalf("store GetAt(%d) val=%q want=%q", exp.v, sr.Item.Value, exp.val)
		}
	}
}

// Covers P03-HIST-03 & P03-INV-03: Same-value put creates a distinct record version & history preimage.
func TestMVCCSameValuePutCreatesVersion(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "sameval")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}

	w1, err := s.Put([]byte("k"), []byte("identical"))
	if err != nil || w1.Index != 1 {
		t.Fatalf("w1 = (%+v, %v)", w1, err)
	}
	h1, err := s.ExportHistory()
	if err != nil {
		t.Fatal(err)
	}

	w2, err := s.Put([]byte("k"), []byte("identical"))
	if err != nil || w2.Index != 2 {
		t.Fatalf("w2 = (%+v, %v)", w2, err)
	}
	h2, err := s.ExportHistory()
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(h1.RawBytes, h2.RawBytes) || h1.SHA256 == h2.SHA256 {
		t.Fatal("same-value Put did not change full-history preimage/digest")
	}
	if len(h2.Keys) != 1 || len(h2.Keys[0].Records) != 2 || h2.Keys[0].Records[0].Version != 1 || h2.Keys[0].Records[1].Version != 2 {
		t.Fatalf("expected 2 records at versions 1 & 2, got %+v", h2.Keys)
	}

	rAt1, err := s.GetAt([]byte("k"), 1)
	if err != nil || rAt1.Item.MutationIndex != 1 || string(rAt1.Item.Value) != "identical" {
		t.Fatalf("GetAt(1) = (%+v, %v)", rAt1, err)
	}
	rAt2, err := s.GetAt([]byte("k"), 2)
	if err != nil || rAt2.Item.MutationIndex != 2 || string(rAt2.Item.Value) != "identical" {
		t.Fatalf("GetAt(2) = (%+v, %v)", rAt2, err)
	}
	_ = s.Close()

	s2, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	hReopen, err := s2.ExportHistory()
	if err != nil || !bytes.Equal(hReopen.RawBytes, h2.RawBytes) {
		t.Fatalf("reopen history lost duplicate-value record version: err=%v len=%d/%d", err, len(hReopen.RawBytes), len(h2.RawBytes))
	}
}

// Covers P03-HIST-04 & P03-INV-03: Absent delete advances only boundary without creating tombstone records.
func TestMVCCAbsentDeleteBoundaryOnly(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "absdel")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	h0, err := s.ExportHistory()
	if err != nil {
		t.Fatal(err)
	}
	d1, err := s.Delete([]byte("ghost"))
	if err != nil || d1.Index != 1 {
		t.Fatalf("d1 = (%+v, %v)", d1, err)
	}
	d2, err := s.Delete([]byte("ghost"))
	if err != nil || d2.Index != 2 {
		t.Fatalf("d2 = (%+v, %v)", d2, err)
	}
	st := s.Status()
	if st.AppliedIndex != 2 || st.DistinctKeys != 0 || st.TotalRecords != 0 || st.EntryCount != 0 {
		t.Fatalf("absent deletes created historical records: %+v", st)
	}
	for v := uint64(0); v <= 2; v++ {
		r, err := s.GetAt([]byte("ghost"), v)
		if err != nil || r.Version != v || r.Item.Status != mvcc.StatusNeverMutated || r.Item.Deleted || r.Item.Found {
			t.Fatalf("GetAt(%d) on absent deletes = (%+v, %v)", v, r, err)
		}
	}
	h2, err := s.ExportHistory()
	if err != nil {
		t.Fatal(err)
	}
	if len(h2.Keys) != 0 || h2.TotalRecords != 0 || bytes.Equal(h0.RawBytes, h2.RawBytes) {
		t.Fatalf("expected 0 keys/records and distinct boundary bytes: h0=%x h2=%x", h0.RawBytes, h2.RawBytes)
	}
}

// Covers P03-HIST-05 & P03-INV-04: Put -> Delete -> Absent Delete -> Recreate Put & metadata separation.
func TestMVCCDeleteRepeatedDeleteRecreate(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "del-recreate")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	_, _ = s.Put([]byte("k"), []byte("v1"))
	_, _ = s.Delete([]byte("k"))
	_, _ = s.Delete([]byte("k")) // absent delete gap -> no second tombstone
	_, _ = s.Put([]byte("k"), []byte("v4"))

	h, err := s.ExportHistory()
	if err != nil {
		t.Fatal(err)
	}
	if len(h.Keys) != 1 || len(h.Keys[0].Records) != 3 {
		t.Fatalf("expected 3 records (1=Put,2=Del,4=Put), got %+v", h.Keys)
	}
	recs := h.Keys[0].Records
	if recs[0].Version != 1 || recs[0].Kind != mvcc.KindPut ||
		recs[1].Version != 2 || recs[1].Kind != mvcc.KindDelete ||
		recs[2].Version != 4 || recs[2].Kind != mvcc.KindPut {
		t.Fatalf("unexpected record chain: %+v", recs)
	}

	// Legacy Get at a tombstone (test using a second deleted store check) keeps MutationIndex == 0
	dirDel := filepath.Join(t.TempDir(), "del-legacy")
	sd, _ := storage.CreateLocal(dirDel, storage.LocalOptions{})
	defer sd.Close()
	_, _ = sd.Put([]byte("k"), []byte("v1"))
	_, _ = sd.Delete([]byte("k"))
	leg, err := sd.Get([]byte("k"))
	if err != nil || leg.Found || leg.MutationIndex != 0 || leg.Index != 2 {
		t.Fatalf("legacy Get on tombstoned key exposed mutation/value: (%+v, %v)", leg, err)
	}
	vr, err := sd.GetAt([]byte("k"), 2)
	if err != nil || vr.Item.Found || !vr.Item.Deleted || vr.Item.MutationIndex != 0 || vr.Item.TombstoneVersion != 2 || vr.Item.Status != mvcc.StatusDeleted {
		t.Fatalf("version-aware GetAt on tombstone = (%+v, %v)", vr, err)
	}

	// Verify versions 2 and 3 on recreated key still see tombstone at 2, and version 4 sees v4.
	for _, bv := range []uint64{2, 3} {
		g, err := s.GetAt([]byte("k"), bv)
		if err != nil || g.Version != bv || g.Item.Found || !g.Item.Deleted || g.Item.TombstoneVersion != 2 || g.Item.MutationIndex != 0 {
			t.Fatalf("GetAt(%d) = (%+v, %v)", bv, g, err)
		}
	}
	g4, err := s.GetAt([]byte("k"), 4)
	if err != nil || !g4.Item.Found || string(g4.Item.Value) != "v4" || g4.Item.MutationIndex != 4 || g4.Item.Deleted {
		t.Fatalf("GetAt(4) = (%+v, %v)", g4, err)
	}
}

// Covers P03-HIST-06 & P03-INV-05: Present empty []byte{}, nil normalization, 0x00 byte, and tombstone distinction.
func TestMVCCEmptyZeroByteVsAbsent(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "empty-zero-tomb")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	_, _ = s.Put([]byte("k"), nil)          // 1: empty Put (nil slice normalized to []byte{})
	_, _ = s.Put([]byte("k"), []byte{0x00}) // 2: one zero byte
	_, _ = s.Delete([]byte("k"))            // 3: tombstone
	_, _ = s.Put([]byte("k"), []byte{})     // 4: recreated empty Put

	check := func(v uint64, status mvcc.LookupStatus, wantVal []byte, mutIdx, tombVer uint64) {
		t.Helper()
		vr, err := s.GetAt([]byte("k"), v)
		if err != nil {
			t.Fatalf("GetAt(%d): %v", v, err)
		}
		if vr.Version != v || vr.Item.Status != status || vr.Item.MutationIndex != mutIdx || vr.Item.TombstoneVersion != tombVer {
			t.Fatalf("v=%d mismatch: got=%+v", v, vr)
		}
		if status == mvcc.StatusPresent {
			if !vr.Item.Found || vr.Item.Deleted || vr.Item.Value == nil || !bytes.Equal(vr.Item.Value, wantVal) {
				t.Fatalf("v=%d present value mismatch: %+v", v, vr.Item)
			}
		} else if vr.Item.Found || vr.Item.Value != nil {
			t.Fatalf("v=%d non-present returned value/found: %+v", v, vr.Item)
		}
	}

	check(0, mvcc.StatusNeverMutated, nil, 0, 0)
	check(1, mvcc.StatusPresent, []byte{}, 1, 0)
	check(2, mvcc.StatusPresent, []byte{0x00}, 2, 0)
	check(3, mvcc.StatusDeleted, nil, 0, 3)
	check(4, mvcc.StatusPresent, []byte{}, 4, 0)

	hist, err := s.ExportHistory()
	if err != nil {
		t.Fatal(err)
	}
	recs := hist.Keys[0].Records
	if recs[0].Kind != mvcc.KindPut || len(recs[0].Value) != 0 || recs[0].Value == nil ||
		recs[1].Kind != mvcc.KindPut || !bytes.Equal(recs[1].Value, []byte{0x00}) ||
		recs[2].Kind != mvcc.KindDelete || recs[2].Value != nil ||
		recs[3].Kind != mvcc.KindPut || len(recs[3].Value) != 0 {
		t.Fatalf("unexpected exported tags/lengths: %+v", recs)
	}
}

// Covers P03-HIST-07 & P03-INV-05: Binary keys, invalid UTF-8, case, prefix keys, bounds, reopened limits.
func TestMVCCBinaryKeysBoundsAndComparison(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "binkeys")
	lim := model.Limits{
		MaxKeyBytes: 16, MaxValueBytes: 32, MaxAssertions: 4, MaxMutations: 4,
		MaxCommandBytes: 256, MaxReadBatchKeys: 4, MaxScanKeys: 10,
	}
	s, err := storage.CreateLocal(dir, storage.LocalOptions{Limits: &lim})
	if err != nil {
		t.Fatal(err)
	}

	testKeys := [][]byte{
		{0x00},
		{0x00, 0xff, 0x00},
		{0xfe, 0xff}, // invalid UTF-8
		[]byte("A"),
		[]byte("a"),
		[]byte(" a "),
		[]byte("aa"),
		bytes.Repeat([]byte("M"), 16), // exact MaxKeyBytes
	}
	for i, k := range testKeys {
		v := bytes.Repeat([]byte{byte(i + 1)}, 32) // exact MaxValueBytes for all
		if i == 0 {
			v = []byte{0x7f}
		}
		if _, err := s.Put(k, v); err != nil {
			t.Fatalf("Put key %x: %v", k, err)
		}
	}

	// Reject zero-len key, max+1 key, max+1 val with no journal change
	before := s.Status()
	for _, fn := range []func() error{
		func() error { _, e := s.Put([]byte{}, []byte("x")); return e },
		func() error { _, e := s.Put(bytes.Repeat([]byte("k"), 17), []byte("x")); return e },
		func() error { _, e := s.Put([]byte("ok"), bytes.Repeat([]byte("v"), 33)); return e },
		func() error { _, e := s.GetAt([]byte{}, 0); return e },
		func() error { _, e := s.GetAt(bytes.Repeat([]byte("k"), 17), 0); return e },
	} {
		if err := fn(); err == nil {
			t.Fatal("invalid bound read/write succeeded")
		}
	}
	after := s.Status()
	if after.AppliedIndex != before.AppliedIndex || after.JournalOffset != before.JournalOffset {
		t.Fatalf("invalid operations changed index/offset: before=%+v after=%+v", before, after)
	}
	_ = s.Close()

	// Reopen in discover mode: must still preserve custom limits and distinguish all keys
	s2, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	if _, err := s2.GetAt(bytes.Repeat([]byte("k"), 17), 1); err == nil {
		t.Fatal("reopened store did not enforce persisted MaxKeyBytes=16")
	} else {
		assertStorageErr(t, err, model.ErrLimitExceeded)
	}
	br, err := s2.GetManyAt(testKeys[:4], 8)
	if err != nil || len(br.Items) != 4 {
		t.Fatalf("GetManyAt binary keys failed: (%+v, %v)", br, err)
	}
	for i := 0; i < 4; i++ {
		if !br.Items[i].Found || br.Items[i].MutationIndex != uint64(i+1) {
			t.Fatalf("binary item %d mismatch: %+v", i, br.Items[i])
		}
	}
	brPrefix, err := s2.GetManyLatest([][]byte{[]byte("A"), []byte("a"), []byte(" a "), []byte("aa")})
	if err != nil {
		t.Fatal(err)
	}
	for i, it := range brPrefix.Items {
		if !it.Found || it.MutationIndex != uint64(i+4) {
			t.Fatalf("prefix/case item %d mismatch: %+v", i, it)
		}
	}
}

// Covers P03-HIST-08, P03-INV-06, & P03-INV-16 (together with whitebox MaxUint64 root tests in package mvcc).
func TestMVCCFutureBoundaryAndMaxArithmetic(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "future")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	_, _ = s.Put([]byte("k"), []byte("v1"))
	_, _ = s.Put([]byte("k"), []byte("v2"))

	for _, futureV := range []uint64{3, 1000, math.MaxUint64} {
		if rv, err := s.AcquireAt(futureV); err == nil || rv != nil {
			t.Fatalf("AcquireAt(%d) on applied=2 must fail, got rv=%+v", futureV, rv)
		} else {
			assertStorageErr(t, err, model.ErrVersionNotApplied)
		}
		if _, err := s.GetAt([]byte("k"), futureV); err == nil {
			t.Fatalf("GetAt(%d) must fail", futureV)
		} else {
			assertStorageErr(t, err, model.ErrVersionNotApplied)
		}
		if _, err := s.GetManyAt([][]byte{[]byte("k")}, futureV); err == nil {
			t.Fatalf("GetManyAt(%d) must fail", futureV)
		} else {
			assertStorageErr(t, err, model.ErrVersionNotApplied)
		}
	}

	// Advance to 3 and retry version 3 cleanly
	_, _ = s.Put([]byte("k"), []byte("v3"))
	vr3, err := s.GetAt([]byte("k"), 3)
	if err != nil || vr3.Version != 3 || !vr3.Item.Found || string(vr3.Item.Value) != "v3" {
		t.Fatalf("retry GetAt(3) after advance = (%+v, %v)", vr3, err)
	}

	if _, err := mvcc.CheckedAddUint64(math.MaxUint64-5, 6); err == nil {
		t.Fatal("CheckedAddUint64 overflow must fail")
	}
}

// Covers P03-HIST-10 & MVCC-01: Manually specified 10-command Section 3.3 reference table across live & reopened stores.
func TestReferenceWorkedHistory3_3(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "sec33")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}

	_, _ = s.Put([]byte("a"), []byte("red"))
	_, _ = s.Put([]byte("b"), []byte{})
	_, _ = s.Put([]byte("a"), []byte("red"))
	_, _ = s.Delete([]byte("c"))
	_, _ = s.Delete([]byte("a"))
	_, _ = s.Delete([]byte("a"))
	_, _ = s.Put([]byte("a"), []byte("blue"))
	_, _ = s.Put([]byte("c"), []byte{0x00, 0xff})
	_, _ = s.Delete([]byte("b"))
	_, _ = s.Put([]byte("b"), []byte{0x00})

	verifyStoreTable := func(st *storage.LocalStore, label string) {
		t.Helper()
		type wantCell struct {
			status mvcc.LookupStatus
			val    []byte
			mut    uint64
			tomb   uint64
		}
		nv := wantCell{status: mvcc.StatusNeverMutated}
		pr := func(v []byte, m uint64) wantCell {
			return wantCell{status: mvcc.StatusPresent, val: v, mut: m}
		}
		del := func(tv uint64) wantCell {
			return wantCell{status: mvcc.StatusDeleted, tomb: tv}
		}

		expected := []struct {
			v       uint64
			a, b, c wantCell
		}{
			{0, nv, nv, nv},
			{1, pr([]byte("red"), 1), nv, nv},
			{2, pr([]byte("red"), 1), pr([]byte{}, 2), nv},
			{3, pr([]byte("red"), 3), pr([]byte{}, 2), nv},
			{4, pr([]byte("red"), 3), pr([]byte{}, 2), nv},
			{5, del(5), pr([]byte{}, 2), nv},
			{6, del(5), pr([]byte{}, 2), nv},
			{7, pr([]byte("blue"), 7), pr([]byte{}, 2), nv},
			{8, pr([]byte("blue"), 7), pr([]byte{}, 2), pr([]byte{0x00, 0xff}, 8)},
			{9, pr([]byte("blue"), 7), del(9), pr([]byte{0x00, 0xff}, 8)},
			{10, pr([]byte("blue"), 7), pr([]byte{0x00}, 10), pr([]byte{0x00, 0xff}, 8)},
		}

		keys := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
		for _, row := range expected {
			br, err := st.GetManyAt(keys, row.v)
			if err != nil {
				t.Fatalf("%s v=%d GetManyAt: %v", label, row.v, err)
			}
			if br.Version != row.v || len(br.Items) != 3 {
				t.Fatalf("%s v=%d bad batch header: %+v", label, row.v, br)
			}
			wants := []wantCell{row.a, row.b, row.c}
			for idx, w := range wants {
				got := br.Items[idx]
				if got.Status != w.status || got.MutationIndex != w.mut || got.TombstoneVersion != w.tomb || !bytes.Equal(got.Value, w.val) {
					t.Fatalf("%s v=%d key=%s: got=%+v want=%+v", label, row.v, keys[idx], got, w)
				}
				if w.status == mvcc.StatusPresent && got.Value == nil {
					t.Fatalf("%s v=%d key=%s present empty value was nil", label, row.v, keys[idx])
				}
			}
		}

		hist, err := st.ExportHistory()
		if err != nil {
			t.Fatal(err)
		}
		if hist.BoundaryVersion != 10 || len(hist.Keys) != 3 || hist.TotalRecords != 8 {
			t.Fatalf("%s final history summary: boundary=%d keys=%d records=%d", label, hist.BoundaryVersion, len(hist.Keys), hist.TotalRecords)
		}
	}

	verifyStoreTable(s, "live")
	_ = s.Close()

	s2, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil || rep.AppliedIndex != 10 || rep.DistinctKeys != 3 || rep.TotalRecords != 8 {
		t.Fatalf("reopen sec33: rep=%+v err=%v", rep, err)
	}
	defer s2.Close()
	verifyStoreTable(s2, "reopen")
}
