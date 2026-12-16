package mvcc_test

import (
	"bytes"
	"math"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/storage/mvcc"
)

func mustPut(t *testing.T, r *mvcc.Root, idx uint64, k, v []byte) *mvcc.Root {
	t.Helper()
	next, err := r.ApplyPut(idx, k, v)
	if err != nil {
		t.Fatalf("ApplyPut(%d, %q): %v", idx, k, err)
	}
	return next
}

func mustDel(t *testing.T, r *mvcc.Root, idx uint64, k []byte) *mvcc.Root {
	t.Helper()
	next, err := r.ApplyDelete(idx, k)
	if err != nil {
		t.Fatalf("ApplyDelete(%d, %q): %v", idx, k, err)
	}
	return next
}

func TestPureWorkedReferenceHistory3_3(t *testing.T) {
	r := mvcc.NewRoot()
	roots := []*mvcc.Root{r}
	// Exact Section 3.3 10-command sequence:
	// 1: Put(a, red)
	// 2: Put(b, "")
	// 3: Put(a, red)
	// 4: Delete(c) [absent]
	// 5: Delete(a)
	// 6: Delete(a) [absent/already deleted]
	// 7: Put(a, blue)
	// 8: Put(c, 0x00ff)
	// 9: Delete(b)
	// 10: Put(b, 0x00)
	steps := []struct {
		put bool
		k   []byte
		v   []byte
	}{
		{true, []byte("a"), []byte("red")},
		{true, []byte("b"), []byte{}},
		{true, []byte("a"), []byte("red")},
		{false, []byte("c"), nil},
		{false, []byte("a"), nil},
		{false, []byte("a"), nil},
		{true, []byte("a"), []byte("blue")},
		{true, []byte("c"), []byte{0x00, 0xff}},
		{false, []byte("b"), nil},
		{true, []byte("b"), []byte{0x00}},
	}
	for i, st := range steps {
		idx := uint64(i + 1)
		if st.put {
			r = mustPut(t, r, idx, st.k, st.v)
		} else {
			r = mustDel(t, r, idx, st.k)
		}
		roots = append(roots, r)
	}

	if r.Version() != 10 || r.DistinctKeyCount() != 3 || r.TotalRecords() != 8 || r.LiveCount() != 3 {
		t.Fatalf("final summary got (ver=%d keys=%d recs=%d live=%d), want (10,3,8,3)",
			r.Version(), r.DistinctKeyCount(), r.TotalRecords(), r.LiveCount())
	}

	type cell struct {
		status mvcc.LookupStatus
		val    []byte
		mutVer uint64
	}
	table := []struct {
		boundary uint64
		a, b, c  cell
	}{
		{0, cell{mvcc.StatusNeverMutated, nil, 0}, cell{mvcc.StatusNeverMutated, nil, 0}, cell{mvcc.StatusNeverMutated, nil, 0}},
		{1, cell{mvcc.StatusPresent, []byte("red"), 1}, cell{mvcc.StatusNeverMutated, nil, 0}, cell{mvcc.StatusNeverMutated, nil, 0}},
		{2, cell{mvcc.StatusPresent, []byte("red"), 1}, cell{mvcc.StatusPresent, []byte{}, 2}, cell{mvcc.StatusNeverMutated, nil, 0}},
		{3, cell{mvcc.StatusPresent, []byte("red"), 3}, cell{mvcc.StatusPresent, []byte{}, 2}, cell{mvcc.StatusNeverMutated, nil, 0}},
		{4, cell{mvcc.StatusPresent, []byte("red"), 3}, cell{mvcc.StatusPresent, []byte{}, 2}, cell{mvcc.StatusNeverMutated, nil, 0}},
		{5, cell{mvcc.StatusDeleted, nil, 5}, cell{mvcc.StatusPresent, []byte{}, 2}, cell{mvcc.StatusNeverMutated, nil, 0}},
		{6, cell{mvcc.StatusDeleted, nil, 5}, cell{mvcc.StatusPresent, []byte{}, 2}, cell{mvcc.StatusNeverMutated, nil, 0}},
		{7, cell{mvcc.StatusPresent, []byte("blue"), 7}, cell{mvcc.StatusPresent, []byte{}, 2}, cell{mvcc.StatusNeverMutated, nil, 0}},
		{8, cell{mvcc.StatusPresent, []byte("blue"), 7}, cell{mvcc.StatusPresent, []byte{}, 2}, cell{mvcc.StatusPresent, []byte{0x00, 0xff}, 8}},
		{9, cell{mvcc.StatusPresent, []byte("blue"), 7}, cell{mvcc.StatusDeleted, nil, 9}, cell{mvcc.StatusPresent, []byte{0x00, 0xff}, 8}},
		{10, cell{mvcc.StatusPresent, []byte("blue"), 7}, cell{mvcc.StatusPresent, []byte{0x00}, 10}, cell{mvcc.StatusPresent, []byte{0x00, 0xff}, 8}},
	}

	keys := [][]byte{[]byte("a"), []byte("b"), []byte("c")}
	for _, row := range table {
		wantRow := []cell{row.a, row.b, row.c}
		for i, k := range keys {
			// Verify both reading historically from final root r AND directly from roots[boundary]
			for _, src := range []*mvcc.Root{r, roots[row.boundary]} {
				got, err := src.LookupAt(row.boundary, k)
				if err != nil {
					t.Fatalf("boundary=%d key=%s: LookupAt err=%v", row.boundary, k, err)
				}
				w := wantRow[i]
				if got.Status != w.status || got.MutationVersion != w.mutVer || !bytes.Equal(got.Value, w.val) {
					t.Fatalf("boundary=%d key=%s: got=%+v want=%+v", row.boundary, k, got, w)
				}
				if w.status == mvcc.StatusPresent && got.Value == nil {
					t.Fatalf("boundary=%d key=%s: present empty value returned nil instead of non-nil []byte{}", row.boundary, k)
				}
			}
		}
	}

	// Future boundary rejected explicitly
	if _, err := r.LookupAt(11, []byte("a")); err == nil {
		t.Fatal("future LookupAt(11) must fail")
	} else if code, _ := model.ErrorCodeOf(err); code != model.ErrVersionNotApplied {
		t.Fatalf("expected ERR_VERSION_NOT_APPLIED, got %v", err)
	}
}

func TestPureBuilderFreezeAndCheckedArithmetic(t *testing.T) {
	b := mvcc.NewBuilder()
	keyBuf := []byte("buf-key")
	valBuf := []byte("first-val")
	if err := b.ApplyPut(1, keyBuf, valBuf); err != nil {
		t.Fatal(err)
	}
	// Reuse & mutate buffers before second write (simulates scanner buffer reuse)
	copy(valBuf, "secondval")
	if err := b.ApplyPut(2, keyBuf, valBuf[:5]); err != nil {
		t.Fatal(err)
	}
	if err := b.ApplyDelete(3, []byte("absent")); err != nil {
		t.Fatal(err)
	}
	if err := b.ApplyDelete(4, keyBuf); err != nil {
		t.Fatal(err)
	}
	// Discontinuous apply on builder fails cleanly
	if err := b.ApplyPut(6, []byte("x"), []byte("y")); err == nil {
		t.Fatal("gap in Builder.ApplyPut must fail")
	}

	frozen, err := b.Freeze()
	if err != nil {
		t.Fatal(err)
	}
	// Mutating or double-freezing frozen builder must fail cleanly and never mutate frozen root
	if err := b.ApplyPut(5, []byte("z"), []byte("1")); err == nil {
		t.Fatal("ApplyPut after Freeze must fail")
	}
	if _, err := b.Freeze(); err == nil {
		t.Fatal("second Freeze must fail")
	}
	if r1, err := frozen.LookupAt(1, []byte("buf-key")); err != nil || string(r1.Value) != "first-val" {
		t.Fatalf("frozen v1 buffer corrupted by reuse: (%+v, %v)", r1, err)
	}
	if r4, err := frozen.LookupAt(4, []byte("buf-key")); err != nil || r4.Status != mvcc.StatusDeleted || r4.MutationVersion != 4 {
		t.Fatalf("frozen v4 unexpected: (%+v, %v)", r4, err)
	}

	// Overflow checks
	if _, err := mvcc.CheckedAddUint64(math.MaxUint64, 1); err == nil {
		t.Fatal("CheckedAddUint64 wrap must fail")
	} else if code, _ := model.ErrorCodeOf(err); code != model.ErrLimitExceeded {
		t.Fatalf("expected ERR_LIMIT_EXCEEDED, got %v", err)
	}
}
