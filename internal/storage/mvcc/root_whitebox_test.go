package mvcc

import (
	"bytes"
	"math"
	"testing"

	"veritydb/internal/model"
)

func assertMVCCErr(t *testing.T, err error, want model.ErrorCode) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error code %s, got nil", want)
	}
	got, ok := model.ErrorCodeOf(err)
	if !ok || got != want {
		t.Fatalf("expected error code %s, got (%s, %v): %v", want, got, ok, err)
	}
}

// Covers P03-HIST-09: pure transition seam rejects index 0, repeat, backwards, gap, overflow.
func TestMVCCTransitionRejectsDiscontinuity(t *testing.T) {
	r0 := NewRoot()
	r1, err := r0.ApplyPut(1, []byte("k"), []byte("v1"))
	if err != nil {
		t.Fatalf("ApplyPut(1): %v", err)
	}
	r2, err := r1.ApplyPut(2, []byte("k"), []byte("v2"))
	if err != nil {
		t.Fatalf("ApplyPut(2): %v", err)
	}

	// Nil root fails closed cleanly
	if _, err := (*Root)(nil).ApplyPut(1, []byte("k"), []byte("v")); err == nil {
		t.Fatal("nil Root.ApplyPut must fail")
	} else {
		assertMVCCErr(t, err, model.ErrInvariantViolation)
	}

	for _, tc := range []struct {
		name string
		fn   func() (*Root, error)
		code model.ErrorCode
	}{
		{"put_index_0_from_0", func() (*Root, error) { return r0.ApplyPut(0, []byte("k"), []byte("x")) }, model.ErrInvariantViolation},
		{"put_gap_from_0", func() (*Root, error) { return r0.ApplyPut(2, []byte("k"), []byte("x")) }, model.ErrInvariantViolation},
		{"del_index_0_from_0", func() (*Root, error) { return r0.ApplyDelete(0, []byte("k")) }, model.ErrInvariantViolation},
		{"put_repeat_index_2", func() (*Root, error) { return r2.ApplyPut(2, []byte("k"), []byte("x")) }, model.ErrInvariantViolation},
		{"put_backwards_index_1", func() (*Root, error) { return r2.ApplyPut(1, []byte("k"), []byte("x")) }, model.ErrInvariantViolation},
		{"put_gap_index_4", func() (*Root, error) { return r2.ApplyPut(4, []byte("k"), []byte("x")) }, model.ErrInvariantViolation},
		{"del_repeat_index_2", func() (*Root, error) { return r2.ApplyDelete(2, []byte("k")) }, model.ErrInvariantViolation},
		{"del_gap_index_9", func() (*Root, error) { return r2.ApplyDelete(9, []byte("k")) }, model.ErrInvariantViolation},
		{"empty_key_put", func() (*Root, error) { return r2.ApplyPut(3, []byte{}, []byte("x")) }, model.ErrInvalidCommand},
		{"empty_key_del", func() (*Root, error) { return r2.ApplyDelete(3, nil) }, model.ErrInvalidCommand},
		{"duplicate_key_in_batch", func() (*Root, error) {
			return r2.ApplyBatch(3, []BatchOp{
				{Key: []byte("k"), Kind: KindPut, Value: []byte("a")},
				{Key: []byte("k"), Kind: KindDelete},
			})
		}, model.ErrInvalidCommand},
	} {
		t.Run(tc.name, func(t *testing.T) {
			badRoot, err := tc.fn()
			if err == nil || badRoot != nil {
				t.Fatalf("%s: expected error %s and nil root, got (%+v, %v)", tc.name, tc.code, badRoot, err)
			}
			assertMVCCErr(t, err, tc.code)
		})
	}

	// Verify r0, r1, r2 histories remain untouched
	if r2.Version() != 2 || r2.TotalRecords() != 2 {
		t.Fatalf("r2 mutated: version=%d total=%d", r2.Version(), r2.TotalRecords())
	}
	res, err := r2.LookupLatest([]byte("k"))
	if err != nil || res.Status != StatusPresent || string(res.Value) != "v2" || res.MutationVersion != 2 {
		t.Fatalf("r2.LookupLatest(k) = (%+v, %v)", res, err)
	}

	// Whitebox injected MaxUint64 boundary checks (P03-HIST-08 whitebox part)
	maxRoot := &Root{
		version: math.MaxUint64,
		keys: map[string]keyChain{
			"k": {records: []record{
				{version: 5, kind: KindPut, value: []byte("early")},
				{version: math.MaxUint64, kind: KindPut, value: []byte("at-max")},
			}},
		},
		liveCount:    1,
		totalRecords: 2,
	}
	if _, err := maxRoot.NextVersion(); err == nil {
		t.Fatal("NextVersion at MaxUint64 must fail")
	} else {
		assertMVCCErr(t, err, model.ErrLimitExceeded)
	}
	if _, err := maxRoot.ApplyPut(0, []byte("x"), []byte("y")); err == nil {
		t.Fatal("ApplyPut wraparound from MaxUint64 must fail")
	} else {
		assertMVCCErr(t, err, model.ErrLimitExceeded)
	}
	if _, err := maxRoot.ApplyDelete(0, []byte("x")); err == nil {
		t.Fatal("ApplyDelete wraparound from MaxUint64 must fail")
	} else {
		assertMVCCErr(t, err, model.ErrLimitExceeded)
	}
	// Exact lookup at MaxUint64 must find "at-max" without v+1 overflow!
	gotMax, err := maxRoot.LookupAt(math.MaxUint64, []byte("k"))
	if err != nil || gotMax.Status != StatusPresent || string(gotMax.Value) != "at-max" || gotMax.MutationVersion != math.MaxUint64 {
		t.Fatalf("LookupAt(MaxUint64) = (%+v, %v)", gotMax, err)
	}
	gotMid, err := maxRoot.LookupAt(100, []byte("k"))
	if err != nil || gotMid.Status != StatusPresent || string(gotMid.Value) != "early" || gotMid.MutationVersion != 5 {
		t.Fatalf("LookupAt(100 on MaxUint64 root) = (%+v, %v)", gotMid, err)
	}
}

// Covers P03-VIEW-05 & P03-INV-07: spare capacity on history slices & two forked roots from same source.
func TestMVCCIndependentBranchesSpareCapacity(t *testing.T) {
	// Deliberately construct backing slice with len=1, cap=4 and canary bytes at backing[1]
	backing := make([]record, 2, 4)
	backing[0] = record{version: 1, kind: KindPut, value: []byte("base")}
	backing[1] = record{version: 999, kind: KindPut, value: []byte("canary")}
	srcSlice := backing[:1] // len=1, cap=4!

	src := &Root{
		version: 1,
		keys: map[string]keyChain{
			"hot":   {records: srcSlice},
			"const": {records: []record{{version: 1, kind: KindPut, value: []byte("fixed")}}},
		},
		liveCount:    2,
		totalRecords: 2,
	}

	// Branch A: Put("hot", "branch-a") and bind a new key "onlyA"
	branchA1, err := src.ApplyPut(2, []byte("hot"), []byte("branch-a"))
	if err != nil {
		t.Fatal(err)
	}
	branchA2, err := branchA1.ApplyPut(3, []byte("onlyA"), []byte("A"))
	if err != nil {
		t.Fatal(err)
	}

	// Branch B: Delete("hot") and bind "onlyB"
	branchB1, err := src.ApplyDelete(2, []byte("hot"))
	if err != nil {
		t.Fatal(err)
	}
	branchB2, err := branchB1.ApplyPut(3, []byte("onlyB"), []byte("B"))
	if err != nil {
		t.Fatal(err)
	}

	// Canary in srcSlice's spare backing element MUST remain untouched!
	if backing[1].version != 999 || !bytes.Equal(backing[1].value, []byte("canary")) {
		t.Fatalf("COW transition overwrote spare backing array capacity! got %+v", backing[1])
	}

	// Original src untouched
	if sHot, err := src.LookupLatest([]byte("hot")); err != nil || string(sHot.Value) != "base" {
		t.Fatalf("src corrupted: (%+v, %v)", sHot, err)
	}
	if sOnlyA, _ := src.LookupLatest([]byte("onlyA")); sOnlyA.Status != StatusNeverMutated {
		t.Fatalf("src gained branchA key: %+v", sOnlyA)
	}
	if sOnlyB, _ := src.LookupLatest([]byte("onlyB")); sOnlyB.Status != StatusNeverMutated {
		t.Fatalf("src gained branchB key: %+v", sOnlyB)
	}

	// Branch A independent of Branch B
	aHot, _ := branchA2.LookupLatest([]byte("hot"))
	if aHot.Status != StatusPresent || string(aHot.Value) != "branch-a" || aHot.MutationVersion != 2 {
		t.Fatalf("branchA hot = %+v", aHot)
	}
	if aOnlyB, _ := branchA2.LookupLatest([]byte("onlyB")); aOnlyB.Status != StatusNeverMutated {
		t.Fatalf("branchA saw onlyB: %+v", aOnlyB)
	}

	// Branch B independent of Branch A
	bHot, _ := branchB2.LookupLatest([]byte("hot"))
	if bHot.Status != StatusDeleted || bHot.MutationVersion != 2 {
		t.Fatalf("branchB hot = %+v", bHot)
	}
	if bOnlyA, _ := branchB2.LookupLatest([]byte("onlyA")); bOnlyA.Status != StatusNeverMutated {
		t.Fatalf("branchB saw onlyA: %+v", bOnlyA)
	}

	// Branch via absent-delete map-sharing optimization followed by mutating Put must never alias shared map!
	sharedDel, err := src.ApplyDelete(2, []byte("missing"))
	if err != nil {
		t.Fatal(err)
	}
	mutatedAfterShare, err := sharedDel.ApplyPut(3, []byte("newkey"), []byte("newval"))
	if err != nil {
		t.Fatal(err)
	}
	if res, _ := src.LookupLatest([]byte("newkey")); res.Status != StatusNeverMutated {
		t.Fatalf("shared-map branch leaked key to src: %+v", res)
	}
	if res, _ := sharedDel.LookupLatest([]byte("newkey")); res.Status != StatusNeverMutated {
		t.Fatalf("shared-map branch leaked key to sharedDel: %+v", res)
	}
	if res, _ := mutatedAfterShare.LookupLatest([]byte("newkey")); res.Status != StatusPresent || res.MutationVersion != 3 {
		t.Fatalf("mutatedAfterShare missing newkey: %+v", res)
	}
}
