package transaction_test

import (
	"bytes"
	"math"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/storage/mvcc"
	"veritydb/internal/transaction"
)

func testClient(b byte) model.ClientID {
	var id model.ClientID
	id[0] = b
	id[15] = 0x01
	return id
}

func mustRoot(t *testing.T, fn func() (*mvcc.Root, error)) *mvcc.Root {
	t.Helper()
	r, err := fn()
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// Covers P04-SEM-01, P04-SEM-02, P04-SEM-03, P04-SEM-04, P04-ADM-02, P04-MUT-02, P04-MUT-03.
func TestPureAssertionsAndMutationSemantics(t *testing.T) {
	limits := model.DefaultLimits()
	cid := testClient(0x11)

	r := mvcc.NewRoot()
	r = mustRoot(t, func() (*mvcc.Root, error) { return r.ApplyPut(1, []byte("empty"), []byte{}) })
	r = mustRoot(t, func() (*mvcc.Root, error) { return r.ApplyPut(2, []byte("val"), []byte{0x00, 0xff, ' ', 0x80}) })
	r = mustRoot(t, func() (*mvcc.Root, error) { return r.ApplyPut(3, []byte("zero"), model.EncodeInt64(0)) })
	r = mustRoot(t, func() (*mvcc.Root, error) { return r.ApplyPut(4, []byte("neg1"), model.EncodeInt64(-1)) })
	r = mustRoot(t, func() (*mvcc.Root, error) { return r.ApplyPut(5, []byte("tomb"), []byte("old")) })
	r = mustRoot(t, func() (*mvcc.Root, error) { return r.ApplyDelete(6, []byte("tomb")) })
	r = mustRoot(t, func() (*mvcc.Root, error) { return r.ApplyPut(7, []byte("badwidth7"), []byte("1234567")) })
	r = mustRoot(t, func() (*mvcc.Root, error) { return r.ApplyPut(8, []byte("badwidth9"), []byte("123456789")) })
	r = mustRoot(t, func() (*mvcc.Root, error) { return r.ApplyPut(9, []byte("min"), model.EncodeInt64(math.MinInt64)) })
	r = mustRoot(t, func() (*mvcc.Root, error) { return r.ApplyPut(10, []byte("max"), model.EncodeInt64(math.MaxInt64)) })

	// 1. EXISTS/ABSENT truth table across never-mutated, empty, opaque, zero, tombstoned
	assertOnlyOK := model.UserCommand{
		ClientID: cid,
		Sequence: 1,
		Assertions: []model.Assertion{
			model.NewAssertAbsent([]byte("never")),
			model.NewAssertAbsent([]byte("tomb")),
			model.NewAssertExists([]byte("empty")),
			model.NewAssertValueEquals([]byte("empty"), []byte{}),
			model.NewAssertExists([]byte("zero")),
			model.NewAssertIntEquals([]byte("zero"), 0),
			model.NewAssertValueEquals([]byte("val"), []byte{0x00, 0xff, ' ', 0x80}),
			model.NewAssertVersionEquals([]byte("val"), 2),
			model.NewAssertIntAtLeast([]byte("neg1"), -2),
			model.NewAssertIntAtLeast([]byte("min"), math.MinInt64),
			model.NewAssertIntEquals([]byte("max"), math.MaxInt64),
		},
	}
	prep, err := transaction.Prepare(r, 11, assertOnlyOK, limits)
	if err != nil {
		t.Fatalf("assertion-only command failed: %v", err)
	}
	if prep.Result.Code != model.ResultOK || prep.Result.OutcomeVersion != 11 || prep.Result.HasFailure || prep.Result.Failure != nil || prep.Result.EffectiveChanges != 0 {
		t.Fatalf("unexpected assertion-only result: %+v", prep.Result)
	}
	if prep.NextRoot.Version() != 11 || prep.NextRoot.TotalRecords() != r.TotalRecords() {
		t.Fatalf("assertion-only boundary/records mismatch: next=%d recs=%d", prep.NextRoot.Version(), prep.NextRoot.TotalRecords())
	}

	// 2. Integer signed ordering: -1 < 0 must fail IntAtLeast(-1, 0), and missing/bad-width yield ASSERTION_FAILED (never INVALID_INTEGER)
	negCases := []struct {
		name   string
		a      model.Assertion
		reason transaction.FailureReason
	}{
		{"exists_never", model.NewAssertExists([]byte("never")), transaction.ReasonKeyMissing},
		{"exists_tomb", model.NewAssertExists([]byte("tomb")), transaction.ReasonKeyMissing},
		{"absent_empty", model.NewAssertAbsent([]byte("empty")), transaction.ReasonKeyPresent},
		{"val_eq_never_empty", model.NewAssertValueEquals([]byte("never"), []byte{}), transaction.ReasonKeyMissing},
		{"val_eq_tomb", model.NewAssertValueEquals([]byte("tomb"), []byte("old")), transaction.ReasonKeyMissing},
		{"ver_eq_tomb_uses_deletion_ver", model.NewAssertVersionEquals([]byte("tomb"), 6), transaction.ReasonKeyMissing},
		{"ver_eq_zero", model.NewAssertVersionEquals([]byte("val"), 0), transaction.ReasonVersionMismatch},
		{"ver_eq_future", model.NewAssertVersionEquals([]byte("val"), 99), transaction.ReasonVersionMismatch},
		{"int_at_least_neg1_vs_0", model.NewAssertIntAtLeast([]byte("neg1"), 0), transaction.ReasonIntComparisonFalse},
		{"int_at_least_empty", model.NewAssertIntAtLeast([]byte("empty"), 0), transaction.ReasonInvalidIntegerWidth},
		{"int_at_least_7B", model.NewAssertIntAtLeast([]byte("badwidth7"), 0), transaction.ReasonInvalidIntegerWidth},
		{"int_eq_9B", model.NewAssertIntEquals([]byte("badwidth9"), 0), transaction.ReasonInvalidIntegerWidth},
		{"int_eq_missing", model.NewAssertIntEquals([]byte("never"), 0), transaction.ReasonKeyMissing},
	}
	for idx, tc := range negCases {
		p, perr := transaction.Prepare(r, 11, model.UserCommand{
			ClientID:   cid,
			Sequence:   model.Sequence(idx + 2),
			Assertions: []model.Assertion{tc.a},
		}, limits)
		if perr != nil {
			t.Fatalf("%s unexpected internal err: %v", tc.name, perr)
		}
		if p.Result.Code != model.ResultAssertionFailed || !p.Result.HasFailure || p.Result.Failure == nil {
			t.Fatalf("%s expected ASSERTION_FAILED with Failure, got %+v", tc.name, p.Result)
		}
		if p.Result.Failure.Section != transaction.SectionAssertion || p.Result.Failure.Index != 0 || p.Result.Failure.Reason != tc.reason {
			t.Fatalf("%s failure detail = %+v, want ASSERTION[0] %s", tc.name, p.Result.Failure, tc.reason)
		}
		if p.NextRoot.TotalRecords() != r.TotalRecords() || p.NextRoot.Version() != 11 {
			t.Fatalf("%s mutated history counts or wrong boundary", tc.name)
		}
	}
}

// Covers P04-SEM-05, P04-SEM-06, P04-SEM-08, P04-MUT-04, P04-MUT-05, P04-MUT-06, P04-ADM-06.
func TestPrecedenceAtomicityOverflowAndNoAliasing(t *testing.T) {
	limits := model.DefaultLimits()
	cid := testClient(0x22)

	r := mvcc.NewRoot()
	r = mustRoot(t, func() (*mvcc.Root, error) { return r.ApplyPut(1, []byte("A"), model.EncodeInt64(100)) })
	r = mustRoot(t, func() (*mvcc.Root, error) { return r.ApplyPut(2, []byte("B"), model.EncodeInt64(math.MaxInt64)) })
	r = mustRoot(t, func() (*mvcc.Root, error) { return r.ApplyPut(3, []byte("str"), []byte("123")) })
	r = mustRoot(t, func() (*mvcc.Root, error) { return r.ApplyPut(4, []byte("del"), []byte("x")) })

	// 1. Failing assertion beats overflowing mutation and picks lowest failing assertion index.
	cmd := model.UserCommand{
		ClientID: cid,
		Sequence: 1,
		Assertions: []model.Assertion{
			model.NewAssertExists([]byte("A")),
			model.NewAssertIntAtLeast([]byte("A"), 200), // fails at index 1
			model.NewAssertAbsent([]byte("B")),          // also fails at index 2
		},
		Mutations: []model.Mutation{
			model.NewAddInt64Mutation([]byte("B"), 1), // would overflow if assertions passed
		},
	}
	p, err := transaction.Prepare(r, 5, cmd, limits)
	if err != nil {
		t.Fatal(err)
	}
	if p.Result.Code != model.ResultAssertionFailed || !p.Result.HasFailure || p.Result.Failure.Index != 1 || p.Result.Failure.Section != transaction.SectionAssertion {
		t.Fatalf("unexpected priority result: %+v", p.Result)
	}

	// 2. Assertions observe preceding state S(4) only: putting key then asserting same key exists must fail!
	selfSeeCmd := model.UserCommand{
		ClientID:   cid,
		Sequence:   2,
		Assertions: []model.Assertion{model.NewAssertExists([]byte("newkey"))},
		Mutations:  []model.Mutation{model.NewPutMutation([]byte("newkey"), []byte("val"))},
	}
	pSelf, err := transaction.Prepare(r, 5, selfSeeCmd, limits)
	if err != nil {
		t.Fatal(err)
	}
	if pSelf.Result.Code != model.ResultAssertionFailed || pSelf.Result.Failure.Index != 0 {
		t.Fatalf("expected assertion to fail before own mutation: %+v", pSelf.Result)
	}

	// 3. Debit succeeds (A: 100 -> 99), delete succeeds (del tombstone), put succeeds, then B overflows at index 3 -> ALL discarded!
	overflowCmd := model.UserCommand{
		ClientID: cid,
		Sequence: 3,
		Mutations: []model.Mutation{
			model.NewAddInt64Mutation([]byte("A"), -1),
			model.NewDeleteMutation([]byte("del")),
			model.NewPutMutation([]byte("new"), []byte("yes")),
			model.NewAddInt64Mutation([]byte("B"), 1),
		},
	}
	pOv, err := transaction.Prepare(r, 5, overflowCmd, limits)
	if err != nil {
		t.Fatal(err)
	}
	if pOv.Result.Code != model.ResultIntegerOverflow || !pOv.Result.HasFailure || pOv.Result.Failure.Section != transaction.SectionMutation || pOv.Result.Failure.Index != 3 {
		t.Fatalf("expected INTEGER_OVERFLOW at mutation index 3, got %+v", pOv.Result)
	}
	if lrA, _ := pOv.NextRoot.LookupLatest([]byte("A")); !bytes.Equal(lrA.Value, model.EncodeInt64(100)) || lrA.MutationVersion != 1 {
		t.Fatalf("partial debit leaked on overflow: %+v", lrA)
	}
	if lrNew, _ := pOv.NextRoot.LookupLatest([]byte("new")); lrNew.Status != mvcc.StatusNeverMutated {
		t.Fatalf("partial put leaked on overflow: %+v", lrNew)
	}
	if lrDel, _ := pOv.NextRoot.LookupLatest([]byte("del")); lrDel.Status != mvcc.StatusPresent {
		t.Fatalf("partial delete leaked on overflow: %+v", lrDel)
	}

	// 4. First failing mutation index wins (str INVALID_INTEGER at 1 before missing at 2).
	pInv, err := transaction.Prepare(r, 5, model.UserCommand{
		ClientID: cid,
		Sequence: 4,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("A"), model.EncodeInt64(50)),
			model.NewAddInt64Mutation([]byte("str"), 1),
			model.NewAddInt64Mutation([]byte("missing"), 1),
		},
	}, limits)
	if err != nil {
		t.Fatal(err)
	}
	if pInv.Result.Code != model.ResultInvalidInteger || pInv.Result.Failure.Index != 1 {
		t.Fatalf("expected INVALID_INTEGER at 1, got %+v", pInv.Result)
	}

	// 5. Same-value PUT, zero ADD_INT64, absent DELETE, and caller buffer mutation check.
	mutKey := []byte("A")
	mutVal := []byte("v5")
	sameZeroCmd := model.UserCommand{
		ClientID: cid,
		Sequence: 5,
		Mutations: []model.Mutation{
			model.NewAddInt64Mutation(mutKey, 0),
			model.NewPutMutation([]byte("del"), []byte("x")), // same bytes as v4
			model.NewDeleteMutation([]byte("never")),
			model.NewPutMutation([]byte("fresh"), mutVal),
		},
	}
	pSame, err := transaction.Prepare(r, 5, sameZeroCmd, limits)
	if err != nil {
		t.Fatal(err)
	}
	mutKey[0] = 'Z'
	mutVal[0] = 'Z'
	if pSame.Result.Code != model.ResultOK || pSame.Result.EffectiveChanges != 3 {
		t.Fatalf("expected OK with 3 effective changes (absent delete excluded), got %+v", pSame.Result)
	}
	if lrA, _ := pSame.NextRoot.LookupLatest([]byte("A")); lrA.MutationVersion != 5 || !bytes.Equal(lrA.Value, model.EncodeInt64(100)) {
		t.Fatalf("add of 0 did not create v5 record: %+v", lrA)
	}
	if lrDel, _ := pSame.NextRoot.LookupLatest([]byte("del")); lrDel.MutationVersion != 5 {
		t.Fatalf("same-value put did not advance mutation version: %+v", lrDel)
	}
	if lrF, _ := pSame.NextRoot.LookupLatest([]byte("fresh")); !bytes.Equal(lrF.Value, []byte("v5")) {
		t.Fatalf("caller slice mutation aliased Prepared root: %q", lrF.Value)
	}
	// Builder replay produces identical result and history.
	b := mvcc.NewBuilder()
	_ = b.ApplyPut(1, []byte("A"), model.EncodeInt64(100))
	_ = b.ApplyPut(2, []byte("B"), model.EncodeInt64(math.MaxInt64))
	_ = b.ApplyPut(3, []byte("str"), []byte("123"))
	_ = b.ApplyPut(4, []byte("del"), []byte("x"))
	bRes, err := transaction.ApplyToBuilder(b, 5, sameZeroCmd, limits)
	if err != nil || bRes.Code != pSame.Result.Code || bRes.EffectiveChanges != pSame.Result.EffectiveChanges {
		t.Fatalf("ApplyToBuilder mismatch: (%+v, %v)", bRes, err)
	}
	bRoot, err := b.Freeze()
	if err != nil {
		t.Fatal(err)
	}
	hLive, tLive, err1 := pSame.NextRoot.HistoryAt(5)
	hReplay, tReplay, err2 := bRoot.HistoryAt(5)
	if err1 != nil || err2 != nil || tLive != tReplay || len(hLive) != len(hReplay) {
		t.Fatalf("live vs builder history mismatch: (%d,%v) vs (%d,%v)", len(hLive), err1, len(hReplay), err2)
	}
	for i := range hLive {
		if !bytes.Equal(hLive[i].Key, hReplay[i].Key) || len(hLive[i].Records) != len(hReplay[i].Records) {
			t.Fatalf("key history mismatch at %d", i)
		}
		for j := range hLive[i].Records {
			if hLive[i].Records[j].Version != hReplay[i].Records[j].Version ||
				hLive[i].Records[j].Kind != hReplay[i].Records[j].Kind ||
				!bytes.Equal(hLive[i].Records[j].Value, hReplay[i].Records[j].Value) {
				t.Fatalf("record mismatch at (%d,%d)", i, j)
			}
		}
	}
}
