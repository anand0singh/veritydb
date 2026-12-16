package mvcc

import (
	"bytes"
	"math"
	"testing"

	"veritydb/internal/model"
)

func TestBuilderBatchAtomicityLookupAndFreeze(t *testing.T) {
	b := NewBuilder()
	if lr, err := b.LookupLatest([]byte("missing")); err != nil || lr.Status != StatusNeverMutated {
		t.Fatalf("empty builder LookupLatest = (%+v, %v)", lr, err)
	}
	if err := b.ApplyPut(1, []byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := b.ApplyPut(2, []byte("k2"), []byte("")); err != nil {
		t.Fatal(err)
	}
	// Atomic multi-op batch at version 3: update k1, delete absent k3 (no-op), add k4, delete k2
	if err := b.ApplyBatch(3, byteBatch(
		BatchOp{Key: []byte("k1"), Kind: KindPut, Value: []byte("v1b")},
		BatchOp{Key: []byte("k3"), Kind: KindDelete},
		BatchOp{Key: []byte("k4"), Kind: KindPut, Value: []byte("v4")},
		BatchOp{Key: []byte("k2"), Kind: KindDelete},
	)); err != nil {
		t.Fatal(err)
	}
	if b.Version() != 3 || b.liveCount != 2 || b.totalRecords != 5 {
		t.Fatalf("builder summary mismatch: ver=%d live=%d recs=%d", b.Version(), b.liveCount, b.totalRecords)
	}
	if _, exists := b.keys["k3"]; exists {
		t.Fatalf("absent delete created history entry on k3")
	}

	// Failing batch (empty key / duplicate key / nonconsecutive index) must leave builder completely unchanged.
	badBatches := []struct {
		name string
		next uint64
		ops  []BatchOp
	}{
		{"wrong_index", 5, []BatchOp{{Key: []byte("x"), Kind: KindPut, Value: []byte("1")}}},
		{"duplicate_key", 4, []BatchOp{
			{Key: []byte("k1"), Kind: KindPut, Value: []byte("a")},
			{Key: []byte("k1"), Kind: KindDelete},
		}},
		{"empty_second_key", 4, []BatchOp{
			{Key: []byte("k9"), Kind: KindPut, Value: []byte("should_rollback")},
			{Key: []byte{}, Kind: KindPut, Value: []byte("bad")},
		}},
		{"bad_kind", 4, []BatchOp{
			{Key: []byte("k9"), Kind: KindPut, Value: []byte("should_rollback")},
			{Key: []byte("k10"), Kind: RecordKind(99)},
		}},
	}
	for _, tc := range badBatches {
		if err := b.ApplyBatch(tc.next, tc.ops); err == nil {
			t.Fatalf("%s unexpectedly succeeded", tc.name)
		}
		if b.Version() != 3 || b.liveCount != 2 || b.totalRecords != 5 {
			t.Fatalf("%s mutated builder state: ver=%d live=%d recs=%d", tc.name, b.Version(), b.liveCount, b.totalRecords)
		}
		if _, exists := b.keys["k9"]; exists {
			t.Fatalf("%s partially wrote k9 into builder", tc.name)
		}
	}

	// LookupLatest returns owned copy; mutating caller/returned slice does not mutate builder.
	lr1, err := b.LookupLatest([]byte("k1"))
	if err != nil || lr1.Status != StatusPresent || !bytes.Equal(lr1.Value, []byte("v1b")) || lr1.MutationVersion != 3 {
		t.Fatalf("LookupLatest k1 = (%+v, %v)", lr1, err)
	}
	lr1.Value[0] = 'X'
	lr2, _ := b.LookupLatest([]byte("k2"))
	if lr2.Status != StatusDeleted || lr2.Value != nil || lr2.MutationVersion != 3 {
		t.Fatalf("LookupLatest deleted k2 = %+v", lr2)
	}

	root, err := b.Freeze()
	if err != nil {
		t.Fatal(err)
	}
	r1, err := root.LookupAt(3, []byte("k1"))
	if err != nil || !bytes.Equal(r1.Value, []byte("v1b")) {
		t.Fatalf("frozen root k1 mutated: (%+v, %v)", r1, err)
	}
	// Frozen builder rejects both LookupLatest and ApplyBatch cleanly.
	if _, err := b.LookupLatest([]byte("k1")); err == nil {
		t.Fatal("frozen builder allowed LookupLatest")
	}
	if err := b.ApplyBatch(4, nil); err == nil {
		t.Fatal("frozen builder allowed ApplyBatch")
	}

	// MaxUint64 boundary test via whitebox Root and Builder
	maxRoot := &Root{version: math.MaxUint64 - 1}
	maxNext, err := maxRoot.ApplyBatch(math.MaxUint64, []BatchOp{{Key: []byte("m"), Kind: KindPut, Value: []byte("z")}})
	if err != nil || maxNext.Version() != math.MaxUint64 {
		t.Fatalf("MaxUint64-1 -> MaxUint64 failed: (%v, %v)", maxNext, err)
	}
	if _, err := maxNext.ApplyBatch(0, nil); err == nil {
		t.Fatal("MaxUint64 wraparound succeeded on Root")
	} else if code, _ := model.ErrorCodeOf(err); code != model.ErrLimitExceeded {
		t.Fatalf("expected ERR_LIMIT_EXCEEDED on MaxUint64, got %v", err)
	}
}

func byteBatch(ops ...BatchOp) []BatchOp { return ops }
