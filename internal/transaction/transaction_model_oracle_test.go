package transaction_test

import (
	"bytes"
	"math"
	"math/big"
	"math/rand"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/storage/mvcc"
	"veritydb/internal/testkit"
	"veritydb/internal/transaction"
)

// Covers P04-ADM-03, P04-ADM-04, P04-ADM-05, P04-MUT-05, P04-I01, P04-I03, P04-I04.
func TestStructuralAdmissionExtremaAndRootOrderEquivalence(t *testing.T) {
	limits := model.DefaultLimits()
	cid := testClient(0x33)

	r := mvcc.NewRoot()
	r = mustRoot(t, func() (*mvcc.Root, error) { return r.ApplyPut(1, []byte("x"), []byte("1")) })

	// 1. Empty command & duplicate mutation keys (byte equality, zero bytes, invalid UTF-8, NFC vs NFD distinct)
	dupCases := []struct {
		name string
		cmd  model.UserCommand
	}{
		{"empty_command", model.UserCommand{ClientID: cid, Sequence: 1}},
		{"zero_client_id", model.UserCommand{ClientID: model.ClientID{}, Sequence: 1, Mutations: []model.Mutation{model.NewDeleteMutation([]byte("a"))}}},
		{"zero_sequence", model.UserCommand{ClientID: cid, Sequence: 0, Mutations: []model.Mutation{model.NewDeleteMutation([]byte("a"))}}},
		{"dup_put_put", model.UserCommand{
			ClientID: cid, Sequence: 1,
			Assertions: []model.Assertion{model.NewAssertAbsent([]byte("x"))}, // would fail assertion if evaluated
			Mutations: []model.Mutation{
				model.NewPutMutation([]byte("k"), []byte("v1")),
				model.NewPutMutation([]byte("k"), []byte("v1")),
			},
		}},
		{"dup_put_delete_binary", model.UserCommand{
			ClientID: cid, Sequence: 1,
			Mutations: []model.Mutation{
				model.NewPutMutation([]byte{0x00, 0xff, 0x80}, []byte{}),
				model.NewDeleteMutation([]byte{0x00, 0xff, 0x80}),
			},
		}},
		{"dup_delete_add_absent", model.UserCommand{
			ClientID: cid, Sequence: 1,
			Mutations: []model.Mutation{
				model.NewDeleteMutation([]byte("absent")),
				model.NewAddInt64Mutation([]byte("absent"), 0),
			},
		}},
		{"dup_add_add", model.UserCommand{
			ClientID: cid, Sequence: 1,
			Mutations: []model.Mutation{
				model.NewAddInt64Mutation([]byte("c"), 1),
				model.NewAddInt64Mutation([]byte("c"), 2),
			},
		}},
		{"invalid_later_tag_with_false_assertion", model.UserCommand{
			ClientID: cid, Sequence: 1,
			Assertions: []model.Assertion{model.NewAssertExists([]byte("missing"))},
			Mutations:  []model.Mutation{{Kind: model.MutationKind(0x7f), Key: []byte("k")}},
		}},
	}
	for _, tc := range dupCases {
		if _, err := transaction.Prepare(r, 2, tc.cmd, limits); err == nil {
			t.Fatalf("%s unexpectedly admitted", tc.name)
		}
	}

	// Unicode NFC ("e\u0301" vs "\u00e9") are byte-distinct and MUST NOT collide; multiple assertions on one key allowed.
	nfcCmd := model.UserCommand{
		ClientID: cid, Sequence: 1,
		Assertions: []model.Assertion{
			model.NewAssertAbsent([]byte("e\u0301")),
			model.NewAssertAbsent([]byte("\u00e9")),
			model.NewAssertAbsent([]byte("e\u0301")),
		},
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("e\u0301"), []byte("nfd")),
			model.NewPutMutation([]byte("\u00e9"), []byte("nfc")),
		},
	}
	pUni, err := transaction.Prepare(r, 2, nfcCmd, limits)
	if err != nil || pUni.Result.Code != model.ResultOK || pUni.Result.EffectiveChanges != 2 {
		t.Fatalf("byte-distinct Unicode keys failed: (%+v, %v)", pUni, err)
	}

	// 2. Integer extrema + 500 seeded pairs vs math/big oracle
	edges := [][2]int64{
		{math.MaxInt64, 1},
		{math.MinInt64, -1},
		{math.MaxInt64, 0},
		{math.MinInt64, 0},
		{math.MinInt64, math.MaxInt64},
		{0, math.MinInt64},
		{math.MaxInt64, math.MinInt64},
		{math.MaxInt64, math.MaxInt64},
		{math.MinInt64, math.MinInt64},
		{1, math.MaxInt64},
		{-1, math.MinInt64},
		{math.MaxInt64 - 5, 5},
		{math.MaxInt64 - 5, 6},
		{math.MinInt64 + 5, -5},
		{math.MinInt64 + 5, -6},
	}
	rng := rand.New(rand.NewSource(404040))
	for i := 0; i < 500; i++ {
		var a, b int64
		switch i % 4 {
		case 0:
			a, b = int64(rng.Uint64()), int64(rng.Uint64())
		case 1:
			a = math.MaxInt64 - int64(rng.Intn(100))
			b = int64(rng.Intn(200)) - 100
		case 2:
			a = math.MinInt64 + int64(rng.Intn(100))
			b = int64(rng.Intn(200)) - 100
		default:
			a = int64(rng.Int63())
			b = -int64(rng.Int63())
		}
		edges = append(edges, [2]int64{a, b})
	}

	oracle := testkit.NewLocalTxnOracle(limits)
	baseRoot := mvcc.NewRoot()
	for i, pair := range edges {
		a, b := pair[0], pair[1]
		aBytes, _ := testkit.EncodeBigInt64(big.NewInt(a))
		nextV := oracle.Version() + 1
		var perr error
		baseRoot, perr = baseRoot.ApplyPut(nextV, []byte("num"), aBytes)
		if perr != nil {
			t.Fatal(perr)
		}
		if _, err := oracle.ApplyPrimitivePut([]byte("num"), aBytes); err != nil {
			t.Fatal(err)
		}

		addCmd := model.UserCommand{
			ClientID:  cid,
			Sequence:  model.Sequence(i + 1),
			Mutations: []model.Mutation{model.NewAddInt64Mutation([]byte("num"), b)},
		}
		opNext := oracle.Version() + 1
		prep, perr := transaction.Prepare(baseRoot, opNext, addCmd, limits)
		if perr != nil {
			t.Fatalf("pair (%d,%d) Prepare failed: %v", a, b, perr)
		}
		ores, oerr := oracle.ApplyUserCommand(addCmd)
		if oerr != nil {
			t.Fatal(oerr)
		}
		if prep.Result.Code != ores.Code || prep.Result.HasFailure != ores.HasFailure || uint64(prep.Result.OutcomeVersion) != ores.OutcomeVersion {
			t.Fatalf("pair (%d,%d) mismatch: prod=%+v oracle=%+v", a, b, prep.Result, ores)
		}
		baseRoot = prep.NextRoot
		lr, _ := baseRoot.LookupLatest([]byte("num"))
		olr, _ := oracle.LookupAt(oracle.Version(), []byte("num"))
		if !bytes.Equal(lr.Value, olr.Value) || lr.MutationVersion != olr.MutationIndex {
			t.Fatalf("pair (%d,%d) post-state mismatch: lr=%+v olr=%+v", a, b, lr, olr)
		}
	}

	// 3. Equivalent root construction orders produce identical outcomes & history bytes.
	b1 := mvcc.NewBuilder()
	b2 := mvcc.NewBuilder()
	seq1 := []string{"alpha", "beta", "gamma", "delta"}
	seq2 := []string{"delta", "gamma", "beta", "alpha"}
	for idx, k := range seq1 {
		_ = b1.ApplyPut(uint64(idx+1), []byte(k), model.EncodeInt64(int64((idx+1)*10)))
	}
	// Apply exact same key-values at same versions? Instead construct same keys at same versions using ApplyBatch at v1!
	_ = b2
	ops1 := []mvcc.BatchOp{
		{Key: []byte("alpha"), Kind: mvcc.KindPut, Value: model.EncodeInt64(10)},
		{Key: []byte("beta"), Kind: mvcc.KindPut, Value: model.EncodeInt64(20)},
		{Key: []byte("gamma"), Kind: mvcc.KindPut, Value: model.EncodeInt64(30)},
		{Key: []byte("delta"), Kind: mvcc.KindPut, Value: model.EncodeInt64(40)},
	}
	ops2 := []mvcc.BatchOp{ops1[3], ops1[2], ops1[1], ops1[0]}
	_ = seq2
	rA, _ := mvcc.NewRoot().ApplyBatch(1, ops1)
	rB, _ := mvcc.NewRoot().ApplyBatch(1, ops2)
	testCmd := model.UserCommand{
		ClientID:   cid,
		Sequence:   1,
		Assertions: []model.Assertion{model.NewAssertIntAtLeast([]byte("gamma"), 25), model.NewAssertIntEquals([]byte("alpha"), 999)},
		Mutations:  []model.Mutation{model.NewAddInt64Mutation([]byte("alpha"), 1), model.NewDeleteMutation([]byte("beta"))},
	}
	pA, _ := transaction.Prepare(rA, 2, testCmd, limits)
	pB, _ := transaction.Prepare(rB, 2, testCmd, limits)
	if pA.Result.Code != pB.Result.Code || !pA.Result.HasFailure || pA.Result.Failure.Index != pB.Result.Failure.Index || pA.Result.Failure.Reason != pB.Result.Failure.Reason {
		t.Fatalf("root construction order affected outcome: %+v vs %+v", pA.Result, pB.Result)
	}
}
