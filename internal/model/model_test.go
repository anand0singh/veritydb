package model_test

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"veritydb/internal/model"
)

func mustClientID(t *testing.T, s string) model.ClientID {
	t.Helper()
	id, err := model.ParseClientID(s)
	if err != nil {
		t.Fatalf("ParseClientID(%q) failed: %v", s, err)
	}
	return id
}

func assertErrorCode(t *testing.T, err error, wantCode model.ErrorCode) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error code %s, got nil", wantCode)
	}
	gotCode, ok := model.ErrorCodeOf(err)
	if !ok {
		t.Fatalf("expected *model.CodedError(%s), got %T: %v", wantCode, err, err)
	}
	if gotCode != wantCode {
		t.Fatalf("expected error code %s, got %s (%v)", wantCode, gotCode, err)
	}
}

func TestErrorClassificationAndWrapping(t *testing.T) {
	base := model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "key", "empty key")
	wrapped := fmt.Errorf("admission layer: %w", base)
	doubleWrapped := model.WrapError(model.ErrInvalidConfig, model.CategoryConfig, "config", "bad member", wrapped)

	if !errors.Is(wrapped, model.SentinelError(model.ErrInvalidCommand)) {
		t.Fatalf("errors.Is failed across fmt.Errorf %%w wrapping")
	}
	if !errors.Is(doubleWrapped, model.SentinelError(model.ErrInvalidConfig)) {
		t.Fatalf("outer CodedError did not match outer sentinel")
	}
	if !errors.Is(doubleWrapped, model.SentinelError(model.ErrInvalidCommand)) {
		t.Fatalf("Unwrap did not preserve inner CodedError for errors.Is")
	}

	var ce *model.CodedError
	if !errors.As(wrapped, &ce) || ce.Category != model.CategoryValidation || ce.Field != "key" {
		t.Fatalf("errors.As extracted unexpected CodedError: %+v", ce)
	}

	cat, ok := model.ErrorCategoryOf(wrapped)
	if !ok || cat != model.CategoryValidation {
		t.Fatalf("ErrorCategoryOf = (%q, %v), want (%q, true)", cat, ok, model.CategoryValidation)
	}
	if code, ok := model.ErrorCodeOf(errors.New("plain")); ok || code != "" {
		t.Fatalf("plain error unexpectedly yielded coded error %q", code)
	}
	if errors.Is(wrapped, model.SentinelError(model.ErrNotImplemented)) {
		t.Fatalf("ErrInvalidCommand falsely matched ErrNotImplemented")
	}
}

func TestOpaqueKeysAndValues(t *testing.T) {
	limits := model.DefaultLimits()
	cid := mustClientID(t, "00112233445566778899aabbccddeeff")

	// Keys with spaces, NUL, high bytes, and distinct UTF-8 sequences (NFC vs NFD)
	nfc := []byte("caf\xc3\xa9")
	nfd := []byte("cafe\xcc\x81")
	keys := [][]byte{
		[]byte(" leading and trailing "),
		[]byte{0x00, 0x01, 0xff, 0xfe, 0x00},
		nfc,
		nfd,
		bytes.Repeat([]byte{0xab}, limits.MaxKeyBytes),
	}

	for i, k := range keys {
		cmd := model.UserCommand{
			ClientID:  cid,
			Sequence:  model.Sequence(i + 1),
			Mutations: []model.Mutation{model.NewPutMutation(k, []byte{})}, // 0-byte empty value is valid
		}
		enc, err := model.EncodeUserCommand(cmd, limits)
		if err != nil {
			t.Fatalf("case %d: EncodeUserCommand failed: %v", i, err)
		}
		dec, err := model.DecodeUserCommand(enc, limits)
		if err != nil {
			t.Fatalf("case %d: DecodeUserCommand failed: %v", i, err)
		}
		if !bytes.Equal(dec.Mutations[0].Key, k) {
			t.Fatalf("case %d: key mutated: got %x, want %x", i, dec.Mutations[0].Key, k)
		}
		if dec.Mutations[0].Value == nil || len(dec.Mutations[0].Value) != 0 {
			t.Fatalf("case %d: empty value not preserved as non-nil empty slice: %#v", i, dec.Mutations[0].Value)
		}
	}

	// Zero-length key must fail
	_, err := model.ValidateUserCommand(model.UserCommand{
		ClientID:  cid,
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte{}, []byte("v"))},
	}, limits)
	assertErrorCode(t, err, model.ErrInvalidCommand)

	// Key exceeding MaxKeyBytes must fail
	_, err = model.ValidateUserCommand(model.UserCommand{
		ClientID:  cid,
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation(bytes.Repeat([]byte{'a'}, limits.MaxKeyBytes+1), []byte("v"))},
	}, limits)
	assertErrorCode(t, err, model.ErrLimitExceeded)
}

func TestInt64CanonicalEncoding(t *testing.T) {
	cases := []struct {
		val     int64
		wantHex string
	}{
		{0, "0000000000000000"},
		{1, "0000000000000001"},
		{-1, "ffffffffffffffff"},
		{125, "000000000000007d"},
		{-125, "ffffffffffffff83"},
		{math.MaxInt64, "7fffffffffffffff"},
		{math.MinInt64, "8000000000000000"},
	}

	for _, tc := range cases {
		enc := model.EncodeInt64(tc.val)
		if got := hex.EncodeToString(enc); got != tc.wantHex {
			t.Fatalf("EncodeInt64(%d) = %s, want %s", tc.val, got, tc.wantHex)
		}
		dec, err := model.DecodeInt64(enc)
		if err != nil || dec != tc.val {
			t.Fatalf("DecodeInt64(%s) = (%d, %v), want (%d, nil)", tc.wantHex, dec, err, tc.val)
		}
	}

	for _, badLen := range [][]byte{{}, make([]byte, 7), make([]byte, 9)} {
		_, err := model.DecodeInt64(badLen)
		assertErrorCode(t, err, model.ErrInvalidCommand)
	}
}

func TestCheckedAddInt64AgainstBigInt(t *testing.T) {
	vals := []int64{
		math.MinInt64, math.MinInt64 + 1, -1000000, -2, -1, 0, 1, 2, 1000000, math.MaxInt64 - 1, math.MaxInt64,
	}
	minBig := big.NewInt(math.MinInt64)
	maxBig := big.NewInt(math.MaxInt64)

	for _, a := range vals {
		for _, b := range vals {
			sumBig := new(big.Int).Add(big.NewInt(a), big.NewInt(b))
			wantOverflow := sumBig.Cmp(minBig) < 0 || sumBig.Cmp(maxBig) > 0

			got, err := model.CheckedAddInt64(a, b)
			if wantOverflow {
				assertErrorCode(t, err, model.ErrInvalidCommand)
				if got != 0 {
					t.Fatalf("overflow (%d + %d) returned non-zero %d", a, b, got)
				}
			} else {
				if err != nil {
					t.Fatalf("CheckedAddInt64(%d, %d) unexpected error: %v", a, b, err)
				}
				if got != sumBig.Int64() {
					t.Fatalf("CheckedAddInt64(%d, %d) = %d, want %d", a, b, got, sumBig.Int64())
				}
			}
		}
	}
}

func TestClientIDAndSequence(t *testing.T) {
	validHex := "0123456789abcdef0123456789abcdef"
	id := mustClientID(t, validHex)
	if id.String() != validHex {
		t.Fatalf("ClientID.String() = %s, want %s", id.String(), validHex)
	}

	invalidIDs := []string{
		"",
		"00000000000000000000000000000000",     // all-zero reserved
		"0123456789ABCDEF0123456789ABCDEF",     // uppercase rejected
		"01234567-89ab-cdef-0123-456789abcdef", // hyphens rejected
		"0123456789abcdef0123456789abcde",      // short
		"0123456789abcdef0123456789abcdeff",    // long
		" 123456789abcdef0123456789abcdef",     // whitespace
		"zzzzzzzzzzzzzzzzzzzzzzzzzzzzzzzz",     // non-hex
	}
	for _, raw := range invalidIDs {
		_, err := model.ParseClientID(raw)
		assertErrorCode(t, err, model.ErrInvalidCommand)
	}

	genID, err := model.NewRandomClientID()
	if err != nil {
		t.Fatalf("NewRandomClientID failed: %v", err)
	}
	if genID.IsZero() {
		t.Fatalf("NewRandomClientID returned all-zero ID")
	}
	if _, err := model.ParseClientID(genID.String()); err != nil {
		t.Fatalf("generated ClientID failed canonical roundtrip parse: %v", err)
	}

	// Sequence tests
	assertErrorCode(t, model.Sequence(0).Validate(), model.ErrInvalidCommand)
	if _, err := model.Sequence(0).CheckedNext(); err == nil {
		t.Fatalf("Sequence(0).CheckedNext() must fail")
	}
	next, err := model.Sequence(1).CheckedNext()
	if err != nil || next != 2 {
		t.Fatalf("Sequence(1).CheckedNext() = (%d, %v), want (2, nil)", next, err)
	}
	_, err = model.Sequence(math.MaxUint64).CheckedNext()
	assertErrorCode(t, err, model.ErrLimitExceeded)

	// ClusterID canonical UUID parsing
	validCluster := "11111111-1111-4111-8111-111111111111"
	cid2, err := model.ParseClusterID(validCluster)
	if err != nil || cid2.String() != validCluster || cid2.IsZero() {
		t.Fatalf("ParseClusterID(%q) = (%v, %v)", validCluster, cid2, err)
	}
	for _, bad := range []string{
		"",
		"00000000-0000-0000-0000-000000000000",
		"11111111-1111-4111-8111-11111111111Z",
		"11111111-1111-4111-8111-11111111111A",
		"11111111111141118111111111111111xxxx",
	} {
		_, err := model.ParseClusterID(bad)
		assertErrorCode(t, err, model.ErrInvalidConfig)
	}
}

func TestVersionLogIndexAndTerm(t *testing.T) {
	v0 := model.Version(0)
	v1, err := v0.CheckedNext()
	if err != nil || v1 != 1 {
		t.Fatalf("Version(0).CheckedNext() = (%d, %v), want (1, nil)", v1, err)
	}
	_, err = model.Version(math.MaxUint64).CheckedNext()
	assertErrorCode(t, err, model.ErrLimitExceeded)

	absent := model.NoVersion()
	presentZero := model.SomeVersion(0)
	if absent.Valid || !presentZero.Valid || presentZero.Value != 0 {
		t.Fatalf("OptionalVersion failed to distinguish absent from Version(0): absent=%+v presentZero=%+v", absent, presentZero)
	}

	if idx, err := model.LogIndex(0).CheckedNext(); err != nil || idx != 1 {
		t.Fatalf("LogIndex(0).CheckedNext() = (%d, %v)", idx, err)
	}
	_, err = model.LogIndex(math.MaxUint64).CheckedNext()
	assertErrorCode(t, err, model.ErrLimitExceeded)

	if term, err := model.Term(0).CheckedNext(); err != nil || term != 1 {
		t.Fatalf("Term(0).CheckedNext() = (%d, %v)", term, err)
	}
	_, err = model.Term(math.MaxUint64).CheckedNext()
	assertErrorCode(t, err, model.ErrLimitExceeded)
}

func TestValidTransactionShapes(t *testing.T) {
	limits := model.DefaultLimits()
	cid := mustClientID(t, "11111111111111111111111111111111")

	shapes := []struct {
		name string
		cmd  model.UserCommand
	}{
		{
			name: "put_only",
			cmd: model.UserCommand{
				ClientID:  cid,
				Sequence:  1,
				Mutations: []model.Mutation{model.NewPutMutation([]byte("k1"), []byte("v1"))},
			},
		},
		{
			name: "put_nil_normalizes_empty",
			cmd: model.UserCommand{
				ClientID:  cid,
				Sequence:  2,
				Mutations: []model.Mutation{{Kind: model.MutPut, Key: []byte("k1"), Value: nil}},
			},
		},
		{
			name: "delete_only",
			cmd: model.UserCommand{
				ClientID:  cid,
				Sequence:  3,
				Mutations: []model.Mutation{model.NewDeleteMutation([]byte("k1"))},
			},
		},
		{
			name: "add_only",
			cmd: model.UserCommand{
				ClientID:  cid,
				Sequence:  4,
				Mutations: []model.Mutation{model.NewAddInt64Mutation([]byte("acct"), -50)},
			},
		},
		{
			name: "assertion_only",
			cmd: model.UserCommand{
				ClientID:   cid,
				Sequence:   5,
				Assertions: []model.Assertion{model.NewAssertExists([]byte("k1"))},
			},
		},
		{
			name: "multi_mutation_with_multiple_same_key_assertions",
			cmd: model.UserCommand{
				ClientID: cid,
				Sequence: 6,
				Assertions: []model.Assertion{
					model.NewAssertExists([]byte("a")),
					model.NewAssertIntAtLeast([]byte("a"), 10),
					model.NewAssertVersionEquals([]byte("a"), 42),
				},
				Mutations: []model.Mutation{
					model.NewAddInt64Mutation([]byte("a"), -10),
					model.NewAddInt64Mutation([]byte("b"), 10),
					model.NewDeleteMutation([]byte("c")),
				},
			},
		},
	}

	for _, tc := range shapes {
		t.Run(tc.name, func(t *testing.T) {
			norm, err := model.ValidateUserCommand(tc.cmd, limits)
			if err != nil {
				t.Fatalf("ValidateUserCommand failed: %v", err)
			}
			enc, err := model.EncodeUserCommand(tc.cmd, limits)
			if err != nil {
				t.Fatalf("EncodeUserCommand failed: %v", err)
			}
			dec, err := model.DecodeUserCommand(enc, limits)
			if err != nil {
				t.Fatalf("DecodeUserCommand failed: %v", err)
			}
			if !norm.Equal(dec) {
				t.Fatalf("decoded command differs from validated command")
			}
		})
	}

	// Entirely empty user transaction must fail
	_, err := model.ValidateUserCommand(model.UserCommand{ClientID: cid, Sequence: 1}, limits)
	assertErrorCode(t, err, model.ErrInvalidCommand)
}

func TestAssertionsAndActiveFields(t *testing.T) {
	limits := model.DefaultLimits()
	cid := mustClientID(t, "22222222222222222222222222222222")
	ver := model.Version(9)
	iv := int64(-42)

	validAssertions := []model.Assertion{
		model.NewAssertExists([]byte("k1")),
		model.NewAssertAbsent([]byte("k2")),
		model.NewAssertValueEquals([]byte("k3"), []byte("val")),
		model.NewAssertValueEquals([]byte("k3"), []byte{}),
		model.NewAssertVersionEquals([]byte("k4"), ver),
		model.NewAssertIntAtLeast([]byte("k5"), iv),
		model.NewAssertIntEquals([]byte("k6"), iv),
	}
	cmd := model.UserCommand{ClientID: cid, Sequence: 1, Assertions: validAssertions}
	enc, err := model.EncodeUserCommand(cmd, limits)
	if err != nil {
		t.Fatalf("EncodeUserCommand failed: %v", err)
	}
	dec, err := model.DecodeUserCommand(enc, limits)
	if err != nil {
		t.Fatalf("DecodeUserCommand failed: %v", err)
	}
	if !cmd.Equal(dec) {
		t.Fatalf("assertions round-trip mismatch")
	}

	// Extra inactive fields or missing required fields must fail validation
	invalidAssertions := []struct {
		name string
		a    model.Assertion
	}{
		{"exists_with_empty_slice_val", model.Assertion{Kind: model.AssertExists, Key: []byte("k"), Value: []byte{}}},
		{"exists_with_version", model.Assertion{Kind: model.AssertExists, Key: []byte("k"), ExpectedVersion: &ver}},
		{"absent_with_int", model.Assertion{Kind: model.AssertAbsent, Key: []byte("k"), IntValue: &iv}},
		{"val_eq_with_version", model.Assertion{Kind: model.AssertValueEquals, Key: []byte("k"), Value: []byte("x"), ExpectedVersion: &ver}},
		{"ver_eq_missing_version", model.Assertion{Kind: model.AssertVersionEquals, Key: []byte("k")}},
		{"ver_eq_with_int", model.Assertion{Kind: model.AssertVersionEquals, Key: []byte("k"), ExpectedVersion: &ver, IntValue: &iv}},
		{"int_at_least_missing_int", model.Assertion{Kind: model.AssertIntAtLeast, Key: []byte("k")}},
		{"int_eq_with_value", model.Assertion{Kind: model.AssertIntEquals, Key: []byte("k"), IntValue: &iv, Value: []byte("x")}},
		{"unknown_assertion_kind", model.Assertion{Kind: model.AssertionKind(0x7f), Key: []byte("k")}},
	}
	for _, tc := range invalidAssertions {
		t.Run(tc.name, func(t *testing.T) {
			_, err := model.ValidateUserCommand(model.UserCommand{
				ClientID:   cid,
				Sequence:   1,
				Assertions: []model.Assertion{tc.a},
			}, limits)
			assertErrorCode(t, err, model.ErrInvalidCommand)
		})
	}

	invalidMutations := []struct {
		name string
		m    model.Mutation
	}{
		{"put_with_delta", model.Mutation{Kind: model.MutPut, Key: []byte("k"), Value: []byte("v"), Delta: &iv}},
		{"delete_with_empty_val", model.Mutation{Kind: model.MutDelete, Key: []byte("k"), Value: []byte{}}},
		{"delete_with_delta", model.Mutation{Kind: model.MutDelete, Key: []byte("k"), Delta: &iv}},
		{"add_missing_delta", model.Mutation{Kind: model.MutAddInt64, Key: []byte("k")}},
		{"add_with_val", model.Mutation{Kind: model.MutAddInt64, Key: []byte("k"), Delta: &iv, Value: []byte("x")}},
		{"unknown_mutation_kind", model.Mutation{Kind: model.MutationKind(0x7f), Key: []byte("k")}},
	}
	for _, tc := range invalidMutations {
		t.Run(tc.name, func(t *testing.T) {
			_, err := model.ValidateUserCommand(model.UserCommand{
				ClientID:  cid,
				Sequence:  1,
				Mutations: []model.Mutation{tc.m},
			}, limits)
			assertErrorCode(t, err, model.ErrInvalidCommand)
		})
	}
}

func TestRepeatedMutationKeysRejected(t *testing.T) {
	limits := model.DefaultLimits()
	cid := mustClientID(t, "33333333333333333333333333333333")

	// Same byte key across different mutation tags must be rejected
	_, err := model.ValidateUserCommand(model.UserCommand{
		ClientID: cid,
		Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("acct"), []byte("12345678")),
			model.NewAddInt64Mutation([]byte("acct"), 1),
		},
	}, limits)
	assertErrorCode(t, err, model.ErrInvalidCommand)

	// Distinct byte representations of visually identical Unicode (NFC vs NFD) must be allowed
	nfc := []byte("caf\xc3\xa9")
	nfd := []byte("cafe\xcc\x81")
	_, err = model.ValidateUserCommand(model.UserCommand{
		ClientID: cid,
		Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation(nfc, []byte("a")),
			model.NewDeleteMutation(nfd),
		},
	}, limits)
	if err != nil {
		t.Fatalf("distinct byte sequences NFC vs NFD should not collide: %v", err)
	}
}

func TestCommandCountAndSizeCeilings(t *testing.T) {
	limits := model.DefaultLimits()
	cid := mustClientID(t, "44444444444444444444444444444444")

	// Exact max assertions and max mutations
	maxAsserts := make([]model.Assertion, limits.MaxAssertions)
	for i := range maxAsserts {
		maxAsserts[i] = model.NewAssertExists([]byte("k"))
	}
	maxMuts := make([]model.Mutation, limits.MaxMutations)
	for i := range maxMuts {
		maxMuts[i] = model.NewDeleteMutation([]byte(fmt.Sprintf("k-%04d", i)))
	}
	cmd := model.UserCommand{ClientID: cid, Sequence: 1, Assertions: maxAsserts, Mutations: maxMuts}
	if _, err := model.EncodeUserCommand(cmd, limits); err != nil {
		t.Fatalf("exact max counts rejected: %v", err)
	}

	// One over MaxAssertions
	overAsserts := append(append([]model.Assertion(nil), maxAsserts...), model.NewAssertExists([]byte("k")))
	_, err := model.EncodeUserCommand(model.UserCommand{ClientID: cid, Sequence: 1, Assertions: overAsserts}, limits)
	assertErrorCode(t, err, model.ErrLimitExceeded)

	// One over MaxMutations
	overMuts := append(append([]model.Mutation(nil), maxMuts...), model.NewDeleteMutation([]byte("extra")))
	_, err = model.EncodeUserCommand(model.UserCommand{ClientID: cid, Sequence: 1, Mutations: overMuts}, limits)
	assertErrorCode(t, err, model.ErrLimitExceeded)

	// Exact MaxValueBytes and one over
	maxVal := bytes.Repeat([]byte{0x5a}, limits.MaxValueBytes)
	if _, err := model.EncodeUserCommand(model.UserCommand{
		ClientID:  cid,
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("big"), maxVal)},
	}, limits); err != nil {
		t.Fatalf("exact max value rejected: %v", err)
	}
	_, err = model.EncodeUserCommand(model.UserCommand{
		ClientID:  cid,
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("big"), append(maxVal, 0))},
	}, limits)
	assertErrorCode(t, err, model.ErrLimitExceeded)

	// Total size ceiling exceeded when individual fields are legal (e.g. 20 x 64KiB puts > 1 MiB)
	var multiBig []model.Mutation
	for i := 0; i < 20; i++ {
		multiBig = append(multiBig, model.NewPutMutation([]byte(fmt.Sprintf("m-%02d", i)), maxVal))
	}
	_, err = model.EncodeUserCommand(model.UserCommand{ClientID: cid, Sequence: 1, Mutations: multiBig}, limits)
	assertErrorCode(t, err, model.ErrLimitExceeded)

	// 64-byte lower floor for MaxCommandBytes
	smallLimits := model.Limits{
		MaxKeyBytes: 1, MaxValueBytes: 8, MaxAssertions: 1, MaxMutations: 1,
		MaxCommandBytes: 63, MaxReadBatchKeys: 1, MaxScanKeys: 1,
	}
	assertErrorCode(t, smallLimits.Validate(), model.ErrInvalidConfig)
	smallLimits.MaxCommandBytes = 64
	if err := smallLimits.Validate(); err != nil {
		t.Fatalf("MaxCommandBytes=64 should validate cleanly: %v", err)
	}
}

func TestInternalVsUserRecords(t *testing.T) {
	limits := model.DefaultLimits()
	cid := mustClientID(t, "55555555555555555555555555555555")

	for _, kind := range []model.CommandKind{model.CommandKindSystemNoop, model.CommandKindSystemReadBarrier} {
		sysEnv := model.CommandEnvelope{ProtocolVersion: model.ProtocolVersion1, Kind: kind}
		raw, err := model.EncodeEnvelope(sysEnv, limits)
		if err != nil {
			t.Fatalf("EncodeEnvelope(%v) failed: %v", kind, err)
		}
		if len(raw) != 7 {
			t.Fatalf("system envelope length = %d, want 7", len(raw))
		}
		// User command decoder must reject system records
		_, err = model.DecodeUserCommand(raw, limits)
		assertErrorCode(t, err, model.ErrInvalidCommand)

		// System command cannot carry a user payload
		_, err = model.ValidateEnvelope(model.CommandEnvelope{
			ProtocolVersion: model.ProtocolVersion1,
			Kind:            kind,
			User: &model.UserCommand{
				ClientID:  cid,
				Sequence:  1,
				Mutations: []model.Mutation{model.NewDeleteMutation([]byte("k"))},
			},
		}, limits)
		assertErrorCode(t, err, model.ErrInvalidCommand)

		// System command with trailing payload bytes must fail decoding
		withTrailing := append(append([]byte(nil), raw...), 0x00)
		_, err = model.DecodeEnvelope(withTrailing, limits)
		assertErrorCode(t, err, model.ErrInvalidCommand)
	}
}

func TestIndependentGoldenFixtures(t *testing.T) {
	limits := model.DefaultLimits()

	manifestBytes, err := os.ReadFile(filepath.Join("testdata", "golden_manifest.json"))
	if err != nil {
		t.Fatalf("read golden_manifest.json: %v", err)
	}
	var manifest struct {
		Fixtures []struct {
			Name       string `json:"name"`
			File       string `json:"file"`
			ByteLength int    `json:"byte_length"`
			SHA256     string `json:"sha256"`
		} `json:"fixtures"`
	}
	if err := json.Unmarshal(manifestBytes, &manifest); err != nil {
		t.Fatalf("unmarshal golden_manifest.json: %v", err)
	}

	for _, fx := range manifest.Fixtures {
		t.Run(fx.Name, func(t *testing.T) {
			hexRaw, err := os.ReadFile(filepath.Join("testdata", fx.File))
			if err != nil {
				t.Fatalf("read %s: %v", fx.File, err)
			}
			wantBytes, err := hex.DecodeString(strings.TrimSpace(string(hexRaw)))
			if err != nil {
				t.Fatalf("hex decode %s: %v", fx.File, err)
			}
			if len(wantBytes) != fx.ByteLength {
				t.Fatalf("fixture length %d != manifest %d", len(wantBytes), fx.ByteLength)
			}

			dec, err := model.DecodeUserCommand(wantBytes, limits)
			if err != nil {
				t.Fatalf("DecodeUserCommand(%s) failed: %v", fx.Name, err)
			}
			gotBytes, err := model.EncodeUserCommand(dec, limits)
			if err != nil {
				t.Fatalf("EncodeUserCommand(%s) failed: %v", fx.Name, err)
			}
			if !bytes.Equal(gotBytes, wantBytes) {
				t.Fatalf("re-encoded bytes mismatch:\ngot:  %x\nwant: %x", gotBytes, wantBytes)
			}
			fp, err := model.CommandFingerprint(dec, limits)
			if err != nil {
				t.Fatalf("CommandFingerprint failed: %v", err)
			}
			if fp.String() != fx.SHA256 {
				t.Fatalf("fingerprint = %s, want %s", fp.String(), fx.SHA256)
			}

			// Verify semantic equivalence against explicitly constructed Go values for golden_transfer
			if fx.Name == "golden_transfer" {
				cid := mustClientID(t, "00112233445566778899aabbccddeeff")
				xfer, err := model.NewTransferCommand(cid, 1, []byte("A"), []byte("B"), 125, limits)
				if err != nil {
					t.Fatalf("NewTransferCommand failed: %v", err)
				}
				if !dec.Equal(xfer) {
					t.Fatalf("decoded golden_transfer does not match NewTransferCommand")
				}
				xferBytes, err := model.EncodeUserCommand(xfer, limits)
				if err != nil {
					t.Fatalf("EncodeUserCommand(xfer) failed: %v", err)
				}
				if !bytes.Equal(xferBytes, wantBytes) {
					t.Fatalf("NewTransferCommand bytes != golden_transfer.hex:\ngot:  %x\nwant: %x", xferBytes, wantBytes)
				}
			}
		})
	}
}

func TestSemanticRoundTrip(t *testing.T) {
	limits := model.DefaultLimits()
	cid := mustClientID(t, "abcdef0123456789abcdef0123456789")

	cmds := []model.UserCommand{
		{
			ClientID: cid,
			Sequence: 1,
			Assertions: []model.Assertion{
				model.NewAssertAbsent([]byte{0x00, 0x01}),
				model.NewAssertValueEquals([]byte("v"), []byte{}),
				model.NewAssertVersionEquals([]byte("ver"), 999),
				model.NewAssertIntAtLeast([]byte("bal"), math.MinInt64),
				model.NewAssertIntEquals([]byte("eq"), math.MaxInt64),
			},
			Mutations: []model.Mutation{
				model.NewPutMutation([]byte("p"), []byte{0x00, 0xff, 0x10}),
				model.NewDeleteMutation([]byte("d")),
				model.NewAddInt64Mutation([]byte("bal"), -123456789),
			},
		},
		{
			ClientID:   cid,
			Sequence:   math.MaxUint64,
			Assertions: []model.Assertion{model.NewAssertExists([]byte("only-assert"))},
		},
	}

	for i, cmd := range cmds {
		b1, err := model.EncodeUserCommand(cmd, limits)
		if err != nil {
			t.Fatalf("case %d: encode1 failed: %v", i, err)
		}
		dec, err := model.DecodeUserCommand(b1, limits)
		if err != nil {
			t.Fatalf("case %d: decode failed: %v", i, err)
		}
		if !cmd.Equal(dec) {
			t.Fatalf("case %d: semantic equality failed after round-trip", i)
		}
		b2, err := model.EncodeUserCommand(dec, limits)
		if err != nil {
			t.Fatalf("case %d: encode2 failed: %v", i, err)
		}
		if !bytes.Equal(b1, b2) {
			t.Fatalf("case %d: byte round-trip mismatch", i)
		}
	}
}

func TestCanonicalByteRoundTrip(t *testing.T) {
	limits := model.DefaultLimits()
	hexRaw, err := os.ReadFile(filepath.Join("testdata", "golden_empty_put.hex"))
	if err != nil {
		t.Fatalf("read golden_empty_put.hex: %v", err)
	}
	raw, err := hex.DecodeString(strings.TrimSpace(string(hexRaw)))
	if err != nil {
		t.Fatalf("hex decode: %v", err)
	}

	env, err := model.DecodeEnvelope(raw, limits)
	if err != nil {
		t.Fatalf("DecodeEnvelope failed: %v", err)
	}
	reencoded, err := model.EncodeEnvelope(env, limits)
	if err != nil {
		t.Fatalf("EncodeEnvelope failed: %v", err)
	}
	if !bytes.Equal(raw, reencoded) {
		t.Fatalf("byte round-trip differed: got %x, want %x", reencoded, raw)
	}

	// Trailing bytes must be rejected
	_, err = model.DecodeEnvelope(append(append([]byte(nil), raw...), 0x42), limits)
	assertErrorCode(t, err, model.ErrInvalidCommand)
}

func TestTruncatedAndMaliciousLengths(t *testing.T) {
	limits := model.DefaultLimits()
	hexRaw, err := os.ReadFile(filepath.Join("testdata", "golden_transfer.hex"))
	if err != nil {
		t.Fatalf("read golden_transfer.hex: %v", err)
	}
	valid, err := hex.DecodeString(strings.TrimSpace(string(hexRaw)))
	if err != nil {
		t.Fatalf("hex decode: %v", err)
	}

	// Every proper prefix 0..len-1 must fail safely
	for cut := 0; cut < len(valid); cut++ {
		_, err := model.DecodeEnvelope(valid[:cut], limits)
		if err == nil {
			t.Fatalf("truncated prefix len=%d unexpectedly decoded", cut)
		}
	}

	// Malicious assertion count (0xFFFF) in header at offset 31..32
	malAssertCount := append([]byte(nil), valid...)
	binary.BigEndian.PutUint16(malAssertCount[31:33], 0xFFFF)
	_, err = model.DecodeEnvelope(malAssertCount, limits)
	assertErrorCode(t, err, model.ErrLimitExceeded)

	// Malicious key length (0xFFFF) in assertion[0] at offset 34..35
	malKeyLen := append([]byte(nil), valid...)
	binary.BigEndian.PutUint16(malKeyLen[34:36], 0xFFFF)
	_, err = model.DecodeEnvelope(malKeyLen, limits)
	assertErrorCode(t, err, model.ErrLimitExceeded)

	// Zero key length in assertion[0]
	zeroKeyLen := append([]byte(nil), valid...)
	binary.BigEndian.PutUint16(zeroKeyLen[34:36], 0)
	_, err = model.DecodeEnvelope(zeroKeyLen, limits)
	assertErrorCode(t, err, model.ErrInvalidCommand)

	// Malicious oversized value length (0xFFFFFFFF) in MutPut
	cid := mustClientID(t, "00112233445566778899aabbccddeeff")
	putBytes, err := model.EncodeUserCommand(model.UserCommand{
		ClientID:  cid,
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("k"), []byte("v"))},
	}, limits)
	if err != nil {
		t.Fatalf("encode put failed: %v", err)
	}
	// Layout: 7 header + 16 client + 8 seq + 2 assertCount + 2 mutCount + 1 tag + 2 keyLen + 1 key = 39; valLen is at 39..43
	binary.BigEndian.PutUint32(putBytes[39:43], 0xFFFFFFFF)
	_, err = model.DecodeEnvelope(putBytes, limits)
	assertErrorCode(t, err, model.ErrLimitExceeded)
}

func TestUnknownVersionsAndTags(t *testing.T) {
	limits := model.DefaultLimits()
	hexRaw, err := os.ReadFile(filepath.Join("testdata", "golden_transfer.hex"))
	if err != nil {
		t.Fatalf("read golden_transfer.hex: %v", err)
	}
	valid, err := hex.DecodeString(strings.TrimSpace(string(hexRaw)))
	if err != nil {
		t.Fatalf("hex decode: %v", err)
	}

	// Bad magic
	badMagic := append([]byte(nil), valid...)
	badMagic[0] = 'X'
	_, err = model.DecodeEnvelope(badMagic, limits)
	assertErrorCode(t, err, model.ErrInvalidCommand)

	// Unsupported version (2)
	badVer := append([]byte(nil), valid...)
	binary.BigEndian.PutUint16(badVer[4:6], 2)
	_, err = model.DecodeEnvelope(badVer, limits)
	assertErrorCode(t, err, model.ErrUnsupportedVersion)

	// Unknown command kind (0x99)
	badKind := append([]byte(nil), valid...)
	badKind[6] = 0x99
	_, err = model.DecodeEnvelope(badKind, limits)
	assertErrorCode(t, err, model.ErrInvalidCommand)

	// Unknown assertion tag at offset 33
	badAssertTag := append([]byte(nil), valid...)
	badAssertTag[33] = 0x77
	_, err = model.DecodeEnvelope(badAssertTag, limits)
	assertErrorCode(t, err, model.ErrInvalidCommand)

	// Unknown mutation tag at offset 47 (7 + 26 + 12 + 2 = 47)
	badMutTag := append([]byte(nil), valid...)
	badMutTag[47] = 0x77
	_, err = model.DecodeEnvelope(badMutTag, limits)
	assertErrorCode(t, err, model.ErrInvalidCommand)
}

func TestFingerprintDomain(t *testing.T) {
	limits := model.DefaultLimits()
	cid1 := mustClientID(t, "00112233445566778899aabbccddeeff")
	cid2 := mustClientID(t, "00112233445566778899aabbccddee00")

	base, err := model.NewTransferCommand(cid1, 1, []byte("A"), []byte("B"), 125, limits)
	if err != nil {
		t.Fatalf("NewTransferCommand: %v", err)
	}
	fpBase, err := model.CommandFingerprint(base, limits)
	if err != nil {
		t.Fatalf("CommandFingerprint(base): %v", err)
	}
	fpRepeat, err := model.CommandFingerprint(base, limits)
	if err != nil || fpRepeat != fpBase {
		t.Fatalf("fingerprint not deterministic across calls")
	}

	variants := []model.UserCommand{
		// Different key byte
		mustTransfer(t, cid1, 1, []byte("A"), []byte("C"), 125, limits),
		// Different amount
		mustTransfer(t, cid1, 1, []byte("A"), []byte("B"), 126, limits),
		// Different sequence
		mustTransfer(t, cid1, 2, []byte("A"), []byte("B"), 125, limits),
		// Different client ID
		mustTransfer(t, cid2, 1, []byte("A"), []byte("B"), 125, limits),
		// Different mutation order
		{
			ClientID:   cid1,
			Sequence:   1,
			Assertions: []model.Assertion{model.NewAssertIntAtLeast([]byte("A"), 125)},
			Mutations: []model.Mutation{
				model.NewAddInt64Mutation([]byte("B"), 125),
				model.NewAddInt64Mutation([]byte("A"), -125),
			},
		},
	}

	for i, v := range variants {
		fp, err := model.CommandFingerprint(v, limits)
		if err != nil {
			t.Fatalf("variant %d: fingerprint failed: %v", i, err)
		}
		if fp == fpBase {
			t.Fatalf("variant %d produced identical fingerprint %s", i, fp)
		}
	}
}

func mustTransfer(t *testing.T, cid model.ClientID, seq model.Sequence, src, dst []byte, amt int64, limits model.Limits) model.UserCommand {
	t.Helper()
	cmd, err := model.NewTransferCommand(cid, seq, src, dst, amt, limits)
	if err != nil {
		t.Fatalf("NewTransferCommand failed: %v", err)
	}
	return cmd
}

func TestMutableSliceOwnership(t *testing.T) {
	limits := model.DefaultLimits()
	cid := mustClientID(t, "66666666666666666666666666666666")
	key := []byte("acct-1")
	val := []byte("value-1")

	cmd := model.UserCommand{
		ClientID:   cid,
		Sequence:   1,
		Assertions: []model.Assertion{model.NewAssertValueEquals(key, val)},
		Mutations:  []model.Mutation{model.NewPutMutation(key, val)},
	}
	// Mutate caller slices after constructor calls
	key[0] = 'X'
	val[0] = 'Y'

	fpBefore, err := model.CommandFingerprint(cmd, limits)
	if err != nil {
		t.Fatalf("CommandFingerprint: %v", err)
	}
	if string(cmd.Mutations[0].Key) != "acct-1" || string(cmd.Mutations[0].Value) != "value-1" {
		t.Fatalf("constructor aliased caller slice")
	}

	raw, err := model.EncodeUserCommand(cmd, limits)
	if err != nil {
		t.Fatalf("EncodeUserCommand: %v", err)
	}
	rawCopy := append([]byte(nil), raw...)
	dec, err := model.DecodeUserCommand(raw, limits)
	if err != nil {
		t.Fatalf("DecodeUserCommand: %v", err)
	}
	// Corrupt source input buffer after DecodeUserCommand returns
	for i := range raw {
		raw[i] ^= 0xff
	}
	reEnc, err := model.EncodeUserCommand(dec, limits)
	if err != nil {
		t.Fatalf("re-encode after input buffer mutation failed: %v", err)
	}
	if !bytes.Equal(reEnc, rawCopy) {
		t.Fatalf("DecodeUserCommand aliased input buffer")
	}
	fpAfter, err := model.CommandFingerprint(dec, limits)
	if err != nil || fpAfter != fpBefore {
		t.Fatalf("fingerprint changed after input buffer mutation")
	}
}

func FuzzDecodeCommand(f *testing.F) {
	limits := model.DefaultLimits()

	for _, fname := range []string{"golden_transfer.hex", "golden_empty_put.hex"} {
		if hexRaw, err := os.ReadFile(filepath.Join("testdata", fname)); err == nil {
			if raw, err := hex.DecodeString(strings.TrimSpace(string(hexRaw))); err == nil {
				f.Add(raw)
			}
		}
	}
	if noop, err := model.EncodeEnvelope(model.CommandEnvelope{ProtocolVersion: model.ProtocolVersion1, Kind: model.CommandKindSystemNoop}, limits); err == nil {
		f.Add(noop)
	}
	f.Add([]byte("VDBC"))
	f.Add([]byte("VDBC\x00\x02\x01"))
	f.Add([]byte{0x00, 0xff, 0xff})

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > limits.MaxCommandBytes+64 {
			return
		}
		env, err := model.DecodeEnvelope(data, limits)
		if err != nil {
			return
		}
		reencoded, err := model.EncodeEnvelope(env, limits)
		if err != nil {
			t.Fatalf("decoded envelope failed re-encoding: %v", err)
		}
		if !bytes.Equal(data, reencoded) {
			t.Fatalf("canonical byte round-trip violated: len(in)=%d len(out)=%d", len(data), len(reencoded))
		}
		env2, err := model.DecodeEnvelope(reencoded, limits)
		if err != nil {
			t.Fatalf("re-decode failed: %v", err)
		}
		if !env.Equal(env2) {
			t.Fatalf("semantic round-trip violated")
		}
	})
}
