package protocol_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"testing"

	"veritydb/internal/model"
	"veritydb/pkg/protocol"
)

func TestUint64StringLosslessJSON(t *testing.T) {
	v := protocol.Uint64String(math.MaxUint64)
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != `"18446744073709551615"` {
		t.Fatalf("Marshal MaxUint64 = %s", string(b))
	}
	var dec protocol.Uint64String
	if err := json.Unmarshal(b, &dec); err != nil || uint64(dec) != math.MaxUint64 {
		t.Fatalf("Unmarshal MaxUint64 = (%d, %v)", dec, err)
	}

	for _, bad := range []string{`null`, `123`, `"-1"`, `"18446744073709551616"`, `"+1"`, `""`, `"abc"`} {
		if err := json.Unmarshal([]byte(bad), &dec); err == nil {
			t.Fatalf("expected error unmarshaling invalid uint64 JSON %s", bad)
		}
	}
}

func TestInt64StringLosslessJSON(t *testing.T) {
	for _, val := range []int64{math.MinInt64, -1, 0, 1, math.MaxInt64} {
		v := protocol.Int64String(val)
		b, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		var dec protocol.Int64String
		if err := json.Unmarshal(b, &dec); err != nil || int64(dec) != val {
			t.Fatalf("roundtrip %d failed: bytes=%s got=(%d,%v)", val, string(b), dec, err)
		}
	}
	for _, bad := range []string{`null`, `123`, `"-0"`, `"9223372036854775808"`, `"-9223372036854775809"`, `"+1"`, `"-"`, `""`, `"1.5"`, `"abc"`} {
		var dec protocol.Int64String
		if err := json.Unmarshal([]byte(bad), &dec); err == nil {
			t.Fatalf("expected error unmarshaling invalid int64 JSON %s", bad)
		}
	}
}

func TestErrorEnvelopeFrom(t *testing.T) {
	if env := protocol.ErrorEnvelopeFrom(nil); env.Code != "" || env.Message != "" {
		t.Fatalf("ErrorEnvelopeFrom(nil) = %+v, want empty", env)
	}

	coded := model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "members[0].peer_addr", "invalid port")
	wrapped := fmt.Errorf("load failed: %w", coded)
	env := protocol.ErrorEnvelopeFrom(wrapped)
	if env.Code != model.ErrInvalidConfig || env.Category != model.CategoryConfig || env.Field != "members[0].peer_addr" || env.Message != "invalid port" {
		t.Fatalf("unexpected ErrorEnvelope: %+v", env)
	}

	plain := errors.New("unexpected plain failure")
	plainEnv := protocol.ErrorEnvelopeFrom(plain)
	if plainEnv.Code != model.ErrInvariantViolation || plainEnv.Category != model.CategoryInternal {
		t.Fatalf("plain error mapped to %+v", plainEnv)
	}
}

func TestLosslessStringRejectsNonCanonicalLeadingZeros(t *testing.T) {
	for _, raw := range []string{`"00"`, `"01"`, `"00001"`, `""`, `"-1"`, `"+1"`} {
		var u protocol.Uint64String
		if err := json.Unmarshal([]byte(raw), &u); err == nil {
			t.Fatalf("Uint64String accepted non-canonical %s as %d", raw, u)
		}
	}
	for _, raw := range []string{`"-0"`, `"-00"`, `"-000"`, `"00"`, `"01"`, `"-01"`, `"+1"`} {
		var s protocol.Int64String
		if err := json.Unmarshal([]byte(raw), &s); err == nil {
			t.Fatalf("Int64String accepted non-canonical %s as %d", raw, s)
		}
	}
	// Canonical zero remains valid in both types.
	var uz protocol.Uint64String
	if err := json.Unmarshal([]byte(`"0"`), &uz); err != nil || uz != 0 {
		t.Fatalf("Uint64String failed on \"0\": (%d, %v)", uz, err)
	}
	var sz protocol.Int64String
	if err := json.Unmarshal([]byte(`"0"`), &sz); err != nil || sz != 0 {
		t.Fatalf("Int64String failed on \"0\": (%d, %v)", sz, err)
	}
}
