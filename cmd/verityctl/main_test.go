package main

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/pkg/protocol"
)

type errWriter struct{}

func (errWriter) Write([]byte) (int, error) {
	return 0, errors.New("broken stdout pipe")
}

func TestVerityctlBase64PredecodeAndStdoutFailure(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	var out, errOut bytes.Buffer

	if code := run([]string{"local", "init", "--dir", dir, "--json"}, &out, &errOut); code != 0 {
		t.Fatalf("init failed: %d (%s)", code, errOut.String())
	}

	// Oversized base64 key (> EncodedLen(HardMaxKeyBytes)) rejected before decoding
	out.Reset()
	errOut.Reset()
	hugeB64 := strings.Repeat("A", 90000)
	if code := run([]string{"local", "put", "--dir", dir, "--key-b64", hugeB64, "--value", "v", "--json"}, &out, &errOut); code != 2 {
		t.Fatalf("oversized b64 key exit=%d, want 2 (%s)", code, errOut.String())
	}
	var env protocol.ErrorEnvelope
	if err := json.Unmarshal(errOut.Bytes(), &env); err != nil || env.Code != model.ErrLimitExceeded {
		t.Fatalf("expected ERR_LIMIT_EXCEEDED, got %q", errOut.String())
	}

	// Output failure after Put must return nonzero (1) while mutation actually persisted
	errOut.Reset()
	if code := run([]string{"local", "put", "--dir", dir, "--key", "persisted", "--value", "yes", "--json"}, errWriter{}, &errOut); code != 1 {
		t.Fatalf("stdout failure exit=%d, want 1", code)
	}
	s, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	rr, err := s.Get([]byte("persisted"))
	if err != nil || !rr.Found || string(rr.Value) != "yes" {
		t.Fatalf("persisted key after stdout error = (%+v, %v)", rr, err)
	}
}

func TestVerityctlMVCCValidationAndWriterFailures(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db-mvcc-unit")
	var out, errOut bytes.Buffer

	if code := run([]string{"local", "init", "--dir", dir, "--json"}, &out, &errOut); code != 0 {
		t.Fatalf("init failed: %d (%s)", code, errOut.String())
	}
	if code := run([]string{"local", "put", "--dir", dir, "--key", "k1", "--value", "v1", "--json"}, &out, &errOut); code != 0 {
		t.Fatalf("put failed: %d", code)
	}

	// Oversized keys-json exceeding HardMaxReadBatchKeys (4096) rejected before opening store
	elems := make([]string, model.HardMaxReadBatchKeys+1)
	for i := range elems {
		elems[i] = `"k1"`
	}
	oversizedJSON := "[" + strings.Join(elems, ",") + "]"
	out.Reset()
	errOut.Reset()
	if code := run([]string{"local", "get-many", "--dir", dir, "--keys-json", oversizedJSON, "--json"}, &out, &errOut); code != 2 {
		t.Fatalf("oversized keys-json exit=%d, want 2 (%s)", code, errOut.String())
	}
	var env protocol.ErrorEnvelope
	if err := json.Unmarshal(errOut.Bytes(), &env); err != nil || env.Code != model.ErrLimitExceeded {
		t.Fatalf("expected ERR_LIMIT_EXCEEDED, got %q", errOut.String())
	}

	// Broken stdout pipe on historical get-many / export returns exit 1 cleanly
	errOut.Reset()
	if code := run([]string{"local", "get-many", "--dir", dir, "--key", "k1", "--at-version", "1", "--json"}, errWriter{}, &errOut); code != 1 {
		t.Fatalf("stdout failure on get-many exit=%d, want 1", code)
	}
	errOut.Reset()
	if code := run([]string{"local", "export", "--dir", dir, "--history", "--json"}, errWriter{}, &errOut); code != 1 {
		t.Fatalf("stdout failure on export --history exit=%d, want 1", code)
	}

	// Output path targeting an existing directory must fail with exit 2 without touching WAL
	targetDir := t.TempDir()
	errOut.Reset()
	if code := run([]string{"local", "export", "--dir", dir, "--history", "--out", targetDir, "--json"}, &out, &errOut); code != 2 {
		t.Fatalf("--out directory exit=%d, want 2 (%s)", code, errOut.String())
	}
	_ = os.ErrNotExist
}

// Covers P04-INT-02 & P04-INT-07 (strict JSON parser before dir touch + post-commit stdout delivery error).
func TestVerityctlTxnStrictInputAndStdoutFailure(t *testing.T) {
	base := t.TempDir()
	nonExistentDir := filepath.Join(base, "never-created-dir")

	// Malformed inputs must fail exit 2 without creating or touching nonExistentDir
	badJSONs := []struct {
		name string
		body string
	}{
		{"duplicate_key", `{"client_id":"00112233445566778899aabbccddeeff","client_id":"00112233445566778899aabbccddeeff","sequence":"1","assertions":[],"mutations":[]}`},
		{"unknown_field", `{"client_id":"00112233445566778899aabbccddeeff","sequence":"1","extra":true,"mutations":[{"kind":"DELETE","key":"a"}]}`},
		{"null_field", `{"client_id":"00112233445566778899aabbccddeeff","sequence":"1","assertions":null,"mutations":[{"kind":"DELETE","key":"a"}]}`},
		{"trailing_json", `{"client_id":"00112233445566778899aabbccddeeff","sequence":"1","mutations":[{"kind":"DELETE","key":"a"}]}{}`},
		{"number_sequence", `{"client_id":"00112233445566778899aabbccddeeff","sequence":1,"mutations":[{"kind":"DELETE","key":"a"}]}`},
		{"invalid_base64", `{"client_id":"00112233445566778899aabbccddeeff","sequence":"1","mutations":[{"kind":"DELETE","key_b64":"!!!bad!!!"}]}`},
		{"both_key_and_key_b64", `{"client_id":"00112233445566778899aabbccddeeff","sequence":"1","mutations":[{"kind":"DELETE","key":"a","key_b64":"YQ=="}]}`},
		{"extra_delta_on_put", `{"client_id":"00112233445566778899aabbccddeeff","sequence":"1","mutations":[{"kind":"PUT","key":"a","value":"v","delta":"1"}]}`},
		{"empty_clauses", `{"client_id":"00112233445566778899aabbccddeeff","sequence":"1","assertions":[],"mutations":[]}`},
		{"dup_mutation_key", `{"client_id":"00112233445566778899aabbccddeeff","sequence":"1","mutations":[{"kind":"PUT","key":"a","value":"1"},{"kind":"PUT","key_b64":"YQ==","value":"2"}]}`},
	}
	for _, tc := range badJSONs {
		t.Run(tc.name, func(t *testing.T) {
			fPath := filepath.Join(base, tc.name+".json")
			if err := os.WriteFile(fPath, []byte(tc.body), 0o600); err != nil {
				t.Fatal(err)
			}
			var out, errOut bytes.Buffer
			code := run([]string{"local", "txn", "--dir", nonExistentDir, "--file", fPath, "--json"}, &out, &errOut)
			if code != 2 || strings.TrimSpace(out.String()) != "" {
				t.Fatalf("%s: code=%d stdout=%q stderr=%q", tc.name, code, out.String(), errOut.String())
			}
			if _, statErr := os.Stat(nonExistentDir); !os.IsNotExist(statErr) {
				t.Fatalf("%s: invalid txn input created or accessed directory %s", tc.name, nonExistentDir)
			}
		})
	}

	// Valid store + stdout write failure AFTER durable transaction commit returns exit 1 while effect persists.
	dir := filepath.Join(base, "db-stdout-err")
	var out, errOut bytes.Buffer
	if code := run([]string{"local", "init", "--dir", dir, "--json"}, &out, &errOut); code != 0 {
		t.Fatalf("init failed: %d (%s)", code, errOut.String())
	}
	s, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	_, _ = s.Put([]byte("acct/A"), model.EncodeInt64(1000))
	_, _ = s.Put([]byte("acct/B"), model.EncodeInt64(300))
	_ = s.Close()

	txnPath := filepath.Join(base, "xfer.json")
	if err := os.WriteFile(txnPath, []byte(`{
		"client_id": "00112233445566778899aabbccddeeff",
		"sequence": "1",
		"assertions": [{"kind":"INTEGER_AT_LEAST","key":"acct/A","int_value":"125"}],
		"mutations": [
			{"kind":"ADD_INT64","key":"acct/A","delta":"-125"},
			{"kind":"ADD_INT64","key":"acct/B","delta":"125"}
		]
	}`), 0o600); err != nil {
		t.Fatal(err)
	}

	errOut.Reset()
	if code := run([]string{"local", "txn", "--dir", dir, "--file", txnPath, "--json"}, errWriter{}, &errOut); code != 1 {
		t.Fatalf("stdout write failure exit=%d, want 1", code)
	}
	if !strings.Contains(errOut.String(), "NOT rolled back") || !strings.Contains(errOut.String(), "outcome_version=3") {
		t.Fatalf("expected non-rollback uncertain delivery warning on stderr, got %q", errOut.String())
	}

	s2, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()
	br, err := s2.GetManyLatest([][]byte{[]byte("acct/A"), []byte("acct/B")})
	if err != nil || br.Version != 3 {
		t.Fatalf("GetManyLatest = (%+v, %v)", br, err)
	}
	gotA, _ := model.DecodeInt64(br.Items[0].Value)
	gotB, _ := model.DecodeInt64(br.Items[1].Value)
	if gotA != 875 || gotB != 425 || br.Items[0].MutationIndex != 3 || br.Items[1].MutationIndex != 3 {
		t.Fatalf("expected A=875@3 B=425@3 after stdout delivery failure, got A=%d@%d B=%d@%d",
			gotA, br.Items[0].MutationIndex, gotB, br.Items[1].MutationIndex)
	}
	// Verify stderr emitted JSON ErrorEnvelope because --json was passed (Finding #5).
	var envOut protocol.ErrorEnvelope
	if uerr := json.Unmarshal(errOut.Bytes(), &envOut); uerr != nil || envOut.Code != model.ErrIO {
		t.Fatalf("expected JSON ErrorEnvelope on stderr after --json stdout failure, got %q (err=%v)", errOut.String(), uerr)
	}

	// Regression checks for Findings #1, #2, #4, #6, #9.
	for _, caseItem := range []struct {
		name string
		body string
	}{
		{"case_variant_top", `{"CLIENT_ID":"00112233445566778899aabbccddeeff","sequence":"1","mutations":[{"kind":"DELETE","key":"a"}]}`},
		{"case_dup_pair", `{"client_id":"00112233445566778899aabbccddeeff","CLIENT_ID":"ffffffffffffffffffffffffffffffff","sequence":"1","mutations":[{"kind":"DELETE","key":"a"}]}`},
		{"case_nested_mut", `{"client_id":"00112233445566778899aabbccddeeff","sequence":"1","mutations":[{"kind":"DELETE","key":"a","KEY":"b"}]}`},
		{"crlf_key_b64", `{"client_id":"00112233445566778899aabbccddeeff","sequence":"1","mutations":[{"kind":"DELETE","key_b64":"YQ\n=="}]}`},
		{"crlf_val_b64", `{"client_id":"00112233445566778899aabbccddeeff","sequence":"1","mutations":[{"kind":"PUT","key":"a","value_b64":"dg==\r\n"}]}`},
		{"neg_zero_int", `{"client_id":"00112233445566778899aabbccddeeff","sequence":"1","assertions":[{"kind":"INTEGER_EQUAL","key":"a","int_value":"-00"}],"mutations":[]}`},
		{"leading_zero_seq", `{"client_id":"00112233445566778899aabbccddeeff","sequence":"01","mutations":[{"kind":"DELETE","key":"a"}]}`},
	} {
		t.Run("reject_"+caseItem.name, func(t *testing.T) {
			fPath := filepath.Join(base, caseItem.name+".json")
			_ = os.WriteFile(fPath, []byte(caseItem.body), 0o600)
			var o, e bytes.Buffer
			if code := run([]string{"local", "txn", "--dir", dir, "--file", fPath, "--json"}, &o, &e); code != 2 || o.Len() != 0 {
				t.Fatalf("%s: expected exit 2, got code=%d out=%q err=%q", caseItem.name, code, o.String(), e.String())
			}
		})
	}
	for _, badArgs := range [][]string{
		{"local", "get-many", "--dir", dir, "--keys-json", `[{"key":"a","key":"b"}]`, "--json"},
		{"local", "get-many", "--dir", dir, "--keys-json", `[{"key":null,"key_b64":"YQ=="}]`, "--json"},
		{"local", "get-many", "--dir", dir, "--keys-json", `[{"KEY":"a"}]`, "--json"},
		{"local", "get", "--dir", dir, "--key-b64", "YQ\n==", "--json"},
		{"local", "put", "--dir", dir, "--key", "k", "--value-b64", "dg==\r\n", "--json"},
		{"local", "get", "--dir", dir, "--key", "a", "--at-version", "01", "--json"},
	} {
		var o, e bytes.Buffer
		if code := run(badArgs, &o, &e); code != 2 || o.Len() != 0 {
			t.Fatalf("badArgs %v: expected exit 2, got code=%d out=%q err=%q", badArgs, code, o.String(), e.String())
		}
	}

	// model inspect outputs sequence as lossless JSON string (Finding #9).
	cmdMaxSeq := model.UserCommand{
		ClientID:  model.ClientID{1},
		Sequence:  model.Sequence(^uint64(0)),
		Mutations: []model.Mutation{model.NewDeleteMutation([]byte("a"))},
	}
	rawMaxSeq, _ := model.EncodeUserCommand(cmdMaxSeq, model.DefaultLimits())
	var mOut, mErr bytes.Buffer
	if code := run([]string{"model", "inspect", "--hex", hex.EncodeToString(rawMaxSeq), "--json"}, &mOut, &mErr); code != 0 {
		t.Fatalf("model inspect failed: code=%d err=%q", code, mErr.String())
	}
	var mMap map[string]any
	if uerr := json.Unmarshal(mOut.Bytes(), &mMap); uerr != nil || mMap["sequence"] != "18446744073709551615" {
		t.Fatalf("expected string sequence 18446744073709551615, got %v (err=%v)", mMap["sequence"], uerr)
	}
}
