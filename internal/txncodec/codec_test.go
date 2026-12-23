package txncodec_test

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/txncodec"
)

func TestP07API01StrictIngressEnvelopeGrammarAndWorstCaseBound(t *testing.T) {
	lim := model.DefaultLimits()
	cmd := model.UserCommand{
		ClientID: model.ClientID{1, 2, 3, 4},
		Sequence: 7,
		Assertions: []model.Assertion{
			model.NewAssertAbsent([]byte("acct/A")),
			model.NewAssertIntAtLeast([]byte("acct/B"), -50),
			model.NewAssertVersionEquals([]byte("acct/C"), 0),
		},
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("acct/A"), []byte("hello")),
			model.NewDeleteMutation([]byte("acct/B")),
			model.NewAddInt64Mutation([]byte("acct/C"), 123),
		},
	}
	canonWant, err := model.EncodeUserCommand(cmd, lim)
	if err != nil {
		t.Fatal(err)
	}

	// Structured vs command_b64 yield IDENTICAL canonical bytes.
	structBody, err := txncodec.EncodeStructuredClientTxn(cmd, "att-1", lim)
	if err != nil {
		t.Fatal(err)
	}
	gotCmd1, gotBytes1, att1, err := txncodec.DecodeClientTxnEnvelope(structBody, lim)
	if err != nil || att1 != "att-1" || !bytes.Equal(gotBytes1, canonWant) || !gotCmd1.Equal(cmd) {
		t.Fatalf("structured decode mismatch: err=%v att=%q eq=%v", err, att1, bytes.Equal(gotBytes1, canonWant))
	}
	b64Body := []byte(`{"protocol_version":1,"attempt_id":"att-1","command_b64":"` + base64.StdEncoding.EncodeToString(canonWant) + `"}`)
	_, gotBytes2, att2, err := txncodec.DecodeClientTxnEnvelope(b64Body, lim)
	if err != nil || att2 != "att-1" || !bytes.Equal(gotBytes2, canonWant) {
		t.Fatalf("b64 decode mismatch: err=%v att=%q eq=%v", err, att2, bytes.Equal(gotBytes2, canonWant))
	}

	// Worst-case 1 MiB binary command encoded cleanly as structured JSON MUST fit < 2 MiB HTTP body limit!
	var muts []model.Mutation
	used := 35
	idx := 0
	for used < lim.MaxCommandBytes {
		k := []byte{byte('A' + idx/26), byte('a' + idx%26), byte('0' + idx%10)}
		avail := lim.MaxCommandBytes - used - 10
		vlen := lim.MaxValueBytes
		if avail < vlen {
			vlen = avail
		}
		after := lim.MaxCommandBytes - (used + 10 + vlen)
		if after > 0 && after < 10 {
			vlen -= (10 - after)
		}
		muts = append(muts, model.NewPutMutation(k, bytes.Repeat([]byte{byte(idx + 1)}, vlen)))
		used += 10 + vlen
		idx++
	}
	maxCmd := model.UserCommand{ClientID: model.ClientID{9}, Sequence: 1, Mutations: muts}
	maxStructJSON, err := txncodec.EncodeStructuredClientTxn(maxCmd, "max-attempt", lim)
	if err != nil {
		t.Fatalf("EncodeStructuredClientTxn maxCmd: %v", err)
	}
	if len(maxStructJSON) >= config.DefaultMaxHTTPBodyBytes {
		t.Fatalf("max structured JSON %d exceeds 2 MiB cap %d", len(maxStructJSON), config.DefaultMaxHTTPBodyBytes)
	}
	_, maxDecodedBytes, _, err := txncodec.DecodeClientTxnEnvelope(maxStructJSON, lim)
	if err != nil || len(maxDecodedBytes) != lim.MaxCommandBytes {
		t.Fatalf("max structured roundtrip failed: len=%d err=%v", len(maxDecodedBytes), err)
	}

	// Negative strict grammar fixtures:
	negatives := []string{
		`{}`,
		`{"command_b64":"` + base64.StdEncoding.EncodeToString(canonWant) + `","client_id":"01020304000000000000000000000000"}`,
		`{"command_b64":"` + base64.StdEncoding.EncodeToString(canonWant) + `","command_b64":"` + base64.StdEncoding.EncodeToString(canonWant) + `"}`,
		`{"protocol_version":2,"command_b64":"` + base64.StdEncoding.EncodeToString(canonWant) + `"}`,
		`{"command_b64":"` + base64.StdEncoding.EncodeToString(canonWant) + `"} trailing`,
		`{"command_b64":"` + base64.StdEncoding.EncodeToString(canonWant) + `","attempt_id":null}`,
		`{"command_b64":"` + base64.StdEncoding.EncodeToString(canonWant) + `","extra_unknown":true}`,
		`{"client_id":"01020304000000000000000000000000","sequence":"1","assertions":[],"mutations":[{"kind":"PUT","key":"k","value":"v"}]}`, // missing protocol_version
		`{"protocol_version":1,"client_id":"01020304000000000000000000000000","sequence":"1","assertions":[{"kind":"EXISTS","key":"k","expected_version":"1"}],"mutations":[]}`,
		`{"protocol_version":1,"client_id":"01020304000000000000000000000000","sequence":"01","assertions":[],"mutations":[{"kind":"DELETE","key":"k"}]}`,
		`{"protocol_version":1,"client_id":"01020304000000000000000000000000","sequence":"1","assertions":[],"mutations":[{"kind":"ADD_INT64","key":"k","delta":"-0"}]}`,
		`{"protocol_version":1,"client_id":"01020304000000000000000000000000","sequence":"1","assertions":[],"mutations":[{"kind":"PUT","key":"k","value":"v","key":"k2"}]}`,
		`{"protocol_version":1,"attempt_id":"has space","command_b64":"` + base64.StdEncoding.EncodeToString(canonWant) + `"}`,
		`{"command_b64":"` + strings.ReplaceAll(base64.StdEncoding.EncodeToString(canonWant), "=", "") + `"}`,
	}
	for i, bad := range negatives {
		if _, _, _, err := txncodec.DecodeClientTxnEnvelope([]byte(bad), lim); err == nil {
			t.Fatalf("negative grammar case %d unexpectedly passed: %s", i, bad)
		}
	}
}

func FuzzDecodeClientTxnEnvelope(f *testing.F) {
	lim := model.DefaultLimits()
	cmd := model.UserCommand{
		ClientID:  model.ClientID{1},
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("a"), []byte("1"))},
	}
	if b, err := txncodec.EncodeStructuredClientTxn(cmd, "f", lim); err == nil {
		f.Add(b)
	}
	f.Add([]byte(`{"protocol_version":1,"command_b64":"` + base64.StdEncoding.EncodeToString([]byte("VDBC")) + `"}`))
	f.Add([]byte(`{}`))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 65536 {
			return
		}
		_, _, _, _ = txncodec.DecodeClientTxnEnvelope(data, lim)
	})
}
