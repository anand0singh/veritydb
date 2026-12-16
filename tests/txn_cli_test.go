package tests

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/pkg/protocol"
)

func decodeInt64ItemB64(t *testing.T, item map[string]any) int64 {
	t.Helper()
	b64, ok := item["value_b64"].(string)
	if !ok {
		t.Fatalf("missing value_b64 in item %+v", item)
	}
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		t.Fatalf("decode value_b64 %q: %v", b64, err)
	}
	v, err := model.DecodeInt64(raw)
	if err != nil {
		t.Fatalf("DecodeInt64(%x): %v", raw, err)
	}
	return v
}

// Covers P04-INT-01 & P04-INT-02: End-to-end verityctl local txn workflow using sample JSON fixtures,
// exit 0 (OK + assertion-only), exit 3 (durable ASSERTION_FAILED rejection), exit 2 (duplicate-key JSON),
// historical boundary queries, history export, and reopen.
func TestPhase04CLITransferAndRejectionWorkflow(t *testing.T) {
	_, bins := buildBinaries(t)
	ctl := bins["verityctl"]
	storeDir := filepath.Join(t.TempDir(), "p04-cli-db")

	sampleDir := filepath.Join("..", "configs", "transactions")
	xferJSON := filepath.Join(sampleDir, "transfer.example.json")
	assertOnlyJSON := filepath.Join(sampleDir, "assertion_only.example.json")
	rejectJSON := filepath.Join(sampleDir, "business_rejection.example.json")
	invalidDupJSON := filepath.Join(sampleDir, "invalid_duplicate_mut.example.json")

	mustOK := func(args ...string) string {
		t.Helper()
		out, errOut, code := runSubprocess(t, ctl, args...)
		if code != 0 || errOut != "" {
			t.Fatalf("verityctl %v failed: code=%d stderr=%q stdout=%q", args, code, errOut, out)
		}
		return out
	}

	// 1. Initialize default VDBLOC02 store and seed accounts: acct/A=1000, acct/B=300
	initOut := mustOK("local", "init", "--dir", storeDir, "--json")
	var initMap map[string]any
	if err := json.Unmarshal([]byte(initOut), &initMap); err != nil {
		t.Fatal(err)
	}
	if initMap["format_version"] != float64(2) || initMap["supports_transactions"] != true {
		t.Fatalf("default init should be VDBLOC02: %+v", initMap)
	}

	aInitB64 := base64.StdEncoding.EncodeToString(model.EncodeInt64(1000))
	bInitB64 := base64.StdEncoding.EncodeToString(model.EncodeInt64(300))
	mustOK("local", "put", "--dir", storeDir, "--key", "acct/A", "--value-b64", aInitB64, "--json")
	mustOK("local", "put", "--dir", storeDir, "--key", "acct/B", "--value-b64", bInitB64, "--json")

	// 2. Execute atomic transfer 125 (1000,300 -> 875,425) -> exit 0
	outTx1 := mustOK("local", "txn", "--dir", storeDir, "--file", xferJSON, "--json")
	var tx1 protocol.TxnResultDTO
	if err := json.Unmarshal([]byte(outTx1), &tx1); err != nil {
		t.Fatalf("parse tx1 JSON: %v (raw=%q)", err, outTx1)
	}
	if tx1.Status != "ok" || tx1.Code != model.ResultOK || tx1.OutcomeVersion != 3 ||
		tx1.HasFailure || tx1.EffectiveChanges != 2 || !tx1.NotDeduplicatedPhase4 {
		t.Fatalf("unexpected tx1 DTO: %+v", tx1)
	}

	// 3. Assertion-only transaction (checks acct/B == 425) -> exit 0, outcome_version=4, effective_changes=0
	outTx2 := mustOK("local", "txn", "--dir", storeDir, "--file", assertOnlyJSON, "--json")
	var tx2 protocol.TxnResultDTO
	if err := json.Unmarshal([]byte(outTx2), &tx2); err != nil {
		t.Fatal(err)
	}
	if tx2.Status != "ok" || tx2.Code != model.ResultOK || tx2.OutcomeVersion != 4 ||
		tx2.HasFailure || tx2.EffectiveChanges != 0 {
		t.Fatalf("unexpected assertion-only DTO: %+v", tx2)
	}

	// 4. Deterministic business rejection (acct/A >= 1000 fails when 875) -> exit 3, empty stderr, durable version 5
	outRej, errRej, codeRej := runSubprocess(t, ctl, "local", "txn", "--dir", storeDir, "--file", rejectJSON, "--json")
	if codeRej != 3 || errRej != "" {
		t.Fatalf("expected exit 3 & empty stderr on ASSERTION_FAILED, got code=%d stderr=%q stdout=%q", codeRej, errRej, outRej)
	}
	var txRej protocol.TxnResultDTO
	if err := json.Unmarshal([]byte(outRej), &txRej); err != nil {
		t.Fatal(err)
	}
	if txRej.Status != "rejected" || txRej.Code != model.ResultAssertionFailed || txRej.OutcomeVersion != 5 ||
		!txRej.HasFailure || txRej.Failure == nil || txRej.Failure.Section != "ASSERTION" || txRej.Failure.Index != 0 || txRej.EffectiveChanges != 0 {
		t.Fatalf("unexpected business rejection DTO: %+v", txRej)
	}

	// 5. Structural admission error (duplicate mutation keys in JSON) -> exit 2, empty stdout, WAL untouched
	walBeforeInvalid, err := os.ReadFile(filepath.Join(storeDir, "local.wal"))
	if err != nil {
		t.Fatal(err)
	}
	outInv, errInv, codeInv := runSubprocess(t, ctl, "local", "txn", "--dir", storeDir, "--file", invalidDupJSON, "--json")
	if codeInv != 2 || strings.TrimSpace(outInv) != "" {
		t.Fatalf("expected exit 2 & empty stdout on invalid duplicate mut JSON, got code=%d out=%q err=%q", codeInv, outInv, errInv)
	}
	var errEnv protocol.ErrorEnvelope
	if err := json.Unmarshal([]byte(errInv), &errEnv); err != nil || errEnv.Code != model.ErrInvalidCommand {
		t.Fatalf("expected ERR_INVALID_COMMAND envelope on stderr, got %q", errInv)
	}
	// Also reject literal duplicate JSON keys before touching store!
	dupRawJSON := filepath.Join(t.TempDir(), "dup_raw_key.json")
	_ = os.WriteFile(dupRawJSON, []byte(`{"client_id":"00112233445566778899aabbccddeeff","sequence":"1","sequence":"2","assertions":[],"mutations":[{"kind":"DELETE","key":"acct/A"}]}`), 0o600)
	outDupRaw, errDupRaw, codeDupRaw := runSubprocess(t, ctl, "local", "txn", "--dir", storeDir, "--file", dupRawJSON, "--json")
	if codeDupRaw != 2 || strings.TrimSpace(outDupRaw) != "" || errDupRaw == "" {
		t.Fatalf("duplicate JSON key should fail exit 2: code=%d out=%q err=%q", codeDupRaw, outDupRaw, errDupRaw)
	}

	walAfterInvalid, _ := os.ReadFile(filepath.Join(storeDir, "local.wal"))
	if !bytes.Equal(walBeforeInvalid, walAfterInvalid) {
		t.Fatal("invalid exit-2 CLI txn invocations modified local.wal")
	}

	// 6. Boundary checks with get-many at 2 (pre-transfer), 3 (post-transfer), 4, 5 (post-rejection)
	checkBalancesAt := func(ver string, wantA, wantB int64, wantMutA, wantMutB string) {
		t.Helper()
		args := []string{"local", "get-many", "--dir", storeDir, "--key", "acct/A", "--key", "acct/B", "--json"}
		if ver != "" {
			args = append(args, "--at-version", ver)
		}
		out := mustOK(args...)
		var gm struct {
			SnapshotVersion string           `json:"snapshot_version"`
			Items           []map[string]any `json:"items"`
		}
		if err := json.Unmarshal([]byte(out), &gm); err != nil || len(gm.Items) != 2 {
			t.Fatalf("parse get-many: %v raw=%q", err, out)
		}
		gotA := decodeInt64ItemB64(t, gm.Items[0])
		gotB := decodeInt64ItemB64(t, gm.Items[1])
		if gotA != wantA || gotB != wantB || gm.Items[0]["mutation_index"] != wantMutA || gm.Items[1]["mutation_index"] != wantMutB {
			t.Fatalf("at %q: A=%d@%v B=%d@%v want A=%d@%s B=%d@%s",
				gm.SnapshotVersion, gotA, gm.Items[0]["mutation_index"], gotB, gm.Items[1]["mutation_index"],
				wantA, wantMutA, wantB, wantMutB)
		}
	}
	checkBalancesAt("2", 1000, 300, "1", "2")
	checkBalancesAt("3", 875, 425, "3", "3")
	checkBalancesAt("4", 875, 425, "3", "3")
	checkBalancesAt("5", 875, 425, "3", "3")
	checkBalancesAt("", 875, 425, "3", "3")

	// 7. History export, verify, and fresh Go OpenLocal agreement
	outHist := mustOK("local", "export", "--dir", storeDir, "--history", "--json")
	var histMap map[string]any
	if err := json.Unmarshal([]byte(outHist), &histMap); err != nil {
		t.Fatal(err)
	}
	if histMap["domain"] != storage.HistoryMagic || histMap["boundary_version"] != "5" {
		t.Fatalf("unexpected CLI history export: %+v", histMap)
	}
	outVer := mustOK("local", "verify", "--dir", storeDir, "--json")
	var verMap map[string]any
	_ = json.Unmarshal([]byte(outVer), &verMap)
	if verMap["scan_status"] != "CLEAN_EOF" || verMap["last_valid_index"] != "5" ||
		verMap["format_version"] != float64(2) || verMap["supports_transactions"] != true ||
		verMap["prefix_history_digest_sha256"] != histMap["sha256"] {
		t.Fatalf("unexpected CLI verify output: %+v", verMap)
	}

	s, rep, err := storage.OpenLocal(storeDir, storage.LocalOptions{})
	if err != nil || rep.AppliedIndex != 5 || rep.RepairedTail {
		t.Fatalf("fresh OpenLocal after CLI workflow failed: rep=%+v err=%v", rep, err)
	}
	expH, _ := s.ExportHistory()
	_ = s.Close()
	if hex.EncodeToString(expH.SHA256[:]) != histMap["sha256"] {
		t.Fatalf("reopened history digest %x != CLI digest %v", expH.SHA256, histMap["sha256"])
	}
}

// Covers P04-INT-07: Legacy v1 CLI init -> primitive put works -> local txn refuses with ERR_UPGRADE_REQUIRED ->
// local upgrade succeeds -> idempotent repeat returns ALREADY_V2 -> local txn succeeds cleanly.
func TestPhase04CLIV1UpgradeAndTxnWorkflow(t *testing.T) {
	_, bins := buildBinaries(t)
	ctl := bins["verityctl"]
	storeDir := filepath.Join(t.TempDir(), "p04-v1-upgrade-db")
	xferJSON := filepath.Join("..", "configs", "transactions", "transfer.example.json")

	mustOK := func(args ...string) string {
		t.Helper()
		out, errOut, code := runSubprocess(t, ctl, args...)
		if code != 0 || errOut != "" {
			t.Fatalf("verityctl %v failed: code=%d stderr=%q stdout=%q", args, code, errOut, out)
		}
		return out
	}

	// 1. Initialize legacy VDBLOC01 store
	initOut := mustOK("local", "init", "--dir", storeDir, "--format-version", "1", "--json")
	var initMap map[string]any
	_ = json.Unmarshal([]byte(initOut), &initMap)
	if initMap["format_version"] != float64(1) || initMap["supports_transactions"] != false {
		t.Fatalf("expected v1 init metadata: %+v", initMap)
	}

	// 2. Primitive puts work on v1
	mustOK("local", "put", "--dir", storeDir, "--key", "acct/A", "--value-b64", base64.StdEncoding.EncodeToString(model.EncodeInt64(1000)), "--json")
	mustOK("local", "put", "--dir", storeDir, "--key", "acct/B", "--value-b64", base64.StdEncoding.EncodeToString(model.EncodeInt64(300)), "--json")

	// 3. local txn on v1 MUST fail with ERR_UPGRADE_REQUIRED and zero WAL mutation
	walV1Before, _ := os.ReadFile(filepath.Join(storeDir, "local.wal"))
	outRef, errRef, codeRef := runSubprocess(t, ctl, "local", "txn", "--dir", storeDir, "--file", xferJSON, "--json")
	if codeRef != 1 || strings.TrimSpace(outRef) != "" {
		t.Fatalf("expected exit 1 & empty stdout on v1 txn refusal, got code=%d out=%q err=%q", codeRef, outRef, errRef)
	}
	var refEnv protocol.ErrorEnvelope
	if err := json.Unmarshal([]byte(errRef), &refEnv); err != nil || refEnv.Code != model.ErrUpgradeRequired {
		t.Fatalf("expected ERR_UPGRADE_REQUIRED, got %q", errRef)
	}
	walV1After, _ := os.ReadFile(filepath.Join(storeDir, "local.wal"))
	if !bytes.Equal(walV1Before, walV1After) {
		t.Fatal("refused v1 local txn mutated local.wal")
	}

	// 4. Explicit local upgrade -> UPGRADED
	upOut := mustOK("local", "upgrade", "--dir", storeDir, "--json")
	var upMap map[string]any
	if err := json.Unmarshal([]byte(upOut), &upMap); err != nil {
		t.Fatal(err)
	}
	if upMap["outcome"] != "UPGRADED" || upMap["already_upgraded"] != false ||
		upMap["previous_format_version"] != float64(1) || upMap["new_format_version"] != float64(2) ||
		upMap["applied_index"] != "2" {
		t.Fatalf("unexpected local upgrade JSON output: %+v", upMap)
	}

	// Verify suffix bytes preserved verbatim
	walUpgraded, _ := os.ReadFile(filepath.Join(storeDir, "local.wal"))
	if len(walUpgraded) != len(walV1Before) || !bytes.Equal(walUpgraded[64:], walV1Before[64:]) {
		t.Fatal("CLI upgrade altered suffix bytes after 64B header")
	}

	// 5. Idempotent second upgrade -> ALREADY_V2
	upOut2 := mustOK("local", "upgrade", "--dir", storeDir, "--json")
	var upMap2 map[string]any
	_ = json.Unmarshal([]byte(upOut2), &upMap2)
	if upMap2["outcome"] != "ALREADY_V2" || upMap2["already_upgraded"] != true || upMap2["applied_index"] != "2" {
		t.Fatalf("unexpected repeat local upgrade JSON output: %+v", upMap2)
	}
	walUpgraded2, _ := os.ReadFile(filepath.Join(storeDir, "local.wal"))
	if !bytes.Equal(walUpgraded, walUpgraded2) {
		t.Fatal("repeat local upgrade modified WAL")
	}

	// 6. Post-upgrade local status and local txn succeed cleanly
	stOut := mustOK("local", "status", "--dir", storeDir, "--json")
	var stMap map[string]any
	_ = json.Unmarshal([]byte(stOut), &stMap)
	if stMap["format_version"] != float64(2) || stMap["supports_transactions"] != true {
		t.Fatalf("post-upgrade status unexpected: %+v", stMap)
	}

	txOut := mustOK("local", "txn", "--dir", storeDir, "--file", xferJSON, "--json")
	var tx protocol.TxnResultDTO
	_ = json.Unmarshal([]byte(txOut), &tx)
	if tx.Code != model.ResultOK || tx.OutcomeVersion != 3 || tx.EffectiveChanges != 2 {
		t.Fatalf("post-upgrade local txn failed: %+v", tx)
	}

	gmOut := mustOK("local", "get-many", "--dir", storeDir, "--key", "acct/A", "--key", "acct/B", "--json")
	var gm struct {
		Items []map[string]any `json:"items"`
	}
	_ = json.Unmarshal([]byte(gmOut), &gm)
	if decodeInt64ItemB64(t, gm.Items[0]) != 875 || decodeInt64ItemB64(t, gm.Items[1]) != 425 {
		t.Fatalf("post-upgrade balances mismatch: %+v", gm.Items)
	}
}

// Covers P04-INT-08: Explicit pre-Phase-08 non-deduplication behavior via CLI on an isolated disposable fixture.
func TestPhase04CLINonDeduplicatedResubmission(t *testing.T) {
	_, bins := buildBinaries(t)
	ctl := bins["verityctl"]
	storeDir := filepath.Join(t.TempDir(), "p04-nondedup-db")

	xferJSON := filepath.Join("..", "configs", "transactions", "transfer.example.json")

	mustOK := func(args ...string) string {
		t.Helper()
		out, errOut, code := runSubprocess(t, ctl, args...)
		if code != 0 || errOut != "" {
			t.Fatalf("verityctl %v failed: code=%d stderr=%q stdout=%q", args, code, errOut, out)
		}
		return out
	}

	mustOK("local", "init", "--dir", storeDir, "--json")
	mustOK("local", "put", "--dir", storeDir, "--key", "acct/A", "--value-b64", base64.StdEncoding.EncodeToString(model.EncodeInt64(1000)), "--json")
	mustOK("local", "put", "--dir", storeDir, "--key", "acct/B", "--value-b64", base64.StdEncoding.EncodeToString(model.EncodeInt64(300)), "--json")

	// Submit exact same (ClientID, Sequence) transfer.example.json (125) TWICE: both execute independently!
	out1 := mustOK("local", "txn", "--dir", storeDir, "--file", xferJSON, "--json")
	out2 := mustOK("local", "txn", "--dir", storeDir, "--file", xferJSON, "--json")

	var d1, d2 protocol.TxnResultDTO
	_ = json.Unmarshal([]byte(out1), &d1)
	_ = json.Unmarshal([]byte(out2), &d2)
	if d1.OutcomeVersion != 3 || d2.OutcomeVersion != 4 || !d1.NotDeduplicatedPhase4 || !d2.NotDeduplicatedPhase4 {
		t.Fatalf("expected non-dedup sequential execution at v3 & v4: d1=%+v d2=%+v", d1, d2)
	}

	gmOut := mustOK("local", "get-many", "--dir", storeDir, "--key", "acct/A", "--key", "acct/B", "--json")
	var gm struct {
		Items []map[string]any `json:"items"`
	}
	_ = json.Unmarshal([]byte(gmOut), &gm)
	if decodeInt64ItemB64(t, gm.Items[0]) != 750 || decodeInt64ItemB64(t, gm.Items[1]) != 550 {
		t.Fatalf("expected 1000-250=750 and 300+250=550 without deduplication: %+v", gm.Items)
	}

	// Second demonstration: repeated 600 transfer with identical (cid, seq) succeeds at v5,
	// then re-evaluates against v5 (150 < 600) and durably rejects ASSERTION_FAILED (exit 3) at v6!
	bigXferPath := filepath.Join(t.TempDir(), "big_xfer.json")
	_ = os.WriteFile(bigXferPath, []byte(`{
		"client_id": "ffeeddccbbaa99887766554433221100",
		"sequence": "9",
		"assertions": [{"kind": "INTEGER_AT_LEAST", "key": "acct/A", "int_value": "600"}],
		"mutations": [
			{"kind": "ADD_INT64", "key": "acct/A", "delta": "-600"},
			{"kind": "ADD_INT64", "key": "acct/B", "delta": "600"}
		]
	}`), 0o600)

	out5 := mustOK("local", "txn", "--dir", storeDir, "--file", bigXferPath, "--json")
	var d5 protocol.TxnResultDTO
	_ = json.Unmarshal([]byte(out5), &d5)
	if d5.Code != model.ResultOK || d5.OutcomeVersion != 5 {
		t.Fatalf("unexpected v5 result: %+v", d5)
	}

	out6, err6, code6 := runSubprocess(t, ctl, "local", "txn", "--dir", storeDir, "--file", bigXferPath, "--json")
	if code6 != 3 || err6 != "" {
		t.Fatalf("expected exit 3 on second 600 transfer (non-dedup), got code=%d stderr=%q out=%q", code6, err6, out6)
	}
	var d6 protocol.TxnResultDTO
	_ = json.Unmarshal([]byte(out6), &d6)
	if d6.Code != model.ResultAssertionFailed || d6.OutcomeVersion != 6 || !d6.NotDeduplicatedPhase4 {
		t.Fatalf("unexpected v6 rejection DTO: %+v", d6)
	}
}
