package tests

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/internal/storage/journal"
	"veritydb/internal/testkit"
	"veritydb/pkg/protocol"
)

func TestLocalCLIWorkflow(t *testing.T) {
	_, bins := buildBinaries(t)
	ctl := bins["verityctl"]
	storeDir := filepath.Join(t.TempDir(), "local-cli-db")

	// 1. local init
	out, errOut, code := runSubprocess(t, ctl, "local", "init", "--dir", storeDir, "--json")
	if code != 0 || errOut != "" {
		t.Fatalf("local init failed: code=%d stderr=%q stdout=%q", code, errOut, out)
	}
	var initResp map[string]any
	if err := json.Unmarshal([]byte(out), &initResp); err != nil {
		t.Fatalf("init JSON invalid: %v", err)
	}
	if initResp["status"] != "initialized" || initResp["applied_index"] != "0" || initResp["authority"] != "local_single_node_wal" {
		t.Fatalf("unexpected init resp: %+v", initResp)
	}
	storeID := initResp["store_id"].(string)

	// 2. local put ("a" = "x")
	out, errOut, code = runSubprocess(t, ctl, "local", "put", "--dir", storeDir, "--key", "a", "--value", "x", "--json")
	if code != 0 || errOut != "" {
		t.Fatalf("local put failed: code=%d stderr=%q", code, errOut)
	}
	var putResp map[string]any
	_ = json.Unmarshal([]byte(out), &putResp)
	if putResp["index"] != "1" || putResp["kind"] != "PUT" {
		t.Fatalf("unexpected put resp: %+v", putResp)
	}

	// 3. local get ("a")
	out, _, code = runSubprocess(t, ctl, "local", "get", "--dir", storeDir, "--key", "a", "--json")
	if code != 0 {
		t.Fatalf("local get failed: code=%d", code)
	}
	var getResp map[string]any
	_ = json.Unmarshal([]byte(out), &getResp)
	if getResp["found"] != true || getResp["value_b64"] != base64.StdEncoding.EncodeToString([]byte("x")) || getResp["mutation_index"] != "1" {
		t.Fatalf("unexpected get resp: %+v", getResp)
	}

	// 4. local put overwrite ("a" = "y") + binary key 0x00ff with empty value via base64
	_, _, code = runSubprocess(t, ctl, "local", "put", "--dir", storeDir, "--key", "a", "--value", "y", "--json")
	if code != 0 {
		t.Fatalf("overwrite failed: code=%d", code)
	}
	binKeyB64 := base64.StdEncoding.EncodeToString([]byte{0x00, 0xff})
	out, errOut, code = runSubprocess(t, ctl, "local", "put", "--dir", storeDir, "--key-b64", binKeyB64, "--value-b64", "", "--json")
	if code != 0 || errOut != "" {
		t.Fatalf("binary put empty value failed: code=%d stderr=%q", code, errOut)
	}

	// 5. local delete ("a") + get missing
	out, _, code = runSubprocess(t, ctl, "local", "delete", "--dir", storeDir, "--key", "a", "--json")
	if code != 0 {
		t.Fatalf("delete failed: code=%d", code)
	}
	out, _, code = runSubprocess(t, ctl, "local", "get", "--dir", storeDir, "--key", "a", "--json")
	if code != 0 {
		t.Fatalf("get missing failed: code=%d", code)
	}
	var missResp map[string]any
	_ = json.Unmarshal([]byte(out), &missResp)
	if missResp["found"] != false || missResp["index"] != "4" {
		t.Fatalf("unexpected missing get resp: %+v", missResp)
	}

	// Get binary key -> found=true, value_b64="", mutation_index="3"
	out, _, code = runSubprocess(t, ctl, "local", "get", "--dir", storeDir, "--key-b64", binKeyB64, "--json")
	if code != 0 {
		t.Fatalf("get binary failed: code=%d", code)
	}
	var binGet map[string]any
	_ = json.Unmarshal([]byte(out), &binGet)
	if binGet["found"] != true || binGet["value_b64"] != "" || binGet["mutation_index"] != "3" {
		t.Fatalf("unexpected binary get resp: %+v", binGet)
	}

	// 6. local status, export, and verify
	out, _, code = runSubprocess(t, ctl, "local", "status", "--dir", storeDir, "--json")
	if code != 0 {
		t.Fatalf("local status failed: code=%d", code)
	}
	var stResp map[string]any
	_ = json.Unmarshal([]byte(out), &stResp)
	if stResp["applied_index"] != "4" || stResp["store_id"] != storeID || stResp["healthy"] != true {
		t.Fatalf("unexpected status resp: %+v", stResp)
	}

	out, _, code = runSubprocess(t, ctl, "local", "export", "--dir", storeDir, "--json")
	if code != 0 {
		t.Fatalf("local export failed: code=%d", code)
	}
	var expResp map[string]any
	_ = json.Unmarshal([]byte(out), &expResp)
	if expResp["domain"] != storage.DiagnosticMagic || expResp["applied_index"] != "4" {
		t.Fatalf("unexpected export resp: %+v", expResp)
	}

	out, _, code = runSubprocess(t, ctl, "local", "verify", "--dir", storeDir, "--expected-id", storeID, "--json")
	if code != 0 {
		t.Fatalf("local verify failed: code=%d", code)
	}
	var verResp map[string]any
	_ = json.Unmarshal([]byte(out), &verResp)
	if verResp["scan_status"] != string(journal.ScanCleanEOF) || verResp["valid_records"] != "4" || verResp["read_only"] != true {
		t.Fatalf("unexpected verify resp: %+v", verResp)
	}
	if verResp["prefix_digest_sha256"] != expResp["sha256"] {
		t.Fatalf("verify digest %v != export digest %v", verResp["prefix_digest_sha256"], expResp["sha256"])
	}
}

func TestLocalCLIInvalidAndUncertain(t *testing.T) {
	_, bins := buildBinaries(t)
	ctl := bins["verityctl"]
	base := t.TempDir()
	storeDir := filepath.Join(base, "db")

	_, _, code := runSubprocess(t, ctl, "local", "init", "--dir", storeDir, "--json")
	if code != 0 {
		t.Fatalf("init failed: %d", code)
	}
	_, _, code = runSubprocess(t, ctl, "local", "put", "--dir", storeDir, "--key", "k1", "--value", "v1", "--json")
	if code != 0 {
		t.Fatalf("put failed: %d", code)
	}
	walPath := filepath.Join(storeDir, "local.wal")
	beforeWAL, _ := os.ReadFile(walPath)

	// Also create a small-limit store (max-key-bytes=16) for subprocess oversized-key check within OS argv limits.
	smallDir := filepath.Join(base, "small-db")
	_, _, code = runSubprocess(t, ctl, "local", "init", "--dir", smallDir, "--max-key-bytes", "16", "--json")
	if code != 0 {
		t.Fatalf("small init failed: %d", code)
	}

	badCases := []struct {
		name string
		args []string
		want int
	}{
		{"empty_key", []string{"local", "put", "--dir", storeDir, "--key", "", "--value", "v", "--json"}, 2},
		{"missing_value_flag", []string{"local", "put", "--dir", storeDir, "--key", "k", "--json"}, 2},
		{"conflicting_key_flags", []string{"local", "get", "--dir", storeDir, "--key", "k", "--key-b64", "aw==", "--json"}, 2},
		{"conflicting_val_flags", []string{"local", "put", "--dir", storeDir, "--key", "k", "--value", "v", "--value-b64", "dg==", "--json"}, 2},
		{"noncanonical_b64", []string{"local", "put", "--dir", storeDir, "--key-b64", "YQ", "--value", "v", "--json"}, 2},
		{"oversized_b64_key_persisted_limit", []string{"local", "put", "--dir", smallDir, "--key-b64", base64.StdEncoding.EncodeToString(bytes.Repeat([]byte("a"), 20)), "--value", "v", "--json"}, 2},
		{"nonexistent_dir_verify", []string{"local", "verify", "--dir", filepath.Join(base, "nope"), "--json"}, 1},
		{"reinit_existing_dir", []string{"local", "init", "--dir", storeDir, "--json"}, 1},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			out, errOut, got := runSubprocess(t, ctl, tc.args...)
			if got != tc.want || strings.TrimSpace(out) != "" {
				t.Fatalf("%s: code=%d (want %d) stdout=%q stderr=%q", tc.name, got, tc.want, out, errOut)
			}
			if tc.name == "nonexistent_dir_verify" {
				var vErr struct {
					Error protocol.ErrorEnvelope `json:"error"`
				}
				if err := json.Unmarshal([]byte(errOut), &vErr); err != nil || vErr.Error.Code != model.ErrNotFound {
					t.Fatalf("%s: invalid verify stderr JSON %q: %v", tc.name, errOut, err)
				}
				return
			}
			var env protocol.ErrorEnvelope
			if err := json.Unmarshal([]byte(errOut), &env); err != nil || env.Code == "" {
				t.Fatalf("%s: invalid stderr JSON %q: %v", tc.name, errOut, err)
			}
		})
	}
	afterWAL, _ := os.ReadFile(walPath)
	if !bytes.Equal(beforeWAL, afterWAL) {
		t.Fatal("invalid CLI invocations mutated local.wal")
	}

	// Verify on corrupt file fails nonzero without modifying bytes
	corruptBytes := append([]byte(nil), beforeWAL...)
	corruptBytes[len(corruptBytes)-1] ^= 0xff
	_ = os.WriteFile(walPath, corruptBytes, 0o600)
	_, errOut, code := runSubprocess(t, ctl, "local", "verify", "--dir", storeDir, "--json")
	if code == 0 {
		t.Fatalf("verify on corrupt file returned exit 0")
	}
	if !strings.Contains(errOut, "CORRUPT") {
		t.Fatalf("verify stderr missing CORRUPT classification: %q", errOut)
	}
	afterVerify, _ := os.ReadFile(walPath)
	if !bytes.Equal(corruptBytes, afterVerify) {
		t.Fatal("verify mutated corrupt WAL")
	}
}

func TestLocalCLICapabilitiesAndRegressions(t *testing.T) {
	_, bins := buildBinaries(t)

	// verityctl capabilities lists local commands as supported and distributed/txn as unsupported
	out, _, code := runSubprocess(t, bins["verityctl"], "capabilities", "--json")
	if code != 0 {
		t.Fatalf("capabilities exit %d", code)
	}
	var caps protocol.Capabilities
	if err := json.Unmarshal([]byte(out), &caps); err != nil {
		t.Fatal(err)
	}
	joinedSup := strings.Join(caps.SupportedCommands, ",")
	if !strings.Contains(joinedSup, "local init") || !strings.Contains(joinedSup, "local verify") ||
		!strings.Contains(joinedSup, "local txn") || !strings.Contains(joinedSup, "local upgrade") ||
		!strings.Contains(joinedSup, "session init") || !strings.Contains(joinedSup, "session resume") ||
		!strings.Contains(joinedSup, "client read-v2") {
		t.Fatalf("capabilities missing local/session/read-v2 commands: %+v", caps.SupportedCommands)
	}
	joinedUnsup := strings.Join(caps.UnsupportedCapabilities, ",")
	if !strings.Contains(joinedUnsup, "Phase 13") {
		t.Fatalf("capabilities missing Phase 13+ unsupported disclosures: %+v", caps.UnsupportedCapabilities)
	}

	// Top-level distributed CLI commands now route through pkg/client and reject missing flags with exit 2.
	for _, args := range [][]string{
		{"transfer", "--json"},
		{"txn", "--json"},
		{"put", "--json"},
		{"get", "--json"},
		{"get-many", "--json"},
	} {
		out, _, code := runSubprocess(t, bins["verityctl"], args...)
		if code != 2 {
			t.Fatalf("verityctl %v: expected exit 2 validation error, got code=%d stdout=%q", args, code, out)
		}
		var env struct {
			Category string `json:"category"`
			Code     string `json:"code"`
		}
		if err := json.Unmarshal([]byte(out), &env); err != nil || env.Category != "VALIDATION_ERROR" {
			t.Fatalf("verityctl %v expected JSON VALIDATION_ERROR on stdout, got %q (%v)", args, out, err)
		}
	}

	// Deferred verityd start and veritycluster partition still refuse with ERR_NOT_IMPLEMENTED.
	for _, tc := range []struct {
		bin string
		sub string
	}{
		{"verityd", "start"},
		{"veritycluster", "partition"},
	} {
		bin := tc.bin
		sub := tc.sub
		_, errOut, code := runSubprocess(t, bins[bin], sub, "--json")
		if code != 1 {
			t.Fatalf("%s %s exited %d, want 1", bin, sub, code)
		}
		var env protocol.ErrorEnvelope
		if err := json.Unmarshal([]byte(errOut), &env); err != nil || env.Code != model.ErrNotImplemented {
			t.Fatalf("%s %s expected ERR_NOT_IMPLEMENTED, got %q", bin, sub, errOut)
		}
	}
	_ = testkit.NewGenerator(1)
}
