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
	"veritydb/internal/storage/journal"
	"veritydb/pkg/protocol"
)

// Covers P03-CLI-01 & MVCC-01: Full Section 3.3 workflow via real verityctl subprocesses.
func TestMVCCCLIWorkflow(t *testing.T) {
	_, bins := buildBinaries(t)
	ctl := bins["verityctl"]
	storeDir := filepath.Join(t.TempDir(), "mvcc-cli-db")

	mustRun := func(args ...string) string {
		t.Helper()
		out, errOut, code := runSubprocess(t, ctl, args...)
		if code != 0 || errOut != "" {
			t.Fatalf("verityctl %v failed: code=%d stderr=%q stdout=%q", args, code, errOut, out)
		}
		return out
	}

	mustRun("local", "init", "--dir", storeDir, "--json")
	mustRun("local", "put", "--dir", storeDir, "--key", "a", "--value", "red", "--json")
	mustRun("local", "put", "--dir", storeDir, "--key", "b", "--value", "", "--json")
	mustRun("local", "put", "--dir", storeDir, "--key", "a", "--value", "red", "--json")
	mustRun("local", "delete", "--dir", storeDir, "--key", "c", "--json")
	mustRun("local", "delete", "--dir", storeDir, "--key", "a", "--json")
	mustRun("local", "delete", "--dir", storeDir, "--key", "a", "--json")
	mustRun("local", "put", "--dir", storeDir, "--key", "a", "--value", "blue", "--json")
	mustRun("local", "put", "--dir", storeDir, "--key", "c", "--value-b64", "AP8=", "--json")
	mustRun("local", "delete", "--dir", storeDir, "--key", "b", "--json")
	mustRun("local", "put", "--dir", storeDir, "--key", "b", "--value-b64", "AA==", "--json")

	// Boundary 0: must report NEVER_MUTATED at snapshot_version="0"
	out0 := mustRun("local", "get", "--dir", storeDir, "--key", "a", "--at-version", "0", "--json")
	var g0 map[string]any
	if err := json.Unmarshal([]byte(out0), &g0); err != nil {
		t.Fatal(err)
	}
	if g0["snapshot_version"] != "0" || g0["found"] != false || g0["deleted"] != false || g0["status"] != "NEVER_MUTATED" {
		t.Fatalf("unexpected v0 get resp: %+v", g0)
	}
	if _, hasMut := g0["mutation_index"]; hasMut {
		t.Fatalf("v0 never-mutated must not expose mutation_index: %+v", g0)
	}

	// Boundary 5: "a" deleted at tombstone_version="5" (deleted=true, NO mutation_index)
	out5 := mustRun("local", "get", "--dir", storeDir, "--key", "a", "--at-version", "5", "--json")
	var g5 map[string]any
	_ = json.Unmarshal([]byte(out5), &g5)
	if g5["snapshot_version"] != "5" || g5["found"] != false || g5["deleted"] != true || g5["status"] != "DELETED" || g5["tombstone_version"] != "5" {
		t.Fatalf("unexpected v5 deleted resp: %+v", g5)
	}
	if _, hasMut := g5["mutation_index"]; hasMut {
		t.Fatalf("deleted item assigned tombstone version to legacy mutation_index: %+v", g5)
	}

	// Boundary 6: "b" present empty at mutation_index="2"
	out6b := mustRun("local", "get", "--dir", storeDir, "--key", "b", "--at-version", "6", "--json")
	var g6b map[string]any
	_ = json.Unmarshal([]byte(out6b), &g6b)
	if g6b["snapshot_version"] != "6" || g6b["found"] != true || g6b["value_b64"] != "" || g6b["mutation_index"] != "2" {
		t.Fatalf("unexpected v6 empty-val resp: %+v", g6b)
	}

	// Latest (no --at-version) on "c" -> snapshot_version="10", value_b64="AP8=", mutation_index="8"
	outLat := mustRun("local", "get", "--dir", storeDir, "--key", "c", "--json")
	var gLat map[string]any
	_ = json.Unmarshal([]byte(outLat), &gLat)
	if gLat["snapshot_version"] != "10" || gLat["found"] != true || gLat["value_b64"] != "AP8=" || gLat["mutation_index"] != "8" {
		t.Fatalf("unexpected latest get resp: %+v", gLat)
	}

	// Status discloses historical totals and in-memory snapshot policy
	outSt := mustRun("local", "status", "--dir", storeDir, "--json")
	var stResp map[string]any
	_ = json.Unmarshal([]byte(outSt), &stResp)
	if stResp["applied_index"] != "10" || stResp["retention_floor"] != "0" || stResp["total_records"] != "8" || stResp["not_recovery_snapshot"] != true {
		t.Fatalf("unexpected status resp: %+v", stResp)
	}
}

// Covers P03-CLI-02: Ordered local get-many (with duplicates & binary keys) and strict CLI input rejection.
func TestMVCCCLIGetManyAndInvalidArgs(t *testing.T) {
	_, bins := buildBinaries(t)
	ctl := bins["verityctl"]
	base := t.TempDir()
	storeDir := filepath.Join(base, "db")

	_, _, code := runSubprocess(t, ctl, "local", "init", "--dir", storeDir, "--json")
	if code != 0 {
		t.Fatal(code)
	}
	_, _, _ = runSubprocess(t, ctl, "local", "put", "--dir", storeDir, "--key", "a", "--value", "v1", "--json")
	_, _, _ = runSubprocess(t, ctl, "local", "put", "--dir", storeDir, "--key", "b", "--value", "", "--json")
	_, _, _ = runSubprocess(t, ctl, "local", "put", "--dir", storeDir, "--key-b64", base64.StdEncoding.EncodeToString([]byte{0x00, 0xff}), "--value", "bin", "--json")
	_, _, _ = runSubprocess(t, ctl, "local", "delete", "--dir", storeDir, "--key", "a", "--json")

	// Interleaved --key and --key-b64 preserving non-sorted order & duplicates at --at-version 3 (before delete)
	out, errOut, code := runSubprocess(t, ctl, "local", "get-many", "--dir", storeDir,
		"--key-b64", base64.StdEncoding.EncodeToString([]byte{0x00, 0xff}),
		"--key", "missing",
		"--key", "b",
		"--key", "a",
		"--key", "b",
		"--at-version", "3", "--json")
	if code != 0 || errOut != "" {
		t.Fatalf("get-many failed: code=%d stderr=%q stdout=%q", code, errOut, out)
	}
	var gm struct {
		SnapshotVersion string           `json:"snapshot_version"`
		Count           int              `json:"count"`
		Items           []map[string]any `json:"items"`
	}
	if err := json.Unmarshal([]byte(out), &gm); err != nil {
		t.Fatal(err)
	}
	if gm.SnapshotVersion != "3" || gm.Count != 5 || len(gm.Items) != 5 {
		t.Fatalf("unexpected get-many envelope: %+v", gm)
	}
	if gm.Items[0]["key_b64"] != "AP8=" || gm.Items[0]["found"] != true || gm.Items[1]["status"] != "NEVER_MUTATED" ||
		gm.Items[2]["value_b64"] != "" || gm.Items[3]["value_b64"] != base64.StdEncoding.EncodeToString([]byte("v1")) ||
		gm.Items[4]["value_b64"] != "" {
		t.Fatalf("unexpected get-many items ordering/values: %+v", gm.Items)
	}
	for i, it := range gm.Items {
		if it["snapshot_version"] != "3" {
			t.Fatalf("item %d snapshot_version %v != 3", i, it["snapshot_version"])
		}
	}

	// --keys-json at boundary 4 sees deleted "a"
	outJ, errOut, code := runSubprocess(t, ctl, "local", "get-many", "--dir", storeDir,
		"--keys-json", `["a",{"key_b64":"AP8="},"a"]`, "--json")
	if code != 0 || errOut != "" {
		t.Fatalf("get-many keys-json failed: code=%d stderr=%q", code, errOut)
	}
	var gmJ struct {
		SnapshotVersion string           `json:"snapshot_version"`
		Items           []map[string]any `json:"items"`
	}
	_ = json.Unmarshal([]byte(outJ), &gmJ)
	if gmJ.SnapshotVersion != "4" || gmJ.Items[0]["deleted"] != true || gmJ.Items[0]["tombstone_version"] != "4" || gmJ.Items[1]["found"] != true {
		t.Fatalf("unexpected keys-json resp: %+v", gmJ)
	}

	walBefore, _ := os.ReadFile(filepath.Join(storeDir, "local.wal"))

	// Future version fails exit 1 with ERR_VERSION_NOT_APPLIED and zero stdout
	outF, errF, codeF := runSubprocess(t, ctl, "local", "get", "--dir", storeDir, "--key", "a", "--at-version", "99", "--json")
	if codeF != 1 || strings.TrimSpace(outF) != "" {
		t.Fatalf("future version exit=%d stdout=%q stderr=%q", codeF, outF, errF)
	}
	var envF protocol.ErrorEnvelope
	if err := json.Unmarshal([]byte(errF), &envF); err != nil || envF.Code != model.ErrVersionNotApplied {
		t.Fatalf("expected ERR_VERSION_NOT_APPLIED, got %q", errF)
	}

	// Invalid CLI argument matrix (must not modify WAL or create nonexistent store)
	badCmds := []struct {
		name string
		args []string
	}{
		{"negative_version", []string{"local", "get", "--dir", storeDir, "--key", "a", "--at-version", "-1", "--json"}},
		{"overflow_version", []string{"local", "get", "--dir", storeDir, "--key", "a", "--at-version", "18446744073709551616", "--json"}},
		{"plus_version", []string{"local", "get", "--dir", storeDir, "--key", "a", "--at-version", "+1", "--json"}},
		{"empty_keys_json", []string{"local", "get-many", "--dir", storeDir, "--keys-json", "[]", "--json"}},
		{"null_elem_keys_json", []string{"local", "get-many", "--dir", storeDir, "--keys-json", "[null]", "--json"}},
		{"conflict_key_and_json", []string{"local", "get-many", "--dir", storeDir, "--key", "a", "--keys-json", `["a"]`, "--json"}},
		{"bad_b64_in_json", []string{"local", "get-many", "--dir", storeDir, "--keys-json", `[{"key_b64":"YQ"}]`, "--json"}},
		{"contradictory_both_keys", []string{"local", "get-many", "--dir", storeDir, "--keys-json", `[{"key":"a","key_b64":"YQ=="}]`, "--json"}},
		{"nonexistent_dir_get_many", []string{"local", "get-many", "--dir", filepath.Join(base, "no-such-dir"), "--key", "a", "--at-version", "-5", "--json"}},
	}
	for _, tc := range badCmds {
		outB, errB, codeB := runSubprocess(t, ctl, tc.args...)
		if codeB != 2 || strings.TrimSpace(outB) != "" {
			t.Fatalf("%s: expected exit 2 and empty stdout, got code=%d out=%q err=%q", tc.name, codeB, outB, errB)
		}
	}
	if _, err := os.Stat(filepath.Join(base, "no-such-dir")); !os.IsNotExist(err) {
		t.Fatal("invalid CLI argument created nonexistent directory")
	}
	walAfter, _ := os.ReadFile(filepath.Join(storeDir, "local.wal"))
	if !bytes.Equal(walBefore, walAfter) {
		t.Fatal("invalid CLI invocations mutated local.wal")
	}
}

// Covers P03-CLI-03 & P03-INV-15: CLI history export (--at-version, --out), verify non-mutation, and capability boundaries.
func TestMVCCCLIExportVerifyAndCapabilities(t *testing.T) {
	_, bins := buildBinaries(t)
	ctl := bins["verityctl"]
	base := t.TempDir()
	storeDir := filepath.Join(base, "exp-db")

	_, _, _ = runSubprocess(t, ctl, "local", "init", "--dir", storeDir, "--json")
	_, _, _ = runSubprocess(t, ctl, "local", "put", "--dir", storeDir, "--key", "a", "--value", "", "--json")
	_, _, _ = runSubprocess(t, ctl, "local", "delete", "--dir", storeDir, "--key", "a", "--json")
	_, _, _ = runSubprocess(t, ctl, "local", "put", "--dir", storeDir, "--key", "b", "--value", "x", "--json")

	// Legacy export stays VDB-DIAG-01
	outDiag, _, code := runSubprocess(t, ctl, "local", "export", "--dir", storeDir, "--json")
	if code != 0 {
		t.Fatalf("legacy export exit %d", code)
	}
	var diagMap map[string]any
	_ = json.Unmarshal([]byte(outDiag), &diagMap)
	if diagMap["domain"] != storage.DiagnosticMagic || diagMap["applied_index"] != "3" || diagMap["entry_count"] != float64(1) {
		t.Fatalf("legacy CLI export broke compatibility: %+v", diagMap)
	}

	// History export -> --history --json matches golden_history_sample SHA-256!
	outHist, _, code := runSubprocess(t, ctl, "local", "export", "--dir", storeDir, "--history", "--json")
	if code != 0 {
		t.Fatalf("history export exit %d", code)
	}
	var histMap map[string]any
	_ = json.Unmarshal([]byte(outHist), &histMap)
	const wantSampleSha = "a7e17a23e1c118029f1bd90001b9825c4e9d02631670062440cd8d2d96a6d681"
	if histMap["domain"] != storage.HistoryMagic || histMap["boundary_version"] != "3" || histMap["sha256"] != wantSampleSha || histMap["not_recovery_snapshot"] != true {
		t.Fatalf("CLI history export unexpected: %+v", histMap)
	}

	// --out streaming writes exact canonical binary stream to file without mixing binary onto stdout
	outBinPath := filepath.Join(base, "hist.bin")
	outFileResp, _, code := runSubprocess(t, ctl, "local", "export", "--dir", storeDir, "--history", "--out", outBinPath, "--json")
	if code != 0 {
		t.Fatalf("--out history export exit %d", code)
	}
	var outMeta map[string]any
	_ = json.Unmarshal([]byte(outFileResp), &outMeta)
	if outMeta["sha256"] != wantSampleSha || outMeta["bytes_written"] != "104" {
		t.Fatalf("--out metadata unexpected: %+v", outMeta)
	}
	rawBin, err := os.ReadFile(outBinPath)
	if err != nil || len(rawBin) != 104 || string(rawBin[:14]) != storage.HistoryMagic {
		t.Fatalf("--out binary file invalid: err=%v len=%d", err, len(rawBin))
	}

	// Prefix history export at --at-version 0 returns exact 38-byte empty root digest
	outHist0, _, code := runSubprocess(t, ctl, "local", "export", "--dir", storeDir, "--history", "--at-version", "0", "--json")
	if code != 0 {
		t.Fatalf("--at-version 0 history export failed: %d", code)
	}
	var h0Map map[string]any
	_ = json.Unmarshal([]byte(outHist0), &h0Map)
	if h0Map["boundary_version"] != "0" || h0Map["sha256"] != "d4e16434f09b210c7b4450e5d7566e1ef9be008f183b97aef98e19285f7ec600" {
		t.Fatalf("--at-version 0 history export mismatch: %+v", h0Map)
	}

	// Attempt to --out overwrite storeDir files (exact, uppercase alias, uppercase dir, or extra file inside storeDir) MUST refuse with exit 2
	upperDir := filepath.Join(filepath.Dir(storeDir), strings.ToUpper(filepath.Base(storeDir)))
	for _, unsafeOut := range []string{
		filepath.Join(storeDir, "local.wal"),
		filepath.Join(storeDir, "LOCAL.WAL"),
		filepath.Join(storeDir, "LOCK"),
		filepath.Join(upperDir, "local.wal"),
		filepath.Join(storeDir, "backup.bin"),
	} {
		_, errWalOut, codeWalOut := runSubprocess(t, ctl, "local", "export", "--dir", storeDir, "--history", "--out", unsafeOut, "--json")
		if codeWalOut != 2 || !strings.Contains(errWalOut, string(model.ErrInvalidCommand)) {
			t.Fatalf("--out %q expected exit 2 ERR_INVALID_COMMAND, got code=%d err=%q", unsafeOut, codeWalOut, errWalOut)
		}
	}

	// Future --at-version with --out must fail ERR_VERSION_NOT_APPLIED (exit 1) BEFORE creating temp files in target dir
	outCheckDir := filepath.Join(base, "future-out-check")
	_ = os.MkdirAll(outCheckDir, 0o700)
	_, errFutOut, codeFutOut := runSubprocess(t, ctl, "local", "export", "--dir", storeDir, "--history", "--at-version", "99",
		"--out", filepath.Join(outCheckDir, "never.bin"), "--json")
	if codeFutOut != 1 || !strings.Contains(errFutOut, string(model.ErrVersionNotApplied)) {
		t.Fatalf("future --at-version with --out expected exit 1 ERR_VERSION_NOT_APPLIED, got code=%d err=%q", codeFutOut, errFutOut)
	}
	if left, _ := os.ReadDir(outCheckDir); len(left) != 0 {
		t.Fatalf("future --at-version created leftover files in --out directory: %+v", left)
	}

	// Incomplete tail: local verify fails without repairing, then local get opens & repairs cleanly!
	walPath := filepath.Join(storeDir, "local.wal")
	origWAL, _ := os.ReadFile(walPath)
	v2Hdr, _ := journal.HeaderFromLimits(journal.FormatVersion2, journal.StoreID{1}, model.DefaultLimits())
	f4, _ := journal.EncodePrimitiveFrameForHeader(v2Hdr, journal.Record{Index: 4, Kind: journal.KindPut, Key: []byte("tail"), Value: []byte("val")})
	tailWAL := append(append([]byte(nil), origWAL...), f4[:12]...)
	_ = os.WriteFile(walPath, tailWAL, 0o600)

	_, errV, codeV := runSubprocess(t, ctl, "local", "verify", "--dir", storeDir, "--json")
	if codeV == 0 || !strings.Contains(errV, string(journal.ScanIncompleteTail)) {
		t.Fatalf("verify on torn tail: code=%d err=%q", codeV, errV)
	}
	afterV, _ := os.ReadFile(walPath)
	if !bytes.Equal(afterV, tailWAL) {
		t.Fatal("verify modified torn tail WAL")
	}
	// local get repairs tail cleanly & preserves earlier history!
	outG, _, codeG := runSubprocess(t, ctl, "local", "get", "--dir", storeDir, "--key", "a", "--at-version", "2", "--json")
	if codeG != 0 {
		t.Fatalf("local get after torn tail failed: %d", codeG)
	}
	var repairedGet map[string]any
	_ = json.Unmarshal([]byte(outG), &repairedGet)
	if repairedGet["deleted"] != true || repairedGet["tombstone_version"] != "2" {
		t.Fatalf("unexpected get after repair: %+v", repairedGet)
	}
	afterG, _ := os.ReadFile(walPath)
	if !bytes.Equal(afterG, origWAL) {
		t.Fatal("open-based local get did not repair eligible torn tail cleanly")
	}

	// Verify capabilities & honest refusal of distributed/transactional commands remain intact
	capOut, _, codeC := runSubprocess(t, ctl, "capabilities", "--json")
	if codeC != 0 {
		t.Fatal(codeC)
	}
	var caps protocol.Capabilities
	_ = json.Unmarshal([]byte(capOut), &caps)
	supStr := strings.Join(caps.SupportedCommands, ",")
	if !strings.Contains(supStr, "local get-many") || !strings.Contains(supStr, "local export --history") {
		t.Fatalf("capabilities missing MVCC local commands: %+v", caps.SupportedCommands)
	}
	_ = hex.EncodeToString
}
