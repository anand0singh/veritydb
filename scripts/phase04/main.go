// Command phase04 runs the reproducible VerityDB Phase 04 verification gate
// (toolchain audit, gofmt/go vet/Linux cross-vet, binary builds, local txn/upgrade
// CLI smokes, full Phase 01..04 regression suite, repeatability runs, subprocess
// crash/upgrade tests, race detection with honest BLOCKED reporting, coverage,
// bounded fuzz targets, and Phase 04 transaction/replay/upgrade benchmarks),
// writing machine-readable manifest.json and check logs under artifacts/phase-04/<run-id>/.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"
)

type CheckRecord struct {
	Name         string   `json:"name"`
	Requirements []string `json:"requirements"`
	Command      string   `json:"command"`
	Status       string   `json:"status"` // PASS, FAIL, BLOCKED
	ExitCode     int      `json:"exit_code"`
	DurationMS   int64    `json:"duration_ms"`
	OutputPath   string   `json:"output_path"`
	Note         string   `json:"note,omitempty"`
}

type RunManifest struct {
	Phase                      string        `json:"phase"`
	Specification              string        `json:"specification"`
	ParentSpecification        string        `json:"parent_specification"`
	RunID                      string        `json:"run_id"`
	TimestampUTC               string        `json:"timestamp_utc"`
	HostOS                     string        `json:"host_os"`
	HostArch                   string        `json:"host_arch"`
	GoVersion                  string        `json:"go_version"`
	SourceIdentifier           string        `json:"source_identifier"`
	SourceSHA256               string        `json:"source_sha256"`
	AuthoritativeLinuxVerified bool          `json:"authoritative_linux_verified"`
	DurabilityPlatformNote     string        `json:"durability_platform_note"`
	AggregateStatus            string        `json:"aggregate_status"` // GO or NO-GO
	DurationMS                 int64         `json:"duration_ms"`
	Checks                     []CheckRecord `json:"checks"`
}

type cmdRunner func(bin string, args []string, extraEnv []string) (combined []byte, exitCode int, err error)

func main() {
	os.Exit(runWithRunner(defaultCmdRunner))
}

func defaultCmdRunner(bin string, args []string, extraEnv []string) ([]byte, int, error) {
	cmd := exec.Command(bin, args...)
	if len(extraEnv) > 0 {
		cmd.Env = append(os.Environ(), extraEnv...)
	}
	var combined bytes.Buffer
	cmd.Stdout = &combined
	cmd.Stderr = &combined
	err := cmd.Run()
	if err == nil {
		return combined.Bytes(), 0, nil
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return combined.Bytes(), exitErr.ExitCode(), err
	}
	_, _ = fmt.Fprintf(&combined, "\nexec error: %v\n", err)
	return combined.Bytes(), -1, err
}

// aggregateStatus ensures no subsequent PASS can mask an earlier FAIL or BLOCKED check,
// and requires authoritative Linux verification for Phase 04 GO.
func aggregateStatus(checks []CheckRecord, hostOS string) string {
	if len(checks) == 0 {
		return "NO-GO"
	}
	for _, c := range checks {
		if c.Status != "PASS" {
			return "NO-GO"
		}
	}
	if hostOS != "linux" {
		return "NO-GO"
	}
	return "GO"
}

func computeWorkspaceSourceDigest() string {
	var paths []string
	roots := []string{"cmd", "internal", "pkg", "configs", "docs", "scripts", "go.mod", "Makefile", "README.md"}
	for _, root := range roots {
		info, err := os.Stat(root)
		if err != nil {
			continue
		}
		if !info.IsDir() {
			paths = append(paths, filepath.ToSlash(root))
			continue
		}
		_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, werr error) error {
			if werr != nil || d.IsDir() {
				return nil
			}
			paths = append(paths, filepath.ToSlash(p))
			return nil
		})
	}
	sort.Strings(paths)
	h := sha256.New()
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		_, _ = fmt.Fprintf(h, "%s\x00%d\x00", p, len(raw))
		_, _ = h.Write(raw)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func detectSourceIdentifier() string {
	if _, err := os.Stat(".git"); err == nil {
		out, err := exec.Command("git", "rev-parse", "HEAD").Output()
		if err == nil {
			rev := strings.TrimSpace(string(out))
			if rev != "" {
				return rev
			}
		}
	}
	return "working-tree-no-git-repo"
}

func runWithRunner(runner cmdRunner) int {
	start := time.Now().UTC()
	runID := start.Format("20060102T150405Z")
	runDir := filepath.Join("artifacts", "phase-04", runID)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "create runDir %s: %v\n", runDir, err)
		return 1
	}

	tmpDir, err := filepath.Abs(filepath.Join(runDir, "tmp"))
	if err == nil {
		_ = os.MkdirAll(tmpDir, 0o755)
		defer func() { _ = os.RemoveAll(tmpDir) }()
	}
	tmpBinDir := filepath.Join(runDir, "bin")
	_ = os.MkdirAll(tmpBinDir, 0o755)
	defer func() { _ = os.RemoveAll(tmpBinDir) }()

	tmpEnv := []string{
		"TMP=" + tmpDir,
		"TEMP=" + tmpDir,
		"GOTMPDIR=" + tmpDir,
	}

	durabilityNote := "Non-Linux development host (" + runtime.GOOS + "): OS-level LockFileEx/FlushFileBuffers/MoveFileExW and ModeledFS verified, but authoritative Linux POSIX durability & race gates require Linux host."
	if runtime.GOOS == "linux" {
		durabilityNote = "Linux host verified."
	}

	manifest := RunManifest{
		Phase:                      "04",
		Specification:              "FTTDB-P04-01 rev 1.0",
		ParentSpecification:        "FTTDB-MASTER-01 rev 1.0",
		RunID:                      runID,
		TimestampUTC:               start.Format(time.RFC3339),
		HostOS:                     runtime.GOOS,
		HostArch:                   runtime.GOARCH,
		GoVersion:                  runtime.Version(),
		SourceIdentifier:           detectSourceIdentifier(),
		SourceSHA256:               computeWorkspaceSourceDigest(),
		AuthoritativeLinuxVerified: runtime.GOOS == "linux",
		DurabilityPlatformNote:     durabilityNote,
	}

	// 1. Toolchain, module & package inventory
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "go_version", []string{"P01-BUILD-01", "P04-INT-04"}, tmpEnv, "go", "version"),
		execCheck(runDir, runner, "go_env", []string{"P01-BUILD-01", "P04-INT-04"}, tmpEnv, "go", "env", "GOOS", "GOARCH", "CGO_ENABLED", "GOTOOLCHAIN"),
		execCheck(runDir, runner, "go_list_packages", []string{"P01-BUILD-01", "P04-INT-04"}, tmpEnv, "go", "list", "./..."),
		execCheck(runDir, runner, "go_list_modules", []string{"P01-BUILD-01"}, tmpEnv, "go", "list", "-m", "all"),
	)

	// 2. Nonmutating gofmt + go vet + Linux cross-vet
	fmtRec := execCheck(runDir, runner, "gofmt_check", []string{"P01-BUILD-02", "P04-INT-04"}, tmpEnv, "gofmt", "-l", ".")
	if fmtRec.ExitCode == 0 {
		raw, _ := os.ReadFile(fmtRec.OutputPath)
		if strings.TrimSpace(string(raw)) != "" {
			fmtRec.Status = "FAIL"
			fmtRec.Note = "gofmt reported unformatted files"
		}
	}
	linuxEnv := append(append([]string(nil), tmpEnv...), "GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0")
	manifest.Checks = append(manifest.Checks,
		fmtRec,
		execCheck(runDir, runner, "go_vet", []string{"P01-BUILD-02", "P04-INT-04"}, tmpEnv, "go", "vet", "./..."),
		execCheck(runDir, runner, "go_vet_linux", []string{"P01-BUILD-02", "P04-INT-04"}, linuxEnv, "go", "vet", "./..."),
	)

	// 3. Binary builds & disposable Phase 04 CLI transaction / upgrade smoke workflow
	ext := ""
	if runtime.GOOS == "windows" {
		ext = ".exe"
	}
	ctlBin := filepath.Join(tmpBinDir, "verityctl"+ext)
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "build_verityd", []string{"P01-BUILD-03"}, tmpEnv, "go", "build", "-o", filepath.Join(tmpBinDir, "verityd"+ext), "./cmd/verityd"),
		execCheck(runDir, runner, "build_verityctl", []string{"P01-BUILD-03", "P04-INT-01"}, tmpEnv, "go", "build", "-o", ctlBin, "./cmd/verityctl"),
		execCheck(runDir, runner, "build_veritycluster", []string{"P01-BUILD-03"}, tmpEnv, "go", "build", "-o", filepath.Join(tmpBinDir, "veritycluster"+ext), "./cmd/veritycluster"),
	)

	txnSmokeDir := filepath.Join(runDir, "txn-smoke-store")
	v1SmokeDir := filepath.Join(runDir, "v1-upgrade-smoke-store")
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "smoke_p04_txn_init", []string{"P04-INT-01"}, tmpEnv, ctlBin, "local", "init", "--dir", txnSmokeDir, "--json"),
		execCheck(runDir, runner, "smoke_p04_seed_a", []string{"P04-INT-01"}, tmpEnv, ctlBin, "local", "put", "--dir", txnSmokeDir, "--key", "acct/A", "--value-b64", "AAAAAAAAA+g=", "--json"),
		execCheck(runDir, runner, "smoke_p04_seed_b", []string{"P04-INT-01"}, tmpEnv, ctlBin, "local", "put", "--dir", txnSmokeDir, "--key", "acct/B", "--value-b64", "AAAAAAAAASw=", "--json"),
		execCheckExpected(runDir, runner, "smoke_p04_txn_transfer", []string{"P04-INT-01", "P04-MUT-07"}, tmpEnv, 0, `"code":"OK"`, ctlBin, "local", "txn", "--dir", txnSmokeDir, "--file", filepath.Join("configs", "transactions", "transfer.example.json"), "--json"),
		execCheckExpected(runDir, runner, "smoke_p04_txn_assert_only", []string{"P04-ADM-02", "P04-INT-01"}, tmpEnv, 0, `"effective_changes":0`, ctlBin, "local", "txn", "--dir", txnSmokeDir, "--file", filepath.Join("configs", "transactions", "assertion_only.example.json"), "--json"),
		execCheckExpected(runDir, runner, "smoke_p04_txn_reject", []string{"P04-INT-02", "P04-MUT-08"}, tmpEnv, 3, `"code":"ASSERTION_FAILED"`, ctlBin, "local", "txn", "--dir", txnSmokeDir, "--file", filepath.Join("configs", "transactions", "business_rejection.example.json"), "--json"),
		execCheckExpected(runDir, runner, "smoke_p04_txn_invalid_dup", []string{"P04-ADM-03", "P04-INT-02"}, tmpEnv, 2, `"ERR_INVALID_COMMAND"`, ctlBin, "local", "txn", "--dir", txnSmokeDir, "--file", filepath.Join("configs", "transactions", "invalid_duplicate_mut.example.json"), "--json"),
		execCheck(runDir, runner, "smoke_p04_get_many_v2", []string{"P04-INT-01"}, tmpEnv, ctlBin, "local", "get-many", "--dir", txnSmokeDir, "--key", "acct/A", "--key", "acct/B", "--at-version", "2", "--json"),
		execCheck(runDir, runner, "smoke_p04_get_many_latest", []string{"P04-INT-01"}, tmpEnv, ctlBin, "local", "get-many", "--dir", txnSmokeDir, "--key", "acct/A", "--key", "acct/B", "--json"),
		execCheck(runDir, runner, "smoke_p04_history_export", []string{"P04-INT-06"}, tmpEnv, ctlBin, "local", "export", "--dir", txnSmokeDir, "--history", "--json"),
		execCheck(runDir, runner, "smoke_p04_verify", []string{"P04-INT-01"}, tmpEnv, ctlBin, "local", "verify", "--dir", txnSmokeDir, "--json"),
		execCheck(runDir, runner, "smoke_p04_v1_init", []string{"P04-FMT-03"}, tmpEnv, ctlBin, "local", "init", "--dir", v1SmokeDir, "--format-version", "1", "--json"),
		execCheck(runDir, runner, "smoke_p04_v1_put", []string{"P04-FMT-03"}, tmpEnv, ctlBin, "local", "put", "--dir", v1SmokeDir, "--key", "acct/A", "--value-b64", "AAAAAAAAA+g=", "--json"),
		execCheckExpected(runDir, runner, "smoke_p04_v1_txn_refused", []string{"P04-FMT-03", "P04-INT-02"}, tmpEnv, 1, `"ERR_UPGRADE_REQUIRED"`, ctlBin, "local", "txn", "--dir", v1SmokeDir, "--file", filepath.Join("configs", "transactions", "transfer.example.json"), "--json"),
		execCheckExpected(runDir, runner, "smoke_p04_v1_upgrade", []string{"P04-REC-01", "P04-INT-07"}, tmpEnv, 0, `"outcome":"UPGRADED"`, ctlBin, "local", "upgrade", "--dir", v1SmokeDir, "--json"),
		execCheckExpected(runDir, runner, "smoke_p04_v1_upgrade_idempotent", []string{"P04-REC-01"}, tmpEnv, 0, `"outcome":"ALREADY_V2"`, ctlBin, "local", "upgrade", "--dir", v1SmokeDir, "--json"),
	)

	// 4. Full test suite (Phases 01..04 unit, modeled, concurrency, CLI, crash, oracle, registry consistency)
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "go_test_all", []string{"TXN-01", "P04-INT-03", "P04-INT-04", "P04-INT-08"}, tmpEnv, "go", "test", "-count=1", "./..."),
		execCheck(runDir, runner, "go_test_repeat_p04_pkgs", []string{"P04-CON-08", "P04-INT-04"}, tmpEnv, "go", "test", "-count=3", "./internal/transaction", "./internal/storage", "./internal/storage/mvcc", "./internal/storage/journal"),
		execCheck(runDir, runner, "go_test_p04_crash_upgrade", []string{"P04-REC-04", "P04-REC-07", "P04-REC-08"}, tmpEnv, "go", "test", "-v", "-count=1", "./tests", "-run", "TestTxnCrash|TestUpgradeCrash"),
	)

	// 5. Race detector (honest BLOCKED recording when cgo/gcc is unavailable on Windows)
	raceRec := execCheck(runDir, runner, "go_test_race", []string{"P04-CON-07", "P04-CON-08", "P04-INT-04"}, tmpEnv, "go", "test", "-race", "-count=1", "./...")
	if raceRec.ExitCode != 0 {
		raw, _ := os.ReadFile(raceRec.OutputPath)
		lower := strings.ToLower(string(raw))
		if strings.Contains(lower, "requires cgo") || strings.Contains(lower, "cgo is not enabled") || strings.Contains(lower, "gcc") {
			raceRec.Status = "BLOCKED"
			raceRec.Note = "CGO/gcc unavailable on host environment; go test -race requires Linux/macOS/Windows-cgo gcc toolchain."
		}
	}
	manifest.Checks = append(manifest.Checks, raceRec)

	// 6. Coverage + bounded fuzz targets + Phase 04 transaction/replay/upgrade benchmarks
	covProfile := filepath.Join(runDir, "coverage.out")
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "go_test_cover_p04", []string{"P04-INT-08"}, tmpEnv,
			"go", "test", "-coverprofile="+covProfile, "./internal/transaction", "./internal/storage/mvcc", "./internal/storage/journal", "./internal/storage"),
		execCheck(runDir, runner, "go_tool_cover_func", []string{"P04-INT-08"}, tmpEnv,
			"go", "tool", "cover", "-func="+covProfile),
		execCheck(runDir, runner, "go_fuzz_decode_command", []string{"P04-FMT-08", "P04-INT-04"}, tmpEnv,
			"go", "test", "-run=^$", "-fuzz=^FuzzDecodeCommand$", "-fuzztime=2s", "./internal/model"),
		execCheck(runDir, runner, "go_fuzz_decode_frame", []string{"P04-FMT-08", "P04-INT-04"}, tmpEnv,
			"go", "test", "-run=^$", "-fuzz=^FuzzDecodeFrame$", "-fuzztime=2s", "./internal/storage/journal"),
		execCheck(runDir, runner, "go_fuzz_frame_prefix", []string{"P04-FMT-08", "P04-INT-04"}, tmpEnv,
			"go", "test", "-run=^$", "-fuzz=^FuzzFramePrefix$", "-fuzztime=2s", "./internal/storage/journal"),
		execCheck(runDir, runner, "go_fuzz_txn_prefix", []string{"P04-FMT-08", "P04-INT-04"}, tmpEnv,
			"go", "test", "-run=^$", "-fuzz=^FuzzTxnPrefix$", "-fuzztime=2s", "./internal/storage/journal"),
		execCheck(runDir, runner, "go_bench_p04_txn_storage", []string{"P04-INT-05"}, tmpEnv,
			"go", "test", "-run=^$", "-bench=^(BenchmarkTxnPreparePure|BenchmarkLocalStoreDurableTxn|BenchmarkGetManyUnderTxnLoad|BenchmarkMixedReplayAndUpgrade)$", "-benchmem", "-benchtime=250ms", "./internal/storage"),
		execCheck(runDir, runner, "go_bench_p03_mvcc_baseline", []string{"P04-INT-05"}, tmpEnv,
			"go", "test", "-run=^$", "-bench=^BenchmarkMVCC", "-benchmem", "-benchtime=200ms", "./internal/storage"),
	)

	manifest.DurationMS = time.Since(start).Milliseconds()
	manifest.AggregateStatus = aggregateStatus(manifest.Checks, runtime.GOOS)

	manifestPath := filepath.Join(runDir, "manifest.json")
	rawManifest, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "marshal manifest: %v\n", err)
		return 1
	}
	if err := os.WriteFile(manifestPath, append(rawManifest, '\n'), 0o644); err != nil {
		fmt.Fprintf(os.Stderr, "write manifest: %v\n", err)
		return 1
	}

	fmt.Printf("Phase 04 verification run: %s\n", runID)
	fmt.Printf("Source Digest: %s (%s)\n", manifest.SourceSHA256, manifest.SourceIdentifier)
	fmt.Printf("Manifest: %s\n", filepath.ToSlash(manifestPath))
	for _, c := range manifest.Checks {
		fmt.Printf("  %-34s %-7s (%dms) -> %s\n", c.Name, c.Status, c.DurationMS, filepath.ToSlash(c.OutputPath))
	}
	fmt.Printf("Aggregate Status: %s (%s)\n", manifest.AggregateStatus, manifest.DurabilityPlatformNote)

	if manifest.AggregateStatus != "GO" {
		return 1
	}
	return 0
}

func execCheck(runDir string, runner cmdRunner, name string, reqs, extraEnv []string, bin string, args ...string) CheckRecord {
	return execCheckExpected(runDir, runner, name, reqs, extraEnv, 0, "", bin, args...)
}

func execCheckExpected(runDir string, runner cmdRunner, name string, reqs, extraEnv []string, wantCode int, wantSubstring, bin string, args ...string) CheckRecord {
	t0 := time.Now()
	out, exitCode, _ := runner(bin, args, extraEnv)
	elapsed := time.Since(t0).Milliseconds()

	outPath := filepath.Join(runDir, name+".log")
	_ = os.WriteFile(outPath, out, 0o644)

	status := "PASS"
	var note string
	if exitCode != wantCode {
		status = "FAIL"
		note = fmt.Sprintf("exit_code=%d, want %d", exitCode, wantCode)
	} else if wantSubstring != "" && !strings.Contains(string(out), wantSubstring) {
		status = "FAIL"
		note = fmt.Sprintf("expected output substring %q not found", wantSubstring)
	}

	return CheckRecord{
		Name:         name,
		Requirements: reqs,
		Command:      bin + " " + strings.Join(args, " "),
		Status:       status,
		ExitCode:     exitCode,
		DurationMS:   elapsed,
		OutputPath:   filepath.ToSlash(outPath),
		Note:         note,
	}
}
