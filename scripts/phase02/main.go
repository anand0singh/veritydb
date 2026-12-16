// Command phase02 executes the full Phase 02 verification matrix (including Phase 01
// regressions, local storage tests, OS process-crash tests, bounded fuzz targets,
// and race checks), writes raw outputs to artifacts/phase-02/<run-id>/, and
// preserves any failed or blocked status in manifest.json and its exit code.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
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
	StartedAt                  string        `json:"started_at"`
	DurationMS                 int64         `json:"duration_ms"`
	SourceIdentifier           string        `json:"source_identifier"`
	GoVersion                  string        `json:"go_version"`
	HostOS                     string        `json:"host_os"`
	HostArch                   string        `json:"host_arch"`
	CGOEnabled                 string        `json:"cgo_enabled"`
	AuthoritativeLinuxVerified bool          `json:"authoritative_linux_verified"`
	DurabilityPlatformNote     string        `json:"durability_platform_note"`
	AggregateStatus            string        `json:"aggregate_status"` // GO or NO-GO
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

// aggregateStatus computes overall GO / NO-GO without allowing later PASSes to
// mask any earlier FAIL or BLOCKED record, and enforces authoritative Linux parity.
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

func runWithRunner(runner cmdRunner) int {
	start := time.Now().UTC()
	runID := fmt.Sprintf("run-%s-%d", start.Format("20060102T150405Z"), os.Getpid())
	runDir := filepath.Join("artifacts", "phase-02", runID)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "failed creating artifact dir %s: %v\n", runDir, err)
		return 1
	}

	platformNote := "Authoritative Linux local filesystem durability environment"
	if runtime.GOOS != "linux" {
		platformNote = fmt.Sprintf("Executed on %s/%s; Linux local filesystem is authoritative for durability & race gates", runtime.GOOS, runtime.GOARCH)
	}

	manifest := RunManifest{
		Phase:                      "02",
		Specification:              "FTTDB-P02-01 rev 1.0",
		ParentSpecification:        "FTTDB-MASTER-01 rev 1.0",
		RunID:                      runID,
		StartedAt:                  start.Format(time.RFC3339),
		SourceIdentifier:           detectSourceIdentifier(),
		GoVersion:                  runtime.Version(),
		HostOS:                     runtime.GOOS,
		HostArch:                   runtime.GOARCH,
		CGOEnabled:                 readGoEnv("CGO_ENABLED"),
		AuthoritativeLinuxVerified: runtime.GOOS == "linux",
		DurabilityPlatformNote:     platformNote,
	}

	tmpBinDir := filepath.Join(runDir, "bin-tmp")
	if err := os.MkdirAll(tmpBinDir, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "failed creating temp bin dir: %v\n", err)
		return 1
	}
	defer os.RemoveAll(tmpBinDir)

	ext := ""
	if runtime.GOOS == "windows" {
		ext = ".exe"
	}

	// 1. Toolchain & package discovery
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "go_version", []string{"P01-BUILD-01"}, nil, "go", "version"),
		execCheck(runDir, runner, "go_env", []string{"P01-BUILD-01"}, nil, "go", "env", "GOOS", "GOARCH", "CGO_ENABLED", "GOTOOLCHAIN"),
		execCheck(runDir, runner, "go_list_packages", []string{"P01-BUILD-01"}, nil, "go", "list", "./..."),
		execCheck(runDir, runner, "go_list_modules", []string{"P01-BUILD-01"}, nil, "go", "list", "-m", "all"),
	)

	// 2. Nonmutating gofmt + go vet
	fmtRec := execCheck(runDir, runner, "gofmt_check", []string{"P01-BUILD-02"}, nil, "gofmt", "-l", ".")
	if fmtRec.ExitCode == 0 {
		raw, _ := os.ReadFile(fmtRec.OutputPath)
		if strings.TrimSpace(string(raw)) != "" {
			fmtRec.Status = "FAIL"
			fmtRec.Note = "unformatted Go files detected by nonmutating gofmt -l"
		}
	}
	manifest.Checks = append(manifest.Checks,
		fmtRec,
		execCheck(runDir, runner, "go_vet", []string{"P01-BUILD-02"}, nil, "go", "vet", "./..."),
	)

	// 3. Build binaries + local CLI end-to-end smoke
	for _, bin := range []string{"verityd", "verityctl", "veritycluster"} {
		outBin := filepath.Join(tmpBinDir, bin+ext)
		manifest.Checks = append(manifest.Checks,
			execCheck(runDir, runner, "build_"+bin, []string{"P01-BUILD-03"}, nil, "go", "build", "-o", outBin, "./cmd/"+bin),
		)
	}
	smokeStoreDir := filepath.Join(runDir, "cli-smoke-store")
	ctlBin := filepath.Join(tmpBinDir, "verityctl"+ext)
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "smoke_verityctl_local_init", []string{"P02-CLI-01"}, nil, ctlBin, "local", "init", "--dir", smokeStoreDir, "--json"),
		execCheck(runDir, runner, "smoke_verityctl_local_put", []string{"P02-CLI-01"}, nil, ctlBin, "local", "put", "--dir", smokeStoreDir, "--key", "smoke", "--value", "ok", "--json"),
		execCheck(runDir, runner, "smoke_verityctl_local_get", []string{"P02-CLI-01"}, nil, ctlBin, "local", "get", "--dir", smokeStoreDir, "--key", "smoke", "--json"),
		execCheck(runDir, runner, "smoke_verityctl_local_verify", []string{"P02-CLI-01"}, nil, ctlBin, "local", "verify", "--dir", smokeStoreDir, "--json"),
	)
	_ = os.RemoveAll(smokeStoreDir)

	// 4. Full test suite (Phase 01 regressions + Phase 02 unit/modeled/CLI/crash tests)
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "go_test_all", []string{
			"P01-SPEC-02", "P02-FMT-01", "P02-FMT-02", "P02-FMT-03", "P02-FMT-04", "P02-FMT-05", "P02-FMT-06", "P02-FMT-07", "P02-FMT-08",
			"P02-OWN-01", "P02-OWN-02", "P02-OWN-03", "P02-OWN-04", "P02-OWN-05", "P02-OWN-06", "P02-OWN-07", "P02-OWN-08",
			"P02-KV-01", "P02-KV-02", "P02-KV-03", "P02-KV-04", "P02-KV-05", "P02-KV-06", "P02-KV-07",
			"P02-CON-01", "P02-CON-02", "P02-CON-03",
			"P02-IO-01", "P02-IO-02", "P02-IO-03", "P02-IO-04", "P02-IO-05", "P02-IO-06", "P02-IO-07",
			"P02-REC-01", "P02-REC-02", "P02-REC-03", "P02-REC-04", "P02-REC-05", "P02-REC-06", "P02-REC-07",
			"P02-CLI-01", "P02-CLI-02", "P02-CLI-03", "P02-GATE-01",
		}, nil, "go", "test", "-v", "-count=1", "./..."),
		execCheck(runDir, runner, "go_test_storage_repeat", []string{"P01-BUILD-04", "P02-CON-01"}, nil,
			"go", "test", "-count=3", "./internal/storage/..."),
		execCheck(runDir, runner, "go_test_crash_explicit", []string{
			"P02-OWN-03", "P02-OWN-04", "P02-CRASH-01", "P02-CRASH-02", "P02-CRASH-03",
			"P02-CRASH-04", "P02-CRASH-05", "P02-CRASH-06", "P02-CRASH-07", "STOR-01",
		}, nil, "go", "test", "-count=1", "-v", "./tests", "-run", "TestLocalCrash|TestCrossProcessLock|TestCrashReleasesLock"),
	)

	// 5. Race detector (honestly classified BLOCKED if host lacks cgo/gcc)
	raceRec := execCheck(runDir, runner, "go_test_race", []string{"P01-BUILD-04", "P02-CON-01", "P02-CON-03"}, nil,
		"go", "test", "-race", "-count=1", "./...")
	if raceRec.Status == "FAIL" {
		raw, _ := os.ReadFile(raceRec.OutputPath)
		txt := string(raw)
		if strings.Contains(txt, "requires cgo") || strings.Contains(txt, "C compiler") {
			raceRec.Status = "BLOCKED"
			raceRec.Note = "host lacks cgo/gcc race-detector toolchain; must execute go test -race on cgo-capable Linux/CI host"
		}
	}
	manifest.Checks = append(manifest.Checks, raceRec)

	// 6. Coverage + bounded fuzz smoke targets (using workspace-local temp dir)
	covProfile := filepath.Join(runDir, "coverage.out")
	fuzzTmpDir := filepath.Join(runDir, "fuzz-tmp")
	_ = os.MkdirAll(fuzzTmpDir, 0o755)
	fuzzEnv := []string{"TMP=" + absOrSame(fuzzTmpDir), "TEMP=" + absOrSame(fuzzTmpDir), "GOTMPDIR=" + absOrSame(fuzzTmpDir)}

	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "go_test_cover_storage", []string{"P02-GATE-01"}, nil,
			"go", "test", "-coverprofile="+covProfile, "./internal/storage/..."),
		execCheck(runDir, runner, "go_tool_cover_func", []string{"P02-GATE-01"}, nil,
			"go", "tool", "cover", "-func="+covProfile),
		execCheck(runDir, runner, "go_fuzz_decode_frame", []string{"P02-FMT-08"}, fuzzEnv,
			"go", "test", "./internal/storage/journal", "-run=^$", "-fuzz=^FuzzDecodeFrame$", "-fuzztime=15s"),
		execCheck(runDir, runner, "go_fuzz_frame_prefix", []string{"P02-FMT-08"}, fuzzEnv,
			"go", "test", "./internal/storage/journal", "-run=^$", "-fuzz=^FuzzFramePrefix$", "-fuzztime=15s"),
	)
	_ = os.RemoveAll(fuzzTmpDir)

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

	fmt.Printf("Phase 02 verification run: %s\n", runID)
	fmt.Printf("Manifest: %s\n", filepath.ToSlash(manifestPath))
	for _, c := range manifest.Checks {
		fmt.Printf("  %-32s %-7s (%dms) -> %s\n", c.Name, c.Status, c.DurationMS, filepath.ToSlash(c.OutputPath))
	}
	fmt.Printf("Aggregate Status: %s (%s)\n", manifest.AggregateStatus, manifest.DurabilityPlatformNote)

	if manifest.AggregateStatus != "GO" {
		return 1
	}
	return 0
}

func execCheck(runDir string, runner cmdRunner, name string, reqs, extraEnv []string, bin string, args ...string) CheckRecord {
	t0 := time.Now()
	out, exitCode, err := runner(bin, args, extraEnv)
	elapsed := time.Since(t0).Milliseconds()

	outPath := filepath.Join(runDir, name+".log")
	_ = os.WriteFile(outPath, out, 0o644)

	status := "PASS"
	if err != nil || exitCode != 0 {
		status = "FAIL"
	}

	return CheckRecord{
		Name:         name,
		Requirements: reqs,
		Command:      bin + " " + strings.Join(args, " "),
		Status:       status,
		ExitCode:     exitCode,
		DurationMS:   elapsed,
		OutputPath:   filepath.ToSlash(outPath),
	}
}

func absOrSame(p string) string {
	if abs, err := filepath.Abs(p); err == nil {
		return abs
	}
	return p
}

func detectSourceIdentifier() string {
	if _, err := os.Stat(".git"); err != nil {
		return "working-tree-no-git-repo"
	}
	out, err := exec.Command("git", "rev-parse", "--short", "HEAD").Output()
	if err != nil {
		return "git-unborn-head-working-tree"
	}
	rev := strings.TrimSpace(string(out))
	st, _ := exec.Command("git", "status", "--porcelain").Output()
	if len(bytes.TrimSpace(st)) > 0 {
		return rev + "-dirty"
	}
	return rev
}

func readGoEnv(key string) string {
	out, err := exec.Command("go", "env", key).Output()
	if err != nil {
		return "unknown"
	}
	return strings.TrimSpace(string(out))
}
