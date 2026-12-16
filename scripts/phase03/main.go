// Command phase03 executes the VerityDB Phase 03 verification suite (including
// Phase 01/02 regressions, pure MVCC & LocalStore unit/modeled tests, concurrency,
// OS subprocess crash tests, CLI smoke checks, Linux cross-vet, storage coverage,
// bounded codec fuzzing, benchmarks, and race detection), emitting manifest.json
// under artifacts/phase-03/<run-id>/.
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

// aggregateStatus ensures no subsequent PASS can mask an earlier FAIL or BLOCKED check,
// and requires authoritative Linux verification for GO.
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
	runDir := filepath.Join("artifacts", "phase-03", runID)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "failed creating artifact dir %s: %v\n", runDir, err)
		return 1
	}

	platformNote := "Authoritative Linux local filesystem durability environment"
	if runtime.GOOS != "linux" {
		platformNote = fmt.Sprintf("Executed on %s/%s; Linux local filesystem is authoritative for durability & race gates", runtime.GOOS, runtime.GOARCH)
	}

	manifest := RunManifest{
		Phase:                      "03",
		Specification:              "FTTDB-P03-01 rev 1.0",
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

	workTmpDir := filepath.Join(runDir, "tmp")
	tmpBinDir := filepath.Join(runDir, "bin-tmp")
	_ = os.MkdirAll(workTmpDir, 0o755)
	_ = os.MkdirAll(tmpBinDir, 0o755)
	defer os.RemoveAll(workTmpDir)
	defer os.RemoveAll(tmpBinDir)

	tmpEnv := []string{
		"TMP=" + absOrSame(workTmpDir),
		"TEMP=" + absOrSame(workTmpDir),
		"GOTMPDIR=" + absOrSame(workTmpDir),
	}

	ext := ""
	if runtime.GOOS == "windows" {
		ext = ".exe"
	}

	// 1. Toolchain & package inventory
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "go_version", []string{"P01-BUILD-01"}, nil, "go", "version"),
		execCheck(runDir, runner, "go_env", []string{"P01-BUILD-01"}, nil, "go", "env", "GOOS", "GOARCH", "CGO_ENABLED", "GOTOOLCHAIN"),
		execCheck(runDir, runner, "go_list_packages", []string{"P01-BUILD-01"}, nil, "go", "list", "./..."),
		execCheck(runDir, runner, "go_list_modules", []string{"P01-BUILD-01"}, nil, "go", "list", "-m", "all"),
	)

	// 2. Nonmutating gofmt + go vet + Linux cross-vet
	fmtRec := execCheck(runDir, runner, "gofmt_check", []string{"P01-BUILD-02"}, nil, "gofmt", "-l", ".")
	if fmtRec.ExitCode == 0 {
		raw, _ := os.ReadFile(fmtRec.OutputPath)
		if strings.TrimSpace(string(raw)) != "" {
			fmtRec.Status = "FAIL"
			fmtRec.Note = "unformatted Go files detected by nonmutating gofmt -l"
		}
	}
	linuxEnv := append(append([]string(nil), tmpEnv...), "GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0")
	manifest.Checks = append(manifest.Checks,
		fmtRec,
		execCheck(runDir, runner, "go_vet", []string{"P01-BUILD-02"}, tmpEnv, "go", "vet", "./..."),
		execCheck(runDir, runner, "go_vet_linux_amd64", []string{"P01-BUILD-02", "P03-GATE-01"}, linuxEnv, "go", "vet", "./..."),
	)

	// 3. Build all cmd entry points & MVCC CLI smoke workflow
	for _, bin := range []string{"verityd", "verityctl", "veritycluster"} {
		outBin := filepath.Join(tmpBinDir, bin+ext)
		manifest.Checks = append(manifest.Checks,
			execCheck(runDir, runner, "build_"+bin, []string{"P01-BUILD-03"}, tmpEnv, "go", "build", "-o", outBin, "./cmd/"+bin),
		)
	}
	ctlBin := filepath.Join(tmpBinDir, "verityctl"+ext)
	smokeDir := filepath.Join(runDir, "mvcc-smoke-store")
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "smoke_mvcc_init", []string{"P03-CLI-01"}, nil, ctlBin, "local", "init", "--dir", smokeDir, "--json"),
		execCheck(runDir, runner, "smoke_mvcc_put_1", []string{"P03-CLI-01"}, nil, ctlBin, "local", "put", "--dir", smokeDir, "--key", "a", "--value", "red", "--json"),
		execCheck(runDir, runner, "smoke_mvcc_put_2", []string{"P03-CLI-01"}, nil, ctlBin, "local", "put", "--dir", smokeDir, "--key", "a", "--value", "blue", "--json"),
		execCheck(runDir, runner, "smoke_mvcc_get_v1", []string{"P03-CLI-01"}, nil, ctlBin, "local", "get", "--dir", smokeDir, "--key", "a", "--at-version", "1", "--json"),
		execCheck(runDir, runner, "smoke_mvcc_get_many", []string{"P03-CLI-02"}, nil, ctlBin, "local", "get-many", "--dir", smokeDir, "--key", "a", "--key", "missing", "--key", "a", "--at-version", "2", "--json"),
		execCheck(runDir, runner, "smoke_mvcc_export_hist", []string{"P03-CLI-03"}, nil, ctlBin, "local", "export", "--dir", smokeDir, "--history", "--json"),
		execCheck(runDir, runner, "smoke_mvcc_verify", []string{"P03-CLI-03"}, nil, ctlBin, "local", "verify", "--dir", smokeDir, "--json"),
	)
	_ = os.RemoveAll(smokeDir)

	// 4. Full test suite (Phase 01/02 regressions + Phase 03 MVCC unit/modeled/CLI/crash/oracle + registry check)
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "go_test_all", []string{
			"MVCC-01", "P01-SPEC-02",
			"P03-INV-01", "P03-INV-02", "P03-INV-03", "P03-INV-04", "P03-INV-05", "P03-INV-06", "P03-INV-07", "P03-INV-08",
			"P03-INV-09", "P03-INV-10", "P03-INV-11", "P03-INV-12", "P03-INV-13", "P03-INV-14", "P03-INV-15", "P03-INV-16",
			"P03-HIST-01", "P03-HIST-02", "P03-HIST-03", "P03-HIST-04", "P03-HIST-05", "P03-HIST-06", "P03-HIST-07", "P03-HIST-08", "P03-HIST-09", "P03-HIST-10",
			"P03-VIEW-01", "P03-VIEW-02", "P03-VIEW-03", "P03-VIEW-04", "P03-VIEW-05", "P03-VIEW-06", "P03-VIEW-07", "P03-VIEW-08", "P03-VIEW-09", "P03-VIEW-10",
			"P03-CON-01", "P03-CON-02", "P03-CON-03", "P03-CON-04", "P03-CON-05", "P03-CON-06", "P03-CON-07",
			"P03-REC-01", "P03-REC-02", "P03-REC-03", "P03-REC-04", "P03-REC-05", "P03-REC-06", "P03-REC-07", "P03-REC-08",
			"P03-EXP-01", "P03-EXP-02", "P03-EXP-03", "P03-EXP-04", "P03-EXP-05", "P03-EXP-06",
			"P03-CLI-01", "P03-CLI-02", "P03-CLI-03",
			"P03-MODEL-01", "P03-MODEL-02", "P03-GATE-01",
		}, tmpEnv, "go", "test", "-v", "-count=1", "./..."),
		execCheck(runDir, runner, "go_test_storage_repeat", []string{"P01-BUILD-04", "P03-CON-06", "P03-MODEL-01"}, tmpEnv,
			"go", "test", "-count=3", "./internal/storage/..."),
		execCheck(runDir, runner, "go_test_mvcc_crash_explicit", []string{
			"P03-CRASH-01", "P03-CRASH-02", "P03-CRASH-03", "P03-CRASH-04", "P03-CRASH-05", "P03-CRASH-06", "P03-INV-11",
		}, tmpEnv, "go", "test", "-count=1", "-v", "./tests", "-run", "^TestMVCCCrashKill"),
	)

	// 5. Race detector (BLOCKED if host lacks cgo/gcc toolchain)
	raceRec := execCheck(runDir, runner, "go_test_race", []string{"P01-BUILD-04", "P03-VIEW-10", "P03-MODEL-02"}, tmpEnv,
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

	// 6. Coverage + bounded fuzz smoke + real benchmarks
	covProfile := filepath.Join(runDir, "coverage.out")
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "go_test_cover_storage", []string{"P03-GATE-01"}, tmpEnv,
			"go", "test", "-coverprofile="+covProfile, "./internal/storage/..."),
		execCheck(runDir, runner, "go_tool_cover_func", []string{"P03-GATE-01"}, tmpEnv,
			"go", "tool", "cover", "-func="+covProfile),
		execCheck(runDir, runner, "go_fuzz_decode_frame", []string{"P02-FMT-08"}, tmpEnv,
			"go", "test", "./internal/storage/journal", "-run=^$", "-fuzz=^FuzzDecodeFrame$", "-fuzztime=10s"),
		execCheck(runDir, runner, "go_fuzz_frame_prefix", []string{"P02-FMT-08"}, tmpEnv,
			"go", "test", "./internal/storage/journal", "-run=^$", "-fuzz=^FuzzFramePrefix$", "-fuzztime=10s"),
		execCheck(runDir, runner, "go_bench_storage", []string{"P03-GATE-01"}, tmpEnv,
			"go", "test", "-bench=.", "-benchmem", "-benchtime=250ms", "./internal/storage", "-run=^$"),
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

	fmt.Printf("Phase 03 verification run: %s\n", runID)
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
