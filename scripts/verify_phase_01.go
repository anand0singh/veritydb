// Command verify_phase_01 executes all Phase 01 verification gates from a clean
// state, captures raw outputs under a unique artifacts/phase-01/ run directory,
// and emits a machine-readable manifest.json preserving any failure or blocker.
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
	Phase               string        `json:"phase"`
	Specification       string        `json:"specification"`
	ParentSpecification string        `json:"parent_specification"`
	RunID               string        `json:"run_id"`
	StartedAt           string        `json:"started_at"`
	DurationMS          int64         `json:"duration_ms"`
	SourceIdentifier    string        `json:"source_identifier"`
	GoVersion           string        `json:"go_version"`
	HostOS              string        `json:"host_os"`
	HostArch            string        `json:"host_arch"`
	CGOEnabled          string        `json:"cgo_enabled"`
	AggregateStatus     string        `json:"aggregate_status"` // GO or NO-GO
	Checks              []CheckRecord `json:"checks"`
}

func main() {
	os.Exit(run())
}

func run() int {
	start := time.Now().UTC()
	runID := fmt.Sprintf("run-%s-%d", start.Format("20060102T150405Z"), os.Getpid())
	runDir := filepath.Join("artifacts", "phase-01", runID)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "failed creating artifact dir %s: %v\n", runDir, err)
		return 1
	}

	manifest := RunManifest{
		Phase:               "01",
		Specification:       "FTTDB-P01-01 rev 1.0",
		ParentSpecification: "FTTDB-MASTER-01 rev 1.0",
		RunID:               runID,
		StartedAt:           start.Format(time.RFC3339),
		SourceIdentifier:    detectSourceIdentifier(),
		GoVersion:           runtime.Version(),
		HostOS:              runtime.GOOS,
		HostArch:            runtime.GOARCH,
		CGOEnabled:          readGoEnv("CGO_ENABLED"),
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
		execCheck(runDir, "go_version", []string{"P01-BUILD-01"}, "go", "version"),
		execCheck(runDir, "go_env", []string{"P01-BUILD-01"}, "go", "env", "GOOS", "GOARCH", "CGO_ENABLED", "GOTOOLCHAIN"),
		execCheck(runDir, "go_list_packages", []string{"P01-BUILD-01"}, "go", "list", "./..."),
		execCheck(runDir, "go_list_modules", []string{"P01-BUILD-01"}, "go", "list", "-m", "all"),
	)

	// 2. Nonmutating gofmt check + go vet
	fmtRec := execCheck(runDir, "gofmt_check", []string{"P01-BUILD-02"}, "gofmt", "-l", ".")
	if fmtRec.ExitCode == 0 {
		raw, _ := os.ReadFile(fmtRec.OutputPath)
		if strings.TrimSpace(string(raw)) != "" {
			fmtRec.Status = "FAIL"
			fmtRec.Note = "unformatted Go files detected by nonmutating gofmt -l"
		}
	}
	manifest.Checks = append(manifest.Checks,
		fmtRec,
		execCheck(runDir, "go_vet", []string{"P01-BUILD-02"}, "go", "vet", "./..."),
	)

	// 3. Build all cmd entry points into disposable dir + smoke checks
	for _, bin := range []string{"verityd", "verityctl", "veritycluster"} {
		outBin := filepath.Join(tmpBinDir, bin+ext)
		manifest.Checks = append(manifest.Checks,
			execCheck(runDir, "build_"+bin, []string{"P01-BUILD-03"}, "go", "build", "-o", outBin, "./cmd/"+bin),
		)
	}
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, "smoke_verityd_config_check", []string{"P01-BUILD-03", "P01-CLI-01"},
			filepath.Join(tmpBinDir, "verityd"+ext), "config", "check", "--file", filepath.Join("configs", "cluster.local.example.json"), "--json"),
		execCheck(runDir, "smoke_verityctl_model_inspect", []string{"P01-BUILD-03", "P01-CLI-01"},
			filepath.Join(tmpBinDir, "verityctl"+ext), "model", "inspect", "--hex-file", filepath.Join("internal", "model", "testdata", "golden_transfer.hex"), "--json"),
	)

	// 4. Unit, integration, repeatability, and coverage tests
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, "go_test_all", []string{
			"P01-CFG-01", "P01-CFG-02", "P01-CFG-03", "P01-CFG-04", "P01-CFG-05", "P01-CFG-06", "P01-CFG-07", "P01-CFG-08",
			"P01-MOD-01", "P01-MOD-02", "P01-MOD-03", "P01-MOD-04", "P01-MOD-05",
			"P01-CMD-01", "P01-CMD-02", "P01-CMD-03", "P01-CMD-04", "P01-CMD-05",
			"P01-CODEC-01", "P01-CODEC-02", "P01-CODEC-03", "P01-CODEC-04", "P01-CODEC-05", "P01-CODEC-06", "P01-CODEC-07",
			"P01-ERR-01", "P01-CLI-01", "P01-CLI-02", "P01-FIX-01", "P01-SPEC-01", "P01-SPEC-02",
		}, "go", "test", "-v", "-count=1", "./..."),
		execCheck(runDir, "go_test_repeat", []string{"P01-BUILD-04"},
			"go", "test", "-count=3", "./internal/model", "./internal/config", "./internal/testkit"),
	)

	// 5. Race detector check (honestly classify missing cgo/gcc as BLOCKED)
	raceRec := execCheck(runDir, "go_test_race", []string{"P01-BUILD-04"}, "go", "test", "-race", "-count=1", "./...")
	if raceRec.Status == "FAIL" {
		raw, _ := os.ReadFile(raceRec.OutputPath)
		txt := string(raw)
		if strings.Contains(txt, "requires cgo") || strings.Contains(txt, "C compiler") {
			raceRec.Status = "BLOCKED"
			raceRec.Note = "host lacks cgo/gcc race-detector toolchain; must execute go test -race on cgo-capable Linux/CI host"
		}
	}
	manifest.Checks = append(manifest.Checks, raceRec)

	// 6. Coverage profile + bounded fuzz smoke test
	covProfile := filepath.Join(runDir, "coverage.out")
	fuzzTmpDir := filepath.Join(runDir, "fuzz-tmp")
	_ = os.MkdirAll(fuzzTmpDir, 0o755)
	fuzzRec := execCheckWithEnv(runDir, "go_fuzz_smoke", []string{"P01-CODEC-08"},
		[]string{"TMP=" + absOrSame(fuzzTmpDir), "TEMP=" + absOrSame(fuzzTmpDir), "GOTMPDIR=" + absOrSame(fuzzTmpDir)},
		"go", "test", "./internal/model", "-run=^$", "-fuzz=^FuzzDecodeCommand$", "-fuzztime=10s")
	_ = os.RemoveAll(fuzzTmpDir)
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, "go_test_cover", []string{"P01-GATE-01"}, "go", "test", "-coverprofile="+covProfile, "./internal/...", "./pkg/..."),
		execCheck(runDir, "go_tool_cover_func", []string{"P01-GATE-01"}, "go", "tool", "cover", "-func="+covProfile),
		fuzzRec,
	)

	manifest.DurationMS = time.Since(start).Milliseconds()

	allPassed := true
	for _, c := range manifest.Checks {
		if c.Status != "PASS" {
			allPassed = false
			break
		}
	}
	if allPassed {
		manifest.AggregateStatus = "GO"
	} else {
		manifest.AggregateStatus = "NO-GO"
	}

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

	fmt.Printf("Phase 01 verification run: %s\n", runID)
	fmt.Printf("Manifest: %s\n", filepath.ToSlash(manifestPath))
	for _, c := range manifest.Checks {
		fmt.Printf("  %-32s %-7s (%dms) -> %s\n", c.Name, c.Status, c.DurationMS, filepath.ToSlash(c.OutputPath))
	}
	fmt.Printf("Aggregate Status: %s\n", manifest.AggregateStatus)

	if !allPassed {
		return 1
	}
	return 0
}

func execCheck(runDir, name string, reqs []string, bin string, args ...string) CheckRecord {
	return execCheckWithEnv(runDir, name, reqs, nil, bin, args...)
}

func execCheckWithEnv(runDir, name string, reqs, extraEnv []string, bin string, args ...string) CheckRecord {
	t0 := time.Now()
	cmd := exec.Command(bin, args...)
	if len(extraEnv) > 0 {
		cmd.Env = append(os.Environ(), extraEnv...)
	}
	var combined bytes.Buffer
	cmd.Stdout = &combined
	cmd.Stderr = &combined
	err := cmd.Run()
	elapsed := time.Since(t0).Milliseconds()

	outPath := filepath.Join(runDir, name+".log")
	_ = os.WriteFile(outPath, combined.Bytes(), 0o644)

	exitCode := 0
	status := "PASS"
	if err != nil {
		status = "FAIL"
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			exitCode = exitErr.ExitCode()
		} else {
			exitCode = -1
			_, _ = fmt.Fprintf(&combined, "\nexec error: %v\n", err)
			_ = os.WriteFile(outPath, combined.Bytes(), 0o644)
		}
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
