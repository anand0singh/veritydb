// Command phase08 executes VerityDB's reproducible Phase 08 verification suite,
// captures real command exit codes, timings, fuzz smoke runs, benchmarks, and
// 3-process failover/recovery artifacts, and outputs a structured GO/NO-GO manifest.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"time"
)

type checkResult struct {
	Name        string `json:"name"`
	Command     string `json:"command"`
	ExitCode    int    `json:"exit_code"`
	DurationMS  int64  `json:"duration_ms"`
	Status      string `json:"status"` // PASS | FAIL | BLOCKED
	ArtifactLog string `json:"artifact_log"`
}

type manifest struct {
	SpecID                    string        `json:"spec_id"`
	RunID                     string        `json:"run_id"`
	Revision                  string        `json:"revision"`
	DirtyTree                 bool          `json:"dirty_tree"`
	OS                        string        `json:"os"`
	Arch                      string        `json:"arch"`
	GoVersion                 string        `json:"go_version"`
	CGOEnabled                string        `json:"cgo_enabled"`
	AuthoritativeLinux        bool          `json:"authoritative_linux_verified"`
	Checks                    []checkResult `json:"checks"`
	PassedChecks              int           `json:"passed_checks"`
	FailedChecks              int           `json:"failed_checks"`
	BlockedChecks             int           `json:"blocked_checks"`
	FinalDecision             string        `json:"final_decision"`
	SourceTreeDigestSHA256Hex string        `json:"source_tree_digest_sha256"`
}

func runCmd(runDir, name string, extraEnv []string, bin string, args ...string) checkResult {
	start := time.Now()
	cmd := exec.Command(bin, args...)
	cmd.Env = append(os.Environ(), extraEnv...)
	var buf bytes.Buffer
	cmd.Stdout = &buf
	cmd.Stderr = &buf
	err := cmd.Run()
	dur := time.Since(start).Milliseconds()

	exitCode := 0
	if err != nil {
		if ee, ok := err.(*exec.ExitError); ok {
			exitCode = ee.ExitCode()
		} else {
			exitCode = -1
			fmt.Fprintf(&buf, "\nexec error: %v\n", err)
		}
	}
	logName := name + ".log"
	_ = os.WriteFile(filepath.Join(runDir, logName), buf.Bytes(), 0o644)

	status := "PASS"
	if exitCode != 0 {
		status = "FAIL"
	}
	return checkResult{
		Name:        name,
		Command:     strings.Join(append([]string{bin}, args...), " "),
		ExitCode:    exitCode,
		DurationMS:  dur,
		Status:      status,
		ArtifactLog: logName,
	}
}

func gitOutput(args ...string) string {
	out, err := exec.Command("git", args...).Output()
	if err != nil {
		return "unknown"
	}
	return strings.TrimSpace(string(out))
}

func sourceDigest() string {
	var files []string
	_ = filepath.WalkDir(".", func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == "artifacts" || d.Name() == "bin" {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(p, ".go") || p == "go.mod" {
			files = append(files, filepath.ToSlash(p))
		}
		return nil
	})
	sort.Strings(files)
	h := sha256.New()
	for _, f := range files {
		_, _ = io.WriteString(h, f+"\n")
		if b, err := os.ReadFile(f); err == nil {
			_, _ = h.Write(b)
		}
	}
	return hex.EncodeToString(h.Sum(nil))
}

func main() {
	mode := flag.String("mode", "all", "verification mode (all|fast)")
	outRoot := flag.String("out", filepath.Join("artifacts", "phase-08"), "artifact root directory")
	flag.Parse()

	runID := time.Now().UTC().Format("20060102T150405Z") + fmt.Sprintf("-%d", os.Getpid()%10000)
	runDir, absErr := filepath.Abs(filepath.Join(*outRoot, runID))
	if absErr != nil {
		fmt.Fprintf(os.Stderr, "abs %s: %v\n", *outRoot, absErr)
		os.Exit(1)
	}
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "mkdir %s: %v\n", runDir, err)
		os.Exit(1)
	}

	cgo := os.Getenv("CGO_ENABLED")
	if cgo == "" {
		if out, err := exec.Command("go", "env", "CGO_ENABLED").Output(); err == nil {
			cgo = strings.TrimSpace(string(out))
		}
	}
	envArt := []string{"VERITYDB_PHASE08_ARTIFACT_DIR=" + runDir}

	m := manifest{
		SpecID:                    "FTTDB-P08-01",
		RunID:                     runID,
		Revision:                  gitOutput("rev-parse", "--short", "HEAD"),
		DirtyTree:                 gitOutput("status", "--porcelain") != "",
		OS:                        runtime.GOOS,
		Arch:                      runtime.GOARCH,
		GoVersion:                 runtime.Version(),
		CGOEnabled:                cgo,
		AuthoritativeLinux:        runtime.GOOS == "linux" && cgo == "1",
		SourceTreeDigestSHA256Hex: sourceDigest(),
	}

	add := func(cr checkResult) {
		m.Checks = append(m.Checks, cr)
		switch cr.Status {
		case "PASS":
			m.PassedChecks++
		case "BLOCKED":
			m.BlockedChecks++
		default:
			m.FailedChecks++
		}
		fmt.Printf("[%s] %s (%dms)\n", cr.Status, cr.Name, cr.DurationMS)
	}

	// 1. Format check.
	fmtOut, _ := exec.Command("gofmt", "-l", ".").Output()
	fmtCR := checkResult{Name: "gofmt_check", Command: "gofmt -l .", Status: "PASS", ArtifactLog: "gofmt_check.log"}
	if strings.TrimSpace(string(fmtOut)) != "" {
		fmtCR.Status = "FAIL"
		fmtCR.ExitCode = 1
	}
	_ = os.WriteFile(filepath.Join(runDir, fmtCR.ArtifactLog), fmtOut, 0o644)
	add(fmtCR)

	// 2. Vet & build.
	add(runCmd(runDir, "go_vet", nil, "go", "vet", "./..."))
	add(runCmd(runDir, "go_build_all", nil, "go", "build", "./..."))

	// 3. Focused Phase 08 unit & oracle & simulator tests.
	add(runCmd(runDir, "test_session", nil, "go", "test", "-v", "-count=1", "./internal/session/..."))
	add(runCmd(runDir, "test_raftstore_marker", nil, "go", "test", "-v", "-count=1", "-run", "TestP08", "./internal/raftstore/..."))
	add(runCmd(runDir, "test_statemachine_combined", nil, "go", "test", "-v", "-count=1", "./internal/statemachine/..."))
	add(runCmd(runDir, "test_clientsession", nil, "go", "test", "-v", "-count=1", "./internal/clientsession/..."))
	add(runCmd(runDir, "test_sessionoracle", nil, "go", "test", "-v", "-count=1", "./internal/testkit/sessionoracle/..."))
	add(runCmd(runDir, "test_raftsim_p08", nil, "go", "test", "-v", "-count=1", "-run", "TestP08", "./internal/testkit/raftsim/..."))
	add(runCmd(runDir, "test_requirements_registry", nil, "go", "test", "-v", "-count=1", "-run", "TestRequirementsRegistryConsistency", "./internal/testkit/..."))

	if *mode == "all" {
		// 4. Full test suite (race-enabled on authoritative Linux CGO_ENABLED=1).
		if runtime.GOOS == "linux" && cgo == "1" {
			add(runCmd(runDir, "go_test_race_all", envArt, "go", "test", "-race", "-count=1", "-cover", "./..."))
		} else {
			add(runCmd(runDir, "go_test_all_nocgo", envArt, "go", "test", "-count=1", "./..."))
		}

		// 5. Real 3-process Phase 08 experiments (captures p08_int_01_failover.json & p08_int_02_recovery_trials.json).
		add(runCmd(runDir, "test_p08_processes", envArt, "go", "test", "-v", "-count=1", "-run", "TestP08", "./tests/..."))

		// 6. Bounded fuzz smoke runs for VDBRES01, VDBSTA08, and VDBCLI08.
		add(runCmd(runDir, "fuzz_vdbres01", nil, "go", "test", "./internal/session", "-run=^$", "-fuzz=^FuzzDecodeAcceptedResult$", "-fuzztime=5s"))
		add(runCmd(runDir, "fuzz_vdbsta08", nil, "go", "test", "./internal/session", "-run=^$", "-fuzz=^FuzzDecodeCombinedExport$", "-fuzztime=5s"))
		add(runCmd(runDir, "fuzz_vdbcli08", nil, "go", "test", "./internal/clientsession", "-run=^$", "-fuzz=^FuzzDecodeClientSessionFile$", "-fuzztime=5s"))

		// 7. Phase 08 benchmark (new vs replay).
		add(runCmd(runDir, "bench_session_new_vs_replay", nil, "go", "test", "./tests", "-run=^$", "-bench=^BenchmarkP08SessionNewVsReplay$", "-benchmem", "-benchtime=500ms"))
	}

	if m.FailedChecks == 0 && m.BlockedChecks == 0 {
		m.FinalDecision = "GO"
	} else {
		m.FinalDecision = "NO-GO"
	}
	mb, _ := json.MarshalIndent(m, "", "  ")
	_ = os.WriteFile(filepath.Join(runDir, "manifest.json"), mb, 0o644)
	fmt.Printf("\nPhase 08 Run %s: %d passed, %d failed, %d blocked -> %s (authoritative_linux=%v)\nArtifacts: %s\n",
		runID, m.PassedChecks, m.FailedChecks, m.BlockedChecks, m.FinalDecision, m.AuthoritativeLinux, runDir)
	if m.FinalDecision != "GO" {
		os.Exit(1)
	}
}
