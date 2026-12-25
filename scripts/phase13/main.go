// Command phase13 executes VerityDB's reproducible Phase 13 verification suite,
// capturing build, vet, observer/metrics/faultctl/evidence unit tests, bounded
// fuzz runs, full Linux CGO_ENABLED=1 -race suite, real 3-process observability
// & failover trials, and honest BLOCKED status for Docker container runtime checks.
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
	Detail      string `json:"detail,omitempty"`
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
	DockerAvailable           bool          `json:"docker_available"`
	Checks                    []checkResult `json:"checks"`
	PassedChecks              int           `json:"passed_checks"`
	FailedChecks              int           `json:"failed_checks"`
	BlockedChecks             int           `json:"blocked_checks"`
	NativeDecision            string        `json:"native_decision"`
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
	mode := flag.String("mode", "all", "verification mode (all|fast|container)")
	outRoot := flag.String("out", filepath.Join("artifacts", "phase-13"), "artifact root directory")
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
	_, dockerErr := exec.LookPath("docker")
	dockerOK := dockerErr == nil
	envArt := []string{"VERITYDB_PHASE13_ARTIFACT_DIR=" + runDir}

	m := manifest{
		SpecID:                    "FTTDB-P13-01",
		RunID:                     runID,
		Revision:                  gitOutput("rev-parse", "--short", "HEAD"),
		DirtyTree:                 gitOutput("status", "--porcelain") != "",
		OS:                        runtime.GOOS,
		Arch:                      runtime.GOARCH,
		GoVersion:                 runtime.Version(),
		CGOEnabled:                cgo,
		AuthoritativeLinux:        runtime.GOOS == "linux" && cgo == "1",
		DockerAvailable:           dockerOK,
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

	if *mode != "container" {
		fmtOut, _ := exec.Command("gofmt", "-l", ".").Output()
		fmtCR := checkResult{Name: "gofmt_check", Command: "gofmt -l .", Status: "PASS", ArtifactLog: "gofmt_check.log"}
		if strings.TrimSpace(string(fmtOut)) != "" {
			fmtCR.Status = "FAIL"
			fmtCR.ExitCode = 1
		}
		_ = os.WriteFile(filepath.Join(runDir, fmtCR.ArtifactLog), fmtOut, 0o644)
		add(fmtCR)

		add(runCmd(runDir, "go_vet", nil, "go", "vet", "./..."))
		add(runCmd(runDir, "go_build_all", nil, "go", "build", "./..."))
		add(runCmd(runDir, "test_obs", nil, "go", "test", "-v", "-count=1", "./internal/obs/..."))
		add(runCmd(runDir, "test_metrics", nil, "go", "test", "-v", "-count=1", "./internal/metrics/..."))
		add(runCmd(runDir, "test_faultctl", nil, "go", "test", "-v", "-count=1", "./internal/faultctl/..."))
		add(runCmd(runDir, "test_evidence", nil, "go", "test", "-v", "-count=1", "./internal/evidence/..."))
		add(runCmd(runDir, "test_requirements_registry", nil, "go", "test", "-v", "-count=1", "-run", "TestRequirementsRegistryConsistency", "./internal/testkit/..."))

		if *mode == "all" {
			add(runCmd(runDir, "fuzz_obs", nil, "go", "test", "./internal/obs", "-run=^$", "-fuzz=^FuzzParseNDJSONLine$", "-fuzztime=3s"))
			add(runCmd(runDir, "fuzz_metrics", nil, "go", "test", "./internal/metrics", "-run=^$", "-fuzz=^FuzzMetricLabels$", "-fuzztime=3s"))
			add(runCmd(runDir, "fuzz_faultctl", nil, "go", "test", "./internal/faultctl", "-run=^$", "-fuzz=^FuzzParseAndValidateScenario$", "-fuzztime=3s"))
			if runtime.GOOS == "linux" && cgo == "1" {
				add(runCmd(runDir, "go_test_race_all", envArt, "go", "test", "-race", "-count=1", "./..."))
			} else {
				add(runCmd(runDir, "go_test_all_nocgo", envArt, "go", "test", "-count=1", "./..."))
			}
			add(runCmd(runDir, "test_p13_processes", envArt, "go", "test", "-v", "-count=1", "-run", "TestP13", "./tests/..."))
		}
	}

	if *mode == "all" || *mode == "container" {
		if !dockerOK {
			msg := "docker executable not found on PATH; P13-OPS-10 container operational path cannot run in this environment"
			_ = os.WriteFile(filepath.Join(runDir, "docker_ops_runtime.log"), []byte(msg+"\n"), 0o644)
			add(checkResult{
				Name:        "docker_ops_runtime",
				Command:     "docker compose config && docker compose build",
				Status:      "BLOCKED",
				Detail:      msg,
				ArtifactLog: "docker_ops_runtime.log",
			})
		} else {
			add(runCmd(runDir, "docker_compose_config", nil, "docker", "compose", "config"))
		}
	}

	if m.FailedChecks == 0 {
		m.NativeDecision = "GO"
	} else {
		m.NativeDecision = "NO-GO"
	}
	if m.FailedChecks == 0 && m.BlockedChecks == 0 {
		m.FinalDecision = "GO"
	} else {
		m.FinalDecision = "NO-GO"
	}
	mb, _ := json.MarshalIndent(m, "", "  ")
	_ = os.WriteFile(filepath.Join(runDir, "manifest.json"), mb, 0o644)
	fmt.Printf("\nPhase 13 Run %s: %d passed, %d failed, %d blocked -> native=%s overall=%s (authoritative_linux=%v docker=%v)\nArtifacts: %s\n",
		runID, m.PassedChecks, m.FailedChecks, m.BlockedChecks, m.NativeDecision, m.FinalDecision, m.AuthoritativeLinux, m.DockerAvailable, runDir)
	if m.FailedChecks > 0 {
		os.Exit(1)
	}
	if *mode == "container" && m.BlockedChecks > 0 {
		os.Exit(2)
	}
}
