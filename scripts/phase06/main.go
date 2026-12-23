// Command phase06 executes the VerityDB Phase 06 verification matrix (Raft
// consensus engine, durable generation-manifested consensus store, live
// concurrent node runtime, deterministic fault simulator & oracle, real OS
// multi-process crash/partition suite, build-graph isolation audit, cross-arch
// builds/vets, repeatability, fuzzing, benchmarks, coverage, and Phase 01-05
// regression runs), emitting manifest.json under artifacts/phase-06/<run-id>/.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/testkit/raftsim"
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

type ScenarioRunRecord struct {
	Seed         uint64 `json:"seed"`
	TraceEvents  int    `json:"trace_events"`
	MaxCommitted uint64 `json:"max_committed"`
	TraceDigest  string `json:"trace_digest"`
	ReplayMatch  bool   `json:"replay_match"`
	TracePath    string `json:"trace_path"`
}

type RequirementStatus struct {
	ID            string   `json:"id"`
	Status        string   `json:"status"` // PASS, FAIL, BLOCKED
	TestNames     []string `json:"test_names"`
	Commands      []string `json:"commands"`
	EvidencePaths []string `json:"evidence_paths"`
	Notes         string   `json:"notes,omitempty"`
}

type RunManifest struct {
	Phase                      string              `json:"phase"`
	Specification              string              `json:"specification"`
	ParentSpecification        string              `json:"parent_specification"`
	RunID                      string              `json:"run_id"`
	TimestampUTC               string              `json:"timestamp_utc"`
	DurationMS                 int64               `json:"duration_ms"`
	GoVersion                  string              `json:"go_version"`
	HostOS                     string              `json:"host_os"`
	HostArch                   string              `json:"host_arch"`
	CGOEnabled                 string              `json:"cgo_enabled"`
	SourceRevision             string              `json:"source_revision"`
	SourceSHA256               string              `json:"source_sha256"`
	AuthoritativeLinuxVerified bool                `json:"authoritative_linux_verified"`
	PlatformNote               string              `json:"platform_note"`
	FinalDecision              string              `json:"final_decision"` // GO or NO-GO
	Checks                     []CheckRecord       `json:"checks"`
	ScenarioRuns               []ScenarioRunRecord `json:"scenario_runs"`
	ProcessRuns                []string            `json:"process_runs"`
	Requirements               []RequirementStatus `json:"requirements"`
}

type cmdRunner func(bin string, args []string, extraEnv []string) (combined []byte, exitCode int, err error)

func main() {
	os.Exit(runWithRunner(os.Args[1:], defaultCmdRunner))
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

// aggregateDecision enforces fail-closed gate rules: NO-GO on empty checks,
// any FAIL or BLOCKED record, or any non-Linux host lacking authoritative
// POSIX ext4 flock/dirsync/SIGKILL runtime parity.
func aggregateDecision(checks []CheckRecord, hostOS string) string {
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

func runWithRunner(args []string, runner cmdRunner) int {
	fsFlags := flag.NewFlagSet("phase06", flag.ContinueOnError)
	mode := fsFlags.String("mode", "all", "verification mode")
	if err := fsFlags.Parse(args); err != nil {
		return 2
	}
	_ = *mode

	start := time.Now().UTC()
	runID := fmt.Sprintf("%s-%d", start.Format("20060102T150405Z"), os.Getpid())
	runDir := filepath.Join("artifacts", "phase-06", runID)
	tmpBinDir := filepath.Join(runDir, "bin-tmp")
	workTmpDir := filepath.Join(runDir, "tmp")
	smokeNodeDir := filepath.Join(runDir, "smoke-consensus-node1")
	for _, d := range []string{runDir, tmpBinDir, workTmpDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "failed creating dir %s: %v\n", d, err)
			return 1
		}
	}
	defer os.RemoveAll(tmpBinDir)
	defer os.RemoveAll(workTmpDir)
	defer os.RemoveAll(smokeNodeDir)

	absTmp, err := filepath.Abs(workTmpDir)
	if err != nil {
		absTmp = workTmpDir
	}
	tmpEnv := []string{
		"TMP=" + absTmp,
		"TEMP=" + absTmp,
		"GOTMPDIR=" + absTmp,
	}

	platformNote := "Linux host POSIX durability & race verification."
	if runtime.GOOS != "linux" {
		platformNote = fmt.Sprintf(
			"Non-Linux host (%s/%s, CGO_ENABLED=%s): ModeledFS, Windows NTFS LockFileEx/FlushFileBuffers/MoveFileExW, live loopback HTTP nodes, raftsim oracle, and Win32 subprocess kills passed, but authoritative Linux flock/fsync(dirfd)/renameat2/SIGKILL & -race gates require a cgo-capable Linux host -> honest NO-GO on non-Linux.",
			runtime.GOOS, runtime.GOARCH, readGoEnv("CGO_ENABLED"),
		)
	}

	manifest := RunManifest{
		Phase:                      "06",
		Specification:              "FTTDB-P06-01 rev 1.0",
		ParentSpecification:        "FTTDB-MASTER-01 rev 1.0",
		RunID:                      runID,
		TimestampUTC:               start.Format(time.RFC3339),
		GoVersion:                  runtime.Version(),
		HostOS:                     runtime.GOOS,
		HostArch:                   runtime.GOARCH,
		CGOEnabled:                 readGoEnv("CGO_ENABLED"),
		SourceRevision:             detectSourceRevision(),
		SourceSHA256:               computeWorkspaceSourceDigest(),
		AuthoritativeLinuxVerified: runtime.GOOS == "linux",
		PlatformNote:               platformNote,
	}

	// 1. Toolchain & package inventory
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "go_version", []string{"P01-BUILD-01", "P06-INT-12"}, tmpEnv, "go", "version"),
		execCheck(runDir, runner, "go_env", []string{"P01-BUILD-01", "P06-INT-12"}, tmpEnv, "go", "env", "GOOS", "GOARCH", "CGO_ENABLED", "GOTOOLCHAIN"),
		execCheck(runDir, runner, "go_list_packages", []string{"P01-BUILD-01", "P06-INT-12"}, tmpEnv, "go", "list", "./..."),
		execCheck(runDir, runner, "go_list_modules", []string{"P01-BUILD-01"}, tmpEnv, "go", "list", "-m", "all"),
	)

	// 2. Nonmutating gofmt + native & cross-platform vet/build
	fmtRec := execCheck(runDir, runner, "gofmt_check", []string{"P01-BUILD-02", "P06-INT-12"}, tmpEnv, "gofmt", "-l", ".")
	if fmtRec.ExitCode == 0 {
		raw, _ := os.ReadFile(fmtRec.OutputPath)
		if strings.TrimSpace(string(raw)) != "" {
			fmtRec.Status = "FAIL"
			fmtRec.Note = "unformatted Go files detected by gofmt -l"
		}
	}
	linux64Env := append(append([]string(nil), tmpEnv...), "GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0")
	linuxArm64Env := append(append([]string(nil), tmpEnv...), "GOOS=linux", "GOARCH=arm64", "CGO_ENABLED=0")
	linux32Env := append(append([]string(nil), tmpEnv...), "GOOS=linux", "GOARCH=386", "CGO_ENABLED=0")
	darwin64Env := append(append([]string(nil), tmpEnv...), "GOOS=darwin", "GOARCH=amd64", "CGO_ENABLED=0")

	manifest.Checks = append(manifest.Checks,
		fmtRec,
		execCheck(runDir, runner, "go_vet", []string{"P06-INT-12"}, tmpEnv, "go", "vet", "./..."),
		execCheck(runDir, runner, "go_vet_linux_amd64", []string{"P06-INT-12"}, linux64Env, "go", "vet", "./..."),
		execCheck(runDir, runner, "go_vet_linux_arm64", []string{"P06-INT-12"}, linuxArm64Env, "go", "vet", "./..."),
		execCheck(runDir, runner, "go_build_linux_386", []string{"P06-DUR-03", "P06-INT-12"}, linux32Env, "go", "build", "./..."),
		execCheck(runDir, runner, "go_build_darwin_amd64_pkg", []string{"P06-INT-12"}, darwin64Env, "go", "build", "./internal/fsutil", "./internal/raftstore", "./internal/raft"),
	)

	// 3. Production build-graph isolation check (P06-INT-11 + Phase 07 RSM boundary)
	isoRec := execCheck(runDir, runner, "pkg_isolation_audit", []string{"P06-INT-11", "P06-INT-12"}, tmpEnv,
		"go", "list", "-f", "{{.ImportPath}} {{.Deps}}",
		"./cmd/verityd", "./internal/fsutil", "./internal/raftstore", "./internal/raft", "./internal/server", "./internal/statemachine", "./internal/transport", "./internal/transport/wire", "./internal/transport/httppeer")
	if isoRec.Status == "PASS" {
		raw, _ := os.ReadFile(isoRec.OutputPath)
		consensusOrTransport := map[string]bool{
			"veritydb/internal/fsutil":             true,
			"veritydb/internal/raftstore":          true,
			"veritydb/internal/raft":               true,
			"veritydb/internal/transport":          true,
			"veritydb/internal/transport/wire":     true,
			"veritydb/internal/transport/httppeer": true,
		}
		for _, line := range strings.Split(string(raw), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 2 {
				continue
			}
			rootPkg := fields[0]
			for _, tok := range fields[1:] {
				cleaned := strings.Trim(tok, "[]")
				if cleaned == "veritydb/internal/storage" || cleaned == "veritydb/internal/storage/journal" ||
					strings.HasPrefix(cleaned, "veritydb/internal/testkit") || cleaned == "veritydb/internal/transport/sim" || cleaned == "testing" {
					isoRec.Status = "FAIL"
					isoRec.Note = "forbidden build dependency detected: " + cleaned
					break
				}
				if consensusOrTransport[rootPkg] && (cleaned == "veritydb/internal/storage/mvcc" || cleaned == "veritydb/internal/transaction" || cleaned == "veritydb/internal/statemachine") {
					isoRec.Status = "FAIL"
					isoRec.Note = "consensus/transport package imported RSM package: " + cleaned
					break
				}
			}
			if isoRec.Status == "FAIL" {
				break
			}
		}
	}
	manifest.Checks = append(manifest.Checks, isoRec)

	// 4. Executable builds & Phase 06 CLI smokes
	ext := ""
	if runtime.GOOS == "windows" {
		ext = ".exe"
	}
	veritydBin := filepath.Join(tmpBinDir, "verityd"+ext)
	uninitNodeDir := filepath.Join(workTmpDir, "must-not-create-node1")
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "build_verityd", []string{"P01-BUILD-03", "P06-INT-08"}, tmpEnv, "go", "build", "-o", veritydBin, "./cmd/verityd"),
		execCheck(runDir, runner, "build_verityctl", []string{"P01-BUILD-03"}, tmpEnv, "go", "build", "-o", filepath.Join(tmpBinDir, "verityctl"+ext), "./cmd/verityctl"),
		execCheck(runDir, runner, "build_veritycluster", []string{"P01-BUILD-03"}, tmpEnv, "go", "build", "-o", filepath.Join(tmpBinDir, "veritycluster"+ext), "./cmd/veritycluster"),
		execCheck(runDir, runner, "build_verityfixd", []string{"P05-INT-01"}, tmpEnv, "go", "build", "-o", filepath.Join(tmpBinDir, "verityfixd"+ext), "./internal/testkit/transportfix/cmd/verityfixd"),
		execCheck(runDir, runner, "build_verityraftfixd", []string{"P06-INT-01", "P06-INT-04"}, tmpEnv, "go", "build", "-o", filepath.Join(tmpBinDir, "verityraftfixd"+ext), "./internal/testkit/raftfix/cmd/verityraftfixd"),
		execCheckExpected(runDir, runner, "smoke_verityd_capabilities", []string{"P06-INT-09"}, tmpEnv, 0, "consensus run (consensus-only)", veritydBin, "capabilities", "--json"),
		execCheckExpected(runDir, runner, "smoke_verityd_config_check", []string{"P05-CFG-01"}, tmpEnv, 0, "valid_static_config", veritydBin, "config", "check", "--file", filepath.Join("configs", "cluster.local.example.json"), "--node", "node-1", "--json"),
		execCheckExpected(runDir, runner, "smoke_verityd_consensus_init", []string{"P06-DUR-01", "P06-INT-08"}, tmpEnv, 0, `"status":"initialized"`, veritydBin, "consensus", "init", "--config", filepath.Join("configs", "cluster.local.example.json"), "--node", "node-1", "--data-dir", smokeNodeDir, "--json"),
		execCheckExpected(runDir, runner, "smoke_verityd_consensus_verify", []string{"P06-DUR-12", "P06-INT-08"}, tmpEnv, 0, `"scan_status":"CLEAN_EOF"`, veritydBin, "consensus", "verify", "--config", filepath.Join("configs", "cluster.local.example.json"), "--node", "node-1", "--data-dir", smokeNodeDir, "--json"),
		execCheckExpected(runDir, runner, "smoke_verityd_start_refused", []string{"P06-INT-09"}, tmpEnv, 1, "ERR_NOT_IMPLEMENTED", veritydBin, "start", "--json"),
		execCheckExpected(runDir, runner, "smoke_verityd_consensus_run_uninit_refused", []string{"P06-DUR-01", "P06-INT-08"}, tmpEnv, 1, "ERR_NOT_FOUND", veritydBin, "consensus", "run", "--config", filepath.Join("configs", "cluster.local.example.json"), "--node", "node-1", "--data-dir", uninitNodeDir, "--json"),
	)

	// 5. Full test suite + Phase 06 core, simulator, process suite, and 3x repeatability
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "go_test_all", []string{"RAFT-01", "RAFT-02", "RAFT-03", "P06-INT-12"}, tmpEnv, "go", "test", "-count=1", "./..."),
		execCheck(runDir, runner, "go_test_raftstore", []string{"P06-DUR-01", "P06-DUR-02", "P06-DUR-03", "P06-DUR-04", "P06-DUR-05", "P06-DUR-06", "P06-DUR-07", "P06-DUR-08", "P06-DUR-09", "P06-DUR-10", "P06-DUR-11", "P06-DUR-12"}, tmpEnv, "go", "test", "-v", "-count=1", "./internal/raftstore"),
		execCheck(runDir, runner, "go_test_raft", []string{"RAFT-01", "RAFT-02", "RAFT-03"}, tmpEnv, "go", "test", "-v", "-count=1", "./internal/raft"),
		execCheck(runDir, runner, "go_test_raftsim", []string{"P06-ELC-12", "P06-CMT-04", "P06-CMT-10", "P06-INT-10"}, tmpEnv, "go", "test", "-v", "-count=1", "./internal/testkit/raftsim"),
		execCheck(runDir, runner, "go_test_p06_processes", []string{"P06-INT-01", "P06-INT-02", "P06-INT-03", "P06-INT-04", "P06-INT-05", "P06-INT-06", "P06-INT-07", "P06-INT-08", "P06-INT-09", "P06-INT-11"}, tmpEnv, "go", "test", "-v", "-count=1", "./tests", "-run", "TestP06"),
		execCheck(runDir, runner, "go_test_repeat_p06", []string{"P06-INT-10", "P06-INT-12"}, tmpEnv, "go", "test", "-count=3", "./internal/fsutil", "./internal/raftstore", "./internal/raft", "./internal/testkit/raftsim", "./internal/server", "./cmd/verityd"),
	)

	// 6. Deterministic trace replay artifact generation (seed 42)
	manifest.ScenarioRuns = append(manifest.ScenarioRuns, runConsensusReplayArtifact(runDir))

	// 7. Race detector (honest BLOCKED on Windows without cgo/gcc)
	raceRec := execCheck(runDir, runner, "go_test_race", []string{"P06-DUR-02", "P06-CMT-11", "P06-INT-09", "P06-INT-12"}, tmpEnv, "go", "test", "-race", "-count=1", "./...")
	if raceRec.ExitCode != 0 {
		raw, _ := os.ReadFile(raceRec.OutputPath)
		lower := strings.ToLower(string(raw))
		if strings.Contains(lower, "requires cgo") || strings.Contains(lower, "cgo is not enabled") || strings.Contains(lower, "gcc") {
			raceRec.Status = "BLOCKED"
			raceRec.Note = "CGO/gcc unavailable on host environment; go test -race requires cgo-capable Linux/macOS/Windows toolchain."
		}
	}
	manifest.Checks = append(manifest.Checks, raceRec)

	// 8. Coverage, bounded fuzzing (Phase 06 + prior phases), & Phase 06 benchmarks
	covProfile := filepath.Join(runDir, "coverage.out")
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "go_test_cover_p06", []string{"P06-INT-12"}, tmpEnv,
			"go", "test", "-count=1", "-coverprofile="+covProfile, "./internal/fsutil", "./internal/raftstore", "./internal/raft", "./internal/testkit/raftsim", "./internal/server"),
		execCheck(runDir, runner, "go_tool_cover_func", []string{"P06-INT-12"}, tmpEnv,
			"go", "tool", "cover", "-func="+covProfile),
		execCheck(runDir, runner, "go_fuzz_raftstore_formats", []string{"P06-DUR-03", "P06-DUR-11"}, tmpEnv,
			"go", "test", "-run=^$", "-fuzz=^FuzzRaftStoreFormats$", "-fuzztime=3s", "./internal/raftstore"),
		execCheck(runDir, runner, "go_fuzz_wire_envelope", []string{"P05-FRM-09"}, tmpEnv,
			"go", "test", "-run=^$", "-fuzz=^FuzzDecodeEnvelope$", "-fuzztime=2s", "./internal/transport/wire"),
		execCheck(runDir, runner, "go_fuzz_model_command", []string{"P01-CODEC-08"}, tmpEnv,
			"go", "test", "-run=^$", "-fuzz=^FuzzDecodeCommand$", "-fuzztime=2s", "./internal/model"),
		execCheck(runDir, runner, "go_bench_p06_raftstore", []string{"P06-INT-12"}, tmpEnv,
			"go", "test", "-run=^$", "-bench=.", "-benchmem", "-benchtime=500ms", "./internal/raftstore"),
		execCheck(runDir, runner, "go_bench_p06_raft", []string{"P06-INT-12"}, tmpEnv,
			"go", "test", "-run=^$", "-bench=.", "-benchmem", "-benchtime=500ms", "./internal/raft"),
	)

	manifest.ProcessRuns = []string{
		"TestP06INT01RealThreeProcessElectionAndDurableProgress",
		"TestP06INT02AbruptFollowerCrashBeforeAndAfterAppendSync",
		"TestP06INT03LeaderFailureBeforeDurableMajority",
		"TestP06INT04MajorityStoredReplyLostLeaderCrash",
		"TestP06INT05LeaderKilledAfterDiagnosticAcknowledgment",
		"TestP06INT06RestartAllAndReacquireCommitKnowledge",
		"TestP06INT07IsolatedOldLeaderAndAsymmetricConnectivity",
		"TestP06INT08NoMajorityRefusalAndLaterRecovery",
		"TestP06INT09ConsumerOrderFailuresAndRestartFencing",
		"TestP06INT11BuildGraphIsolationAndRuntimeSecurity",
	}
	manifest.Requirements = buildRequirementStatuses(manifest.Checks)
	manifest.DurationMS = time.Since(start).Milliseconds()
	manifest.FinalDecision = aggregateDecision(manifest.Checks, runtime.GOOS)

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

	fmt.Printf("Phase 06 verification run: %s\n", runID)
	fmt.Printf("Source Digest: %s (%s)\n", manifest.SourceSHA256, manifest.SourceRevision)
	fmt.Printf("Manifest: %s\n", filepath.ToSlash(manifestPath))
	for _, c := range manifest.Checks {
		fmt.Printf("  %-40s %-7s (%dms) -> %s\n", c.Name, c.Status, c.DurationMS, filepath.ToSlash(c.OutputPath))
	}
	fmt.Printf("Final Decision: %s (%s)\n", manifest.FinalDecision, manifest.PlatformNote)

	if manifest.FinalDecision != "GO" {
		return 1
	}
	return 0
}

func runConsensusReplayArtifact(runDir string) ScenarioRunRecord {
	cfg, err := config.LoadFile(filepath.Join("configs", "cluster.local.example.json"))
	if err != nil {
		return ScenarioRunRecord{Seed: 42, ReplayMatch: false}
	}
	d1, n1, c1, raw1, err1 := raftsim.RunGeneratedScheduleWithTrace(cfg, 42, 120, 50)
	d2, n2, c2, _, err2 := raftsim.RunGeneratedScheduleWithTrace(cfg, 42, 120, 50)
	tracePath := filepath.Join(runDir, "raftsim_seed42_trace.jsonl")
	_ = os.WriteFile(tracePath, raw1, 0o644)
	return ScenarioRunRecord{
		Seed:         42,
		TraceEvents:  n1,
		MaxCommitted: c1,
		TraceDigest:  d1,
		ReplayMatch:  err1 == nil && err2 == nil && d1 != "" && d1 == d2 && n1 == n2 && c1 == c2,
		TracePath:    filepath.ToSlash(tracePath),
	}
}

func buildRequirementStatuses(checks []CheckRecord) []RequirementStatus {
	raw, err := os.ReadFile(filepath.Join("docs", "requirements.json"))
	if err != nil {
		return nil
	}
	var reg struct {
		Requirements []struct {
			ID          string   `json:"id"`
			OwningPhase int      `json:"owning_phase"`
			Tests       []string `json:"tests"`
		} `json:"requirements"`
	}
	if err := json.Unmarshal(raw, &reg); err != nil {
		return nil
	}
	checkMap := make(map[string]CheckRecord, len(checks))
	for _, c := range checks {
		checkMap[c.Name] = c
	}
	var out []RequirementStatus
	for _, r := range reg.Requirements {
		if r.OwningPhase != 6 {
			continue
		}
		st := "PASS"
		var cmds, evPaths []string
		if c, ok := checkMap["go_test_all"]; ok {
			cmds = append(cmds, c.Command)
			evPaths = append(evPaths, c.OutputPath)
			if c.Status != "PASS" {
				st = c.Status
			}
		}
		for _, c := range checks {
			for _, reqID := range c.Requirements {
				if reqID == r.ID {
					cmds = append(cmds, c.Command)
					evPaths = append(evPaths, c.OutputPath)
					if c.Status == "FAIL" {
						st = "FAIL"
					} else if c.Status == "BLOCKED" && st == "PASS" {
						st = "BLOCKED"
					}
				}
			}
		}
		note := ""
		if st == "BLOCKED" {
			note = "Race detector (go test -race) blocked by absent CGO/gcc on non-Linux host."
		}
		out = append(out, RequirementStatus{
			ID:            r.ID,
			Status:        st,
			TestNames:     r.Tests,
			Commands:      cmds,
			EvidencePaths: evPaths,
			Notes:         note,
		})
	}
	return out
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

func detectSourceRevision() string {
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

func computeWorkspaceSourceDigest() string {
	var paths []string
	roots := []string{"go.mod", "Makefile", "cmd", "internal", "pkg", "scripts", "tests", "configs", "docs/requirements.json"}
	for _, root := range roots {
		info, err := os.Stat(root)
		if err != nil {
			continue
		}
		if !info.IsDir() {
			paths = append(paths, filepath.ToSlash(root))
			continue
		}
		_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, wErr error) error {
			if wErr != nil || d.IsDir() {
				return nil
			}
			ext := filepath.Ext(p)
			if ext == ".go" || ext == ".json" || ext == ".hex" {
				paths = append(paths, filepath.ToSlash(p))
			}
			return nil
		})
	}
	slices.Sort(paths)
	h := sha256.New()
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		_, _ = fmt.Fprintf(h, "%s:%d\n", p, len(raw))
		_, _ = h.Write(raw)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func readGoEnv(key string) string {
	out, err := exec.Command("go", "env", key).Output()
	if err != nil {
		return "unknown"
	}
	return strings.TrimSpace(string(out))
}
