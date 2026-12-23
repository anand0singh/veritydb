// Command phase05 runs the reproducible VerityDB Phase 05 verification gate:
// toolchain & package isolation audit, gofmt/go vet/Linux cross-vet/32-bit build check,
// builds (verityd, verityctl, veritycluster, verityfixd), full regression suite,
// deterministic simulator scenario corpus & replay verification, real subprocess transport
// integration tests, repeatability runs, race detection (honest BLOCKED on cgo-disabled hosts),
// coverage, bounded fuzz targets, and transport codec/loopback benchmarks.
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
	"sort"
	"strings"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/transport/sim"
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

type RequirementStatus struct {
	ID            string   `json:"id"`
	Status        string   `json:"status"` // PASS, FAIL, BLOCKED
	TestNames     []string `json:"test_names"`
	Commands      []string `json:"commands"`
	EvidencePaths []string `json:"evidence_paths"`
	Notes         string   `json:"notes,omitempty"`
}

type ScenarioRunRecord struct {
	ID          string `json:"id"`
	Seed        uint64 `json:"seed"`
	StepLimit   uint64 `json:"step_limit"`
	TraceEvents int    `json:"trace_events"`
	TraceDigest string `json:"trace_digest_sha256"`
	ReplayMatch bool   `json:"replay_match"`
	TracePath   string `json:"trace_path"`
}

type RunManifest struct {
	SchemaVersion        int                 `json:"schema_version"`
	Phase                string              `json:"phase"`
	Specification        string              `json:"specification"`
	ParentSpecification  string              `json:"parent_specification"`
	RunID                string              `json:"run_id"`
	TimestampUTC         string              `json:"timestamp_utc"`
	HostOS               string              `json:"host_os"`
	HostArch             string              `json:"host_arch"`
	GoVersion            string              `json:"go_version"`
	SourceRevision       string              `json:"source_revision"`
	SourceSHA256         string              `json:"source_sha256"`
	PlatformNote         string              `json:"platform_note"`
	PriorPhaseGate       string              `json:"prior_phase_gate"`
	Checks               []CheckRecord       `json:"checks"`
	Requirements         []RequirementStatus `json:"requirements"`
	ScenarioRuns         []ScenarioRunRecord `json:"scenario_runs"`
	ProcessRuns          []string            `json:"process_runs"`
	ResourceObservations map[string]any      `json:"resource_observations"`
	FinalDecision        string              `json:"final_decision"` // GO or NO_GO
	DurationMS           int64               `json:"duration_ms"`
}

type cmdRunner func(bin string, args []string, extraEnv []string) (combined []byte, exitCode int, err error)

func main() {
	mode := flag.String("mode", "all", "verification mode: all, scenarios, or processes")
	flag.Parse()
	os.Exit(runWithMode(*mode, defaultCmdRunner))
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

// aggregateDecision ensures zero FAIL or BLOCKED checks may be masked by later passes
// and enforces Linux + -race verification before returning GO.
func aggregateDecision(checks []CheckRecord, hostOS string) string {
	if len(checks) == 0 {
		return "NO_GO"
	}
	for _, c := range checks {
		if c.Status != "PASS" {
			return "NO_GO"
		}
	}
	if hostOS != "linux" {
		return "NO_GO"
	}
	return "GO"
}

func detectSourceRevision() string {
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

func computeWorkspaceSourceDigest() string {
	var paths []string
	roots := []string{"cmd", "internal", "pkg", "configs", "docs", "scripts", "tests", "go.mod", "Makefile", "README.md"}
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

func runWithMode(mode string, runner cmdRunner) int {
	switch mode {
	case "scenarios":
		out, code, _ := runner("go", []string{"test", "-v", "-count=1", "./internal/transport/sim"}, nil)
		fmt.Print(string(out))
		if code != 0 {
			return code
		}
		return 0
	case "processes":
		out, code, _ := runner("go", []string{"test", "-v", "-count=1", "./tests", "-run", "TestP05INT"}, nil)
		fmt.Print(string(out))
		return code
	case "all":
	default:
		fmt.Fprintf(os.Stderr, "unknown mode %q (expected all|scenarios|processes)\n", mode)
		return 2
	}

	start := time.Now().UTC()
	runID := start.Format("20060102T150405Z")
	runDir := filepath.Join("artifacts", "phase-05", runID)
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

	platformNote := "Non-Linux host (" + runtime.GOOS + "): loopback sockets, subprocess kill/restart, and simulator verified; authoritative Linux signals and -race require Linux+CGO."
	if runtime.GOOS == "linux" {
		platformNote = "Linux host verified."
	}

	manifest := RunManifest{
		SchemaVersion:       1,
		Phase:               "05",
		Specification:       "FTTDB-P05-01 rev 1.0",
		ParentSpecification: "FTTDB-MASTER-01 rev 1.0",
		RunID:               runID,
		TimestampUTC:        start.Format(time.RFC3339),
		HostOS:              runtime.GOOS,
		HostArch:            runtime.GOARCH,
		GoVersion:           runtime.Version(),
		SourceRevision:      detectSourceRevision(),
		SourceSHA256:        computeWorkspaceSourceDigest(),
		PlatformNote:        platformNote,
		PriorPhaseGate:      "docs/phases/phase-04-report.md + artifacts/phase-04/20261216T003655Z/manifest.json (37 non-race PASS; go_test_race BLOCKED on Windows CGO_ENABLED=0)",
	}

	// 1. Toolchain & package graph
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "go_version", []string{"P05-INT-10"}, tmpEnv, "go", "version"),
		execCheck(runDir, runner, "go_env", []string{"P05-INT-10"}, tmpEnv, "go", "env", "GOOS", "GOARCH", "CGO_ENABLED", "GOTOOLCHAIN"),
		execCheck(runDir, runner, "go_list_packages", []string{"P05-INT-10"}, tmpEnv, "go", "list", "./..."),
		execCheck(runDir, runner, "go_list_modules", []string{"P05-INT-10"}, tmpEnv, "go", "list", "-m", "all"),
	)

	// 2. Formatting, static vet, Linux cross-vet, and 32-bit cross-build check (P05-FRM-04)
	fmtRec := execCheck(runDir, runner, "gofmt_check", []string{"P05-INT-10"}, tmpEnv, "gofmt", "-l", ".")
	if fmtRec.ExitCode == 0 {
		raw, _ := os.ReadFile(fmtRec.OutputPath)
		if strings.TrimSpace(string(raw)) != "" {
			fmtRec.Status = "FAIL"
			fmtRec.Note = "gofmt reported unformatted files"
		}
	}
	linux64Env := append(append([]string(nil), tmpEnv...), "GOOS=linux", "GOARCH=amd64", "CGO_ENABLED=0")
	linux32Env := append(append([]string(nil), tmpEnv...), "GOOS=linux", "GOARCH=386", "CGO_ENABLED=0")
	manifest.Checks = append(manifest.Checks,
		fmtRec,
		execCheck(runDir, runner, "go_vet", []string{"P05-INT-10"}, tmpEnv, "go", "vet", "./..."),
		execCheck(runDir, runner, "go_vet_linux_amd64", []string{"P05-INT-10"}, linux64Env, "go", "vet", "./..."),
		execCheck(runDir, runner, "go_build_linux_386", []string{"P05-FRM-04"}, linux32Env, "go", "build", "./..."),
	)

	// 3. Build-graph isolation check (P05-I14, P05-I15, P05-INT-07)
	isoRec := execCheck(runDir, runner, "pkg_isolation_audit", []string{"P05-I14", "P05-I15", "P05-INT-07"}, tmpEnv,
		"go", "list", "-f", "{{.ImportPath}} {{.Deps}}",
		"./cmd/verityd", "./internal/server", "./internal/transport", "./internal/transport/wire", "./internal/transport/httppeer")
	if isoRec.Status == "PASS" {
		raw, _ := os.ReadFile(isoRec.OutputPath)
		for _, line := range strings.Split(string(raw), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 2 {
				continue
			}
			rootPkg := fields[0]
			isTransport := strings.HasPrefix(rootPkg, "veritydb/internal/transport")
			for _, tok := range fields[1:] {
				dep := strings.Trim(tok, "[]")
				if dep == "veritydb/internal/storage" || dep == "veritydb/internal/storage/journal" ||
					strings.HasPrefix(dep, "veritydb/internal/testkit") || dep == "veritydb/internal/transport/sim" {
					isoRec.Status = "FAIL"
					isoRec.Note = "forbidden import detected in " + rootPkg + ": " + dep
					break
				}
				if isTransport && (dep == "veritydb/internal/transaction" || dep == "veritydb/internal/storage/mvcc" || dep == "veritydb/internal/statemachine") {
					isoRec.Status = "FAIL"
					isoRec.Note = "transport isolation violation in " + rootPkg + ": " + dep
					break
				}
			}
			if isoRec.Status == "FAIL" {
				break
			}
		}
	}
	manifest.Checks = append(manifest.Checks, isoRec)

	// 4. Executable builds & normal verityd CLI smoke checks
	ext := ""
	if runtime.GOOS == "windows" {
		ext = ".exe"
	}
	veritydBin := filepath.Join(tmpBinDir, "verityd"+ext)
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "build_verityd", []string{"P05-INT-01", "P05-INT-07"}, tmpEnv, "go", "build", "-o", veritydBin, "./cmd/verityd"),
		execCheck(runDir, runner, "build_verityctl", []string{"P05-INT-08"}, tmpEnv, "go", "build", "-o", filepath.Join(tmpBinDir, "verityctl"+ext), "./cmd/verityctl"),
		execCheck(runDir, runner, "build_veritycluster", []string{"P05-INT-10"}, tmpEnv, "go", "build", "-o", filepath.Join(tmpBinDir, "veritycluster"+ext), "./cmd/veritycluster"),
		execCheck(runDir, runner, "build_verityfixd", []string{"P05-RPC-10", "P05-INT-01"}, tmpEnv, "go", "build", "-o", filepath.Join(tmpBinDir, "verityfixd"+ext), "./internal/testkit/transportfix/cmd/verityfixd"),
		execCheckExpected(runDir, runner, "smoke_verityd_capabilities", []string{"P05-INT-07", "P05-I19"}, tmpEnv, 0, "transport (transport-only)", veritydBin, "capabilities", "--json"),
		execCheckExpected(runDir, runner, "smoke_verityd_config_check", []string{"P05-CFG-01"}, tmpEnv, 0, "valid_static_config", veritydBin, "config", "check", "--file", filepath.Join("configs", "cluster.local.example.json"), "--node", "node-1", "--json"),
	)

	// 5. Full test suite (Phases 01..05 unit, simulator, HTTP, runtime, CLI, crash/upgrade, registry consistency)
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "go_test_all", []string{"NET-01", "P05-INT-08", "P05-INT-10"}, tmpEnv, "go", "test", "-count=1", "./..."),
		execCheck(runDir, runner, "go_test_sim", []string{"P05-SIM-01", "P05-SIM-12", "P05-I16", "P05-I17"}, tmpEnv, "go", "test", "-v", "-count=1", "./internal/transport/sim"),
		execCheck(runDir, runner, "go_test_p05_processes", []string{"P05-INT-01", "P05-INT-02", "P05-INT-03", "P05-INT-04", "P05-INT-05", "P05-INT-06", "P05-INT-07", "P05-INT-08"}, tmpEnv, "go", "test", "-v", "-count=1", "./tests", "-run", "TestP05INT"),
		execCheck(runDir, runner, "go_test_repeat_p05", []string{"P05-I08", "P05-I10", "P05-I16"}, tmpEnv, "go", "test", "-count=3", "./internal/config", "./internal/transport", "./internal/transport/wire", "./internal/transport/httppeer", "./internal/transport/sim", "./internal/server"),
	)

	// 6. Deterministic trace replay artifact generation (seed 1007)
	manifest.ScenarioRuns = append(manifest.ScenarioRuns, runScenarioReplayArtifact(runDir))

	// 7. Race detector (honest BLOCKED on Windows without cgo/gcc)
	raceRec := execCheck(runDir, runner, "go_test_race", []string{"P05-FRM-07", "P05-LIF-03", "P05-LIF-06", "P05-LIF-08"}, tmpEnv, "go", "test", "-race", "-count=1", "./...")
	if raceRec.ExitCode != 0 {
		raw, _ := os.ReadFile(raceRec.OutputPath)
		lower := strings.ToLower(string(raw))
		if strings.Contains(lower, "requires cgo") || strings.Contains(lower, "cgo is not enabled") || strings.Contains(lower, "gcc") {
			raceRec.Status = "BLOCKED"
			raceRec.Note = "CGO/gcc unavailable on host environment; go test -race requires Linux/macOS/Windows-cgo gcc toolchain."
		}
	}
	manifest.Checks = append(manifest.Checks, raceRec)

	// 8. Coverage + bounded fuzzing + Phase 05 transport benchmarks
	covProfile := filepath.Join(runDir, "coverage.out")
	manifest.Checks = append(manifest.Checks,
		execCheck(runDir, runner, "go_test_cover_p05", []string{"P05-INT-10"}, tmpEnv,
			"go", "test", "-coverprofile="+covProfile, "./internal/transport", "./internal/transport/wire", "./internal/transport/httppeer", "./internal/transport/sim", "./internal/server"),
		execCheck(runDir, runner, "go_tool_cover_func", []string{"P05-INT-10"}, tmpEnv,
			"go", "tool", "cover", "-func="+covProfile),
		execCheck(runDir, runner, "go_fuzz_decode_envelope", []string{"P05-FRM-09"}, tmpEnv,
			"go", "test", "-run=^$", "-fuzz=^FuzzDecodeEnvelope$", "-fuzztime=3s", "./internal/transport/wire"),
		execCheck(runDir, runner, "go_fuzz_decode_method", []string{"P05-FRM-09"}, tmpEnv,
			"go", "test", "-run=^$", "-fuzz=^FuzzDecodeMethod$", "-fuzztime=3s", "./internal/transport/wire"),
		execCheck(runDir, runner, "go_fuzz_validate_response", []string{"P05-FRM-09"}, tmpEnv,
			"go", "test", "-run=^$", "-fuzz=^FuzzValidateResponse$", "-fuzztime=3s", "./internal/transport/wire"),
		execCheck(runDir, runner, "go_bench_p05_wire", []string{"P05-INT-09"}, tmpEnv,
			"go", "test", "-run=^$", "-bench=^BenchmarkWireCodec$", "-benchmem", "-benchtime=250ms", "./internal/transport/wire"),
		execCheck(runDir, runner, "go_bench_p05_sim", []string{"P05-INT-09"}, tmpEnv,
			"go", "test", "-run=^$", "-bench=^BenchmarkSimSixProbes$", "-benchmem", "-benchtime=250ms", "./internal/transport/sim"),
		execCheck(runDir, runner, "go_bench_p05_httppeer", []string{"P05-INT-09"}, tmpEnv,
			"go", "test", "-run=^$", "-bench=^BenchmarkHTTPPeerTransport$", "-benchmem", "-benchtime=250ms", "./internal/transport/httppeer"),
	)

	manifest.ProcessRuns = []string{
		"TestP05INT01And02And03RealProcessLifecycleAndProbes/normal_verityd_3nodes_missing_kill_restart",
		"TestP05INT01And02And03RealProcessLifecycleAndProbes/fixture_verityfixd_3nodes_all_rpc_schemas_and_bidirectional",
		"TestP05INT04RealDirectionalFaultAndStalledResponse",
		"TestP05INT05CrossClusterAndMismatchedResponseProcess",
		"TestP05INT06GracefulShutdownUnderLoadAndCleanup",
		"TestP05INT07TruthfulClientAPIAndBuildGraphIsolation",
		"TestP05INT08Phase04LocalStatePreservation",
	}
	manifest.ResourceObservations = collectResourceBaseline()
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

	fmt.Printf("Phase 05 verification run: %s\n", runID)
	fmt.Printf("Source Digest: %s (%s)\n", manifest.SourceSHA256, manifest.SourceRevision)
	fmt.Printf("Manifest: %s\n", filepath.ToSlash(manifestPath))
	for _, c := range manifest.Checks {
		fmt.Printf("  %-34s %-7s (%dms) -> %s\n", c.Name, c.Status, c.DurationMS, filepath.ToSlash(c.OutputPath))
	}
	fmt.Printf("Final Decision: %s (%s)\n", manifest.FinalDecision, manifest.PlatformNote)

	if manifest.FinalDecision != "GO" {
		return 1
	}
	return 0
}

func runScenarioReplayArtifact(runDir string) ScenarioRunRecord {
	cfg, err := config.LoadFile(filepath.Join("configs", "cluster.local.example.json"))
	if err != nil {
		return ScenarioRunRecord{ID: "seed-1007", Seed: 1007, ReplayMatch: false}
	}
	spec := sim.GenerateConcreteScenario(cfg, 1007, 16)
	out1, err1 := sim.ExecuteScenario(cfg, spec, nil)
	out2, err2 := sim.ExecuteScenario(cfg, spec, nil)
	tracePath := filepath.Join(runDir, "scenario_seed1007_trace.jsonl")
	_ = os.WriteFile(tracePath, sim.EncodeTraceJSONL(out1.Trace), 0o644)
	return ScenarioRunRecord{
		ID:          spec.Name,
		Seed:        spec.Seed,
		StepLimit:   spec.Bounds.MaxSteps,
		TraceEvents: len(out1.Trace),
		TraceDigest: out1.TraceDigest,
		ReplayMatch: err1 == nil && err2 == nil && out1.TraceDigest != "" && out1.TraceDigest == out2.TraceDigest,
		TracePath:   filepath.ToSlash(tracePath),
	}
}

func collectResourceBaseline() map[string]any {
	cfg, err := config.LoadFile(filepath.Join("configs", "cluster.local.example.json"))
	if err != nil {
		return nil
	}
	return map[string]any{
		"max_ordinary_frame_bytes":     cfg.Transport.MaxOrdinaryFrameBytes,
		"max_snapshot_frame_bytes":     cfg.Transport.MaxSnapshotFrameBytes,
		"max_append_entries":           cfg.Transport.MaxAppendEntries,
		"max_identity_bytes":           cfg.Transport.MaxIdentityBytes,
		"max_inflight_per_peer":        cfg.Transport.MaxInflightPerPeer,
		"max_admitted_peer_requests":   cfg.Transport.MaxAdmittedPeerRequests,
		"control_reserve_slots":        cfg.Transport.ControlReserveSlots,
		"max_snapshot_admitted_slots":  cfg.Transport.MaxSnapshotAdmittedSlots,
		"max_peer_admitted_bytes":      cfg.Transport.MaxPeerAdmittedBytes,
		"max_peer_connections":         cfg.Transport.MaxPeerConnections,
		"max_client_connections":       cfg.Transport.MaxClientConnections,
		"max_admitted_client_requests": cfg.Transport.MaxAdmittedClientReq,
		"attempt_timeout_ms":           cfg.Transport.AttemptTimeoutMS,
		"handler_budget_ms":            cfg.Transport.HandlerBudgetMS,
		"snapshot_attempt_budget_ms":   cfg.Transport.SnapshotAttemptBudgetMS,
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
		if r.OwningPhase != 5 {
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
			note = "Race verification (go test -race) blocked by absent CGO/gcc on Windows host."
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
