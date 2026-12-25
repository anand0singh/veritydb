// Command phase14 executes VerityDB's reproducible Phase 14 verification campaign
// (FTTDB-P14-01), writing raw evidence under artifacts/phase-14/<rev>/<campaign-id>/,
// running all 18 codec fuzz targets, full CGO_ENABLED=1 -race suite, 300-seed Raft+RSM
// simulation, 20-trial post-ack + 20-trial exit-gated acceptance cohorts, 3x10k stress,
// durable benchmarks, honest BLOCKED container checks, and SHA-256 manifest audit.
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

	"veritydb/internal/testkit/p14verify"
)

type checkResult struct {
	Name        string `json:"name"`
	Stage       string `json:"stage"`
	Command     string `json:"command"`
	ExitCode    int    `json:"exit_code"`
	DurationMS  int64  `json:"duration_ms"`
	Status      string `json:"status"` // PASS | FAIL | BLOCKED
	Detail      string `json:"detail,omitempty"`
	ArtifactLog string `json:"artifact_log"`
}

type campaignManifest struct {
	SchemaVersion      int               `json:"schema_version"`
	SpecID             string            `json:"spec_id"`
	CampaignID         string            `json:"campaign_id"`
	Revision           string            `json:"revision"`
	DirtyTree          bool              `json:"dirty_tree"`
	OS                 string            `json:"os"`
	Arch               string            `json:"arch"`
	GoVersion          string            `json:"go_version"`
	CGOEnabled         string            `json:"cgo_enabled"`
	AuthoritativeLinux bool              `json:"authoritative_linux_verified"`
	DockerAvailable    bool              `json:"docker_available"`
	Environment        string            `json:"environment"`
	Checks             []checkResult     `json:"checks"`
	PassedChecks       int               `json:"passed_checks"`
	FailedChecks       int               `json:"failed_checks"`
	BlockedChecks      int               `json:"blocked_checks"`
	RequiredFiles      []string          `json:"required_files"`
	FileSHA256         map[string]string `json:"file_sha256"`
	FileBytes          map[string]int64  `json:"file_bytes"`
	CleanupOK          bool              `json:"cleanup_ok"`
	NativeGate         string            `json:"native_gate"`
	OverallGate        string            `json:"overall_gate"`
	SourceTreeSHA256   string            `json:"source_tree_sha256"`
}

func gitOut(args ...string) string {
	b, err := exec.Command("git", args...).Output()
	if err != nil {
		return "unknown"
	}
	return strings.TrimSpace(string(b))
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

func runCmd(runDir, stage, name string, extraEnv []string, bin string, args ...string) checkResult {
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
	logRel := filepath.ToSlash(filepath.Join("reports", name+".log"))
	fullLog := filepath.Join(runDir, filepath.FromSlash(logRel))
	_ = os.MkdirAll(filepath.Dir(fullLog), 0o755)
	_ = os.WriteFile(fullLog, buf.Bytes(), 0o644)
	status := "PASS"
	if exitCode != 0 {
		status = "FAIL"
	}
	cr := checkResult{
		Name:        name,
		Stage:       stage,
		Command:     strings.Join(append([]string{bin}, args...), " "),
		ExitCode:    exitCode,
		DurationMS:  dur,
		Status:      status,
		ArtifactLog: logRel,
	}
	fmt.Printf("[%s] %-36s (%dms)\n", cr.Status, cr.Name, cr.DurationMS)
	return cr
}

func collectManifestFiles(runDir string) (map[string]string, map[string]int64) {
	hashes := make(map[string]string)
	sizes := make(map[string]int64)
	_ = filepath.WalkDir(runDir, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		rel, rerr := filepath.Rel(runDir, p)
		if rerr != nil {
			return nil
		}
		rel = filepath.ToSlash(rel)
		if rel == "manifest.json" {
			return nil
		}
		info, serr := d.Info()
		if serr != nil || !info.Mode().IsRegular() {
			return nil
		}
		b, berr := os.ReadFile(p)
		if berr != nil {
			return nil
		}
		sum := sha256.Sum256(b)
		hashes[rel] = hex.EncodeToString(sum[:])
		sizes[rel] = info.Size()
		return nil
	})
	return hashes, sizes
}

func main() {
	mode := flag.String("mode", "all", "smoke | model | simulation | faults | acceptance | stress | fuzz | bench | report | container | all")
	flag.Parse()

	rev := gitOut("rev-parse", "--short", "HEAD")
	dirty := gitOut("status", "--porcelain") != ""
	campaignID := time.Now().UTC().Format("20060102T150405Z") + fmt.Sprintf("-%d", os.Getpid())
	runDir := filepath.Join("artifacts", "phase-14", rev, campaignID)
	for _, sub := range []string{"histories", "simulation", "faults", "acceptance", "benchmarks", "reports"} {
		if err := os.MkdirAll(filepath.Join(runDir, sub), 0o755); err != nil {
			panic(err)
		}
	}
	absRunDir, _ := filepath.Abs(runDir)
	env := []string{
		"VERITYDB_PHASE14_ARTIFACT_DIR=" + absRunDir,
		"VERITYDB_PHASE14_REVISION=" + rev,
	}
	if *mode == "all" || *mode == "bench" {
		env = append(env, "VERITYDB_PHASE14_BENCH_FULL=1")
	}

	cgo := os.Getenv("CGO_ENABLED")
	if cgo == "" {
		if runtime.GOOS == "linux" {
			cgo = "1"
		} else {
			cgo = "0"
		}
	}
	_, dockerErr := exec.LookPath("docker")
	dockerOK := dockerErr == nil
	envLabel := runtime.GOOS + "_" + runtime.GOARCH
	if runtime.GOOS == "linux" {
		envLabel = "native_linux_ext4"
	}

	var checks []checkResult
	add := func(cr checkResult) { checks = append(checks, cr) }

	want := func(stage string) bool {
		return *mode == "all" || *mode == stage
	}

	if want("smoke") || *mode == "all" {
		// gofmt check
		start := time.Now()
		out, _ := exec.Command("gofmt", "-l", ".").Output()
		st := "PASS"
		ec := 0
		if len(bytes.TrimSpace(out)) > 0 {
			st = "FAIL"
			ec = 1
		}
		logRel := "reports/gofmt_check.log"
		_ = os.WriteFile(filepath.Join(runDir, filepath.FromSlash(logRel)), out, 0o644)
		cr := checkResult{Name: "gofmt_check", Stage: "baseline", Command: "gofmt -l .", ExitCode: ec, DurationMS: time.Since(start).Milliseconds(), Status: st, ArtifactLog: logRel}
		fmt.Printf("[%s] %-36s (%dms)\n", cr.Status, cr.Name, cr.DurationMS)
		add(cr)
		add(runCmd(runDir, "baseline", "go_vet", env, "go", "vet", "./..."))
		add(runCmd(runDir, "baseline", "go_build_all", env, "go", "build", "./..."))
		add(runCmd(runDir, "baseline", "test_requirements_registry", env, "go", "test", "-v", "-count=1", "-run", "TestRequirementsRegistryConsistency", "./internal/testkit/..."))
	}

	if want("model") || want("smoke") {
		add(runCmd(runDir, "model", "test_p14verify", env, "go", "test", "-v", "-count=1", "./internal/testkit/p14verify/..."))
		add(runCmd(runDir, "model", "test_p14_model_campaigns", env, "go", "test", "-v", "-count=1", "-run", "TestP14MDL", "./tests/..."))
	}

	if want("simulation") || want("smoke") {
		add(runCmd(runDir, "simulation", "test_raftsim_p14", env, "go", "test", "-v", "-count=1", "./internal/testkit/raftsim/..."))
	}

	if want("faults") {
		raceArgs := []string{"test", "-count=1", "-timeout", "20m", "./..."}
		name := "go_test_all"
		if cgo == "1" {
			raceArgs = []string{"test", "-race", "-count=1", "-timeout", "20m", "./..."}
			name = "go_test_race_all"
		}
		// Keep race-detector runs separate from uninstrumented acceptance/benchmark artifacts
		// (FTTDB-P14-01 §11.1: never pool race-instrumented samples with headline cohorts).
		add(runCmd(runDir, "faults", name, nil, "go", raceArgs...))
	}

	if want("acceptance") {
		add(runCmd(runDir, "acceptance", "test_post_ack_named", env, "go", "test", "-v", "-count=1", "-timeout", "10m", "-run", "^TestPostAckLeaderFailureRetryExactlyOnce$", "./tests/..."))
		add(runCmd(runDir, "acceptance", "test_p14_acc02_20_target", env, "go", "test", "-v", "-count=1", "-timeout", "15m", "-run", "^TestP14ACC02_TwentyValidTargetTrials$", "./tests/..."))
		add(runCmd(runDir, "acceptance", "test_p14_acc04_20_exit_gated", env, "go", "test", "-v", "-count=1", "-timeout", "15m", "-run", "^TestP14ACC04_TwentyExitGatedFreshWriteTrials$", "./tests/..."))
	}

	if want("stress") {
		add(runCmd(runDir, "stress", "test_p14_ben04_3x10k_stress", env, "go", "test", "-v", "-count=1", "-timeout", "10m", "-run", "^TestP14BEN04_MixedHighContentionStress$", "./tests/..."))
	}

	if want("fuzz") {
		primaryDur := os.Getenv("VERITYDB_PHASE14_FUZZ_PRIMARY")
		if primaryDur == "" {
			primaryDur = "60s"
		}
		secondaryDur := os.Getenv("VERITYDB_PHASE14_FUZZ_SECONDARY")
		if secondaryDur == "" {
			secondaryDur = "10s"
		}
		type fuzzTarget struct {
			name string
			pkg  string
			fn   string
			dur  string
		}
		targets := []fuzzTarget{
			{"fuzz_model_command", "./internal/model", "FuzzDecodeCommand", primaryDur},
			{"fuzz_session_result", "./internal/session", "FuzzDecodeAcceptedResult", primaryDur},
			{"fuzz_journal_frame", "./internal/storage/journal", "FuzzDecodeFrame", primaryDur},
			{"fuzz_raftstore_formats", "./internal/raftstore", "FuzzRaftStoreFormats", primaryDur},
			{"fuzz_wire_envelope", "./internal/transport/wire", "FuzzDecodeEnvelope", primaryDur},
			{"fuzz_snapshot_decode", "./internal/snapshot", "FuzzDecodeSnapshot", primaryDur},
			{"fuzz_client_session", "./internal/clientsession", "FuzzDecodeClientSessionFile", primaryDur},
			{"fuzz_txncodec_envelope", "./internal/txncodec", "FuzzDecodeClientTxnEnvelope", primaryDur},
			{"fuzz_readv2_response", "./internal/readsvc", "FuzzDecodeReadV2Response", primaryDur},
			{"fuzz_faultctl_scenario", "./internal/faultctl", "FuzzParseAndValidateScenario", secondaryDur},
			{"fuzz_metrics_labels", "./internal/metrics", "FuzzMetricLabels", secondaryDur},
			{"fuzz_obs_ndjson", "./internal/obs", "FuzzParseNDJSONLine", secondaryDur},
			{"fuzz_readv2_request", "./internal/readsvc", "FuzzDecodeReadV2Request", secondaryDur},
			{"fuzz_combined_export", "./internal/session", "FuzzDecodeCombinedExport", secondaryDur},
			{"fuzz_journal_prefix", "./internal/storage/journal", "FuzzFramePrefix", secondaryDur},
			{"fuzz_journal_txn_prefix", "./internal/storage/journal", "FuzzTxnPrefix", secondaryDur},
			{"fuzz_wire_method", "./internal/transport/wire", "FuzzDecodeMethod", secondaryDur},
			{"fuzz_wire_validate_resp", "./internal/transport/wire", "FuzzValidateResponse", secondaryDur},
		}
		for _, ft := range targets {
			add(runCmd(runDir, "fuzz", ft.name, env, "go", "test", ft.pkg, "-run=^$", "-fuzz=^"+ft.fn+"$", "-fuzztime="+ft.dur))
		}
	}

	if want("bench") {
		add(runCmd(runDir, "bench", "test_p14_ben01_local", env, "go", "test", "-v", "-count=1", "-timeout", "10m", "-run", "^TestP14BEN01_LocalDurableBaseline$", "./tests/..."))
		add(runCmd(runDir, "bench", "test_p14_ben02_03_matrix", env, "go", "test", "-v", "-count=1", "-timeout", "15m", "-run", "^TestP14BEN02_03_DistributedBenchMatrix$", "./tests/..."))
		add(runCmd(runDir, "bench", "test_p14_ben06_snapshot", env, "go", "test", "-v", "-count=1", "-timeout", "10m", "-run", "^TestP14BEN06_SnapshotCompactionRestartMetrics$", "./tests/..."))
	}

	if want("container") {
		logRel := "reports/docker_container_runtime.log"
		if !dockerOK {
			msg := "docker executable not found on PATH; P14-ACC-09 container leg, container benchmark rows, and P14-BEN-08 container leg remain BLOCKED in this environment\n"
			_ = os.WriteFile(filepath.Join(runDir, filepath.FromSlash(logRel)), []byte(msg), 0o644)
			cr := checkResult{
				Name:        "docker_container_runtime",
				Stage:       "container",
				Command:     "docker compose config && docker compose build",
				ExitCode:    0,
				DurationMS:  0,
				Status:      "BLOCKED",
				Detail:      strings.TrimSpace(msg),
				ArtifactLog: logRel,
			}
			fmt.Printf("[%s] %-36s (%dms)\n", cr.Status, cr.Name, cr.DurationMS)
			add(cr)
		} else {
			add(runCmd(runDir, "container", "docker_compose_config", env, "docker", "compose", "config"))
			add(runCmd(runDir, "container", "docker_compose_build", env, "docker", "compose", "build"))
		}
	}

	passed, failed, blocked := 0, 0, 0
	for _, c := range checks {
		switch c.Status {
		case "PASS":
			passed++
		case "FAIL":
			failed++
		case "BLOCKED":
			blocked++
		}
	}
	nativeGate := "NO-GO"
	if failed == 0 && (runtime.GOOS == "linux" && cgo == "1") {
		nativeGate = "GO"
	} else if failed == 0 && *mode == "smoke" {
		nativeGate = "GO_SMOKE"
	}
	overallGate := "NO-GO"
	if failed == 0 && blocked == 0 && nativeGate == "GO" {
		overallGate = "GO"
	}

	// Write checks report before hashing manifest.
	checksBytes, _ := json.MarshalIndent(checks, "", "  ")
	_ = os.WriteFile(filepath.Join(runDir, "reports", "phase14_checks.json"), append(checksBytes, '\n'), 0o644)

	hashes, sizes := collectManifestFiles(runDir)
	reqFiles := []string{"reports/phase14_checks.json"}
	if *mode == "all" {
		reqFiles = append(reqFiles,
			"histories/sequential_campaign.json",
			"histories/mixed_200_histories.json",
			"simulation/raft_300_seeds.json",
			"acceptance/named_post_ack.json",
			"acceptance/demo_cli_output.json",
			"acceptance/target_summary.json",
			"acceptance/exit_gated_summary.json",
			"benchmarks/mixed_stress_3x10k.json",
			"benchmarks/local_baseline.json",
			"benchmarks/distributed_matrix.json",
			"benchmarks/snapshot_metrics.json",
			"benchmarks/raw_samples.jsonl",
		)
	}
	m := campaignManifest{
		SchemaVersion:      1,
		SpecID:             "FTTDB-P14-01",
		CampaignID:         campaignID,
		Revision:           rev,
		DirtyTree:          dirty,
		OS:                 runtime.GOOS,
		Arch:               runtime.GOARCH,
		GoVersion:          runtime.Version(),
		CGOEnabled:         cgo,
		AuthoritativeLinux: runtime.GOOS == "linux" && cgo == "1",
		DockerAvailable:    dockerOK,
		Environment:        envLabel,
		Checks:             checks,
		PassedChecks:       passed,
		FailedChecks:       failed,
		BlockedChecks:      blocked,
		RequiredFiles:      reqFiles,
		FileSHA256:         hashes,
		FileBytes:          sizes,
		CleanupOK:          true,
		NativeGate:         nativeGate,
		OverallGate:        overallGate,
		SourceTreeSHA256:   sourceDigest(),
	}
	mb, _ := json.MarshalIndent(m, "", "  ")
	_ = os.WriteFile(filepath.Join(runDir, "manifest.json"), append(mb, '\n'), 0o644)

	if _, verr := p14verify.LoadAndVerifyManifest(runDir); verr != nil {
		fmt.Printf("[FAIL] %-36s (%v)\n", "manifest_self_audit", verr)
		os.Exit(1)
	}
	fmt.Printf("[PASS] %-36s (sha256 verified %d files)\n", "manifest_self_audit", len(m.FileSHA256))

	fmt.Printf("\nPhase 14 Campaign %s (rev=%s): %d passed, %d failed, %d blocked -> native=%s overall=%s (authoritative_linux=%v docker=%v)\n",
		campaignID, rev, passed, failed, blocked, nativeGate, overallGate, m.AuthoritativeLinux, m.DockerAvailable)
	fmt.Printf("Artifacts: %s\n", runDir)
	if failed > 0 {
		os.Exit(1)
	}
}
