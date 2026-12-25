// Command phase15 executes VerityDB's final Phase 15 release audit (FTTDB-P15-01):
//   - Source freeze & provenance manifest
//   - Two isolated -trimpath builds comparing SHA-256 bit-for-bit
//   - Release-binary fault-surface refusal check
//   - External public-only SDK consumer build (examples/sdk_quickstart)
//   - Shipped `veritycluster demo --scenario post-ack-retry --json` live run
//   - Independent re-audit of Phase 14 campaign 20261225T003209Z-506 (87 SHA-256s + 2x20 cohorts)
//   - Doc relative-link, privacy, and requirements-registry validation
//   - Deterministic allowlisted release archive build, detached SHA256SUMS, and fresh extraction audit
//   - Honest BLOCKED container check when Docker Engine is absent
//   - Versioned machine-readable decision.json (GO only when zero failures and zero blockers)
package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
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

const (
	releaseVersion = "0.1.0-rc.1"
	p14CampaignRel = "artifacts/phase-14/2c89920/20261225T003209Z-506"
)

type checkResult struct {
	Name       string `json:"name"`
	Stage      string `json:"stage"`
	Status     string `json:"status"` // PASS | FAIL | BLOCKED
	DurationMS int64  `json:"duration_ms"`
	Detail     string `json:"detail,omitempty"`
	LogFile    string `json:"log_file,omitempty"`
}

type binaryInfo struct {
	Name         string `json:"name"`
	BuildASHA    string `json:"build_a_sha256"`
	BuildBSHA    string `json:"build_b_sha256"`
	SizeBytes    int64  `json:"size_bytes"`
	BitIdentical bool   `json:"bit_identical"`
}

type decisionRecord struct {
	SchemaVersion      int            `json:"schema_version"`
	SpecID             string         `json:"spec_id"`
	CandidateVersion   string         `json:"candidate_version"`
	Revision           string         `json:"revision"`
	RuntimeBaseline    string         `json:"runtime_baseline"`
	DirtyTree          bool           `json:"dirty_tree"`
	SourceTreeSHA256   string         `json:"source_tree_sha256"`
	GoVersion          string         `json:"go_version"`
	OS                 string         `json:"os"`
	Arch               string         `json:"arch"`
	CGOEnabled         string         `json:"cgo_enabled"`
	TimestampUTC       string         `json:"timestamp_utc"`
	Binaries           []binaryInfo   `json:"binaries,omitempty"`
	Checks             []checkResult  `json:"checks"`
	PassedChecks       int            `json:"passed_checks"`
	FailedChecks       int            `json:"failed_checks"`
	BlockedChecks      int            `json:"blocked_checks"`
	NativeDecision     string         `json:"native_decision"`
	ContainerDecision  string         `json:"container_decision"`
	FinalDecision      string         `json:"final_decision"` // GO | NO_GO
	Blockers           []string       `json:"blockers,omitempty"`
	ReleaseArchive     string         `json:"release_archive,omitempty"`
	ReleaseArchiveSHA  string         `json:"release_archive_sha256,omitempty"`
	PublishedRemotely  bool           `json:"published_remotely"`
	Signed             bool           `json:"signed"`
	LicenseAssigned    bool           `json:"license_assigned"`
	Phase14CampaignRef string         `json:"phase14_campaign_ref"`
	DemoResult         map[string]any `json:"demo_result,omitempty"`
}

func gitOut(args ...string) string {
	b, err := exec.Command("git", args...).Output()
	if err != nil {
		return "unknown"
	}
	return strings.TrimSpace(string(b))
}

func sha256File(path string) (string, int64, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return "", 0, err
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), int64(len(b)), nil
}

func sourceDigest() string {
	var files []string
	_ = filepath.WalkDir(".", func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == "artifacts" || d.Name() == "bin" || d.Name() == "release" {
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

func runLogged(runDir, stage, name string, env []string, dir string, bin string, args ...string) (checkResult, []byte) {
	start := time.Now()
	cmd := exec.Command(bin, args...)
	if dir != "" {
		cmd.Dir = dir
	}
	cmd.Env = append(os.Environ(), env...)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	dur := time.Since(start).Milliseconds()
	combined := append(append([]byte(nil), stdout.Bytes()...), stderr.Bytes()...)
	logRel := name + ".log"
	_ = os.WriteFile(filepath.Join(runDir, logRel), combined, 0o644)
	status := "PASS"
	detail := ""
	if err != nil {
		status = "FAIL"
		detail = err.Error()
	}
	cr := checkResult{Name: name, Stage: stage, Status: status, DurationMS: dur, Detail: detail, LogFile: logRel}
	fmt.Printf("[%s] %-36s (%dms)\n", cr.Status, cr.Name, cr.DurationMS)
	return cr, stdout.Bytes()
}

func buildDeterministicTarGz(outPath string, entries map[string]string) error {
	var keys []string
	for rel := range entries {
		keys = append(keys, rel)
	}
	sort.Strings(keys)
	f, err := os.Create(outPath)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	gz := gzip.NewWriter(f)
	gz.ModTime = time.Unix(0, 0)
	tw := tar.NewWriter(gz)
	for _, rel := range keys {
		src := entries[rel]
		info, err := os.Stat(src)
		if err != nil {
			return err
		}
		mode := int64(0o644)
		if strings.HasPrefix(rel, "bin/") {
			mode = 0o755
		}
		if err := tw.WriteHeader(&tar.Header{
			Name:     filepath.ToSlash(rel),
			Mode:     mode,
			Size:     info.Size(),
			ModTime:  time.Unix(0, 0),
			Typeflag: tar.TypeReg,
		}); err != nil {
			return err
		}
		raw, err := os.ReadFile(src)
		if err != nil {
			return err
		}
		if _, err := tw.Write(raw); err != nil {
			return err
		}
	}
	if err := tw.Close(); err != nil {
		return err
	}
	return gz.Close()
}

func verifyExtractedArchive(archivePath string, want map[string]string) error {
	f, err := os.Open(archivePath)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer func() { _ = gz.Close() }()
	tr := tar.NewReader(gz)
	got := make(map[string]string)
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if hdr.Typeflag != tar.TypeReg {
			return fmt.Errorf("unexpected non-regular tar entry %q", hdr.Name)
		}
		clean := filepath.ToSlash(filepath.Clean(hdr.Name))
		if strings.HasPrefix(clean, "/") || strings.HasPrefix(clean, "..") || strings.Contains(clean, "/../") {
			return fmt.Errorf("unsafe tar path %q", hdr.Name)
		}
		if _, dup := got[clean]; dup {
			return fmt.Errorf("duplicate tar entry %q", clean)
		}
		if strings.Contains(clean, "verityraftfixd") || strings.Contains(clean, "verityfixd") {
			return fmt.Errorf("test fixture binary leaked into release archive: %q", clean)
		}
		h := sha256.New()
		if _, err := io.Copy(h, tr); err != nil {
			return err
		}
		got[clean] = hex.EncodeToString(h.Sum(nil))
	}
	if len(got) != len(want) {
		return fmt.Errorf("archive entry count mismatch got=%d want=%d", len(got), len(want))
	}
	for rel, wantHash := range want {
		if got[rel] != wantHash {
			return fmt.Errorf("archive digest mismatch on %q: got=%s want=%s", rel, got[rel], wantHash)
		}
	}
	return nil
}

func main() {
	mode := flag.String("mode", "all", "build | demo | evidence | docs | release | container | all")
	flag.Parse()

	rev := gitOut("rev-parse", "--short", "HEAD")
	dirty := gitOut("status", "--porcelain") != ""
	runID := time.Now().UTC().Format("20060102T150405Z") + fmt.Sprintf("-%d", os.Getpid())
	runDir := filepath.Join("artifacts", "phase-15", rev, runID)
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		panic(err)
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

	dec := decisionRecord{
		SchemaVersion:      1,
		SpecID:             "FTTDB-P15-01",
		CandidateVersion:   releaseVersion,
		Revision:           rev,
		RuntimeBaseline:    "2c89920",
		DirtyTree:          dirty,
		SourceTreeSHA256:   sourceDigest(),
		GoVersion:          runtime.Version(),
		OS:                 runtime.GOOS,
		Arch:               runtime.GOARCH,
		CGOEnabled:         cgo,
		TimestampUTC:       time.Now().UTC().Format(time.RFC3339),
		PublishedRemotely:  false,
		Signed:             false,
		LicenseAssigned:    false,
		Phase14CampaignRef: p14CampaignRel,
	}
	add := func(cr checkResult) { dec.Checks = append(dec.Checks, cr) }
	want := func(s string) bool { return *mode == "all" || *mode == s }

	buildDirA := filepath.Join(runDir, "build-a")
	buildDirB := filepath.Join(runDir, "build-b")
	ext := ""
	if runtime.GOOS == "windows" {
		ext = ".exe"
	}

	if want("build") || want("demo") || want("release") {
		_ = os.MkdirAll(buildDirA, 0o755)
		_ = os.MkdirAll(buildDirB, 0o755)
		bins := []string{"verityd", "verityctl", "veritycluster"}
		allBitOK := true
		for _, b := range bins {
			outA := filepath.Join(buildDirA, b+ext)
			outB := filepath.Join(buildDirB, b+ext)
			crA, _ := runLogged(runDir, "build", "build_a_"+b, []string{"CGO_ENABLED=" + cgo}, "", "go", "build", "-trimpath", "-buildvcs=false", "-o", outA, "./cmd/"+b)
			add(crA)
			if want("build") {
				crB, _ := runLogged(runDir, "build", "build_b_"+b, []string{"CGO_ENABLED=" + cgo}, "", "go", "build", "-trimpath", "-buildvcs=false", "-o", outB, "./cmd/"+b)
				add(crB)
				shaA, szA, _ := sha256File(outA)
				shaB, _, _ := sha256File(outB)
				same := shaA != "" && shaA == shaB
				if !same {
					allBitOK = false
				}
				dec.Binaries = append(dec.Binaries, binaryInfo{Name: b, BuildASHA: shaA, BuildBSHA: shaB, SizeBytes: szA, BitIdentical: same})
			}
		}
		if want("build") {
			st := "PASS"
			det := "all 3 release binaries bit-identical across isolated -trimpath builds"
			if !allBitOK {
				st = "FAIL"
				det = "binary SHA-256 mismatch between isolated builds"
			}
			cr := checkResult{Name: "reproducible_double_build", Stage: "build", Status: st, Detail: det}
			fmt.Printf("[%s] %-36s (%s)\n", cr.Status, cr.Name, cr.Detail)
			add(cr)

			// Verify external SDK consumer builds cleanly.
			crSDK, _ := runLogged(runDir, "build", "example_sdk_quickstart_build", nil, "examples/sdk_quickstart", "go", "build", "-o", os.DevNull, ".")
			add(crSDK)

			// Verify release binaries refuse fault flags/commands.
			vd := filepath.Join(buildDirA, "verityd"+ext)
			vc := filepath.Join(buildDirA, "veritycluster"+ext)
			c1 := exec.Command(vd, "serve", "--enable-faults")
			o1, e1 := c1.CombinedOutput()
			c2 := exec.Command(vc, "partition", "--json")
			o2, e2 := c2.CombinedOutput()
			okSec := e1 != nil && strings.Contains(string(o1), "flag provided but not defined") && e2 != nil && strings.Contains(string(o2), "ERR_NOT_IMPLEMENTED")
			secSt := "PASS"
			if !okSec {
				secSt = "FAIL"
			}
			crSec := checkResult{Name: "release_fault_surface_refusal", Stage: "build", Status: secSt}
			fmt.Printf("[%s] %-36s\n", crSec.Status, crSec.Name)
			add(crSec)
		}
	}

	if want("demo") {
		vd := filepath.Join(buildDirA, "verityd"+ext)
		vc := filepath.Join(buildDirA, "veritycluster"+ext)
		crDemo, demoOut := runLogged(runDir, "demo", "veritycluster_post_ack_demo", nil, "", vc, "demo", "--scenario", "post-ack-retry", "--verityd", vd, "--json")
		if crDemo.Status == "PASS" {
			var parsed map[string]any
			if err := json.Unmarshal(demoOut, &parsed); err != nil || parsed["ok"] != true {
				crDemo.Status = "FAIL"
				crDemo.Detail = "demo JSON invalid or ok!=true"
			} else {
				dec.DemoResult = parsed
			}
		}
		add(crDemo)
	}

	if want("evidence") {
		start := time.Now()
		st := "PASS"
		det := ""
		if _, err := p14verify.LoadAndVerifyManifest(p14CampaignRel); err != nil {
			st = "FAIL"
			det = fmt.Sprintf("Phase 14 manifest verify failed: %v", err)
		} else {
			// Recompute both 20-trial cohort summaries from raw JSON files.
			recompute := func(cohort, sub string) error {
				files, _ := filepath.Glob(filepath.Join(p14CampaignRel, "acceptance", sub, "trial_*.json"))
				var recs []p14verify.TrialRecord
				for _, f := range files {
					b, err := os.ReadFile(f)
					if err != nil {
						return err
					}
					var tr p14verify.TrialRecord
					if err := json.Unmarshal(b, &tr); err != nil {
						return err
					}
					recs = append(recs, tr)
				}
				sum, err := p14verify.RecomputeAcceptanceSummary(cohort, 20, 20, recs)
				if err != nil {
					return err
				}
				if sum.GateDecision != "GO" {
					return fmt.Errorf("%s recomputed gate=%s", cohort, sum.GateDecision)
				}
				return nil
			}
			if err := recompute("post_ack_target", "target_trials"); err != nil {
				st = "FAIL"
				det = err.Error()
			} else if err := recompute("exit_gated_fresh", "exit_gated_trials"); err != nil {
				st = "FAIL"
				det = err.Error()
			} else {
				det = "Phase 14 manifest (87 files) and both 20-trial raw cohorts independently recomputed GO"
			}
		}
		cr := checkResult{Name: "phase14_independent_evidence_audit", Stage: "evidence", Status: st, DurationMS: time.Since(start).Milliseconds(), Detail: det}
		fmt.Printf("[%s] %-36s (%dms)\n", cr.Status, cr.Name, cr.DurationMS)
		add(cr)
	}

	if want("docs") {
		docEnv := []string{}
		if _, err := os.Stat("docs/phases/phase-15-report.md"); err != nil {
			docEnv = append(docEnv, "VERITYDB_PHASE15_ALLOW_PENDING_REPORT=1")
		}
		cr1, _ := runLogged(runDir, "docs", "test_p15_docs_privacy_sdk", docEnv, "", "go", "test", "-v", "-count=1", "-run", "^TestP15", "./tests/...")
		add(cr1)
		cr2, _ := runLogged(runDir, "docs", "test_requirements_registry", nil, "", "go", "test", "-v", "-count=1", "-run", "^TestRequirementsRegistryConsistency$", "./internal/testkit/...")
		add(cr2)
	}

	if want("release") {
		start := time.Now()
		archName := fmt.Sprintf("veritydb-%s-%s-%s.tar.gz", releaseVersion, runtime.GOOS, runtime.GOARCH)
		relDir := filepath.Join(runDir, "release")
		_ = os.MkdirAll(relDir, 0o755)
		archPath := filepath.Join(relDir, archName)

		allow := map[string]string{
			"bin/verityd" + ext:                    filepath.Join(buildDirA, "verityd"+ext),
			"bin/verityctl" + ext:                  filepath.Join(buildDirA, "verityctl"+ext),
			"bin/veritycluster" + ext:              filepath.Join(buildDirA, "veritycluster"+ext),
			"README.md":                            "README.md",
			"CHANGELOG.md":                         "CHANGELOG.md",
			"go.mod":                               "go.mod",
			"configs/cluster.local.example.json":   "configs/cluster.local.example.json",
			"configs/cluster.compose.example.json": "configs/cluster.compose.example.json",
			"configs/transactions/init_accounts.example.json": "configs/transactions/init_accounts.example.json",
			"docs/architecture.md":                            "docs/architecture.md",
			"docs/protocol.md":                                "docs/protocol.md",
			"docs/storage.md":                                 "docs/storage.md",
			"docs/sdk.md":                                     "docs/sdk.md",
			"docs/cli.md":                                     "docs/cli.md",
			"docs/operator-guide.md":                          "docs/operator-guide.md",
			"docs/recovery-report.md":                         "docs/recovery-report.md",
			"docs/benchmarks.md":                              "docs/benchmarks.md",
			"docs/limitations.md":                             "docs/limitations.md",
			"docs/interview-guide.md":                         "docs/interview-guide.md",
		}
		wantHashes := make(map[string]string, len(allow))
		st := "PASS"
		det := ""
		for rel, src := range allow {
			h, _, err := sha256File(src)
			if err != nil {
				st = "FAIL"
				det = fmt.Sprintf("missing release input %s: %v", src, err)
				break
			}
			wantHashes[rel] = h
		}
		if st == "PASS" {
			if err := buildDeterministicTarGz(archPath, allow); err != nil {
				st = "FAIL"
				det = err.Error()
			} else if err := verifyExtractedArchive(archPath, wantHashes); err != nil {
				st = "FAIL"
				det = err.Error()
			} else {
				archHash, archSize, _ := sha256File(archPath)
				dec.ReleaseArchive = archName
				dec.ReleaseArchiveSHA = archHash
				sums := fmt.Sprintf("%s  %s\n", archHash, archName)
				_ = os.WriteFile(filepath.Join(relDir, "SHA256SUMS"), []byte(sums), 0o644)
				relMan, _ := json.MarshalIndent(map[string]any{
					"schema_version": 1,
					"candidate":      releaseVersion,
					"revision":       rev,
					"archive":        archName,
					"archive_sha256": archHash,
					"archive_bytes":  archSize,
					"signed":         false,
					"files_sha256":   wantHashes,
				}, "", "  ")
				_ = os.WriteFile(filepath.Join(relDir, "manifest.json"), append(relMan, '\n'), 0o644)
				det = fmt.Sprintf("%s (%d bytes, %d files verified)", archName, archSize, len(wantHashes))
			}
		}
		cr := checkResult{Name: "release_archive_pack_and_verify", Stage: "release", Status: st, DurationMS: time.Since(start).Milliseconds(), Detail: det}
		fmt.Printf("[%s] %-36s (%dms)\n", cr.Status, cr.Name, cr.DurationMS)
		add(cr)
	}

	if want("container") {
		if !dockerOK {
			msg := "docker executable not found on PATH; P15-REL-09, P15-OPS-08, and P15-REC-10 container runtime checks remain BLOCKED"
			_ = os.WriteFile(filepath.Join(runDir, "docker_container_runtime.log"), []byte(msg+"\n"), 0o644)
			cr := checkResult{Name: "docker_container_runtime", Stage: "container", Status: "BLOCKED", Detail: msg, LogFile: "docker_container_runtime.log"}
			fmt.Printf("[%s] %-36s\n", cr.Status, cr.Name)
			add(cr)
			dec.Blockers = append(dec.Blockers, msg)
			dec.ContainerDecision = "BLOCKED"
		} else {
			c1, _ := runLogged(runDir, "container", "docker_compose_config", nil, "", "docker", "compose", "config")
			c2, _ := runLogged(runDir, "container", "docker_compose_build", nil, "", "docker", "compose", "build")
			add(c1)
			add(c2)
			if c1.Status == "PASS" && c2.Status == "PASS" {
				dec.ContainerDecision = "PASS_STATIC_ONLY"
			} else {
				dec.ContainerDecision = "FAIL"
			}
		}
	} else {
		dec.ContainerDecision = "NOT_RUN"
	}

	for _, c := range dec.Checks {
		switch c.Status {
		case "PASS":
			dec.PassedChecks++
		case "FAIL":
			dec.FailedChecks++
			dec.Blockers = append(dec.Blockers, fmt.Sprintf("%s failed: %s", c.Name, c.Detail))
		case "BLOCKED":
			dec.BlockedChecks++
		}
	}
	if dec.FailedChecks == 0 && runtime.GOOS == "linux" && cgo == "1" {
		dec.NativeDecision = "GO"
	} else {
		dec.NativeDecision = "NO-GO"
	}
	if dec.FailedChecks == 0 && dec.BlockedChecks == 0 && dec.NativeDecision == "GO" && dockerOK {
		dec.FinalDecision = "GO"
	} else {
		dec.FinalDecision = "NO_GO"
	}

	db, _ := json.MarshalIndent(dec, "", "  ")
	_ = os.WriteFile(filepath.Join(runDir, "decision.json"), append(db, '\n'), 0o644)

	fmt.Printf("\nPhase 15 Release Audit %s (candidate=%s rev=%s): %d passed, %d failed, %d blocked -> native=%s container=%s final=%s\n",
		runID, releaseVersion, rev, dec.PassedChecks, dec.FailedChecks, dec.BlockedChecks, dec.NativeDecision, dec.ContainerDecision, dec.FinalDecision)
	fmt.Printf("Artifacts: %s\n", runDir)
	if dec.FailedChecks > 0 {
		os.Exit(1)
	}
}
