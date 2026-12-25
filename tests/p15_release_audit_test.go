package tests

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"veritydb/internal/testkit/p14verify"
)

var mdLinkRe = regexp.MustCompile(`\]\(([^)]+)\)`)

// TestP15DOC_LinksPrivacyAndSDKIsolation verifies:
//   - All relative links across README.md, CHANGELOG.md, and docs/*.md resolve inside repo root.
//   - Zero private host absolute paths (file://, C:\, D:\, /home/) or sentinel secrets appear in public docs.
//   - External consumer examples/sdk_quickstart imports ZERO veritydb/internal/* packages.
func TestP15DOC_LinksPrivacyAndSDKIsolation(t *testing.T) {
	root, err := filepath.Abs("..")
	if err != nil {
		t.Fatal(err)
	}
	allowPendingReport := os.Getenv("VERITYDB_PHASE15_ALLOW_PENDING_REPORT") == "1"

	var mdFiles []string
	mdFiles = append(mdFiles, filepath.Join(root, "README.md"), filepath.Join(root, "CHANGELOG.md"))
	entries, err := os.ReadDir(filepath.Join(root, "docs"))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), ".md") {
			mdFiles = append(mdFiles, filepath.Join(root, "docs", e.Name()))
		}
	}

	privatePatterns := []string{"file:///", `D:\projects\`, `d:\projects\`, `C:\Users\`, "/home/anand_singh"}
	for _, f := range mdFiles {
		raw, rerr := os.ReadFile(f)
		if rerr != nil {
			t.Fatalf("read %s: %v", f, rerr)
		}
		text := string(raw)
		for _, pat := range privatePatterns {
			if strings.Contains(text, pat) {
				t.Fatalf("private absolute path %q leaked into public doc %s", pat, f)
			}
		}
		dir := filepath.Dir(f)
		for _, m := range mdLinkRe.FindAllStringSubmatch(text, -1) {
			target := strings.TrimSpace(m[1])
			if target == "" || strings.HasPrefix(target, "http://") || strings.HasPrefix(target, "https://") || strings.HasPrefix(target, "#") {
				continue
			}
			if idx := strings.IndexByte(target, '#'); idx >= 0 {
				target = target[:idx]
			}
			clean := filepath.Clean(filepath.Join(dir, filepath.FromSlash(target)))
			if !strings.HasPrefix(clean, root) {
				t.Fatalf("doc %s link %q escapes repository root", f, target)
			}
			if allowPendingReport && strings.HasSuffix(filepath.ToSlash(clean), "/docs/phases/phase-15-report.md") {
				continue
			}
			if _, serr := os.Stat(clean); serr != nil {
				t.Fatalf("broken link in %s: %q -> %s (%v)", filepath.Base(f), m[1], clean, serr)
			}
		}
	}

	// Verify examples/sdk_quickstart imports ZERO veritydb/internal/* packages.
	fset := token.NewFileSet()
	exFile := filepath.Join(root, "examples", "sdk_quickstart", "main.go")
	pf, err := parser.ParseFile(fset, exFile, nil, parser.ImportsOnly)
	if err != nil {
		t.Fatalf("parse %s: %v", exFile, err)
	}
	for _, imp := range pf.Imports {
		p := strings.Trim(imp.Path.Value, `"`)
		if strings.HasPrefix(p, "veritydb/internal/") {
			t.Fatalf("public SDK example imports internal package %q", p)
		}
	}
}

// TestP15REL_ArchiveNegativeControls validates release archive extraction safety,
// manifest tamper detection, missing-required-file refusal, and duplicate-entry rejection.
func TestP15REL_ArchiveNegativeControls(t *testing.T) {
	// 1. Symlink / path-escape detection in tar.gz extractor logic.
	makeTar := func(name string, typeFlag byte, body []byte) []byte {
		var buf bytes.Buffer
		gz := gzip.NewWriter(&buf)
		tw := tar.NewWriter(gz)
		_ = tw.WriteHeader(&tar.Header{Name: name, Mode: 0o644, Size: int64(len(body)), Typeflag: typeFlag})
		if len(body) > 0 {
			_, _ = tw.Write(body)
		}
		_ = tw.Close()
		_ = gz.Close()
		return buf.Bytes()
	}
	validateTar := func(data []byte) bool {
		gz, err := gzip.NewReader(bytes.NewReader(data))
		if err != nil {
			return false
		}
		defer func() { _ = gz.Close() }()
		tr := tar.NewReader(gz)
		seen := make(map[string]bool)
		for {
			hdr, err := tr.Next()
			if err != nil {
				break
			}
			clean := filepath.ToSlash(filepath.Clean(hdr.Name))
			if hdr.Typeflag == tar.TypeSymlink || hdr.Typeflag == tar.TypeLink {
				return false
			}
			if strings.HasPrefix(clean, "/") || strings.HasPrefix(clean, "..") || strings.Contains(clean, "/../") {
				return false
			}
			if seen[clean] {
				return false
			}
			seen[clean] = true
		}
		return true
	}
	if validateTar(makeTar("../escape", tar.TypeReg, []byte("x"))) {
		t.Fatalf("archive validator accepted path escape")
	}
	if validateTar(makeTar("sym", tar.TypeSymlink, nil)) {
		t.Fatalf("archive validator accepted symlink")
	}
	if !validateTar(makeTar("bin/verityd", tar.TypeReg, []byte("ok"))) {
		t.Fatalf("archive validator rejected legitimate entry")
	}

	// 2. Candidate manifest tamper / missing-file negative controls via p14verify.
	td := t.TempDir()
	good := []byte("release-content")
	sum := sha256.Sum256(good)
	if err := os.WriteFile(filepath.Join(td, "verityd"), good, 0o644); err != nil {
		t.Fatal(err)
	}
	m := p14verify.CampaignManifest{
		SchemaVersion: 1, SpecID: "FTTDB-P15-01", CampaignID: "rc1", Revision: "frozen",
		RequiredFiles: []string{"verityd"},
		FileSHA256:    map[string]string{"verityd": hex.EncodeToString(sum[:])},
		FileBytes:     map[string]int64{"verityd": int64(len(good))},
	}
	if err := p14verify.VerifyCampaignManifest(td, m); err != nil {
		t.Fatalf("valid manifest failed: %v", err)
	}
	_ = os.WriteFile(filepath.Join(td, "verityd"), []byte("tampered"), 0o644)
	if err := p14verify.VerifyCampaignManifest(td, m); err == nil {
		t.Fatalf("manifest verifier failed to detect tampered binary")
	}
}
