package tests

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"veritydb/internal/model"
	"veritydb/pkg/protocol"
)

func buildBinaries(t *testing.T) (binDir string, binaries map[string]string) {
	t.Helper()
	binDir = t.TempDir()
	ext := ""
	if runtime.GOOS == "windows" {
		ext = ".exe"
	}
	names := []string{"verityd", "verityctl", "veritycluster"}
	binaries = make(map[string]string, len(names))
	for _, name := range names {
		outPath := filepath.Join(binDir, name+ext)
		cmd := exec.Command("go", "build", "-o", outPath, filepath.Join("..", "cmd", name))
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		if err := cmd.Run(); err != nil {
			t.Fatalf("go build %s failed: %v\n%s", name, err, stderr.String())
		}
		binaries[name] = outPath
	}
	return binDir, binaries
}

func runSubprocess(t *testing.T, binPath string, args ...string) (stdout, stderr string, exitCode int) {
	t.Helper()
	cmd := exec.Command(binPath, args...)
	var outBuf, errBuf bytes.Buffer
	cmd.Stdout = &outBuf
	cmd.Stderr = &errBuf
	err := cmd.Run()
	if err == nil {
		return outBuf.String(), errBuf.String(), 0
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) {
		return outBuf.String(), errBuf.String(), exitErr.ExitCode()
	}
	t.Fatalf("exec %s %v unexpected failure: %v", binPath, args, err)
	return "", "", -1
}

func TestCLISubprocessSupported(t *testing.T) {
	_, bins := buildBinaries(t)

	for _, name := range []string{"verityd", "verityctl", "veritycluster"} {
		t.Run(name+"_version_and_capabilities", func(t *testing.T) {
			out, errOut, code := runSubprocess(t, bins[name], "version", "--json")
			if code != 0 || errOut != "" {
				t.Fatalf("version failed: code=%d stderr=%q", code, errOut)
			}
			var ver map[string]string
			if err := json.Unmarshal([]byte(out), &ver); err != nil {
				t.Fatalf("version invalid JSON: %v (%q)", err, out)
			}
			if ver["component"] != name || ver["phase"] != protocol.PhaseIdentifier {
				t.Fatalf("unexpected version payload: %+v", ver)
			}

			out, errOut, code = runSubprocess(t, bins[name], "capabilities", "--json")
			if code != 0 || errOut != "" {
				t.Fatalf("capabilities failed: code=%d stderr=%q", code, errOut)
			}
			var caps protocol.Capabilities
			if err := json.Unmarshal([]byte(out), &caps); err != nil {
				t.Fatalf("capabilities invalid JSON: %v", err)
			}
			if caps.Component != name || len(caps.SupportedCommands) == 0 || len(caps.UnsupportedCapabilities) == 0 {
				t.Fatalf("capabilities incomplete: %+v", caps)
			}
		})
	}

	// Config check against example config must succeed without creating data directories
	exampleCfg := filepath.Join("..", "configs", "cluster.local.example.json")
	out, errOut, code := runSubprocess(t, bins["verityd"], "config", "check", "--file", exampleCfg, "--node", "node-1", "--json")
	if code != 0 || errOut != "" {
		t.Fatalf("verityd config check failed: code=%d stderr=%q", code, errOut)
	}
	var cfgResp map[string]any
	if err := json.Unmarshal([]byte(out), &cfgResp); err != nil {
		t.Fatalf("verityd config check invalid JSON: %v", err)
	}
	if cfgResp["nonmutating"] != true || cfgResp["status"] != "valid_static_config" {
		t.Fatalf("unexpected config check response: %+v", cfgResp)
	}
	if _, err := os.Stat(filepath.Join("..", "configs", "data")); !os.IsNotExist(err) {
		t.Fatalf("config check created unexpected data directory in configs/")
	}

	out, errOut, code = runSubprocess(t, bins["veritycluster"], "config", "check", "--file", exampleCfg, "--json")
	if code != 0 || errOut != "" {
		t.Fatalf("veritycluster config check failed: code=%d stderr=%q", code, errOut)
	}

	// verityctl model inspect on golden_transfer.hex
	goldenHex := filepath.Join("..", "internal", "model", "testdata", "golden_transfer.hex")
	out, errOut, code = runSubprocess(t, bins["verityctl"], "model", "inspect", "--hex-file", goldenHex, "--json")
	if code != 0 || errOut != "" {
		t.Fatalf("verityctl model inspect failed: code=%d stderr=%q", code, errOut)
	}
	var inspectResp map[string]any
	if err := json.Unmarshal([]byte(out), &inspectResp); err != nil {
		t.Fatalf("verityctl model inspect invalid JSON: %v", err)
	}
	if inspectResp["sha256"] != "2c062493ad57139d341ca250fe02721edff19f3c53b97b456fcc4b086e0a1aec" {
		t.Fatalf("unexpected golden sha256: %+v", inspectResp)
	}
}

func TestCLISubprocessUnsupported(t *testing.T) {
	_, bins := buildBinaries(t)

	cases := []struct {
		bin  string
		args []string
	}{
		{"verityd", []string{"serve", "--json"}},
		{"verityd", []string{"start", "--json"}},
		{"verityd", []string{"status", "--json"}},
		{"verityctl", []string{"put", "--json"}},
		{"verityctl", []string{"get", "--json"}},
		{"verityctl", []string{"transfer", "--json"}},
		{"verityctl", []string{"status", "--json"}},
		{"veritycluster", []string{"init", "--json"}},
		{"veritycluster", []string{"up", "--json"}},
		{"veritycluster", []string{"leader", "--json"}},
		{"veritycluster", []string{"demo", "--json"}},
	}

	for _, tc := range cases {
		t.Run(tc.bin+"_"+tc.args[0], func(t *testing.T) {
			out, errOut, code := runSubprocess(t, bins[tc.bin], tc.args...)
			if code != 1 {
				t.Fatalf("%s %v exit code = %d, want 1 (stdout=%q stderr=%q)", tc.bin, tc.args, code, out, errOut)
			}
			if strings.TrimSpace(out) != "" {
				t.Fatalf("unsupported command wrote unexpected stdout: %q", out)
			}
			var env protocol.ErrorEnvelope
			if err := json.Unmarshal([]byte(errOut), &env); err != nil {
				t.Fatalf("unsupported command stderr invalid JSON: %v (%q)", err, errOut)
			}
			if env.Code != model.ErrNotImplemented {
				t.Fatalf("error code = %s, want %s", env.Code, model.ErrNotImplemented)
			}
		})
	}

	// Malformed model inspect and invalid config must exit 2
	_, errOut, code := runSubprocess(t, bins["verityctl"], "model", "inspect", "--hex", "deadbeef", "--json")
	if code != 2 {
		t.Fatalf("malformed model inspect exit code = %d, want 2 (stderr=%q)", code, errOut)
	}
	var env protocol.ErrorEnvelope
	if err := json.Unmarshal([]byte(errOut), &env); err != nil || env.Code != model.ErrInvalidCommand {
		t.Fatalf("expected ERR_INVALID_COMMAND, got %q (%v)", errOut, err)
	}

	badCfgPath := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(badCfgPath, []byte(`{"schema_version":1,"cluster_id":"00000000-0000-0000-0000-000000000000","members":[]}`), 0o600); err != nil {
		t.Fatalf("write bad config: %v", err)
	}
	_, errOut, code = runSubprocess(t, bins["verityd"], "config", "check", "--file", badCfgPath, "--json")
	if code != 2 {
		t.Fatalf("invalid config exit code = %d, want 2 (stderr=%q)", code, errOut)
	}
}
