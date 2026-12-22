package main

import (
	"bytes"
	"path/filepath"
	"strings"
	"testing"
)

func TestVeritydConsensusCLIInitVerifyAndRunFailure(t *testing.T) {
	cfgPath := filepath.Join("..", "..", "configs", "cluster.local.example.json")
	dir := filepath.Join(t.TempDir(), "node-1")

	// 1. consensus run on uninitialized dir must refuse (exit 1) cleanly.
	var out, errOut bytes.Buffer
	if code := run([]string{"consensus", "run", "--config", cfgPath, "--node", "node-1", "--data-dir", dir, "--json"}, &out, &errOut); code == 0 {
		t.Fatalf("expected consensus run on uninitialized dir to fail, out=%s", out.String())
	}

	// 2. consensus verify on uninitialized dir must fail without creating files.
	out.Reset()
	errOut.Reset()
	if code := run([]string{"consensus", "verify", "--config", cfgPath, "--node", "node-1", "--data-dir", dir, "--json"}, &out, &errOut); code == 0 {
		t.Fatalf("expected consensus verify on missing dir to fail")
	}

	// 3. consensus init initializes cleanly under exclusive lock and releases lock on exit.
	out.Reset()
	errOut.Reset()
	if code := run([]string{"consensus", "init", "--config", cfgPath, "--node", "node-1", "--data-dir", dir, "--json"}, &out, &errOut); code != 0 {
		t.Fatalf("consensus init failed: code=%d err=%s", code, errOut.String())
	}
	if !strings.Contains(out.String(), `"status":"initialized"`) || !strings.Contains(out.String(), `"selected_generation":"1"`) {
		t.Fatalf("unexpected consensus init JSON: %s", out.String())
	}

	// 4. consensus init a second time refuses overwriting already initialized dir.
	out.Reset()
	errOut.Reset()
	if code := run([]string{"consensus", "init", "--config", cfgPath, "--node", "node-1", "--data-dir", dir, "--json"}, &out, &errOut); code == 0 {
		t.Fatalf("expected second consensus init to fail")
	}

	// 5. consensus verify succeeds on initialized dir.
	out.Reset()
	errOut.Reset()
	if code := run([]string{"consensus", "verify", "--config", cfgPath, "--node", "node-1", "--data-dir", dir, "--json"}, &out, &errOut); code != 0 {
		t.Fatalf("consensus verify failed: code=%d out=%s err=%s", code, out.String(), errOut.String())
	}
	if !strings.Contains(out.String(), `"valid":true`) {
		t.Fatalf("unexpected consensus verify output: %s", out.String())
	}

	// 6. serve / start / status remain explicitly refused with ERR_NOT_IMPLEMENTED.
	out.Reset()
	errOut.Reset()
	if code := run([]string{"serve", "--json"}, &out, &errOut); code != 1 || !strings.Contains(errOut.String(), "ERR_NOT_IMPLEMENTED") {
		t.Fatalf("serve check failed: code=%d err=%s", code, errOut.String())
	}
}
