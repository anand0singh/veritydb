package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestVeritydCapabilitiesAndTransportStartupFailure(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run([]string{"capabilities", "--json"}, &out, &errOut); code != 0 {
		t.Fatalf("capabilities failed: %d (%s)", code, errOut.String())
	}
	if !strings.Contains(out.String(), "transport (transport-only)") ||
		!strings.Contains(out.String(), "consensus run (consensus-only)") ||
		!strings.Contains(out.String(), "serve (replicated-rsm)") ||
		!strings.Contains(out.String(), "health (passive)") ||
		!strings.Contains(out.String(), "Phase 13") {
		t.Fatalf("unexpected capabilities JSON: %s", out.String())
	}

	// Port conflict on client_addr must fail nonzero and clean up without leaving peer_addr bound.
	lnPeer, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	peerAddr := lnPeer.Addr().String()
	_ = lnPeer.Close()

	lnConflict, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lnConflict.Close()
	cliAddr := lnConflict.Addr().String()

	lns := make([]net.Listener, 4)
	addrs := make([]string, 4)
	for i := 0; i < 4; i++ {
		l, e := net.Listen("tcp", "127.0.0.1:0")
		if e != nil {
			t.Fatal(e)
		}
		lns[i] = l
		addrs[i] = l.Addr().String()
	}
	for _, l := range lns {
		_ = l.Close()
	}

	cfgPath := filepath.Join(t.TempDir(), "cluster.json")
	cfgJSON := fmt.Sprintf(`{
	  "schema_version": 1,
	  "cluster_id": "11111111-1111-4111-8111-111111111111",
	  "members": [
	    {"node_id": "node-1", "peer_addr": %q, "client_addr": %q, "data_dir": "d1"},
	    {"node_id": "node-2", "peer_addr": %q, "client_addr": %q, "data_dir": "d2"},
	    {"node_id": "node-3", "peer_addr": %q, "client_addr": %q, "data_dir": "d3"}
	  ]
	}`, peerAddr, cliAddr, addrs[0], addrs[1], addrs[2], addrs[3])
	if err := os.WriteFile(cfgPath, []byte(cfgJSON), 0o600); err != nil {
		t.Fatal(err)
	}

	out.Reset()
	errOut.Reset()
	if code := run([]string{"transport", "--config", cfgPath, "--node", "node-1", "--json"}, &out, &errOut); code == 0 {
		t.Fatalf("expected exit 1 on client port conflict, got 0 (%s)", out.String())
	}
	var env map[string]any
	if err := json.Unmarshal(errOut.Bytes(), &env); err != nil || env["code"] != "ERR_IO" {
		t.Fatalf("expected JSON ERR_IO error, got %q", errOut.String())
	}
	rebind, err := net.Listen("tcp", peerAddr)
	if err != nil {
		t.Fatalf("peer listener remained bound after verityd startup rollback: %v", err)
	}
	_ = rebind.Close()
}
