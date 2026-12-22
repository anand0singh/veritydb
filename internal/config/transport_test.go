package config_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
)

func TestP05CFG01ValidMembershipAndImmutableResolution(t *testing.T) {
	tmp := t.TempDir()
	cfg, err := config.LoadFile(filepath.Join("..", "..", "configs", "cluster.local.example.json"))
	if err != nil {
		t.Fatalf("load example config: %v", err)
	}
	for _, id := range []string{"node-1", "node-2", "node-3"} {
		m, ok := cfg.MemberByNodeID(id)
		if !ok || m.NodeID != id || m.PeerAddr == m.ClientAddr {
			t.Fatalf("unexpected member lookup for %q: %+v ok=%v", id, m, ok)
		}
	}

	// Mutating caller-owned MemberMap copy cannot alter ClusterConfig or another call.
	mm := cfg.MemberMap()
	if len(mm) != 3 {
		t.Fatalf("MemberMap len = %d, want 3", len(mm))
	}
	mm["node-1"] = config.MemberConfig{NodeID: "tampered", PeerAddr: "127.0.0.1:9999"}
	delete(mm, "node-2")

	mm2 := cfg.MemberMap()
	if mm2["node-1"].NodeID != "node-1" || mm2["node-2"].PeerAddr == "" {
		t.Fatalf("config MemberMap mutated through caller copy: %+v", mm2)
	}

	// Confirm omitted "transport" still succeeds with reference defaults and no files created.
	beforeEntries, _ := os.ReadDir(tmp)
	parsed, err := config.ParseBytes([]byte(minimalValidJSON), tmp)
	if err != nil {
		t.Fatalf("ParseBytes minimalValidJSON: %v", err)
	}
	afterEntries, _ := os.ReadDir(tmp)
	if len(beforeEntries) != len(afterEntries) {
		t.Fatalf("ParseBytes created side-effect files in %s", tmp)
	}
	if parsed.Transport.MaxOrdinaryFrameBytes != config.DefaultMaxOrdinaryFrameBytes ||
		parsed.Transport.MaxSnapshotFrameBytes != parsed.Operational.MaxSnapshotChunkBytes+4096 ||
		parsed.Transport.AttemptTimeout() != 250*time.Millisecond {
		t.Fatalf("unexpected transport defaults: %+v", parsed.Transport)
	}
}

func TestP05CFG02InvalidMembershipAndCanonicalOrderFingerprint(t *testing.T) {
	tmp := t.TempDir()
	cfgA, err := config.ParseBytes([]byte(minimalValidJSON), tmp)
	if err != nil {
		t.Fatalf("ParseBytes A: %v", err)
	}

	// Reordered members with different data_dir & timing must yield identical SemanticFingerprint.
	reordered := `{
	  "schema_version": 1,
	  "cluster_id": "11111111-1111-4111-8111-111111111111",
	  "members": [
	    {"node_id": "node-3", "peer_addr": "127.0.0.1:7103", "client_addr": "127.0.0.1:8103", "data_dir": "alt3"},
	    {"node_id": "node-1", "peer_addr": "127.0.0.1:7101", "client_addr": "127.0.0.1:8101", "data_dir": "alt1"},
	    {"node_id": "node-2", "peer_addr": "127.0.0.1:7102", "client_addr": "127.0.0.1:8102", "data_dir": "alt2"}
	  ],
	  "timing": {"heartbeat_ms": 90, "election_timeout_min_ms": 400, "election_timeout_max_ms": 700},
	  "transport": {"attempt_timeout_ms": 300, "handler_budget_ms": 220}
	}`
	cfgB, err := config.ParseBytes([]byte(reordered), tmp)
	if err != nil {
		t.Fatalf("ParseBytes reordered: %v", err)
	}
	if cfgA.SemanticFingerprint() != cfgB.SemanticFingerprint() {
		t.Fatalf("SemanticFingerprint should ignore member order, data_dir, timing, and local operational fields")
	}

	// Changing a semantic field (max_ordinary_frame_bytes) must change SemanticFingerprint.
	semDiff := strings.TrimSuffix(minimalValidJSON, "}") + `,"transport":{"max_ordinary_frame_bytes":2500000}}`
	cfgC, err := config.ParseBytes([]byte(semDiff), tmp)
	if err != nil {
		t.Fatalf("ParseBytes semDiff: %v", err)
	}
	if cfgA.SemanticFingerprint() == cfgC.SemanticFingerprint() {
		t.Fatalf("SemanticFingerprint failed to detect changed max_ordinary_frame_bytes")
	}

	// Zero cluster ID, uppercase node ID, and 65-byte node ID must fail.
	longID := strings.Repeat("a", 65)
	twoMembers := `{
	  "schema_version": 1,
	  "cluster_id": "11111111-1111-4111-8111-111111111111",
	  "members": [
	    {"node_id": "node-1", "peer_addr": "127.0.0.1:7101", "client_addr": "127.0.0.1:8101", "data_dir": "d1"},
	    {"node_id": "node-2", "peer_addr": "127.0.0.1:7102", "client_addr": "127.0.0.1:8102", "data_dir": "d2"}
	  ]
	}`
	fourMembers := `{
	  "schema_version": 1,
	  "cluster_id": "11111111-1111-4111-8111-111111111111",
	  "members": [
	    {"node_id": "node-1", "peer_addr": "127.0.0.1:7101", "client_addr": "127.0.0.1:8101", "data_dir": "d1"},
	    {"node_id": "node-2", "peer_addr": "127.0.0.1:7102", "client_addr": "127.0.0.1:8102", "data_dir": "d2"},
	    {"node_id": "node-3", "peer_addr": "127.0.0.1:7103", "client_addr": "127.0.0.1:8103", "data_dir": "d3"},
	    {"node_id": "node-4", "peer_addr": "127.0.0.1:7104", "client_addr": "127.0.0.1:8104", "data_dir": "d4"}
	  ]
	}`
	for name, bad := range map[string]string{
		"zero_cluster":      strings.Replace(minimalValidJSON, "11111111-1111-4111-8111-111111111111", "00000000-0000-0000-0000-000000000000", 1),
		"uppercase_node_id": strings.Replace(minimalValidJSON, `"node-1"`, `"Node-1"`, 1),
		"node_id_65_bytes":  strings.Replace(minimalValidJSON, `"node-1"`, `"`+longID+`"`, 1),
		"missing_member":    twoMembers,
		"extra_member":      fourMembers,
		"duplicate_member":  strings.Replace(minimalValidJSON, `"node-2"`, `"node-1"`, 1),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := config.ParseBytes([]byte(bad), tmp); err == nil {
				t.Fatalf("%s unexpectedly accepted", name)
			} else {
				assertConfigErrCode(t, err, model.ErrInvalidConfig)
			}
		})
	}
}

func TestP05CFG03EndpointSyntaxAndRouteNormalization(t *testing.T) {
	tmp := t.TempDir()
	cases := []struct {
		name  string
		peer  string
		valid bool
	}{
		{"loopback_ipv4", "127.0.0.1:7101", true},
		{"loopback_ipv6", "[::1]:7101", true},
		{"private_hostname_no_dns", "peer-1.internal:7101", true},
		{"userinfo_at", "user@127.0.0.1:7101", false},
		{"query_delimiter", "127.0.0.1:7101?x=1", false},
		{"query_in_host", "host?x=1:7101", false},
		{"fragment_delimiter", "127.0.0.1:7101#frag", false},
		{"path_slash", "127.0.0.1:7101/peer", false},
		{"path_in_host", "127.0.0.1/peer:7101", false},
		{"ipv6_zone", "[fe80::1%eth0]:7101", false},
		{"leading_zero_port", "127.0.0.1:07101", false},
		{"port_zero", "127.0.0.1:0", false},
		{"port_65536", "127.0.0.1:65536", false},
		{"wildcard_star", "*:7101", false},
		{"bad_ipv6_brackets", "::1:7101", false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := strings.Replace(minimalValidJSON, `"127.0.0.1:7101"`, `"`+tc.peer+`"`, 1)
			_, err := config.ParseBytes([]byte(raw), tmp)
			if tc.valid && err != nil {
				t.Fatalf("expected valid endpoint %q, got %v", tc.peer, err)
			}
			if !tc.valid {
				assertConfigErrCode(t, err, model.ErrInvalidConfig)
			}
		})
	}

	if err := config.ValidateLoopbackEndpoint("peer_addr", "127.0.0.1:7101"); err != nil {
		t.Fatalf("ValidateLoopbackEndpoint ipv4: %v", err)
	}
	if err := config.ValidateLoopbackEndpoint("peer_addr", "[::1]:7101"); err != nil {
		t.Fatalf("ValidateLoopbackEndpoint ipv6: %v", err)
	}
	if err := config.ValidateLoopbackEndpoint("peer_addr", "10.0.0.5:7101"); err == nil {
		t.Fatalf("expected non-loopback IP rejected by ValidateLoopbackEndpoint")
	}
}

func TestP05CFG08TransportLimitsDefaultsAndOverflow(t *testing.T) {
	tmp := t.TempDir()

	// Phase 01 backward compatibility: smaller client HTTP body (1,500,000) fits b64(1MiB)
	// and MUST remain accepted when "transport" section is omitted.
	legacyValid := strings.TrimSuffix(minimalValidJSON, "}") + `,"operational":{"max_http_body_bytes":1500000}}`
	cfgLegacy, err := config.ParseBytes([]byte(legacyValid), tmp)
	if err != nil {
		t.Fatalf("legacy valid operational.max_http_body_bytes failed: %v", err)
	}
	if cfgLegacy.Transport.MaxOrdinaryFrameBytes != config.DefaultMaxOrdinaryFrameBytes {
		t.Fatalf("legacy transport ordinary frame = %d, want %d", cfgLegacy.Transport.MaxOrdinaryFrameBytes, config.DefaultMaxOrdinaryFrameBytes)
	}

	badTransportCases := map[string]string{
		"null_transport":              `null`,
		"unknown_transport_key":       `{"bogus":1}`,
		"exact_case_mismatch":         `{"Attempt_Timeout_MS":250}`,
		"duplicate_key":               `{"attempt_timeout_ms":250,"attempt_timeout_ms":300}`,
		"ordinary_frame_too_small":    `{"max_ordinary_frame_bytes":1048576}`,
		"identity_below_64":           `{"max_identity_bytes":63}`,
		"identity_above_128":          `{"max_identity_bytes":129}`,
		"snapshot_frame_too_small":    `{"max_snapshot_frame_bytes":4194304}`,
		"zero_attempt_timeout":        `{"attempt_timeout_ms":0}`,
		"negative_dial_timeout":       `{"dial_timeout_ms":-1}`,
		"overflow_attempt_timeout":    `{"attempt_timeout_ms":9223372036854775}`,
		"handler_exceeds_attempt":     `{"attempt_timeout_ms":200,"handler_budget_ms":201}`,
		"dial_exceeds_attempt":        `{"attempt_timeout_ms":200,"dial_timeout_ms":201}`,
		"resp_hdr_exceeds_attempt":    `{"attempt_timeout_ms":200,"response_header_timeout_ms":201}`,
		"snap_budget_below_attempt":   `{"attempt_timeout_ms":300,"snapshot_attempt_budget_ms":250}`,
		"control_reserve_not_lt_max":  `{"max_admitted_peer_requests":4,"control_reserve_slots":4}`,
		"peer_conns_below_admitted":   `{"max_admitted_peer_requests":16,"max_peer_connections":15}`,
		"peer_bytes_below_min_sum":    `{"max_peer_admitted_bytes":6000000}`,
		"zero_inflight_per_peer":      `{"max_inflight_per_peer":0}`,
		"zero_snapshot_admitted_slot": `{"max_snapshot_admitted_slots":0}`,
	}
	for name, trJSON := range badTransportCases {
		t.Run(name, func(t *testing.T) {
			raw := strings.TrimSuffix(minimalValidJSON, "}") + `,"transport":` + trJSON + `}`
			if _, err := config.ParseBytes([]byte(raw), tmp); err == nil {
				t.Fatalf("%s unexpectedly accepted", name)
			} else {
				assertConfigErrCode(t, err, model.ErrInvalidConfig)
			}
		})
	}
}
