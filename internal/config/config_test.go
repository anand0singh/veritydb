package config_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"veritydb/internal/config"
	"veritydb/internal/model"
)

const minimalValidJSON = `{
  "schema_version": 1,
  "cluster_id": "11111111-1111-4111-8111-111111111111",
  "members": [
    {"node_id": "node-1", "peer_addr": "127.0.0.1:7101", "client_addr": "127.0.0.1:8101", "data_dir": "d1"},
    {"node_id": "node-2", "peer_addr": "127.0.0.1:7102", "client_addr": "127.0.0.1:8102", "data_dir": "d2"},
    {"node_id": "node-3", "peer_addr": "127.0.0.1:7103", "client_addr": "127.0.0.1:8103", "data_dir": "d3"}
  ]
}`

func assertConfigErrCode(t *testing.T, err error, want model.ErrorCode) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error code %s, got nil", want)
	}
	got, ok := model.ErrorCodeOf(err)
	if !ok || got != want {
		t.Fatalf("expected error code %s, got (%s, %v): %v", want, got, ok, err)
	}
}

func TestConfigValidMembership(t *testing.T) {
	tmp := t.TempDir()
	cfg, err := config.ParseBytes([]byte(minimalValidJSON), tmp)
	if err != nil {
		t.Fatalf("ParseBytes(minimalValidJSON) failed: %v", err)
	}
	if cfg.SchemaVersion != 1 {
		t.Fatalf("SchemaVersion = %d, want 1", cfg.SchemaVersion)
	}
	if cfg.ClusterID.String() != "11111111-1111-4111-8111-111111111111" {
		t.Fatalf("ClusterID = %s", cfg.ClusterID.String())
	}
	// Check explicit defaults
	if cfg.Timing.HeartbeatMS != 75 || cfg.Timing.ElectionTimeoutMinMS != 350 || cfg.Timing.ElectionTimeoutMaxMS != 650 {
		t.Fatalf("unexpected default timing: %+v", cfg.Timing)
	}
	if cfg.Limits != model.DefaultLimits() {
		t.Fatalf("unexpected default limits: %+v", cfg.Limits)
	}
	if cfg.Operational.MaxHTTPBodyBytes != 2097152 || cfg.Operational.MaxSnapshotChunkBytes != 4194304 || cfg.Operational.MaxInflightProposals != 256 {
		t.Fatalf("unexpected default operational config: %+v", cfg.Operational)
	}
	m, ok := cfg.MemberByNodeID("node-2")
	if !ok || m.PeerAddr != "127.0.0.1:7102" {
		t.Fatalf("MemberByNodeID(node-2) = (%+v, %v)", m, ok)
	}
	if _, ok := cfg.MemberByNodeID("node-99"); ok {
		t.Fatalf("MemberByNodeID(node-99) unexpectedly found member")
	}

	// Ensure no directories were created in tmp
	entries, err := os.ReadDir(tmp)
	if err != nil {
		t.Fatalf("ReadDir(tmp): %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("ParseBytes mutated directory %s: found %d entries", tmp, len(entries))
	}

	// Also verify the repository example config loads cleanly
	exPath := filepath.Join("..", "..", "configs", "cluster.local.example.json")
	exCfg, err := config.LoadFile(exPath)
	if err != nil {
		t.Fatalf("LoadFile(%s) failed: %v", exPath, err)
	}
	if len(exCfg.Members) != 3 {
		t.Fatalf("example config members = %d, want 3", len(exCfg.Members))
	}
}

func TestConfigCardinalityAndUniqueness(t *testing.T) {
	tmp := t.TempDir()
	cases := []struct {
		name string
		json string
	}{
		{"zero_members", `{"schema_version":1,"cluster_id":"11111111-1111-4111-8111-111111111111","members":[]}`},
		{"one_member", `{"schema_version":1,"cluster_id":"11111111-1111-4111-8111-111111111111","members":[{"node_id":"n1","peer_addr":"127.0.0.1:7101","client_addr":"127.0.0.1:8101","data_dir":"d1"}]}`},
		{"two_members", `{"schema_version":1,"cluster_id":"11111111-1111-4111-8111-111111111111","members":[{"node_id":"n1","peer_addr":"127.0.0.1:7101","client_addr":"127.0.0.1:8101","data_dir":"d1"},{"node_id":"n2","peer_addr":"127.0.0.1:7102","client_addr":"127.0.0.1:8102","data_dir":"d2"}]}`},
		{"four_members", `{"schema_version":1,"cluster_id":"11111111-1111-4111-8111-111111111111","members":[{"node_id":"n1","peer_addr":"127.0.0.1:7101","client_addr":"127.0.0.1:8101","data_dir":"d1"},{"node_id":"n2","peer_addr":"127.0.0.1:7102","client_addr":"127.0.0.1:8102","data_dir":"d2"},{"node_id":"n3","peer_addr":"127.0.0.1:7103","client_addr":"127.0.0.1:8103","data_dir":"d3"},{"node_id":"n4","peer_addr":"127.0.0.1:7104","client_addr":"127.0.0.1:8104","data_dir":"d4"}]}`},
		{"duplicate_node_id", `{"schema_version":1,"cluster_id":"11111111-1111-4111-8111-111111111111","members":[{"node_id":"n1","peer_addr":"127.0.0.1:7101","client_addr":"127.0.0.1:8101","data_dir":"d1"},{"node_id":"n1","peer_addr":"127.0.0.1:7102","client_addr":"127.0.0.1:8102","data_dir":"d2"},{"node_id":"n3","peer_addr":"127.0.0.1:7103","client_addr":"127.0.0.1:8103","data_dir":"d3"}]}`},
		{"nil_cluster_id", `{"schema_version":1,"cluster_id":"00000000-0000-0000-0000-000000000000","members":[{"node_id":"n1","peer_addr":"127.0.0.1:7101","client_addr":"127.0.0.1:8101","data_dir":"d1"},{"node_id":"n2","peer_addr":"127.0.0.1:7102","client_addr":"127.0.0.1:8102","data_dir":"d2"},{"node_id":"n3","peer_addr":"127.0.0.1:7103","client_addr":"127.0.0.1:8103","data_dir":"d3"}]}`},
		{"invalid_node_id_upper", `{"schema_version":1,"cluster_id":"11111111-1111-4111-8111-111111111111","members":[{"node_id":"Node-1","peer_addr":"127.0.0.1:7101","client_addr":"127.0.0.1:8101","data_dir":"d1"},{"node_id":"n2","peer_addr":"127.0.0.1:7102","client_addr":"127.0.0.1:8102","data_dir":"d2"},{"node_id":"n3","peer_addr":"127.0.0.1:7103","client_addr":"127.0.0.1:8103","data_dir":"d3"}]}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.ParseBytes([]byte(tc.json), tmp)
			assertConfigErrCode(t, err, model.ErrInvalidConfig)
		})
	}
}

func TestConfigEndpoints(t *testing.T) {
	tmp := t.TempDir()

	// Valid IPv6 bracketed endpoints normalize cleanly
	ipv6JSON := `{
	  "schema_version": 1,
	  "cluster_id": "11111111-1111-4111-8111-111111111111",
	  "members": [
	    {"node_id": "n1", "peer_addr": "[0:0:0:0:0:0:0:1]:7101", "client_addr": "[::1]:8101", "data_dir": "d1"},
	    {"node_id": "n2", "peer_addr": "[::1]:7102", "client_addr": "[::1]:8102", "data_dir": "d2"},
	    {"node_id": "n3", "peer_addr": "[::1]:7103", "client_addr": "[::1]:8103", "data_dir": "d3"}
	  ]
	}`
	cfg, err := config.ParseBytes([]byte(ipv6JSON), tmp)
	if err != nil {
		t.Fatalf("valid IPv6 failed: %v", err)
	}
	if cfg.Members[0].PeerAddr != "[::1]:7101" {
		t.Fatalf("normalized IPv6 = %q, want [::1]:7101", cfg.Members[0].PeerAddr)
	}

	badEndpoints := []struct {
		name string
		peer string
		cli  string
	}{
		{"port_zero", "127.0.0.1:0", "127.0.0.1:8101"},
		{"port_65536", "127.0.0.1:65536", "127.0.0.1:8101"},
		{"missing_host", ":7101", "127.0.0.1:8101"},
		{"whitespace", "127.0.0.1:7101 ", "127.0.0.1:8101"},
		{"uri_scheme", "http://127.0.0.1:7101", "127.0.0.1:8101"},
		{"wildcard_ipv4_peer", "0.0.0.0:7101", "127.0.0.1:8101"},
		{"wildcard_ipv6_peer", "[::]:7101", "127.0.0.1:8101"},
		{"peer_client_same_node_collision", "127.0.0.1:7101", "127.0.0.1:7101"},
		{"peer_collision_across_members", "127.0.0.1:7102", "127.0.0.1:8101"},
	}

	for _, tc := range badEndpoints {
		t.Run(tc.name, func(t *testing.T) {
			raw := strings.Replace(minimalValidJSON, `"127.0.0.1:7101"`, `"`+tc.peer+`"`, 1)
			raw = strings.Replace(raw, `"127.0.0.1:8101"`, `"`+tc.cli+`"`, 1)
			_, err := config.ParseBytes([]byte(raw), tmp)
			assertConfigErrCode(t, err, model.ErrInvalidConfig)
		})
	}

	t.Run("normalized_ipv6_collision", func(t *testing.T) {
		raw := strings.Replace(minimalValidJSON, `"127.0.0.1:7101"`, `"[0:0::1]:7102"`, 1)
		raw = strings.Replace(raw, `"127.0.0.1:7102"`, `"[::1]:7102"`, 1)
		_, err := config.ParseBytes([]byte(raw), tmp)
		assertConfigErrCode(t, err, model.ErrInvalidConfig)
	})

	t.Run("control_char_in_endpoint", func(t *testing.T) {
		raw := strings.Replace(minimalValidJSON, `"127.0.0.1:7101"`, `"127.0.0.1\u0007:7101"`, 1)
		_, err := config.ParseBytes([]byte(raw), tmp)
		assertConfigErrCode(t, err, model.ErrInvalidConfig)
	})
}

func TestConfigPathsAndNoSideEffects(t *testing.T) {
	tmp := t.TempDir()
	cfgDir := filepath.Join(tmp, "conf")
	if err := os.Mkdir(cfgDir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	cfgPath := filepath.Join(cfgDir, "cluster.json")

	// Equivalent lexical relative paths ("./data/n1" vs "sub/../data/n1") must fail
	dupDirJSON := `{
	  "schema_version": 1,
	  "cluster_id": "11111111-1111-4111-8111-111111111111",
	  "members": [
	    {"node_id": "n1", "peer_addr": "127.0.0.1:7101", "client_addr": "127.0.0.1:8101", "data_dir": "./data/n1"},
	    {"node_id": "n2", "peer_addr": "127.0.0.1:7102", "client_addr": "127.0.0.1:8102", "data_dir": "sub/../data/n1"},
	    {"node_id": "n3", "peer_addr": "127.0.0.1:7103", "client_addr": "127.0.0.1:8103", "data_dir": "./data/n3"}
	  ]
	}`
	_, err := config.ParseBytes([]byte(dupDirJSON), cfgDir)
	assertConfigErrCode(t, err, model.ErrInvalidConfig)

	// Root-like directory path must fail
	rootDir := string(filepath.Separator)
	if vol := filepath.VolumeName(tmp); vol != "" {
		rootDir = vol + string(filepath.Separator)
		// Drive-relative path like "C:data" must also fail
		driveRelJSON, _ := json.Marshal(map[string]any{
			"schema_version": 1,
			"cluster_id":     "11111111-1111-4111-8111-111111111111",
			"members": []map[string]string{
				{"node_id": "n1", "peer_addr": "127.0.0.1:7101", "client_addr": "127.0.0.1:8101", "data_dir": vol + "data"},
				{"node_id": "n2", "peer_addr": "127.0.0.1:7102", "client_addr": "127.0.0.1:8102", "data_dir": "d2"},
				{"node_id": "n3", "peer_addr": "127.0.0.1:7103", "client_addr": "127.0.0.1:8103", "data_dir": "d3"},
			},
		})
		_, err = config.ParseBytes(driveRelJSON, cfgDir)
		assertConfigErrCode(t, err, model.ErrInvalidConfig)
	}
	rootJSON, _ := json.Marshal(map[string]any{
		"schema_version": 1,
		"cluster_id":     "11111111-1111-4111-8111-111111111111",
		"members": []map[string]string{
			{"node_id": "n1", "peer_addr": "127.0.0.1:7101", "client_addr": "127.0.0.1:8101", "data_dir": rootDir},
			{"node_id": "n2", "peer_addr": "127.0.0.1:7102", "client_addr": "127.0.0.1:8102", "data_dir": "d2"},
			{"node_id": "n3", "peer_addr": "127.0.0.1:7103", "client_addr": "127.0.0.1:8103", "data_dir": "d3"},
		},
	})
	_, err = config.ParseBytes(rootJSON, cfgDir)
	assertConfigErrCode(t, err, model.ErrInvalidConfig)

	// Valid file load must resolve relative paths without creating data dirs
	if err := os.WriteFile(cfgPath, []byte(minimalValidJSON), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	loaded, err := config.LoadFile(cfgPath)
	if err != nil {
		t.Fatalf("LoadFile failed: %v", err)
	}
	wantDir0 := filepath.Join(cfgDir, "d1")
	if loaded.Members[0].DataDir != wantDir0 {
		t.Fatalf("DataDir[0] = %q, want %q", loaded.Members[0].DataDir, wantDir0)
	}
	entries, err := os.ReadDir(cfgDir)
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != "cluster.json" {
		t.Fatalf("LoadFile unexpectedly modified %s: %+v", cfgDir, entries)
	}
}

func TestConfigTimingAndBounds(t *testing.T) {
	tmp := t.TempDir()
	cases := []struct {
		name   string
		timing string
		valid  bool
	}{
		{"boundary_valid", `{"heartbeat_ms":100,"election_timeout_min_ms":300,"election_timeout_max_ms":301}`, true},
		{"explicit_zero_heartbeat", `{"heartbeat_ms":0,"election_timeout_min_ms":300,"election_timeout_max_ms":600}`, false},
		{"negative_heartbeat", `{"heartbeat_ms":-5,"election_timeout_min_ms":300,"election_timeout_max_ms":600}`, false},
		{"election_min_below_3x_heartbeat", `{"heartbeat_ms":100,"election_timeout_min_ms":299,"election_timeout_max_ms":600}`, false},
		{"inverted_election_range", `{"heartbeat_ms":100,"election_timeout_min_ms":400,"election_timeout_max_ms":400}`, false},
		{"overflow_duration_ms", `{"heartbeat_ms":9223372036854775,"election_timeout_min_ms":300,"election_timeout_max_ms":600}`, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := strings.TrimSuffix(strings.TrimSpace(minimalValidJSON), "}") + `,"timing":` + tc.timing + `}`
			_, err := config.ParseBytes([]byte(raw), tmp)
			if tc.valid && err != nil {
				t.Fatalf("expected valid timing, got %v", err)
			}
			if !tc.valid {
				assertConfigErrCode(t, err, model.ErrInvalidConfig)
			}
		})
	}
}

func TestConfigStrictJSONGrammar(t *testing.T) {
	tmp := t.TempDir()
	cases := []struct {
		name     string
		raw      string
		wantCode model.ErrorCode
	}{
		{
			name:     "unknown_top_level_field",
			raw:      strings.TrimSuffix(minimalValidJSON, "}") + `,"unexpected_flag":true}`,
			wantCode: model.ErrInvalidConfig,
		},
		{
			name:     "duplicate_top_level_key",
			raw:      strings.TrimSuffix(minimalValidJSON, "}") + `,"schema_version":1}`,
			wantCode: model.ErrInvalidConfig,
		},
		{
			name:     "duplicate_nested_key",
			raw:      strings.TrimSuffix(minimalValidJSON, "}") + `,"timing":{"heartbeat_ms":75,"heartbeat_ms":80,"election_timeout_min_ms":350,"election_timeout_max_ms":650}}`,
			wantCode: model.ErrInvalidConfig,
		},
		{
			name:     "trailing_json_document",
			raw:      minimalValidJSON + ` {"extra":1}`,
			wantCode: model.ErrInvalidConfig,
		},
		{
			name:     "explicit_null_timing",
			raw:      strings.TrimSuffix(minimalValidJSON, "}") + `,"timing":null}`,
			wantCode: model.ErrInvalidConfig,
		},
		{
			name:     "explicit_null_cluster_id",
			raw:      strings.Replace(minimalValidJSON, `"11111111-1111-4111-8111-111111111111"`, `null`, 1),
			wantCode: model.ErrInvalidConfig,
		},
		{
			name:     "unsupported_schema_version",
			raw:      strings.Replace(minimalValidJSON, `"schema_version": 1`, `"schema_version": 2`, 1),
			wantCode: model.ErrUnsupportedVersion,
		},
		{
			name:     "excessive_nested_arrays",
			raw:      `{"schema_version":1,"extra":` + strings.Repeat("[", 20) + "1" + strings.Repeat("]", 20) + `}`,
			wantCode: model.ErrLimitExceeded,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := config.ParseBytes([]byte(tc.raw), tmp)
			assertConfigErrCode(t, err, tc.wantCode)
		})
	}
}

func TestConfigLimitsConsistency(t *testing.T) {
	tmp := t.TempDir()

	// Contradictory small max_command_bytes that cannot fit max_key_bytes + max_value_bytes
	smallCmd := strings.TrimSuffix(minimalValidJSON, "}") + `,"limits":{"max_key_bytes":1024,"max_value_bytes":65536,"max_command_bytes":1024}}`
	_, err := config.ParseBytes([]byte(smallCmd), tmp)
	assertConfigErrCode(t, err, model.ErrInvalidConfig)

	// Explicit zero max_value_bytes rejected
	zeroVal := strings.TrimSuffix(minimalValidJSON, "}") + `,"limits":{"max_value_bytes":0}}`
	_, err = config.ParseBytes([]byte(zeroVal), tmp)
	assertConfigErrCode(t, err, model.ErrInvalidConfig)

	// HTTP body smaller than base64-expanded command ceiling rejected
	smallHTTP := strings.TrimSuffix(minimalValidJSON, "}") + `,"operational":{"max_http_body_bytes":1048576}}`
	_, err = config.ParseBytes([]byte(smallHTTP), tmp)
	assertConfigErrCode(t, err, model.ErrInvalidConfig)
}

func TestConfigFileErrorsAndSizeLimit(t *testing.T) {
	tmp := t.TempDir()

	// Missing file returns ErrIO, not ErrInvalidConfig
	_, err := config.LoadFile(filepath.Join(tmp, "does-not-exist.json"))
	assertConfigErrCode(t, err, model.ErrIO)

	// Oversized file (> 1 MiB) rejected with ErrLimitExceeded
	bigPath := filepath.Join(tmp, "oversized.json")
	bigData := append([]byte(minimalValidJSON), bytes.Repeat([]byte(" "), config.MaxConfigFileBytes+32)...)
	if err := os.WriteFile(bigPath, bigData, 0o600); err != nil {
		t.Fatalf("write oversized config: %v", err)
	}
	_, err = config.LoadFile(bigPath)
	assertConfigErrCode(t, err, model.ErrLimitExceeded)
}

func TestConfigExactCaseJSONKeys(t *testing.T) {
	tmp := t.TempDir()
	cases := []string{
		strings.Replace(minimalValidJSON, `"schema_version"`, `"SCHEMA_VERSION"`, 1),
		strings.Replace(minimalValidJSON, `"schema_version": 1`, `"schema_version": 1,"SCHEMA_VERSION": 2`, 1),
		strings.Replace(minimalValidJSON, `"node_id"`, `"NODE_ID"`, 1),
		strings.Replace(minimalValidJSON, `"node_id": "node-1"`, `"node_id": "node-1","NODE_ID": "node-9"`, 1),
	}
	for i, c := range cases {
		if _, err := config.ParseBytes([]byte(c), tmp); err == nil {
			t.Fatalf("case %d accepted non-exact case JSON key: %s", i, c)
		} else {
			assertConfigErrCode(t, err, model.ErrInvalidConfig)
		}
	}
}
