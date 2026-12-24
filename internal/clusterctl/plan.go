// Package clusterctl implements VerityDB's versioned cluster plan generator,
// crash-aware explicit genesis initializer, OS-handle-only foreground process
// supervisor, and authenticated local IPC control channel for veritycluster.
package clusterctl

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"veritydb/internal/config"
	"veritydb/internal/fsutil"
	"veritydb/internal/model"
	"veritydb/internal/raftstore"
)

const (
	PlanSchemaVersion = 1
	PlanFileName      = "plan.json"
	ClusterConfigName = "cluster.json"
	StateFileName     = "workspace.json"
	LockFileName      = "workspace.lock"
	ControlSocketName = "control.sock"
	ControlFileName   = "control.json"
	LogsDirName       = "logs"
	DataDirName       = "data"
	ConfigsDirName    = "configs"

	DefaultNativePeerBasePort   = 17001
	DefaultNativeClientBasePort = 18001
	DefaultComposePeerPort      = 17000
	DefaultComposeClientPort    = 18000
	DefaultHostClientBasePort   = 18001

	MaxNodeLogBytes = 10 << 20 // 10 MiB per node log before single backup rotation
)

// TimingDTO mirrors config.TimingConfig for plan serialization.
type TimingDTO struct {
	HeartbeatMS          int64 `json:"heartbeat_ms"`
	ElectionTimeoutMinMS int64 `json:"election_timeout_min_ms"`
	ElectionTimeoutMaxMS int64 `json:"election_timeout_max_ms"`
}

// LimitsDTO mirrors model.Limits for plan serialization.
type LimitsDTO struct {
	MaxKeyBytes      int `json:"max_key_bytes"`
	MaxValueBytes    int `json:"max_value_bytes"`
	MaxAssertions    int `json:"max_assertions"`
	MaxMutations     int `json:"max_mutations"`
	MaxCommandBytes  int `json:"max_command_bytes"`
	MaxReadBatchKeys int `json:"max_read_batch_keys"`
	MaxScanKeys      int `json:"max_scan_keys"`
}

// OperationalDTO mirrors config.OperationalConfig for plan serialization.
type OperationalDTO struct {
	MaxHTTPBodyBytes      int `json:"max_http_body_bytes"`
	MaxSnapshotChunkBytes int `json:"max_snapshot_chunk_bytes"`
	MaxInflightProposals  int `json:"max_inflight_proposals"`
}

// MemberPlan describes one static voting member in a cluster plan.
type MemberPlan struct {
	NodeID           string `json:"node_id"`
	PeerAddr         string `json:"peer_addr"`
	ClientAddr       string `json:"client_addr"`
	HostClientAddr   string `json:"host_client_addr,omitempty"`
	DataDir          string `json:"data_dir"`
	LogPath          string `json:"log_path"`
	VolumeName       string `json:"volume_name,omitempty"`
	InternalDNSAlias string `json:"internal_dns_alias,omitempty"`
}

// Plan is the immutable declarative blueprint for a static three-voter deployment.
// Contains no Raft term, voted-for, log index, session state, or leader assignment.
type Plan struct {
	SchemaVersion  int            `json:"schema_version"`
	DeploymentMode string         `json:"deployment_mode"` // "native" or "compose"
	WorkspaceID    string         `json:"workspace_id"`
	ClusterID      string         `json:"cluster_id"`
	SemanticsEpoch int            `json:"semantics_epoch"`
	PeerBasePort   int            `json:"peer_base_port,omitempty"`
	ClientBasePort int            `json:"client_base_port,omitempty"`
	Members        []MemberPlan   `json:"members"`
	Timing         TimingDTO      `json:"timing"`
	Limits         LimitsDTO      `json:"limits"`
	Operational    OperationalDTO `json:"operational"`
	PlanDigest     string         `json:"plan_digest_sha256"`
}

// PlanOptions configures native cluster plan generation.
type PlanOptions struct {
	ClusterID      string // Optional explicit UUID (generated randomly once if omitted).
	PeerBasePort   int    // Default 17001 (uses p, p+1, p+2).
	ClientBasePort int    // Default 18001 (uses p, p+1, p+2).
	BindHost       string // Default "127.0.0.1".
	Timing         *TimingDTO
	Limits         *LimitsDTO
	Operational    *OperationalDTO
	Resume         bool
	// OnInitStage is an optional test-only checkpoint hook fired during InitWorkspace.
	OnInitStage func(stage string) error
}

// NewUUIDv4 generates a random RFC 4122 version-4 UUID string.
func NewUUIDv4() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", model.WrapError(model.ErrIO, model.CategoryStorage, "uuid", "failed reading randomness for UUID", err)
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%s-%s-%s-%s-%s",
		hex.EncodeToString(b[0:4]),
		hex.EncodeToString(b[4:6]),
		hex.EncodeToString(b[6:8]),
		hex.EncodeToString(b[8:10]),
		hex.EncodeToString(b[10:16])), nil
}

// ComputePlanDigest calculates the deterministic SHA-256 digest of p excluding PlanDigest itself.
func ComputePlanDigest(p Plan) (string, error) {
	p.PlanDigest = ""
	raw, err := json.Marshal(p)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

// NewNativePlan builds and validates a static 3-voter native loopback Plan without touching disk.
func NewNativePlan(workspaceDir string, opts PlanOptions) (Plan, error) {
	wsAbs, err := fsutil.CleanValidateDir(workspaceDir)
	if err != nil {
		return Plan{}, err
	}
	peerBase := opts.PeerBasePort
	if peerBase == 0 {
		peerBase = DefaultNativePeerBasePort
	}
	clientBase := opts.ClientBasePort
	if clientBase == 0 {
		clientBase = DefaultNativeClientBasePort
	}
	if peerBase < 1 || peerBase > 65533 {
		return Plan{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "peer_base_port",
			"peer base port %d out of range 1..65533 (needs 3 consecutive ports)", peerBase)
	}
	if clientBase < 1 || clientBase > 65533 {
		return Plan{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "client_base_port",
			"client base port %d out of range 1..65533 (needs 3 consecutive ports)", clientBase)
	}
	bindHost := strings.TrimSpace(opts.BindHost)
	if bindHost == "" {
		bindHost = "127.0.0.1"
	}
	ip := net.ParseIP(bindHost)
	if ip == nil {
		return Plan{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "bind_host",
			"bind host %q must be a literal IP address", bindHost)
	}
	if ip.IsUnspecified() {
		return Plan{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "bind_host",
			"wildcard bind host is prohibited in native loopback plan")
	}

	clusterID := strings.TrimSpace(opts.ClusterID)
	if clusterID == "" {
		clusterID, err = NewUUIDv4()
		if err != nil {
			return Plan{}, err
		}
	} else if _, perr := model.ParseClusterID(clusterID); perr != nil {
		return Plan{}, perr
	}
	wsID, err := NewUUIDv4()
	if err != nil {
		return Plan{}, err
	}

	timing := TimingDTO{
		HeartbeatMS:          config.DefaultHeartbeatMS,
		ElectionTimeoutMinMS: config.DefaultElectionTimeoutMinMS,
		ElectionTimeoutMaxMS: config.DefaultElectionTimeoutMaxMS,
	}
	if opts.Timing != nil {
		timing = *opts.Timing
	}
	lim := model.DefaultLimits()
	limits := LimitsDTO{
		MaxKeyBytes:      lim.MaxKeyBytes,
		MaxValueBytes:    lim.MaxValueBytes,
		MaxAssertions:    lim.MaxAssertions,
		MaxMutations:     lim.MaxMutations,
		MaxCommandBytes:  lim.MaxCommandBytes,
		MaxReadBatchKeys: lim.MaxReadBatchKeys,
		MaxScanKeys:      lim.MaxScanKeys,
	}
	if opts.Limits != nil {
		limits = *opts.Limits
	}
	ops := OperationalDTO{
		MaxHTTPBodyBytes:      config.DefaultMaxHTTPBodyBytes,
		MaxSnapshotChunkBytes: config.DefaultMaxSnapshotChunkBytes,
		MaxInflightProposals:  config.DefaultMaxInflightProposals,
	}
	if opts.Operational != nil {
		ops = *opts.Operational
	}

	p := Plan{
		SchemaVersion:  PlanSchemaVersion,
		DeploymentMode: "native",
		WorkspaceID:    wsID,
		ClusterID:      clusterID,
		SemanticsEpoch: int(raftstore.AppSemanticsEpoch8),
		PeerBasePort:   peerBase,
		ClientBasePort: clientBase,
		Timing:         timing,
		Limits:         limits,
		Operational:    ops,
		Members:        make([]MemberPlan, 3),
	}
	for i := 0; i < 3; i++ {
		nid := fmt.Sprintf("node-%d", i+1)
		p.Members[i] = MemberPlan{
			NodeID:     nid,
			PeerAddr:   net.JoinHostPort(bindHost, strconv.Itoa(peerBase+i)),
			ClientAddr: net.JoinHostPort(bindHost, strconv.Itoa(clientBase+i)),
			DataDir:    filepath.Join(wsAbs, DataDirName, nid),
			LogPath:    filepath.Join(wsAbs, LogsDirName, nid+".log"),
		}
	}
	dig, err := ComputePlanDigest(p)
	if err != nil {
		return Plan{}, err
	}
	p.PlanDigest = dig
	if _, err := ValidatePlan(wsAbs, p); err != nil {
		return Plan{}, err
	}
	return p, nil
}

// ValidatePlan performs pure nonmutating verification of a Plan, returning the
// equivalent canonical config.ClusterConfig without creating directories or sockets.
func ValidatePlan(workspaceDir string, p Plan) (config.ClusterConfig, error) {
	if p.SchemaVersion != PlanSchemaVersion {
		return config.ClusterConfig{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "schema_version",
			"unsupported cluster plan schema_version %d (want %d)", p.SchemaVersion, PlanSchemaVersion)
	}
	if p.DeploymentMode != "native" && p.DeploymentMode != "compose" {
		return config.ClusterConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "deployment_mode",
			"unsupported deployment_mode %q (want native or compose)", p.DeploymentMode)
	}
	if p.SemanticsEpoch != int(raftstore.AppSemanticsEpoch8) {
		return config.ClusterConfig{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "semantics_epoch",
			"plan semantics_epoch %d != required %d", p.SemanticsEpoch, raftstore.AppSemanticsEpoch8)
	}
	if _, err := model.ParseClusterID(p.ClusterID); err != nil {
		return config.ClusterConfig{}, err
	}
	if _, err := model.ParseClusterID(p.WorkspaceID); err != nil {
		return config.ClusterConfig{}, model.WrapError(model.ErrInvalidConfig, model.CategoryConfig, "workspace_id", "invalid workspace_id UUID", err)
	}
	wantDigest, err := ComputePlanDigest(p)
	if err != nil {
		return config.ClusterConfig{}, err
	}
	if p.PlanDigest != "" && p.PlanDigest != wantDigest {
		return config.ClusterConfig{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "plan_digest_sha256",
			"cluster plan digest mismatch (plan may have been modified)")
	}

	wsAbs := ""
	if workspaceDir != "" {
		wsAbs, err = fsutil.CleanValidateDir(workspaceDir)
		if err != nil {
			return config.ClusterConfig{}, err
		}
	}

	seenDirs := map[string]bool{}
	seenPeers := map[string]bool{}
	seenClients := map[string]bool{}
	var cfg config.ClusterConfig
	cfg.SchemaVersion = config.ConfigSchemaVersion
	cid, _ := model.ParseClusterID(p.ClusterID)
	cfg.ClusterID = cid
	cfg.Timing = config.TimingConfig{
		HeartbeatMS:          p.Timing.HeartbeatMS,
		ElectionTimeoutMinMS: p.Timing.ElectionTimeoutMinMS,
		ElectionTimeoutMaxMS: p.Timing.ElectionTimeoutMaxMS,
	}
	cfg.Limits = model.Limits{
		MaxKeyBytes:      p.Limits.MaxKeyBytes,
		MaxValueBytes:    p.Limits.MaxValueBytes,
		MaxAssertions:    p.Limits.MaxAssertions,
		MaxMutations:     p.Limits.MaxMutations,
		MaxCommandBytes:  p.Limits.MaxCommandBytes,
		MaxReadBatchKeys: p.Limits.MaxReadBatchKeys,
		MaxScanKeys:      p.Limits.MaxScanKeys,
	}
	cfg.Operational = config.OperationalConfig{
		MaxHTTPBodyBytes:      p.Operational.MaxHTTPBodyBytes,
		MaxSnapshotChunkBytes: p.Operational.MaxSnapshotChunkBytes,
		MaxInflightProposals:  p.Operational.MaxInflightProposals,
	}
	if len(p.Members) != 3 {
		return config.ClusterConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "members",
			"cluster plan requires exactly 3 members (got %d)", len(p.Members))
	}
	seenIDs := map[string]bool{}
	for i, m := range p.Members {
		if m.NodeID == "" || seenIDs[m.NodeID] {
			return config.ClusterConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "members.node_id",
				"empty or duplicate member node_id %q", m.NodeID)
		}
		seenIDs[m.NodeID] = true
		if seenPeers[m.PeerAddr] || seenClients[m.PeerAddr] {
			return config.ClusterConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "members.peer_addr",
				"duplicate or overlapping peer_addr %q", m.PeerAddr)
		}
		if seenClients[m.ClientAddr] || seenPeers[m.ClientAddr] {
			return config.ClusterConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "members.client_addr",
				"duplicate or overlapping client_addr %q", m.ClientAddr)
		}
		seenPeers[m.PeerAddr] = true
		seenClients[m.ClientAddr] = true

		dir := m.DataDir
		if dir == "" {
			return config.ClusterConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "members.data_dir",
				"member %q missing data_dir", m.NodeID)
		}
		if p.DeploymentMode == "native" {
			if !filepath.IsAbs(dir) && wsAbs != "" {
				dir = filepath.Join(wsAbs, dir)
			}
			cleanDir, derr := fsutil.CleanValidateDir(dir)
			if derr != nil {
				return config.ClusterConfig{}, derr
			}
			// Canonicalize via EvalSymlinks if the directory (or parent) exists to reject alias/symlink duplicates.
			canonDir := cleanDir
			if info, serr := os.Lstat(cleanDir); serr == nil {
				if info.Mode()&os.ModeSymlink != 0 {
					return config.ClusterConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "members.data_dir",
						"member %q data_dir must not be a symlink", m.NodeID)
				}
				if ev, everr := filepath.EvalSymlinks(cleanDir); everr == nil {
					canonDir = ev
				}
			}
			normKey := strings.ToLower(filepath.Clean(canonDir))
			if seenDirs[normKey] {
				return config.ClusterConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "members.data_dir",
					"duplicate or aliased data_dir for member %q", m.NodeID)
			}
			seenDirs[normKey] = true
			dir = cleanDir
		}
		cfg.Members[i] = config.MemberConfig{
			NodeID:     m.NodeID,
			PeerAddr:   m.PeerAddr,
			ClientAddr: m.ClientAddr,
			DataDir:    dir,
		}
	}

	// Validate timing & limits via the canonical Phase 01 validator.
	rawJSON := ClusterConfigJSON(cfg)
	validated, verr := config.ParseBytes(rawJSON, wsAbs)
	if verr != nil {
		return config.ClusterConfig{}, verr
	}
	return validated, nil
}

// ClusterConfigJSON encodes cfg strictly matching configs/cluster.local.example.json schema v1.
func ClusterConfigJSON(cfg config.ClusterConfig) []byte {
	type memJSON struct {
		NodeID     string `json:"node_id"`
		PeerAddr   string `json:"peer_addr"`
		ClientAddr string `json:"client_addr"`
		DataDir    string `json:"data_dir"`
	}
	type cfgJSON struct {
		SchemaVersion int            `json:"schema_version"`
		ClusterID     string         `json:"cluster_id"`
		Members       []memJSON      `json:"members"`
		Timing        TimingDTO      `json:"timing"`
		Limits        LimitsDTO      `json:"limits"`
		Operational   OperationalDTO `json:"operational"`
	}
	mems := make([]memJSON, len(cfg.Members))
	for i, m := range cfg.Members {
		mems[i] = memJSON{
			NodeID:     m.NodeID,
			PeerAddr:   m.PeerAddr,
			ClientAddr: m.ClientAddr,
			DataDir:    m.DataDir,
		}
	}
	out := cfgJSON{
		SchemaVersion: cfg.SchemaVersion,
		ClusterID:     cfg.ClusterID.String(),
		Members:       mems,
		Timing: TimingDTO{
			HeartbeatMS:          cfg.Timing.HeartbeatMS,
			ElectionTimeoutMinMS: cfg.Timing.ElectionTimeoutMinMS,
			ElectionTimeoutMaxMS: cfg.Timing.ElectionTimeoutMaxMS,
		},
		Limits: LimitsDTO{
			MaxKeyBytes:      cfg.Limits.MaxKeyBytes,
			MaxValueBytes:    cfg.Limits.MaxValueBytes,
			MaxAssertions:    cfg.Limits.MaxAssertions,
			MaxMutations:     cfg.Limits.MaxMutations,
			MaxCommandBytes:  cfg.Limits.MaxCommandBytes,
			MaxReadBatchKeys: cfg.Limits.MaxReadBatchKeys,
			MaxScanKeys:      cfg.Limits.MaxScanKeys,
		},
		Operational: OperationalDTO{
			MaxHTTPBodyBytes:      cfg.Operational.MaxHTTPBodyBytes,
			MaxSnapshotChunkBytes: cfg.Operational.MaxSnapshotChunkBytes,
			MaxInflightProposals:  cfg.Operational.MaxInflightProposals,
		},
	}
	b, _ := json.MarshalIndent(out, "", "  ")
	return append(b, '\n')
}

// LoadPlan reads and validates <workspaceDir>/plan.json without mutating disk.
func LoadPlan(workspaceDir string) (Plan, config.ClusterConfig, error) {
	wsAbs, err := fsutil.CleanValidateDir(workspaceDir)
	if err != nil {
		return Plan{}, config.ClusterConfig{}, err
	}
	path := filepath.Join(wsAbs, PlanFileName)
	info, err := os.Lstat(path)
	if err != nil {
		return Plan{}, config.ClusterConfig{}, model.WrapError(model.ErrNotFound, model.CategoryStorage, "plan.json",
			"cluster plan.json not found (run `veritycluster init` first)", err)
	}
	if !info.Mode().IsRegular() || info.Size() > config.MaxConfigFileBytes {
		return Plan{}, config.ClusterConfig{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "plan.json",
			"plan.json must be a bounded regular non-symlink file")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return Plan{}, config.ClusterConfig{}, model.WrapError(model.ErrIO, model.CategoryStorage, "plan.json", "failed reading plan.json", err)
	}
	var p Plan
	if err := config.DecodeStrictJSONObject(raw, &p, model.ErrInvalidConfig, model.CategoryConfig); err != nil {
		return Plan{}, config.ClusterConfig{}, err
	}
	if p.PlanDigest == "" {
		return Plan{}, config.ClusterConfig{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "plan.json", "plan.json missing plan_digest_sha256")
	}
	cfg, err := ValidatePlan(wsAbs, p)
	if err != nil {
		return Plan{}, config.ClusterConfig{}, err
	}
	return p, cfg, nil
}
