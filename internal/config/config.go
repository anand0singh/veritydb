// Package config implements strict, nonmutating static JSON parsing and
// validation for VerityDB's three-voter cluster configuration.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"time"

	"veritydb/internal/model"
)

const (
	// ConfigSchemaVersion is the only configuration schema supported in Phase 01.
	ConfigSchemaVersion = 1
	// MaxConfigFileBytes bounds config files before buffering into memory.
	MaxConfigFileBytes = 1048576 // 1 MiB
	// ExpectedVoterCount is fixed at 3 static voters in v1.
	ExpectedVoterCount = 3

	// Reference timing defaults and bounds (milliseconds).
	DefaultHeartbeatMS          int64 = 75
	DefaultElectionTimeoutMinMS int64 = 350
	DefaultElectionTimeoutMaxMS int64 = 650
	MaxHeartbeatMS              int64 = 60000
	MaxElectionTimeoutMinMS     int64 = 300000
	MaxElectionTimeoutMaxMS     int64 = 600000

	// Reference operational defaults and bounds.
	DefaultMaxHTTPBodyBytes      = 2097152 // 2 MiB
	DefaultMaxSnapshotChunkBytes = 4194304 // 4 MiB
	DefaultMaxInflightProposals  = 256
	HardMaxHTTPBodyBytes         = 33554432 // 32 MiB
	HardMaxSnapshotChunkBytes    = 67108864 // 64 MiB
	HardMaxInflightProposals     = 16384
)

// ClusterConfig is the normalized, immutable static configuration for a cluster.
type ClusterConfig struct {
	SchemaVersion int
	ClusterID     model.ClusterID
	Members       [ExpectedVoterCount]MemberConfig
	Timing        TimingConfig
	Limits        model.Limits
	Operational   OperationalConfig
	Transport     TransportConfig
}

// MemberConfig defines one static voting member.
type MemberConfig struct {
	NodeID     string
	PeerAddr   string
	ClientAddr string
	DataDir    string
}

// TimingConfig holds consensus liveness timings in milliseconds.
type TimingConfig struct {
	HeartbeatMS          int64
	ElectionTimeoutMinMS int64
	ElectionTimeoutMaxMS int64
}

// Heartbeat returns HeartbeatMS as time.Duration.
func (t TimingConfig) Heartbeat() time.Duration {
	return time.Duration(t.HeartbeatMS) * time.Millisecond
}

// ElectionTimeoutMin returns ElectionTimeoutMinMS as time.Duration.
func (t TimingConfig) ElectionTimeoutMin() time.Duration {
	return time.Duration(t.ElectionTimeoutMinMS) * time.Millisecond
}

// ElectionTimeoutMax returns ElectionTimeoutMaxMS as time.Duration.
func (t TimingConfig) ElectionTimeoutMax() time.Duration {
	return time.Duration(t.ElectionTimeoutMaxMS) * time.Millisecond
}

// OperationalConfig defines node-local resource bounds.
type OperationalConfig struct {
	MaxHTTPBodyBytes      int
	MaxSnapshotChunkBytes int
	MaxInflightProposals  int
}

// MemberByNodeID looks up a member by exact node ID without mutating state.
func (c ClusterConfig) MemberByNodeID(nodeID string) (MemberConfig, bool) {
	for _, m := range c.Members {
		if m.NodeID == nodeID {
			return m, true
		}
	}
	return MemberConfig{}, false
}

// LoadFile reads, bounds-checks, parses, and statically validates a JSON config file.
// It never creates directories, opens listeners, or resolves DNS.
func LoadFile(path string) (ClusterConfig, error) {
	if strings.TrimSpace(path) == "" {
		return ClusterConfig{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "config_path", "config file path must not be empty")
	}
	f, err := os.Open(path)
	if err != nil {
		return ClusterConfig{}, model.WrapError(model.ErrIO, model.CategoryStorage, "config_path",
			fmt.Sprintf("cannot open configuration file %q", filepath.Base(path)), err)
	}
	defer f.Close()

	limited := io.LimitReader(f, MaxConfigFileBytes+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		return ClusterConfig{}, model.WrapError(model.ErrIO, model.CategoryStorage, "config_path",
			"failed reading configuration file", err)
	}
	if len(data) > MaxConfigFileBytes {
		return ClusterConfig{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "config_file",
			"configuration file exceeds maximum %d bytes", MaxConfigFileBytes)
	}

	absPath, err := filepath.Abs(path)
	if err != nil {
		return ClusterConfig{}, model.WrapError(model.ErrIO, model.CategoryStorage, "config_path",
			"failed resolving configuration directory", err)
	}
	return ParseBytes(data, filepath.Dir(absPath))
}

// raw wire structs use pointers so omitted fields can be distinguished from explicit zeros.
type rawClusterConfig struct {
	SchemaVersion *int                  `json:"schema_version"`
	ClusterID     *string               `json:"cluster_id"`
	Members       []rawMemberConfig     `json:"members"`
	Timing        *rawTimingConfig      `json:"timing"`
	Limits        *rawLimitsConfig      `json:"limits"`
	Operational   *rawOperationalConfig `json:"operational"`
	Transport     *rawTransportConfig   `json:"transport"`
}

type rawMemberConfig struct {
	NodeID     *string `json:"node_id"`
	PeerAddr   *string `json:"peer_addr"`
	ClientAddr *string `json:"client_addr"`
	DataDir    *string `json:"data_dir"`
}

type rawTimingConfig struct {
	HeartbeatMS          *int64 `json:"heartbeat_ms"`
	ElectionTimeoutMinMS *int64 `json:"election_timeout_min_ms"`
	ElectionTimeoutMaxMS *int64 `json:"election_timeout_max_ms"`
}

type rawLimitsConfig struct {
	MaxKeyBytes      *int `json:"max_key_bytes"`
	MaxValueBytes    *int `json:"max_value_bytes"`
	MaxAssertions    *int `json:"max_assertions"`
	MaxMutations     *int `json:"max_mutations"`
	MaxCommandBytes  *int `json:"max_command_bytes"`
	MaxReadBatchKeys *int `json:"max_read_batch_keys"`
	MaxScanKeys      *int `json:"max_scan_keys"`
}

type rawOperationalConfig struct {
	MaxHTTPBodyBytes      *int `json:"max_http_body_bytes"`
	MaxSnapshotChunkBytes *int `json:"max_snapshot_chunk_bytes"`
	MaxInflightProposals  *int `json:"max_inflight_proposals"`
}

// ParseBytes strictly decodes JSON bytes and validates all cluster config invariants.
// Relative member data_dir entries are normalized against baseDir.
func ParseBytes(data []byte, baseDir string) (ClusterConfig, error) {
	if len(data) > MaxConfigFileBytes {
		return ClusterConfig{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "config_file",
			"configuration input %d bytes exceeds limit %d", len(data), MaxConfigFileBytes)
	}
	var raw rawClusterConfig
	if err := DecodeStrictJSONObject(data, &raw, model.ErrInvalidConfig, model.CategoryConfig); err != nil {
		return ClusterConfig{}, err
	}
	return normalizeAndValidate(raw, baseDir)
}

// DecodeStrictJSONObject verifies strict JSON object structure (no nulls, no duplicate keys,
// depth <= 16, no trailing tokens) AND enforces exact case-sensitive struct field tag matching
// before decoding into dst, defeating encoding/json's case-insensitive fallback.
func DecodeStrictJSONObject(data []byte, dst any, errCode model.ErrorCode, errCat model.ErrorCategory) error {
	if err := validateStrictJSONObjectWithCode(data, errCode, errCat); err != nil {
		return err
	}
	dstType := reflect.TypeOf(dst)
	if dstType == nil || dstType.Kind() != reflect.Ptr || dstType.Elem().Kind() != reflect.Struct {
		return model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "json",
			"DecodeStrictJSONObject target must be a pointer to struct")
	}
	exactDec := json.NewDecoder(bytes.NewReader(data))
	exactDec.UseNumber()
	if err := validateExactStructSchema(exactDec, dstType.Elem(), "", errCode, errCat); err != nil {
		return err
	}

	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return model.WrapError(errCode, errCat, "json", "strict JSON decoding failed", err)
	}
	var extra any
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		return model.NewError(errCode, errCat, "json", "unexpected trailing tokens after root JSON object")
	}
	return nil
}

func validateExactStructSchema(dec *json.Decoder, t reflect.Type, path string, errCode model.ErrorCode, errCat model.ErrorCategory) error {
	for t.Kind() == reflect.Ptr {
		t = t.Elem()
	}
	loc := path
	if loc == "" {
		loc = "json"
	}
	switch t.Kind() {
	case reflect.Struct:
		tok, err := dec.Token()
		if err != nil {
			return model.WrapError(errCode, errCat, loc, "malformed JSON object", err)
		}
		if delim, ok := tok.(json.Delim); !ok || delim != '{' {
			return model.FormatCodedError(errCode, errCat, loc, "expected JSON object, got %v", tok)
		}
		fields := exactStructJSONFields(t)
		for dec.More() {
			kTok, err := dec.Token()
			if err != nil {
				return model.WrapError(errCode, errCat, loc, "malformed JSON object key", err)
			}
			kStr, ok := kTok.(string)
			if !ok {
				return model.NewError(errCode, errCat, loc, "expected JSON object key string")
			}
			nextPath := kStr
			if path != "" {
				nextPath = path + "." + kStr
			}
			ft, allowed := fields[kStr]
			if !allowed {
				return model.FormatCodedError(errCode, errCat, nextPath, "unknown or non-exact JSON field %q", kStr)
			}
			if err := validateExactStructSchema(dec, ft, nextPath, errCode, errCat); err != nil {
				return err
			}
		}
		endTok, err := dec.Token()
		if err != nil {
			return model.WrapError(errCode, errCat, loc, "expected closing '}' for JSON object", err)
		}
		if delim, ok := endTok.(json.Delim); !ok || delim != '}' {
			return model.NewError(errCode, errCat, loc, "mismatched closing token for JSON object")
		}
		return nil

	case reflect.Slice:
		tok, err := dec.Token()
		if err != nil {
			return model.WrapError(errCode, errCat, loc, "malformed JSON array", err)
		}
		if delim, ok := tok.(json.Delim); !ok || delim != '[' {
			return model.FormatCodedError(errCode, errCat, loc, "expected JSON array, got %v", tok)
		}
		for idx := 0; dec.More(); idx++ {
			elemPath := fmt.Sprintf("%s[%d]", loc, idx)
			if err := validateExactStructSchema(dec, t.Elem(), elemPath, errCode, errCat); err != nil {
				return err
			}
		}
		endTok, err := dec.Token()
		if err != nil {
			return model.WrapError(errCode, errCat, loc, "expected closing ']' for JSON array", err)
		}
		if delim, ok := endTok.(json.Delim); !ok || delim != ']' {
			return model.NewError(errCode, errCat, loc, "mismatched closing token for JSON array")
		}
		return nil

	default:
		tok, err := dec.Token()
		if err != nil {
			return model.WrapError(errCode, errCat, loc, "malformed JSON scalar", err)
		}
		if _, isDelim := tok.(json.Delim); isDelim {
			return model.FormatCodedError(errCode, errCat, loc, "expected scalar JSON value, got %v", tok)
		}
		return nil
	}
}

func exactStructJSONFields(t reflect.Type) map[string]reflect.Type {
	out := make(map[string]reflect.Type, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		f := t.Field(i)
		if f.PkgPath != "" {
			continue
		}
		tag := f.Tag.Get("json")
		if tag == "-" {
			continue
		}
		name, _, _ := strings.Cut(tag, ",")
		if name == "" {
			name = f.Name
		}
		out[name] = f.Type
	}
	return out
}

// validateStrictJSONStructure checks that data is a single top-level JSON object
// without duplicate keys at any depth, without explicit null literals, and within
// bounded nesting depth.
// ValidateStrictJSONObject verifies that data is a single root JSON object without
// duplicate keys at any depth, explicit null literals, nesting depth > 16, or trailing tokens.
func ValidateStrictJSONObject(data []byte, errCode model.ErrorCode, errCat model.ErrorCategory) error {
	return validateStrictJSONObjectWithCode(data, errCode, errCat)
}

func validateStrictJSONStructure(data []byte) error {
	return validateStrictJSONObjectWithCode(data, model.ErrInvalidConfig, model.CategoryConfig)
}

func validateStrictJSONObjectWithCode(data []byte, errCode model.ErrorCode, errCat model.ErrorCategory) error {
	const maxDepth = 16
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.UseNumber()

	tok, err := dec.Token()
	if err != nil {
		return model.WrapError(errCode, errCat, "json", "invalid JSON syntax", err)
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return model.NewError(errCode, errCat, "json", "root JSON value must be an object")
	}
	if err := walkJSONObjectWithCode(dec, 1, maxDepth, errCode, errCat); err != nil {
		return err
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return model.NewError(errCode, errCat, "json",
			"unexpected trailing content after root JSON object")
	}
	return nil
}

func walkJSONObjectWithCode(dec *json.Decoder, depth, maxDepth int, errCode model.ErrorCode, errCat model.ErrorCategory) error {
	if depth > maxDepth {
		return model.FormatCodedError(model.ErrLimitExceeded, errCat, "json",
			"JSON nesting depth exceeds %d", maxDepth)
	}
	seen := make(map[string]struct{})
	for {
		tok, err := dec.Token()
		if err != nil {
			return model.WrapError(errCode, errCat, "json", "malformed JSON object", err)
		}
		if d, ok := tok.(json.Delim); ok && d == '}' {
			return nil
		}
		key, ok := tok.(string)
		if !ok {
			return model.NewError(errCode, errCat, "json", "expected JSON object key")
		}
		if _, dup := seen[key]; dup {
			return model.FormatCodedError(errCode, errCat, "json",
				"duplicate JSON key %q", key)
		}
		seen[key] = struct{}{}

		if err := walkJSONValueWithCode(dec, key, depth+1, maxDepth, errCode, errCat); err != nil {
			return err
		}
	}
}

func walkJSONArrayWithCode(dec *json.Decoder, field string, depth, maxDepth int, errCode model.ErrorCode, errCat model.ErrorCategory) error {
	if depth > maxDepth {
		return model.FormatCodedError(model.ErrLimitExceeded, errCat, "json",
			"JSON nesting depth exceeds %d", maxDepth)
	}
	for {
		tok, err := dec.Token()
		if err != nil {
			return model.WrapError(errCode, errCat, "json", "malformed JSON array", err)
		}
		if d, ok := tok.(json.Delim); ok && d == ']' {
			return nil
		}
		if err := walkJSONTokenValueWithCode(dec, tok, field, depth+1, maxDepth, errCode, errCat); err != nil {
			return err
		}
	}
}

func walkJSONValueWithCode(dec *json.Decoder, field string, depth, maxDepth int, errCode model.ErrorCode, errCat model.ErrorCategory) error {
	tok, err := dec.Token()
	if err != nil {
		return model.WrapError(errCode, errCat, field, "malformed JSON value", err)
	}
	return walkJSONTokenValueWithCode(dec, tok, field, depth, maxDepth, errCode, errCat)
}

func walkJSONTokenValueWithCode(dec *json.Decoder, tok json.Token, field string, depth, maxDepth int, errCode model.ErrorCode, errCat model.ErrorCategory) error {
	if tok == nil {
		return model.FormatCodedError(errCode, errCat, field,
			"explicit null value is prohibited for %q", field)
	}
	if d, ok := tok.(json.Delim); ok {
		switch d {
		case '{':
			return walkJSONObjectWithCode(dec, depth, maxDepth, errCode, errCat)
		case '[':
			return walkJSONArrayWithCode(dec, field, depth, maxDepth, errCode, errCat)
		default:
			return model.NewError(errCode, errCat, field, "unexpected JSON delimiter")
		}
	}
	return nil
}

func normalizeAndValidate(raw rawClusterConfig, baseDir string) (ClusterConfig, error) {
	if raw.SchemaVersion == nil {
		return ClusterConfig{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "schema_version", "schema_version is required")
	}
	if *raw.SchemaVersion != ConfigSchemaVersion {
		return ClusterConfig{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "schema_version",
			"unsupported schema_version %d (supported: %d)", *raw.SchemaVersion, ConfigSchemaVersion)
	}

	if raw.ClusterID == nil {
		return ClusterConfig{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "cluster_id", "cluster_id is required")
	}
	clusterID, err := model.ParseClusterID(*raw.ClusterID)
	if err != nil {
		return ClusterConfig{}, err
	}

	if len(raw.Members) != ExpectedVoterCount {
		return ClusterConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "members",
			"cluster must define exactly %d static voting members, got %d", ExpectedVoterCount, len(raw.Members))
	}

	if strings.TrimSpace(baseDir) == "" {
		baseDir = "."
	}
	absBase, err := filepath.Abs(baseDir)
	if err != nil {
		return ClusterConfig{}, model.WrapError(model.ErrIO, model.CategoryStorage, "base_dir",
			"cannot resolve configuration base directory", err)
	}

	var members [ExpectedVoterCount]MemberConfig
	seenNodeIDs := make(map[string]int, ExpectedVoterCount)
	seenEndpoints := make(map[string]string, ExpectedVoterCount*2)
	seenDirs := make(map[string]int, ExpectedVoterCount)

	for i, rm := range raw.Members {
		prefix := fmt.Sprintf("members[%d]", i)
		if rm.NodeID == nil {
			return ClusterConfig{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, prefix+".node_id", "node_id is required")
		}
		if err := validateNodeID(prefix+".node_id", *rm.NodeID); err != nil {
			return ClusterConfig{}, err
		}
		if prev, dup := seenNodeIDs[*rm.NodeID]; dup {
			return ClusterConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, prefix+".node_id",
				"duplicate node_id %q (already used at members[%d])", *rm.NodeID, prev)
		}
		seenNodeIDs[*rm.NodeID] = i

		if rm.PeerAddr == nil {
			return ClusterConfig{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, prefix+".peer_addr", "peer_addr is required")
		}
		peerAddr, err := normalizeEndpoint(prefix+".peer_addr", *rm.PeerAddr, true)
		if err != nil {
			return ClusterConfig{}, err
		}
		if prevField, dup := seenEndpoints[peerAddr]; dup {
			return ClusterConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, prefix+".peer_addr",
				"endpoint %q collides with %s", peerAddr, prevField)
		}
		seenEndpoints[peerAddr] = prefix + ".peer_addr"

		if rm.ClientAddr == nil {
			return ClusterConfig{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, prefix+".client_addr", "client_addr is required")
		}
		clientAddr, err := normalizeEndpoint(prefix+".client_addr", *rm.ClientAddr, false)
		if err != nil {
			return ClusterConfig{}, err
		}
		if prevField, dup := seenEndpoints[clientAddr]; dup {
			return ClusterConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, prefix+".client_addr",
				"endpoint %q collides with %s", clientAddr, prevField)
		}
		seenEndpoints[clientAddr] = prefix + ".client_addr"

		if rm.DataDir == nil {
			return ClusterConfig{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, prefix+".data_dir", "data_dir is required")
		}
		dataDir, dirKey, err := normalizeDataDir(prefix+".data_dir", *rm.DataDir, absBase)
		if err != nil {
			return ClusterConfig{}, err
		}
		if prev, dup := seenDirs[dirKey]; dup {
			return ClusterConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, prefix+".data_dir",
				"data_dir %q collides lexically with members[%d]", dataDir, prev)
		}
		seenDirs[dirKey] = i

		members[i] = MemberConfig{
			NodeID:     *rm.NodeID,
			PeerAddr:   peerAddr,
			ClientAddr: clientAddr,
			DataDir:    dataDir,
		}
	}

	timing, err := resolveAndValidateTiming(raw.Timing)
	if err != nil {
		return ClusterConfig{}, err
	}
	limits, err := resolveAndValidateLimits(raw.Limits)
	if err != nil {
		return ClusterConfig{}, err
	}
	op, err := resolveAndValidateOperational(raw.Operational, limits)
	if err != nil {
		return ClusterConfig{}, err
	}
	tr, err := resolveAndValidateTransport(raw.Transport, limits, op)
	if err != nil {
		return ClusterConfig{}, err
	}

	return ClusterConfig{
		SchemaVersion: ConfigSchemaVersion,
		ClusterID:     clusterID,
		Members:       members,
		Timing:        timing,
		Limits:        limits,
		Operational:   op,
		Transport:     tr,
	}, nil
}

func validateNodeID(field, id string) error {
	if err := model.ValidateNodeID(id); err != nil {
		var ce *model.CodedError
		if errors.As(err, &ce) && ce != nil {
			return model.NewError(ce.Code, ce.Category, field, ce.Message)
		}
		return err
	}
	return nil
}

func normalizeEndpoint(field, raw string, rejectWildcard bool) (string, error) {
	if raw == "" {
		return "", model.NewError(model.ErrInvalidConfig, model.CategoryConfig, field, "endpoint must not be empty")
	}
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if c <= 0x20 || c == 0x7f {
			return "", model.NewError(model.ErrInvalidConfig, model.CategoryConfig, field, "endpoint must not contain whitespace or control characters")
		}
		if c == '@' || c == '/' || c == '?' || c == '#' || c == '\\' || c == '%' {
			return "", model.NewError(model.ErrInvalidConfig, model.CategoryConfig, field, "endpoint must not contain URI userinfo, path, query, fragment, or zone delimiters")
		}
	}
	if strings.Contains(raw, "://") {
		return "", model.NewError(model.ErrInvalidConfig, model.CategoryConfig, field, "endpoint must be host:port without URI scheme")
	}
	host, portStr, err := net.SplitHostPort(raw)
	if err != nil {
		return "", model.WrapError(model.ErrInvalidConfig, model.CategoryConfig, field, "invalid host:port syntax", err)
	}
	if host == "" {
		return "", model.NewError(model.ErrInvalidConfig, model.CategoryConfig, field, "endpoint host must not be empty")
	}
	if portStr == "" || portStr[0] == '0' {
		return "", model.NewError(model.ErrInvalidConfig, model.CategoryConfig, field, "endpoint port must be a canonical nonzero decimal integer")
	}
	for i := 0; i < len(portStr); i++ {
		if portStr[i] < '0' || portStr[i] > '9' {
			return "", model.NewError(model.ErrInvalidConfig, model.CategoryConfig, field, "endpoint port must be unsigned decimal digits")
		}
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port < 1 || port > 65535 {
		return "", model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, field,
			"endpoint port must be in 1..65535, got %q", portStr)
	}

	normHost := strings.ToLower(host)
	if ip := net.ParseIP(host); ip != nil {
		if rejectWildcard && ip.IsUnspecified() {
			return "", model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, field,
				"peer endpoint host %q must be routable, not wildcard", host)
		}
		normHost = ip.String()
	} else {
		if rejectWildcard && normHost == "*" {
			return "", model.NewError(model.ErrInvalidConfig, model.CategoryConfig, field,
				"peer endpoint host must not be wildcard '*'")
		}
		if err := validateCanonicalHostname(field, normHost); err != nil {
			return "", err
		}
	}

	return net.JoinHostPort(normHost, strconv.Itoa(port)), nil
}

func validateCanonicalHostname(field, host string) error {
	if len(host) == 0 || len(host) > 253 {
		return model.NewError(model.ErrInvalidConfig, model.CategoryConfig, field, "endpoint hostname length must be 1..253")
	}
	if host[0] == '.' || host[len(host)-1] == '.' {
		return model.NewError(model.ErrInvalidConfig, model.CategoryConfig, field, "endpoint hostname must not have leading or trailing dot")
	}
	labels := strings.Split(host, ".")
	for _, lbl := range labels {
		if len(lbl) == 0 || len(lbl) > 63 {
			return model.NewError(model.ErrInvalidConfig, model.CategoryConfig, field, "endpoint hostname label must be 1..63 bytes")
		}
		if lbl[0] == '-' || lbl[len(lbl)-1] == '-' {
			return model.NewError(model.ErrInvalidConfig, model.CategoryConfig, field, "endpoint hostname label must not begin or end with '-'")
		}
		for i := 0; i < len(lbl); i++ {
			c := lbl[i]
			if !((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-') {
				return model.NewError(model.ErrInvalidConfig, model.CategoryConfig, field, "endpoint hostname contains invalid characters")
			}
		}
	}
	return nil
}

func normalizeDataDir(field, raw, absBase string) (string, string, error) {
	if strings.TrimSpace(raw) == "" {
		return "", "", model.NewError(model.ErrInvalidConfig, model.CategoryConfig, field, "data_dir must not be empty")
	}
	if strings.ContainsRune(raw, '\x00') {
		return "", "", model.NewError(model.ErrInvalidConfig, model.CategoryConfig, field, "data_dir must not contain NUL byte")
	}
	if vol := filepath.VolumeName(raw); vol != "" && !filepath.IsAbs(raw) {
		return "", "", model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, field,
			"data_dir %q must not be a drive-relative path", raw)
	}
	var joined string
	if filepath.IsAbs(raw) {
		joined = filepath.Clean(raw)
	} else {
		joined = filepath.Clean(filepath.Join(absBase, raw))
	}
	if isRootLikePath(joined) {
		return "", "", model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, field,
			"data_dir %q must not target filesystem root", joined)
	}
	key := joined
	if runtime.GOOS == "windows" {
		key = strings.ToLower(joined)
	}
	return joined, key, nil
}

func isRootLikePath(cleaned string) bool {
	if cleaned == "/" || cleaned == `\` {
		return true
	}
	vol := filepath.VolumeName(cleaned)
	if vol != "" {
		rest := cleaned[len(vol):]
		if rest == "" || rest == `/` || rest == `\` {
			return true
		}
	}
	return false
}

func resolveAndValidateTiming(rt *rawTimingConfig) (TimingConfig, error) {
	t := TimingConfig{
		HeartbeatMS:          DefaultHeartbeatMS,
		ElectionTimeoutMinMS: DefaultElectionTimeoutMinMS,
		ElectionTimeoutMaxMS: DefaultElectionTimeoutMaxMS,
	}
	if rt != nil {
		if rt.HeartbeatMS != nil {
			t.HeartbeatMS = *rt.HeartbeatMS
		}
		if rt.ElectionTimeoutMinMS != nil {
			t.ElectionTimeoutMinMS = *rt.ElectionTimeoutMinMS
		}
		if rt.ElectionTimeoutMaxMS != nil {
			t.ElectionTimeoutMaxMS = *rt.ElectionTimeoutMaxMS
		}
	}
	maxDurationMS := math.MaxInt64 / int64(time.Millisecond)
	if t.HeartbeatMS < 1 || t.HeartbeatMS > MaxHeartbeatMS || t.HeartbeatMS > maxDurationMS {
		return TimingConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "timing.heartbeat_ms",
			"must be between 1 and %d, got %d", MaxHeartbeatMS, t.HeartbeatMS)
	}
	if t.HeartbeatMS > math.MaxInt64/3 {
		return TimingConfig{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "timing.heartbeat_ms",
			"heartbeat_ms overflows minimum election multiplier")
	}
	minAllowedElection := t.HeartbeatMS * 3
	if t.ElectionTimeoutMinMS < minAllowedElection || t.ElectionTimeoutMinMS > MaxElectionTimeoutMinMS || t.ElectionTimeoutMinMS > maxDurationMS {
		return TimingConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "timing.election_timeout_min_ms",
			"must be between %d (3 * heartbeat_ms) and %d, got %d", minAllowedElection, MaxElectionTimeoutMinMS, t.ElectionTimeoutMinMS)
	}
	if t.ElectionTimeoutMaxMS <= t.ElectionTimeoutMinMS || t.ElectionTimeoutMaxMS > MaxElectionTimeoutMaxMS || t.ElectionTimeoutMaxMS > maxDurationMS {
		return TimingConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "timing.election_timeout_max_ms",
			"must be > election_timeout_min_ms (%d) and <= %d, got %d", t.ElectionTimeoutMinMS, MaxElectionTimeoutMaxMS, t.ElectionTimeoutMaxMS)
	}
	return t, nil
}

func resolveAndValidateLimits(rl *rawLimitsConfig) (model.Limits, error) {
	l := model.DefaultLimits()
	if rl != nil {
		if rl.MaxKeyBytes != nil {
			l.MaxKeyBytes = *rl.MaxKeyBytes
		}
		if rl.MaxValueBytes != nil {
			l.MaxValueBytes = *rl.MaxValueBytes
		}
		if rl.MaxAssertions != nil {
			l.MaxAssertions = *rl.MaxAssertions
		}
		if rl.MaxMutations != nil {
			l.MaxMutations = *rl.MaxMutations
		}
		if rl.MaxCommandBytes != nil {
			l.MaxCommandBytes = *rl.MaxCommandBytes
		}
		if rl.MaxReadBatchKeys != nil {
			l.MaxReadBatchKeys = *rl.MaxReadBatchKeys
		}
		if rl.MaxScanKeys != nil {
			l.MaxScanKeys = *rl.MaxScanKeys
		}
	}
	if err := l.Validate(); err != nil {
		return model.Limits{}, err
	}
	return l, nil
}

func resolveAndValidateOperational(ro *rawOperationalConfig, limits model.Limits) (OperationalConfig, error) {
	op := OperationalConfig{
		MaxHTTPBodyBytes:      DefaultMaxHTTPBodyBytes,
		MaxSnapshotChunkBytes: DefaultMaxSnapshotChunkBytes,
		MaxInflightProposals:  DefaultMaxInflightProposals,
	}
	if ro != nil {
		if ro.MaxHTTPBodyBytes != nil {
			op.MaxHTTPBodyBytes = *ro.MaxHTTPBodyBytes
		}
		if ro.MaxSnapshotChunkBytes != nil {
			op.MaxSnapshotChunkBytes = *ro.MaxSnapshotChunkBytes
		}
		if ro.MaxInflightProposals != nil {
			op.MaxInflightProposals = *ro.MaxInflightProposals
		}
	}

	// Overflow-safe base64 expansion check: ceil(MaxCommandBytes/3)*4 + 4096 envelope overhead.
	cmdU := uint64(limits.MaxCommandBytes)
	minHTTP := ((cmdU+2)/3)*4 + 4096
	if op.MaxHTTPBodyBytes < 1 || uint64(op.MaxHTTPBodyBytes) < minHTTP || op.MaxHTTPBodyBytes > HardMaxHTTPBodyBytes {
		return OperationalConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "operational.max_http_body_bytes",
			"must be between %d (base64 command expansion + overhead) and %d, got %d", minHTTP, HardMaxHTTPBodyBytes, op.MaxHTTPBodyBytes)
	}
	if op.MaxSnapshotChunkBytes < 4096 || op.MaxSnapshotChunkBytes > HardMaxSnapshotChunkBytes {
		return OperationalConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "operational.max_snapshot_chunk_bytes",
			"must be between 4096 and %d, got %d", HardMaxSnapshotChunkBytes, op.MaxSnapshotChunkBytes)
	}
	if op.MaxInflightProposals < 1 || op.MaxInflightProposals > HardMaxInflightProposals {
		return OperationalConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "operational.max_inflight_proposals",
			"must be between 1 and %d, got %d", HardMaxInflightProposals, op.MaxInflightProposals)
	}
	return op, nil
}
