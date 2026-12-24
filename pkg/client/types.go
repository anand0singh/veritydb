// Package client provides VerityDB's public Go SDK for building canonical
// transactions, managing durable crash-safe client sessions (VDBCLI08),
// executing bounded leader-discovering retries, and issuing consistent reads
// (LINEARIZABLE, AT_VERSION, and LOCAL) over the public HTTP API.
//
// All exported signatures use only standard-library types and types declared
// in this package; external Go modules can import veritydb/pkg/client without
// importing any internal/* package.
package client

import (
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
)

const (
	// SemanticsEpoch8 identifies the Phase 08+ deduplicating state-machine epoch.
	SemanticsEpoch8 = 8
	// ProtocolVersion1 is the active public client HTTP JSON envelope version.
	ProtocolVersion1 = 1
	// MaxReadBatchKeys is the hard cap on keys in a single GetMany request.
	MaxReadBatchKeys = model.HardMaxReadBatchKeys
	// MaxReadRequestBytes is the hard cap on POST /v2/read request JSON (512 KiB).
	MaxReadRequestBytes = 512 << 10
	// MaxReadResponseBytes is the hard cap on POST /v2/read response JSON (24 MiB).
	MaxReadResponseBytes = 24 << 20
	// AcceptedResultSize is the exact byte length of a canonical VDBRES01 outcome.
	AcceptedResultSize = 90
)

// Public sentinel errors for standard Go errors.Is inspection.
var (
	ErrValidation          = errors.New("veritydb: validation error")
	ErrNotAdmitted         = errors.New("veritydb: attempt not admitted")
	ErrUnknownOutcome      = errors.New("veritydb: unknown logical outcome; resume with identical identity")
	ErrIdentityRefused     = errors.New("veritydb: ordered identity refusal")
	ErrBusinessRejected    = errors.New("veritydb: accepted business rejection")
	ErrResultPersistFailed = errors.New("veritydb: verified remote outcome could not be persisted locally")
	ErrProtocolMismatch    = errors.New("veritydb: incompatible or invalid remote protocol response")
	ErrVersionUnavailable  = errors.New("veritydb: requested read version unavailable")
	ErrSessionLocked       = errors.New("veritydb: durable session directory is locked by another owner")
	ErrSessionConflict     = errors.New("veritydb: durable session state prevents this operation")
	ErrSessionExhausted    = errors.New("veritydb: durable session sequence exhausted at MaxUint64")
	ErrCanceled            = errors.New("veritydb: operation canceled or deadline exceeded")
	ErrClosed              = errors.New("veritydb: client or session is closed")
	ErrStorageIO           = errors.New("veritydb: local storage or configuration I/O error")
)

// SDKError is a structured, inspectable error returned by pkg/client methods.
// It never exposes raw command values, credentials, or arbitrary untrusted URLs.
type SDKError struct {
	Sentinel      error
	Code          string
	Category      string
	Field         string
	Message       string
	ClientID      string
	Sequence      uint64
	CommandSHA256 string
	// Outcome is populated for ErrResultPersistFailed (verified remote outcome, NOT durably saved locally)
	// and optionally for ErrBusinessRejected / ErrIdentityRefused.
	Outcome *TxnOutcome
	Cause   error
}

func (e *SDKError) Error() string {
	if e == nil {
		return "<nil>"
	}
	var b strings.Builder
	if e.Code != "" {
		b.WriteString(e.Code)
		b.WriteString(": ")
	}
	b.WriteString(e.Message)
	if e.Cause != nil && !strings.Contains(e.Message, e.Cause.Error()) {
		b.WriteString(" (")
		b.WriteString(e.Cause.Error())
		b.WriteString(")")
	}
	return b.String()
}

func (e *SDKError) Unwrap() []error {
	var out []error
	if e.Sentinel != nil {
		out = append(out, e.Sentinel)
	}
	if e.Cause != nil {
		out = append(out, e.Cause)
	}
	return out
}

func wrapModelErr(sentinel error, err error) error {
	if err == nil {
		return nil
	}
	code, ok := model.ErrorCodeOf(err)
	cat, _ := model.ErrorCategoryOf(err)
	field := ""
	msg := err.Error()
	var ce *model.CodedError
	if errors.As(err, &ce) && ce != nil {
		field = ce.Field
		msg = ce.Message
	}
	if !ok {
		code = model.ErrInvariantViolation
	}
	if sentinel == nil {
		sentinel = sentinelForCode(string(code))
	}
	return &SDKError{
		Sentinel: sentinel,
		Code:     string(code),
		Category: string(cat),
		Field:    field,
		Message:  msg,
		Cause:    err,
	}
}

func sentinelForCode(code string) error {
	switch model.ErrorCode(code) {
	case model.ErrInvalidCommand, model.ErrInvalidConfig, model.ErrLimitExceeded:
		return ErrValidation
	case model.ErrUnsupportedVersion:
		return ErrProtocolMismatch
	case model.ErrRequestIDConflict, model.ErrSequenceGap:
		return ErrIdentityRefused
	case model.ErrUnknownOutcome:
		return ErrUnknownOutcome
	case model.ErrVersionNotApplied, model.ErrVersionUnavailable:
		return ErrVersionUnavailable
	case model.ErrCanceled:
		return ErrCanceled
	case model.ErrLocked:
		return ErrSessionLocked
	case model.ErrAlreadyExists:
		return ErrSessionConflict
	case model.ErrIO, model.ErrStorageFailure, model.ErrCorruption, model.ErrNotFound:
		return ErrStorageIO
	case model.ErrNotLeader, model.ErrNoQuorum, model.ErrOverload, model.ErrNotImplemented, model.ErrPoisoned:
		return ErrNotAdmitted
	default:
		return ErrStorageIO
	}
}

// ClientID is a non-zero 128-bit logical client identifier.
type ClientID [16]byte

// String returns the lowercase 32-character canonical hex encoding of id.
func (id ClientID) String() string { return hex.EncodeToString(id[:]) }

// IsZero reports whether id is all zero bytes (prohibited on the wire).
func (id ClientID) IsZero() bool { return model.ClientID(id).IsZero() }

// ParseClientID parses a canonical 32-hex non-zero ClientID.
func ParseClientID(s string) (ClientID, error) {
	id, err := model.ParseClientID(s)
	if err != nil {
		return ClientID{}, wrapModelErr(ErrValidation, err)
	}
	return ClientID(id), nil
}

// NewRandomClientID generates a fresh cryptographically random non-zero ClientID.
// Intended for explicit stateless operations; durable sessions persist their own ID via InitSession.
func NewRandomClientID() (ClientID, error) {
	var id ClientID
	for i := 0; i < 8; i++ {
		if _, err := io.ReadFull(rand.Reader, id[:]); err != nil {
			return ClientID{}, &SDKError{Sentinel: ErrStorageIO, Code: string(model.ErrIO), Field: "client_id", Message: "failed generating random client_id", Cause: err}
		}
		if !id.IsZero() {
			return id, nil
		}
	}
	return ClientID{}, &SDKError{Sentinel: ErrStorageIO, Code: string(model.ErrInvariantViolation), Field: "client_id", Message: "random source returned zero client_id"}
}

// ClusterID is a 128-bit static cluster UUID.
type ClusterID [16]byte

// String returns the canonical hyphenated lowercase UUID string.
func (id ClusterID) String() string { return model.ClusterID(id).String() }

// IsZero reports whether id is all zero bytes.
func (id ClusterID) IsZero() bool { return model.ClusterID(id) == (model.ClusterID{}) }

// ParseClusterID parses a canonical UUID string into a ClusterID.
func ParseClusterID(s string) (ClusterID, error) {
	id, err := model.ParseClusterID(s)
	if err != nil {
		return ClusterID{}, wrapModelErr(ErrValidation, err)
	}
	return ClusterID(id), nil
}

// Fingerprint is the 32-byte SHA-256 digest of a canonical VDBC command.
type Fingerprint [32]byte

// String returns the lowercase 64-character hex encoding of f.
func (f Fingerprint) String() string { return hex.EncodeToString(f[:]) }

// LimitsConfig defines command and key/value length limits for structural validation.
type LimitsConfig struct {
	MaxKeyBytes      int
	MaxValueBytes    int
	MaxAssertions    int
	MaxMutations     int
	MaxCommandBytes  int
	MaxReadBatchKeys int
	MaxScanKeys      int
}

// DefaultLimits returns VerityDB's default command and read limits.
func DefaultLimits() LimitsConfig {
	l := model.DefaultLimits()
	return LimitsConfig{
		MaxKeyBytes:      l.MaxKeyBytes,
		MaxValueBytes:    l.MaxValueBytes,
		MaxAssertions:    l.MaxAssertions,
		MaxMutations:     l.MaxMutations,
		MaxCommandBytes:  l.MaxCommandBytes,
		MaxReadBatchKeys: l.MaxReadBatchKeys,
		MaxScanKeys:      l.MaxScanKeys,
	}
}

func (l LimitsConfig) toModel() model.Limits {
	if l == (LimitsConfig{}) {
		return model.DefaultLimits()
	}
	return model.Limits{
		MaxKeyBytes:      l.MaxKeyBytes,
		MaxValueBytes:    l.MaxValueBytes,
		MaxAssertions:    l.MaxAssertions,
		MaxMutations:     l.MaxMutations,
		MaxCommandBytes:  l.MaxCommandBytes,
		MaxReadBatchKeys: l.MaxReadBatchKeys,
		MaxScanKeys:      l.MaxScanKeys,
	}
}

// MemberConfig binds one static voting member ID to its peer and client addresses.
type MemberConfig struct {
	NodeID     string
	PeerAddr   string
	ClientAddr string
	DataDir    string
}

// TimingConfig holds Raft consensus heartbeat and election timeout settings in ms.
type TimingConfig struct {
	HeartbeatMS          int64
	ElectionTimeoutMinMS int64
	ElectionTimeoutMaxMS int64
}

// ClusterConfig is the validated static three-voter cluster description used by the SDK.
type ClusterConfig struct {
	SchemaVersion int
	ClusterID     ClusterID
	Members       []MemberConfig
	Timing        TimingConfig
	Limits        LimitsConfig
	raw           *config.ClusterConfig
}

// LoadClusterConfig reads and strictly validates a cluster JSON config file without mutating disk.
func LoadClusterConfig(path string) (ClusterConfig, error) {
	cfg, err := config.LoadFile(path)
	if err != nil {
		code, _ := model.ErrorCodeOf(err)
		sent := ErrValidation
		if code == model.ErrIO {
			sent = ErrStorageIO
		}
		return ClusterConfig{}, wrapModelErr(sent, err)
	}
	return fromInternalConfig(cfg), nil
}

func fromInternalConfig(cfg config.ClusterConfig) ClusterConfig {
	cp := cfg
	members := make([]MemberConfig, len(cfg.Members))
	for i, m := range cfg.Members {
		members[i] = MemberConfig{
			NodeID:     m.NodeID,
			PeerAddr:   m.PeerAddr,
			ClientAddr: m.ClientAddr,
			DataDir:    m.DataDir,
		}
	}
	return ClusterConfig{
		SchemaVersion: cfg.SchemaVersion,
		ClusterID:     ClusterID(cfg.ClusterID),
		Members:       members,
		Timing: TimingConfig{
			HeartbeatMS:          cfg.Timing.HeartbeatMS,
			ElectionTimeoutMinMS: cfg.Timing.ElectionTimeoutMinMS,
			ElectionTimeoutMaxMS: cfg.Timing.ElectionTimeoutMaxMS,
		},
		Limits: LimitsConfig{
			MaxKeyBytes:      cfg.Limits.MaxKeyBytes,
			MaxValueBytes:    cfg.Limits.MaxValueBytes,
			MaxAssertions:    cfg.Limits.MaxAssertions,
			MaxMutations:     cfg.Limits.MaxMutations,
			MaxCommandBytes:  cfg.Limits.MaxCommandBytes,
			MaxReadBatchKeys: cfg.Limits.MaxReadBatchKeys,
			MaxScanKeys:      cfg.Limits.MaxScanKeys,
		},
		raw: &cp,
	}
}

func (c ClusterConfig) toInternal() (config.ClusterConfig, error) {
	if c.raw != nil {
		return *c.raw, nil
	}
	if len(c.Members) != config.ExpectedVoterCount {
		return config.ClusterConfig{}, &SDKError{
			Sentinel: ErrValidation,
			Code:     string(model.ErrInvalidConfig),
			Category: string(model.CategoryConfig),
			Field:    "members",
			Message:  fmt.Sprintf("static cluster config requires exactly %d members (got %d)", config.ExpectedVoterCount, len(c.Members)),
		}
	}
	sv := c.SchemaVersion
	if sv == 0 {
		sv = config.ConfigSchemaVersion
	}
	lim := c.Limits.toModel()
	if err := lim.Validate(); err != nil {
		return config.ClusterConfig{}, wrapModelErr(ErrValidation, err)
	}
	timing := config.TimingConfig{
		HeartbeatMS:          c.Timing.HeartbeatMS,
		ElectionTimeoutMinMS: c.Timing.ElectionTimeoutMinMS,
		ElectionTimeoutMaxMS: c.Timing.ElectionTimeoutMaxMS,
	}
	if timing == (config.TimingConfig{}) {
		timing = config.TimingConfig{
			HeartbeatMS:          config.DefaultHeartbeatMS,
			ElectionTimeoutMinMS: config.DefaultElectionTimeoutMinMS,
			ElectionTimeoutMaxMS: config.DefaultElectionTimeoutMaxMS,
		}
	}
	out := config.ClusterConfig{
		SchemaVersion: sv,
		ClusterID:     model.ClusterID(c.ClusterID),
		Timing:        timing,
		Limits:        lim,
		Operational: config.OperationalConfig{
			MaxHTTPBodyBytes:      config.DefaultMaxHTTPBodyBytes,
			MaxSnapshotChunkBytes: config.DefaultMaxSnapshotChunkBytes,
			MaxInflightProposals:  config.DefaultMaxInflightProposals,
		},
	}
	for i, m := range c.Members {
		out.Members[i] = config.MemberConfig{
			NodeID:     m.NodeID,
			PeerAddr:   m.PeerAddr,
			ClientAddr: m.ClientAddr,
			DataDir:    m.DataDir,
		}
	}
	if out.ClusterID == (model.ClusterID{}) {
		return config.ClusterConfig{}, &SDKError{
			Sentinel: ErrValidation,
			Code:     string(model.ErrInvalidConfig),
			Category: string(model.CategoryConfig),
			Field:    "cluster_id",
			Message:  "cluster_id must not be zero",
		}
	}
	seenID := map[string]bool{}
	for _, m := range out.Members {
		if m.NodeID == "" || seenID[m.NodeID] {
			return config.ClusterConfig{}, &SDKError{
				Sentinel: ErrValidation,
				Code:     string(model.ErrInvalidConfig),
				Category: string(model.CategoryConfig),
				Field:    "members.node_id",
				Message:  fmt.Sprintf("empty or duplicate node_id %q", m.NodeID),
			}
		}
		seenID[m.NodeID] = true
		if m.ClientAddr == "" {
			return config.ClusterConfig{}, &SDKError{
				Sentinel: ErrValidation,
				Code:     string(model.ErrInvalidConfig),
				Category: string(model.CategoryConfig),
				Field:    "members.client_addr",
				Message:  fmt.Sprintf("member %q missing client_addr", m.NodeID),
			}
		}
	}
	return out, nil
}

// EndpointMap returns the default member-URL -> node_id mapping derived from c.Members.
func (c ClusterConfig) EndpointMap() map[string]string {
	m := make(map[string]string, len(c.Members))
	for _, mem := range c.Members {
		m[ensureHTTPPrefix(mem.ClientAddr)] = mem.NodeID
	}
	return m
}

// Endpoints returns the default ordered list of client URLs derived from c.Members.
func (c ClusterConfig) Endpoints() []string {
	eps := make([]string, len(c.Members))
	for i, mem := range c.Members {
		eps[i] = ensureHTTPPrefix(mem.ClientAddr)
	}
	return eps
}

// TxnClassification partitions every transaction attempt into TERMINAL, NOT_ADMITTED, or UNKNOWN.
type TxnClassification string

const (
	TxnTerminal    TxnClassification = "TERMINAL"
	TxnNotAdmitted TxnClassification = "NOT_ADMITTED"
	TxnUnknown     TxnClassification = "UNKNOWN"
)

// TxnDecision distinguishes ordered TERMINAL decisions under epoch-8 deduplication.
type TxnDecision string

const (
	DecisionAcceptedNew     TxnDecision = "ACCEPTED_NEW"
	DecisionAcceptedReplay  TxnDecision = "ACCEPTED_REPLAY"
	DecisionIdentityRefused TxnDecision = "IDENTITY_REFUSED"
)

// ErrorInfo is a sanitized error envelope attached to NOT_ADMITTED / UNKNOWN responses.
type ErrorInfo struct {
	Code     string `json:"code"`
	Category string `json:"category"`
	Field    string `json:"field,omitempty"`
	Message  string `json:"message"`
}

// FailureDetail locates the exact failing assertion or mutation on an accepted rejection.
type FailureDetail struct {
	Section string `json:"section"`
	Index   int    `json:"index"`
	Reason  string `json:"reason"`
}

// AcceptedResult represents a committed+applied deterministic transaction outcome.
// OriginalVersion is immutable across replays; CarryingEntryIndex advances on replay.
type AcceptedResult struct {
	Authority          string         `json:"authority"`
	Status             string         `json:"status"` // "ok" or "rejected"
	Code               string         `json:"code"`
	OriginalVersion    uint64         `json:"original_version"`
	CarryingEntryIndex uint64         `json:"carrying_entry_index"`
	EntryTerm          uint64         `json:"entry_term"`
	HasFailure         bool           `json:"has_failure"`
	Failure            *FailureDetail `json:"failure,omitempty"`
	EffectiveChanges   int            `json:"effective_changes"`
	CanonicalResultB64 string         `json:"canonical_result_b64,omitempty"`
	canonicalBytes     []byte
}

// CanonicalBytes returns a defensive copy of the 90-byte VDBRES01 accepted outcome.
func (r AcceptedResult) CanonicalBytes() []byte {
	if len(r.canonicalBytes) == 0 {
		return nil
	}
	cp := make([]byte, len(r.canonicalBytes))
	copy(cp, r.canonicalBytes)
	return cp
}

// IdentityRefusal describes an ordered non-accepted refusal (REQUEST_ID_CONFLICT or SEQUENCE_GAP).
type IdentityRefusal struct {
	Authority          string  `json:"authority"`
	Code               string  `json:"code"`
	CarryingEntryIndex uint64  `json:"carrying_entry_index"`
	EntryTerm          uint64  `json:"entry_term"`
	ExpectedSequence   *uint64 `json:"expected_sequence,omitempty"`
}

// TxnOutcome is the classified, verified outcome of one transaction submission attempt.
type TxnOutcome struct {
	Endpoint         string            `json:"endpoint"`
	HTTPStatus       int               `json:"http_status,omitempty"`
	SemanticsEpoch   int               `json:"semantics_epoch,omitempty"`
	Classification   TxnClassification `json:"classification"`
	Decision         TxnDecision       `json:"decision,omitempty"`
	ClusterID        string            `json:"cluster_id,omitempty"`
	NodeID           string            `json:"node_id,omitempty"`
	Incarnation      uint64            `json:"incarnation,omitempty"`
	AttemptID        string            `json:"attempt_id,omitempty"`
	ClientID         string            `json:"client_id,omitempty"`
	Sequence         uint64            `json:"sequence,omitempty"`
	CommandSHA256    string            `json:"command_sha256,omitempty"`
	LeaderHint       string            `json:"leader_hint,omitempty"`
	Result           *AcceptedResult   `json:"result,omitempty"`
	Refusal          *IdentityRefusal  `json:"refusal,omitempty"`
	Error            *ErrorInfo        `json:"error,omitempty"`
	RetryWarning     string            `json:"retry_warning,omitempty"`
	MalformedServer  bool              `json:"malformed_server,omitempty"`
	ProtocolMismatch bool              `json:"protocol_mismatch,omitempty"`
	ReceiptDurable   bool              `json:"receipt_durable"`
	RawErr           error             `json:"-"`
}

// Clone returns an isolated deep copy of TxnOutcome without shared byte aliases.
func (o TxnOutcome) Clone() TxnOutcome {
	out := o
	if o.Result != nil {
		r := *o.Result
		if o.Result.Failure != nil {
			f := *o.Result.Failure
			r.Failure = &f
		}
		if len(o.Result.canonicalBytes) > 0 {
			r.canonicalBytes = append([]byte(nil), o.Result.canonicalBytes...)
		}
		out.Result = &r
	}
	if o.Refusal != nil {
		rf := *o.Refusal
		if o.Refusal.ExpectedSequence != nil {
			v := *o.Refusal.ExpectedSequence
			rf.ExpectedSequence = &v
		}
		out.Refusal = &rf
	}
	if o.Error != nil {
		e := *o.Error
		out.Error = &e
	}
	return out
}

// ReadMode selects the explicit consistency guarantee for Get and GetMany.
type ReadMode string

const (
	// ModeLinearizable is the default strong read backed by a logged majority read barrier.
	ModeLinearizable ReadMode = "LINEARIZABLE"
	// ModeAtVersion returns an exact immutable snapshot at the supplied version (including 0).
	ModeAtVersion ReadMode = "AT_VERSION"
	// ModeLocal returns a replica's locally published snapshot (may be stale unless MinVersion is set).
	ModeLocal ReadMode = "LOCAL"
)

// ReadOptions configures consistency mode, version bounds, waiting, targeting, and deadline.
type ReadOptions struct {
	Mode            ReadMode
	AtVersion       *uint64 // Required iff Mode == ModeAtVersion; distinguishes 0 from omitted.
	MinVersion      *uint64 // Optional lower bound for ModeLinearizable or ModeLocal.
	Wait            bool    // Wait passively for AtVersion or MinVersion within Timeout.
	Timeout         time.Duration
	TargetMember    string // Optional configured node_id to target exclusively (unless AllowAnyReplica).
	TargetEndpoint  string // Optional configured endpoint URL to target exclusively.
	AllowAnyReplica bool   // Permits switching away from TargetMember/TargetEndpoint for LOCAL/AT_VERSION.
}

// BarrierProof carries the owner-verified read-barrier metadata for LINEARIZABLE responses.
type BarrierProof struct {
	BarrierIndex       uint64 `json:"barrier_index"`
	BarrierTerm        uint64 `json:"barrier_term"`
	ObservedRoleAtAuth string `json:"observed_role_at_auth"`
	ObservedTermAtAuth uint64 `json:"observed_term_at_auth"`
	AttemptID          string `json:"attempt_id"`
}

// ReadItem represents one ordered key position in a coherent snapshot read.
// Key and Value return defensive copies via KeyBytes/ValueBytes.
type ReadItem struct {
	key              []byte
	Status           string // "PRESENT", "DELETED", or "NEVER_MUTATED"
	Found            bool
	value            []byte
	hasValue         bool
	MutationVersion  uint64
	Deleted          bool
	TombstoneVersion uint64
}

// KeyBytes returns a defensive copy of the requested key bytes.
func (it ReadItem) KeyBytes() []byte {
	return append([]byte(nil), it.key...)
}

// ValueBytes returns a defensive copy of the present value bytes and whether a value is present.
// An empty present value returns ([]byte{}, true); absent/deleted returns (nil, false).
func (it ReadItem) ValueBytes() ([]byte, bool) {
	if !it.hasValue {
		return nil, false
	}
	if len(it.value) == 0 {
		return []byte{}, true
	}
	cp := make([]byte, len(it.value))
	copy(cp, it.value)
	return cp, true
}

// ReadResult holds one coherent multi-key snapshot returned by Get or GetMany.
type ReadResult struct {
	ProtocolVersion        int
	SemanticsEpoch         int
	ClusterID              string
	NodeID                 string
	Incarnation            uint64
	Endpoint               string
	RequestedMode          ReadMode
	ServedMode             ReadMode
	StaleAllowed           bool
	ConsistencyLabel       string
	SnapshotVersion        uint64
	RetentionFloor         uint64
	Barrier                *BarrierProof
	Items                  []ReadItem
	DiagnosticLocalApplied *uint64
	LeaderHint             string
}

// NodeStatus captures one diagnostic /v1/status observation from a configured member.
type NodeStatus struct {
	Endpoint              string `json:"endpoint"`
	Reachable             bool   `json:"reachable"`
	Error                 string `json:"error,omitempty"`
	ProtocolVersion       string `json:"protocol_version,omitempty"`
	Mode                  string `json:"mode,omitempty"`
	ClusterID             string `json:"cluster_id,omitempty"`
	NodeID                string `json:"node_id,omitempty"`
	Incarnation           uint64 `json:"incarnation,omitempty"`
	Live                  bool   `json:"live"`
	TransportReady        bool   `json:"transport_ready"`
	LocalReadReady        bool   `json:"local_read_ready"`
	Recovering            bool   `json:"recovering"`
	LeaderAdmissionReady  bool   `json:"leader_admission_ready"`
	ClusterWriteReady     bool   `json:"cluster_write_ready"`
	StrongReadReady       bool   `json:"strong_read_ready"`
	Healthy               bool   `json:"healthy"`
	ConsumerFailed        bool   `json:"consumer_failed,omitempty"`
	Role                  string `json:"role,omitempty"`
	CurrentTerm           uint64 `json:"current_term"`
	LeaderHint            string `json:"leader_hint,omitempty"`
	BaseIndex             uint64 `json:"base_index"`
	BaseTerm              uint64 `json:"base_term"`
	LastLogIndex          uint64 `json:"last_log_index"`
	CommitIndex           uint64 `json:"commit_index"`
	ConsumedIndex         uint64 `json:"consumed_index"`
	PublishedAppliedIndex uint64 `json:"published_applied_index"`
	AppliedTerm           uint64 `json:"applied_term"`
}

// ClusterObservation records point-in-time status across all configured endpoints.
// Partial observations are explicit: unreachable members carry Reachable=false and Error.
type ClusterObservation struct {
	ClusterID     string       `json:"cluster_id"`
	Nodes         []NodeStatus `json:"nodes"`
	ObservedCount int          `json:"observed_count"`
	HealthyCount  int          `json:"healthy_count"`
	LeaderNodeID  string       `json:"leader_node_id,omitempty"`
	LeaderTerm    uint64       `json:"leader_term,omitempty"`
	Ambiguous     bool         `json:"ambiguous"`
}

func ensureHTTPPrefix(addr string) string {
	s := strings.TrimSpace(addr)
	if !strings.HasPrefix(s, "http://") && !strings.HasPrefix(s, "https://") {
		s = "http://" + s
	}
	return strings.TrimRight(s, "/")
}
