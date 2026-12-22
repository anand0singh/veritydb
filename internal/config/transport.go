package config

import (
	"crypto/sha256"
	"encoding/binary"
	"math"
	"net"
	"sort"
	"time"

	"veritydb/internal/model"
)

const (
	WireProtocolVersion          = 1
	WirePrefixSize               = 52
	AppendHeaderSize             = 36
	AppendEntryHeaderSize        = 24
	InstallSnapshotHeaderSize    = 128
	DefaultMaxIdentityBytes      = 128
	DefaultMaxAppendEntries      = 64
	DefaultMaxOrdinaryFrameBytes = 2 * 1024 * 1024
	MaxOrdinaryFrameCeiling      = 32 * 1024 * 1024

	DefaultAttemptTimeoutMS     int64 = 250
	DefaultHandlerBudgetMS      int64 = 200
	DefaultSnapshotAttemptMS    int64 = 5000
	DefaultDialTimeoutMS        int64 = 150
	DefaultResponseHeaderMS     int64 = 200
	DefaultHeaderReadTimeoutMS  int64 = 2000
	DefaultIdleConnTimeoutMS    int64 = 30000
	DefaultShutdownTimeoutMS    int64 = 2000
	DefaultMaxHTTPHeaderBytes         = 16 * 1024
	DefaultMaxInflightPerPeer         = 4
	DefaultMaxAdmittedPeerReq         = 16
	DefaultControlReserveSlots        = 4
	DefaultMaxAdmittedClientReq       = 8
	DefaultMaxPeerConnections         = 32
	DefaultMaxClientConnections       = 32
	DefaultMaxSnapshotAdmitted        = 2
	DefaultMaxPeerAdmittedBytes       = 32 * 1024 * 1024
)

// TransportConfig separates cluster-wide semantic wire ceilings from node-local
// transport resource budgets and operational timeouts.
type TransportConfig struct {
	// Cluster-wide semantic limits (must match across all cluster members).
	MaxIdentityBytes      int
	MaxAppendEntries      int
	MaxOrdinaryFrameBytes int
	MaxSnapshotFrameBytes int

	// Node-local operational timeouts and resource caps.
	AttemptTimeoutMS         int64
	HandlerBudgetMS          int64
	SnapshotAttemptBudgetMS  int64
	DialTimeoutMS            int64
	ResponseHeaderTimeoutMS  int64
	HeaderReadTimeoutMS      int64
	IdleConnTimeoutMS        int64
	ShutdownTimeoutMS        int64
	MaxHTTPHeaderBytes       int
	MaxInflightPerPeer       int
	MaxAdmittedPeerRequests  int
	ControlReserveSlots      int
	MaxAdmittedClientReq     int
	MaxPeerConnections       int
	MaxClientConnections     int
	MaxSnapshotAdmittedSlots int
	MaxPeerAdmittedBytes     int
	AllowPrivateNetwork      bool
}

type rawTransportConfig struct {
	MaxIdentityBytes         *int   `json:"max_identity_bytes"`
	MaxAppendEntries         *int   `json:"max_append_entries"`
	MaxOrdinaryFrameBytes    *int   `json:"max_ordinary_frame_bytes"`
	MaxSnapshotFrameBytes    *int   `json:"max_snapshot_frame_bytes"`
	AttemptTimeoutMS         *int64 `json:"attempt_timeout_ms"`
	HandlerBudgetMS          *int64 `json:"handler_budget_ms"`
	SnapshotAttemptBudgetMS  *int64 `json:"snapshot_attempt_budget_ms"`
	DialTimeoutMS            *int64 `json:"dial_timeout_ms"`
	ResponseHeaderTimeoutMS  *int64 `json:"response_header_timeout_ms"`
	HeaderReadTimeoutMS      *int64 `json:"header_read_timeout_ms"`
	IdleConnTimeoutMS        *int64 `json:"idle_conn_timeout_ms"`
	ShutdownTimeoutMS        *int64 `json:"shutdown_timeout_ms"`
	MaxHTTPHeaderBytes       *int   `json:"max_http_header_bytes"`
	MaxInflightPerPeer       *int   `json:"max_inflight_per_peer"`
	MaxAdmittedPeerRequests  *int   `json:"max_admitted_peer_requests"`
	ControlReserveSlots      *int   `json:"control_reserve_slots"`
	MaxAdmittedClientReq     *int   `json:"max_admitted_client_requests"`
	MaxPeerConnections       *int   `json:"max_peer_connections"`
	MaxClientConnections     *int   `json:"max_client_connections"`
	MaxSnapshotAdmittedSlots *int   `json:"max_snapshot_admitted_slots"`
	MaxPeerAdmittedBytes     *int   `json:"max_peer_admitted_bytes"`
	AllowPrivateNetwork      *bool  `json:"allow_private_network"`
}

func (t TransportConfig) AttemptTimeout() time.Duration {
	return time.Duration(t.AttemptTimeoutMS) * time.Millisecond
}
func (t TransportConfig) HandlerBudget() time.Duration {
	return time.Duration(t.HandlerBudgetMS) * time.Millisecond
}
func (t TransportConfig) SnapshotAttemptBudget() time.Duration {
	return time.Duration(t.SnapshotAttemptBudgetMS) * time.Millisecond
}
func (t TransportConfig) DialTimeout() time.Duration {
	return time.Duration(t.DialTimeoutMS) * time.Millisecond
}
func (t TransportConfig) ResponseHeaderTimeout() time.Duration {
	return time.Duration(t.ResponseHeaderTimeoutMS) * time.Millisecond
}
func (t TransportConfig) HeaderReadTimeout() time.Duration {
	return time.Duration(t.HeaderReadTimeoutMS) * time.Millisecond
}
func (t TransportConfig) IdleConnTimeout() time.Duration {
	return time.Duration(t.IdleConnTimeoutMS) * time.Millisecond
}
func (t TransportConfig) ShutdownTimeout() time.Duration {
	return time.Duration(t.ShutdownTimeoutMS) * time.Millisecond
}

// SortedMembers returns a value copy of the static 3-member array ordered by canonical NodeID.
func (c ClusterConfig) SortedMembers() [ExpectedVoterCount]MemberConfig {
	out := c.Members
	s := out[:]
	sort.Slice(s, func(i, j int) bool { return s[i].NodeID < s[j].NodeID })
	return out
}

// MemberMap returns an independent map copy keyed by NodeID.
func (c ClusterConfig) MemberMap() map[string]MemberConfig {
	out := make(map[string]MemberConfig, ExpectedVoterCount)
	for _, m := range c.Members {
		out[m.NodeID] = m
	}
	return out
}

// SemanticFingerprint computes a canonical binary SHA-256 over the cluster-wide
// consensus/wire identity and semantic limits, invariant to member list order
// and excluding DataDir, Timing, and node-local operational tunables.
func (c ClusterConfig) SemanticFingerprint() [32]byte {
	h := sha256.New()
	writeU16 := func(v uint16) {
		var b [2]byte
		binary.BigEndian.PutUint16(b[:], v)
		h.Write(b[:])
	}
	writeU32 := func(v uint32) {
		var b [4]byte
		binary.BigEndian.PutUint32(b[:], v)
		h.Write(b[:])
	}
	writeU64 := func(v uint64) {
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], v)
		h.Write(b[:])
	}
	writeStr := func(s string) {
		writeU16(uint16(len(s)))
		h.Write([]byte(s))
	}

	h.Write([]byte("VDBCFG-SEMANTIC-V1\x00"))
	writeU32(uint32(c.SchemaVersion))
	h.Write(c.ClusterID[:])

	for _, m := range c.SortedMembers() {
		writeStr(m.NodeID)
		writeStr(m.PeerAddr)
		writeStr(m.ClientAddr)
	}

	writeU64(uint64(c.Limits.MaxKeyBytes))
	writeU64(uint64(c.Limits.MaxValueBytes))
	writeU64(uint64(c.Limits.MaxAssertions))
	writeU64(uint64(c.Limits.MaxMutations))
	writeU64(uint64(c.Limits.MaxCommandBytes))
	writeU64(uint64(c.Limits.MaxReadBatchKeys))
	writeU64(uint64(c.Limits.MaxScanKeys))

	writeU64(WireProtocolVersion)
	writeU64(uint64(c.Transport.MaxIdentityBytes))
	writeU64(uint64(c.Transport.MaxAppendEntries))
	writeU64(uint64(c.Transport.MaxOrdinaryFrameBytes))
	writeU64(uint64(c.Operational.MaxSnapshotChunkBytes))
	writeU64(uint64(c.Transport.MaxSnapshotFrameBytes))

	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum
}

// ValidateLoopbackEndpoint returns an error if addr is not an explicit loopback host:port.
func ValidateLoopbackEndpoint(field, addr string) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return model.WrapError(model.ErrInvalidConfig, model.CategoryConfig, field, "invalid endpoint", err)
	}
	if ip := net.ParseIP(host); ip != nil {
		if ip.IsUnspecified() || !ip.IsLoopback() {
			return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, field,
				"endpoint %q requires explicit loopback host when allow_private_network=false", addr)
		}
		return nil
	}
	if host != "localhost" {
		return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, field,
			"non-loopback hostname %q requires allow_private_network=true", addr)
	}
	return nil
}

func resolveAndValidateTransport(raw *rawTransportConfig, limits model.Limits, op OperationalConfig) (TransportConfig, error) {
	maxID := DefaultMaxIdentityBytes
	maxEntries := DefaultMaxAppendEntries
	attemptMS := DefaultAttemptTimeoutMS
	handlerMS := DefaultHandlerBudgetMS
	snapAttemptMS := DefaultSnapshotAttemptMS
	dialMS := DefaultDialTimeoutMS
	respHeaderMS := DefaultResponseHeaderMS
	headerReadMS := DefaultHeaderReadTimeoutMS
	idleConnMS := DefaultIdleConnTimeoutMS
	shutdownMS := DefaultShutdownTimeoutMS
	maxHeaderBytes := DefaultMaxHTTPHeaderBytes
	maxInflightPeer := DefaultMaxInflightPerPeer
	maxAdmittedPeer := DefaultMaxAdmittedPeerReq
	ctrlReserve := DefaultControlReserveSlots
	maxAdmittedClient := DefaultMaxAdmittedClientReq
	maxPeerConns := DefaultMaxPeerConnections
	maxClientConns := DefaultMaxClientConnections
	maxSnapSlots := DefaultMaxSnapshotAdmitted
	allowPrivate := false

	var explicitOrdinary *int
	var explicitSnapshot *int
	var explicitBytes *int

	if raw != nil {
		if raw.MaxIdentityBytes != nil {
			maxID = *raw.MaxIdentityBytes
		}
		if raw.MaxAppendEntries != nil {
			maxEntries = *raw.MaxAppendEntries
		}
		explicitOrdinary = raw.MaxOrdinaryFrameBytes
		explicitSnapshot = raw.MaxSnapshotFrameBytes
		if raw.AttemptTimeoutMS != nil {
			attemptMS = *raw.AttemptTimeoutMS
		}
		if raw.HandlerBudgetMS != nil {
			handlerMS = *raw.HandlerBudgetMS
		}
		if raw.SnapshotAttemptBudgetMS != nil {
			snapAttemptMS = *raw.SnapshotAttemptBudgetMS
		}
		if raw.DialTimeoutMS != nil {
			dialMS = *raw.DialTimeoutMS
		}
		if raw.ResponseHeaderTimeoutMS != nil {
			respHeaderMS = *raw.ResponseHeaderTimeoutMS
		}
		if raw.HeaderReadTimeoutMS != nil {
			headerReadMS = *raw.HeaderReadTimeoutMS
		}
		if raw.IdleConnTimeoutMS != nil {
			idleConnMS = *raw.IdleConnTimeoutMS
		}
		if raw.ShutdownTimeoutMS != nil {
			shutdownMS = *raw.ShutdownTimeoutMS
		}
		if raw.MaxHTTPHeaderBytes != nil {
			maxHeaderBytes = *raw.MaxHTTPHeaderBytes
		}
		if raw.MaxInflightPerPeer != nil {
			maxInflightPeer = *raw.MaxInflightPerPeer
		}
		if raw.MaxAdmittedPeerRequests != nil {
			maxAdmittedPeer = *raw.MaxAdmittedPeerRequests
		}
		if raw.ControlReserveSlots != nil {
			ctrlReserve = *raw.ControlReserveSlots
		}
		if raw.MaxAdmittedClientReq != nil {
			maxAdmittedClient = *raw.MaxAdmittedClientReq
		}
		if raw.MaxPeerConnections != nil {
			maxPeerConns = *raw.MaxPeerConnections
		}
		if raw.MaxClientConnections != nil {
			maxClientConns = *raw.MaxClientConnections
		}
		if raw.MaxSnapshotAdmittedSlots != nil {
			maxSnapSlots = *raw.MaxSnapshotAdmittedSlots
		}
		explicitBytes = raw.MaxPeerAdmittedBytes
		if raw.AllowPrivateNetwork != nil {
			allowPrivate = *raw.AllowPrivateNetwork
		}
	}

	if maxID < model.MaxNodeIDBytes || maxID > DefaultMaxIdentityBytes {
		return TransportConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "transport.max_identity_bytes",
			"max_identity_bytes must be in %d..%d, got %d", model.MaxNodeIDBytes, DefaultMaxIdentityBytes, maxID)
	}
	if maxEntries < 1 || maxEntries > 1024 {
		return TransportConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "transport.max_append_entries",
			"max_append_entries must be in 1..1024, got %d", maxEntries)
	}

	minOrdinaryU64 := uint64(WirePrefixSize) + 3*uint64(maxID) + uint64(AppendHeaderSize) + uint64(AppendEntryHeaderSize) + uint64(limits.MaxCommandBytes)
	if minOrdinaryU64 > uint64(MaxOrdinaryFrameCeiling) {
		return TransportConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "transport.max_ordinary_frame_bytes",
			"minimum single-command ordinary frame %d exceeds ceiling %d", minOrdinaryU64, MaxOrdinaryFrameCeiling)
	}
	minOrdinary := int(minOrdinaryU64)
	maxOrdinary := DefaultMaxOrdinaryFrameBytes
	if minOrdinary > maxOrdinary {
		maxOrdinary = minOrdinary
	}
	if explicitOrdinary != nil {
		maxOrdinary = *explicitOrdinary
		if maxOrdinary < minOrdinary || maxOrdinary > MaxOrdinaryFrameCeiling {
			return TransportConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "transport.max_ordinary_frame_bytes",
				"max_ordinary_frame_bytes=%d must fit >=1 max command (%d) and be <= %d", maxOrdinary, minOrdinary, MaxOrdinaryFrameCeiling)
		}
	}

	minSnapshotU64 := uint64(WirePrefixSize) + 3*uint64(maxID) + uint64(InstallSnapshotHeaderSize) + uint64(op.MaxSnapshotChunkBytes)
	maxSnapshotCapU64 := uint64(op.MaxSnapshotChunkBytes) + 65536
	if minSnapshotU64 > maxSnapshotCapU64 || maxSnapshotCapU64 > math.MaxInt32 {
		return TransportConfig{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "transport.max_snapshot_frame_bytes",
			"snapshot frame cap overflows bounds")
	}
	minSnapshot := int(minSnapshotU64)
	maxSnapshotCap := int(maxSnapshotCapU64)
	maxSnapshotFrame := op.MaxSnapshotChunkBytes + 4096
	if maxSnapshotFrame < minSnapshot {
		maxSnapshotFrame = minSnapshot
	}
	if explicitSnapshot != nil {
		maxSnapshotFrame = *explicitSnapshot
		if maxSnapshotFrame < minSnapshot || maxSnapshotFrame > maxSnapshotCap {
			return TransportConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "transport.max_snapshot_frame_bytes",
				"max_snapshot_frame_bytes=%d must be in %d..%d", maxSnapshotFrame, minSnapshot, maxSnapshotCap)
		}
	}

	if err := checkPositiveMS("transport.attempt_timeout_ms", attemptMS, 60000); err != nil {
		return TransportConfig{}, err
	}
	if err := checkPositiveMS("transport.handler_budget_ms", handlerMS, attemptMS); err != nil {
		return TransportConfig{}, err
	}
	if err := checkPositiveMS("transport.snapshot_attempt_budget_ms", snapAttemptMS, 300000); err != nil {
		return TransportConfig{}, err
	}
	if snapAttemptMS < attemptMS {
		return TransportConfig{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "transport.snapshot_attempt_budget_ms",
			"snapshot_attempt_budget_ms must be >= attempt_timeout_ms")
	}
	if err := checkPositiveMS("transport.dial_timeout_ms", dialMS, attemptMS); err != nil {
		return TransportConfig{}, err
	}
	if err := checkPositiveMS("transport.response_header_timeout_ms", respHeaderMS, attemptMS); err != nil {
		return TransportConfig{}, err
	}
	if err := checkPositiveMS("transport.header_read_timeout_ms", headerReadMS, 60000); err != nil {
		return TransportConfig{}, err
	}
	if err := checkPositiveMS("transport.idle_conn_timeout_ms", idleConnMS, 600000); err != nil {
		return TransportConfig{}, err
	}
	if err := checkPositiveMS("transport.shutdown_timeout_ms", shutdownMS, 60000); err != nil {
		return TransportConfig{}, err
	}

	if maxHeaderBytes < 4096 || maxHeaderBytes > 1048576 {
		return TransportConfig{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "transport.max_http_header_bytes",
			"max_http_header_bytes must be in 4096..1048576")
	}
	if maxInflightPeer < 1 || maxInflightPeer > 256 {
		return TransportConfig{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "transport.max_inflight_per_peer",
			"max_inflight_per_peer must be in 1..256")
	}
	if maxAdmittedPeer < 2 || maxAdmittedPeer > 1024 {
		return TransportConfig{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "transport.max_admitted_peer_requests",
			"max_admitted_peer_requests must be in 2..1024")
	}
	if ctrlReserve < 1 || ctrlReserve >= maxAdmittedPeer {
		return TransportConfig{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "transport.control_reserve_slots",
			"control_reserve_slots must be in 1..max_admitted_peer_requests-1")
	}
	if maxAdmittedClient < 1 || maxAdmittedClient > 1024 {
		return TransportConfig{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "transport.max_admitted_client_requests",
			"max_admitted_client_requests must be in 1..1024")
	}
	if maxPeerConns < maxAdmittedPeer || maxPeerConns > 4096 {
		return TransportConfig{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "transport.max_peer_connections",
			"max_peer_connections must be in max_admitted_peer_requests..4096")
	}
	if maxClientConns < maxAdmittedClient || maxClientConns > 4096 {
		return TransportConfig{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "transport.max_client_connections",
			"max_client_connections must be in max_admitted_client_requests..4096")
	}
	if maxSnapSlots < 1 || maxSnapSlots > 16 {
		return TransportConfig{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "transport.max_snapshot_admitted_slots",
			"max_snapshot_admitted_slots must be in 1..16")
	}

	minPeerBytes := maxOrdinary + maxSnapshotFrame
	maxPeerBytes := DefaultMaxPeerAdmittedBytes
	if minPeerBytes > maxPeerBytes {
		maxPeerBytes = minPeerBytes
	}
	if explicitBytes != nil {
		maxPeerBytes = *explicitBytes
		if maxPeerBytes < minPeerBytes || maxPeerBytes > 536870912 {
			return TransportConfig{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "transport.max_peer_admitted_bytes",
				"max_peer_admitted_bytes=%d must be in %d..536870912", maxPeerBytes, minPeerBytes)
		}
	}

	return TransportConfig{
		MaxIdentityBytes:         maxID,
		MaxAppendEntries:         maxEntries,
		MaxOrdinaryFrameBytes:    maxOrdinary,
		MaxSnapshotFrameBytes:    maxSnapshotFrame,
		AttemptTimeoutMS:         attemptMS,
		HandlerBudgetMS:          handlerMS,
		SnapshotAttemptBudgetMS:  snapAttemptMS,
		DialTimeoutMS:            dialMS,
		ResponseHeaderTimeoutMS:  respHeaderMS,
		HeaderReadTimeoutMS:      headerReadMS,
		IdleConnTimeoutMS:        idleConnMS,
		ShutdownTimeoutMS:        shutdownMS,
		MaxHTTPHeaderBytes:       maxHeaderBytes,
		MaxInflightPerPeer:       maxInflightPeer,
		MaxAdmittedPeerRequests:  maxAdmittedPeer,
		ControlReserveSlots:      ctrlReserve,
		MaxAdmittedClientReq:     maxAdmittedClient,
		MaxPeerConnections:       maxPeerConns,
		MaxClientConnections:     maxClientConns,
		MaxSnapshotAdmittedSlots: maxSnapSlots,
		MaxPeerAdmittedBytes:     maxPeerBytes,
		AllowPrivateNetwork:      allowPrivate,
	}, nil
}

func checkPositiveMS(field string, v, maxMS int64) error {
	if v <= 0 || v > math.MaxInt64/int64(time.Millisecond) || v > maxMS {
		return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, field,
			"%s=%d must be in 1..%d", field, v, maxMS)
	}
	return nil
}
