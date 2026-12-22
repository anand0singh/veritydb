// Package transport defines VerityDB's bounded peer communication contract,
// static cluster identity resolution, attempt correlation, operational errors,
// and diagnostic counters without coupling to consensus state or durable logs.
package transport

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/transport/wire"
)

// TransportErrorCode identifies the canonical local operational classification of a failed peer call.
type TransportErrorCode string

const (
	ErrInvalidArgument   TransportErrorCode = "TRANSPORT_INVALID_ARGUMENT"
	ErrUnknownTarget     TransportErrorCode = "TRANSPORT_UNKNOWN_TARGET"
	ErrSequenceExhausted TransportErrorCode = "TRANSPORT_SEQUENCE_EXHAUSTED"
	ErrRandomnessFailed  TransportErrorCode = "TRANSPORT_RANDOMNESS_FAILED"
	ErrOverloaded        TransportErrorCode = "TRANSPORT_OVERLOADED"
	ErrCanceled          TransportErrorCode = "TRANSPORT_CANCELED"
	ErrTimeout           TransportErrorCode = "TRANSPORT_TIMEOUT"
	ErrClosed            TransportErrorCode = "TRANSPORT_CLOSED"
	ErrDialFailed        TransportErrorCode = "TRANSPORT_DIAL_FAILED"
	ErrConnFailed        TransportErrorCode = "TRANSPORT_CONN_FAILED"
	ErrHTTPRejected      TransportErrorCode = "TRANSPORT_HTTP_REJECTED"
	ErrMalformedResponse TransportErrorCode = "TRANSPORT_MALFORMED_RESPONSE"
	ErrMismatchedResp    TransportErrorCode = "TRANSPORT_MISMATCHED_RESPONSE"
	ErrRemoteUnsupported TransportErrorCode = "TRANSPORT_REMOTE_UNSUPPORTED"
	ErrRemoteDeadline    TransportErrorCode = "TRANSPORT_REMOTE_DEADLINE"
	ErrRemoteInternal    TransportErrorCode = "TRANSPORT_REMOTE_INTERNAL"
)

// TransportError separates network/framing/overload observations from Raft rejections.
// DeliveryUncertain=true warns future consensus owners that the receiver may still process
// or have processed the request despite local failure or timeout.
type TransportError struct {
	Code              TransportErrorCode
	RemoteStatus      wire.StatusCode
	DeliveryUncertain bool
	Retryable         bool
	Attempt           AttemptMeta
	Message           string
	Cause             error
}

func (e *TransportError) Error() string {
	if e == nil {
		return "<nil>"
	}
	unc := "not_sent"
	if e.DeliveryUncertain {
		unc = "delivery_uncertain"
	}
	base := fmt.Sprintf("%s (%s): %s", e.Code, unc, e.Message)
	if e.Cause != nil {
		return base + ": " + e.Cause.Error()
	}
	return base
}

func (e *TransportError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// Is allows errors.Is matching against another *TransportError by Code (or against underlying Cause via Unwrap).
func (e *TransportError) Is(target error) bool {
	if e == nil {
		return false
	}
	t, ok := target.(*TransportError)
	if !ok || t == nil {
		return false
	}
	return e.Code == t.Code
}

// ErrorCodeOf extracts the TransportErrorCode if err wraps a *TransportError.
func ErrorCodeOf(err error) (TransportErrorCode, bool) {
	var te *TransportError
	if errors.As(err, &te) && te != nil {
		return te.Code, true
	}
	return "", false
}

// SentinelError returns a lightweight sentinel *TransportError matching by Code.
func SentinelError(code TransportErrorCode) error {
	return &TransportError{Code: code}
}

// CallerContext holds local-only caller metadata (e.g. future Raft role/term generation)
// carried unchanged onto CallResult and TransportError without appearing on the wire.
type CallerContext struct {
	Generation uint64
	Purpose    string
}

// AttemptMeta records the immutable correlation identity for one outbound call attempt.
type AttemptMeta struct {
	ClusterID     model.ClusterID
	InstanceToken [16]byte
	AttemptSeq    uint64
	SourceNodeID  string
	TargetNodeID  string
	Method        wire.Method
	Caller        CallerContext
}

// CallResult represents one correlated successful peer response (HTTP 200 & wire StatusOK).
type CallResult struct {
	Attempt AttemptMeta
	Status  wire.StatusCode
	Payload wire.Payload // Owned deep copy; safe against subsequent caller/network mutations.
	Elapsed time.Duration
}

// InboundRequest presents a validated, owned peer RPC payload to a PeerHandler.
type InboundRequest struct {
	SourceNodeID  string
	ClusterID     model.ClusterID
	Method        wire.Method
	InstanceToken [16]byte
	AttemptSeq    uint64
	Payload       wire.Payload
}

// OutboundReply conveys either a normal method payload (StatusOK) or a bounded wire StatusCode.
// Envelope source, destination, cluster, method, token, and sequence are always populated by transport.
type OutboundReply struct {
	Status  wire.StatusCode
	Payload wire.Payload
}

// PeerHandler handles pre-validated, identity-checked inbound peer frames.
type PeerHandler interface {
	HandlePeerRequest(ctx context.Context, req InboundRequest) (OutboundReply, error)
}

// PeerCaller sends bounded RPC attempts to static configured remote peers.
type PeerCaller interface {
	Call(ctx context.Context, peerID string, caller CallerContext, method wire.Method, req wire.Payload) (CallResult, error)
	Identity() *ClusterIdentity
	Token() [16]byte
	Diagnostics() DiagnosticsSnapshot
	Close() error
}

// DiagnosticsSnapshot reports synchronized transport runtime counters without leaking secrets or user data.
type DiagnosticsSnapshot struct {
	ClusterID          string            `json:"cluster_id"`
	NodeID             string            `json:"node_id"`
	TokenPrefixHex     string            `json:"token_prefix_hex"`
	OutboundAttempts   uint64            `json:"outbound_attempts"`
	OutboundSuccess    uint64            `json:"outbound_success"`
	OutboundErrors     uint64            `json:"outbound_errors"`
	OutboundUncertain  uint64            `json:"outbound_uncertain"`
	OutboundOverloaded uint64            `json:"outbound_overloaded"`
	InboundAdmitted    uint64            `json:"inbound_admitted"`
	InboundRejected    uint64            `json:"inbound_rejected"`
	InboundOverloaded  uint64            `json:"inbound_overloaded"`
	InboundMismatches  uint64            `json:"inbound_mismatches"`
	InflightOutgoing   int64             `json:"inflight_outgoing"`
	InflightIncoming   int64             `json:"inflight_incoming"`
	ActiveConnections  int64             `json:"active_connections"`
	RejectedConns      uint64            `json:"rejected_connections"`
	AdmittedBytes      int64             `json:"admitted_bytes"`
	PeakInflightOut    int64             `json:"peak_inflight_outgoing"`
	PeakInflightIn     int64             `json:"peak_inflight_incoming"`
	PeakConnections    int64             `json:"peak_connections"`
	PeakAdmittedBytes  int64             `json:"peak_admitted_bytes"`
	ByMethod           map[string]uint64 `json:"by_method,omitempty"`
}

// AttemptAllocator generates a crypto-random 128-bit instance token and strictly monotonic
// nonzero attempt sequence numbers, failing closed before uint64 wraparound.
type AttemptAllocator struct {
	token [16]byte
	seq   atomic.Uint64
}

// NewAttemptAllocator draws a nonzero 128-bit token from crypto/rand.Reader starting at sequence 1.
func NewAttemptAllocator() (*AttemptAllocator, error) {
	return NewAttemptAllocatorFromReader(rand.Reader, 0)
}

// NewAttemptAllocatorFromReader draws a nonzero 128-bit token from r (explicit injection for tests)
// and initializes the sequence counter so the first call yields initialSeq+1 (initialSeq=0 -> 1).
func NewAttemptAllocatorFromReader(r io.Reader, initialSeq uint64) (*AttemptAllocator, error) {
	if r == nil {
		return nil, &TransportError{
			Code:    ErrRandomnessFailed,
			Message: "entropy reader is required for attempt token initialization",
		}
	}
	var tok [16]byte
	if _, err := io.ReadFull(r, tok[:]); err != nil {
		return nil, &TransportError{
			Code:    ErrRandomnessFailed,
			Message: "failed reading 128-bit ephemeral instance token",
			Cause:   err,
		}
	}
	allZero := true
	for _, b := range tok {
		if b != 0 {
			allZero = false
			break
		}
	}
	if allZero {
		return nil, &TransportError{
			Code:    ErrRandomnessFailed,
			Message: "entropy reader produced invalid all-zero instance token",
		}
	}
	if initialSeq == ^uint64(0) {
		return nil, &TransportError{
			Code:    ErrSequenceExhausted,
			Message: "initial sequence already at uint64 max",
		}
	}
	a := &AttemptAllocator{token: tok}
	a.seq.Store(initialSeq)
	return a, nil
}

// Token returns an immutable value copy of the 128-bit instance token.
func (a *AttemptAllocator) Token() [16]byte {
	return a.token
}

// TokenPrefixHex returns a non-secret 8-char hex prefix suitable for metrics/status display.
func (a *AttemptAllocator) TokenPrefixHex() string {
	return hex.EncodeToString(a.token[:4])
}

// NextSequence allocates a strictly monotonic nonzero attempt sequence without wrap.
func (a *AttemptAllocator) NextSequence() (uint64, error) {
	for {
		cur := a.seq.Load()
		if cur == ^uint64(0) {
			return 0, &TransportError{
				Code:    ErrSequenceExhausted,
				Message: "attempt sequence exhausted before uint64 wraparound",
			}
		}
		next := cur + 1
		if a.seq.CompareAndSwap(cur, next) {
			return next, nil
		}
	}
}

// ClusterIdentity holds an immutable validated view of cluster identity, local node, and static peer endpoints.
type ClusterIdentity struct {
	clusterID   model.ClusterID
	local       config.MemberConfig
	peersSorted []config.MemberConfig
	peersByID   map[string]config.MemberConfig
	limits      model.Limits
	operational config.OperationalConfig
	transport   config.TransportConfig
	fingerprint [32]byte
}

// NewClusterIdentity builds an immutable static identity map for localNodeID from cfg.
func NewClusterIdentity(cfg config.ClusterConfig, localNodeID string) (*ClusterIdentity, error) {
	if err := model.ValidateNodeID(localNodeID); err != nil {
		return nil, &TransportError{
			Code:    ErrInvalidArgument,
			Message: fmt.Sprintf("invalid local node_id %q", localNodeID),
			Cause:   err,
		}
	}
	local, ok := cfg.MemberByNodeID(localNodeID)
	if !ok {
		return nil, &TransportError{
			Code:    ErrUnknownTarget,
			Message: fmt.Sprintf("local node_id %q not present in static cluster membership", localNodeID),
		}
	}

	if !cfg.Transport.AllowPrivateNetwork {
		for _, m := range cfg.Members {
			if err := config.ValidateLoopbackEndpoint("peer_addr", m.PeerAddr); err != nil {
				return nil, &TransportError{
					Code:    ErrInvalidArgument,
					Message: "non-loopback peer_addr prohibited without allow_private_network=true",
					Cause:   err,
				}
			}
			if err := config.ValidateLoopbackEndpoint("client_addr", m.ClientAddr); err != nil {
				return nil, &TransportError{
					Code:    ErrInvalidArgument,
					Message: "non-loopback client_addr prohibited without allow_private_network=true",
					Cause:   err,
				}
			}
		}
	}

	sorted := cfg.SortedMembers()
	peersByID := make(map[string]config.MemberConfig, config.ExpectedVoterCount-1)
	peersList := make([]config.MemberConfig, 0, config.ExpectedVoterCount-1)
	for _, m := range sorted {
		if m.NodeID == localNodeID {
			continue
		}
		peersByID[m.NodeID] = m
		peersList = append(peersList, m)
	}

	return &ClusterIdentity{
		clusterID:   cfg.ClusterID,
		local:       local,
		peersSorted: peersList,
		peersByID:   peersByID,
		limits:      cfg.Limits,
		operational: cfg.Operational,
		transport:   cfg.Transport,
		fingerprint: cfg.SemanticFingerprint(),
	}, nil
}

func (c *ClusterIdentity) ClusterID() model.ClusterID              { return c.clusterID }
func (c *ClusterIdentity) LocalMember() config.MemberConfig        { return c.local }
func (c *ClusterIdentity) TransportConfig() config.TransportConfig { return c.transport }
func (c *ClusterIdentity) OperationalConfig() config.OperationalConfig {
	return c.operational
}
func (c *ClusterIdentity) Limits() model.Limits   { return c.limits }
func (c *ClusterIdentity) FingerprintHex() string { return hex.EncodeToString(c.fingerprint[:]) }
func (c *ClusterIdentity) Peers() []config.MemberConfig {
	return append([]config.MemberConfig(nil), c.peersSorted...)
}

// ResolveRemotePeer returns the configured remote peer or rejects unknown/self targets before dial.
func (c *ClusterIdentity) ResolveRemotePeer(peerID string) (config.MemberConfig, error) {
	if peerID == "" {
		return config.MemberConfig{}, &TransportError{
			Code:    ErrInvalidArgument,
			Message: "target peer_id must not be empty",
		}
	}
	if peerID == c.local.NodeID {
		return config.MemberConfig{}, &TransportError{
			Code:    ErrUnknownTarget,
			Message: fmt.Sprintf("self-call to local node %q is prohibited on peer transport", peerID),
		}
	}
	m, ok := c.peersByID[peerID]
	if !ok {
		return config.MemberConfig{}, &TransportError{
			Code:    ErrUnknownTarget,
			Message: fmt.Sprintf("unknown target peer %q outside static membership", peerID),
		}
	}
	return m, nil
}

// ValidateInboundHeader enforces cluster match, known source != self, and destination == self.
func (c *ClusterIdentity) ValidateInboundHeader(h wire.EnvelopeHeader) (string, error) {
	src, dst, err := wire.ValidateVerityIdentities(h, c.clusterID)
	if err != nil {
		return "", err
	}
	if dst != c.local.NodeID {
		return "", model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "destination",
			"request destination %q does not match local node %q", dst, c.local.NodeID)
	}
	if src == c.local.NodeID {
		return "", model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "source",
			"request source equals local destination")
	}
	if _, ok := c.peersByID[src]; !ok {
		return "", model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "source",
			"unknown source peer %q", src)
	}
	return src, nil
}

// OrdinaryBounds returns exact DecodeBounds for /peer/v1/rpc from configuration.
func (c *ClusterIdentity) OrdinaryBounds() wire.DecodeBounds {
	return wire.DecodeBounds{
		MaxIdentityBytes:         c.transport.MaxIdentityBytes,
		MaxFrameBytes:            c.transport.MaxOrdinaryFrameBytes,
		MaxAppendEntries:         c.transport.MaxAppendEntries,
		CommandLimits:            c.limits,
		MaxSnapshotChunkBytes:    c.operational.MaxSnapshotChunkBytes,
		MaxDeclaredImageBytes:    wire.DefaultMaxDeclaredImageBytes,
		AllowedRoute:             wire.RoutePeerRPC,
		RejectNonMonotoneEntries: true,
	}
}

// SnapshotBounds returns exact DecodeBounds for /peer/v1/snapshot-chunk from configuration.
func (c *ClusterIdentity) SnapshotBounds() wire.DecodeBounds {
	b := c.OrdinaryBounds()
	b.MaxFrameBytes = c.transport.MaxSnapshotFrameBytes
	b.AllowedRoute = wire.RouteSnapshotChunk
	return b
}

// BoundsForMethod returns the exact route DecodeBounds for method.
func (c *ClusterIdentity) BoundsForMethod(method wire.Method) (wire.DecodeBounds, error) {
	spec, ok := wire.LookupMethod(method)
	if !ok {
		return wire.DecodeBounds{}, &TransportError{
			Code:    ErrInvalidArgument,
			Message: fmt.Sprintf("unknown method %d", method),
		}
	}
	if spec.SnapshotChannel {
		return c.SnapshotBounds(), nil
	}
	return c.OrdinaryBounds(), nil
}

// PeerURL constructs the fixed canonical URL for a validated MemberConfig and registered route.
func PeerURL(m config.MemberConfig, route string) string {
	return "http://" + m.PeerAddr + route
}

// BuildRequestFrame validates and encodes a deep-copied outbound wire request for AttemptMeta.
func BuildRequestFrame(meta AttemptMeta, req wire.Payload, bounds wire.DecodeBounds) ([]byte, wire.Payload, error) {
	owned := req.Clone()
	frame := wire.Frame{
		Header: wire.EnvelopeHeader{
			Version:       wire.Version,
			Direction:     wire.DirectionRequest,
			Method:        meta.Method,
			Status:        wire.StatusOK,
			InstanceToken: meta.InstanceToken,
			AttemptSeq:    meta.AttemptSeq,
			Cluster:       bytes.Clone(meta.ClusterID[:]),
			Source:        []byte(meta.SourceNodeID),
			Destination:   []byte(meta.TargetNodeID),
		},
		Payload: owned,
	}
	raw, err := wire.EncodeFrame(frame, bounds)
	if err != nil {
		return nil, wire.Payload{}, &TransportError{
			Code:    ErrInvalidArgument,
			Attempt: meta,
			Message: "failed encoding outbound request frame",
			Cause:   err,
		}
	}
	return raw, owned, nil
}

// ValidateCorrelatedResponse decodes respBytes, enforces the full 7-tuple correlation against meta,
// maps nonzero operational statuses distinctly, and enforces per-method contextual consistency.
func ValidateCorrelatedResponse(meta AttemptMeta, req wire.Payload, respBytes []byte, bounds wire.DecodeBounds) (wire.Frame, error) {
	frame, err := wire.DecodeFrame(respBytes, bounds)
	if err != nil {
		return wire.Frame{}, &TransportError{
			Code:              ErrMalformedResponse,
			Attempt:           meta,
			DeliveryUncertain: true,
			Message:           "malformed peer response frame",
			Cause:             err,
		}
	}

	h := frame.Header
	if h.Direction != wire.DirectionResponse ||
		h.Version != wire.Version ||
		!bytes.Equal(h.Cluster, meta.ClusterID[:]) ||
		string(h.Source) != meta.TargetNodeID ||
		string(h.Destination) != meta.SourceNodeID ||
		h.Method != meta.Method ||
		h.InstanceToken != meta.InstanceToken ||
		h.AttemptSeq != meta.AttemptSeq {
		return wire.Frame{}, &TransportError{
			Code:              ErrMismatchedResp,
			Attempt:           meta,
			DeliveryUncertain: true,
			Message:           "peer response failed 7-tuple correlation check",
		}
	}

	if h.Status != wire.StatusOK {
		return wire.Frame{}, ErrorFromRemoteStatus(h.Status, meta)
	}

	switch meta.Method {
	case wire.MethodProbe:
		if req.ProbeReq == nil || frame.Payload.ProbeResp == nil || !bytes.Equal(frame.Payload.ProbeResp.Challenge, req.ProbeReq.Challenge) {
			return wire.Frame{}, &TransportError{
				Code:              ErrMismatchedResp,
				Attempt:           meta,
				DeliveryUncertain: true,
				Message:           "probe response challenge mismatch",
			}
		}
	case wire.MethodRequestVote:
		if req.VoteReq == nil {
			return wire.Frame{}, &TransportError{
				Code:              ErrInvalidArgument,
				Attempt:           meta,
				DeliveryUncertain: true,
				Message:           "RequestVote request payload missing for correlation",
			}
		}
		if frame.Payload.VoteResp == nil {
			return wire.Frame{}, &TransportError{
				Code:              ErrMalformedResponse,
				Attempt:           meta,
				DeliveryUncertain: true,
				Message:           "RequestVote response payload missing",
			}
		}
		if err := wire.ValidateRequestVoteResponseContext(*req.VoteReq, *frame.Payload.VoteResp); err != nil {
			return wire.Frame{}, &TransportError{
				Code:              ErrMismatchedResp,
				Attempt:           meta,
				DeliveryUncertain: true,
				Message:           "RequestVote response failed attempt context validation",
				Cause:             err,
			}
		}
	case wire.MethodAppendEntries:
		if req.AppendReq == nil {
			return wire.Frame{}, &TransportError{
				Code:              ErrInvalidArgument,
				Attempt:           meta,
				DeliveryUncertain: true,
				Message:           "AppendEntries request payload missing for correlation",
			}
		}
		if frame.Payload.AppendResp == nil {
			return wire.Frame{}, &TransportError{
				Code:              ErrMalformedResponse,
				Attempt:           meta,
				DeliveryUncertain: true,
				Message:           "AppendEntries response payload missing",
			}
		}
		if err := wire.ValidateAppendEntriesResponseContext(*req.AppendReq, *frame.Payload.AppendResp); err != nil {
			return wire.Frame{}, &TransportError{
				Code:              ErrMismatchedResp,
				Attempt:           meta,
				DeliveryUncertain: true,
				Message:           "AppendEntries response failed attempt context validation",
				Cause:             err,
			}
		}
	case wire.MethodInstallSnapshot:
		if req.SnapshotReq == nil {
			return wire.Frame{}, &TransportError{
				Code:              ErrInvalidArgument,
				Attempt:           meta,
				DeliveryUncertain: true,
				Message:           "InstallSnapshot request payload missing for correlation",
			}
		}
		if frame.Payload.SnapshotResp == nil {
			return wire.Frame{}, &TransportError{
				Code:              ErrMalformedResponse,
				Attempt:           meta,
				DeliveryUncertain: true,
				Message:           "InstallSnapshot response payload missing",
			}
		}
		if err := wire.ValidateInstallSnapshotResponseContext(*req.SnapshotReq, *frame.Payload.SnapshotResp); err != nil {
			return wire.Frame{}, &TransportError{
				Code:              ErrMismatchedResp,
				Attempt:           meta,
				DeliveryUncertain: true,
				Message:           "InstallSnapshot response failed attempt context validation",
				Cause:             err,
			}
		}
	}

	return frame, nil
}

// ErrorFromRemoteStatus maps a correlated wire nonzero StatusCode into a typed TransportError.
func ErrorFromRemoteStatus(status wire.StatusCode, meta AttemptMeta) error {
	switch status {
	case wire.StatusUnsupportedCapability:
		return &TransportError{
			Code:              ErrRemoteUnsupported,
			RemoteStatus:      status,
			DeliveryUncertain: false,
			Retryable:         false,
			Attempt:           meta,
			Message:           "remote peer returned StatusUnsupportedCapability",
		}
	case wire.StatusOverloaded:
		return &TransportError{
			Code:              ErrOverloaded,
			RemoteStatus:      status,
			DeliveryUncertain: false,
			Retryable:         true,
			Attempt:           meta,
			Message:           "remote peer returned StatusOverloaded",
		}
	case wire.StatusReceiverDeadline:
		return &TransportError{
			Code:              ErrRemoteDeadline,
			RemoteStatus:      status,
			DeliveryUncertain: true,
			Retryable:         true,
			Attempt:           meta,
			Message:           "remote peer handler budget expired (delivery uncertain)",
		}
	case wire.StatusShuttingDown:
		return &TransportError{
			Code:              ErrRemoteInternal,
			RemoteStatus:      status,
			DeliveryUncertain: true,
			Retryable:         true,
			Attempt:           meta,
			Message:           "remote peer is shutting down",
		}
	default:
		return &TransportError{
			Code:              ErrRemoteInternal,
			RemoteStatus:      status,
			DeliveryUncertain: true,
			Retryable:         true,
			Attempt:           meta,
			Message:           fmt.Sprintf("remote peer returned operational status %s", status),
		}
	}
}
