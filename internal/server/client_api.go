// Package server owns the public client HTTP adapter and the dual-listener
// transport, consensus-only, and replicated state-machine lifecycle coordinators.
package server

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raftstore"
	"veritydb/internal/transport"
	"veritydb/internal/transport/wire"
	"veritydb/pkg/protocol"
)

const (
	defaultReadConcurrency  = 32
	defaultReadMemoryBudget = 64 << 20
)

// ConsensusPeerStatus summarizes one remote peer's replication status cleanly without losing uint64 precision.
type ConsensusPeerStatus struct {
	NodeID          string                `json:"node_id"`
	NextIndex       protocol.Uint64String `json:"next_index"`
	MatchIndex      protocol.Uint64String `json:"match_index"`
	Inflight        bool                  `json:"inflight"`
	Contradicted    bool                  `json:"contradicted,omitempty"`
	ConsecutiveErrs protocol.Uint64String `json:"consecutive_errs,omitempty"`
}

// ConsensusStatus exposes truthful Raft and state-machine progress without fabricating global quorum guarantees.
type ConsensusStatus struct {
	Incarnation               protocol.Uint64String     `json:"incarnation"`
	Healthy                   bool                      `json:"healthy"`
	UnhealthyReason           string                    `json:"unhealthy_reason,omitempty"`
	Role                      string                    `json:"role"`
	CurrentTerm               protocol.Uint64String     `json:"current_term"`
	VotedFor                  string                    `json:"voted_for,omitempty"`
	LeaderHint                string                    `json:"leader_hint,omitempty"`
	LeaderHintTerm            protocol.Uint64String     `json:"leader_hint_term,omitempty"`
	SelectedGeneration        protocol.Uint64String     `json:"selected_generation"`
	IdentityDigest            string                    `json:"identity_digest"`
	VoterSetDigest            string                    `json:"voter_set_digest"`
	BaseIndex                 protocol.Uint64String     `json:"base_index"`
	BaseTerm                  protocol.Uint64String     `json:"base_term"`
	LastLogIndex              protocol.Uint64String     `json:"last_log_index"`
	LastLogTerm               protocol.Uint64String     `json:"last_log_term"`
	CommitIndex               protocol.Uint64String     `json:"commit_index"`
	ConsumedIndex             protocol.Uint64String     `json:"consumed_index"`
	PublishedAppliedIndex     protocol.Uint64String     `json:"published_applied_index,omitempty"`
	AppliedTerm               protocol.Uint64String     `json:"applied_term,omitempty"`
	CurrentTermNoopIndex      protocol.Uint64String     `json:"current_term_noop_index,omitempty"`
	RecoveryTargetIndex       protocol.Uint64String     `json:"recovery_target_index,omitempty"`
	CurrentTermEntryCommitted bool                      `json:"current_term_entry_committed"`
	LocalReadReady            bool                      `json:"local_read_ready"`
	LeaderAdmissionReady      bool                      `json:"leader_admission_ready"`
	Recovering                bool                      `json:"recovering"`
	ConsumerMode              string                    `json:"consumer_mode"`
	ConsumerFailed            bool                      `json:"consumer_failed,omitempty"`
	LeaderGen                 protocol.Uint64String     `json:"leader_gen,omitempty"`
	ElectionGen               protocol.Uint64String     `json:"election_gen,omitempty"`
	PendingWaiters            int                       `json:"pending_waiters"`
	SnapshotGeneration        protocol.Uint64String     `json:"snapshot_generation,omitempty"`
	SnapshotIndex             protocol.Uint64String     `json:"snapshot_index,omitempty"`
	SnapshotTerm              protocol.Uint64String     `json:"snapshot_term,omitempty"`
	Storage                   *raftstore.StorageMetrics `json:"storage,omitempty"`
	Peers                     []ConsensusPeerStatus     `json:"peers,omitempty"`
}

// ClientStatus exposes truthful node capability and local readiness without exposing user payloads or filesystem paths.
type ClientStatus struct {
	ProtocolVersion         string                        `json:"protocol_version"`
	WireVersion             uint16                        `json:"wire_version"`
	ClusterID               string                        `json:"cluster_id"`
	NodeID                  string                        `json:"node_id"`
	InstanceTokenPrefix     string                        `json:"instance_token_prefix"`
	InstanceTokenDigest     string                        `json:"instance_token_digest"`
	ConfigFingerprint       string                        `json:"config_fingerprint"`
	Mode                    string                        `json:"mode"`
	Live                    bool                          `json:"live"`
	TransportReady          bool                          `json:"transport_ready"`
	LocalReadReady          bool                          `json:"local_read_ready"`
	Recovering              bool                          `json:"recovering"`
	LeaderAdmissionReady    bool                          `json:"leader_admission_ready"`
	ClusterWriteReady       bool                          `json:"cluster_write_ready"`
	StrongReadReady         bool                          `json:"strong_read_ready"`
	Peers                   []string                      `json:"peers"`
	SupportedCapabilities   []string                      `json:"supported_capabilities"`
	UnsupportedCapabilities []string                      `json:"unsupported_capabilities"`
	Diagnostics             transport.DiagnosticsSnapshot `json:"diagnostics"`
	Consensus               *ConsensusStatus              `json:"consensus,omitempty"`
}

type clientTxnRequest struct {
	CommandB64 *string `json:"command_b64"`
}

type clientReadRequest struct {
	KeysB64 []string `json:"keys_b64"`
}

// ClientHandlerOptions configures bounded HTTP admission caps and Phase 07 RSM route callbacks.
type ClientHandlerOptions struct {
	MaxInFlight        int
	MaxReadConcurrency int
	MaxReadBudgetBytes int64
	TxnHandler         http.HandlerFunc
	ReadHandler        http.HandlerFunc
	ReadV2Handler      http.HandlerFunc
}

// ClientHandler serves client health, status, and mode-appropriate transaction/read endpoints.
type ClientHandler struct {
	identity *transport.ClusterIdentity
	alloc    *transport.AttemptAllocator
	statusFn func() ClientStatus
	txnFn    http.HandlerFunc
	readFn   http.HandlerFunc
	readV2Fn http.HandlerFunc

	mu          sync.Mutex
	inFlight    int
	maxInFlight int
	rejected    atomic.Uint64

	readMu        sync.Mutex
	readInFlight  int
	maxReadConc   int
	readBytesUsed int64
	maxReadBudget int64
}

// NewClientHandler constructs the isolated client HTTP handler with default Phase 05 transport-only limits.
func NewClientHandler(identity *transport.ClusterIdentity, alloc *transport.AttemptAllocator, statusFn func() ClientStatus) *ClientHandler {
	return NewClientHandlerWithOptions(identity, alloc, statusFn, ClientHandlerOptions{})
}

// NewClientHandlerWithOptions constructs ClientHandler with configurable handler admission and RSM callbacks.
func NewClientHandlerWithOptions(identity *transport.ClusterIdentity, alloc *transport.AttemptAllocator, statusFn func() ClientStatus, opts ClientHandlerOptions) *ClientHandler {
	maxInFlight := identity.TransportConfig().MaxAdmittedClientReq
	if opts.MaxInFlight > 0 {
		maxInFlight = opts.MaxInFlight
	}
	maxReadConc := opts.MaxReadConcurrency
	if maxReadConc <= 0 {
		maxReadConc = defaultReadConcurrency
	}
	maxReadBudget := opts.MaxReadBudgetBytes
	if maxReadBudget <= 0 {
		maxReadBudget = defaultReadMemoryBudget
	}
	return &ClientHandler{
		identity:      identity,
		alloc:         alloc,
		statusFn:      statusFn,
		txnFn:         opts.TxnHandler,
		readFn:        opts.ReadHandler,
		readV2Fn:      opts.ReadV2Handler,
		maxInFlight:   maxInFlight,
		maxReadConc:   maxReadConc,
		maxReadBudget: maxReadBudget,
	}
}

func (h *ClientHandler) tryAcquire() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.inFlight >= h.maxInFlight {
		return false
	}
	h.inFlight++
	return true
}

func (h *ClientHandler) release() {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.inFlight > 0 {
		h.inFlight--
	}
}

func (h *ClientHandler) tryAcquireReadSlot() bool {
	h.readMu.Lock()
	defer h.readMu.Unlock()
	if h.readInFlight >= h.maxReadConc {
		return false
	}
	h.readInFlight++
	return true
}

func (h *ClientHandler) releaseReadSlot() {
	h.readMu.Lock()
	defer h.readMu.Unlock()
	if h.readInFlight > 0 {
		h.readInFlight--
	}
}

func (h *ClientHandler) reserveReadBytes(n int64) bool {
	if n < 0 {
		return false
	}
	h.readMu.Lock()
	defer h.readMu.Unlock()
	if h.readBytesUsed > h.maxReadBudget || n > h.maxReadBudget-h.readBytesUsed {
		return false
	}
	h.readBytesUsed += n
	return true
}

func (h *ClientHandler) releaseReadBytes(n int64) {
	if n <= 0 {
		return
	}
	h.readMu.Lock()
	defer h.readMu.Unlock()
	h.readBytesUsed -= n
	if h.readBytesUsed < 0 {
		h.readBytesUsed = 0
	}
}

func writeJSON(w http.ResponseWriter, statusCode int, body any) {
	raw, err := json.Marshal(body)
	if err != nil {
		raw = []byte(`{"error":"marshal_failure"}`)
		statusCode = http.StatusInternalServerError
	}
	raw = append(raw, '\n')
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	w.WriteHeader(statusCode)
	_, _ = w.Write(raw)
}

func writeJSONReject(w http.ResponseWriter, statusCode int, body any) {
	raw, err := json.Marshal(body)
	if err != nil {
		raw = []byte(`{"error":"marshal_failure"}`)
		statusCode = http.StatusInternalServerError
	}
	raw = append(raw, '\n')
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	w.Header().Set("Connection", "close")
	w.WriteHeader(statusCode)
	_, _ = w.Write(raw)
}

func isStrictClientURI(r *http.Request) bool {
	if r.URL == nil || r.URL.Scheme != "" || r.URL.Host != "" || r.URL.User != nil || r.URL.ForceQuery || r.URL.RawQuery != "" || r.URL.Fragment != "" {
		return false
	}
	if r.RequestURI != "" && !strings.HasPrefix(r.RequestURI, "/") {
		return false
	}
	if strings.ContainsAny(r.RequestURI, "?#") {
		return false
	}
	if strings.Contains(r.URL.Path, "//") || strings.Contains(r.URL.Path, "/./") || strings.Contains(r.URL.Path, "/../") {
		return false
	}
	return r.URL.EscapedPath() == r.URL.Path
}

func (h *ClientHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !isStrictClientURI(r) {
		h.rejected.Add(1)
		writeJSONReject(w, http.StatusBadRequest, protocol.ErrorEnvelopeFrom(
			model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "uri", "invalid client request URI"),
		))
		return
	}
	if !h.tryAcquire() {
		writeJSONReject(w, http.StatusServiceUnavailable, protocol.ErrorEnvelopeFrom(
			model.NewError(model.ErrOverload, model.CategoryBackpressure, "client_api", "client request admission limit reached"),
		))
		return
	}
	defer h.release()

	switch r.URL.Path {
	case "/health/live":
		if r.Method != http.MethodGet {
			writeJSONReject(w, http.StatusMethodNotAllowed, protocol.ErrorEnvelopeFrom(
				model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "method", "GET required"),
			))
			return
		}
		st := h.statusFn()
		mode := effectiveMode(st.Mode)
		code := http.StatusOK
		state := "live"
		if !st.Live {
			code = http.StatusServiceUnavailable
			state = "unavailable"
		}
		writeJSON(w, code, map[string]any{
			"status":  state,
			"mode":    mode,
			"node_id": st.NodeID,
			"live":    st.Live,
		})

	case "/health/transport-ready":
		if r.Method != http.MethodGet {
			writeJSONReject(w, http.StatusMethodNotAllowed, protocol.ErrorEnvelopeFrom(
				model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "method", "GET required"),
			))
			return
		}
		st := h.statusFn()
		mode := effectiveMode(st.Mode)
		code := http.StatusOK
		state := "ready"
		if !st.TransportReady {
			code = http.StatusServiceUnavailable
			state = "unavailable"
		}
		writeJSON(w, code, map[string]any{
			"status":          state,
			"mode":            mode,
			"node_id":         st.NodeID,
			"transport_ready": st.TransportReady,
		})

	case "/health/ready":
		if r.Method != http.MethodGet {
			writeJSONReject(w, http.StatusMethodNotAllowed, protocol.ErrorEnvelopeFrom(
				model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "method", "GET required"),
			))
			return
		}
		st := h.statusFn()
		mode := effectiveMode(st.Mode)
		if mode != "replicated-rsm" {
			reason := "CONSENSUS_NOT_IMPLEMENTED"
			if mode == "consensus-only" {
				reason = "STATE_MACHINE_NOT_IMPLEMENTED"
			}
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{
				"status":              "unavailable",
				"mode":                mode,
				"code":                model.ErrNotImplemented,
				"reason":              reason,
				"node_id":             st.NodeID,
				"transport_ready":     st.TransportReady,
				"cluster_write_ready": false,
				"strong_read_ready":   false,
			})
			return
		}
		healthy := st.Live && st.TransportReady && st.Consensus != nil && st.Consensus.Healthy && !st.Consensus.ConsumerFailed
		if healthy && st.LocalReadReady {
			writeJSON(w, http.StatusOK, map[string]any{
				"status":                 "ready",
				"mode":                   mode,
				"node_id":                st.NodeID,
				"transport_ready":        st.TransportReady,
				"local_serving_eligible": true,
				"local_read_ready":       true,
				"leader_admission_ready": st.LeaderAdmissionReady,
				"quorum_proof":           false,
				"cluster_write_ready":    false,
				"strong_read_ready":      st.StrongReadReady,
			})
			return
		}
		reason := "RECOVERING_COMMIT_KNOWLEDGE"
		code := model.ErrVersionUnavailable
		statusLabel := "recovering"
		if !healthy {
			reason = "STATE_MACHINE_UNHEALTHY"
			code = model.ErrPoisoned
			statusLabel = "unavailable"
		}
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"status":                 statusLabel,
			"mode":                   mode,
			"code":                   code,
			"reason":                 reason,
			"node_id":                st.NodeID,
			"transport_ready":        st.TransportReady,
			"local_serving_eligible": false,
			"local_read_ready":       st.LocalReadReady,
			"leader_admission_ready": false,
			"cluster_write_ready":    false,
			"strong_read_ready":      false,
		})

	case "/v1/status":
		if r.Method != http.MethodGet {
			writeJSONReject(w, http.StatusMethodNotAllowed, protocol.ErrorEnvelopeFrom(
				model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "method", "GET required"),
			))
			return
		}
		st := h.statusFn()
		code := http.StatusOK
		if !st.Live {
			code = http.StatusServiceUnavailable
		}
		writeJSON(w, code, st)

	case "/v1/transactions":
		if r.Method != http.MethodPost {
			writeJSONReject(w, http.StatusMethodNotAllowed, protocol.ErrorEnvelopeFrom(
				model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "method", "POST required"),
			))
			return
		}
		if h.txnFn != nil {
			h.txnFn(w, r)
			return
		}
		h.handleUnsupportedTxn(w, r)

	case "/v1/read":
		if r.Method != http.MethodPost {
			writeJSONReject(w, http.StatusMethodNotAllowed, protocol.ErrorEnvelopeFrom(
				model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "method", "POST required"),
			))
			return
		}
		if h.readFn != nil {
			h.readFn(w, r)
			return
		}
		h.handleUnsupportedRead(w, r)

	case "/v2/read":
		if r.Method != http.MethodPost {
			writeJSONReject(w, http.StatusMethodNotAllowed, protocol.ErrorEnvelopeFrom(
				model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "method", "POST required"),
			))
			return
		}
		if h.readV2Fn != nil {
			h.readV2Fn(w, r)
			return
		}
		writeJSON(w, http.StatusNotImplemented, protocol.ErrorEnvelopeFrom(
			model.NewError(model.ErrNotImplemented, model.CategoryUnsupported, "read_v2",
				"version-2 distributed read endpoint is not active in this mode"),
		))

	default:
		// Includes /peer/* attempts sent to the client listener.
		h.rejected.Add(1)
		writeJSONReject(w, http.StatusNotFound, protocol.ErrorEnvelopeFrom(
			model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "route", "route %q not found on client listener", r.URL.Path),
		))
	}
}

func effectiveMode(m string) string {
	if m == "" {
		return "transport-only"
	}
	return m
}

func isJSONContentType(r *http.Request) bool {
	vals := r.Header.Values("Content-Type")
	if len(vals) != 1 {
		return false
	}
	v := strings.TrimSpace(vals[0])
	return v == "application/json" || strings.EqualFold(v, "application/json; charset=utf-8")
}

func (h *ClientHandler) readStrictBody(r *http.Request) ([]byte, int, error) {
	if !isJSONContentType(r) {
		return nil, http.StatusUnsupportedMediaType, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "content_type",
			"Content-Type application/json required")
	}
	if ceVals := r.Header.Values("Content-Encoding"); len(ceVals) > 0 && !(len(ceVals) == 1 && strings.ToLower(ceVals[0]) == "identity") {
		return nil, http.StatusUnsupportedMediaType, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "content_encoding",
			"compressed client request bodies are prohibited")
	}
	maxBody := h.identity.OperationalConfig().MaxHTTPBodyBytes
	if r.ContentLength > int64(maxBody) {
		return nil, http.StatusRequestEntityTooLarge, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "body",
			"client request body %d exceeds limit %d", r.ContentLength, maxBody)
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, int64(maxBody)+1))
	if err != nil {
		return nil, http.StatusBadRequest, model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "body",
			"failed reading client body", err)
	}
	if len(body) > maxBody {
		return nil, http.StatusRequestEntityTooLarge, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "body",
			"client request body exceeds limit %d", maxBody)
	}
	return body, 0, nil
}

func decodeCanonicalBase64Strict(s string, maxDecoded int, field string) ([]byte, error) {
	if strings.ContainsAny(s, "\r\n") {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, field, "base64 must not contain CR or LF")
	}
	if base64.StdEncoding.DecodedLen(len(s)) > maxDecoded+2 {
		return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, field,
			"base64 payload exceeds maximum %d decoded bytes", maxDecoded)
	}
	raw, err := base64.StdEncoding.Strict().DecodeString(s)
	if err != nil {
		return nil, model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, field, "invalid strict base64", err)
	}
	if len(raw) > maxDecoded {
		return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, field,
			"decoded payload %d exceeds cap %d", len(raw), maxDecoded)
	}
	return raw, nil
}

func (h *ClientHandler) handleUnsupportedTxn(w http.ResponseWriter, r *http.Request) {
	body, status, err := h.readStrictBody(r)
	if err != nil {
		writeJSONReject(w, status, protocol.ErrorEnvelopeFrom(err))
		return
	}
	var req clientTxnRequest
	if err := config.DecodeStrictJSONObject(body, &req, model.ErrInvalidCommand, model.CategoryValidation); err != nil {
		writeJSON(w, http.StatusBadRequest, protocol.ErrorEnvelopeFrom(err))
		return
	}
	if req.CommandB64 == nil || *req.CommandB64 == "" {
		writeJSON(w, http.StatusBadRequest, protocol.ErrorEnvelopeFrom(
			model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "command_b64", "command_b64 is required"),
		))
		return
	}
	limits := h.identity.Limits()
	cmdBytes, err := decodeCanonicalBase64Strict(*req.CommandB64, limits.MaxCommandBytes, "command_b64")
	if err != nil {
		writeJSON(w, http.StatusBadRequest, protocol.ErrorEnvelopeFrom(err))
		return
	}
	if _, err := model.DecodeUserCommand(cmdBytes, limits); err != nil {
		writeJSON(w, http.StatusBadRequest, protocol.ErrorEnvelopeFrom(err))
		return
	}
	writeJSON(w, http.StatusNotImplemented, protocol.ErrorEnvelopeFrom(
		model.FormatCodedError(model.ErrNotImplemented, model.CategoryUnsupported, "mode",
			"distributed transactions are not active in %s non-RSM mode (enable replicated-rsm mode via verityd serve)",
			protocol.PhaseIdentifier),
	))
}

func (h *ClientHandler) handleUnsupportedRead(w http.ResponseWriter, r *http.Request) {
	body, status, err := h.readStrictBody(r)
	if err != nil {
		writeJSONReject(w, status, protocol.ErrorEnvelopeFrom(err))
		return
	}
	var req clientReadRequest
	if err := config.DecodeStrictJSONObject(body, &req, model.ErrInvalidCommand, model.CategoryValidation); err != nil {
		writeJSON(w, http.StatusBadRequest, protocol.ErrorEnvelopeFrom(err))
		return
	}
	limits := h.identity.Limits()
	if len(req.KeysB64) == 0 || len(req.KeysB64) > limits.MaxReadBatchKeys {
		writeJSON(w, http.StatusBadRequest, protocol.ErrorEnvelopeFrom(
			model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "keys_b64",
				"keys_b64 count %d must be in 1..%d", len(req.KeysB64), limits.MaxReadBatchKeys),
		))
		return
	}
	for i, kb64 := range req.KeysB64 {
		keyBytes, err := decodeCanonicalBase64Strict(kb64, limits.MaxKeyBytes, fmt.Sprintf("keys_b64[%d]", i))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, protocol.ErrorEnvelopeFrom(err))
			return
		}
		if len(keyBytes) == 0 {
			writeJSON(w, http.StatusBadRequest, protocol.ErrorEnvelopeFrom(
				model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, fmt.Sprintf("keys_b64[%d]", i),
					"read key must be non-empty"),
			))
			return
		}
	}
	writeJSON(w, http.StatusNotImplemented, protocol.ErrorEnvelopeFrom(
		model.FormatCodedError(model.ErrNotImplemented, model.CategoryUnsupported, "mode",
			"linearizable distributed reads are not implemented in %s non-RSM mode (linearizable reads begin in Phase 09)",
			protocol.PhaseIdentifier),
	))
}

var _ = wire.RoutePeerRPC
