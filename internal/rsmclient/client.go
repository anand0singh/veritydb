// Package rsmclient provides VerityDB's narrow Phase 07 one-attempt HTTP client helper
// for status inspection, single-submission transaction execution, and explicit LOCAL/HISTORICAL
// read subset queries. Automatic POST retry and session deduplication belong to Phase 08+.
package rsmclient

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/session"
	"veritydb/internal/txncodec"
	"veritydb/pkg/protocol"
)

const (
	defaultMaxTxnStatusBodyBytes = 4 << 20
	defaultMaxReadBodyBytes      = 26 << 20
	maxAllowedRedirectCode       = 399
)

// Client is a bounded single-attempt HTTP/1.1 client with zero proxy leakage, disabled redirects,
// zero automatic retries on POST, and strict JSON/identity/correlation verification.
type Client struct {
	httpCl           *http.Client
	transport        *http.Transport
	expectedCluster  string
	allowedEndpoints map[string]string // baseURL ("http://host:port") -> expected nodeID (optional)
	limits           model.Limits
}

// Options configures optional identity and endpoint allow-list pinning on Client.
type Options struct {
	ExpectedClusterID string
	EndpointNodeIDs   map[string]string // e.g. {"http://127.0.0.1:8101": "node-1"}
	Limits            model.Limits
	RequestTimeout    time.Duration
}

// StatusResponse holds decoded /v1/status metadata from one endpoint.
type StatusResponse struct {
	Endpoint              string
	ProtocolVersion       string
	Mode                  string
	ClusterID             string
	NodeID                string
	Incarnation           uint64
	Live                  bool
	TransportReady        bool
	LocalReadReady        bool
	Recovering            bool
	LeaderAdmissionReady  bool
	ClusterWriteReady     bool
	StrongReadReady       bool
	Role                  string
	CurrentTerm           uint64
	LeaderHint            string
	LastLogIndex          uint64
	CommitIndex           uint64
	ConsumedIndex         uint64
	PublishedAppliedIndex uint64
	AppliedTerm           uint64
	Healthy               bool
	ConsumerFailed        bool
}

// TxnAttemptOutcome captures the strict discriminated outcome of one transaction submission attempt.
type TxnAttemptOutcome struct {
	Endpoint        string
	HTTPStatus      int
	SemanticsEpoch  int
	Classification  protocol.TxnClassification // TERMINAL | NOT_ADMITTED | UNKNOWN
	Decision        string                     // ACCEPTED_NEW | ACCEPTED_REPLAY | IDENTITY_REFUSED
	AttemptID       string
	ClientID        string
	Sequence        uint64
	CommandSHA256   string
	ClusterID       string
	NodeID          string
	Incarnation     uint64
	Result          *protocol.ReplicatedTxnResultDTO
	CanonicalResult []byte // verified 90-byte VDBRES01 bytes for ACCEPTED_NEW / ACCEPTED_REPLAY
	Refusal         *protocol.IdentityRefusalDTO
	Error           *protocol.ErrorEnvelope
	RetryWarning    string
	MalformedServer bool
	RawErr          error
}

// New constructs a hardened one-attempt Client with redirects and environment proxies disabled.
func New(opts Options) *Client {
	lim := opts.Limits
	if lim == (model.Limits{}) {
		lim = model.DefaultLimits()
	}
	reqTimeout := opts.RequestTimeout
	if reqTimeout <= 0 {
		reqTimeout = 12 * time.Second
	}
	tr := &http.Transport{
		Proxy:                 nil, // explicit zero proxy leakage
		DisableKeepAlives:     false,
		DisableCompression:    false,
		MaxIdleConnsPerHost:   8,
		ResponseHeaderTimeout: reqTimeout,
	}
	cl := &http.Client{
		Transport: tr,
		Timeout:   reqTimeout,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	var allowed map[string]string
	if len(opts.EndpointNodeIDs) > 0 {
		allowed = make(map[string]string, len(opts.EndpointNodeIDs))
		for k, v := range opts.EndpointNodeIDs {
			allowed[normalizeBaseURL(k)] = v
		}
	}
	return &Client{
		httpCl:           cl,
		transport:        tr,
		expectedCluster:  opts.ExpectedClusterID,
		allowedEndpoints: allowed,
		limits:           lim,
	}
}

// Close closes idle TCP connections cleanly.
func (c *Client) Close() {
	if c.transport != nil {
		c.transport.CloseIdleConnections()
	}
}

func normalizeBaseURL(ep string) string {
	ep = strings.TrimSpace(ep)
	if !strings.HasPrefix(ep, "http://") && !strings.HasPrefix(ep, "https://") {
		ep = "http://" + ep
	}
	return strings.TrimRight(ep, "/")
}

func (c *Client) checkEndpointAllowed(baseURL string) (string, string, error) {
	norm := normalizeBaseURL(baseURL)
	u, err := url.Parse(norm)
	if err != nil || u.Host == "" || (u.Scheme != "http" && u.Scheme != "https") {
		return "", "", model.FormatCodedError(model.ErrInvalidConfig, model.CategoryValidation, "endpoint",
			"invalid client endpoint %q", baseURL)
	}
	if len(c.allowedEndpoints) > 0 {
		expectedNode, ok := c.allowedEndpoints[norm]
		if !ok {
			return "", "", model.FormatCodedError(model.ErrInvalidConfig, model.CategoryValidation, "endpoint",
				"endpoint %q is outside configured cluster endpoints", norm)
		}
		return norm, expectedNode, nil
	}
	return norm, "", nil
}

// GenerateAttemptID creates a bounded printable random correlation token per single attempt.
func GenerateAttemptID(prefix string) string {
	var raw [8]byte
	_, _ = rand.Read(raw[:])
	if prefix == "" {
		return "att-" + hex.EncodeToString(raw[:])
	}
	return prefix + "-" + hex.EncodeToString(raw[:])
}

// Status queries GET /v1/status cleanly with strict bounded body read.
func (c *Client) Status(ctx context.Context, endpoint string) (StatusResponse, error) {
	base, expectedNode, err := c.checkEndpointAllowed(endpoint)
	if err != nil {
		return StatusResponse{}, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base+"/v1/status", nil)
	if err != nil {
		return StatusResponse{}, err
	}
	resp, err := c.httpCl.Do(req)
	if err != nil {
		return StatusResponse{}, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 && resp.StatusCode <= maxAllowedRedirectCode {
		return StatusResponse{}, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "http.redirect",
			"client refused HTTP redirect %d from %s", resp.StatusCode, base)
	}
	body, err := readBoundedBody(resp.Body, defaultMaxTxnStatusBodyBytes)
	if err != nil {
		return StatusResponse{}, err
	}

	var parsed struct {
		ProtocolVersion      string `json:"protocol_version"`
		Mode                 string `json:"mode"`
		ClusterID            string `json:"cluster_id"`
		NodeID               string `json:"node_id"`
		Live                 bool   `json:"live"`
		TransportReady       bool   `json:"transport_ready"`
		LocalReadReady       bool   `json:"local_read_ready"`
		Recovering           bool   `json:"recovering"`
		LeaderAdmissionReady bool   `json:"leader_admission_ready"`
		ClusterWriteReady    bool   `json:"cluster_write_ready"`
		StrongReadReady      bool   `json:"strong_read_ready"`
		Consensus            *struct {
			Incarnation           protocol.Uint64String `json:"incarnation"`
			Healthy               bool                  `json:"healthy"`
			Role                  string                `json:"role"`
			CurrentTerm           protocol.Uint64String `json:"current_term"`
			LeaderHint            string                `json:"leader_hint"`
			LastLogIndex          protocol.Uint64String `json:"last_log_index"`
			CommitIndex           protocol.Uint64String `json:"commit_index"`
			ConsumedIndex         protocol.Uint64String `json:"consumed_index"`
			PublishedAppliedIndex protocol.Uint64String `json:"published_applied_index"`
			AppliedTerm           protocol.Uint64String `json:"applied_term"`
			LocalReadReady        bool                  `json:"local_read_ready"`
			LeaderAdmissionReady  bool                  `json:"leader_admission_ready"`
			ConsumerFailed        bool                  `json:"consumer_failed"`
		} `json:"consensus"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return StatusResponse{}, model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "status.json", "invalid /v1/status JSON", err)
	}
	if c.expectedCluster != "" && parsed.ClusterID != c.expectedCluster {
		return StatusResponse{}, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "cluster_id",
			"status cluster_id %q != expected %q", parsed.ClusterID, c.expectedCluster)
	}
	if expectedNode != "" && parsed.NodeID != expectedNode {
		return StatusResponse{}, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "node_id",
			"status node_id %q != expected %q", parsed.NodeID, expectedNode)
	}
	if resp.StatusCode != http.StatusOK && parsed.Live {
		return StatusResponse{}, fmt.Errorf("unexpected /v1/status HTTP %d while live=true", resp.StatusCode)
	}

	out := StatusResponse{
		Endpoint:             base,
		ProtocolVersion:      parsed.ProtocolVersion,
		Mode:                 parsed.Mode,
		ClusterID:            parsed.ClusterID,
		NodeID:               parsed.NodeID,
		Live:                 parsed.Live,
		TransportReady:       parsed.TransportReady,
		LocalReadReady:       parsed.LocalReadReady,
		Recovering:           parsed.Recovering,
		LeaderAdmissionReady: parsed.LeaderAdmissionReady,
		ClusterWriteReady:    parsed.ClusterWriteReady,
		StrongReadReady:      parsed.StrongReadReady,
	}
	if parsed.Consensus != nil {
		out.Incarnation = uint64(parsed.Consensus.Incarnation)
		out.Healthy = parsed.Consensus.Healthy
		out.Role = parsed.Consensus.Role
		out.CurrentTerm = uint64(parsed.Consensus.CurrentTerm)
		out.LeaderHint = parsed.Consensus.LeaderHint
		out.LastLogIndex = uint64(parsed.Consensus.LastLogIndex)
		out.CommitIndex = uint64(parsed.Consensus.CommitIndex)
		out.ConsumedIndex = uint64(parsed.Consensus.ConsumedIndex)
		out.PublishedAppliedIndex = uint64(parsed.Consensus.PublishedAppliedIndex)
		out.AppliedTerm = uint64(parsed.Consensus.AppliedTerm)
		out.ConsumerFailed = parsed.Consensus.ConsumerFailed
	}
	return out, nil
}

// DiscoverAdmissionReadyLeader scans configured endpoints strictly once each and returns the highest-term ready leader.
func (c *Client) DiscoverAdmissionReadyLeader(ctx context.Context, endpoints []string) (StatusResponse, bool) {
	var best StatusResponse
	found := false
	for _, ep := range endpoints {
		st, err := c.Status(ctx, ep)
		if err != nil {
			continue
		}
		if st.Live && st.Healthy && !st.ConsumerFailed && st.Role == "LEADER" && st.LeaderAdmissionReady {
			if !found || st.CurrentTerm > best.CurrentTerm {
				best = st
				found = true
			}
		}
	}
	return best, found
}

// SubmitTxnOnce performs strictly ONE HTTP POST /v1/transactions attempt (zero retries on network error, redirect, or ambiguity).
// All malformed, truncated, redirected, mismatched-identity, or dropped HTTP replies become Classification=UNKNOWN
// carrying original client_id, sequence, canonical SHA-256 digest, and retry warning.
func (c *Client) SubmitTxnOnce(ctx context.Context, endpoint string, cmd model.UserCommand, attemptID string) TxnAttemptOutcome {
	canon, err := model.EncodeUserCommand(cmd, c.limits)
	if err != nil {
		env := protocol.ErrorEnvelopeFrom(err)
		return TxnAttemptOutcome{
			Endpoint:       endpoint,
			Classification: protocol.TxnNotAdmitted,
			Error:          &env,
			RawErr:         err,
		}
	}
	return c.SubmitCanonicalBytesOnce(ctx, endpoint, cmd, canon, attemptID, false)
}

// SubmitCanonicalBytesOnce sends canon as either base64 command_b64 or structured JSON (when useStructured is true)
// without generating new identities or automatically retrying.
func (c *Client) SubmitCanonicalBytesOnce(ctx context.Context, endpoint string, cmd model.UserCommand, canon []byte, attemptID string, useStructured bool) TxnAttemptOutcome {
	sum := sha256.Sum256(canon)
	sumHex := hex.EncodeToString(sum[:])
	cidStr := cmd.ClientID.String()

	if attemptID == "" {
		attemptID = GenerateAttemptID("p07")
	}
	base, expectedNode, err := c.checkEndpointAllowed(endpoint)
	if err != nil {
		env := protocol.ErrorEnvelopeFrom(err)
		return TxnAttemptOutcome{
			Endpoint:       endpoint,
			Classification: protocol.TxnNotAdmitted,
			AttemptID:      attemptID,
			ClientID:       cidStr,
			Sequence:       uint64(cmd.Sequence),
			CommandSHA256:  sumHex,
			Error:          &env,
			RawErr:         err,
		}
	}

	var reqBytes []byte
	if useStructured {
		reqBytes, err = txncodec.EncodeStructuredClientTxn(cmd, attemptID, c.limits)
	} else {
		pv := protocol.ClientProtocolVersion1
		b64 := base64.StdEncoding.EncodeToString(canon)
		att := attemptID
		reqBytes, err = json.Marshal(protocol.ReplicatedTxnRequest{
			ProtocolVersion: &pv,
			AttemptID:       &att,
			CommandB64:      &b64,
		})
	}
	if err != nil {
		env := protocol.ErrorEnvelopeFrom(err)
		return TxnAttemptOutcome{
			Endpoint:       base,
			Classification: protocol.TxnNotAdmitted,
			AttemptID:      attemptID,
			ClientID:       cidStr,
			Sequence:       uint64(cmd.Sequence),
			CommandSHA256:  sumHex,
			Error:          &env,
			RawErr:         err,
		}
	}

	makeUnknown := func(httpCode int, errCode model.ErrorCode, msg string, malformed bool, cause error) TxnAttemptOutcome {
		env := protocol.ErrorEnvelope{
			Code:     errCode,
			Category: model.CategoryAmbiguous,
			Field:    "client_attempt",
			Message:  msg,
		}
		if cause == nil {
			cause = errors.New(msg)
		}
		return TxnAttemptOutcome{
			Endpoint:        base,
			HTTPStatus:      httpCode,
			Classification:  protocol.TxnUnknown,
			AttemptID:       attemptID,
			ClientID:        cidStr,
			Sequence:        uint64(cmd.Sequence),
			CommandSHA256:   sumHex,
			RetryWarning:    "Outcome unknown for this attempt; retry strictly with the exact same client_id, sequence, and canonical command bytes.",
			MalformedServer: malformed,
			Error:           &env,
			RawErr:          cause,
		}
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/transactions", bytes.NewReader(reqBytes))
	if err != nil {
		env := protocol.ErrorEnvelopeFrom(err)
		return TxnAttemptOutcome{
			Endpoint:       base,
			Classification: protocol.TxnNotAdmitted,
			AttemptID:      attemptID,
			ClientID:       cidStr,
			Sequence:       uint64(cmd.Sequence),
			CommandSHA256:  sumHex,
			Error:          &env,
			RawErr:         err,
		}
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := c.httpCl.Do(httpReq)
	if err != nil {
		return makeUnknown(0, model.ErrUnknownOutcome, "HTTP POST transport failure or redirect aborted: "+err.Error(), false, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 && resp.StatusCode <= maxAllowedRedirectCode {
		return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome,
			fmt.Sprintf("refused HTTP redirect status %d on transaction attempt", resp.StatusCode), true, nil)
	}

	body, err := readBoundedBody(resp.Body, defaultMaxTxnStatusBodyBytes)
	if err != nil {
		return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "failed reading or truncated HTTP response body: "+err.Error(), true, err)
	}

	var parsed protocol.ReplicatedTxnResponse
	if err := config.DecodeStrictJSONObject(body, &parsed, model.ErrInvalidCommand, model.CategoryValidation); err != nil {
		return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "malformed strict JSON transaction response: "+err.Error(), true, err)
	}
	if parsed.ProtocolVersion != protocol.ClientProtocolVersion1 {
		return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome,
			fmt.Sprintf("unexpected protocol_version %d in response", parsed.ProtocolVersion), true, nil)
	}
	if parsed.SemanticsEpoch != 0 && parsed.SemanticsEpoch != protocol.SemanticsEpoch8 {
		return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome,
			fmt.Sprintf("unsupported semantics_epoch %d in response (expected %d)", parsed.SemanticsEpoch, protocol.SemanticsEpoch8), true, nil)
	}
	if c.expectedCluster != "" && parsed.ClusterID != c.expectedCluster {
		return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome,
			fmt.Sprintf("mismatched cluster_id %q (expected %q)", parsed.ClusterID, c.expectedCluster), true, nil)
	}
	if expectedNode != "" && parsed.NodeID != expectedNode {
		return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome,
			fmt.Sprintf("mismatched node_id %q (expected %q)", parsed.NodeID, expectedNode), true, nil)
	}
	if parsed.AttemptID != "" && parsed.AttemptID != attemptID {
		return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome,
			fmt.Sprintf("mismatched attempt_id %q (expected %q)", parsed.AttemptID, attemptID), true, nil)
	}
	if parsed.AttemptID == "" && (parsed.Classification == protocol.TxnTerminal || parsed.Classification == protocol.TxnUnknown) {
		return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "missing attempt_id on transaction response", true, nil)
	}

	switch parsed.Classification {
	case protocol.TxnTerminal:
		if resp.StatusCode != http.StatusOK || parsed.Error != nil {
			return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "inconsistent TERMINAL response envelope", true, nil)
		}
		if parsed.ClientID != cidStr || parsed.Sequence == nil || uint64(*parsed.Sequence) != uint64(cmd.Sequence) || parsed.CommandSHA256 != sumHex {
			return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "TERMINAL identity or command digest mismatch", true, nil)
		}
		if parsed.SemanticsEpoch != protocol.SemanticsEpoch8 {
			return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "TERMINAL response missing semantics_epoch 8", true, nil)
		}

		switch parsed.Decision {
		case session.DecisionIdentityRefused:
			if parsed.Result != nil || parsed.Refusal == nil {
				return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "IDENTITY_REFUSED must carry refusal and no accepted result", true, nil)
			}
			if parsed.Refusal.Authority != "replicated_raft_rsm" || uint64(parsed.Refusal.CarryingEntryIndex) == 0 || uint64(parsed.Refusal.EntryTerm) == 0 {
				return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "IDENTITY_REFUSED missing authority/carrying index/term", true, nil)
			}
			switch parsed.Refusal.Code {
			case model.ErrRequestIDConflict:
				if parsed.Refusal.ExpectedSequence != nil {
					return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "REQUEST_ID_CONFLICT must not include expected_sequence", true, nil)
				}
			case model.ErrSequenceGap:
				if parsed.Refusal.ExpectedSequence != nil && uint64(*parsed.Refusal.ExpectedSequence) == 0 {
					return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "SEQUENCE_GAP expected_sequence cannot be zero", true, nil)
				}
			default:
				return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, fmt.Sprintf("unknown IDENTITY_REFUSED code %q", parsed.Refusal.Code), true, nil)
			}
			return TxnAttemptOutcome{
				Endpoint:       base,
				HTTPStatus:     resp.StatusCode,
				SemanticsEpoch: parsed.SemanticsEpoch,
				Classification: protocol.TxnTerminal,
				Decision:       session.DecisionIdentityRefused,
				AttemptID:      attemptID,
				ClientID:       cidStr,
				Sequence:       uint64(cmd.Sequence),
				CommandSHA256:  sumHex,
				ClusterID:      parsed.ClusterID,
				NodeID:         parsed.NodeID,
				Incarnation:    uint64(parsed.Incarnation),
				Refusal:        parsed.Refusal,
			}

		case session.DecisionAcceptedNew, session.DecisionAcceptedReplay:
			if parsed.Result == nil || parsed.Refusal != nil {
				return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "accepted TERMINAL response must carry result and no refusal", true, nil)
			}
			origVer := uint64(parsed.Result.OutcomeVersion)
			carryIdx := uint64(parsed.Result.CarryingEntryIndex)
			if !parsed.Result.Code.IsValid() || origVer == 0 || carryIdx == 0 || uint64(parsed.Result.EntryTerm) == 0 {
				return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "TERMINAL response missing valid code/version/index", true, nil)
			}
			if parsed.Result.Authority != "replicated_raft_rsm" {
				return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "TERMINAL response unexpected authority", true, nil)
			}
			if parsed.Decision == session.DecisionAcceptedNew && origVer != carryIdx {
				return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "ACCEPTED_NEW outcome_version must equal carrying_entry_index", true, nil)
			}
			if parsed.Decision == session.DecisionAcceptedReplay && origVer >= carryIdx {
				return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "ACCEPTED_REPLAY outcome_version must be strictly less than carrying_entry_index", true, nil)
			}
			wantStatus := "ok"
			if parsed.Result.Code != model.ResultOK {
				wantStatus = "rejected"
			}
			if parsed.Result.Status != wantStatus {
				return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "TERMINAL response status contradicts business code", true, nil)
			}
			if parsed.Result.CanonicalResultB64 == "" {
				return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "accepted TERMINAL response missing canonical_result_b64", true, nil)
			}
			resBytes, derr := txncodec.DecodeCanonicalBase64("canonical_result_b64", parsed.Result.CanonicalResultB64, session.AcceptedResultSize, "result")
			if derr != nil || len(resBytes) != session.AcceptedResultSize {
				return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "invalid canonical_result_b64 encoding or length", true, derr)
			}
			decRes, derr := session.DecodeAcceptedResult(resBytes)
			if derr != nil {
				return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "invalid VDBRES01 accepted result: "+derr.Error(), true, derr)
			}
			fp := model.Fingerprint(sum)
			if verr := decRes.ValidateAgainstCommand(cmd, fp); verr != nil {
				return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "VDBRES01 disagrees with submitted command: "+verr.Error(), true, verr)
			}
			if decRes.OriginalVersion != origVer || decRes.Code != parsed.Result.Code ||
				decRes.HasFailure != parsed.Result.HasFailure || decRes.EffectiveChanges != parsed.Result.EffectiveChanges {
				return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "VDBRES01 disagrees with JSON result summary fields", true, nil)
			}
			if decRes.HasFailure {
				if parsed.Result.Failure == nil ||
					string(decRes.FailureSection) != parsed.Result.Failure.Section ||
					decRes.FailureIndex != parsed.Result.Failure.Index ||
					string(decRes.FailureReason) != parsed.Result.Failure.Reason {
					return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "VDBRES01 failure coordinates disagree with JSON result", true, nil)
				}
			} else if parsed.Result.Failure != nil {
				return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "OK VDBRES01 cannot carry JSON failure detail", true, nil)
			}
			return TxnAttemptOutcome{
				Endpoint:        base,
				HTTPStatus:      resp.StatusCode,
				SemanticsEpoch:  parsed.SemanticsEpoch,
				Classification:  protocol.TxnTerminal,
				Decision:        parsed.Decision,
				AttemptID:       attemptID,
				ClientID:        cidStr,
				Sequence:        uint64(cmd.Sequence),
				CommandSHA256:   sumHex,
				ClusterID:       parsed.ClusterID,
				NodeID:          parsed.NodeID,
				Incarnation:     uint64(parsed.Incarnation),
				Result:          parsed.Result,
				CanonicalResult: bytes.Clone(resBytes),
			}

		default:
			return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, fmt.Sprintf("missing or unsupported TERMINAL decision %q", parsed.Decision), true, nil)
		}

	case protocol.TxnNotAdmitted:
		if parsed.Result != nil || parsed.Error == nil {
			return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "inconsistent NOT_ADMITTED response envelope", true, nil)
		}
		return TxnAttemptOutcome{
			Endpoint:       base,
			HTTPStatus:     resp.StatusCode,
			Classification: protocol.TxnNotAdmitted,
			AttemptID:      attemptID,
			ClientID:       cidStr,
			Sequence:       uint64(cmd.Sequence),
			CommandSHA256:  sumHex,
			ClusterID:      parsed.ClusterID,
			NodeID:         parsed.NodeID,
			Incarnation:    uint64(parsed.Incarnation),
			Error:          parsed.Error,
		}

	case protocol.TxnUnknown:
		if parsed.Result != nil || parsed.Error == nil {
			return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome, "inconsistent UNKNOWN response envelope", true, nil)
		}
		return TxnAttemptOutcome{
			Endpoint:       base,
			HTTPStatus:     resp.StatusCode,
			Classification: protocol.TxnUnknown,
			AttemptID:      attemptID,
			ClientID:       cidStr,
			Sequence:       uint64(cmd.Sequence),
			CommandSHA256:  sumHex,
			ClusterID:      parsed.ClusterID,
			NodeID:         parsed.NodeID,
			Incarnation:    uint64(parsed.Incarnation),
			Error:          parsed.Error,
			RetryWarning:   parsed.RetryWarning,
		}

	default:
		return makeUnknown(resp.StatusCode, model.ErrUnknownOutcome,
			fmt.Sprintf("unknown response classification %q", parsed.Classification), true, nil)
	}
}

// ReadOnce queries POST /v1/read cleanly under explicit LOCAL or HISTORICAL consistency mode.
func (c *Client) ReadOnce(ctx context.Context, endpoint string, mode protocol.ReadConsistencyMode, exactVersion *uint64, keys [][]byte) (protocol.ReplicatedReadResponse, int, error) {
	base, expectedNode, err := c.checkEndpointAllowed(endpoint)
	if err != nil {
		return protocol.ReplicatedReadResponse{}, 0, err
	}
	keysB64 := make([]string, len(keys))
	for i, k := range keys {
		keysB64[i] = base64.StdEncoding.EncodeToString(k)
	}
	pv := protocol.ClientProtocolVersion1
	mStr := string(mode)
	var vPtr *protocol.Uint64String
	if exactVersion != nil {
		v := protocol.Uint64String(*exactVersion)
		vPtr = &v
	}
	bodyReq, err := json.Marshal(protocol.ReplicatedReadRequest{
		ProtocolVersion: &pv,
		Mode:            &mStr,
		Version:         vPtr,
		KeysB64:         keysB64,
	})
	if err != nil {
		return protocol.ReplicatedReadResponse{}, 0, err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/read", bytes.NewReader(bodyReq))
	if err != nil {
		return protocol.ReplicatedReadResponse{}, 0, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpCl.Do(req)
	if err != nil {
		return protocol.ReplicatedReadResponse{}, 0, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 && resp.StatusCode <= maxAllowedRedirectCode {
		return protocol.ReplicatedReadResponse{}, resp.StatusCode, model.FormatCodedError(
			model.ErrInvalidCommand, model.CategoryValidation, "http.redirect", "refused HTTP redirect %d on read", resp.StatusCode)
	}

	raw, err := readBoundedBody(resp.Body, defaultMaxReadBodyBytes)
	if err != nil {
		return protocol.ReplicatedReadResponse{}, resp.StatusCode, err
	}
	var out protocol.ReplicatedReadResponse
	if err := config.DecodeStrictJSONObject(raw, &out, model.ErrInvalidCommand, model.CategoryValidation); err != nil {
		return protocol.ReplicatedReadResponse{}, resp.StatusCode, err
	}
	if out.ProtocolVersion != protocol.ClientProtocolVersion1 {
		return protocol.ReplicatedReadResponse{}, resp.StatusCode, model.FormatCodedError(
			model.ErrUnsupportedVersion, model.CategoryCompatibility, "protocol_version", "unexpected protocol_version %d", out.ProtocolVersion)
	}
	if c.expectedCluster != "" && out.ClusterID != c.expectedCluster {
		return protocol.ReplicatedReadResponse{}, resp.StatusCode, model.FormatCodedError(
			model.ErrInvalidCommand, model.CategoryValidation, "cluster_id", "read cluster_id mismatch %q", out.ClusterID)
	}
	if expectedNode != "" && out.NodeID != expectedNode {
		return protocol.ReplicatedReadResponse{}, resp.StatusCode, model.FormatCodedError(
			model.ErrInvalidCommand, model.CategoryValidation, "node_id", "read node_id mismatch %q", out.NodeID)
	}
	if resp.StatusCode == http.StatusOK {
		if out.Error != nil || len(out.Items) != len(keys) {
			return protocol.ReplicatedReadResponse{}, resp.StatusCode, model.NewError(
				model.ErrInvalidCommand, model.CategoryValidation, "read.items", "read response item count mismatch")
		}
		if mode == protocol.ReadModeHISTORICAL && exactVersion != nil && uint64(out.SnapshotVersion) != *exactVersion {
			return protocol.ReplicatedReadResponse{}, resp.StatusCode, model.FormatCodedError(
				model.ErrInvariantViolation, model.CategoryConsistency, "snapshot_version",
				"HISTORICAL snapshot_version %d != requested %d", out.SnapshotVersion, *exactVersion)
		}
		return out, resp.StatusCode, nil
	}
	if out.Error != nil {
		return out, resp.StatusCode, model.NewError(out.Error.Code, out.Error.Category, out.Error.Field, out.Error.Message)
	}
	return out, resp.StatusCode, fmt.Errorf("read HTTP status %d", resp.StatusCode)
}

func readBoundedBody(r io.Reader, limit int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > limit {
		return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "response",
			"HTTP response exceeds %d-byte client cap", limit)
	}
	return b, nil
}
