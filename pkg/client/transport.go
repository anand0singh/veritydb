package client

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/readsvc"
	"veritydb/internal/session"
	"veritydb/internal/txncodec"
	"veritydb/pkg/protocol"
)

const (
	// DefaultAttemptTimeout is the Phase 12 reference per-attempt HTTP deadline.
	DefaultAttemptTimeout = 750 * time.Millisecond
	// DefaultTotalTimeout is the Phase 12 reference overall operation deadline.
	DefaultTotalTimeout = 10 * time.Second
	// DefaultInitialBackoff is the Phase 12 initial retry sleep.
	DefaultInitialBackoff = 25 * time.Millisecond
	// DefaultMaxBackoff caps exponential retry sleep.
	DefaultMaxBackoff = 500 * time.Millisecond
	// DefaultMaxAttempts caps actual transaction sends per Resume call.
	DefaultMaxAttempts = 16

	maxStatusTxnRespBytes = 4 << 20
	maxReadRespBytes      = 26 << 20
	maxStatusConcCap      = 3
	maxRedirectStatus     = 399
)

// Options configures a reusable thread-safe VerityDB Client.
type Options struct {
	Cluster ClusterConfig
	// Endpoints optionally overrides the client URL list for Cluster.Members
	// (e.g., host loopback mappings for containerized nodes). Length must match
	// Cluster.Members (3) in member order when non-empty.
	Endpoints []string
	// EndpointNodeIDs optionally overrides the exact URL -> node_id allowlist.
	// If set, every URL must match a configured member ID from Cluster.Members.
	EndpointNodeIDs map[string]string
	// AttemptTimeout bounds each individual HTTP attempt (default 750ms).
	AttemptTimeout time.Duration
	// TotalTimeout bounds overall operations when caller context has no shorter deadline (default 10s).
	TotalTimeout time.Duration
	// HTTPTransport allows injecting a custom or borrowed *http.Transport.
	// When non-nil, Close does NOT close idle connections on this borrowed transport.
	HTTPTransport *http.Transport
	// MaxStatusConcurrency caps parallel status probes (default 3, max 3).
	MaxStatusConcurrency int
	// Optional deterministic hooks for client-side unit tests (never alter wire semantics).
	Now func() time.Time
}

// Client is a safe-for-concurrent-use HTTP/1.1 VerityDB client bound to one static
// cluster identity and endpoint allowlist. It disables redirects and environment proxies.
type Client struct {
	cfg           ClusterConfig
	internalCfg   config.ClusterConfig
	httpCl        *http.Client
	ownedTr       *http.Transport
	borrowedTr    bool
	endpoints     []string
	epToNode      map[string]string
	nodeToEP      map[string]string
	routes        *routeCache
	attTimeout    time.Duration
	totalTimeout  time.Duration
	maxStatusConc int
	nowFn         func() time.Time

	mu      sync.Mutex
	closed  bool
	baseCtx context.Context
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// NewClient validates cluster configuration and endpoints without sending any mutation.
func NewClient(opts Options) (*Client, error) {
	icfg, err := opts.Cluster.toInternal()
	if err != nil {
		return nil, err
	}
	cfg := fromInternalConfig(icfg)

	epToNode := make(map[string]string, len(cfg.Members))
	nodeToEP := make(map[string]string, len(cfg.Members))
	orderedEPs := make([]string, 0, len(cfg.Members))
	validMembers := make(map[string]bool, len(cfg.Members))
	for _, m := range cfg.Members {
		validMembers[m.NodeID] = true
	}

	switch {
	case len(opts.EndpointNodeIDs) > 0:
		for rawURL, nid := range opts.EndpointNodeIDs {
			norm, err := validateEndpointURL(rawURL)
			if err != nil {
				return nil, err
			}
			if !validMembers[nid] {
				return nil, &SDKError{
					Sentinel: ErrValidation,
					Code:     string(model.ErrInvalidConfig),
					Field:    "endpoint_node_ids",
					Message:  fmt.Sprintf("node_id %q is not in static cluster membership", nid),
				}
			}
			if prev, dup := nodeToEP[nid]; dup && prev != norm {
				return nil, &SDKError{
					Sentinel: ErrValidation,
					Code:     string(model.ErrInvalidConfig),
					Field:    "endpoint_node_ids",
					Message:  fmt.Sprintf("duplicate endpoint mapping for node_id %q", nid),
				}
			}
			if _, dup := epToNode[norm]; dup {
				return nil, &SDKError{
					Sentinel: ErrValidation,
					Code:     string(model.ErrInvalidConfig),
					Field:    "endpoint_node_ids",
					Message:  fmt.Sprintf("duplicate client endpoint URL %q", norm),
				}
			}
			epToNode[norm] = nid
			nodeToEP[nid] = norm
		}
		if len(epToNode) != len(cfg.Members) {
			return nil, &SDKError{
				Sentinel: ErrValidation,
				Code:     string(model.ErrInvalidConfig),
				Field:    "endpoint_node_ids",
				Message:  fmt.Sprintf("endpoint allowlist must bind all %d members (got %d)", len(cfg.Members), len(epToNode)),
			}
		}
		for _, m := range cfg.Members {
			orderedEPs = append(orderedEPs, nodeToEP[m.NodeID])
		}

	case len(opts.Endpoints) > 0:
		if len(opts.Endpoints) != len(cfg.Members) {
			return nil, &SDKError{
				Sentinel: ErrValidation,
				Code:     string(model.ErrInvalidConfig),
				Field:    "endpoints",
				Message:  fmt.Sprintf("endpoints override must supply all %d member URLs (got %d)", len(cfg.Members), len(opts.Endpoints)),
			}
		}
		for i, rawURL := range opts.Endpoints {
			norm, err := validateEndpointURL(rawURL)
			if err != nil {
				return nil, err
			}
			if _, dup := epToNode[norm]; dup {
				return nil, &SDKError{
					Sentinel: ErrValidation,
					Code:     string(model.ErrInvalidConfig),
					Field:    "endpoints",
					Message:  fmt.Sprintf("duplicate client endpoint URL %q", norm),
				}
			}
			nid := cfg.Members[i].NodeID
			epToNode[norm] = nid
			nodeToEP[nid] = norm
			orderedEPs = append(orderedEPs, norm)
		}

	default:
		for _, m := range cfg.Members {
			norm, err := validateEndpointURL("http://" + m.ClientAddr)
			if err != nil {
				return nil, err
			}
			if _, dup := epToNode[norm]; dup {
				return nil, &SDKError{
					Sentinel: ErrValidation,
					Code:     string(model.ErrInvalidConfig),
					Field:    "members.client_addr",
					Message:  fmt.Sprintf("duplicate client endpoint URL %q", norm),
				}
			}
			epToNode[norm] = m.NodeID
			nodeToEP[m.NodeID] = norm
			orderedEPs = append(orderedEPs, norm)
		}
	}

	attTO := opts.AttemptTimeout
	if attTO < 0 {
		return nil, &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidConfig), Field: "attempt_timeout", Message: "attempt_timeout cannot be negative"}
	}
	if attTO == 0 {
		attTO = DefaultAttemptTimeout
	}
	totTO := opts.TotalTimeout
	if totTO < 0 {
		return nil, &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidConfig), Field: "total_timeout", Message: "total_timeout cannot be negative"}
	}
	if totTO == 0 {
		totTO = DefaultTotalTimeout
	}

	conc := opts.MaxStatusConcurrency
	if conc <= 0 || conc > maxStatusConcCap {
		conc = maxStatusConcCap
	}
	nowFn := opts.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	var tr *http.Transport
	var owned *http.Transport
	borrowed := false
	if opts.HTTPTransport != nil {
		tr = opts.HTTPTransport
		borrowed = true
	} else {
		owned = &http.Transport{
			Proxy:                  nil, // explicit zero environment proxy leakage
			DialContext:            (&net.Dialer{Timeout: attTO, KeepAlive: 30 * time.Second}).DialContext,
			MaxIdleConns:           24,
			MaxIdleConnsPerHost:    8,
			IdleConnTimeout:        30 * time.Second,
			ResponseHeaderTimeout:  attTO,
			MaxResponseHeaderBytes: 64 << 10,
		}
		tr = owned
	}

	httpCl := &http.Client{
		Transport: tr,
		CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	baseCtx, cancel := context.WithCancel(context.Background())
	return &Client{
		cfg:           cfg,
		internalCfg:   icfg,
		httpCl:        httpCl,
		ownedTr:       owned,
		borrowedTr:    borrowed,
		endpoints:     orderedEPs,
		epToNode:      epToNode,
		nodeToEP:      nodeToEP,
		routes:        newRouteCache(orderedEPs, epToNode),
		attTimeout:    attTO,
		totalTimeout:  totTO,
		maxStatusConc: conc,
		nowFn:         nowFn,
		baseCtx:       baseCtx,
		cancel:        cancel,
	}, nil
}

// Close is idempotent. It stops new operations, cancels owned in-flight calls, waits
// for them to unwind cleanly, and closes idle connections on an owned transport.
// It never closes a caller-supplied borrowed HTTPTransport and never acknowledges any session receipt.
func (c *Client) Close() error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	c.closed = true
	cancel := c.cancel
	c.mu.Unlock()

	cancel()
	c.wg.Wait()
	if !c.borrowedTr && c.ownedTr != nil {
		c.ownedTr.CloseIdleConnections()
	}
	return nil
}

func (c *Client) enterOp(ctx context.Context) (context.Context, context.CancelFunc, error) {
	if ctx == nil {
		return nil, nil, &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidCommand), Field: "context", Message: "context must not be nil"}
	}
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil, nil, &SDKError{Sentinel: ErrClosed, Code: string(model.ErrCanceled), Field: "client", Message: "client is closed"}
	}
	c.wg.Add(1)
	base := c.baseCtx
	c.mu.Unlock()

	opCtx, cancel := context.WithCancel(ctx)
	stopLink := context.AfterFunc(base, cancel)
	wrappedCancel := func() {
		stopLink()
		cancel()
		c.wg.Done()
	}
	return opCtx, wrappedCancel, nil
}

// Endpoints returns a copy of the configured ordered client endpoint allowlist.
func (c *Client) Endpoints() []string {
	return append([]string(nil), c.endpoints...)
}

// ClusterID returns the bound static ClusterID.
func (c *Client) ClusterID() ClusterID { return c.cfg.ClusterID }

// Config returns a copy of the bound ClusterConfig.
func (c *Client) Config() ClusterConfig { return c.cfg }

func (c *Client) checkEndpoint(raw string) (string, string, error) {
	norm, err := validateEndpointURL(raw)
	if err != nil {
		return "", "", err
	}
	nid, ok := c.epToNode[norm]
	if !ok {
		return "", "", &SDKError{
			Sentinel: ErrValidation,
			Code:     string(model.ErrInvalidConfig),
			Field:    "endpoint",
			Message:  fmt.Sprintf("endpoint %q is outside configured cluster allowlist", norm),
		}
	}
	return norm, nid, nil
}

func validateEndpointURL(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidConfig), Field: "endpoint", Message: "endpoint URL must not be empty"}
	}
	if !strings.HasPrefix(s, "http://") && !strings.HasPrefix(s, "https://") {
		return "", &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidConfig), Field: "endpoint", Message: fmt.Sprintf("endpoint %q must specify http:// or https:// scheme", s)}
	}
	u, err := url.Parse(s)
	if err != nil {
		return "", &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidConfig), Field: "endpoint", Message: "malformed endpoint URL", Cause: err}
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidConfig), Field: "endpoint", Message: fmt.Sprintf("unsupported scheme %q", u.Scheme)}
	}
	if u.User != nil {
		return "", &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidConfig), Field: "endpoint", Message: "userinfo credentials are prohibited in client endpoint URLs"}
	}
	if u.Path != "" && u.Path != "/" {
		return "", &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidConfig), Field: "endpoint", Message: fmt.Sprintf("unexpected path %q in base endpoint URL", u.Path)}
	}
	if u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
		return "", &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidConfig), Field: "endpoint", Message: "query strings and fragments are prohibited in base endpoint URLs"}
	}
	host, portStr, err := net.SplitHostPort(u.Host)
	if err != nil || host == "" || portStr == "" {
		return "", &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidConfig), Field: "endpoint", Message: fmt.Sprintf("endpoint %q must include explicit host:port", s)}
	}
	port, perr := strconv.Atoi(portStr)
	if perr != nil || port < 1 || port > 65535 {
		return "", &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidConfig), Field: "endpoint", Message: fmt.Sprintf("invalid endpoint port %q", portStr)}
	}
	return u.Scheme + "://" + u.Host, nil
}

func generateAttemptID(prefix string) string {
	var raw [8]byte
	_, _ = rand.Read(raw[:])
	if prefix == "" {
		prefix = "att"
	}
	return prefix + "-" + hex.EncodeToString(raw[:])
}

func isValidJSONContentType(ct string) bool {
	if ct == "" {
		return true
	}
	base := strings.ToLower(strings.TrimSpace(strings.Split(ct, ";")[0]))
	return base == "application/json"
}

func readBounded(r io.Reader, limit int64) ([]byte, error) {
	b, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > limit {
		return nil, &SDKError{
			Sentinel: ErrProtocolMismatch,
			Code:     string(model.ErrLimitExceeded),
			Category: string(model.CategoryValidation),
			Field:    "response",
			Message:  fmt.Sprintf("HTTP response exceeded %d-byte client cap", limit),
		}
	}
	return b, nil
}

// Status queries GET /v1/status on one configured endpoint without side effects.
func (c *Client) Status(ctx context.Context, endpoint string) (NodeStatus, error) {
	opCtx, done, err := c.enterOp(ctx)
	if err != nil {
		return NodeStatus{}, err
	}
	defer done()
	return c.statusOnce(opCtx, endpoint)
}

func (c *Client) statusOnce(ctx context.Context, endpoint string) (NodeStatus, error) {
	base, expectedNode, err := c.checkEndpoint(endpoint)
	if err != nil {
		return NodeStatus{Endpoint: endpoint, Error: err.Error()}, err
	}
	reqCtx, cancel := context.WithTimeout(ctx, c.attTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, base+"/v1/status", nil)
	if err != nil {
		return NodeStatus{Endpoint: base, Error: err.Error()}, err
	}
	resp, err := c.httpCl.Do(req)
	if err != nil {
		return NodeStatus{Endpoint: base, NodeID: expectedNode, Error: err.Error()}, &SDKError{
			Sentinel: ErrNotAdmitted, Code: string(model.ErrIO), Field: "status", Message: "status HTTP request failed", Cause: err,
		}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 && resp.StatusCode <= maxRedirectStatus {
		return NodeStatus{Endpoint: base, NodeID: expectedNode, Error: "redirect refused"}, &SDKError{
			Sentinel: ErrProtocolMismatch, Code: string(model.ErrInvalidCommand), Field: "http.redirect",
			Message: fmt.Sprintf("refused HTTP redirect %d from %s", resp.StatusCode, base),
		}
	}
	if !isValidJSONContentType(resp.Header.Get("Content-Type")) {
		return NodeStatus{Endpoint: base, NodeID: expectedNode, Error: "unexpected content-type"}, &SDKError{
			Sentinel: ErrProtocolMismatch, Code: string(model.ErrInvalidCommand), Field: "content_type",
			Message: fmt.Sprintf("unexpected /v1/status Content-Type %q", resp.Header.Get("Content-Type")),
		}
	}
	body, err := readBounded(resp.Body, maxStatusTxnRespBytes)
	if err != nil {
		return NodeStatus{Endpoint: base, NodeID: expectedNode, Error: err.Error()}, err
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
			BaseIndex             protocol.Uint64String `json:"base_index"`
			BaseTerm              protocol.Uint64String `json:"base_term"`
			LastLogIndex          protocol.Uint64String `json:"last_log_index"`
			CommitIndex           protocol.Uint64String `json:"commit_index"`
			ConsumedIndex         protocol.Uint64String `json:"consumed_index"`
			PublishedAppliedIndex protocol.Uint64String `json:"published_applied_index"`
			AppliedTerm           protocol.Uint64String `json:"applied_term"`
			ConsumerFailed        bool                  `json:"consumer_failed"`
		} `json:"consensus"`
	}
	if err := json.Unmarshal(body, &parsed); err != nil {
		return NodeStatus{Endpoint: base, NodeID: expectedNode, Error: "invalid status JSON"}, &SDKError{
			Sentinel: ErrProtocolMismatch, Code: string(model.ErrInvalidCommand), Field: "status.json",
			Message: "invalid /v1/status JSON", Cause: err,
		}
	}
	wantCluster := c.cfg.ClusterID.String()
	if parsed.ClusterID != wantCluster {
		return NodeStatus{Endpoint: base, NodeID: expectedNode, Error: "cluster_id mismatch"}, &SDKError{
			Sentinel: ErrProtocolMismatch, Code: string(model.ErrInvalidCommand), Field: "cluster_id",
			Message: fmt.Sprintf("status cluster_id %q != expected %q", parsed.ClusterID, wantCluster),
		}
	}
	if parsed.NodeID != expectedNode {
		return NodeStatus{Endpoint: base, NodeID: expectedNode, Error: "node_id mismatch"}, &SDKError{
			Sentinel: ErrProtocolMismatch, Code: string(model.ErrInvalidCommand), Field: "node_id",
			Message: fmt.Sprintf("status node_id %q != expected %q", parsed.NodeID, expectedNode),
		}
	}
	out := NodeStatus{
		Endpoint:             base,
		Reachable:            true,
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
		out.ConsumerFailed = parsed.Consensus.ConsumerFailed
		out.Role = parsed.Consensus.Role
		out.CurrentTerm = uint64(parsed.Consensus.CurrentTerm)
		out.LeaderHint = parsed.Consensus.LeaderHint
		out.BaseIndex = uint64(parsed.Consensus.BaseIndex)
		out.BaseTerm = uint64(parsed.Consensus.BaseTerm)
		out.LastLogIndex = uint64(parsed.Consensus.LastLogIndex)
		out.CommitIndex = uint64(parsed.Consensus.CommitIndex)
		out.ConsumedIndex = uint64(parsed.Consensus.ConsumedIndex)
		out.PublishedAppliedIndex = uint64(parsed.Consensus.PublishedAppliedIndex)
		out.AppliedTerm = uint64(parsed.Consensus.AppliedTerm)
		if out.LeaderHint != "" {
			c.routes.observeHint(out.LeaderHint, out.CurrentTerm)
		}
		if out.Live && out.Healthy && !out.ConsumerFailed && out.Role == "LEADER" && out.LeaderAdmissionReady {
			c.routes.observeSuccess(base, out.CurrentTerm)
		}
	}
	return out, nil
}

// StatusAll queries all configured endpoints concurrently within MaxStatusConcurrency.
// Returns explicit partial observations with per-node errors rather than fabricating health.
func (c *Client) StatusAll(ctx context.Context) ClusterObservation {
	obs := ClusterObservation{
		ClusterID: c.cfg.ClusterID.String(),
		Nodes:     make([]NodeStatus, len(c.endpoints)),
	}
	opCtx, done, err := c.enterOp(ctx)
	if err != nil {
		for i, ep := range c.endpoints {
			obs.Nodes[i] = NodeStatus{Endpoint: ep, NodeID: c.epToNode[ep], Error: err.Error()}
		}
		return obs
	}
	defer done()

	sem := make(chan struct{}, c.maxStatusConc)
	var wg sync.WaitGroup
	for i, ep := range c.endpoints {
		i, ep := i, ep
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-opCtx.Done():
				obs.Nodes[i] = NodeStatus{Endpoint: ep, NodeID: c.epToNode[ep], Error: opCtx.Err().Error()}
				return
			}
			st, serr := c.statusOnce(opCtx, ep)
			if serr != nil && st.Error == "" {
				st.Error = serr.Error()
			}
			obs.Nodes[i] = st
		}()
	}
	wg.Wait()

	var leaders []NodeStatus
	for _, st := range obs.Nodes {
		if st.Reachable {
			obs.ObservedCount++
			if st.Live && st.Healthy && !st.ConsumerFailed {
				obs.HealthyCount++
			}
			if st.Role == "LEADER" && st.Live && st.Healthy && !st.ConsumerFailed {
				leaders = append(leaders, st)
			}
		}
	}
	if len(leaders) == 1 {
		obs.LeaderNodeID = leaders[0].NodeID
		obs.LeaderTerm = leaders[0].CurrentTerm
	} else if len(leaders) > 1 {
		obs.Ambiguous = true
		best := leaders[0]
		for _, l := range leaders[1:] {
			if l.CurrentTerm > best.CurrentTerm {
				best = l
			}
		}
		obs.LeaderNodeID = best.NodeID
		obs.LeaderTerm = best.CurrentTerm
	}
	return obs
}

// DiscoverLeader probes configured endpoints and returns the highest-term admission-ready leader hint.
// This is a routing hint only, never a proof of leadership or commit.
func (c *Client) DiscoverLeader(ctx context.Context) (NodeStatus, bool) {
	obs := c.StatusAll(ctx)
	var best NodeStatus
	found := false
	for _, st := range obs.Nodes {
		if st.Reachable && st.Live && st.Healthy && !st.ConsumerFailed && st.Role == "LEADER" && st.LeaderAdmissionReady {
			if !found || st.CurrentTerm > best.CurrentTerm {
				best = st
				found = true
			}
		}
	}
	return best, found
}

// SubmitAttempt performs strictly ONE stateless POST /v1/transactions attempt to a configured endpoint.
// Zero automatic retries occur. Any malformed, truncated, redirected, or mismatched response becomes
// TxnUnknown carrying client_id, sequence, and command digest.
func (c *Client) SubmitAttempt(ctx context.Context, endpoint string, cmd Command, attemptID string) TxnOutcome {
	opCtx, done, err := c.enterOp(ctx)
	if err != nil {
		return TxnOutcome{
			Endpoint:       endpoint,
			Classification: TxnNotAdmitted,
			ClientID:       cmd.ClientID().String(),
			Sequence:       cmd.Sequence(),
			CommandSHA256:  cmd.Fingerprint().String(),
			Error:          &ErrorInfo{Code: string(model.ErrCanceled), Category: string(model.CategoryCanceled), Field: "client", Message: err.Error()},
			RawErr:         err,
		}
	}
	defer done()
	return c.submitAttemptInternal(opCtx, endpoint, cmd, attemptID)
}

func (c *Client) submitAttemptInternal(ctx context.Context, endpoint string, cmd Command, attemptID string) TxnOutcome {
	if !cmd.Valid() {
		err := &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidCommand), Field: "command", Message: "empty or unbuilt command"}
		return TxnOutcome{
			Endpoint:       endpoint,
			Classification: TxnNotAdmitted,
			Error:          &ErrorInfo{Code: string(model.ErrInvalidCommand), Category: string(model.CategoryValidation), Field: "command", Message: err.Message},
			RawErr:         err,
		}
	}
	cidStr := cmd.ClientID().String()
	seq := cmd.Sequence()
	sumHex := cmd.Fingerprint().String()
	if attemptID == "" {
		attemptID = generateAttemptID("p12")
	}
	base, expectedNode, err := c.checkEndpoint(endpoint)
	if err != nil {
		var se *SDKError
		code := string(model.ErrInvalidConfig)
		msg := err.Error()
		if errors.As(err, &se) {
			code = se.Code
			msg = se.Message
		}
		return TxnOutcome{
			Endpoint:       endpoint,
			Classification: TxnNotAdmitted,
			AttemptID:      attemptID,
			ClientID:       cidStr,
			Sequence:       seq,
			CommandSHA256:  sumHex,
			Error:          &ErrorInfo{Code: code, Category: string(model.CategoryValidation), Field: "endpoint", Message: msg},
			RawErr:         err,
		}
	}

	pv := protocol.ClientProtocolVersion1
	b64 := base64.StdEncoding.EncodeToString(cmd.canon)
	att := attemptID
	reqBytes, err := json.Marshal(protocol.ReplicatedTxnRequest{
		ProtocolVersion: &pv,
		AttemptID:       &att,
		CommandB64:      &b64,
	})
	if err != nil {
		return TxnOutcome{
			Endpoint:       base,
			Classification: TxnNotAdmitted,
			AttemptID:      attemptID,
			ClientID:       cidStr,
			Sequence:       seq,
			CommandSHA256:  sumHex,
			Error:          &ErrorInfo{Code: string(model.ErrInvalidCommand), Category: string(model.CategoryValidation), Field: "request", Message: err.Error()},
			RawErr:         err,
		}
	}

	makeUnknown := func(httpCode int, errCode, msg string, malformed, protoMismatch bool, cause error) TxnOutcome {
		if cause == nil {
			cause = &SDKError{
				Sentinel:      ErrUnknownOutcome,
				Code:          errCode,
				Category:      string(model.CategoryAmbiguous),
				Field:         "client_attempt",
				Message:       msg,
				ClientID:      cidStr,
				Sequence:      seq,
				CommandSHA256: sumHex,
			}
		}
		return TxnOutcome{
			Endpoint:         base,
			HTTPStatus:       httpCode,
			Classification:   TxnUnknown,
			AttemptID:        attemptID,
			ClientID:         cidStr,
			Sequence:         seq,
			CommandSHA256:    sumHex,
			RetryWarning:     "Outcome unknown for this attempt; resume strictly with the same client_id, sequence, and canonical command bytes.",
			MalformedServer:  malformed,
			ProtocolMismatch: protoMismatch,
			Error: &ErrorInfo{
				Code:     errCode,
				Category: string(model.CategoryAmbiguous),
				Field:    "client_attempt",
				Message:  msg,
			},
			RawErr: cause,
		}
	}

	reqCtx, cancel := context.WithTimeout(ctx, c.effectiveAttemptTimeout(ctx))
	defer cancel()
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, base+"/v1/transactions", bytes.NewReader(reqBytes))
	if err != nil {
		return TxnOutcome{
			Endpoint:       base,
			Classification: TxnNotAdmitted,
			AttemptID:      attemptID,
			ClientID:       cidStr,
			Sequence:       seq,
			CommandSHA256:  sumHex,
			Error:          &ErrorInfo{Code: string(model.ErrInvalidCommand), Category: string(model.CategoryValidation), Field: "http", Message: err.Error()},
			RawErr:         err,
		}
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := c.httpCl.Do(httpReq)
	if err != nil {
		return makeUnknown(0, string(model.ErrUnknownOutcome), "HTTP POST transport failure or timeout: "+err.Error(), false, false, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 && resp.StatusCode <= maxRedirectStatus {
		return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome),
			fmt.Sprintf("refused HTTP redirect %d on transaction attempt", resp.StatusCode), true, true, nil)
	}
	if !isValidJSONContentType(resp.Header.Get("Content-Type")) {
		return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome),
			fmt.Sprintf("unexpected Content-Type %q on transaction response", resp.Header.Get("Content-Type")), true, false, nil)
	}

	body, err := readBounded(resp.Body, maxStatusTxnRespBytes)
	if err != nil {
		return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "failed reading or oversized HTTP response body: "+err.Error(), true, false, err)
	}
	var parsed protocol.ReplicatedTxnResponse
	if err := config.DecodeStrictJSONObject(body, &parsed, model.ErrInvalidCommand, model.CategoryValidation); err != nil {
		return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "malformed strict JSON transaction response: "+err.Error(), true, false, err)
	}

	wantCluster := c.cfg.ClusterID.String()
	if parsed.ProtocolVersion != protocol.ClientProtocolVersion1 {
		return makeUnknown(resp.StatusCode, string(model.ErrUnsupportedVersion),
			fmt.Sprintf("unexpected protocol_version %d in response", parsed.ProtocolVersion), true, true, nil)
	}
	if parsed.SemanticsEpoch != 0 && parsed.SemanticsEpoch != protocol.SemanticsEpoch8 {
		return makeUnknown(resp.StatusCode, string(model.ErrUnsupportedVersion),
			fmt.Sprintf("unsupported semantics_epoch %d in response (expected %d)", parsed.SemanticsEpoch, protocol.SemanticsEpoch8), true, true, nil)
	}
	if parsed.ClusterID != wantCluster {
		return makeUnknown(resp.StatusCode, string(model.ErrInvalidConfig),
			fmt.Sprintf("mismatched cluster_id %q (expected %q)", parsed.ClusterID, wantCluster), true, true, nil)
	}
	if parsed.NodeID != expectedNode {
		return makeUnknown(resp.StatusCode, string(model.ErrInvalidConfig),
			fmt.Sprintf("mismatched node_id %q (expected %q)", parsed.NodeID, expectedNode), true, true, nil)
	}
	if parsed.AttemptID != attemptID {
		if parsed.Classification == protocol.TxnTerminal || parsed.Classification == protocol.TxnUnknown || parsed.AttemptID != "" {
			return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome),
				fmt.Sprintf("mismatched or missing attempt_id %q (expected %q)", parsed.AttemptID, attemptID), true, false, nil)
		}
	}

	switch parsed.Classification {
	case protocol.TxnTerminal:
		if resp.StatusCode != http.StatusOK || parsed.Error != nil {
			return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "inconsistent TERMINAL response envelope", true, false, nil)
		}
		if parsed.ClientID != cidStr || parsed.Sequence == nil || uint64(*parsed.Sequence) != seq || parsed.CommandSHA256 != sumHex {
			return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "TERMINAL identity or command digest mismatch", true, false, nil)
		}
		if parsed.SemanticsEpoch != protocol.SemanticsEpoch8 {
			return makeUnknown(resp.StatusCode, string(model.ErrUnsupportedVersion), "TERMINAL response missing semantics_epoch 8", true, true, nil)
		}

		switch parsed.Decision {
		case session.DecisionIdentityRefused:
			if parsed.Result != nil || parsed.Refusal == nil {
				return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "IDENTITY_REFUSED must carry refusal and no result", true, false, nil)
			}
			if parsed.Refusal.Authority != "replicated_raft_rsm" || uint64(parsed.Refusal.CarryingEntryIndex) == 0 || uint64(parsed.Refusal.EntryTerm) == 0 {
				return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "IDENTITY_REFUSED missing authority/carrying index/term", true, false, nil)
			}
			var expSeq *uint64
			switch parsed.Refusal.Code {
			case model.ErrRequestIDConflict:
				if parsed.Refusal.ExpectedSequence != nil {
					return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "REQUEST_ID_CONFLICT must not include expected_sequence", true, false, nil)
				}
			case model.ErrSequenceGap:
				if parsed.Refusal.ExpectedSequence != nil {
					v := uint64(*parsed.Refusal.ExpectedSequence)
					if v == 0 {
						return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "SEQUENCE_GAP expected_sequence cannot be zero", true, false, nil)
					}
					expSeq = &v
				}
			default:
				return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), fmt.Sprintf("unknown IDENTITY_REFUSED code %q", parsed.Refusal.Code), true, false, nil)
			}
			c.routes.observeSuccess(base, uint64(parsed.Refusal.EntryTerm))
			return TxnOutcome{
				Endpoint:       base,
				HTTPStatus:     resp.StatusCode,
				SemanticsEpoch: parsed.SemanticsEpoch,
				Classification: TxnTerminal,
				Decision:       DecisionIdentityRefused,
				ClusterID:      parsed.ClusterID,
				NodeID:         parsed.NodeID,
				Incarnation:    uint64(parsed.Incarnation),
				AttemptID:      attemptID,
				ClientID:       cidStr,
				Sequence:       seq,
				CommandSHA256:  sumHex,
				LeaderHint:     parsed.LeaderHint,
				Refusal: &IdentityRefusal{
					Authority:          parsed.Refusal.Authority,
					Code:               string(parsed.Refusal.Code),
					CarryingEntryIndex: uint64(parsed.Refusal.CarryingEntryIndex),
					EntryTerm:          uint64(parsed.Refusal.EntryTerm),
					ExpectedSequence:   expSeq,
				},
			}

		case session.DecisionAcceptedNew, session.DecisionAcceptedReplay:
			if parsed.Result == nil || parsed.Refusal != nil {
				return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "accepted TERMINAL response must carry result and no refusal", true, false, nil)
			}
			origVer := uint64(parsed.Result.OutcomeVersion)
			carryIdx := uint64(parsed.Result.CarryingEntryIndex)
			if !parsed.Result.Code.IsValid() || origVer == 0 || carryIdx == 0 || uint64(parsed.Result.EntryTerm) == 0 {
				return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "TERMINAL response missing valid code/version/index", true, false, nil)
			}
			if parsed.Result.Authority != "replicated_raft_rsm" {
				return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "TERMINAL response unexpected authority", true, false, nil)
			}
			if parsed.Decision == session.DecisionAcceptedNew && origVer != carryIdx {
				return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "ACCEPTED_NEW outcome_version must equal carrying_entry_index", true, false, nil)
			}
			if parsed.Decision == session.DecisionAcceptedReplay && origVer >= carryIdx {
				return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "ACCEPTED_REPLAY outcome_version must be strictly less than carrying_entry_index", true, false, nil)
			}
			wantStatus := "ok"
			if parsed.Result.Code != model.ResultOK {
				wantStatus = "rejected"
			}
			if parsed.Result.Status != wantStatus {
				return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "TERMINAL response status contradicts business code", true, false, nil)
			}
			if parsed.Result.CanonicalResultB64 == "" {
				return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "accepted TERMINAL response missing canonical_result_b64", true, false, nil)
			}
			resBytes, derr := txncodec.DecodeCanonicalBase64("canonical_result_b64", parsed.Result.CanonicalResultB64, session.AcceptedResultSize, "result")
			if derr != nil || len(resBytes) != session.AcceptedResultSize {
				return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "invalid canonical_result_b64 encoding or length", true, false, derr)
			}
			decRes, derr := session.DecodeAcceptedResult(resBytes)
			if derr != nil {
				return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "invalid VDBRES01 accepted result: "+derr.Error(), true, false, derr)
			}
			if verr := decRes.ValidateAgainstCommand(cmd.cmd, model.Fingerprint(cmd.fp)); verr != nil {
				return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "VDBRES01 disagrees with submitted command: "+verr.Error(), true, false, verr)
			}
			if decRes.OriginalVersion != origVer || decRes.Code != parsed.Result.Code ||
				decRes.HasFailure != parsed.Result.HasFailure || decRes.EffectiveChanges != parsed.Result.EffectiveChanges {
				return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "VDBRES01 disagrees with JSON result summary fields", true, false, nil)
			}
			var fd *FailureDetail
			if decRes.HasFailure {
				if parsed.Result.Failure == nil ||
					string(decRes.FailureSection) != parsed.Result.Failure.Section ||
					decRes.FailureIndex != parsed.Result.Failure.Index ||
					string(decRes.FailureReason) != parsed.Result.Failure.Reason {
					return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "VDBRES01 failure coordinates disagree with JSON result", true, false, nil)
				}
				fd = &FailureDetail{
					Section: parsed.Result.Failure.Section,
					Index:   parsed.Result.Failure.Index,
					Reason:  parsed.Result.Failure.Reason,
				}
			} else if parsed.Result.Failure != nil {
				return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "OK VDBRES01 cannot carry JSON failure detail", true, false, nil)
			}
			c.routes.observeSuccess(base, uint64(parsed.Result.EntryTerm))
			return TxnOutcome{
				Endpoint:       base,
				HTTPStatus:     resp.StatusCode,
				SemanticsEpoch: parsed.SemanticsEpoch,
				Classification: TxnTerminal,
				Decision:       TxnDecision(parsed.Decision),
				ClusterID:      parsed.ClusterID,
				NodeID:         parsed.NodeID,
				Incarnation:    uint64(parsed.Incarnation),
				AttemptID:      attemptID,
				ClientID:       cidStr,
				Sequence:       seq,
				CommandSHA256:  sumHex,
				LeaderHint:     parsed.LeaderHint,
				Result: &AcceptedResult{
					Authority:          parsed.Result.Authority,
					Status:             parsed.Result.Status,
					Code:               string(parsed.Result.Code),
					OriginalVersion:    origVer,
					CarryingEntryIndex: carryIdx,
					EntryTerm:          uint64(parsed.Result.EntryTerm),
					HasFailure:         parsed.Result.HasFailure,
					Failure:            fd,
					EffectiveChanges:   parsed.Result.EffectiveChanges,
					CanonicalResultB64: parsed.Result.CanonicalResultB64,
					canonicalBytes:     bytes.Clone(resBytes),
				},
			}

		default:
			return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), fmt.Sprintf("missing or unsupported TERMINAL decision %q", parsed.Decision), true, false, nil)
		}

	case protocol.TxnNotAdmitted:
		if parsed.Result != nil || parsed.Refusal != nil || parsed.Error == nil {
			return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "inconsistent NOT_ADMITTED response envelope", true, false, nil)
		}
		if parsed.LeaderHint != "" {
			var term uint64
			if parsed.ObservedTerm != nil {
				term = uint64(*parsed.ObservedTerm)
			}
			c.routes.observeHint(parsed.LeaderHint, term)
		}
		return TxnOutcome{
			Endpoint:       base,
			HTTPStatus:     resp.StatusCode,
			Classification: TxnNotAdmitted,
			ClusterID:      parsed.ClusterID,
			NodeID:         parsed.NodeID,
			Incarnation:    uint64(parsed.Incarnation),
			AttemptID:      attemptID,
			ClientID:       cidStr,
			Sequence:       seq,
			CommandSHA256:  sumHex,
			LeaderHint:     parsed.LeaderHint,
			Error: &ErrorInfo{
				Code:     string(parsed.Error.Code),
				Category: string(parsed.Error.Category),
				Field:    parsed.Error.Field,
				Message:  parsed.Error.Message,
			},
		}

	case protocol.TxnUnknown:
		if parsed.Result != nil || parsed.Refusal != nil || parsed.Error == nil {
			return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), "inconsistent UNKNOWN response envelope", true, false, nil)
		}
		return TxnOutcome{
			Endpoint:       base,
			HTTPStatus:     resp.StatusCode,
			Classification: TxnUnknown,
			ClusterID:      parsed.ClusterID,
			NodeID:         parsed.NodeID,
			Incarnation:    uint64(parsed.Incarnation),
			AttemptID:      attemptID,
			ClientID:       cidStr,
			Sequence:       seq,
			CommandSHA256:  sumHex,
			LeaderHint:     parsed.LeaderHint,
			RetryWarning:   parsed.RetryWarning,
			Error: &ErrorInfo{
				Code:     string(parsed.Error.Code),
				Category: string(model.CategoryAmbiguous),
				Field:    parsed.Error.Field,
				Message:  parsed.Error.Message,
			},
		}

	default:
		return makeUnknown(resp.StatusCode, string(model.ErrUnknownOutcome), fmt.Sprintf("unknown response classification %q", parsed.Classification), true, false, nil)
	}
}

func (c *Client) effectiveAttemptTimeout(ctx context.Context) time.Duration {
	if dl, ok := ctx.Deadline(); ok {
		rem := time.Until(dl)
		if rem <= 0 {
			return 1 * time.Millisecond
		}
		if rem < c.attTimeout {
			return rem
		}
	}
	return c.attTimeout
}

// Get reads a single key using GetMany semantics (defaulting to LINEARIZABLE).
func (c *Client) Get(ctx context.Context, key []byte, opts ReadOptions) (ReadResult, error) {
	return c.GetMany(ctx, [][]byte{key}, opts)
}

// GetMany reads an ordered slice of keys at one consistent snapshot via POST /v2/read.
// Defaults to LINEARIZABLE when opts.Mode is empty. Never silently downgrades consistency
// mode, never drops MinVersion, and never switches away from an explicitly targeted replica
// unless opts.AllowAnyReplica is true.
func (c *Client) GetMany(ctx context.Context, keys [][]byte, opts ReadOptions) (ReadResult, error) {
	opCtx, done, err := c.enterOp(ctx)
	if err != nil {
		return ReadResult{}, err
	}
	defer done()

	mode := opts.Mode
	if mode == "" {
		mode = ModeLinearizable
	}
	if mode != ModeLinearizable && mode != ModeAtVersion && mode != ModeLocal {
		return ReadResult{}, &SDKError{
			Sentinel: ErrValidation, Code: string(model.ErrInvalidCommand), Field: "mode",
			Message: fmt.Sprintf("unsupported read mode %q (want LINEARIZABLE, AT_VERSION, or LOCAL)", mode),
		}
	}
	if mode == ModeAtVersion {
		if opts.AtVersion == nil {
			return ReadResult{}, &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidCommand), Field: "at_version", Message: "AT_VERSION requires explicit AtVersion (including 0)"}
		}
		if opts.MinVersion != nil {
			return ReadResult{}, &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidCommand), Field: "min_version", Message: "AT_VERSION forbids MinVersion"}
		}
	} else if opts.AtVersion != nil {
		return ReadResult{}, &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidCommand), Field: "at_version", Message: fmt.Sprintf("%s forbids AtVersion", mode)}
	}
	if opts.Wait && opts.AtVersion == nil && opts.MinVersion == nil {
		return ReadResult{}, &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidCommand), Field: "wait", Message: "Wait=true requires AtVersion or MinVersion"}
	}
	if len(keys) == 0 || len(keys) > MaxReadBatchKeys {
		return ReadResult{}, &SDKError{
			Sentinel: ErrValidation, Code: string(model.ErrLimitExceeded), Field: "keys",
			Message: fmt.Sprintf("read key count %d must be between 1 and %d", len(keys), MaxReadBatchKeys),
		}
	}
	ownedKeys := make([][]byte, len(keys))
	lim := c.internalCfg.Limits
	for i, k := range keys {
		if len(k) == 0 || len(k) > lim.MaxKeyBytes {
			return ReadResult{}, &SDKError{
				Sentinel: ErrValidation, Code: string(model.ErrInvalidCommand), Field: fmt.Sprintf("keys[%d]", i),
				Message: fmt.Sprintf("key length %d out of bounds 1..%d", len(k), lim.MaxKeyBytes),
			}
		}
		ownedKeys[i] = bytes.Clone(k)
	}
	if opts.Timeout < 0 {
		return ReadResult{}, &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidConfig), Field: "timeout", Message: "read timeout cannot be negative"}
	}
	totalTimeout := opts.Timeout
	if totalTimeout == 0 {
		totalTimeout = c.totalTimeout
	}
	if dl, ok := opCtx.Deadline(); ok {
		if rem := time.Until(dl); rem < totalTimeout {
			totalTimeout = rem
		}
	}
	if totalTimeout <= 0 {
		return ReadResult{}, &SDKError{Sentinel: ErrCanceled, Code: string(model.ErrCanceled), Field: "read", Message: "caller deadline already expired"}
	}

	var candidates []string
	strictTarget := false
	if opts.TargetEndpoint != "" && opts.TargetMember != "" {
		return ReadResult{}, &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidConfig), Field: "target", Message: "specify at most one of TargetEndpoint or TargetMember"}
	}
	if opts.TargetEndpoint != "" {
		norm, _, cerr := c.checkEndpoint(opts.TargetEndpoint)
		if cerr != nil {
			return ReadResult{}, cerr
		}
		candidates = append(candidates, norm)
		strictTarget = !opts.AllowAnyReplica
	} else if opts.TargetMember != "" {
		ep, ok := c.routes.resolveNode(opts.TargetMember)
		if !ok {
			return ReadResult{}, &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidConfig), Field: "target_member", Message: fmt.Sprintf("unknown member %q", opts.TargetMember)}
		}
		candidates = append(candidates, ep)
		strictTarget = !opts.AllowAnyReplica
	}
	if !strictTarget {
		seen := map[string]bool{}
		for _, ep := range candidates {
			seen[ep] = true
		}
		for _, ep := range c.endpoints {
			if !seen[ep] {
				candidates = append(candidates, ep)
			}
		}
	}

	readCtx, cancel := context.WithTimeout(opCtx, totalTimeout)
	defer cancel()

	var lastErr error
	backoff := DefaultInitialBackoff
	epIdx := 0
	for {
		if readCtx.Err() != nil {
			if lastErr != nil {
				return ReadResult{}, &SDKError{Sentinel: ErrCanceled, Code: string(model.ErrCanceled), Field: "read", Message: "read deadline expired before succeeding", Cause: lastErr}
			}
			return ReadResult{}, &SDKError{Sentinel: ErrCanceled, Code: string(model.ErrCanceled), Field: "read", Message: "read canceled or deadline expired", Cause: readCtx.Err()}
		}
		target := candidates[epIdx%len(candidates)]
		if !strictTarget && epIdx == 0 && mode == ModeLinearizable {
			if picked := c.routes.pick(c.nowFn(), ""); picked != "" {
				target = picked
			}
		}
		epIdx++

		remMS := uint64(protocol.DefaultReadV2TimeoutMS)
		if dl, ok := readCtx.Deadline(); ok {
			rem := time.Until(dl)
			if rem <= 0 {
				continue
			}
			ms := rem.Milliseconds()
			if ms < 1 {
				ms = 1
			}
			if ms > protocol.MaxReadV2TimeoutMS {
				ms = protocol.MaxReadV2TimeoutMS
			}
			remMS = uint64(ms)
		}

		res, status, hint, rerr := c.readV2Once(readCtx, target, mode, ownedKeys, opts.AtVersion, opts.MinVersion, opts.Wait, remMS)
		if rerr == nil {
			return res, nil
		}
		lastErr = rerr
		if hint != "" && !strictTarget {
			if hintedURL, ok := c.routes.resolveNode(hint); ok {
				for i, cand := range candidates {
					if cand == hintedURL {
						epIdx = i
						break
					}
				}
			}
		}
		if !isRetryableReadErr(mode, status, strictTarget, rerr) {
			return ReadResult{}, rerr
		}
		if strictTarget && len(candidates) == 1 && status != http.StatusServiceUnavailable && status != 0 {
			return ReadResult{}, rerr
		}
		rem := time.Duration(math.MaxInt64)
		if dl, ok := readCtx.Deadline(); ok {
			rem = time.Until(dl)
		}
		sleep := backoff
		if sleep > rem {
			sleep = rem
		}
		if err := sleepCtx(readCtx, sleep); err != nil {
			return ReadResult{}, &SDKError{Sentinel: ErrCanceled, Code: string(model.ErrCanceled), Field: "read", Message: "read deadline expired during retry backoff", Cause: lastErr}
		}
		if backoff < 200*time.Millisecond {
			backoff *= 2
			if backoff > 200*time.Millisecond {
				backoff = 200 * time.Millisecond
			}
		}
	}
}

func isRetryableReadErr(mode ReadMode, status int, strictTarget bool, err error) bool {
	if errors.Is(err, ErrProtocolMismatch) || errors.Is(err, ErrValidation) {
		return false
	}
	if status == 0 {
		return true
	}
	var se *SDKError
	if !errors.As(err, &se) {
		return status == http.StatusServiceUnavailable || status == http.StatusGatewayTimeout
	}
	switch model.ErrorCode(se.Code) {
	case model.ErrNotLeader, model.ErrOverload, model.ErrNoQuorum:
		return !strictTarget || mode == ModeLinearizable
	case model.ErrVersionNotApplied:
		if strictTarget {
			return status == http.StatusServiceUnavailable
		}
		return true
	case model.ErrVersionUnavailable:
		return !strictTarget && status == http.StatusServiceUnavailable
	default:
		return false
	}
}

func (c *Client) readV2Once(ctx context.Context, endpoint string, mode ReadMode, keys [][]byte, atVer, minVer *uint64, wait bool, timeoutMS uint64) (ReadResult, int, string, error) {
	base, expectedNode, err := c.checkEndpoint(endpoint)
	if err != nil {
		return ReadResult{}, 0, "", err
	}
	rmode := readsvc.Mode(mode)
	bodyReq, err := readsvc.EncodeReadV2Request(rmode, keys, atVer, minVer, wait, timeoutMS)
	if err != nil {
		return ReadResult{}, 0, "", wrapModelErr(ErrValidation, err)
	}
	if len(bodyReq) > MaxReadRequestBytes {
		return ReadResult{}, 0, "", &SDKError{Sentinel: ErrValidation, Code: string(model.ErrLimitExceeded), Field: "request", Message: "encoded /v2/read request exceeds 512 KiB cap"}
	}
	reqCtx, cancel := context.WithTimeout(ctx, time.Duration(timeoutMS)*time.Millisecond+50*time.Millisecond)
	defer cancel()
	if c.attTimeout > 0 && mode != ModeAtVersion && !wait {
		if dl, ok := reqCtx.Deadline(); !ok || time.Until(dl) > c.attTimeout {
			var c2 context.CancelFunc
			reqCtx, c2 = context.WithTimeout(ctx, c.attTimeout)
			defer c2()
		}
	}
	httpReq, err := http.NewRequestWithContext(reqCtx, http.MethodPost, base+"/v2/read", bytes.NewReader(bodyReq))
	if err != nil {
		return ReadResult{}, 0, "", err
	}
	httpReq.Header.Set("Content-Type", "application/json")

	resp, err := c.httpCl.Do(httpReq)
	if err != nil {
		return ReadResult{}, 0, "", &SDKError{Sentinel: ErrNotAdmitted, Code: string(model.ErrIO), Field: "read", Message: "read HTTP request failed", Cause: err}
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 && resp.StatusCode <= maxRedirectStatus {
		return ReadResult{}, resp.StatusCode, "", &SDKError{
			Sentinel: ErrProtocolMismatch, Code: string(model.ErrInvalidCommand), Field: "http.redirect",
			Message: fmt.Sprintf("refused HTTP redirect %d on /v2/read", resp.StatusCode),
		}
	}
	if !isValidJSONContentType(resp.Header.Get("Content-Type")) {
		return ReadResult{}, resp.StatusCode, "", &SDKError{
			Sentinel: ErrProtocolMismatch, Code: string(model.ErrInvalidCommand), Field: "content_type",
			Message: fmt.Sprintf("unexpected /v2/read Content-Type %q", resp.Header.Get("Content-Type")),
		}
	}
	raw, err := readBounded(resp.Body, maxReadRespBytes)
	if err != nil {
		return ReadResult{}, resp.StatusCode, "", err
	}
	var out protocol.ReadV2Response
	if err := config.DecodeStrictJSONObject(raw, &out, model.ErrInvalidCommand, model.CategoryValidation); err != nil {
		return ReadResult{}, resp.StatusCode, "", wrapModelErr(ErrProtocolMismatch, err)
	}
	wantCluster := c.cfg.ClusterID.String()
	if resp.StatusCode == http.StatusOK {
		if verr := readsvc.ValidateReadV2Success(out, rmode, keys, atVer, minVer, wantCluster, expectedNode); verr != nil {
			return ReadResult{}, resp.StatusCode, out.LeaderHint, wrapModelErr(ErrProtocolMismatch, verr)
		}
		if out.ClusterID != wantCluster || out.NodeID != expectedNode {
			return ReadResult{}, resp.StatusCode, out.LeaderHint, &SDKError{
				Sentinel: ErrProtocolMismatch, Code: string(model.ErrInvalidConfig), Field: "identity",
				Message: "read response missing or mismatched cluster/node identity",
			}
		}
		var barrier *BarrierProof
		if out.Barrier != nil {
			if out.Barrier.ObservedRoleAtAuth != "LEADER" {
				return ReadResult{}, resp.StatusCode, out.LeaderHint, &SDKError{
					Sentinel: ErrProtocolMismatch, Code: string(model.ErrInvariantViolation), Field: "barrier.observed_role_at_auth",
					Message: fmt.Sprintf("LINEARIZABLE barrier role %q != LEADER", out.Barrier.ObservedRoleAtAuth),
				}
			}
			barrier = &BarrierProof{
				BarrierIndex:       uint64(out.Barrier.BarrierIndex),
				BarrierTerm:        uint64(out.Barrier.BarrierTerm),
				ObservedRoleAtAuth: out.Barrier.ObservedRoleAtAuth,
				ObservedTermAtAuth: uint64(out.Barrier.ObservedTermAtAuth),
				AttemptID:          out.Barrier.AttemptID,
			}
			c.routes.observeSuccess(base, uint64(out.Barrier.ObservedTermAtAuth))
		}
		items := make([]ReadItem, len(out.Items))
		for i, it := range out.Items {
			kb, _ := txncodec.DecodeCanonicalBase64("key", it.Key, model.HardMaxKeyBytes, "key")
			ri := ReadItem{
				key:              kb,
				Status:           it.Status,
				Found:            it.Found,
				MutationVersion:  uint64(it.MutationVersion),
				Deleted:          it.Deleted,
				TombstoneVersion: uint64(it.TombstoneVersion),
			}
			if it.Value != nil {
				vb, _ := txncodec.DecodeCanonicalBase64("value", *it.Value, model.HardMaxValueBytes, "value")
				if vb == nil {
					vb = []byte{}
				}
				ri.value = vb
				ri.hasValue = true
			}
			items[i] = ri
		}
		var diagLocal *uint64
		if out.DiagnosticLocalApplied != nil {
			v := uint64(*out.DiagnosticLocalApplied)
			diagLocal = &v
		}
		return ReadResult{
			ProtocolVersion:        out.ProtocolVersion,
			SemanticsEpoch:         out.SemanticsEpoch,
			ClusterID:              out.ClusterID,
			NodeID:                 out.NodeID,
			Incarnation:            uint64(out.Incarnation),
			Endpoint:               base,
			RequestedMode:          mode,
			ServedMode:             ReadMode(out.Mode),
			StaleAllowed:           out.StaleAllowed,
			ConsistencyLabel:       out.ConsistencyLabel,
			SnapshotVersion:        uint64(out.SnapshotVersion),
			RetentionFloor:         uint64(out.RetentionFloor),
			Barrier:                barrier,
			Items:                  items,
			DiagnosticLocalApplied: diagLocal,
			LeaderHint:             out.LeaderHint,
		}, resp.StatusCode, out.LeaderHint, nil
	}

	if out.ClusterID != "" && out.ClusterID != wantCluster {
		return ReadResult{}, resp.StatusCode, out.LeaderHint, &SDKError{
			Sentinel: ErrProtocolMismatch, Code: string(model.ErrInvalidConfig), Field: "cluster_id",
			Message: fmt.Sprintf("read v2 error cluster_id %q != expected %q", out.ClusterID, wantCluster),
		}
	}
	if out.Error != nil {
		sent := sentinelForCode(string(out.Error.Code))
		return ReadResult{}, resp.StatusCode, out.LeaderHint, &SDKError{
			Sentinel: sent,
			Code:     string(out.Error.Code),
			Category: string(out.Error.Category),
			Field:    out.Error.Field,
			Message:  out.Error.Message,
		}
	}
	return ReadResult{}, resp.StatusCode, out.LeaderHint, &SDKError{
		Sentinel: ErrNotAdmitted, Code: string(model.ErrIO), Field: "read",
		Message: fmt.Sprintf("read v2 HTTP status %d", resp.StatusCode),
	}
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
