package httppeer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"veritydb/internal/transport"
	"veritydb/internal/transport/wire"
)

var errRedirectBlocked = errors.New("http redirects disabled on peer transport")

// ClientOptions configures optional non-production or observability hooks on Client.
// Use only loopback test targets when injecting DialContext.
type ClientOptions struct {
	DialContext func(ctx context.Context, network, addr string) (net.Conn, error)
	Logger      *slog.Logger
	// UseEnvProxy is always false in production builds; left false cleanly disables env proxies.
}

type trackingBodyReader struct {
	r           *bytes.Reader
	sentStarted *atomic.Bool
}

func (t *trackingBodyReader) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	if n > 0 {
		t.sentStarted.Store(true)
	}
	return n, err
}

// Client implements bounded outgoing peer RPC calls over HTTP/1.1 with per-class
// connection pools, per-peer admission caps, and single terminal completion guarantees.
type Client struct {
	identity *transport.ClusterIdentity
	alloc    *transport.AttemptAllocator
	logger   *slog.Logger

	ordinaryClient *http.Client
	ordinaryTr     *http.Transport
	snapshotClient *http.Client
	snapshotTr     *http.Transport

	peerSemMu sync.Mutex
	peerSems  map[string]*countSem

	shutdownCtx    context.Context
	shutdownCancel context.CancelFunc
	closed         atomic.Bool
	closeOnce      sync.Once

	attempts   atomic.Uint64
	successes  atomic.Uint64
	errs       atomic.Uint64
	uncertain  atomic.Uint64
	overloaded atomic.Uint64
	inflight   atomic.Int64
	peakIn     atomic.Int64
	byMethodMu sync.Mutex
	byMethod   map[string]uint64
}

type countSem struct {
	mu   sync.Mutex
	used int
	cap  int
}

func newCountSem(capacity int) *countSem {
	return &countSem{cap: capacity}
}

func (s *countSem) TryAcquire() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.used >= s.cap {
		return false
	}
	s.used++
	return true
}

func (s *countSem) Release() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.used > 0 {
		s.used--
	}
}

// NewClient constructs a bounded HTTP/1.1 peer client for identity and allocator.
func NewClient(identity *transport.ClusterIdentity, alloc *transport.AttemptAllocator, opts ClientOptions) (*Client, error) {
	if identity == nil || alloc == nil {
		return nil, &transport.TransportError{
			Code:    transport.ErrInvalidArgument,
			Message: "ClusterIdentity and AttemptAllocator are required",
		}
	}
	trCfg := identity.TransportConfig()
	baseDial := opts.DialContext
	if baseDial == nil {
		dialer := &net.Dialer{
			Timeout:   trCfg.DialTimeout(),
			KeepAlive: 30 * time.Second,
		}
		baseDial = dialer.DialContext
	}
	makeTransport := func(respHdrTimeout time.Duration) *http.Transport {
		return &http.Transport{
			Proxy:                  nil, // Explicitly disables HTTP_PROXY / HTTPS_PROXY environment discovery.
			DialContext:            baseDial,
			DisableCompression:     true,
			MaxConnsPerHost:        trCfg.MaxInflightPerPeer,
			MaxIdleConnsPerHost:    trCfg.MaxInflightPerPeer,
			MaxIdleConns:           trCfg.MaxInflightPerPeer * 4,
			IdleConnTimeout:        trCfg.IdleConnTimeout(),
			ResponseHeaderTimeout:  respHdrTimeout,
			MaxResponseHeaderBytes: int64(trCfg.MaxHTTPHeaderBytes),
		}
	}

	ordTr := makeTransport(trCfg.ResponseHeaderTimeout())
	snapTr := makeTransport(trCfg.SnapshotAttemptBudget())
	blockRedirect := func(*http.Request, []*http.Request) error {
		return errRedirectBlocked
	}

	peerSems := make(map[string]*countSem)
	for _, p := range identity.Peers() {
		peerSems[p.NodeID] = newCountSem(trCfg.MaxInflightPerPeer)
	}

	ctx, cancel := context.WithCancel(context.Background())
	return &Client{
		identity:   identity,
		alloc:      alloc,
		logger:     opts.Logger,
		ordinaryTr: ordTr,
		ordinaryClient: &http.Client{
			Transport:     ordTr,
			CheckRedirect: blockRedirect,
		},
		snapshotTr: snapTr,
		snapshotClient: &http.Client{
			Transport:     snapTr,
			CheckRedirect: blockRedirect,
		},
		peerSems:       peerSems,
		shutdownCtx:    ctx,
		shutdownCancel: cancel,
		byMethod:       make(map[string]uint64),
	}, nil
}

func (c *Client) Identity() *transport.ClusterIdentity { return c.identity }
func (c *Client) Token() [16]byte                      { return c.alloc.Token() }

// Close prevents new calls, cancels in-flight attempts, and closes idle sockets.
func (c *Client) Close() error {
	c.closeOnce.Do(func() {
		c.closed.Store(true)
		c.shutdownCancel()
		c.ordinaryTr.CloseIdleConnections()
		c.snapshotTr.CloseIdleConnections()
	})
	return nil
}

func (c *Client) recordFailure(err *transport.TransportError) {
	c.errs.Add(1)
	if err.DeliveryUncertain {
		c.uncertain.Add(1)
	}
	if err.Code == transport.ErrOverloaded {
		c.overloaded.Add(1)
	}
}

func (c *Client) Call(ctx context.Context, peerID string, caller transport.CallerContext, method wire.Method, req wire.Payload) (transport.CallResult, error) {
	start := time.Now()
	if ctx == nil {
		ctx = context.Background()
	}
	if cerr := ctx.Err(); cerr != nil {
		code := transport.ErrCanceled
		if errors.Is(cerr, context.DeadlineExceeded) {
			code = transport.ErrTimeout
		}
		te := &transport.TransportError{
			Code:              code,
			DeliveryUncertain: false,
			Message:           "caller context canceled before call admission",
			Cause:             cerr,
		}
		c.recordFailure(te)
		return transport.CallResult{}, te
	}
	if c.closed.Load() {
		te := &transport.TransportError{
			Code:              transport.ErrClosed,
			DeliveryUncertain: false,
			Message:           "peer transport client is closed",
		}
		c.recordFailure(te)
		return transport.CallResult{}, te
	}

	target, err := c.identity.ResolveRemotePeer(peerID)
	if err != nil {
		var te *transport.TransportError
		if errors.As(err, &te) {
			c.recordFailure(te)
			return transport.CallResult{}, te
		}
		return transport.CallResult{}, err
	}
	spec, ok := wire.LookupMethod(method)
	if !ok {
		te := &transport.TransportError{
			Code:    transport.ErrInvalidArgument,
			Message: fmt.Sprintf("unknown peer RPC method %d", method),
		}
		c.recordFailure(te)
		return transport.CallResult{}, te
	}
	bounds, err := c.identity.BoundsForMethod(method)
	if err != nil {
		return transport.CallResult{}, err
	}

	sem := c.peerSems[target.NodeID]
	if sem == nil || !sem.TryAcquire() {
		te := &transport.TransportError{
			Code:              transport.ErrOverloaded,
			DeliveryUncertain: false,
			Retryable:         true,
			Message:           fmt.Sprintf("per-peer inflight limit reached for %s", target.NodeID),
		}
		c.recordFailure(te)
		return transport.CallResult{}, te
	}
	defer sem.Release()

	curIn := c.inflight.Add(1)
	updateMax(&c.peakIn, curIn)
	defer c.inflight.Add(-1)

	seq, err := c.alloc.NextSequence()
	if err != nil {
		var te *transport.TransportError
		if errors.As(err, &te) {
			c.recordFailure(te)
			return transport.CallResult{}, te
		}
		return transport.CallResult{}, err
	}
	meta := transport.AttemptMeta{
		ClusterID:     c.identity.ClusterID(),
		InstanceToken: c.alloc.Token(),
		AttemptSeq:    seq,
		SourceNodeID:  c.identity.LocalMember().NodeID,
		TargetNodeID:  target.NodeID,
		Method:        method,
		Caller:        caller,
	}

	frameBytes, ownedReq, err := transport.BuildRequestFrame(meta, req, bounds)
	if err != nil {
		var te *transport.TransportError
		if errors.As(err, &te) {
			c.recordFailure(te)
			return transport.CallResult{}, te
		}
		return transport.CallResult{}, err
	}

	c.attempts.Add(1)
	c.byMethodMu.Lock()
	c.byMethod[spec.Name]++
	c.byMethodMu.Unlock()

	trCfg := c.identity.TransportConfig()
	budget := trCfg.AttemptTimeout()
	httpClient := c.ordinaryClient
	if spec.SnapshotChannel {
		budget = trCfg.SnapshotAttemptBudget()
		httpClient = c.snapshotClient
	}
	callCtx, cancelCall := context.WithTimeout(ctx, budget)
	defer cancelCall()
	stopAfter := context.AfterFunc(c.shutdownCtx, cancelCall)
	defer stopAfter()

	var sentStarted atomic.Bool
	bodyReader := &trackingBodyReader{
		r:           bytes.NewReader(frameBytes),
		sentStarted: &sentStarted,
	}
	url := transport.PeerURL(target, spec.Route)
	httpReq, err := http.NewRequestWithContext(callCtx, http.MethodPost, url, bodyReader)
	if err != nil {
		te := &transport.TransportError{
			Code:    transport.ErrInvalidArgument,
			Attempt: meta,
			Message: "failed constructing outbound HTTP request",
			Cause:   err,
		}
		c.recordFailure(te)
		return transport.CallResult{}, te
	}
	httpReq.Header.Set("Content-Type", wire.MediaTypePeerV1)
	httpReq.ContentLength = int64(len(frameBytes))
	httpReq.GetBody = nil // Prohibit implicit transport replay after bytes leave.

	resp, doErr := httpClient.Do(httpReq)
	if doErr != nil {
		te := c.classifyDoError(ctx, callCtx, meta, sentStarted.Load(), doErr)
		c.recordFailure(te)
		return transport.CallResult{}, te
	}
	if resp.ContentLength > int64(bounds.MaxFrameBytes) {
		_ = resp.Body.Close()
		te := &transport.TransportError{
			Code:              transport.ErrMalformedResponse,
			Attempt:           meta,
			DeliveryUncertain: true,
			Message:           fmt.Sprintf("declared response Content-Length %d exceeds cap %d", resp.ContentLength, bounds.MaxFrameBytes),
		}
		c.recordFailure(te)
		return transport.CallResult{}, te
	}
	if resp.StatusCode == http.StatusTooManyRequests {
		_ = resp.Body.Close()
		te := &transport.TransportError{
			Code:              transport.ErrOverloaded,
			Attempt:           meta,
			DeliveryUncertain: false,
			Retryable:         true,
			Message:           "remote peer returned HTTP 429 overload prior to dispatch",
		}
		c.recordFailure(te)
		return transport.CallResult{}, te
	}
	if resp.StatusCode != http.StatusOK {
		_ = resp.Body.Close()
		te := &transport.TransportError{
			Code:              transport.ErrHTTPRejected,
			Attempt:           meta,
			DeliveryUncertain: true,
			Message:           fmt.Sprintf("remote peer returned non-200 HTTP status %d", resp.StatusCode),
		}
		c.recordFailure(te)
		return transport.CallResult{}, te
	}
	ctVals := resp.Header.Values("Content-Type")
	if len(ctVals) != 1 || ctVals[0] != wire.MediaTypePeerV1 {
		_ = resp.Body.Close()
		te := &transport.TransportError{
			Code:              transport.ErrMalformedResponse,
			Attempt:           meta,
			DeliveryUncertain: true,
			Message:           fmt.Sprintf("invalid peer response Content-Type: %v", ctVals),
		}
		c.recordFailure(te)
		return transport.CallResult{}, te
	}
	if ceVals := resp.Header.Values("Content-Encoding"); len(ceVals) > 0 && !(len(ceVals) == 1 && ceVals[0] == "identity") {
		_ = resp.Body.Close()
		te := &transport.TransportError{
			Code:              transport.ErrMalformedResponse,
			Attempt:           meta,
			DeliveryUncertain: true,
			Message:           fmt.Sprintf("prohibited peer response Content-Encoding: %v", ceVals),
		}
		c.recordFailure(te)
		return transport.CallResult{}, te
	}

	respBytes, readErr := io.ReadAll(io.LimitReader(resp.Body, int64(bounds.MaxFrameBytes)+1))
	_ = resp.Body.Close()
	if readErr != nil {
		te := c.classifyReadError(ctx, callCtx, meta, readErr)
		c.recordFailure(te)
		return transport.CallResult{}, te
	}
	if len(respBytes) > bounds.MaxFrameBytes {
		te := &transport.TransportError{
			Code:              transport.ErrMalformedResponse,
			Attempt:           meta,
			DeliveryUncertain: true,
			Message:           fmt.Sprintf("peer response exceeded cap %d bytes", bounds.MaxFrameBytes),
		}
		c.recordFailure(te)
		return transport.CallResult{}, te
	}

	decoded, corrErr := transport.ValidateCorrelatedResponse(meta, ownedReq, respBytes, bounds)
	if corrErr != nil {
		var te *transport.TransportError
		if errors.As(corrErr, &te) {
			c.recordFailure(te)
			return transport.CallResult{}, te
		}
		return transport.CallResult{}, corrErr
	}

	c.successes.Add(1)
	return transport.CallResult{
		Attempt: meta,
		Status:  wire.StatusOK,
		Payload: decoded.Payload,
		Elapsed: time.Since(start),
	}, nil
}

func (c *Client) classifyDoError(parentCtx, callCtx context.Context, meta transport.AttemptMeta, sentStarted bool, err error) *transport.TransportError {
	if errors.Is(err, errRedirectBlocked) {
		return &transport.TransportError{
			Code:              transport.ErrHTTPRejected,
			Attempt:           meta,
			DeliveryUncertain: sentStarted,
			Message:           "peer response attempted prohibited HTTP redirect",
			Cause:             err,
		}
	}
	if c.closed.Load() || c.shutdownCtx.Err() != nil {
		return &transport.TransportError{
			Code:              transport.ErrClosed,
			Attempt:           meta,
			DeliveryUncertain: sentStarted,
			Message:           "peer transport closed during call",
			Cause:             err,
		}
	}
	var netErrTimeout net.Error
	isTimeout := errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, os.ErrDeadlineExceeded) ||
		errors.Is(callCtx.Err(), context.DeadlineExceeded) ||
		(errors.As(err, &netErrTimeout) && netErrTimeout.Timeout())
	if isTimeout {
		cause := err
		if !errors.Is(cause, context.DeadlineExceeded) {
			cause = fmt.Errorf("%w: %v", context.DeadlineExceeded, err)
		}
		return &transport.TransportError{
			Code:              transport.ErrTimeout,
			Attempt:           meta,
			DeliveryUncertain: sentStarted,
			Retryable:         true,
			Message:           "peer request exceeded deadline",
			Cause:             cause,
		}
	}
	if errors.Is(err, context.Canceled) || errors.Is(parentCtx.Err(), context.Canceled) {
		cause := err
		if !errors.Is(cause, context.Canceled) {
			cause = fmt.Errorf("%w: %v", context.Canceled, err)
		}
		return &transport.TransportError{
			Code:              transport.ErrCanceled,
			Attempt:           meta,
			DeliveryUncertain: sentStarted,
			Message:           "peer request canceled",
			Cause:             cause,
		}
	}
	var netErr *net.OpError
	if !sentStarted && errors.As(err, &netErr) && netErr.Op == "dial" {
		return &transport.TransportError{
			Code:              transport.ErrDialFailed,
			Attempt:           meta,
			DeliveryUncertain: false,
			Retryable:         true,
			Message:           "failed dialing remote peer endpoint",
			Cause:             err,
		}
	}
	return &transport.TransportError{
		Code:              transport.ErrConnFailed,
		Attempt:           meta,
		DeliveryUncertain: sentStarted,
		Retryable:         true,
		Message:           "peer HTTP transport connection failure",
		Cause:             err,
	}
}

func (c *Client) classifyReadError(parentCtx, callCtx context.Context, meta transport.AttemptMeta, err error) *transport.TransportError {
	if c.closed.Load() || c.shutdownCtx.Err() != nil {
		return &transport.TransportError{
			Code:              transport.ErrClosed,
			Attempt:           meta,
			DeliveryUncertain: true,
			Message:           "peer transport closed while reading response",
			Cause:             err,
		}
	}
	var netErrTimeout net.Error
	isTimeout := errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, os.ErrDeadlineExceeded) ||
		errors.Is(callCtx.Err(), context.DeadlineExceeded) ||
		(errors.As(err, &netErrTimeout) && netErrTimeout.Timeout())
	if isTimeout {
		cause := err
		if !errors.Is(cause, context.DeadlineExceeded) {
			cause = fmt.Errorf("%w: %v", context.DeadlineExceeded, err)
		}
		return &transport.TransportError{
			Code:              transport.ErrTimeout,
			Attempt:           meta,
			DeliveryUncertain: true,
			Retryable:         true,
			Message:           "deadline exceeded while reading peer response",
			Cause:             cause,
		}
	}
	if errors.Is(err, context.Canceled) || errors.Is(parentCtx.Err(), context.Canceled) {
		cause := err
		if !errors.Is(cause, context.Canceled) {
			cause = fmt.Errorf("%w: %v", context.Canceled, err)
		}
		return &transport.TransportError{
			Code:              transport.ErrCanceled,
			Attempt:           meta,
			DeliveryUncertain: true,
			Message:           "canceled while reading peer response",
			Cause:             cause,
		}
	}
	return &transport.TransportError{
		Code:              transport.ErrConnFailed,
		Attempt:           meta,
		DeliveryUncertain: true,
		Retryable:         true,
		Message:           "stream interrupted while reading peer response",
		Cause:             err,
	}
}

func (c *Client) Diagnostics() transport.DiagnosticsSnapshot {
	c.byMethodMu.Lock()
	bm := make(map[string]uint64, len(c.byMethod))
	for k, v := range c.byMethod {
		bm[k] = v
	}
	c.byMethodMu.Unlock()

	return transport.DiagnosticsSnapshot{
		ClusterID:          c.identity.ClusterID().String(),
		NodeID:             c.identity.LocalMember().NodeID,
		TokenPrefixHex:     c.alloc.TokenPrefixHex(),
		OutboundAttempts:   c.attempts.Load(),
		OutboundSuccess:    c.successes.Load(),
		OutboundErrors:     c.errs.Load(),
		OutboundUncertain:  c.uncertain.Load(),
		OutboundOverloaded: c.overloaded.Load(),
		InflightOutgoing:   c.inflight.Load(),
		PeakInflightOut:    c.peakIn.Load(),
		ByMethod:           bm,
	}
}
