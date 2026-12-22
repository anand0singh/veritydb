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
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"veritydb/internal/transport"
	"veritydb/internal/transport/wire"
)

// NormalPeerHandler implements production Phase 05 peer handling:
// Probe succeeds without touching storage; RequestVote, AppendEntries,
// and InstallSnapshot return correlated StatusUnsupportedCapability.
type NormalPeerHandler struct{}

func (NormalPeerHandler) HandlePeerRequest(ctx context.Context, req transport.InboundRequest) (transport.OutboundReply, error) {
	if ctx.Err() != nil {
		return transport.OutboundReply{Status: wire.StatusReceiverDeadline}, nil
	}
	if req.Method == wire.MethodProbe && req.Payload.ProbeReq != nil {
		return transport.OutboundReply{
			Status:  wire.StatusOK,
			Payload: wire.Payload{ProbeResp: &wire.ProbeResponse{Challenge: bytes.Clone(req.Payload.ProbeReq.Challenge)}},
		}, nil
	}
	return transport.OutboundReply{Status: wire.StatusUnsupportedCapability}, nil
}

// ServerOptions configures optional instrumentation on peer Server.
type ServerOptions struct {
	Logger *slog.Logger
}

// Server owns a bounded HTTP/1.1 listener and strict peer RPC validation pipeline.
type Server struct {
	identity *transport.ClusterIdentity
	handler  transport.PeerHandler
	pool     *admissionPool
	logger   *slog.Logger

	httpSrv   *http.Server
	lnMu      sync.Mutex
	listener  *limitListener
	wgMu      sync.Mutex
	stopping  atomic.Bool
	baseCtx   context.Context
	cancelCtx context.CancelFunc
	wg        sync.WaitGroup
}

// NewServer constructs a peer HTTP/1.1 server without binding sockets yet.
func NewServer(identity *transport.ClusterIdentity, handler transport.PeerHandler, opts ServerOptions) (*Server, error) {
	if identity == nil || handler == nil {
		return nil, &transport.TransportError{
			Code:    transport.ErrInvalidArgument,
			Message: "ClusterIdentity and PeerHandler are required",
		}
	}
	trCfg := identity.TransportConfig()
	pool := newAdmissionPool(
		trCfg.MaxAdmittedPeerRequests,
		trCfg.ControlReserveSlots,
		trCfg.MaxSnapshotAdmittedSlots,
		trCfg.MaxPeerAdmittedBytes,
	)
	baseCtx, cancelCtx := context.WithCancel(context.Background())

	s := &Server{
		identity:  identity,
		handler:   handler,
		pool:      pool,
		logger:    opts.Logger,
		baseCtx:   baseCtx,
		cancelCtx: cancelCtx,
	}

	srvTimeout := trCfg.SnapshotAttemptBudget() + 500*time.Millisecond
	s.httpSrv = &http.Server{
		Addr:              identity.LocalMember().PeerAddr,
		Handler:           s,
		ReadHeaderTimeout: trCfg.HeaderReadTimeout(),
		ReadTimeout:       srvTimeout,
		WriteTimeout:      srvTimeout,
		IdleTimeout:       trCfg.IdleConnTimeout(),
		MaxHeaderBytes:    trCfg.MaxHTTPHeaderBytes,
		BaseContext: func(net.Listener) context.Context {
			return s.baseCtx
		},
	}
	return s, nil
}

// Bind validates and binds the configured PeerAddr without modifying configuration on conflict.
func (s *Server) Bind() (net.Addr, error) {
	s.lnMu.Lock()
	defer s.lnMu.Unlock()
	if s.listener != nil {
		return s.listener.Addr(), nil
	}
	rawLn, err := net.Listen("tcp", s.identity.LocalMember().PeerAddr)
	if err != nil {
		return nil, err
	}
	ll := newLimitListener(rawLn, s.identity.TransportConfig().MaxPeerConnections)
	s.listener = ll
	return ll.Addr(), nil
}

// BindListener wraps an existing test/inherited listener (never mutating static production endpoint unless supplied by harness).
func (s *Server) BindListener(rawLn net.Listener) net.Addr {
	s.lnMu.Lock()
	defer s.lnMu.Unlock()
	ll := newLimitListener(rawLn, s.identity.TransportConfig().MaxPeerConnections)
	s.listener = ll
	return ll.Addr()
}

// Addr returns the bound listener address, or configured PeerAddr if unbound.
func (s *Server) Addr() string {
	s.lnMu.Lock()
	ll := s.listener
	s.lnMu.Unlock()
	if ll != nil {
		return ll.Addr().String()
	}
	return s.identity.LocalMember().PeerAddr
}

// Serve runs the blocking HTTP accept loop on the bound listener.
func (s *Server) Serve() error {
	s.lnMu.Lock()
	ll := s.listener
	s.lnMu.Unlock()
	if ll == nil {
		return errors.New("peer server listener not bound")
	}
	err := s.httpSrv.Serve(ll)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (s *Server) closeBoundListener() error {
	s.lnMu.Lock()
	ll := s.listener
	s.listener = nil
	s.lnMu.Unlock()
	if ll != nil {
		return ll.Close()
	}
	return nil
}

// Shutdown stops accepting new peer requests, cancels active cooperative handlers via BaseContext,
// waits up to ctx, and falls back to Close() if active HTTP streams do not quiesce.
func (s *Server) Shutdown(ctx context.Context) error {
	s.wgMu.Lock()
	s.stopping.Store(true)
	s.wgMu.Unlock()
	s.cancelCtx()

	var errs []error
	if err := s.httpSrv.Shutdown(ctx); err != nil {
		errs = append(errs, err)
		if cerr := s.httpSrv.Close(); cerr != nil {
			errs = append(errs, cerr)
		}
	}
	if lerr := s.closeBoundListener(); lerr != nil && !errors.Is(lerr, net.ErrClosed) {
		errs = append(errs, lerr)
	}
	s.wg.Wait()
	return errors.Join(errs...)
}

// ForceClose immediately closes listener and sockets (including listeners bound before Serve).
func (s *Server) ForceClose() error {
	s.wgMu.Lock()
	s.stopping.Store(true)
	s.wgMu.Unlock()
	s.cancelCtx()
	errSrv := s.httpSrv.Close()
	errLn := s.closeBoundListener()
	if errors.Is(errLn, net.ErrClosed) {
		errLn = nil
	}
	s.wg.Wait()
	return errors.Join(errSrv, errLn)
}

func (s *Server) DiagnosticsSnapshot(clientDiag transport.DiagnosticsSnapshot) transport.DiagnosticsSnapshot {
	infIn, peakIn, admB, peakB := s.pool.inflightAndBytes()
	var activeConns, peakConns int64
	var rejConns uint64
	s.lnMu.Lock()
	if s.listener != nil {
		activeConns = s.listener.active.Load()
		peakConns = s.listener.peak.Load()
		rejConns = s.listener.rejected.Load()
	}
	s.lnMu.Unlock()

	clientDiag.InboundAdmitted = s.pool.admittedTotal.Load()
	clientDiag.InboundRejected = s.pool.rejectedTotal.Load()
	clientDiag.InboundOverloaded = s.pool.overloadedTotal.Load()
	clientDiag.InboundMismatches = s.pool.mismatchTotal.Load()
	clientDiag.InflightIncoming = infIn
	clientDiag.PeakInflightIn = peakIn
	clientDiag.AdmittedBytes = admB
	clientDiag.PeakAdmittedBytes = peakB
	clientDiag.ActiveConnections = activeConns
	clientDiag.PeakConnections = peakConns
	clientDiag.RejectedConns = rejConns

	if clientDiag.ByMethod == nil {
		clientDiag.ByMethod = s.pool.copyByMethod()
	} else {
		for k, v := range s.pool.copyByMethod() {
			clientDiag.ByMethod["in:"+k] = v
		}
	}
	return clientDiag
}

func writePlainRejection(w http.ResponseWriter, statusCode int, msg string, closeConn bool) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	if closeConn {
		w.Header().Set("Connection", "close")
	}
	w.WriteHeader(statusCode)
	_, _ = io.WriteString(w, msg)
}

func isStrictCanonicalURI(r *http.Request) bool {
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
	if r.URL.EscapedPath() != r.URL.Path {
		return false
	}
	return true
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if s.stopping.Load() {
		writePlainRejection(w, http.StatusServiceUnavailable, "peer transport shutting down", true)
		return
	}
	if !isStrictCanonicalURI(r) {
		s.pool.rejectedTotal.Add(1)
		writePlainRejection(w, http.StatusBadRequest, "invalid peer request URI", true)
		return
	}

	var isSnapshot bool
	var bounds wire.DecodeBounds
	switch r.URL.Path {
	case wire.RoutePeerRPC:
		bounds = s.identity.OrdinaryBounds()
	case wire.RouteSnapshotChunk:
		bounds = s.identity.SnapshotBounds()
		isSnapshot = true
	default:
		s.pool.rejectedTotal.Add(1)
		writePlainRejection(w, http.StatusNotFound, "unknown peer route", true)
		return
	}

	if r.Method != http.MethodPost {
		s.pool.rejectedTotal.Add(1)
		writePlainRejection(w, http.StatusMethodNotAllowed, "method not allowed", true)
		return
	}
	ctVals := r.Header.Values("Content-Type")
	if len(ctVals) != 1 || ctVals[0] != wire.MediaTypePeerV1 {
		s.pool.rejectedTotal.Add(1)
		writePlainRejection(w, http.StatusUnsupportedMediaType, "unsupported peer content type", true)
		return
	}
	if ceVals := r.Header.Values("Content-Encoding"); len(ceVals) > 0 && !(len(ceVals) == 1 && strings.ToLower(ceVals[0]) == "identity") {
		s.pool.rejectedTotal.Add(1)
		writePlainRejection(w, http.StatusUnsupportedMediaType, "compressed peer content encoding prohibited", true)
		return
	}
	if r.ContentLength == 0 {
		s.pool.rejectedTotal.Add(1)
		writePlainRejection(w, http.StatusBadRequest, "empty peer request body prohibited", true)
		return
	}
	if r.ContentLength > int64(bounds.MaxFrameBytes) {
		s.pool.rejectedTotal.Add(1)
		writePlainRejection(w, http.StatusRequestEntityTooLarge, "peer frame exceeds route limit", true)
		return
	}

	var slot slotKind
	var reserved int64
	var ok bool
	if isSnapshot {
		slot, reserved, ok = s.pool.tryAcquireSnapshot(r.ContentLength, bounds.MaxFrameBytes)
	} else {
		slot, reserved, ok = s.pool.tryAcquireOrdinary(r.ContentLength, bounds.MaxFrameBytes)
	}
	if !ok {
		writePlainRejection(w, http.StatusTooManyRequests, "peer transport overloaded", true)
		return
	}
	defer s.pool.release(slot, reserved)

	trCfg := s.identity.TransportConfig()
	budget := trCfg.HandlerBudget()
	if isSnapshot {
		budget = trCfg.SnapshotAttemptBudget()
	}
	rc := http.NewResponseController(w)
	deadline := time.Now().Add(budget)
	_ = rc.SetReadDeadline(deadline)
	_ = rc.SetWriteDeadline(deadline)

	rawBody, err := io.ReadAll(io.LimitReader(r.Body, int64(bounds.MaxFrameBytes)+1))
	if err != nil {
		s.pool.rejectedTotal.Add(1)
		writePlainRejection(w, http.StatusBadRequest, "failed reading peer frame body", true)
		return
	}
	if len(rawBody) > bounds.MaxFrameBytes {
		s.pool.rejectedTotal.Add(1)
		writePlainRejection(w, http.StatusRequestEntityTooLarge, "peer frame body exceeds route limit", true)
		return
	}
	if r.ContentLength > 0 && int64(len(rawBody)) != r.ContentLength {
		s.pool.rejectedTotal.Add(1)
		writePlainRejection(w, http.StatusBadRequest, "truncated peer request body", true)
		return
	}

	frame, err := wire.DecodeFrame(rawBody, bounds)
	if err != nil || frame.Header.Direction != wire.DirectionRequest {
		s.pool.rejectedTotal.Add(1)
		writePlainRejection(w, http.StatusBadRequest, "malformed VDBRPC01 request frame", false)
		return
	}
	srcNode, err := s.identity.ValidateInboundHeader(frame.Header)
	if err != nil {
		s.pool.mismatchTotal.Add(1)
		writePlainRejection(w, http.StatusForbidden, "cluster or peer identity rejected", false)
		return
	}

	// Verify small-control reserve wasn't bypassed by a non-control message <= 4KiB.
	if slot == slotControlReserve {
		isControl := frame.Header.Method == wire.MethodProbe ||
			frame.Header.Method == wire.MethodRequestVote ||
			(frame.Header.Method == wire.MethodAppendEntries && frame.Payload.AppendReq != nil && len(frame.Payload.AppendReq.Entries) == 0)
		if !isControl {
			s.pool.overloadedTotal.Add(1)
			s.writeCorrelatedStatus(w, frame.Header, srcNode, wire.StatusOverloaded, bounds)
			return
		}
	}

	if spec, ok := wire.LookupMethod(frame.Header.Method); ok {
		s.pool.countMethod(spec.Name)
	}

	// Execute handler outside admission locks (admission struct holds only counters),
	// synchronizing WaitGroup.Add(1) against stopping under wgMu to eliminate Add/Wait races.
	handlerCtx, cancelHandler := context.WithTimeout(r.Context(), budget)
	defer cancelHandler()

	s.wgMu.Lock()
	if s.stopping.Load() {
		s.wgMu.Unlock()
		s.writeCorrelatedStatus(w, frame.Header, srcNode, wire.StatusShuttingDown, bounds)
		return
	}
	s.wg.Add(1)
	s.wgMu.Unlock()
	reply, hErr := func() (transport.OutboundReply, error) {
		defer s.wg.Done()
		return s.handler.HandlePeerRequest(handlerCtx, transport.InboundRequest{
			SourceNodeID:  srcNode,
			ClusterID:     s.identity.ClusterID(),
			Method:        frame.Header.Method,
			InstanceToken: frame.Header.InstanceToken,
			AttemptSeq:    frame.Header.AttemptSeq,
			Payload:       frame.Payload.Clone(),
		})
	}()

	if hErr != nil {
		st := wire.StatusInternalFailure
		if errors.Is(handlerCtx.Err(), context.DeadlineExceeded) {
			st = wire.StatusReceiverDeadline
		} else if s.stopping.Load() {
			st = wire.StatusShuttingDown
		}
		s.writeCorrelatedStatus(w, frame.Header, srcNode, st, bounds)
		return
	}

	respFrame := wire.Frame{
		Header: wire.EnvelopeHeader{
			Version:       wire.Version,
			Direction:     wire.DirectionResponse,
			Method:        frame.Header.Method,
			Status:        reply.Status,
			InstanceToken: frame.Header.InstanceToken,
			AttemptSeq:    frame.Header.AttemptSeq,
			Cluster:       bytes.Clone(frame.Header.Cluster),
			Source:        []byte(s.identity.LocalMember().NodeID),
			Destination:   []byte(srcNode),
		},
		Payload: reply.Payload.Clone(),
	}
	encodedResp, encErr := wire.EncodeFrame(respFrame, bounds)
	if encErr != nil {
		// Handler produced an invalid response payload: never send malformed success.
		if s.logger != nil {
			s.logger.Error("peer handler returned invalid outbound reply", "method", frame.Header.Method.String(), "err", encErr)
		}
		s.writeCorrelatedStatus(w, frame.Header, srcNode, wire.StatusInternalFailure, bounds)
		return
	}
	writeBinaryResponse(w, encodedResp)
}

func (s *Server) writeCorrelatedStatus(w http.ResponseWriter, reqHdr wire.EnvelopeHeader, srcNode string, status wire.StatusCode, bounds wire.DecodeBounds) {
	respFrame := wire.Frame{
		Header: wire.EnvelopeHeader{
			Version:       wire.Version,
			Direction:     wire.DirectionResponse,
			Method:        reqHdr.Method,
			Status:        status,
			InstanceToken: reqHdr.InstanceToken,
			AttemptSeq:    reqHdr.AttemptSeq,
			Cluster:       bytes.Clone(reqHdr.Cluster),
			Source:        []byte(s.identity.LocalMember().NodeID),
			Destination:   []byte(srcNode),
		},
	}
	encoded, err := wire.EncodeFrame(respFrame, bounds)
	if err != nil {
		writePlainRejection(w, http.StatusInternalServerError, "internal transport encoding failure", true)
		return
	}
	writeBinaryResponse(w, encoded)
}

func writeBinaryResponse(w http.ResponseWriter, frameBytes []byte) {
	w.Header().Set("Content-Type", wire.MediaTypePeerV1)
	w.Header().Set("Content-Length", fmt.Sprintf("%d", len(frameBytes)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(frameBytes)
}
