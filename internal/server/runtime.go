package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/transport"
	"veritydb/internal/transport/httppeer"
	"veritydb/internal/transport/wire"
	"veritydb/pkg/protocol"
)

// RuntimeOptions configures optional handler/dialer hooks or pre-bound test listeners.
// Production verityd leaves PeerHandler, PeerListener, ClientListener, and DialContext nil.
type RuntimeOptions struct {
	PeerHandler          transport.PeerHandler
	PeerListener         net.Listener
	ClientListener       net.Listener
	DialContext          func(ctx context.Context, network, addr string) (net.Conn, error)
	Logger               *slog.Logger
	StatusHook           func(ClientStatus) ClientStatus
	ModeLabel            string
	ClientMaxInFlight    int
	ClientMaxConnections int
	ClientWriteTimeout   time.Duration
	TxnHandler           http.HandlerFunc
	ReadHandler          http.HandlerFunc
	ReadV2Handler        http.HandlerFunc
	ClientMaxReadConc    int
	ClientMaxReadBudget  int64
}

type connLimitListener struct {
	net.Listener
	max    int64
	active atomic.Int64
}

func newConnLimitListener(inner net.Listener, max int) *connLimitListener {
	return &connLimitListener{Listener: inner, max: int64(max)}
}

func (l *connLimitListener) Accept() (net.Conn, error) {
	for {
		c, err := l.Listener.Accept()
		if err != nil {
			return nil, err
		}
		if l.tryAcquireConn() {
			return &trackedClientConn{Conn: c, parent: l}, nil
		}
		_ = c.Close()
	}
}

func (l *connLimitListener) tryAcquireConn() bool {
	for {
		cur := l.active.Load()
		if cur >= l.max {
			return false
		}
		if l.active.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

type trackedClientConn struct {
	net.Conn
	parent *connLimitListener
	once   sync.Once
}

func (c *trackedClientConn) Close() error {
	err := c.Conn.Close()
	c.once.Do(func() { c.parent.active.Add(-1) })
	return err
}

// TransportRuntime supervises the bounded dual-listener Phase 05 node lifecycle:
// peer HTTP/1.1 adapter + isolated public client API server.
type TransportRuntime struct {
	identity       *transport.ClusterIdentity
	alloc          *transport.AttemptAllocator
	peerClient     *httppeer.Client
	peerServer     *httppeer.Server
	clientHdlr     *ClientHandler
	clientSrv      *http.Server
	logger         *slog.Logger
	statusHook     func(ClientStatus) ClientStatus
	clientMaxConns int
	modeLabel      string

	mu             sync.Mutex
	clientLn       net.Listener
	started        bool
	live           atomic.Bool
	transportReady atomic.Bool
	stopping       atomic.Bool
	fatalErr       error

	serveErrCh chan error
	wg         sync.WaitGroup
	closeOnce  sync.Once
	closedCh   chan struct{}
	closeErr   error
}

// NewTransportRuntime validates identity and constructs owned client & server components without binding sockets.
func NewTransportRuntime(cfg config.ClusterConfig, localNodeID string, opts RuntimeOptions) (*TransportRuntime, error) {
	id, err := transport.NewClusterIdentity(cfg, localNodeID)
	if err != nil {
		return nil, err
	}
	alloc, err := transport.NewAttemptAllocator()
	if err != nil {
		return nil, err
	}
	peerClient, err := httppeer.NewClient(id, alloc, httppeer.ClientOptions{
		DialContext: opts.DialContext,
		Logger:      opts.Logger,
	})
	if err != nil {
		return nil, err
	}
	peerHandler := opts.PeerHandler
	if peerHandler == nil {
		peerHandler = httppeer.NormalPeerHandler{}
	}
	peerServer, err := httppeer.NewServer(id, peerHandler, httppeer.ServerOptions{
		Logger: opts.Logger,
	})
	if err != nil {
		_ = peerClient.Close()
		return nil, err
	}

	trCfg := id.TransportConfig()
	clientMaxConns := trCfg.MaxClientConnections
	if opts.ClientMaxConnections > 0 {
		clientMaxConns = opts.ClientMaxConnections
	}
	modeLabel := opts.ModeLabel
	if modeLabel == "" {
		modeLabel = "transport-only"
	}

	rt := &TransportRuntime{
		identity:       id,
		alloc:          alloc,
		peerClient:     peerClient,
		peerServer:     peerServer,
		logger:         opts.Logger,
		statusHook:     opts.StatusHook,
		clientMaxConns: clientMaxConns,
		modeLabel:      modeLabel,
		serveErrCh:     make(chan error, 4),
		closedCh:       make(chan struct{}),
	}

	rt.clientHdlr = NewClientHandlerWithOptions(id, alloc, rt.statusSnapshot, ClientHandlerOptions{
		MaxInFlight:        opts.ClientMaxInFlight,
		MaxReadConcurrency: opts.ClientMaxReadConc,
		MaxReadBudgetBytes: opts.ClientMaxReadBudget,
		TxnHandler:         opts.TxnHandler,
		ReadHandler:        opts.ReadHandler,
		ReadV2Handler:      opts.ReadV2Handler,
	})
	clientWriteTimeout := trCfg.AttemptTimeout() + 2*time.Second
	if opts.ClientWriteTimeout > 0 {
		clientWriteTimeout = opts.ClientWriteTimeout
	}
	rt.clientSrv = &http.Server{
		Addr:              id.LocalMember().ClientAddr,
		Handler:           rt.clientHdlr,
		ReadHeaderTimeout: trCfg.HeaderReadTimeout(),
		ReadTimeout:       trCfg.AttemptTimeout() + 2*time.Second,
		WriteTimeout:      clientWriteTimeout,
		IdleTimeout:       trCfg.IdleConnTimeout(),
		MaxHeaderBytes:    trCfg.MaxHTTPHeaderBytes,
	}

	if opts.PeerListener != nil {
		peerServer.BindListener(opts.PeerListener)
	}
	if opts.ClientListener != nil {
		rt.clientLn = newConnLimitListener(opts.ClientListener, clientMaxConns)
	}
	return rt, nil
}

// Start binds both peer and client listeners (rolling back cleanly if the second fails),
// starts Serve loops, verifies startup health, and marks transport readiness true.
func (r *TransportRuntime) Start() error {
	r.mu.Lock()
	if r.started {
		r.mu.Unlock()
		return model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "runtime", "TransportRuntime already started")
	}
	if r.stopping.Load() {
		r.mu.Unlock()
		return model.NewError(model.ErrInvalidCommand, model.CategoryInternal, "runtime", "TransportRuntime already closed")
	}

	if _, err := r.peerServer.Bind(); err != nil {
		r.stopping.Store(true)
		r.started = true
		r.mu.Unlock()
		_ = r.peerClient.Close()
		return model.WrapError(model.ErrIO, model.CategoryAvailability, "peer_addr",
			"failed binding peer listener", err)
	}

	if r.clientLn == nil {
		rawClientLn, err := net.Listen("tcp", r.identity.LocalMember().ClientAddr)
		if err != nil {
			// Roll back peer listener and allocated client pools, marking runtime closed!
			r.stopping.Store(true)
			r.started = true
			_ = r.peerServer.ForceClose()
			_ = r.peerClient.Close()
			r.mu.Unlock()
			return model.WrapError(model.ErrIO, model.CategoryAvailability, "client_addr",
				"failed binding client listener (rolled back peer listener)", err)
		}
		r.clientLn = newConnLimitListener(rawClientLn, r.clientMaxConns)
	}

	r.started = true
	clientLn := r.clientLn
	r.mu.Unlock()

	peerStarted := make(chan struct{})
	clientStarted := make(chan struct{})

	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		close(peerStarted)
		if err := r.peerServer.Serve(); err != nil && !r.stopping.Load() {
			r.onUnexpectedExit("peer_listener", err)
		}
	}()

	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		close(clientStarted)
		err := r.clientSrv.Serve(clientLn)
		if err != nil && !errors.Is(err, http.ErrServerClosed) && !r.stopping.Load() {
			r.onUnexpectedExit("client_listener", err)
		}
	}()

	<-peerStarted
	<-clientStarted

	// Confirm neither Serve goroutine exited immediately during startup before marking ready under mutex.
	select {
	case err := <-r.serveErrCh:
		_ = r.Close()
		return err
	default:
	}

	r.mu.Lock()
	if r.stopping.Load() || r.fatalErr != nil {
		err := r.fatalErr
		r.mu.Unlock()
		_ = r.Close()
		if err != nil {
			return err
		}
		return model.NewError(model.ErrInvalidCommand, model.CategoryInternal, "runtime", "TransportRuntime stopped during startup")
	}
	r.live.Store(true)
	r.transportReady.Store(true)
	r.mu.Unlock()
	if r.logger != nil {
		r.logger.Info("verityd transport runtime ready",
			"cluster_id", r.identity.ClusterID().String(),
			"node_id", r.identity.LocalMember().NodeID,
			"peer_addr", r.identity.LocalMember().PeerAddr,
			"client_addr", r.identity.LocalMember().ClientAddr,
			"token_prefix", r.alloc.TokenPrefixHex(),
			"mode", r.modeLabel,
		)
	}
	return nil
}

func (r *TransportRuntime) onUnexpectedExit(component string, err error) {
	wrapped := model.WrapError(model.ErrIO, model.CategoryAvailability, component, "listener exited unexpectedly", err)
	r.mu.Lock()
	r.transportReady.Store(false)
	r.live.Store(false)
	if r.fatalErr == nil {
		r.fatalErr = wrapped
	}
	r.mu.Unlock()
	select {
	case r.serveErrCh <- wrapped:
	default:
	}
	go func() { _ = r.Close() }()
}

// FatalErr returns the cause if a listener failed unexpectedly.
func (r *TransportRuntime) FatalErr() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.fatalErr
}

// Shutdown performs bounded graceful drain of client & peer listeners and active calls,
// falling back to ForceClose if active sockets do not drain inside the deadline.
func (r *TransportRuntime) Shutdown(ctx context.Context) error {
	r.closeOnce.Do(func() {
		r.mu.Lock()
		r.stopping.Store(true)
		r.transportReady.Store(false)
		r.live.Store(false)
		r.mu.Unlock()

		if ctx == nil {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(context.Background(), r.identity.TransportConfig().ShutdownTimeout())
			defer cancel()
		}

		var errs []error
		if err := r.peerClient.Close(); err != nil {
			errs = append(errs, err)
		}

		var wgShutdown sync.WaitGroup
		var muErr sync.Mutex
		addErr := func(err error) {
			if err == nil {
				return
			}
			muErr.Lock()
			errs = append(errs, err)
			muErr.Unlock()
		}

		wgShutdown.Add(2)
		go func() {
			defer wgShutdown.Done()
			addErr(r.peerServer.Shutdown(ctx))
		}()
		go func() {
			defer wgShutdown.Done()
			if err := r.clientSrv.Shutdown(ctx); err != nil {
				addErr(err)
				if cerr := r.clientSrv.Close(); cerr != nil {
					addErr(cerr)
				}
			}
		}()
		wgShutdown.Wait()

		r.wg.Wait()
		r.closeErr = errors.Join(errs...)
		close(r.closedCh)
	})
	<-r.closedCh
	return r.closeErr
}

// Close closes the runtime with the configured shutdown_timeout_ms budget.
func (r *TransportRuntime) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), r.identity.TransportConfig().ShutdownTimeout())
	defer cancel()
	return r.Shutdown(ctx)
}

func (r *TransportRuntime) PeerClient() *httppeer.Client         { return r.peerClient }
func (r *TransportRuntime) Identity() *transport.ClusterIdentity { return r.identity }
func (r *TransportRuntime) Token() [16]byte                      { return r.alloc.Token() }
func (r *TransportRuntime) ClientAddr() string {
	r.mu.Lock()
	ln := r.clientLn
	r.mu.Unlock()
	if ln == nil {
		return r.identity.LocalMember().ClientAddr
	}
	return ln.Addr().String()
}
func (r *TransportRuntime) PeerAddr() string {
	return r.peerServer.Addr()
}

// StatusSnapshot returns the current truthful ClientStatus (exposed in /v1/status and diagnostics).
func (r *TransportRuntime) StatusSnapshot() ClientStatus {
	return r.statusSnapshot()
}

func (r *TransportRuntime) statusSnapshot() ClientStatus {
	peers := make([]string, 0, len(r.identity.Peers()))
	for _, p := range r.identity.Peers() {
		peers = append(peers, p.NodeID)
	}
	tok := r.alloc.Token()
	tokSum := sha256.Sum256(tok[:])
	st := ClientStatus{
		ProtocolVersion:     protocol.PhaseIdentifier,
		WireVersion:         wire.Version,
		ClusterID:           r.identity.ClusterID().String(),
		NodeID:              r.identity.LocalMember().NodeID,
		InstanceTokenPrefix: r.alloc.TokenPrefixHex(),
		InstanceTokenDigest: hex.EncodeToString(tokSum[:8]),
		ConfigFingerprint:   r.identity.FingerprintHex(),
		Mode:                "transport-only",
		Live:                r.live.Load(),
		TransportReady:      r.transportReady.Load(),
		ClusterWriteReady:   false,
		StrongReadReady:     false,
		Peers:               peers,
		SupportedCapabilities: []string{
			"peer-transport-vdbrpc01-v1",
			"peer-probe",
			"health-live",
			"health-transport-ready",
			"status",
		},
		UnsupportedCapabilities: []string{
			"raft-consensus (Phase 06)",
			"replicated-state-machine (Phase 07)",
			"durable-session-dedup (Phase 08)",
			"linearizable-read-barriers (Phase 09)",
			"snapshot-installation-and-compaction (Phase 10-11)",
			"expanded-observability-and-fault-controls (Phase 13)",
			"stress-campaign-and-release-freeze (Phase 14-15)",
		},
		Diagnostics: r.peerServer.DiagnosticsSnapshot(r.peerClient.Diagnostics()),
	}
	if r.statusHook != nil {
		return r.statusHook(st)
	}
	return st
}
