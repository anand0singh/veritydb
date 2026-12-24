package raftfix

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// LinkRelay is a directional loopback HTTP proxy for (src -> dst) peer traffic,
// allowing asymmetric link partitioning, post-sync reply suppression, and deterministic gating
// without restarting real verityd or fixture processes.
type LinkRelay struct {
	src        string
	dst        string
	targetAddr string
	maxBody    int
	ln         net.Listener
	srv        *http.Server
	client     *http.Client

	mu               sync.Mutex
	blocked          bool
	blockOrdinaryRPC bool
	suppressNextResp int
	holdNextReq      *HoldGate
	forwarded        atomic.Uint64
	dropped          atomic.Uint64
	suppressed       atomic.Uint64
}

// HoldGate synchronizes a single proxied request or response at upstream boundary.
type HoldGate struct {
	Reached chan struct{}
	Release chan struct{}
	once    sync.Once
}

func NewHoldGate() *HoldGate {
	return &HoldGate{
		Reached: make(chan struct{}),
		Release: make(chan struct{}),
	}
}

func (g *HoldGate) Signal() {
	g.once.Do(func() { close(g.Reached) })
}

// StartLinkRelay starts an HTTP relay listening on 127.0.0.1:0 forwarding to targetAddr.
func StartLinkRelay(src, dst, targetAddr string, maxBody int) (*LinkRelay, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	lr := &LinkRelay{
		src:        src,
		dst:        dst,
		targetAddr: targetAddr,
		maxBody:    maxBody,
		ln:         ln,
		client: &http.Client{
			Timeout: 5 * time.Second,
			Transport: &http.Transport{
				DisableKeepAlives: true,
			},
		},
	}
	lr.srv = &http.Server{
		Handler:           lr,
		ReadHeaderTimeout: 2 * time.Second,
	}
	go func() { _ = lr.srv.Serve(ln) }()
	return lr, nil
}

func (lr *LinkRelay) Addr() string       { return lr.ln.Addr().String() }
func (lr *LinkRelay) Forwarded() uint64  { return lr.forwarded.Load() }
func (lr *LinkRelay) Dropped() uint64    { return lr.dropped.Load() }
func (lr *LinkRelay) Suppressed() uint64 { return lr.suppressed.Load() }

func (lr *LinkRelay) SetBlocked(blocked bool) {
	lr.mu.Lock()
	lr.blocked = blocked
	lr.mu.Unlock()
}

// SetBlockOrdinaryRPC blocks /peer/v1/rpc frames (e.g. AppendEntries) while permitting
// /peer/v1/snapshot-chunk frames so snapshot-install tests stay deterministic.
func (lr *LinkRelay) SetBlockOrdinaryRPC(block bool) {
	lr.mu.Lock()
	lr.blockOrdinaryRPC = block
	lr.mu.Unlock()
}

func (lr *LinkRelay) SuppressNextResponses(n int) {
	lr.mu.Lock()
	lr.suppressNextResp = n
	lr.mu.Unlock()
}

func (lr *LinkRelay) HoldNextResponse() *HoldGate {
	g := NewHoldGate()
	lr.mu.Lock()
	lr.holdNextReq = g
	lr.mu.Unlock()
	return g
}

func (lr *LinkRelay) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	lr.mu.Lock()
	blocked := lr.blocked || (lr.blockOrdinaryRPC && r.URL.Path == "/peer/v1/rpc")
	suppress := false
	if !blocked && lr.suppressNextResp > 0 {
		lr.suppressNextResp--
		suppress = true
	}
	hold := lr.holdNextReq
	if hold != nil && !blocked {
		lr.holdNextReq = nil
	}
	lr.mu.Unlock()

	if blocked {
		lr.dropped.Add(1)
		if hj, ok := w.(http.Hijacker); ok {
			if c, _, err := hj.Hijack(); err == nil {
				_ = c.Close()
				return
			}
		}
		http.Error(w, "simulated partition drop", http.StatusServiceUnavailable)
		return
	}

	reqBody, err := io.ReadAll(io.LimitReader(r.Body, int64(lr.maxBody)+1))
	if err != nil {
		http.Error(w, "bad body", http.StatusBadRequest)
		return
	}
	_ = r.Body.Close()

	upReq, err := http.NewRequestWithContext(r.Context(), r.Method, "http://"+lr.targetAddr+r.URL.RequestURI(), bytes.NewReader(reqBody))
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	for k, vals := range r.Header {
		for _, v := range vals {
			upReq.Header.Add(k, v)
		}
	}

	resp, err := lr.client.Do(upReq)
	if err != nil {
		lr.dropped.Add(1)
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	defer func() { _ = resp.Body.Close() }()
	respBody, err := io.ReadAll(io.LimitReader(resp.Body, int64(lr.maxBody)+1))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}

	if hold != nil {
		hold.Signal()
		select {
		case <-hold.Release:
		case <-r.Context().Done():
			return
		}
	}

	if suppress {
		// Upstream received and synced the RPC cleanly, then reply is aborted before caller observes it!
		lr.suppressed.Add(1)
		if hj, ok := w.(http.Hijacker); ok {
			if c, _, herr := hj.Hijack(); herr == nil {
				_ = c.Close()
				return
			}
		}
		return
	}

	for k, vals := range resp.Header {
		for _, v := range vals {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)
	_, _ = w.Write(respBody)
	lr.forwarded.Add(1)
}

func (lr *LinkRelay) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	lr.client.CloseIdleConnections()
	err := lr.srv.Shutdown(ctx)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}
