package transportfix

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/transport/wire"
)

// ProxyFaultAction defines bounded directional fault behaviors for real HTTP loopback testing.
type ProxyFaultAction string

const (
	ProxyPass             ProxyFaultAction = "pass"
	ProxySuppressResponse ProxyFaultAction = "suppress_response" // Forward request to upstream, then drop reply/close conn.
	ProxyHoldResponse     ProxyFaultAction = "hold_response"     // Forward request to upstream, signal Reached, hold reply until Release().
	ProxyCorruptResponse  ProxyFaultAction = "corrupt_response"  // Forward request to upstream, then return raw frame override.
)

// ProxyRule targets a finite number of matching requests passing through FaultProxy.
type ProxyRule struct {
	Action        ProxyFaultAction
	RemainingUses int
	CorruptBytes  []byte
	Reached       chan struct{}
	Release       chan struct{}
}

// FaultProxy is a strictly loopback-only bounded HTTP relay for deterministic real-process fault tests.
type FaultProxy struct {
	targetAddr string
	maxBody    int64
	ln         net.Listener
	srv        *http.Server
	client     *http.Client

	mu        sync.Mutex
	rules     []*ProxyRule
	forwarded atomic.Uint64
	dropped   atomic.Uint64
}

// StartFaultProxy binds 127.0.0.1:0 and forwards solely to a validated loopback targetAddr.
func StartFaultProxy(targetAddr string, maxBodyBytes int) (*FaultProxy, error) {
	if err := config.ValidateLoopbackEndpoint("proxy_target", targetAddr); err != nil {
		return nil, err
	}
	if maxBodyBytes <= 0 || maxBodyBytes > 16*1024*1024 {
		maxBodyBytes = wire.DefaultMaxSnapshotFrameBytes
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	tr := &http.Transport{
		Proxy:              nil,
		DisableCompression: true,
		DialContext:        (&net.Dialer{Timeout: 2 * time.Second}).DialContext,
		MaxConnsPerHost:    16,
	}
	fp := &FaultProxy{
		targetAddr: targetAddr,
		maxBody:    int64(maxBodyBytes),
		ln:         ln,
		client: &http.Client{
			Transport:     tr,
			Timeout:       10 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return errors.New("redirects disabled") },
		},
	}
	fp.srv = &http.Server{
		Handler:           fp,
		ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      10 * time.Second,
		IdleTimeout:       30 * time.Second,
		MaxHeaderBytes:    32 * 1024,
	}
	go func() {
		_ = fp.srv.Serve(ln)
	}()
	return fp, nil
}

func (p *FaultProxy) Addr() string {
	return p.ln.Addr().String()
}

func (p *FaultProxy) ForwardedCount() uint64 { return p.forwarded.Load() }
func (p *FaultProxy) DroppedCount() uint64   { return p.dropped.Load() }

// AddRule appends a finite-use fault rule to the proxy (max 64 rules).
func (p *FaultProxy) AddRule(rule *ProxyRule) error {
	if rule == nil || rule.RemainingUses <= 0 {
		return errors.New("proxy rule must have positive RemainingUses")
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.rules) >= 64 {
		return errors.New("proxy rule cap reached")
	}
	p.rules = append(p.rules, rule)
	return nil
}

func (p *FaultProxy) popRule() *ProxyRule {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, r := range p.rules {
		if r.RemainingUses > 0 {
			r.RemainingUses--
			return r
		}
	}
	return nil
}

func (p *FaultProxy) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := p.srv.Shutdown(ctx)
	if err != nil {
		_ = p.srv.Close()
	}
	if tr, ok := p.client.Transport.(*http.Transport); ok {
		tr.CloseIdleConnections()
	}
	return err
}

func (p *FaultProxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost || (r.URL.Path != wire.RoutePeerRPC && r.URL.Path != wire.RouteSnapshotChunk) {
		http.Error(w, "invalid proxy route", http.StatusBadRequest)
		return
	}
	reqBody, err := io.ReadAll(io.LimitReader(r.Body, p.maxBody+1))
	if err != nil || int64(len(reqBody)) > p.maxBody {
		http.Error(w, "oversized or unreadable proxy body", http.StatusRequestEntityTooLarge)
		return
	}

	rule := p.popRule()

	// Forward request to the real upstream loopback target FIRST, so receiver genuinely processes it.
	upURL := "http://" + p.targetAddr + r.URL.Path
	upReq, err := http.NewRequestWithContext(r.Context(), http.MethodPost, upURL, bytes.NewReader(reqBody))
	if err != nil {
		http.Error(w, "upstream request error", http.StatusBadGateway)
		return
	}
	if ct := r.Header.Get("Content-Type"); ct != "" {
		upReq.Header.Set("Content-Type", ct)
	}
	upReq.ContentLength = int64(len(reqBody))

	upResp, upErr := p.client.Do(upReq)
	p.forwarded.Add(1)
	if upErr != nil {
		http.Error(w, "upstream failure", http.StatusBadGateway)
		return
	}
	respBytes, rErr := io.ReadAll(io.LimitReader(upResp.Body, p.maxBody+1))
	_ = upResp.Body.Close()
	if rErr != nil || int64(len(respBytes)) > p.maxBody {
		http.Error(w, "upstream read error or oversized response", http.StatusBadGateway)
		return
	}

	if rule != nil {
		if rule.Reached != nil {
			select {
			case rule.Reached <- struct{}{}:
			default:
			}
		}
		switch rule.Action {
		case ProxySuppressResponse:
			p.dropped.Add(1)
			if hj, ok := w.(http.Hijacker); ok {
				if conn, _, hErr := hj.Hijack(); hErr == nil {
					_ = conn.Close()
					return
				}
			}
			// Fallback if hijacking unavailable: stall until caller disconnects.
			<-r.Context().Done()
			return

		case ProxyHoldResponse:
			if rule.Release != nil {
				select {
				case <-rule.Release:
				case <-r.Context().Done():
					p.dropped.Add(1)
					return
				}
			}

		case ProxyCorruptResponse:
			p.dropped.Add(1)
			w.Header().Set("Content-Type", wire.MediaTypePeerV1)
			w.Header().Set("Content-Length", fmt.Sprintf("%d", len(rule.CorruptBytes)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(rule.CorruptBytes)
			return
		}
	}

	if ct := upResp.Header.Get("Content-Type"); ct != "" {
		w.Header().Set("Content-Type", ct)
	}
	w.Header().Set("Content-Length", fmt.Sprintf("%d", len(respBytes)))
	w.WriteHeader(upResp.StatusCode)
	_, _ = w.Write(respBytes)
}
