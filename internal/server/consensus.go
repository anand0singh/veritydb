package server

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/fsutil"
	"veritydb/internal/model"
	"veritydb/internal/raft"
	"veritydb/internal/raftstore"
	"veritydb/internal/transport"
	"veritydb/internal/transport/wire"
	"veritydb/pkg/protocol"
)

// ConsensusOptions configures a consensus-only VerityDB runtime (Phase 06).
// Public /v1/transactions and /v1/read remain unsupported (501 ERR_NOT_IMPLEMENTED)
// and /health/ready remains 503 STATE_MACHINE_NOT_IMPLEMENTED until Phase 07/09.
type ConsensusOptions struct {
	DataDir            string
	FS                 fsutil.FS
	PeerListener       net.Listener
	ClientListener     net.Listener
	DialContext        func(ctx context.Context, network, addr string) (net.Conn, error)
	Logger             *slog.Logger
	Incarnation        uint64
	Consumer           raft.CommitConsumer
	ConsumerMode       string
	MaxEntriesPerBatch int
	MaxRetainedEntries int
	MaxRetainedBytes   int64
	ElectionMinMS      uint64
	ElectionMaxMS      uint64
	HeartbeatMS        uint64
	RetryMS            uint64
	EventSink          func(raft.DiagEvent)
}

type peerDelegate struct {
	target atomic.Pointer[raft.Node]
}

func (d *peerDelegate) HandlePeerRequest(ctx context.Context, req transport.InboundRequest) (transport.OutboundReply, error) {
	n := d.target.Load()
	if n == nil {
		return transport.OutboundReply{Status: wire.StatusShuttingDown}, nil
	}
	return n.HandlePeerRequest(ctx, req)
}

// ConsensusRuntime supervises the validated durable Raft store, dual HTTP listeners,
// and single-owner Raft Node runtime under "consensus-only" mode without any KV execution.
type ConsensusRuntime struct {
	cfg      config.ClusterConfig
	nodeID   string
	opts     ConsensusOptions
	delegate *peerDelegate
	store    *raftstore.Store
	recovery raftstore.RecoveryReport
	rt       *TransportRuntime
	node     *raft.Node
	cons     *raft.TranscriptConsumer

	mu          sync.Mutex
	started     bool
	rtClosed    bool
	nodeClosed  bool
	storeClosed bool
	closed      bool
}

// NewConsensusRuntime explicitly opens and validates the initialized consensus store
// under exclusive directory ownership before configuring HTTP listeners.
func NewConsensusRuntime(cfg config.ClusterConfig, localNodeID string, opts ConsensusOptions) (*ConsensusRuntime, error) {
	m, ok := cfg.MemberByNodeID(localNodeID)
	if !ok {
		return nil, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "node_id",
			"unknown local node_id %q", localNodeID)
	}
	dataDir := opts.DataDir
	if dataDir == "" {
		dataDir = m.DataDir
	}
	st, rep, err := raftstore.Open(dataDir, cfg, localNodeID, raftstore.Options{
		FS:                 opts.FS,
		MaxRetainedEntries: opts.MaxRetainedEntries,
		MaxRetainedBytes:   opts.MaxRetainedBytes,
	})
	if err != nil {
		return nil, err
	}

	inc := opts.Incarnation
	if inc == 0 {
		inc = uint64(time.Now().UnixNano())
		if inc == 0 {
			inc = 1
		}
	}
	opts.Incarnation = inc
	opts.DataDir = dataDir

	cr := &ConsensusRuntime{
		cfg:      cfg,
		nodeID:   localNodeID,
		opts:     opts,
		delegate: &peerDelegate{},
		store:    st,
		recovery: rep,
	}

	rtOpts := RuntimeOptions{
		PeerHandler:    cr.delegate,
		PeerListener:   opts.PeerListener,
		ClientListener: opts.ClientListener,
		DialContext:    opts.DialContext,
		Logger:         opts.Logger,
		StatusHook:     cr.enrichStatus,
	}
	rt, err := NewTransportRuntime(cfg, localNodeID, rtOpts)
	if err != nil {
		_ = st.Close()
		return nil, err
	}
	cr.rt = rt
	return cr, nil
}

// Start launches the single-owner Raft Node and binds the peer and client HTTP listeners.
// On any startup error, Start rolls back the Node, TransportRuntime, and exclusive Store lock cleanly.
func (c *ConsensusRuntime) Start() error {
	c.mu.Lock()
	if c.started {
		c.mu.Unlock()
		return model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "runtime", "ConsensusRuntime already started")
	}
	if c.closed {
		c.mu.Unlock()
		return model.NewError(model.ErrInvalidCommand, model.CategoryInternal, "runtime", "ConsensusRuntime already closed")
	}

	cons := c.opts.Consumer
	consMode := c.opts.ConsumerMode
	allowNoCons := false
	if cons == nil {
		// Standard verityd consensus-only runtime attaches an internal ordered Phase 06 diagnostic
		// transcript consumer until Phase 07 RSM replaces it with deterministic MVCC application.
		tc := raft.NewTranscriptConsumer()
		c.cons = tc
		cons = tc
		if consMode == "" {
			consMode = "consensus-only-transcript"
		}
	}

	node, err := raft.NewNode(raft.NodeConfig{
		Cluster:            c.cfg,
		LocalNodeID:        c.nodeID,
		Incarnation:        c.opts.Incarnation,
		Store:              c.store,
		Caller:             c.rt.PeerClient(),
		Consumer:           cons,
		ConsumerMode:       consMode,
		AllowNoConsumer:    allowNoCons,
		MaxEntriesPerBatch: c.opts.MaxEntriesPerBatch,
		ElectionMinMS:      c.opts.ElectionMinMS,
		ElectionMaxMS:      c.opts.ElectionMaxMS,
		HeartbeatMS:        c.opts.HeartbeatMS,
		RetryMS:            c.opts.RetryMS,
		EventSink:          c.opts.EventSink,
	})
	if err != nil {
		_ = c.rt.Close()
		_ = c.store.Close()
		c.closed = true
		c.mu.Unlock()
		return err
	}
	c.node = node
	c.delegate.target.Store(node)
	c.mu.Unlock()

	if err := c.rt.Start(); err != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = c.Shutdown(ctx)
		cancel()
		return err
	}

	c.mu.Lock()
	c.started = true
	c.mu.Unlock()
	return nil
}

func (c *ConsensusRuntime) enrichStatus(st ClientStatus) ClientStatus {
	st.Mode = "consensus-only"
	st.ClusterWriteReady = false
	st.StrongReadReady = false
	st.SupportedCapabilities = []string{
		"peer-transport-vdbrpc01-v1",
		"peer-probe",
		"raft-consensus",
		"consensus-durable-storage",
		"health-live",
		"health-transport-ready",
		"status",
	}
	st.UnsupportedCapabilities = []string{
		"transactions (Phase 07)",
		"replicated-state-machine (Phase 07)",
		"durable-session-dedup (Phase 08)",
		"strong-reads (Phase 09)",
		"install-snapshot (Phase 10)",
		"log-compaction (Phase 11)",
	}

	c.mu.Lock()
	node := c.node
	store := c.store
	c.mu.Unlock()
	if node == nil || store == nil {
		st.TransportReady = false
		return st
	}

	idDig, vDig, gen := node.StoreSummary()
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	engSt, err := node.Status(ctx)
	cancel()
	if err != nil {
		st.TransportReady = false
		return st
	}
	if !engSt.Healthy {
		st.TransportReady = false
	}

	peers := make([]ConsensusPeerStatus, 0, len(engSt.Peers))
	for _, p := range engSt.Peers {
		peers = append(peers, ConsensusPeerStatus{
			NodeID:          p.NodeID,
			NextIndex:       protocol.Uint64String(p.NextIndex),
			MatchIndex:      protocol.Uint64String(p.MatchIndex),
			Inflight:        p.Inflight,
			Contradicted:    p.Contradicted,
			ConsecutiveErrs: protocol.Uint64String(p.ConsecutiveErrs),
		})
	}
	st.Consensus = &ConsensusStatus{
		Incarnation:               protocol.Uint64String(engSt.Incarnation),
		Healthy:                   engSt.Healthy,
		UnhealthyReason:           engSt.UnhealthyReason,
		Role:                      string(engSt.Role),
		CurrentTerm:               protocol.Uint64String(engSt.CurrentTerm),
		VotedFor:                  engSt.VotedFor,
		LeaderHint:                engSt.LeaderHint,
		LeaderHintTerm:            protocol.Uint64String(engSt.LeaderHintTerm),
		SelectedGeneration:        protocol.Uint64String(gen),
		IdentityDigest:            hex.EncodeToString(idDig[:]),
		VoterSetDigest:            hex.EncodeToString(vDig[:]),
		BaseIndex:                 protocol.Uint64String(engSt.BaseIndex),
		BaseTerm:                  protocol.Uint64String(engSt.BaseTerm),
		LastLogIndex:              protocol.Uint64String(engSt.LastLogIndex),
		LastLogTerm:               protocol.Uint64String(engSt.LastLogTerm),
		CommitIndex:               protocol.Uint64String(engSt.CommitIndex),
		ConsumedIndex:             protocol.Uint64String(engSt.ConsumedIndex),
		CurrentTermEntryCommitted: engSt.CurrentTermEntryCommitted,
		ConsumerMode:              engSt.ConsumerMode,
		ConsumerFailed:            engSt.ConsumerFailed,
		LeaderGen:                 protocol.Uint64String(engSt.LeaderGen),
		ElectionGen:               protocol.Uint64String(engSt.ElectionGen),
		PendingWaiters:            engSt.PendingWaiters,
		Peers:                     peers,
	}
	return st
}

// Node returns the live Raft Node handle for internal fixture diagnostics (never mounted on verityd public routes).
func (c *ConsensusRuntime) Node() *raft.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.node
}

func (c *ConsensusRuntime) Store() *raftstore.Store {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.store
}
func (c *ConsensusRuntime) Transcript() *raft.TranscriptConsumer     { return c.cons }
func (c *ConsensusRuntime) RecoveryReport() raftstore.RecoveryReport { return c.recovery }
func (c *ConsensusRuntime) ClientAddr() string                       { return c.rt.ClientAddr() }
func (c *ConsensusRuntime) PeerAddr() string                         { return c.rt.PeerAddr() }
func (c *ConsensusRuntime) FatalErr() error                          { return c.rt.FatalErr() }
func (c *ConsensusRuntime) StatusSnapshot() ClientStatus             { return c.rt.StatusSnapshot() }

// Shutdown cleanly closes HTTP servers, drains Raft goroutines/workers, and ONLY THEN closes
// the durable store releasing the exclusive LOCK. If ctx expires while Raft workers are still
// running, Store remains open under lock until a subsequent Shutdown/Close observes worker exit.
func (c *ConsensusRuntime) Shutdown(ctx context.Context) error {
	c.mu.Lock()
	if c.closed {
		c.mu.Unlock()
		return nil
	}
	rt := c.rt
	node := c.node
	st := c.store
	rtDone := c.rtClosed
	nodeDone := c.nodeClosed
	storeDone := c.storeClosed
	c.mu.Unlock()

	var errs []error
	if rt != nil && !rtDone {
		if err := rt.Shutdown(ctx); err != nil {
			errs = append(errs, err)
		} else {
			c.mu.Lock()
			c.rtClosed = true
			c.mu.Unlock()
			rtDone = true
		}
	}
	c.delegate.target.Store(nil)
	if node != nil && !nodeDone {
		if err := node.Close(ctx); err != nil {
			errs = append(errs, err)
		} else {
			c.mu.Lock()
			c.nodeClosed = true
			c.mu.Unlock()
			nodeDone = true
		}
	} else {
		nodeDone = true
	}

	if st != nil && !storeDone && nodeDone {
		if err := st.Close(); err != nil {
			errs = append(errs, err)
		} else {
			c.mu.Lock()
			c.storeClosed = true
			c.mu.Unlock()
			storeDone = true
		}
	}

	if len(errs) == 0 && (rt == nil || rtDone) && nodeDone && (st == nil || storeDone) {
		c.mu.Lock()
		c.closed = true
		c.mu.Unlock()
	}
	return errors.Join(errs...)
}

// Close closes the consensus runtime with a bounded timeout.
func (c *ConsensusRuntime) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return c.Shutdown(ctx)
}

var _ = sha256.Size
