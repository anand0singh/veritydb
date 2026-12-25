package server

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"veritydb/internal/compaction"
	"veritydb/internal/config"
	"veritydb/internal/fsutil"
	"veritydb/internal/metrics"
	"veritydb/internal/model"
	"veritydb/internal/obs"
	"veritydb/internal/raft"
	"veritydb/internal/raftstore"
	"veritydb/internal/readsvc"
	"veritydb/internal/session"
	"veritydb/internal/snapshot"
	"veritydb/internal/statemachine"
	"veritydb/internal/transport"
	"veritydb/internal/transport/wire"
	"veritydb/pkg/protocol"
)

const (
	defaultRSMMaxPendingWaiters     = 64
	defaultRSMMaxProposalQueueBytes = 32 << 20
	defaultRSMClientHandlers        = 128
	defaultRSMClientConnections     = 256
	defaultRSMReadResponseBytes     = statemachine.DefaultReplicatedReadResponseBytes
	defaultRSMClientWaitTimeout     = 10 * time.Second
	defaultRSMHTTPWriteTimeout      = 35 * time.Second
)

// ResponseHooks provides test-only HTTP write timing hooks (used exclusively in tests and fixtures, never verityd).
type ResponseHooks struct {
	OnBeforeTxnResponseWrite func(token raft.ProposalToken, appliedVersion uint64)
}

// ConsensusOptions configures either consensus-only mode (Phase 06) or full replicated-rsm mode (Phase 07).
type ConsensusOptions struct {
	DataDir                      string
	FS                           fsutil.FS
	PeerListener                 net.Listener
	ClientListener               net.Listener
	DialContext                  func(ctx context.Context, network, addr string) (net.Conn, error)
	Logger                       *slog.Logger
	Incarnation                  uint64
	Consumer                     raft.CommitConsumer
	ConsumerMode                 string
	EnableStateMachine           bool
	StateMachineHooks            *statemachine.TestHooks
	ResponseHooks                *ResponseHooks
	ReadServiceHooks             *readsvc.ServiceHooks
	MaxEntriesPerBatch           int
	MaxRetainedEntries           int
	MaxRetainedBytes             int64
	MaxPendingWaiters            int
	MaxPendingBarriers           int
	MaxReadWorkers               int
	MaxProposalQueueBytes        int
	ClientMaxHandlers            int
	ClientMaxConnections         int
	ClientWaitTimeout            time.Duration
	ClientWriteTimeout           time.Duration
	MaxReadResponseBytes         int
	MaxReadConcurrency           int
	MaxReadResponseBudget        int64
	ReadDefaultTimeout           time.Duration
	ReadMaxTimeout               time.Duration
	ElectionMinMS                uint64
	ElectionMaxMS                uint64
	HeartbeatMS                  uint64
	RetryMS                      uint64
	EventSink                    func(raft.DiagEvent)
	OnResponseWriteAttempt       func(ev ResponseWriteEvent)
	MaxImageBytes                uint64
	StagingQuotaBytes            uint64
	MaxDecodedRootBytes          uint64
	SnapshotChunkBytes           int
	BeforeSnapshotManifestRename func()
	BeforeSnapshotPublish        func()
	EnableStartupCleanup         bool
	DisableAutoSnapshot          bool
	CompactionPolicy             *compaction.Policy
	CompactionHook               func(stage string)
	// Optional Phase 13 observability (disabled when empty/nil).
	MetricsAddr string
	Metrics     *metrics.Registry
	Observer    *obs.Observer
}

// ResponseWriteEvent instruments client response writes without exposing user payload values.
type ResponseWriteEvent struct {
	NodeID         string `json:"node_id"`
	Incarnation    uint64 `json:"incarnation"`
	AttemptID      string `json:"attempt_id,omitempty"`
	Classification string `json:"classification"`
	Term           uint64 `json:"term,omitempty"`
	Index          uint64 `json:"index,omitempty"`
	StatusCode     int    `json:"status_code"`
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

type rsmConsumerBridge struct {
	runtime *ConsensusRuntime
	machine *statemachine.Machine
}

func (b *rsmConsumerBridge) ConsumeCommitted(rec raft.CommitRecord) error {
	return b.ConsumeCommittedResult(rec, rec.CommitWatermark).Err
}

func (b *rsmConsumerBridge) ConsumeCommittedResult(rec raft.CommitRecord, commitWatermark uint64) raft.CommitAck {
	if commitWatermark == 0 {
		commitWatermark = rec.Index
	}
	comp, err := b.machine.ApplyCommitted(statemachine.CommitDelivery{
		Incarnation:     rec.Incarnation,
		Index:           rec.Index,
		Term:            rec.Term,
		Kind:            rec.Kind,
		Payload:         rec.Payload,
		PayloadSHA256:   rec.PayloadSHA256,
		CommitWatermark: commitWatermark,
	})
	ack := raft.CommitAck{
		Incarnation:    rec.Incarnation,
		Index:          rec.Index,
		Term:           rec.Term,
		PayloadSHA256:  rec.PayloadSHA256,
		AppliedVersion: comp.AppliedVersion,
		Err:            err,
	}
	if err != nil {
		b.runtime.triggerFatal(err)
		return ack
	}
	if comp.HasTerminal {
		var f *raft.AppliedFailureDetail
		if comp.Terminal.HasFailure && comp.Terminal.Failure != nil {
			f = &raft.AppliedFailureDetail{
				Section: string(comp.Terminal.Failure.Section),
				Index:   comp.Terminal.Failure.Index,
				Reason:  string(comp.Terminal.Failure.Reason),
			}
		}
		ack.Outcome = raft.AppliedTxnOutcome{
			HasResult:        true,
			SessionDecision:  comp.SessionDecision,
			Code:             comp.Terminal.Code,
			OutcomeVersion:   uint64(comp.Terminal.OutcomeVersion),
			HasFailure:       comp.Terminal.HasFailure,
			Failure:          f,
			EffectiveChanges: comp.Terminal.EffectiveChanges,
			CanonicalResult:  bytes.Clone(comp.CanonicalResult),
			RefusalCode:      comp.RefusalCode,
			ExpectedSequence: comp.ExpectedSequence,
		}
	}
	return ack
}

// ConsensusRuntime supervises the validated durable Raft store, dual HTTP listeners,
// single-owner Raft Node runtime, and (when EnableStateMachine is true) the replicated transactional Machine.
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
	sm       *statemachine.Machine
	readSvc  *readsvc.Service
	compact  *compaction.Coordinator
	notifier atomic.Pointer[readsvc.VersionNotifier]

	waitTimeout          time.Duration
	maxReadResponseBytes int
	drainCtx             context.Context
	drainCancel          context.CancelFunc

	mu          sync.Mutex
	started     bool
	stopping    atomic.Bool
	fatalErr    error
	rtClosed    bool
	nodeClosed  bool
	storeClosed bool
	closed      bool

	metricsReg *metrics.Registry
	observer   *obs.Observer
	opsSrv     *opsServer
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
		FS:                   opts.FS,
		MaxRetainedEntries:   opts.MaxRetainedEntries,
		MaxRetainedBytes:     opts.MaxRetainedBytes,
		EnableStartupCleanup: opts.EnableStartupCleanup,
	})
	if err != nil {
		return nil, err
	}
	if opts.EnableStateMachine {
		if _, merr := st.ValidateAppSemanticsMarker(raftstore.AppSemanticsEpoch8); merr != nil {
			_ = st.Close()
			return nil, merr
		}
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

	// Initialize per-instance bounded metrics registry only when explicitly requested.
	var reg *metrics.Registry = opts.Metrics
	if reg == nil && opts.MetricsAddr != "" {
		reg = metrics.NewRegistry(0)
	}

	drainCtx, drainCancel := context.WithCancel(context.Background())
	waitTimeout := opts.ClientWaitTimeout
	if waitTimeout <= 0 {
		waitTimeout = defaultRSMClientWaitTimeout
	}
	maxReadResp := opts.MaxReadResponseBytes
	if maxReadResp <= 0 {
		maxReadResp = defaultRSMReadResponseBytes
	}

	cr := &ConsensusRuntime{
		cfg:                  cfg,
		nodeID:               localNodeID,
		opts:                 opts,
		delegate:             &peerDelegate{},
		store:                st,
		recovery:             rep,
		waitTimeout:          waitTimeout,
		maxReadResponseBytes: maxReadResp,
		drainCtx:             drainCtx,
		drainCancel:          drainCancel,
	}

	var rtOpts RuntimeOptions
	if opts.EnableStateMachine {
		sm, serr := statemachine.NewMachine(statemachine.Options{
			Incarnation:          inc,
			Limits:               cfg.Limits,
			MaxReadResponseBytes: maxReadResp,
			Hooks:                opts.StateMachineHooks,
		})
		if serr != nil {
			_ = st.Close()
			drainCancel()
			return nil, serr
		}
		cr.sm = sm
		// If reopening from an installed nonzero base snapshot, decode, validate, and
		// publish the exact base root BEFORE starting the Raft Node or listeners.
		if base := st.BasePos(); base.Index > 0 {
			sel := st.SelectedSnapshot()
			if !sel.HasSnapshot() || sel.Index != base.Index || sel.Term != base.Term {
				_ = st.Close()
				drainCancel()
				return nil, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "snapshot.base",
					"nonzero log base (%d,%d) missing matching selected snapshot (%+v)", base.Index, base.Term, sel)
			}
			rc, _, oerr := st.OpenSelectedSnapshot()
			if oerr != nil {
				_ = st.Close()
				drainCancel()
				return nil, oerr
			}
			wantIdx := sel.Index
			wantTerm := sel.Term
			wantSHA := sel.SHA256
			dec, derr := snapshot.DecodeAndBuild(rc, snapshot.DecodeOptions{
				ExpectedClusterID:      cfg.ClusterID[:],
				ExpectedVoterSetDigest: st.VoterSetDigest(),
				ExpectedWireSHA256:     &wantSHA,
				ExpectedBoundary:       &wantIdx,
				ExpectedTerm:           &wantTerm,
				MaxImageBytes:          opts.MaxImageBytes,
				MaxDecodedRootBytes:    opts.MaxDecodedRootBytes,
				Limits:                 cfg.Limits,
			})
			_ = rc.Close()
			if derr != nil {
				_ = st.Close()
				drainCancel()
				return nil, derr
			}
			if rerr := sm.ResetToSnapshot(dec.Root, dec.Sessions, base.Index, base.Term); rerr != nil {
				_ = st.Close()
				drainCancel()
				return nil, rerr
			}
		}

		maxHandlers := opts.ClientMaxHandlers
		if maxHandlers <= 0 {
			maxHandlers = defaultRSMClientHandlers
		}
		maxConns := opts.ClientMaxConnections
		if maxConns <= 0 {
			maxConns = defaultRSMClientConnections
		}
		writeTimeout := opts.ClientWriteTimeout
		if writeTimeout <= 0 {
			writeTimeout = defaultRSMHTTPWriteTimeout
		}
		rtOpts = RuntimeOptions{
			PeerHandler:          cr.delegate,
			PeerListener:         opts.PeerListener,
			ClientListener:       opts.ClientListener,
			DialContext:          opts.DialContext,
			Logger:               opts.Logger,
			StatusHook:           cr.enrichStatus,
			ModeLabel:            "replicated-rsm",
			ClientMaxInFlight:    maxHandlers,
			ClientMaxConnections: maxConns,
			ClientWriteTimeout:   writeTimeout,
			ClientMaxReadConc:    opts.MaxReadConcurrency,
			ClientMaxReadBudget:  opts.MaxReadResponseBudget,
			TxnHandler:           cr.handleReplicatedTxn,
			ReadHandler:          cr.handleReplicatedRead,
			ReadV2Handler:        cr.handleReadV2,
		}
	} else {
		rtOpts = RuntimeOptions{
			PeerHandler:    cr.delegate,
			PeerListener:   opts.PeerListener,
			ClientListener: opts.ClientListener,
			DialContext:    opts.DialContext,
			Logger:         opts.Logger,
			StatusHook:     cr.enrichStatus,
			ModeLabel:      "consensus-only",
		}
	}

	rt, err := NewTransportRuntime(cfg, localNodeID, rtOpts)
	if err != nil {
		_ = st.Close()
		drainCancel()
		return nil, err
	}
	cr.rt = rt
	cr.metricsReg = reg
	cr.observer = opts.Observer
	return cr, nil
}

// Start launches the single-owner Raft Node (and RSM worker when enabled) and binds HTTP listeners.
// On any startup error, Start rolls back Node, TransportRuntime, and exclusive Store lock cleanly.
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
	var maxWaiters int
	var maxPropBytes int
	resolveOnApply := false
	reqLeaderNoop := false

	if c.opts.EnableStateMachine {
		if cons == nil {
			cons = &rsmConsumerBridge{runtime: c, machine: c.sm}
			if consMode == "" {
				consMode = "replicated-rsm"
			}
		}
		resolveOnApply = true
		reqLeaderNoop = true
		maxWaiters = c.opts.MaxPendingWaiters
		if maxWaiters <= 0 {
			maxWaiters = defaultRSMMaxPendingWaiters
		}
		maxPropBytes = c.opts.MaxProposalQueueBytes
		if maxPropBytes <= 0 {
			maxPropBytes = defaultRSMMaxProposalQueueBytes
		}
	} else if cons == nil {
		tc := raft.NewTranscriptConsumer()
		c.cons = tc
		cons = tc
		if consMode == "" {
			consMode = "consensus-only-transcript"
		}
	}

	var snapCoord raft.SnapshotCoordinator
	if c.opts.EnableStateMachine && c.sm != nil {
		snapCoord = &consensusSnapshotCoord{
			store:     c.store,
			sm:        c.sm,
			clusterID: c.cfg.ClusterID[:],
			limits:    c.cfg.Limits,
			maxImg:    c.opts.MaxImageBytes,
			maxRoot:   c.opts.MaxDecodedRootBytes,
			staging:   snapshot.NewStagingManager(c.store.Dir(), c.opts.MaxImageBytes, c.opts.StagingQuotaBytes),
		}
	}

	node, err := raft.NewNode(raft.NodeConfig{
		Cluster:                      c.cfg,
		LocalNodeID:                  c.nodeID,
		Incarnation:                  c.opts.Incarnation,
		Store:                        c.store,
		Caller:                       c.rt.PeerClient(),
		Consumer:                     cons,
		ConsumerMode:                 consMode,
		ResolveWaitersOnApply:        resolveOnApply,
		RequireLeaderNoopApplied:     reqLeaderNoop,
		MaxPendingWaiters:            maxWaiters,
		MaxPendingBarriers:           c.opts.MaxPendingBarriers,
		MaxProposalQueueBytes:        maxPropBytes,
		MaxEntriesPerBatch:           c.opts.MaxEntriesPerBatch,
		ElectionMinMS:                c.opts.ElectionMinMS,
		ElectionMaxMS:                c.opts.ElectionMaxMS,
		HeartbeatMS:                  c.opts.HeartbeatMS,
		RetryMS:                      c.opts.RetryMS,
		EventSink:                    c.bridgeDiagEvent,
		ClusterID:                    c.cfg.ClusterID[:],
		SnapshotChunkBytes:           c.opts.SnapshotChunkBytes,
		AutoSnapshotEnabled:          c.opts.EnableStateMachine && !c.opts.DisableAutoSnapshot,
		SnapshotCoord:                snapCoord,
		BeforeSnapshotManifestRename: c.opts.BeforeSnapshotManifestRename,
		BeforeSnapshotPublish:        c.opts.BeforeSnapshotPublish,
		OnAppliedBoundary: func(inc, boundary uint64) {
			if n := c.notifier.Load(); n != nil {
				n.Advance(inc, boundary)
			}
		},
	})
	if err != nil {
		_ = c.rt.Close()
		_ = c.store.Close()
		c.closed = true
		c.mu.Unlock()
		return err
	}
	if c.opts.EnableStateMachine && c.sm != nil {
		svc, serr := readsvc.NewService(readsvc.ServiceOptions{
			ClusterID:              c.cfg.ClusterID.String(),
			NodeID:                 c.nodeID,
			Incarnation:            c.opts.Incarnation,
			Limits:                 c.cfg.Limits,
			Barriers:               node,
			Roots:                  c.sm,
			MaxStrongWaiters:       c.opts.MaxPendingBarriers,
			MaxReadWorkers:         c.opts.MaxReadWorkers,
			MaxRespBytes:           c.maxReadResponseBytes,
			MaxAggregateRespBudget: c.opts.MaxReadResponseBudget,
			DefaultTimeout:         c.opts.ReadDefaultTimeout,
			MaxTimeout:             c.opts.ReadMaxTimeout,
			Hooks:                  c.opts.ReadServiceHooks,
		})
		if serr != nil {
			_ = node.Close(context.Background())
			_ = c.rt.Close()
			_ = c.store.Close()
			c.closed = true
			c.mu.Unlock()
			return serr
		}
		c.readSvc = svc
		c.notifier.Store(svc.Notifier())
		pol := compaction.Policy{Enabled: false, AutoReclaim: true}
		if c.opts.CompactionPolicy != nil {
			pol = *c.opts.CompactionPolicy
		}
		c.compact = compaction.NewCoordinator(pol, compaction.Dependencies{
			Store: c.store,
			ConfirmedApplied: func() uint64 {
				ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
				defer cancel()
				es, err := node.Status(ctx)
				if err != nil {
					return 0
				}
				return es.ConsumedIndex
			},
			CaptureIfNeeded: func(ctx context.Context) error {
				_, err := node.CaptureLocalCheckpoint(ctx)
				return err
			},
			OnBaseAdvanced: func(ctx context.Context, newBase, newLast raftstore.LogPos, oldGen, newGen uint64) error {
				return node.AdvanceBaseAfterCompaction(ctx, newBase, newLast, oldGen, newGen)
			},
			Hook: c.opts.CompactionHook,
		})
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
	if c.opts.MetricsAddr != "" && c.metricsReg != nil {
		osrv, oerr := startOpsServer(c.opts.MetricsAddr, c.metricsReg, c.refreshScrapeGauges)
		if oerr != nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_ = c.Shutdown(ctx)
			cancel()
			return oerr
		}
		c.mu.Lock()
		c.opsSrv = osrv
		c.mu.Unlock()
	}

	c.mu.Lock()
	c.started = true
	c.mu.Unlock()
	return nil
}

func (c *ConsensusRuntime) triggerFatal(err error) {
	if err == nil {
		return
	}
	if c.sm != nil {
		_ = c.sm.MarkFatal(err)
	}
	if c.readSvc != nil {
		c.readSvc.MarkFatal(err)
	}
	c.mu.Lock()
	first := c.fatalErr == nil
	if first {
		c.fatalErr = err
	}
	c.mu.Unlock()
	c.stopping.Store(true)
	c.drainCancel()
	if c.readSvc != nil {
		c.readSvc.Close()
	}
	if first {
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = c.Shutdown(ctx)
		}()
	}
}

// ExportCombinedAt returns a canonical VDBSTA08 combined logical export at exact boundary.
func (c *ConsensusRuntime) ExportCombinedAt(boundary uint64) (session.CombinedImage, error) {
	if c.sm == nil {
		return session.CombinedImage{}, model.NewError(model.ErrNotImplemented, model.CategoryUnsupported, "export", "state machine not enabled")
	}
	return c.sm.ExportCombinedAt(boundary)
}

// MachineMetrics returns aggregate fixed-label session retention and decision counters.
func (c *ConsensusRuntime) MachineMetrics() (statemachine.MachineMetrics, error) {
	if c.sm == nil {
		return statemachine.MachineMetrics{}, model.NewError(model.ErrNotImplemented, model.CategoryUnsupported, "metrics", "state machine not enabled")
	}
	return c.sm.Metrics()
}

func (c *ConsensusRuntime) sampleCoherentRSM(node *raft.Node, ctx context.Context) (engSt raft.EngineStatus, pubApplied uint64, appliedTerm uint64, err error) {
	if c.sm == nil {
		engSt, err = node.Status(ctx)
		return engSt, 0, 0, err
	}
	for attempt := 0; attempt < 6; attempt++ {
		pubBefore, termBefore, smErr := c.sm.PublishedApplied()
		if smErr != nil {
			engSt, _ = node.Status(ctx)
			return engSt, 0, 0, smErr
		}
		engSt, err = node.Status(ctx)
		if err != nil {
			return engSt, pubBefore, termBefore, err
		}
		pubAfter, termAfter, smErrAfter := c.sm.PublishedApplied()
		if smErrAfter != nil {
			return engSt, 0, 0, smErrAfter
		}
		if pubBefore == pubAfter && termBefore == termAfter &&
			engSt.ConsumedIndex <= pubAfter &&
			pubAfter <= engSt.CommitIndex &&
			(pubAfter-engSt.ConsumedIndex) <= 1 {
			return engSt, pubAfter, termAfter, nil
		}
	}
	// Fallback single sample bounded by commit/consumed monotonicity check.
	pub, term, _ := c.sm.PublishedApplied()
	engSt, err = node.Status(ctx)
	return engSt, pub, term, err
}

func (c *ConsensusRuntime) enrichStatus(st ClientStatus) ClientStatus {
	if c.opts.EnableStateMachine {
		st.Mode = "replicated-rsm"
		st.ClusterWriteReady = false
		st.StrongReadReady = false
		st.SupportedCapabilities = []string{
			"peer-transport-vdbrpc01-v1",
			"peer-probe",
			"raft-consensus",
			"consensus-durable-storage",
			"replicated-state-machine-v1",
			"durable-session-dedup-v1",
			"transactions-post-v1",
			"reads-local-and-historical-v1",
			"reads-linearizable-v2",
			"reads-at-version-v2",
			"reads-local-v2",
			"recovery-snapshots-vdbsnp01-v1",
			"install-snapshot-v1",
			"log-compaction-v1",
			"generation-reclamation-v1",
			"client-sdk-v1",
			"cluster-launcher-v1",
			"bounded-ndjson-observer-v1",
			"bounded-metrics-exposition-v1",
			"health-live",
			"health-transport-ready",
			"health-ready-local-eligibility",
			"status",
		}
		st.UnsupportedCapabilities = []string{
			"stress-campaign-and-release-freeze (Phase 14-15)",
		}
	} else {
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
			"transactions (Phase 07 - use verityd serve)",
			"replicated-state-machine (Phase 07 - use verityd serve)",
		}
	}

	c.mu.Lock()
	node := c.node
	store := c.store
	fatalErr := c.fatalErr
	c.mu.Unlock()
	if fatalErr != nil || c.stopping.Load() {
		st.Live = false
		st.TransportReady = false
		st.LocalReadReady = false
		st.LeaderAdmissionReady = false
	}
	if node == nil || store == nil {
		st.TransportReady = false
		return st
	}

	idDig, vDig, gen := node.StoreSummary()
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	engSt, pubApplied, appliedTerm, err := c.sampleCoherentRSM(node, ctx)
	cancel()
	if err != nil {
		st.TransportReady = false
		st.LocalReadReady = false
		st.LeaderAdmissionReady = false
		return st
	}
	if !engSt.Healthy || (c.opts.EnableStateMachine && engSt.ConsumerFailed) {
		st.TransportReady = false
		engSt.LocalReadReady = false
		engSt.LeaderAdmissionReady = false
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
	recovering := !engSt.LocalReadReady
	st.LocalReadReady = engSt.LocalReadReady
	st.Recovering = recovering
	st.LeaderAdmissionReady = engSt.LeaderAdmissionReady
	if c.readSvc != nil && engSt.Healthy && !engSt.ConsumerFailed && engSt.LeaderAdmissionReady && fatalErr == nil && !c.stopping.Load() {
		st.StrongReadReady = true
	}
	sm := store.GetStorageMetrics()
	st.Consensus = &ConsensusStatus{
		Incarnation:               protocol.Uint64String(engSt.Incarnation),
		Healthy:                   engSt.Healthy && !engSt.ConsumerFailed,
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
		PublishedAppliedIndex:     protocol.Uint64String(pubApplied),
		AppliedTerm:               protocol.Uint64String(appliedTerm),
		CurrentTermNoopIndex:      protocol.Uint64String(engSt.CurrentTermNoopIndex),
		RecoveryTargetIndex:       protocol.Uint64String(engSt.RecoveryTargetIndex),
		CurrentTermEntryCommitted: engSt.CurrentTermEntryCommitted,
		LocalReadReady:            engSt.LocalReadReady,
		LeaderAdmissionReady:      engSt.LeaderAdmissionReady,
		Recovering:                recovering,
		ConsumerMode:              engSt.ConsumerMode,
		ConsumerFailed:            engSt.ConsumerFailed,
		LeaderGen:                 protocol.Uint64String(engSt.LeaderGen),
		ElectionGen:               protocol.Uint64String(engSt.ElectionGen),
		PendingWaiters:            engSt.PendingWaiters,
		SnapshotGeneration:        protocol.Uint64String(engSt.SnapshotGeneration),
		SnapshotIndex:             protocol.Uint64String(engSt.SnapshotIndex),
		SnapshotTerm:              protocol.Uint64String(engSt.SnapshotTerm),
		Storage:                   &sm,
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
func (c *ConsensusRuntime) Machine() *statemachine.Machine           { return c.sm }
func (c *ConsensusRuntime) ReadService() *readsvc.Service            { return c.readSvc }
func (c *ConsensusRuntime) Compaction() *compaction.Coordinator      { return c.compact }
func (c *ConsensusRuntime) Transcript() *raft.TranscriptConsumer     { return c.cons }
func (c *ConsensusRuntime) RecoveryReport() raftstore.RecoveryReport { return c.recovery }
func (c *ConsensusRuntime) ClientAddr() string                       { return c.rt.ClientAddr() }
func (c *ConsensusRuntime) PeerAddr() string                         { return c.rt.PeerAddr() }
func (c *ConsensusRuntime) StatusSnapshot() ClientStatus             { return c.rt.StatusSnapshot() }

func (c *ConsensusRuntime) FatalErr() error {
	c.mu.Lock()
	fe := c.fatalErr
	c.mu.Unlock()
	if fe != nil {
		return fe
	}
	if c.sm != nil {
		if se := c.sm.FatalErr(); se != nil {
			return se
		}
	}
	return c.rt.FatalErr()
}

// Shutdown drains pending HTTP client admissions/waiters safely, closes HTTP servers,
// waits for Raft and state-machine workers to exit, and ONLY THEN closes Store releasing LOCK.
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

	c.stopping.Store(true)
	c.drainCancel()
	if c.readSvc != nil {
		c.readSvc.Close()
	}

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

	c.mu.Lock()
	osrv := c.opsSrv
	c.opsSrv = nil
	c.mu.Unlock()
	if osrv != nil {
		if err := osrv.Shutdown(ctx); err != nil {
			errs = append(errs, err)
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
var _ = fmt.Sprintf

type preparedSnapAdapter struct {
	dec  *snapshot.DecodedSnapshot
	sm   *statemachine.Machine
	idx  uint64
	term uint64
}

func (p *preparedSnapAdapter) TotalBytes() uint64   { return p.dec.Summary.TotalImageLength }
func (p *preparedSnapAdapter) WireSHA256() [32]byte { return p.dec.Summary.WireImageSHA256 }
func (p *preparedSnapAdapter) Publish() error {
	return p.sm.ResetToSnapshot(p.dec.Root, p.dec.Sessions, p.idx, p.term)
}

type consensusSnapshotCoord struct {
	store     *raftstore.Store
	sm        *statemachine.Machine
	clusterID []byte
	limits    model.Limits
	maxImg    uint64
	maxRoot   uint64
	staging   *snapshot.StagingManager
}

func (c *consensusSnapshotCoord) CaptureCheckpoint(_ context.Context, boundary, term uint64) (raftstore.SnapshotMeta, error) {
	pub, err := c.sm.Snapshot()
	if err != nil {
		return raftstore.SnapshotMeta{}, err
	}
	meta, _, err := snapshot.CaptureLocalCheckpoint(c.store, pub.Root, pub.Sessions, snapshot.CaptureOptions{
		ClusterID:      c.clusterID,
		VoterSetDigest: c.store.VoterSetDigest(),
		Boundary:       boundary,
		Term:           term,
		MaxImageBytes:  c.maxImg,
		VerifyReadback: true,
	})
	return meta, err
}

func (c *consensusSnapshotCoord) AcceptChunk(clusterID []byte, srcPeer, dstPeer string, incarnation, term uint64, req wire.InstallSnapshotRequest) (uint64, bool, string, bool, error) {
	res, err := c.staging.AcceptChunk(snapshot.StagingKey{
		ClusterID:   clusterID,
		Sender:      srcPeer,
		Destination: dstPeer,
		Incarnation: incarnation,
		Term:        term,
		TransferID:  req.TransferID,
		LastIndex:   req.LastIncludedIndex,
		LastTerm:    req.LastIncludedTerm,
		TotalBytes:  req.TotalBytes,
		ImageSHA256: req.ImageSHA256,
	}, req)
	return res.NextExpectedOffset, res.Complete, res.TempPath, res.Status == snapshot.ChunkRejected, err
}

func (c *consensusSnapshotCoord) AbortStagingIfOlderTerm(newTerm uint64) {
	if _, stTerm, _, active := c.staging.ActiveTransfer(); active && stTerm < newTerm {
		c.staging.Abort()
	}
}

func (c *consensusSnapshotCoord) AbortAllStaging() {
	c.staging.Abort()
}

func (c *consensusSnapshotCoord) DecodeAndValidate(stagedPath string, clusterID []byte, voterDigest [32]byte, expectIdx, expectTerm uint64, expectSHA [32]byte) (raft.PreparedSnapshot, error) {
	f, err := os.Open(stagedPath)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	dec, err := snapshot.DecodeAndBuild(f, snapshot.DecodeOptions{
		ExpectedClusterID:      clusterID,
		ExpectedVoterSetDigest: voterDigest,
		ExpectedWireSHA256:     &expectSHA,
		ExpectedBoundary:       &expectIdx,
		ExpectedTerm:           &expectTerm,
		MaxImageBytes:          c.maxImg,
		MaxDecodedRootBytes:    c.maxRoot,
		Limits:                 c.limits,
	})
	if err != nil {
		return nil, err
	}
	return &preparedSnapAdapter{dec: dec, sm: c.sm, idx: expectIdx, term: expectTerm}, nil
}

func (c *consensusSnapshotCoord) PromoteComplete(transferID [16]byte, finalPath string) error {
	return c.staging.PromoteComplete(transferID, finalPath)
}
