package raft

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raftstore"
	"veritydb/internal/transport"
	"veritydb/internal/transport/wire"
)

var errOutboundRPCSaturated = errors.New("outbound RPC worker semaphore saturated")

const (
	defaultControlQueueSize      = 256
	defaultProposalQueueSize     = 128
	defaultMaxOutboundRPCs       = 32
	defaultDiagRingCap           = 512
	defaultMaxProposalQueueBytes = 32 << 20
)

// NodeConfig configures a single-owner concurrent Raft Node runtime.
type NodeConfig struct {
	Cluster                      config.ClusterConfig
	LocalNodeID                  string
	Incarnation                  uint64
	Store                        *raftstore.Store
	Caller                       transport.PeerCaller
	Consumer                     CommitConsumer
	ConsumerMode                 string
	AllowNoConsumer              bool
	ResolveWaitersOnApply        bool
	RequireLeaderNoopApplied     bool
	RandSeed                     uint64
	ElectionMinMS                uint64
	ElectionMaxMS                uint64
	HeartbeatMS                  uint64
	RetryMS                      uint64
	RPCTimeout                   time.Duration
	MaxEntriesPerBatch           int
	MaxPendingWaiters            int
	MaxPendingBarriers           int
	MaxProposalQueueBytes        int
	MaxOutboundRPCs              int
	ControlQueueSize             int
	ProposalQueueSize            int
	EventSink                    func(DiagEvent)
	OnAppliedBoundary            func(incarnation, boundary uint64)
	ClusterID                    []byte
	SnapshotChunkBytes           int
	AutoSnapshotEnabled          bool
	SnapshotCoord                SnapshotCoordinator
	BeforeSnapshotManifestRename func()
	BeforeSnapshotPublish        func()
}

type controlMsg func(o *ownerRuntime)

type admissionPhase uint8

const (
	admQueued admissionPhase = iota
	admRejectedBeforeAdmission
	admAdmissionStarted
	admAdmitted
	admUnknownOnAppendErr
)

type proposalReq struct {
	cmdBytes    []byte
	bytesLen    int
	wait        bool
	mu          sync.Mutex
	phase       admissionPhase
	reply       chan proposalAdmission
	releaseFn   func()
	callerOnce  sync.Once
	handlerOnce sync.Once
	refs        atomic.Int32
}

func (p *proposalReq) releaseRef() {
	if p.refs.Add(-1) == 0 && p.releaseFn != nil {
		p.releaseFn()
	}
}

type proposalAdmission struct {
	admitted bool
	tok      ProposalToken
	waitCh   <-chan ProposalResult
	err      error
}

type barrierReq struct {
	minVersion uint64
	ctx        context.Context
	mu         sync.Mutex
	phase      admissionPhase
	reply      chan barrierAdmission
}

type barrierAdmission struct {
	admitted bool
	tok      ReadBarrierToken
	waitCh   <-chan ReadBarrierResult
	err      error
}

type ownerRuntime struct {
	node           *Node
	eng            *Engine
	waiters        map[uint64]chan ProposalResult
	barrierWaiters map[uint64]chan ReadBarrierResult
	rpcSem         chan struct{}
	rpcWG          *sync.WaitGroup
	stopCtx        context.Context
	elTimer        *time.Timer
	elActive       bool
	hbTimer        *time.Timer
	hbActive       bool
	retryTimer     *time.Timer
	retryActive    bool
	retryDue       uint64
	elDeadline     uint64
}

// Node orchestrates a single-owner Raft Engine goroutine, bounded outbound transport
// workers, monotonic timers, and a decoupled asynchronous CommitConsumer worker.
type Node struct {
	cfg     NodeConfig
	store   *raftstore.Store
	caller  transport.PeerCaller
	ident   *transport.ClusterIdentity
	startAt time.Time

	controlCh  chan controlMsg
	proposalCh chan *proposalReq
	barrierCh  chan *barrierReq
	wakeCons   chan struct{}

	stopOnce sync.Once
	stopCtx  context.Context
	stopFunc context.CancelFunc
	waitOnce sync.Once
	doneCh   chan struct{}
	wg       sync.WaitGroup
	rpcWG    sync.WaitGroup

	evMu   sync.Mutex
	evRing []DiagEvent
	evSink func(DiagEvent)

	ingMu       sync.Mutex
	ingActive   int
	ingBytes    int
	maxIngBytes int

	snapMu       sync.Mutex
	consPauseMu  sync.Mutex
	consPauseReq bool
	consPausedCh chan struct{}
	consResumeCh chan struct{}
	consStopped  atomic.Bool
}

// NewNode creates and starts the single-owner Raft Node runtime and decoupled consumer loop.
// Call Close(ctx) before Store.Close() so all goroutines stop cleanly under exclusive lock.
func NewNode(cfg NodeConfig) (*Node, error) {
	if cfg.Store == nil {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "store", "raftstore.Store is required")
	}
	if cfg.Caller == nil {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "caller", "transport.PeerCaller is required")
	}
	if cfg.Incarnation == 0 {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "incarnation", "incarnation must be positive")
	}

	elMin := cfg.ElectionMinMS
	if elMin == 0 {
		elMin = uint64(cfg.Cluster.Timing.ElectionTimeoutMinMS)
	}
	elMax := cfg.ElectionMaxMS
	if elMax <= elMin {
		elMax = uint64(cfg.Cluster.Timing.ElectionTimeoutMaxMS)
	}
	hb := cfg.HeartbeatMS
	if hb == 0 {
		hb = uint64(cfg.Cluster.Timing.HeartbeatMS)
	}
	retry := cfg.RetryMS
	if retry == 0 {
		retry = hb
		if retry < 25 {
			retry = 25
		}
	}
	rpcTimeout := cfg.RPCTimeout
	if rpcTimeout <= 0 {
		rpcTimeout = 300 * time.Millisecond
		if at := cfg.Cluster.Transport.AttemptTimeout(); at > 0 {
			rpcTimeout = at
		}
	}
	seed := cfg.RandSeed
	if seed == 0 {
		var sb [8]byte
		if _, err := rand.Read(sb[:]); err != nil {
			return nil, model.WrapError(model.ErrIO, model.CategoryInternal, "rand", "failed seeding node election RNG", err)
		}
		seed = binary.LittleEndian.Uint64(sb[:])
		if seed == 0 {
			seed = cfg.Incarnation ^ 0x9e3779b97f4a7c15
		}
	}
	ctrlCap := cfg.ControlQueueSize
	if ctrlCap <= 0 {
		ctrlCap = defaultControlQueueSize
	}
	propCap := cfg.ProposalQueueSize
	if propCap <= 0 {
		propCap = defaultProposalQueueSize
	}
	maxRPCs := cfg.MaxOutboundRPCs
	if maxRPCs <= 0 {
		maxRPCs = defaultMaxOutboundRPCs
	}

	maxPendingWaiters := cfg.MaxPendingWaiters
	if maxPendingWaiters <= 0 {
		maxPendingWaiters = 128
		if cfg.ResolveWaitersOnApply {
			maxPendingWaiters = 64
		}
	}
	maxPendingBarriers := cfg.MaxPendingBarriers
	if maxPendingBarriers <= 0 {
		maxPendingBarriers = 64
	}
	maxIngBytes := cfg.MaxProposalQueueBytes
	if maxIngBytes <= 0 {
		maxIngBytes = defaultMaxProposalQueueBytes
	}

	engCfg := EngineConfig{
		Cluster:                  cfg.Cluster,
		LocalNodeID:              cfg.LocalNodeID,
		Incarnation:              cfg.Incarnation,
		RandSeed:                 seed,
		ElectionMinTicks:         elMin,
		ElectionMaxTicks:         elMax,
		HeartbeatTicks:           hb,
		RetryTicks:               retry,
		MaxEntriesPerBatch:       cfg.MaxEntriesPerBatch,
		MaxPendingWaiters:        maxPendingWaiters,
		MaxPendingBarriers:       maxPendingBarriers,
		ConsumerAttached:         cfg.Consumer != nil,
		ConsumerMode:             cfg.ConsumerMode,
		AllowNoConsumer:          cfg.AllowNoConsumer,
		ResolveWaitersOnApply:    cfg.ResolveWaitersOnApply,
		RequireLeaderNoopApplied: cfg.RequireLeaderNoopApplied,
		AutoSnapshotEnabled:      cfg.AutoSnapshotEnabled,
	}
	startAt := time.Now()
	eng, initEff, err := NewEngine(1, engCfg, cfg.Store)
	if err != nil {
		return nil, err
	}
	cfg.RPCTimeout = rpcTimeout

	stopCtx, stopCancel := context.WithCancel(context.Background())
	n := &Node{
		cfg:          cfg,
		store:        cfg.Store,
		caller:       cfg.Caller,
		ident:        cfg.Caller.Identity(),
		startAt:      startAt,
		controlCh:    make(chan controlMsg, ctrlCap),
		proposalCh:   make(chan *proposalReq, propCap),
		barrierCh:    make(chan *barrierReq, maxPendingBarriers),
		wakeCons:     make(chan struct{}, 1),
		stopCtx:      stopCtx,
		stopFunc:     stopCancel,
		doneCh:       make(chan struct{}),
		evSink:       cfg.EventSink,
		maxIngBytes:  maxIngBytes,
		consPausedCh: make(chan struct{}, 1),
		consResumeCh: make(chan struct{}, 1),
	}

	owner := &ownerRuntime{
		node:           n,
		eng:            eng,
		waiters:        make(map[uint64]chan ProposalResult),
		barrierWaiters: make(map[uint64]chan ReadBarrierResult),
		rpcSem:         make(chan struct{}, maxRPCs),
		rpcWG:          &n.rpcWG,
		stopCtx:        stopCtx,
		elTimer:        newStoppedTimer(),
		hbTimer:        newStoppedTimer(),
		retryTimer:     newStoppedTimer(),
	}

	owner.processEffects(initEff)
	n.wg.Add(1)
	go n.runOwner(owner)

	if cfg.Consumer != nil {
		n.wg.Add(1)
		go n.runConsumer(cfg.Consumer)
	}
	return n, nil
}

func newStoppedTimer() *time.Timer {
	t := time.NewTimer(time.Hour)
	if !t.Stop() {
		select {
		case <-t.C:
		default:
		}
	}
	return t
}

func resetTimerDuration(t *time.Timer, active *bool, d time.Duration) {
	if *active {
		if !t.Stop() {
			select {
			case <-t.C:
			default:
			}
		}
	}
	if d < time.Millisecond {
		d = time.Millisecond
	}
	t.Reset(d)
	*active = true
}

func stopTimerClean(t *time.Timer, active *bool) {
	if *active {
		if !t.Stop() {
			select {
			case <-t.C:
			default:
			}
		}
		*active = false
	}
}

func (n *Node) nowMS() uint64 {
	d := time.Since(n.startAt)
	if d < 0 {
		return 1
	}
	return uint64(d.Milliseconds()) + 1
}

func (n *Node) runOwner(o *ownerRuntime) {
	defer func() {
		stopTimerClean(o.elTimer, &o.elActive)
		stopTimerClean(o.hbTimer, &o.hbActive)
		stopTimerClean(o.retryTimer, &o.retryActive)
		o.retryDue = 0
		eff := o.eng.Shutdown(n.nowMS())
		o.processEffects(eff)
		for {
			select {
			case p := <-n.proposalCh:
				p.handlerOnce.Do(func() { p.releaseRef() })
			case b := <-n.barrierCh:
				b.mu.Lock()
				if b.phase == admQueued {
					b.phase = admRejectedBeforeAdmission
					b.mu.Unlock()
					b.reply <- barrierAdmission{
						admitted: false,
						err:      model.NewError(model.ErrVersionUnavailable, model.CategoryAvailability, "read_barrier", "node shutting down before barrier admission"),
					}
				} else {
					b.mu.Unlock()
				}
			default:
				n.wg.Done()
				return
			}
		}
	}()

	for {
		// Priority drain control plane (inbound RPCs, responses, consumer acks, status) before proposals/timers.
		select {
		case fn := <-n.controlCh:
			fn(o)
			continue
		case <-n.stopCtx.Done():
			return
		default:
		}

		select {
		case <-n.stopCtx.Done():
			return
		case fn := <-n.controlCh:
			fn(o)
		case <-o.elTimer.C:
			o.elActive = false
			o.processEffects(o.eng.Tick(n.nowMS()))
		case <-o.hbTimer.C:
			o.hbActive = false
			o.processEffects(o.eng.HandleHeartbeatTimer(n.nowMS()))
		case <-o.retryTimer.C:
			o.retryActive = false
			o.retryDue = 0
			o.processEffects(o.eng.Tick(n.nowMS()))
		case p := <-n.proposalCh:
			o.handleProposal(p)
		case b := <-n.barrierCh:
			o.handleBarrier(b)
		}
	}
}

func (o *ownerRuntime) handleProposal(p *proposalReq) {
	defer p.handlerOnce.Do(func() { p.releaseRef() })

	p.mu.Lock()
	if p.phase != admQueued {
		p.mu.Unlock()
		p.reply <- proposalAdmission{
			admitted: false,
			err:      model.NewError(model.ErrCanceled, model.CategoryCanceled, "proposal", "canceled prior to owner admission"),
		}
		return
	}
	p.phase = admAdmissionStarted
	p.mu.Unlock()

	now := o.node.nowMS()
	tok, wid, appendAttempted, eff, err := o.eng.ProposeTracked(now, p.cmdBytes, p.wait)
	if err != nil {
		o.processEffects(eff)
		p.mu.Lock()
		if !appendAttempted {
			p.phase = admRejectedBeforeAdmission
			p.mu.Unlock()
			p.reply <- proposalAdmission{admitted: false, err: err}
			return
		}
		p.phase = admUnknownOnAppendErr
		p.mu.Unlock()
		p.reply <- proposalAdmission{
			admitted: true,
			err:      model.WrapError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "proposal", "uncertain append failure during admission", err),
		}
		return
	}

	var ch chan ProposalResult
	if p.wait && wid != 0 {
		ch = make(chan ProposalResult, 1)
		o.waiters[wid] = ch
	}
	p.mu.Lock()
	p.phase = admAdmitted
	p.mu.Unlock()
	o.processEffects(eff)
	p.reply <- proposalAdmission{admitted: true, tok: tok, waitCh: ch}
}

func (o *ownerRuntime) handleBarrier(b *barrierReq) {
	b.mu.Lock()
	if b.phase != admQueued {
		b.mu.Unlock()
		b.reply <- barrierAdmission{
			admitted: false,
			err:      model.NewError(model.ErrCanceled, model.CategoryCanceled, "read_barrier", "canceled prior to owner admission"),
		}
		return
	}
	if b.ctx != nil && b.ctx.Err() != nil {
		b.phase = admRejectedBeforeAdmission
		b.mu.Unlock()
		b.reply <- barrierAdmission{
			admitted: false,
			err:      model.WrapError(model.ErrCanceled, model.CategoryCanceled, "read_barrier", "context canceled before owner barrier admission", b.ctx.Err()),
		}
		return
	}
	b.phase = admAdmissionStarted
	b.mu.Unlock()

	now := o.node.nowMS()
	tok, wid, appendAttempted, eff, err := o.eng.ProposeReadBarrier(now, b.minVersion)
	if err != nil {
		o.processEffects(eff)
		b.mu.Lock()
		if !appendAttempted {
			b.phase = admRejectedBeforeAdmission
			b.mu.Unlock()
			b.reply <- barrierAdmission{admitted: false, err: err}
			return
		}
		b.phase = admUnknownOnAppendErr
		b.mu.Unlock()
		b.reply <- barrierAdmission{
			admitted: true,
			err:      model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "read_barrier", "append failed during read barrier admission", err),
		}
		return
	}

	ch := make(chan ReadBarrierResult, 1)
	o.barrierWaiters[wid] = ch
	b.mu.Lock()
	b.phase = admAdmitted
	b.mu.Unlock()
	o.processEffects(eff)
	b.reply <- barrierAdmission{admitted: true, tok: tok, waitCh: ch}
}

func (o *ownerRuntime) processEffects(eff Effects) {
	if len(eff.Events) > 0 {
		o.node.appendEvents(eff.Events)
	}
	for _, rw := range eff.ResolvedWaiters {
		if ch, ok := o.waiters[rw.WaiterID]; ok {
			delete(o.waiters, rw.WaiterID)
			ch <- rw.Result
		}
	}
	for _, rb := range eff.ResolvedBarriers {
		if ch, ok := o.barrierWaiters[rb.WaiterID]; ok {
			delete(o.barrierWaiters, rb.WaiterID)
			ch <- rb.Result
		}
	}
	if eff.WakeConsumer {
		select {
		case o.node.wakeCons <- struct{}{}:
		default:
		}
	}

	now := o.node.nowMS()
	if eff.NewElectionTimer != nil {
		o.elDeadline = eff.NewElectionTimer.Deadline
		var d time.Duration
		if o.elDeadline > now {
			d = time.Duration(o.elDeadline-now) * time.Millisecond
		}
		resetTimerDuration(o.elTimer, &o.elActive, d)
	}
	if eff.NewHeartbeatDue != nil {
		var d time.Duration
		if *eff.NewHeartbeatDue > now {
			d = time.Duration(*eff.NewHeartbeatDue-now) * time.Millisecond
		}
		resetTimerDuration(o.hbTimer, &o.hbActive, d)
	}
	if eff.CancelLeader {
		stopTimerClean(o.hbTimer, &o.hbActive)
	}

	// Synchronize retry wakeup timer cleanly against earliest backoff deadline on peers.
	st := o.eng.Status(now)
	if st.Role != RoleLeader {
		stopTimerClean(o.hbTimer, &o.hbActive)
		if !o.elActive && o.elDeadline > 0 && st.Healthy {
			var d time.Duration
			if o.elDeadline > now {
				d = time.Duration(o.elDeadline-now) * time.Millisecond
			}
			resetTimerDuration(o.elTimer, &o.elActive, d)
		}
	}
	var earliestRetry uint64
	for _, ps := range st.Peers {
		if ps.RetryDue > 0 && !ps.Inflight && !ps.Contradicted {
			if earliestRetry == 0 || ps.RetryDue < earliestRetry {
				earliestRetry = ps.RetryDue
			}
		}
	}
	if earliestRetry > 0 && (earliestRetry != o.retryDue || !o.retryActive) {
		o.retryDue = earliestRetry
		var d time.Duration
		if earliestRetry > now {
			d = time.Duration(earliestRetry-now) * time.Millisecond
		}
		resetTimerDuration(o.retryTimer, &o.retryActive, d)
	} else if earliestRetry == 0 && (o.retryDue > 0 || o.retryActive) {
		stopTimerClean(o.retryTimer, &o.retryActive)
		o.retryDue = 0
	}

	var satRPCs []OutboundRPC
	for _, rpc := range eff.SendRPCs {
		if !o.dispatchOutbound(rpc) && o.stopCtx.Err() == nil {
			satRPCs = append(satRPCs, rpc)
		}
	}
	for _, r := range satRPCs {
		// Semaphore saturated: clear inflight bit cleanly and arm retry backoff instead of stranding peer.
		satEff := o.applyRPCResult(o.node.nowMS(), r, transport.CallResult{}, errOutboundRPCSaturated)
		satEff.SendRPCs = nil
		o.processEffects(satEff)
	}
	for _, trig := range eff.SendSnapshots {
		o.dispatchAutoSnapshot(trig)
	}
}

func (o *ownerRuntime) dispatchAutoSnapshot(trig OutboundSnapshotTrigger) {
	if o.stopCtx.Err() != nil {
		return
	}
	select {
	case o.rpcSem <- struct{}{}:
	default:
		clearEff := o.eng.ClearSnapshotAttempt(o.node.nowMS(), trig.TargetPeer, trig.AttemptID, trig.LeaderGen, errOutboundRPCSaturated)
		clearEff.SendSnapshots = nil
		o.processEffects(clearEff)
		return
	}
	o.rpcWG.Add(1)
	go func(t OutboundSnapshotTrigger) {
		defer func() {
			<-o.rpcSem
			o.rpcWG.Done()
		}()
		ctx, cancel := context.WithTimeout(o.stopCtx, 15*time.Second)
		_, err := o.node.SendSnapshotToPeer(ctx, t.TargetPeer, o.node.cfg.SnapshotChunkBytes)
		cancel()
		o.node.submitControl(func(inner *ownerRuntime) {
			eff := inner.eng.ClearSnapshotAttempt(inner.node.nowMS(), t.TargetPeer, t.AttemptID, t.LeaderGen, err)
			inner.processEffects(eff)
		})
	}(trig)
}

func (o *ownerRuntime) applyRPCResult(now uint64, r OutboundRPC, res transport.CallResult, err error) Effects {
	switch r.Method {
	case wire.MethodRequestVote:
		var vr wire.RequestVoteResponse
		if err == nil && res.Payload.VoteResp != nil {
			vr = *res.Payload.VoteResp
		}
		return o.eng.HandleVoteResponse(now, r.TargetPeer, r.Caller, *r.Payload.VoteReq, vr, err)
	case wire.MethodAppendEntries:
		var ar wire.AppendEntriesResponse
		if err == nil && res.Payload.AppendResp != nil {
			ar = *res.Payload.AppendResp
		}
		return o.eng.HandleAppendResponse(now, r.TargetPeer, r.AttemptID, r.Caller, *r.Payload.AppendReq, ar, err)
	default:
		return Effects{}
	}
}

func (o *ownerRuntime) dispatchOutbound(rpc OutboundRPC) bool {
	if o.stopCtx.Err() != nil {
		return false
	}
	select {
	case o.rpcSem <- struct{}{}:
	default:
		return false
	}
	o.rpcWG.Add(1)
	go func(r OutboundRPC) {
		defer func() {
			<-o.rpcSem
			o.rpcWG.Done()
		}()
		ctx, cancel := context.WithTimeout(o.stopCtx, o.node.cfg.RPCTimeout)
		defer cancel()

		res, err := o.node.caller.Call(ctx, r.TargetPeer, r.Caller, r.Method, r.Payload)
		o.node.submitControl(func(inner *ownerRuntime) {
			eff := inner.applyRPCResult(inner.node.nowMS(), r, res, err)
			inner.processEffects(eff)
		})
	}(rpc)
	return true
}

func (n *Node) submitControl(fn controlMsg) bool {
	if n.stopCtx.Err() != nil {
		return false
	}
	select {
	case n.controlCh <- fn:
		return true
	case <-n.stopCtx.Done():
		return false
	}
}

func (n *Node) runConsumer(cons CommitConsumer) {
	defer func() {
		n.consStopped.Store(true)
		n.wg.Done()
	}()
	rc, hasResultCons := cons.(ResultCommitConsumer)
	for {
		n.checkConsumerPause()
		rec, ok := n.popNextCommitRecord()
		if !ok {
			select {
			case <-n.stopCtx.Done():
				return
			case <-n.wakeCons:
				continue
			}
		}
		var ack CommitAck
		if hasResultCons {
			ack = rc.ConsumeCommittedResult(rec, rec.CommitWatermark)
			if ack.ApplyGen == 0 {
				ack.ApplyGen = rec.ApplyGen
			}
		} else {
			cerr := cons.ConsumeCommitted(rec)
			ack = CommitAck{
				Incarnation:    rec.Incarnation,
				ApplyGen:       rec.ApplyGen,
				Index:          rec.Index,
				Term:           rec.Term,
				PayloadSHA256:  rec.PayloadSHA256,
				AppliedVersion: rec.Index,
				Err:            cerr,
			}
		}
		ackErr := n.ackCommitAck(ack)
		if ack.Err != nil || ackErr != nil {
			// Halt consumer worker cleanly per invariant without stopping Raft heartbeats/elections.
			return
		}
		if n.cfg.OnAppliedBoundary != nil {
			n.cfg.OnAppliedBoundary(ack.Incarnation, ack.Index)
		}
	}
}

func (n *Node) checkConsumerPause() {
	n.consPauseMu.Lock()
	paused := n.consPauseReq
	n.consPauseMu.Unlock()
	if !paused {
		return
	}
	select {
	case n.consPausedCh <- struct{}{}:
	default:
	}
	select {
	case <-n.consResumeCh:
	case <-n.stopCtx.Done():
	}
}

func (n *Node) quiesceConsumer(ctx context.Context) error {
	if n.consStopped.Load() {
		return model.NewError(model.ErrPoisoned, model.CategoryStorage, "consumer", "consumer already halted")
	}
	// Drain any stale token.
	select {
	case <-n.consPausedCh:
	default:
	}
	select {
	case <-n.consResumeCh:
	default:
	}
	n.consPauseMu.Lock()
	n.consPauseReq = true
	n.consPauseMu.Unlock()
	select {
	case n.wakeCons <- struct{}{}:
	default:
	}
	for {
		if n.consStopped.Load() {
			n.consPauseMu.Lock()
			n.consPauseReq = false
			n.consPauseMu.Unlock()
			return model.NewError(model.ErrPoisoned, model.CategoryStorage, "consumer", "consumer halted during quiesce")
		}
		select {
		case <-n.consPausedCh:
			return nil
		case <-n.stopCtx.Done():
			n.consPauseMu.Lock()
			n.consPauseReq = false
			n.consPauseMu.Unlock()
			return context.Canceled
		case <-ctx.Done():
			n.consPauseMu.Lock()
			n.consPauseReq = false
			n.consPauseMu.Unlock()
			select {
			case n.consResumeCh <- struct{}{}:
			default:
			}
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
}

func (n *Node) resumeConsumer() {
	n.consPauseMu.Lock()
	n.consPauseReq = false
	n.consPauseMu.Unlock()
	select {
	case n.consResumeCh <- struct{}{}:
	default:
	}
	select {
	case n.wakeCons <- struct{}{}:
	default:
	}
}

func (n *Node) popNextCommitRecord() (CommitRecord, bool) {
	type res struct {
		rec CommitRecord
		ok  bool
	}
	ch := make(chan res, 1)
	if !n.submitControl(func(o *ownerRuntime) {
		r, ok := o.eng.PopNextCommitRecord()
		if ok && o.eng.cfg.ResolveWaitersOnApply {
			var eff Effects
			o.eng.emitDiag(&eff, o.node.nowMS(), DiagApplyAuthorized, r.Term, r.Index, "",
				hex.EncodeToString(r.PayloadSHA256[:8]), r.Kind.String())
			o.processEffects(eff)
		}
		ch <- res{rec: r, ok: ok}
	}) {
		return CommitRecord{}, false
	}
	select {
	case out := <-ch:
		return out.rec, out.ok
	case <-n.stopCtx.Done():
		return CommitRecord{}, false
	}
}

func (n *Node) ackCommitAck(ack CommitAck) error {
	ch := make(chan error, 1)
	if !n.submitControl(func(o *ownerRuntime) {
		eff, err := o.eng.AckCommitWithResult(o.node.nowMS(), ack)
		o.processEffects(eff)
		ch <- err
	}) {
		return context.Canceled
	}
	select {
	case err := <-ch:
		return err
	case <-n.stopCtx.Done():
		return context.Canceled
	}
}

// HandlePeerRequest implements transport.PeerHandler cleanly outside the owner lock,
// short-circuiting Probe and unsupported InstallSnapshot without mutating Raft terms.
func (n *Node) HandlePeerRequest(ctx context.Context, req transport.InboundRequest) (transport.OutboundReply, error) {
	if req.ClusterID != n.cfg.Cluster.ClusterID || req.SourceNodeID == n.cfg.LocalNodeID {
		return transport.OutboundReply{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "inbound",
			"cluster or peer identity mismatch")
	}
	switch req.Method {
	case wire.MethodProbe:
		var ch []byte
		if req.Payload.ProbeReq != nil {
			ch = bytes.Clone(req.Payload.ProbeReq.Challenge)
		}
		return transport.OutboundReply{
			Status:  wire.StatusOK,
			Payload: wire.Payload{ProbeResp: &wire.ProbeResponse{Challenge: ch}},
		}, nil
	case wire.MethodInstallSnapshot:
		return n.handleInstallSnapshot(ctx, req)
	case wire.MethodRequestVote, wire.MethodAppendEntries:
	default:
		return transport.OutboundReply{Status: wire.StatusUnsupportedCapability}, nil
	}

	if n.stopCtx.Err() != nil {
		return transport.OutboundReply{Status: wire.StatusShuttingDown}, nil
	}

	type rpcReply struct {
		reply transport.OutboundReply
		err   error
	}
	replyCh := make(chan rpcReply, 1)
	msg := func(o *ownerRuntime) {
		now := o.node.nowMS()
		switch req.Method {
		case wire.MethodRequestVote:
			if req.Payload.VoteReq == nil {
				replyCh <- rpcReply{err: model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "payload", "missing RequestVoteReq")}
				return
			}
			resp, eff, err := o.eng.HandleRequestVote(now, req.SourceNodeID, *req.Payload.VoteReq)
			o.processEffects(eff)
			if err != nil {
				replyCh <- rpcReply{reply: transport.OutboundReply{Status: wire.StatusInternalFailure}}
				return
			}
			replyCh <- rpcReply{reply: transport.OutboundReply{Status: wire.StatusOK, Payload: wire.Payload{VoteResp: &resp}}}

		case wire.MethodAppendEntries:
			if req.Payload.AppendReq == nil {
				replyCh <- rpcReply{err: model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "payload", "missing AppendReq")}
				return
			}
			resp, eff, err := o.eng.HandleAppendEntries(now, req.SourceNodeID, *req.Payload.AppendReq)
			o.processEffects(eff)
			if err != nil {
				replyCh <- rpcReply{reply: transport.OutboundReply{Status: wire.StatusInternalFailure}}
				return
			}
			replyCh <- rpcReply{reply: transport.OutboundReply{Status: wire.StatusOK, Payload: wire.Payload{AppendResp: &resp}}}
		}
	}

	// Reject excess concurrent arrivals before entering owner (preserves durable term isolation).
	select {
	case n.controlCh <- msg:
	case <-n.stopCtx.Done():
		return transport.OutboundReply{Status: wire.StatusShuttingDown}, nil
	case <-ctx.Done():
		return transport.OutboundReply{Status: wire.StatusReceiverDeadline}, nil
	default:
		return transport.OutboundReply{Status: wire.StatusOverloaded}, nil
	}

	select {
	case out := <-replyCh:
		return out.reply, out.err
	case <-n.stopCtx.Done():
		return transport.OutboundReply{Status: wire.StatusShuttingDown}, nil
	case <-ctx.Done():
		return transport.OutboundReply{}, ctx.Err()
	}
}

func (n *Node) reserveIngress(nbytes int) error {
	n.ingMu.Lock()
	defer n.ingMu.Unlock()
	if n.ingBytes > n.maxIngBytes || nbytes > n.maxIngBytes-n.ingBytes {
		return model.FormatCodedError(model.ErrOverload, model.CategoryBackpressure, "ingress.bytes",
			"proposal ingress buffer budget %d bytes reached (active=%d request=%d)", n.maxIngBytes, n.ingBytes, nbytes)
	}
	n.ingActive++
	n.ingBytes += nbytes
	return nil
}

func (n *Node) releaseIngress(nbytes int) {
	n.ingMu.Lock()
	defer n.ingMu.Unlock()
	if n.ingActive > 0 {
		n.ingActive--
	}
	n.ingBytes -= nbytes
	if n.ingBytes < 0 {
		n.ingBytes = 0
	}
}

// IngressUsage returns current live active proposal reservations and retained ingress bytes.
func (n *Node) IngressUsage() (active int, bytesUsed int) {
	n.ingMu.Lock()
	defer n.ingMu.Unlock()
	return n.ingActive, n.ingBytes
}

// Propose submits canonical user transaction bytes onto a running Node with exact admission vs ambiguity arbitration.
func (n *Node) Propose(ctx context.Context, cmdBytes []byte, wait bool) (ProposalResult, error) {
	if n.stopCtx.Err() != nil {
		err := model.NewError(model.ErrNotLeader, model.CategoryLeadership, "node", "node is shutting down before admission")
		return ProposalResult{Admitted: false, Outcome: ProposalPreAdmissionDenied, Err: err}, err
	}
	maxCmd := n.cfg.Cluster.Limits.MaxCommandBytes
	if maxCmd > 0 && len(cmdBytes) > maxCmd {
		err := model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "command",
			"command length %d exceeds limit %d", len(cmdBytes), maxCmd)
		return ProposalResult{Admitted: false, Outcome: ProposalPreAdmissionDenied, Err: err}, err
	}
	reqBytes := len(cmdBytes)
	if err := n.reserveIngress(reqBytes); err != nil {
		return ProposalResult{Admitted: false, Outcome: ProposalPreAdmissionDenied, Err: err}, err
	}

	owned := bytes.Clone(cmdBytes)
	req := &proposalReq{
		cmdBytes: owned,
		bytesLen: reqBytes,
		wait:     wait,
		phase:    admQueued,
		reply:    make(chan proposalAdmission, 1),
	}
	req.refs.Store(2)
	req.releaseFn = func() { n.releaseIngress(reqBytes) }
	releaseCaller := func() {
		req.callerOnce.Do(func() { req.releaseRef() })
	}
	defer releaseCaller()

	select {
	case n.proposalCh <- req:
	case <-n.stopCtx.Done():
		err := model.NewError(model.ErrNotLeader, model.CategoryLeadership, "node", "node is shutting down before queue dispatch")
		req.handlerOnce.Do(func() { req.releaseRef() })
		return ProposalResult{Admitted: false, Outcome: ProposalPreAdmissionDenied, Err: err}, err
	case <-ctx.Done():
		err := model.WrapError(model.ErrCanceled, model.CategoryCanceled, "proposal", "canceled before queue dispatch", ctx.Err())
		req.handlerOnce.Do(func() { req.releaseRef() })
		return ProposalResult{Admitted: false, Outcome: ProposalPreAdmissionDenied, Err: err}, err
	default:
		err := model.NewError(model.ErrOverload, model.CategoryBackpressure, "proposals",
			"proposal admission queue saturated")
		req.handlerOnce.Do(func() { req.releaseRef() })
		return ProposalResult{Admitted: false, Outcome: ProposalPreAdmissionDenied, Err: err}, err
	}

	var adm proposalAdmission
	select {
	case adm = <-req.reply:
	case <-n.stopCtx.Done():
		req.mu.Lock()
		if req.phase == admQueued {
			req.phase = admRejectedBeforeAdmission
			req.mu.Unlock()
			err := model.NewError(model.ErrNotLeader, model.CategoryLeadership, "node", "node shut down before admission")
			return ProposalResult{Admitted: false, Outcome: ProposalPreAdmissionDenied, Err: err}, err
		}
		req.mu.Unlock()
		err := model.NewError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "proposal",
			"node shut down during proposal admission")
		return ProposalResult{Admitted: true, Outcome: ProposalUnknown, Err: err}, err
	case <-ctx.Done():
		req.mu.Lock()
		switch req.phase {
		case admQueued:
			req.phase = admRejectedBeforeAdmission
			req.mu.Unlock()
			err := model.WrapError(model.ErrCanceled, model.CategoryCanceled, "proposal",
				"canceled prior to owner admission dispatch", ctx.Err())
			return ProposalResult{Admitted: false, Outcome: ProposalPreAdmissionDenied, Err: err}, err
		case admRejectedBeforeAdmission:
			req.mu.Unlock()
			admLate := <-req.reply
			return ProposalResult{Admitted: false, Outcome: ProposalPreAdmissionDenied, Err: admLate.err}, admLate.err
		}
		req.mu.Unlock()
		_ = n.submitControl(func(o *ownerRuntime) {
			select {
			case admLate := <-req.reply:
				if admLate.waitCh != nil {
					for wid, wch := range o.waiters {
						if wch == admLate.waitCh {
							o.processEffects(o.eng.CancelWaiter(wid, ctx.Err()))
							break
						}
					}
				}
			default:
			}
		})
		err := model.WrapError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "proposal",
			"deadline or cancellation raced after admission started", ctx.Err())
		return ProposalResult{Admitted: true, Outcome: ProposalUnknown, Err: err}, err
	}

	if adm.err != nil {
		outcome := ProposalPreAdmissionDenied
		if adm.admitted {
			outcome = ProposalUnknown
		}
		return ProposalResult{Token: adm.tok, Admitted: adm.admitted, Outcome: outcome, Err: adm.err}, adm.err
	}
	if !wait || adm.waitCh == nil {
		return ProposalResult{Token: adm.tok, Admitted: true}, nil
	}

	select {
	case res := <-adm.waitCh:
		res.Admitted = true
		return res, res.Err
	case <-n.stopCtx.Done():
		select {
		case res := <-adm.waitCh:
			res.Admitted = true
			return res, res.Err
		default:
		}
		err := model.NewError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "proposal", "node shutting down")
		return ProposalResult{Token: adm.tok, Admitted: true, Outcome: ProposalUnknown, Err: err}, err
	case <-ctx.Done():
		select {
		case res := <-adm.waitCh:
			res.Admitted = true
			return res, res.Err
		default:
		}
		_ = n.submitControl(func(o *ownerRuntime) {
			for wid, wch := range o.waiters {
				if wch == adm.waitCh {
					o.processEffects(o.eng.CancelWaiter(wid, ctx.Err()))
					break
				}
			}
		})
		err := model.WrapError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "proposal",
			"deadline expired or caller disconnected after log admission", ctx.Err())
		return ProposalResult{Token: adm.tok, Admitted: true, Outcome: ProposalUnknown, Err: err}, err
	}
}

// ProposeReadBarrier submits a fresh empty internal no-op barrier request to the single Raft owner
// and waits for one owner-serialized terminal authorization at exact barrier index B.
// Cancellation after admission cleans up only local waiter state and never deletes committed entries.
func (n *Node) ProposeReadBarrier(ctx context.Context, minVersion uint64) (ReadBarrierResult, error) {
	if n.stopCtx.Err() != nil {
		err := model.NewError(model.ErrVersionUnavailable, model.CategoryAvailability, "node", "node is shutting down before read barrier admission")
		return ReadBarrierResult{Admitted: false, Authorized: false, Err: err}, err
	}
	if ctx.Err() != nil {
		err := model.WrapError(model.ErrCanceled, model.CategoryCanceled, "read_barrier", "canceled before queue dispatch", ctx.Err())
		return ReadBarrierResult{Admitted: false, Authorized: false, Err: err}, err
	}

	req := &barrierReq{
		minVersion: minVersion,
		ctx:        ctx,
		phase:      admQueued,
		reply:      make(chan barrierAdmission, 1),
	}

	select {
	case n.barrierCh <- req:
	case <-n.stopCtx.Done():
		err := model.NewError(model.ErrVersionUnavailable, model.CategoryAvailability, "node", "node is shutting down before read barrier dispatch")
		return ReadBarrierResult{Admitted: false, Authorized: false, Err: err}, err
	case <-ctx.Done():
		err := model.WrapError(model.ErrCanceled, model.CategoryCanceled, "read_barrier", "canceled before read barrier queue dispatch", ctx.Err())
		return ReadBarrierResult{Admitted: false, Authorized: false, Err: err}, err
	default:
		err := model.NewError(model.ErrOverload, model.CategoryBackpressure, "read_barriers",
			"strong read barrier admission queue saturated")
		return ReadBarrierResult{Admitted: false, Authorized: false, Err: err}, err
	}

	var adm barrierAdmission
	select {
	case adm = <-req.reply:
	case <-n.stopCtx.Done():
		req.mu.Lock()
		if req.phase == admQueued {
			req.phase = admRejectedBeforeAdmission
			req.mu.Unlock()
			err := model.NewError(model.ErrVersionUnavailable, model.CategoryAvailability, "node", "node shut down before read barrier admission")
			return ReadBarrierResult{Admitted: false, Authorized: false, Err: err}, err
		}
		req.mu.Unlock()
		err := model.NewError(model.ErrVersionUnavailable, model.CategoryAvailability, "read_barrier", "node shut down during read barrier admission")
		return ReadBarrierResult{Admitted: true, Authorized: false, Err: err}, err
	case <-ctx.Done():
		req.mu.Lock()
		switch req.phase {
		case admQueued:
			req.phase = admRejectedBeforeAdmission
			req.mu.Unlock()
			err := model.WrapError(model.ErrCanceled, model.CategoryCanceled, "read_barrier", "canceled prior to owner barrier admission", ctx.Err())
			return ReadBarrierResult{Admitted: false, Authorized: false, Err: err}, err
		case admRejectedBeforeAdmission:
			req.mu.Unlock()
			admLate := <-req.reply
			return ReadBarrierResult{Admitted: false, Authorized: false, Err: admLate.err}, admLate.err
		}
		req.mu.Unlock()
		_ = n.submitControl(func(o *ownerRuntime) {
			select {
			case admLate := <-req.reply:
				if admLate.waitCh != nil {
					for wid, wch := range o.barrierWaiters {
						if wch == admLate.waitCh {
							o.processEffects(o.eng.CancelBarrierWaiter(wid, ctx.Err()))
							break
						}
					}
				}
			default:
			}
		})
		err := model.WrapError(model.ErrCanceled, model.CategoryCanceled, "read_barrier", "deadline or cancellation raced with barrier admission", ctx.Err())
		return ReadBarrierResult{Admitted: true, Authorized: false, Err: err}, err
	}

	if adm.err != nil {
		return ReadBarrierResult{Token: adm.tok, Admitted: adm.admitted, Authorized: false, Err: adm.err}, adm.err
	}

	select {
	case res := <-adm.waitCh:
		return res, res.Err
	case <-n.stopCtx.Done():
		select {
		case res := <-adm.waitCh:
			return res, res.Err
		default:
		}
		err := model.NewError(model.ErrVersionUnavailable, model.CategoryAvailability, "read_barrier", "node shutting down before barrier authorized")
		return ReadBarrierResult{Token: adm.tok, Admitted: true, Authorized: false, Err: err}, err
	case <-ctx.Done():
		select {
		case res := <-adm.waitCh:
			return res, res.Err
		default:
		}
		_ = n.submitControl(func(o *ownerRuntime) {
			for wid, wch := range o.barrierWaiters {
				if wch == adm.waitCh {
					o.processEffects(o.eng.CancelBarrierWaiter(wid, ctx.Err()))
					break
				}
			}
		})
		err := model.WrapError(model.ErrCanceled, model.CategoryCanceled, "read_barrier", "deadline expired or caller canceled awaiting barrier", ctx.Err())
		return ReadBarrierResult{Token: adm.tok, Admitted: true, Authorized: false, Err: err}, err
	}
}

// Status queries an owner-synchronized immutable snapshot of consensus runtime state.
func (n *Node) Status(ctx context.Context) (EngineStatus, error) {
	ch := make(chan EngineStatus, 1)
	msg := func(o *ownerRuntime) {
		ch <- o.eng.Status(o.node.nowMS())
	}
	select {
	case n.controlCh <- msg:
	case <-n.stopCtx.Done():
		return EngineStatus{}, errors.New("node closed")
	case <-ctx.Done():
		return EngineStatus{}, ctx.Err()
	}
	select {
	case st := <-ch:
		return st, nil
	case <-n.stopCtx.Done():
		return EngineStatus{}, errors.New("node closed")
	case <-ctx.Done():
		return EngineStatus{}, ctx.Err()
	}
}

func (n *Node) appendEvents(evs []DiagEvent) {
	n.evMu.Lock()
	n.evRing = append(n.evRing, evs...)
	if len(n.evRing) > defaultDiagRingCap {
		n.evRing = append([]DiagEvent(nil), n.evRing[len(n.evRing)-defaultDiagRingCap:]...)
	}
	sink := n.evSink
	n.evMu.Unlock()
	if sink != nil {
		for _, ev := range evs {
			sink(ev)
		}
	}
}

// RecentEvents returns a bounded copy of emitted structured diagnostic events.
func (n *Node) RecentEvents() []DiagEvent {
	n.evMu.Lock()
	defer n.evMu.Unlock()
	out := make([]DiagEvent, len(n.evRing))
	copy(out, n.evRing)
	return out
}

// StoreSummary exposes safe read-only storage identity digests and generation metadata.
func (n *Node) StoreSummary() (idDigest, voterDigest [32]byte, gen uint64) {
	return n.store.IdentityDigest(), n.store.VoterSetDigest(), n.store.Generation()
}

// Close cancels all timers/workers and blocks until owner, consumer, and outbound RPC workers exit.
// If ctx expires before exit completes, Close returns ctx.Err() and subsequent Close calls resume waiting.
func (n *Node) Close(ctx context.Context) error {
	n.stopOnce.Do(func() {
		n.stopFunc()
	})
	n.waitOnce.Do(func() {
		go func() {
			n.wg.Wait()
			n.rpcWG.Wait()
			if n.cfg.SnapshotCoord != nil {
				n.cfg.SnapshotCoord.AbortAllStaging()
			}
			close(n.doneCh)
		}()
	})
	select {
	case <-n.doneCh:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
