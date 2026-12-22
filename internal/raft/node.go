package raft

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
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
	defaultControlQueueSize  = 256
	defaultProposalQueueSize = 128
	defaultMaxOutboundRPCs   = 32
	defaultDiagRingCap       = 512
)

// NodeConfig configures a single-owner concurrent Raft Node runtime.
type NodeConfig struct {
	Cluster            config.ClusterConfig
	LocalNodeID        string
	Incarnation        uint64
	Store              *raftstore.Store
	Caller             transport.PeerCaller
	Consumer           CommitConsumer
	ConsumerMode       string
	AllowNoConsumer    bool
	RandSeed           uint64
	ElectionMinMS      uint64
	ElectionMaxMS      uint64
	HeartbeatMS        uint64
	RetryMS            uint64
	RPCTimeout         time.Duration
	MaxEntriesPerBatch int
	MaxOutboundRPCs    int
	ControlQueueSize   int
	ProposalQueueSize  int
	EventSink          func(DiagEvent)
}

type controlMsg func(o *ownerRuntime)

type proposalReq struct {
	cmdBytes  []byte
	wait      bool
	cancelled *atomic.Bool
	reply     chan proposalAdmission
}

type proposalAdmission struct {
	tok    ProposalToken
	waitCh <-chan ProposalResult
	err    error
}

type ownerRuntime struct {
	node        *Node
	eng         *Engine
	waiters     map[uint64]chan ProposalResult
	rpcSem      chan struct{}
	rpcWG       *sync.WaitGroup
	stopCtx     context.Context
	elTimer     *time.Timer
	elActive    bool
	hbTimer     *time.Timer
	hbActive    bool
	retryTimer  *time.Timer
	retryActive bool
	retryDue    uint64
	elDeadline  uint64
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
	proposalCh chan proposalReq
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

	engCfg := EngineConfig{
		Cluster:            cfg.Cluster,
		LocalNodeID:        cfg.LocalNodeID,
		Incarnation:        cfg.Incarnation,
		RandSeed:           seed,
		ElectionMinTicks:   elMin,
		ElectionMaxTicks:   elMax,
		HeartbeatTicks:     hb,
		RetryTicks:         retry,
		MaxEntriesPerBatch: cfg.MaxEntriesPerBatch,
		ConsumerAttached:   cfg.Consumer != nil,
		ConsumerMode:       cfg.ConsumerMode,
		AllowNoConsumer:    cfg.AllowNoConsumer,
	}
	startAt := time.Now()
	eng, initEff, err := NewEngine(1, engCfg, cfg.Store)
	if err != nil {
		return nil, err
	}
	cfg.RPCTimeout = rpcTimeout

	stopCtx, stopCancel := context.WithCancel(context.Background())
	n := &Node{
		cfg:        cfg,
		store:      cfg.Store,
		caller:     cfg.Caller,
		ident:      cfg.Caller.Identity(),
		startAt:    startAt,
		controlCh:  make(chan controlMsg, ctrlCap),
		proposalCh: make(chan proposalReq, propCap),
		wakeCons:   make(chan struct{}, 1),
		stopCtx:    stopCtx,
		stopFunc:   stopCancel,
		doneCh:     make(chan struct{}),
		evSink:     cfg.EventSink,
	}

	owner := &ownerRuntime{
		node:       n,
		eng:        eng,
		waiters:    make(map[uint64]chan ProposalResult),
		rpcSem:     make(chan struct{}, maxRPCs),
		rpcWG:      &n.rpcWG,
		stopCtx:    stopCtx,
		elTimer:    newStoppedTimer(),
		hbTimer:    newStoppedTimer(),
		retryTimer: newStoppedTimer(),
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
		n.wg.Done()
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
		}
	}
}

func (o *ownerRuntime) handleProposal(p proposalReq) {
	if p.cancelled != nil && p.cancelled.Load() {
		p.reply <- proposalAdmission{err: context.Canceled}
		return
	}
	now := o.node.nowMS()
	tok, wid, eff, err := o.eng.Propose(now, p.cmdBytes, p.wait)
	if err != nil {
		o.processEffects(eff)
		p.reply <- proposalAdmission{err: err}
		return
	}
	var ch chan ProposalResult
	if p.wait && wid != 0 {
		ch = make(chan ProposalResult, 1)
		o.waiters[wid] = ch
	}
	o.processEffects(eff)
	p.reply <- proposalAdmission{tok: tok, waitCh: ch}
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
	defer n.wg.Done()
	for {
		rec, ok := n.popNextCommitRecord()
		if !ok {
			select {
			case <-n.stopCtx.Done():
				return
			case <-n.wakeCons:
				continue
			}
		}
		cerr := cons.ConsumeCommitted(rec)
		ackErr := n.ackCommit(rec.Incarnation, rec.Index, rec.Term, rec.PayloadSHA256, cerr)
		if cerr != nil || ackErr != nil {
			// Halt consumer worker cleanly per invariant without stopping Raft heartbeats/elections.
			return
		}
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

func (n *Node) ackCommit(incarnation, index, term uint64, digest [32]byte, consumeErr error) error {
	ch := make(chan error, 1)
	if !n.submitControl(func(o *ownerRuntime) {
		eff, err := o.eng.AckCommit(o.node.nowMS(), incarnation, index, term, digest, consumeErr)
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
		return transport.OutboundReply{Status: wire.StatusUnsupportedCapability}, nil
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

// Propose submits canonical user transaction bytes onto a running Node (primarily for internal tests/fixtures).
func (n *Node) Propose(ctx context.Context, cmdBytes []byte, wait bool) (ProposalResult, error) {
	if n.stopCtx.Err() != nil {
		return ProposalResult{}, model.NewError(model.ErrNotLeader, model.CategoryLeadership, "node", "node is shutting down")
	}
	owned := bytes.Clone(cmdBytes)
	cancelled := &atomic.Bool{}
	req := proposalReq{
		cmdBytes:  owned,
		wait:      wait,
		cancelled: cancelled,
		reply:     make(chan proposalAdmission, 1),
	}
	select {
	case n.proposalCh <- req:
	case <-n.stopCtx.Done():
		return ProposalResult{}, model.NewError(model.ErrNotLeader, model.CategoryLeadership, "node", "node is shutting down")
	case <-ctx.Done():
		return ProposalResult{}, ctx.Err()
	default:
		return ProposalResult{}, model.NewError(model.ErrOverload, model.CategoryBackpressure, "proposals",
			"proposal admission queue saturated")
	}

	var adm proposalAdmission
	select {
	case adm = <-req.reply:
	case <-n.stopCtx.Done():
		cancelled.Store(true)
		return ProposalResult{}, model.NewError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "proposal",
			"node shut down during proposal admission")
	case <-ctx.Done():
		cancelled.Store(true)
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
		return ProposalResult{}, ctx.Err()
	}
	if adm.err != nil {
		return ProposalResult{}, adm.err
	}
	if !wait || adm.waitCh == nil {
		return ProposalResult{Token: adm.tok}, nil
	}

	select {
	case res := <-adm.waitCh:
		return res, res.Err
	case <-n.stopCtx.Done():
		return ProposalResult{Token: adm.tok, Outcome: ProposalUnknown, Err: model.NewError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "proposal", "node shutting down")}, nil
	case <-ctx.Done():
		// Notify owner to unregister waiter safely without deleting durable log entry.
		_ = n.submitControl(func(o *ownerRuntime) {
			for wid, wch := range o.waiters {
				if wch == adm.waitCh {
					o.processEffects(o.eng.CancelWaiter(wid, ctx.Err()))
					break
				}
			}
		})
		return ProposalResult{Token: adm.tok, Outcome: ProposalUnknown, Err: ctx.Err()}, ctx.Err()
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
