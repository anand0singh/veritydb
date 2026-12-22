package sim

import (
	"bytes"
	"container/heap"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"sort"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/transport"
	"veritydb/internal/transport/wire"
)

// EventPhase determines deterministic tie-break order at identical logical ticks.
type EventPhase uint8

const (
	PhaseAction      EventPhase = 1
	PhaseDeadline    EventPhase = 2
	PhaseDeliver     EventPhase = 3
	PhaseHandlerDone EventPhase = 4
)

type simEventKind uint8

const (
	evDeadline simEventKind = iota + 1
	evReqDeliver
	evHandlerFinish
	evRespDeliver
)

type simEvent struct {
	tick       uint64
	phase      EventPhase
	seq        uint64
	kind       simEventKind
	src        string
	dst        string
	method     wire.Method
	attemptKey attemptTuple
	deliveryID uint64
	parentStep uint64
	targetInc  uint64 // endpoint incarnation addressed when sent (0 = no check / inject)
	frameBytes []byte
	rawReply   *transport.OutboundReply
	allocToken [16]byte
	attemptSeq uint64
}

type eventHeap []*simEvent

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].tick != h[j].tick {
		return h[i].tick < h[j].tick
	}
	if h[i].phase != h[j].phase {
		return h[i].phase < h[j].phase
	}
	return h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(*simEvent)) }
func (h *eventHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	old[n-1] = nil
	*h = old[:n-1]
	return item
}

type splitMix64 struct {
	state uint64
}

func newSplitMix64(seed uint64) *splitMix64 {
	if seed == 0 {
		seed = 0x9e3779b97f4a7c15
	}
	return &splitMix64{state: seed}
}

func (r *splitMix64) next() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func (r *splitMix64) upTo(n uint64) uint64 {
	if n == 0 {
		return 0
	}
	return r.next() % (n + 1)
}

type linkKey struct {
	src string
	dst string
}

// FaultAction enumerates bounded explicit link fault behaviors.
type FaultAction string

const (
	FaultDrop      FaultAction = "drop"
	FaultDelay     FaultAction = "delay"
	FaultHold      FaultAction = "hold"
	FaultDuplicate FaultAction = "duplicate"
	FaultCorrupt   FaultAction = "corrupt"
)

// FaultRule targets one matching packet direction/method cleanly with a finite remaining use count.
type FaultRule struct {
	ID            string      `json:"id"`
	Direction     string      `json:"direction"` // "request", "response", or "any"
	Method        string      `json:"method,omitempty"`
	AttemptSeq    uint64      `json:"attempt_seq,omitempty"`
	Action        FaultAction `json:"action"`
	RemainingUses int         `json:"remaining_uses"`
	DelayTicks    uint64      `json:"delay_ticks,omitempty"`
	DupCount      int         `json:"dup_count,omitempty"`
	CorruptOffset int         `json:"corrupt_offset,omitempty"`
}

// LinkPolicy governs a single directed edge (Src -> Dst).
type LinkPolicy struct {
	Enabled     bool
	BaseDelay   uint64
	MaxJitter   uint64
	MaxInflight int
	Inflight    int
	Rules       []*FaultRule
}

// SimHandler handles decoded requests inside simulated nodes, optionally delaying completion by DelayTicks.
type SimHandler func(ctx HandlerSimContext, req transport.InboundRequest) (transport.OutboundReply, uint64, error)

// HandlerSimContext provides node identity & invocation tracking to simulation fixture handlers.
type HandlerSimContext struct {
	NodeID      string
	Incarnation uint64
	Tick        uint64
	DeliveryID  uint64
}

// CompletionRecord stores the single local completion emitted for one attempt.
type CompletionRecord struct {
	Attempt   transport.AttemptMeta
	Completed bool
	Tick      uint64
	Result    *transport.CallResult
	Err       error
}

type simAttempt struct {
	meta         transport.AttemptMeta
	reqPayload   wire.Payload
	bounds       wire.DecodeBounds
	submitStep   uint64
	completed    bool
	completion   *CompletionRecord
	liveEvents   int
	deadlineTick uint64
}

type heldPacket struct {
	deliveryID uint64
	ev         *simEvent
	heldBytes  int
}

type endpointState struct {
	nodeID      string
	alive       bool
	incarnation uint64
	alloc       *transport.AttemptAllocator
	invocations []uint64 // delivery IDs invoked on this node (proves no state erasure on caller timeout)
	handler     SimHandler
}

// SimBounds enforces hard memory, step, queue, fanout, and pending limits on the simulator.
type SimBounds struct {
	MaxSteps         uint64 `json:"max_steps"`
	MaxEvents        int    `json:"max_events"`
	MaxPendingCalls  int    `json:"max_pending_calls"`
	MaxHeldBytes     int    `json:"max_held_bytes"`
	MaxDupFanout     int    `json:"max_dup_fanout"`
	MaxTraceRecords  int    `json:"max_trace_records"`
	CancelDropsQueue bool   `json:"cancel_drops_queue"`
}

// DefaultSimBounds returns conservative simulator resource limits.
func DefaultSimBounds() SimBounds {
	return SimBounds{
		MaxSteps:        10000,
		MaxEvents:       4096,
		MaxPendingCalls: 256,
		MaxHeldBytes:    32 * 1024 * 1024,
		MaxDupFanout:    8,
		MaxTraceRecords: 20000,
	}
}

func deterministicToken(seed uint64, nodeID string, inc uint64) [16]byte {
	var b [24]byte
	binary.BigEndian.PutUint64(b[0:8], seed)
	binary.BigEndian.PutUint64(b[8:16], inc)
	h := sha256.Sum256(append(b[:16], []byte(nodeID)...))
	var tok [16]byte
	copy(tok[:], h[:16])
	if tok == ([16]byte{}) {
		tok[0] = 1
	}
	return tok
}

// Simulator executes deterministic, wall-clock-free transport schedules over real VDBRPC01 frames.
type Simulator struct {
	scenarioID string
	cfg        config.ClusterConfig
	bounds     SimBounds
	rng        *splitMix64
	seed       uint64

	tick          uint64
	nextHeapSeq   uint64
	nextDelivery  uint64
	stepsExecuted uint64

	heap      eventHeap
	links     map[linkKey]*LinkPolicy
	endpoints map[string]*endpointState
	attempts  map[attemptTuple]*simAttempt
	held      map[uint64]*heldPacket
	heldBytes int

	trace []TraceRecord
}

// NewSimulator initializes a deterministic 3-node cluster simulator using cfg and seed.
func NewSimulator(scenarioID string, cfg config.ClusterConfig, seed uint64, simBounds SimBounds, defaultHandler SimHandler) (*Simulator, error) {
	if simBounds.MaxSteps == 0 || simBounds.MaxEvents <= 0 || simBounds.MaxPendingCalls <= 0 ||
		simBounds.MaxHeldBytes <= 0 || simBounds.MaxDupFanout <= 0 || simBounds.MaxTraceRecords <= 0 {
		return nil, errors.New("sim: all SimBounds caps must be positive")
	}
	if scenarioID == "" {
		scenarioID = "unnamed"
	}
	if defaultHandler == nil {
		defaultHandler = func(_ HandlerSimContext, req transport.InboundRequest) (transport.OutboundReply, uint64, error) {
			if req.Method == wire.MethodProbe && req.Payload.ProbeReq != nil {
				return transport.OutboundReply{
					Status:  wire.StatusOK,
					Payload: wire.Payload{ProbeResp: &wire.ProbeResponse{Challenge: bytes.Clone(req.Payload.ProbeReq.Challenge)}},
				}, 0, nil
			}
			return transport.OutboundReply{Status: wire.StatusUnsupportedCapability}, 0, nil
		}
	}

	s := &Simulator{
		scenarioID: scenarioID,
		cfg:        cfg,
		bounds:     simBounds,
		rng:        newSplitMix64(seed),
		seed:       seed,
		links:      make(map[linkKey]*LinkPolicy, 6),
		endpoints:  make(map[string]*endpointState, 3),
		attempts:   make(map[attemptTuple]*simAttempt),
		held:       make(map[uint64]*heldPacket),
	}
	heap.Init(&s.heap)

	members := cfg.SortedMembers()
	for _, m := range members {
		tok := deterministicToken(seed, m.NodeID, 1)
		alloc, err := transport.NewAttemptAllocatorFromReader(bytes.NewReader(tok[:]), 0)
		if err != nil {
			return nil, err
		}
		s.endpoints[m.NodeID] = &endpointState{
			nodeID:      m.NodeID,
			alive:       true,
			incarnation: 1,
			alloc:       alloc,
			handler:     defaultHandler,
		}
	}
	for _, a := range members {
		for _, b := range members {
			if a.NodeID == b.NodeID {
				continue
			}
			s.links[linkKey{src: a.NodeID, dst: b.NodeID}] = &LinkPolicy{
				Enabled:     true,
				BaseDelay:   1,
				MaxJitter:   0,
				MaxInflight: 64,
			}
		}
	}
	return s, nil
}

func (s *Simulator) Tick() uint64         { return s.tick }
func (s *Simulator) PendingCalls() int    { return len(s.attempts) }
func (s *Simulator) LiveHeapEvents() int  { return len(s.heap) }
func (s *Simulator) HeldBytes() int       { return s.heldBytes }
func (s *Simulator) Trace() []TraceRecord { return append([]TraceRecord(nil), s.trace...) }
func (s *Simulator) LinkState(src, dst string) (LinkPolicy, bool) {
	lp, ok := s.links[linkKey{src: src, dst: dst}]
	if !ok {
		return LinkPolicy{}, false
	}
	return *lp, true
}
func (s *Simulator) EndpointInvocations(nodeID string) []uint64 {
	ep, ok := s.endpoints[nodeID]
	if !ok {
		return nil
	}
	return append([]uint64(nil), ep.invocations...)
}
func (s *Simulator) EndpointToken(nodeID string) ([16]byte, bool) {
	ep, ok := s.endpoints[nodeID]
	if !ok {
		return [16]byte{}, false
	}
	return ep.alloc.Token(), true
}
func (s *Simulator) Completion(tok [16]byte, seq uint64) (*CompletionRecord, bool) {
	att, ok := s.attempts[attemptTuple{token: TokenDigest(tok), seq: seq}]
	if !ok || !att.completed {
		return nil, false
	}
	return att.completion, true
}

// SetHandler overrides the fixture handler for a single simulated node.
func (s *Simulator) SetHandler(nodeID string, h SimHandler) error {
	ep, ok := s.endpoints[nodeID]
	if !ok {
		return fmt.Errorf("sim: unknown node %q", nodeID)
	}
	ep.handler = h
	return nil
}

// SetLinkDelay configures fixed BaseDelay and bounded jitter on a directed edge.
func (s *Simulator) SetLinkDelay(src, dst string, baseDelay, maxJitter uint64) error {
	lp, ok := s.links[linkKey{src: src, dst: dst}]
	if !ok {
		return fmt.Errorf("sim: unknown link %s -> %s", src, dst)
	}
	lp.BaseDelay = baseDelay
	lp.MaxJitter = maxJitter
	return nil
}

func (s *Simulator) allocHeapSeq() (uint64, error) {
	if s.nextHeapSeq == math.MaxUint64 {
		return 0, errors.New("sim: heap sequence overflow")
	}
	s.nextHeapSeq++
	return s.nextHeapSeq, nil
}

func (s *Simulator) allocDeliveryID() (uint64, error) {
	if s.nextDelivery == math.MaxUint64 {
		return 0, errors.New("sim: delivery ID overflow")
	}
	s.nextDelivery++
	return s.nextDelivery, nil
}

func (s *Simulator) checkedAddTick(delay uint64) (uint64, error) {
	if delay > math.MaxUint64-s.tick {
		return 0, fmt.Errorf("sim: logical tick overflow (%d + %d)", s.tick, delay)
	}
	return s.tick + delay, nil
}

func (s *Simulator) emit(rec TraceRecord) (uint64, error) {
	if len(s.trace) >= s.bounds.MaxTraceRecords {
		return 0, fmt.Errorf("sim: trace record cap %d exceeded (seed=%d tick=%d)", s.bounds.MaxTraceRecords, s.seed, s.tick)
	}
	rec.Schema = TraceSchema
	rec.ScenarioID = s.scenarioID
	rec.Step = uint64(len(s.trace) + 1)
	rec.Tick = s.tick
	s.trace = append(s.trace, rec)
	return rec.Step, nil
}

func (s *Simulator) pushEvent(ev *simEvent) error {
	if len(s.heap) >= s.bounds.MaxEvents {
		return fmt.Errorf("sim: event queue cap %d exceeded (tick=%d)", s.bounds.MaxEvents, s.tick)
	}
	seq, err := s.allocHeapSeq()
	if err != nil {
		return err
	}
	ev.seq = seq
	heap.Push(&s.heap, ev)
	return nil
}

func (s *Simulator) SetLinkEnabled(src, dst string, enabled bool) error {
	lp, ok := s.links[linkKey{src: src, dst: dst}]
	if !ok {
		return fmt.Errorf("sim: unknown directed edge %s -> %s", src, dst)
	}
	lp.Enabled = enabled
	seq, err := s.allocHeapSeq()
	if err != nil {
		return err
	}
	kind := EventHeal
	if !enabled {
		kind = EventPartition
	}
	_, err = s.emit(TraceRecord{Kind: kind, HeapSeq: seq, Src: src, Dst: dst})
	return err
}

func (s *Simulator) AddLinkRule(src, dst string, rule FaultRule) error {
	lp, ok := s.links[linkKey{src: src, dst: dst}]
	if !ok {
		return fmt.Errorf("sim: unknown directed edge %s -> %s", src, dst)
	}
	if rule.RemainingUses <= 0 {
		return errors.New("sim: fault rule RemainingUses must be positive")
	}
	if rule.Direction != "request" && rule.Direction != "response" && rule.Direction != "any" {
		return fmt.Errorf("sim: invalid fault rule direction %q", rule.Direction)
	}
	if rule.CorruptOffset < 0 {
		return errors.New("sim: fault rule CorruptOffset must be non-negative")
	}
	if rule.DupCount < 0 || rule.DupCount > s.bounds.MaxDupFanout {
		return fmt.Errorf("sim: duplicate fanout %d exceeds bound %d", rule.DupCount, s.bounds.MaxDupFanout)
	}
	rCopy := rule
	lp.Rules = append(lp.Rules, &rCopy)
	seq, err := s.allocHeapSeq()
	if err != nil {
		return err
	}
	_, err = s.emit(TraceRecord{Kind: EventRuleAdded, HeapSeq: seq, Src: src, Dst: dst, Method: rule.Method, Reason: fmt.Sprintf("%s:%s", rule.ID, rule.Action)})
	return err
}

func (s *Simulator) StopEndpoint(nodeID string) error {
	ep, ok := s.endpoints[nodeID]
	if !ok {
		return fmt.Errorf("sim: unknown node %q", nodeID)
	}
	ep.alive = false
	// Collect and sort pending calls initiated by nodeID deterministically by submitStep (never map iteration order).
	type pendingStop struct {
		key attemptTuple
		att *simAttempt
	}
	var pending []pendingStop
	for k, att := range s.attempts {
		if att.meta.SourceNodeID == nodeID && !att.completed {
			pending = append(pending, pendingStop{key: k, att: att})
		}
	}
	sort.Slice(pending, func(i, j int) bool {
		return pending[i].att.submitStep < pending[j].att.submitStep
	})
	for _, p := range pending {
		k, att := p.key, p.att
		att.completed = true
		att.completion = &CompletionRecord{
			Attempt:   att.meta,
			Completed: true,
			Tick:      s.tick,
			Err: &transport.TransportError{
				Code:              transport.ErrClosed,
				DeliveryUncertain: true,
				Attempt:           att.meta,
				Message:           "simulated source endpoint stopped",
			},
		}
		if _, err := s.emit(TraceRecord{
			Kind:        EventComplete,
			Src:         att.meta.SourceNodeID,
			Dst:         att.meta.TargetNodeID,
			Method:      att.meta.Method.String(),
			TokenDigest: k.token,
			AttemptSeq:  k.seq,
			ParentStep:  att.submitStep,
			Status:      string(transport.ErrClosed),
			Reason:      "ENDPOINT_STOPPED",
		}); err != nil {
			return err
		}
	}
	_, err := s.emit(TraceRecord{Kind: EventStop, Src: nodeID, Reason: fmt.Sprintf("incarnation=%d", ep.incarnation)})
	return err
}

func (s *Simulator) RestartEndpoint(nodeID string) ([16]byte, error) {
	ep, ok := s.endpoints[nodeID]
	if !ok {
		return [16]byte{}, fmt.Errorf("sim: unknown node %q", nodeID)
	}
	ep.incarnation++
	ep.alive = true
	tok := deterministicToken(s.seed, nodeID, ep.incarnation)
	alloc, err := transport.NewAttemptAllocatorFromReader(bytes.NewReader(tok[:]), 0)
	if err != nil {
		return [16]byte{}, err
	}
	ep.alloc = alloc
	_, err = s.emit(TraceRecord{
		Kind:        EventRestart,
		Src:         nodeID,
		TokenDigest: TokenDigest(tok),
		Reason:      fmt.Sprintf("incarnation=%d", ep.incarnation),
	})
	return tok, err
}

// SubmitCall encodes a genuine VDBRPC01 request frame, allocates an AttemptMeta & deadline, and schedules outbound delivery.
func (s *Simulator) SubmitCall(src, dst string, caller transport.CallerContext, method wire.Method, req wire.Payload, timeoutTicks uint64) (transport.AttemptMeta, error) {
	ep, ok := s.endpoints[src]
	if !ok {
		return transport.AttemptMeta{}, fmt.Errorf("sim: unknown source %q", src)
	}
	if !ep.alive {
		return transport.AttemptMeta{}, &transport.TransportError{Code: transport.ErrClosed, Message: "endpoint stopped"}
	}
	if dst == src {
		return transport.AttemptMeta{}, &transport.TransportError{Code: transport.ErrUnknownTarget, Message: "self call rejected"}
	}
	if _, ok := s.endpoints[dst]; !ok {
		return transport.AttemptMeta{}, &transport.TransportError{Code: transport.ErrUnknownTarget, Message: "unknown target"}
	}
	id, err := transport.NewClusterIdentity(s.cfg, src)
	if err != nil {
		return transport.AttemptMeta{}, err
	}
	bounds, err := id.BoundsForMethod(method)
	if err != nil {
		return transport.AttemptMeta{}, err
	}
	if s.pendingCount() >= s.bounds.MaxPendingCalls {
		return transport.AttemptMeta{}, &transport.TransportError{
			Code:      transport.ErrOverloaded,
			Retryable: true,
			Message:   "simulator MaxPendingCalls reached",
		}
	}

	seq, err := ep.alloc.NextSequence()
	if err != nil {
		return transport.AttemptMeta{}, err
	}
	meta := transport.AttemptMeta{
		ClusterID:     s.cfg.ClusterID,
		InstanceToken: ep.alloc.Token(),
		AttemptSeq:    seq,
		SourceNodeID:  src,
		TargetNodeID:  dst,
		Method:        method,
		Caller:        caller,
	}
	frameBytes, ownedReq, err := transport.BuildRequestFrame(meta, req, bounds)
	if err != nil {
		return transport.AttemptMeta{}, err
	}

	key := attemptTuple{token: TokenDigest(meta.InstanceToken), seq: meta.AttemptSeq}
	deadlineTick, err := s.checkedAddTick(timeoutTicks)
	if err != nil {
		return transport.AttemptMeta{}, err
	}

	submitStep, err := s.emit(TraceRecord{
		Kind:          EventCallSubmit,
		Src:           src,
		Dst:           dst,
		Method:        method.String(),
		TokenDigest:   key.token,
		AttemptSeq:    seq,
		PayloadSHA256: PayloadDigest(frameBytes),
		FrameBytes:    len(frameBytes),
	})
	if err != nil {
		return transport.AttemptMeta{}, err
	}

	att := &simAttempt{
		meta:         meta,
		reqPayload:   ownedReq,
		bounds:       bounds,
		submitStep:   submitStep,
		deadlineTick: deadlineTick,
		liveEvents:   1, // deadline event
	}
	s.attempts[key] = att

	if err := s.pushEvent(&simEvent{
		tick:       deadlineTick,
		phase:      PhaseDeadline,
		kind:       evDeadline,
		src:        src,
		dst:        dst,
		method:     method,
		attemptKey: key,
	}); err != nil {
		delete(s.attempts, key)
		return transport.AttemptMeta{}, err
	}

	targetEp := s.endpoints[dst]
	if err := s.dispatchPacket(src, dst, "request", method, key, meta.InstanceToken, meta.AttemptSeq, frameBytes, targetEp.incarnation, submitStep, att); err != nil {
		att.completed = true
		return transport.AttemptMeta{}, err
	}
	return meta, nil
}

func (s *Simulator) pendingCount() int {
	n := 0
	for _, a := range s.attempts {
		if !a.completed {
			n++
		}
	}
	return n
}

func (s *Simulator) matchRule(lp *LinkPolicy, dir string, method wire.Method, seq uint64) *FaultRule {
	for _, r := range lp.Rules {
		if r.RemainingUses <= 0 {
			continue
		}
		if r.Direction != "any" && r.Direction != dir {
			continue
		}
		if r.Method != "" && r.Method != method.String() {
			continue
		}
		if r.AttemptSeq != 0 && r.AttemptSeq != seq {
			continue
		}
		r.RemainingUses--
		return r
	}
	return nil
}

func (s *Simulator) dispatchPacket(src, dst, dir string, method wire.Method, key attemptTuple, tok [16]byte, seq uint64, frameBytes []byte, targetInc uint64, parentStep uint64, att *simAttempt) error {
	lp := s.links[linkKey{src: src, dst: dst}]
	if lp == nil {
		return fmt.Errorf("missing link %s->%s", src, dst)
	}

	rule := s.matchRule(lp, dir, method, seq)
	action := FaultAction("")
	if rule != nil {
		action = rule.Action
	}

	dupTotal := 1
	if action == FaultDuplicate && rule.DupCount > 0 {
		if rule.DupCount > s.bounds.MaxDupFanout {
			return fmt.Errorf("sim: dup fanout %d exceeds cap %d", rule.DupCount, s.bounds.MaxDupFanout)
		}
		dupTotal = 1 + rule.DupCount
	}

	for copyIdx := 0; copyIdx < dupTotal; copyIdx++ {
		dID, err := s.allocDeliveryID()
		if err != nil {
			return err
		}
		pktBytes := bytes.Clone(frameBytes)
		if action == FaultCorrupt && copyIdx == 0 && len(pktBytes) > 0 {
			off := rule.CorruptOffset % len(pktBytes)
			pktBytes[off] ^= 0xff
		}

		sendKind := EventSendReq
		dropKind := EventDropReq
		holdKind := EventHoldReq
		evKind := evReqDeliver
		if dir == "response" {
			sendKind = EventSendResp
			dropKind = EventDropResp
			holdKind = EventHoldResp
			evKind = evRespDeliver
		}

		sendStep, err := s.emit(TraceRecord{
			Kind:          sendKind,
			Src:           src,
			Dst:           dst,
			Method:        method.String(),
			TokenDigest:   key.token,
			AttemptSeq:    seq,
			DeliveryID:    dID,
			ParentStep:    parentStep,
			PayloadSHA256: PayloadDigest(pktBytes),
			FrameBytes:    len(pktBytes),
		})
		if err != nil {
			return err
		}

		if action == FaultDrop || lp.Inflight >= lp.MaxInflight {
			reason := "LINK_SATURATED"
			if action == FaultDrop {
				reason = "RULE:" + rule.ID
			}
			_, err := s.emit(TraceRecord{
				Kind:        dropKind,
				Src:         src,
				Dst:         dst,
				Method:      method.String(),
				TokenDigest: key.token,
				AttemptSeq:  seq,
				DeliveryID:  dID,
				ParentStep:  sendStep,
				Reason:      reason,
			})
			if err != nil {
				return err
			}
			continue
		}

		delay := lp.BaseDelay + s.rng.upTo(lp.MaxJitter)
		if action == FaultDelay {
			if rule.DelayTicks > math.MaxUint64-delay {
				return errors.New("sim: delay overflow")
			}
			delay += rule.DelayTicks
		}
		dueTick, err := s.checkedAddTick(delay)
		if err != nil {
			return err
		}

		ev := &simEvent{
			tick:       dueTick,
			phase:      PhaseDeliver,
			kind:       evKind,
			src:        src,
			dst:        dst,
			method:     method,
			attemptKey: key,
			deliveryID: dID,
			parentStep: sendStep,
			targetInc:  targetInc,
			frameBytes: pktBytes,
			allocToken: tok,
			attemptSeq: seq,
		}

		if action == FaultHold {
			if s.heldBytes+len(pktBytes) > s.bounds.MaxHeldBytes {
				return fmt.Errorf("sim: MaxHeldBytes %d exceeded", s.bounds.MaxHeldBytes)
			}
			s.heldBytes += len(pktBytes)
			s.held[dID] = &heldPacket{deliveryID: dID, ev: ev, heldBytes: len(pktBytes)}
			_, err := s.emit(TraceRecord{
				Kind:        holdKind,
				Src:         src,
				Dst:         dst,
				Method:      method.String(),
				TokenDigest: key.token,
				AttemptSeq:  seq,
				DeliveryID:  dID,
				ParentStep:  sendStep,
				Reason:      "RULE:" + rule.ID,
			})
			if err != nil {
				return err
			}
			continue
		}

		lp.Inflight++
		if att != nil {
			att.liveEvents++
		}
		if err := s.pushEvent(ev); err != nil {
			return err
		}
	}
	return nil
}

// ReleaseHeld explicitly releases a held packet onto the delivery queue at tick+delay.
func (s *Simulator) ReleaseHeld(deliveryID uint64, delay uint64) error {
	hp, ok := s.held[deliveryID]
	if !ok {
		return fmt.Errorf("sim: unknown held delivery_id %d", deliveryID)
	}
	delete(s.held, deliveryID)
	s.heldBytes -= hp.heldBytes
	if s.heldBytes < 0 {
		s.heldBytes = 0
	}
	due, err := s.checkedAddTick(delay)
	if err != nil {
		return err
	}
	hp.ev.tick = due
	relStep, err := s.emit(TraceRecord{
		Kind:        EventReleaseHeld,
		Src:         hp.ev.src,
		Dst:         hp.ev.dst,
		Method:      hp.ev.method.String(),
		TokenDigest: hp.ev.attemptKey.token,
		AttemptSeq:  hp.ev.attemptSeq,
		DeliveryID:  deliveryID,
		ParentStep:  hp.ev.parentStep,
	})
	if err != nil {
		return err
	}
	hp.ev.parentStep = relStep
	if lp := s.links[linkKey{src: hp.ev.src, dst: hp.ev.dst}]; lp != nil {
		lp.Inflight++
	}
	if att, ok := s.attempts[hp.ev.attemptKey]; ok {
		att.liveEvents++
	}
	return s.pushEvent(hp.ev)
}

// CancelAttempt marks an attempt canceled by its local caller at current tick.
func (s *Simulator) CancelAttempt(tok [16]byte, seq uint64) error {
	key := attemptTuple{token: TokenDigest(tok), seq: seq}
	att, ok := s.attempts[key]
	if !ok {
		return fmt.Errorf("sim: unknown attempt %d", seq)
	}
	cancelStep, err := s.emit(TraceRecord{
		Kind:        EventCancelSubmit,
		Src:         att.meta.SourceNodeID,
		Method:      att.meta.Method.String(),
		TokenDigest: key.token,
		AttemptSeq:  seq,
	})
	if err != nil {
		return err
	}
	if att.completed {
		return nil
	}
	att.completed = true
	att.completion = &CompletionRecord{
		Attempt:   att.meta,
		Completed: true,
		Tick:      s.tick,
		Err: &transport.TransportError{
			Code:              transport.ErrCanceled,
			Attempt:           att.meta,
			DeliveryUncertain: !s.bounds.CancelDropsQueue,
			Message:           "attempt canceled at logical tick",
		},
	}
	_, err = s.emit(TraceRecord{
		Kind:        EventComplete,
		Src:         att.meta.SourceNodeID,
		Dst:         att.meta.TargetNodeID,
		Method:      att.meta.Method.String(),
		TokenDigest: key.token,
		AttemptSeq:  seq,
		ParentStep:  cancelStep,
		Status:      string(transport.ErrCanceled),
	})
	return err
}

// InjectRawFrame allows an adversarial test to inject an arbitrary wire frame into dst without a pending attempt.
func (s *Simulator) InjectRawFrame(src, dst string, dir string, frameBytes []byte) error {
	if _, ok := s.links[linkKey{src: src, dst: dst}]; !ok {
		return fmt.Errorf("sim: unknown directed edge %s -> %s", src, dst)
	}
	dID, err := s.allocDeliveryID()
	if err != nil {
		return err
	}
	evKind := evReqDeliver
	if dir == "response" {
		evKind = evRespDeliver
	} else {
		dir = "request"
	}
	cloned := bytes.Clone(frameBytes)
	injectStep, err := s.emit(TraceRecord{
		Kind:          EventInjectFrame,
		Src:           src,
		Dst:           dst,
		DeliveryID:    dID,
		PayloadSHA256: PayloadDigest(cloned),
		FrameBytes:    len(cloned),
		Reason:        "DIR:" + dir,
	})
	if err != nil {
		return err
	}
	ep := s.endpoints[dst]
	return s.pushEvent(&simEvent{
		tick:       s.tick,
		phase:      PhaseDeliver,
		kind:       evKind,
		src:        src,
		dst:        dst,
		deliveryID: dID,
		parentStep: injectStep,
		targetInc:  ep.incarnation,
		frameBytes: cloned,
	})
}

// RunUntilIdle executes scheduled events up to MaxSteps or logical tick target (if > 0, inclusive, or 0 for infinite until empty).
func (s *Simulator) RunUntilIdle() error {
	for s.heap.Len() > 0 {
		if s.stepsExecuted >= s.bounds.MaxSteps {
			return fmt.Errorf("sim: step budget %d exhausted at tick %d (heap=%d)", s.bounds.MaxSteps, s.tick, len(s.heap))
		}
		if err := s.StepNext(); err != nil {
			return err
		}
	}
	return nil
}

// RunUntilTick runs all events due on or before untilTick.
func (s *Simulator) RunUntilTick(untilTick uint64) error {
	for s.heap.Len() > 0 && s.heap[0].tick <= untilTick {
		if s.stepsExecuted >= s.bounds.MaxSteps {
			return fmt.Errorf("sim: step budget %d exhausted", s.bounds.MaxSteps)
		}
		if err := s.StepNext(); err != nil {
			return err
		}
	}
	if untilTick > s.tick {
		s.tick = untilTick
	}
	return nil
}

// AdvanceTick explicitly advances the logical clock and executes events through newTick.
func (s *Simulator) AdvanceTick(delta uint64) error {
	target, err := s.checkedAddTick(delta)
	if err != nil {
		return err
	}
	return s.RunUntilTick(target)
}

func (s *Simulator) StepNext() error {
	if s.heap.Len() == 0 {
		return nil
	}
	ev := heap.Pop(&s.heap).(*simEvent)
	if ev.tick < s.tick {
		return fmt.Errorf("sim: invariant violation backwards tick %d < %d", ev.tick, s.tick)
	}
	s.tick = ev.tick
	s.stepsExecuted++

	switch ev.kind {
	case evDeadline:
		att := s.attempts[ev.attemptKey]
		if att == nil {
			return nil
		}
		if !att.completed {
			att.completed = true
			att.completion = &CompletionRecord{
				Attempt:   att.meta,
				Completed: true,
				Tick:      s.tick,
				Err: &transport.TransportError{
					Code:              transport.ErrTimeout,
					Attempt:           att.meta,
					DeliveryUncertain: true,
					Retryable:         true,
					Message:           "logical attempt timeout reached",
				},
			}
			_, err := s.emit(TraceRecord{
				Kind:        EventComplete,
				HeapSeq:     ev.seq,
				Src:         att.meta.SourceNodeID,
				Dst:         att.meta.TargetNodeID,
				Method:      att.meta.Method.String(),
				TokenDigest: ev.attemptKey.token,
				AttemptSeq:  ev.attemptKey.seq,
				ParentStep:  att.submitStep,
				Status:      string(transport.ErrTimeout),
			})
			if err != nil {
				return err
			}
		}
		s.decAttemptLive(ev.attemptKey)
		return nil

	case evReqDeliver:
		lp := s.links[linkKey{src: ev.src, dst: ev.dst}]
		if lp != nil && lp.Inflight > 0 {
			lp.Inflight--
		}
		defer s.decAttemptLive(ev.attemptKey)

		ep := s.endpoints[ev.dst]
		if lp != nil && !lp.Enabled {
			_, err := s.emit(TraceRecord{
				Kind:        EventDropReq,
				HeapSeq:     ev.seq,
				Src:         ev.src,
				Dst:         ev.dst,
				Method:      ev.method.String(),
				TokenDigest: ev.attemptKey.token,
				AttemptSeq:  ev.attemptKey.seq,
				DeliveryID:  ev.deliveryID,
				ParentStep:  ev.parentStep,
				Reason:      "LINK_DISABLED_AT_DELIVERY",
			})
			return err
		}
		if ep == nil || !ep.alive || (ev.targetInc != 0 && ep.incarnation != ev.targetInc) {
			reason := "ENDPOINT_DOWN"
			if ep != nil && ep.alive && ep.incarnation != ev.targetInc {
				reason = "STALE_INCARNATION"
			}
			_, err := s.emit(TraceRecord{
				Kind:        EventDropReq,
				HeapSeq:     ev.seq,
				Src:         ev.src,
				Dst:         ev.dst,
				Method:      ev.method.String(),
				TokenDigest: ev.attemptKey.token,
				AttemptSeq:  ev.attemptKey.seq,
				DeliveryID:  ev.deliveryID,
				ParentStep:  ev.parentStep,
				Reason:      reason,
			})
			return err
		}

		if att, ok := s.attempts[ev.attemptKey]; ok && att.completed && s.bounds.CancelDropsQueue {
			// Modeled local removal before processing when cancel/timeout requested removal.
			_, err := s.emit(TraceRecord{
				Kind:        EventDropReq,
				HeapSeq:     ev.seq,
				Src:         ev.src,
				Dst:         ev.dst,
				Method:      ev.method.String(),
				TokenDigest: ev.attemptKey.token,
				AttemptSeq:  ev.attemptKey.seq,
				DeliveryID:  ev.deliveryID,
				ParentStep:  ev.parentStep,
				Reason:      "REMOVED_ON_CANCEL",
			})
			return err
		}

		reqMethodStr := ""
		if ev.method != 0 {
			reqMethodStr = ev.method.String()
		}
		delivStep, err := s.emit(TraceRecord{
			Kind:          EventDeliverReq,
			HeapSeq:       ev.seq,
			Src:           ev.src,
			Dst:           ev.dst,
			Method:        reqMethodStr,
			TokenDigest:   ev.attemptKey.token,
			AttemptSeq:    ev.attemptKey.seq,
			DeliveryID:    ev.deliveryID,
			ParentStep:    ev.parentStep,
			PayloadSHA256: PayloadDigest(ev.frameBytes),
			FrameBytes:    len(ev.frameBytes),
		})
		if err != nil {
			return err
		}

		// Real codec + identity boundary check identically to HTTP server!
		id, err := transport.NewClusterIdentity(s.cfg, ev.dst)
		if err != nil {
			return err
		}
		frame, err := wire.DecodeFrame(ev.frameBytes, wire.DefaultGenericBounds())
		if err != nil || frame.Header.Direction != wire.DirectionRequest {
			_, e2 := s.emit(TraceRecord{
				Kind:       EventRejectInbound,
				Src:        ev.src,
				Dst:        ev.dst,
				DeliveryID: ev.deliveryID,
				ParentStep: delivStep,
				Reason:     "MALFORMED_FRAME",
			})
			return e2
		}
		bounds, bErr := id.BoundsForMethod(frame.Header.Method)
		if bErr != nil || len(ev.frameBytes) > bounds.MaxFrameBytes {
			_, e2 := s.emit(TraceRecord{
				Kind:       EventRejectInbound,
				Src:        ev.src,
				Dst:        ev.dst,
				DeliveryID: ev.deliveryID,
				ParentStep: delivStep,
				Reason:     "ROUTE_CAP_VIOLATION",
			})
			return e2
		}
		srcNode, err := id.ValidateInboundHeader(frame.Header)
		if err != nil {
			_, e2 := s.emit(TraceRecord{
				Kind:       EventRejectInbound,
				Src:        ev.src,
				Dst:        ev.dst,
				Method:     frame.Header.Method.String(),
				DeliveryID: ev.deliveryID,
				ParentStep: delivStep,
				Reason:     "IDENTITY_REJECTED",
			})
			return e2
		}

		// Valid inbound request -> enter fixture handler!
		tokDigest := TokenDigest(frame.Header.InstanceToken)
		handlerStep, err := s.emit(TraceRecord{
			Kind:        EventHandlerEnter,
			Src:         srcNode,
			Dst:         ev.dst,
			Method:      frame.Header.Method.String(),
			TokenDigest: tokDigest,
			AttemptSeq:  frame.Header.AttemptSeq,
			DeliveryID:  ev.deliveryID,
			ParentStep:  delivStep,
		})
		if err != nil {
			return err
		}
		ep.invocations = append(ep.invocations, ev.deliveryID)

		reply, handlerDelay, hErr := ep.handler(HandlerSimContext{
			NodeID:      ev.dst,
			Incarnation: ep.incarnation,
			Tick:        s.tick,
			DeliveryID:  ev.deliveryID,
		}, transport.InboundRequest{
			SourceNodeID:  srcNode,
			ClusterID:     s.cfg.ClusterID,
			Method:        frame.Header.Method,
			InstanceToken: frame.Header.InstanceToken,
			AttemptSeq:    frame.Header.AttemptSeq,
			Payload:       frame.Payload.Clone(),
		})
		if hErr != nil {
			reply = transport.OutboundReply{Status: wire.StatusInternalFailure}
		}

		sendRespFn := func(pStep uint64) error {
			respHdr := wire.EnvelopeHeader{
				Version:       wire.Version,
				Direction:     wire.DirectionResponse,
				Method:        frame.Header.Method,
				Status:        reply.Status,
				InstanceToken: frame.Header.InstanceToken,
				AttemptSeq:    frame.Header.AttemptSeq,
				Cluster:       bytes.Clone(frame.Header.Cluster),
				Source:        []byte(ev.dst),
				Destination:   []byte(srcNode),
			}
			respRaw, err := wire.EncodeFrame(wire.Frame{Header: respHdr, Payload: reply.Payload.Clone()}, bounds)
			if err != nil {
				respHdr.Status = wire.StatusInternalFailure
				respRaw, _ = wire.EncodeFrame(wire.Frame{Header: respHdr}, bounds)
			}
			srcEp := s.endpoints[srcNode]
			srcInc := uint64(0)
			if srcEp != nil {
				srcInc = srcEp.incarnation
			}
			return s.dispatchPacket(ev.dst, srcNode, "response", frame.Header.Method,
				attemptTuple{token: tokDigest, seq: frame.Header.AttemptSeq},
				frame.Header.InstanceToken, frame.Header.AttemptSeq, respRaw, srcInc, pStep, s.attempts[ev.attemptKey])
		}

		if handlerDelay == 0 {
			return sendRespFn(handlerStep)
		}
		doneTick, err := s.checkedAddTick(handlerDelay)
		if err != nil {
			return err
		}
		if att, ok := s.attempts[ev.attemptKey]; ok {
			att.liveEvents++
		}
		return s.pushEvent(&simEvent{
			tick:       doneTick,
			phase:      PhaseHandlerDone,
			kind:       evHandlerFinish,
			src:        ev.dst,
			dst:        srcNode,
			method:     frame.Header.Method,
			attemptKey: ev.attemptKey,
			deliveryID: ev.deliveryID,
			parentStep: handlerStep,
			targetInc:  ep.incarnation,
			frameBytes: ev.frameBytes,
			rawReply:   &reply,
			allocToken: frame.Header.InstanceToken,
			attemptSeq: frame.Header.AttemptSeq,
		})

	case evHandlerFinish:
		defer s.decAttemptLive(ev.attemptKey)
		ep := s.endpoints[ev.src]
		if ep == nil || !ep.alive || (ev.targetInc != 0 && ep.incarnation != ev.targetInc) {
			return nil
		}
		id, err := transport.NewClusterIdentity(s.cfg, ev.src)
		if err != nil {
			return err
		}
		bounds, err := id.BoundsForMethod(ev.method)
		if err != nil {
			return err
		}
		respHdr := wire.EnvelopeHeader{
			Version:       wire.Version,
			Direction:     wire.DirectionResponse,
			Method:        ev.method,
			Status:        ev.rawReply.Status,
			InstanceToken: ev.allocToken,
			AttemptSeq:    ev.attemptSeq,
			Cluster:       bytes.Clone(s.cfg.ClusterID[:]),
			Source:        []byte(ev.src),
			Destination:   []byte(ev.dst),
		}
		respRaw, err := wire.EncodeFrame(wire.Frame{Header: respHdr, Payload: ev.rawReply.Payload.Clone()}, bounds)
		if err != nil {
			respHdr.Status = wire.StatusInternalFailure
			respRaw, _ = wire.EncodeFrame(wire.Frame{Header: respHdr}, bounds)
		}
		dstEp := s.endpoints[ev.dst]
		dstInc := uint64(0)
		if dstEp != nil {
			dstInc = dstEp.incarnation
		}
		return s.dispatchPacket(ev.src, ev.dst, "response", ev.method, ev.attemptKey, ev.allocToken, ev.attemptSeq, respRaw, dstInc, ev.parentStep, s.attempts[ev.attemptKey])

	case evRespDeliver:
		lp := s.links[linkKey{src: ev.src, dst: ev.dst}]
		if lp != nil && lp.Inflight > 0 {
			lp.Inflight--
		}
		defer s.decAttemptLive(ev.attemptKey)

		if lp != nil && !lp.Enabled {
			_, err := s.emit(TraceRecord{
				Kind:        EventDropResp,
				HeapSeq:     ev.seq,
				Src:         ev.src,
				Dst:         ev.dst,
				Method:      ev.method.String(),
				TokenDigest: ev.attemptKey.token,
				AttemptSeq:  ev.attemptKey.seq,
				DeliveryID:  ev.deliveryID,
				ParentStep:  ev.parentStep,
				Reason:      "LINK_DISABLED_AT_DELIVERY",
			})
			return err
		}
		ep := s.endpoints[ev.dst]
		if ep == nil || !ep.alive || (ev.targetInc != 0 && ep.incarnation != ev.targetInc) {
			_, err := s.emit(TraceRecord{
				Kind:        EventDropResp,
				HeapSeq:     ev.seq,
				Src:         ev.src,
				Dst:         ev.dst,
				Method:      ev.method.String(),
				TokenDigest: ev.attemptKey.token,
				AttemptSeq:  ev.attemptKey.seq,
				DeliveryID:  ev.deliveryID,
				ParentStep:  ev.parentStep,
				Reason:      "RECEIVER_DOWN_OR_RESTARTED",
			})
			return err
		}

		// Decode response token/seq safely to check correlation regardless of ev.attemptKey.
		hdr, _, decErr := wire.DecodeEnvelopeHeader(ev.frameBytes, wire.DefaultGenericBounds())
		tokDigest := ev.attemptKey.token
		seq := ev.attemptSeq
		mStr := ""
		if ev.method != 0 {
			mStr = ev.method.String()
		}
		if decErr == nil {
			tokDigest = TokenDigest(hdr.InstanceToken)
			seq = hdr.AttemptSeq
			mStr = hdr.Method.String()
		}
		key := attemptTuple{token: tokDigest, seq: seq}
		att, ok := s.attempts[key]
		if !ok {
			delivStep, err := s.emit(TraceRecord{
				Kind:          EventDeliverResp,
				HeapSeq:       ev.seq,
				Src:           ev.src,
				Dst:           ev.dst,
				Method:        mStr,
				TokenDigest:   tokDigest,
				AttemptSeq:    seq,
				DeliveryID:    ev.deliveryID,
				ParentStep:    ev.parentStep,
				Reason:        "UNMATCHED_ATTEMPT",
				PayloadSHA256: PayloadDigest(ev.frameBytes),
				FrameBytes:    len(ev.frameBytes),
			})
			if err != nil {
				return err
			}
			_, err = s.emit(TraceRecord{
				Kind:        EventLateDiscard,
				Src:         ev.dst,
				Dst:         ev.src,
				Method:      mStr,
				TokenDigest: tokDigest,
				AttemptSeq:  seq,
				DeliveryID:  ev.deliveryID,
				ParentStep:  delivStep,
				Reason:      "UNKNOWN_OR_STALE_TOKEN",
			})
			return err
		}

		corrFrame, corrErr := transport.ValidateCorrelatedResponse(att.meta, att.reqPayload, ev.frameBytes, att.bounds)
		reason := "VALID"
		if corrErr != nil {
			reason = string(firstErrCode(corrErr))
		}
		delivStep, err := s.emit(TraceRecord{
			Kind:          EventDeliverResp,
			HeapSeq:       ev.seq,
			Src:           ev.src,
			Dst:           ev.dst,
			Method:        mStr,
			TokenDigest:   tokDigest,
			AttemptSeq:    seq,
			DeliveryID:    ev.deliveryID,
			ParentStep:    ev.parentStep,
			Reason:        reason,
			PayloadSHA256: PayloadDigest(ev.frameBytes),
			FrameBytes:    len(ev.frameBytes),
		})
		if err != nil {
			return err
		}

		if att.completed {
			_, err = s.emit(TraceRecord{
				Kind:        EventLateDiscard,
				Src:         ev.dst,
				Dst:         ev.src,
				Method:      mStr,
				TokenDigest: tokDigest,
				AttemptSeq:  seq,
				DeliveryID:  ev.deliveryID,
				ParentStep:  delivStep,
				Reason:      "ALREADY_COMPLETED",
			})
			return err
		}

		att.completed = true
		if corrErr != nil {
			code := firstErrCode(corrErr)
			att.completion = &CompletionRecord{
				Attempt:   att.meta,
				Completed: true,
				Tick:      s.tick,
				Err:       corrErr,
			}
			_, err = s.emit(TraceRecord{
				Kind:        EventComplete,
				Src:         ev.dst,
				Dst:         ev.src,
				Method:      mStr,
				TokenDigest: tokDigest,
				AttemptSeq:  seq,
				ParentStep:  delivStep,
				Status:      string(code),
			})
			return err
		}

		att.completion = &CompletionRecord{
			Attempt:   att.meta,
			Completed: true,
			Tick:      s.tick,
			Result: &transport.CallResult{
				Attempt: att.meta,
				Status:  wire.StatusOK,
				Payload: corrFrame.Payload,
			},
		}
		_, err = s.emit(TraceRecord{
			Kind:        EventComplete,
			Src:         ev.dst,
			Dst:         ev.src,
			Method:      mStr,
			TokenDigest: tokDigest,
			AttemptSeq:  seq,
			ParentStep:  delivStep,
			Status:      "OK",
		})
		return err
	}
	return nil
}

func firstErrCode(err error) transport.TransportErrorCode {
	if code, ok := transport.ErrorCodeOf(err); ok {
		return code
	}
	return transport.ErrMalformedResponse
}

func (s *Simulator) decAttemptLive(key attemptTuple) {
	att, ok := s.attempts[key]
	if !ok {
		return
	}
	att.liveEvents--
	// Keep completion records inspectable if already completed for test assertions, or keep bounded history cleanly.
	// Wait: reclaim raw request bytes cleanly once all events settle so memory doesn't hold large bodies indefinitely!
	if att.liveEvents <= 0 && att.completed {
		att.reqPayload = wire.Payload{}
	}
}

// Unused helper check for sort import clarity.
var _ = sort.Strings
var _ = hex.EncodeToString
var _ = model.DefaultLimits
