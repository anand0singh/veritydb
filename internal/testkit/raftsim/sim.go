package raftsim

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"sort"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raft"
	"veritydb/internal/raftstore"
	"veritydb/internal/statemachine"
	"veritydb/internal/testkit"
	"veritydb/internal/testkit/rsmoracle"
	"veritydb/internal/transport"
	"veritydb/internal/transport/wire"
)

type detRandReader struct {
	state uint64
}

func newDetRandReader(seed uint64) *detRandReader {
	if seed == 0 {
		seed = 0x9e3779b97f4a7c15
	}
	return &detRandReader{state: seed}
}

func (r *detRandReader) nextU64() uint64 {
	r.state += 0x9e3779b97f4a7c15
	z := r.state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

func (r *detRandReader) Read(p []byte) (int, error) {
	for i := 0; i < len(p); i += 8 {
		v := r.nextU64()
		var buf [8]byte
		binary.LittleEndian.PutUint64(buf[:], v)
		copy(p[i:], buf[:])
	}
	return len(p), nil
}

// SimConfig configures bounded simulation timeouts and batch parameters.
type SimConfig struct {
	Seed                    uint64
	ElectionMinTicks        uint64
	ElectionMaxTicks        uint64
	HeartbeatTicks          uint64
	RetryTicks              uint64
	MaxEntriesPerBatch      int
	AllowNoConsumer         bool
	EnableRSM               bool
	UsePhase08SessionOracle bool
	RSMLimits               model.Limits
	RSMSampleKeys           [][]byte
}

// LinkFaultPolicy models directional asynchronous network delays, drops, duplicates, and partitions.
type LinkFaultPolicy struct {
	Blocked      bool
	MinDelay     uint64
	MaxDelay     uint64
	DropPermille int // 0..1000
	DupPermille  int // 0..1000
}

// MsgKind distinguishes outbound VDBRPC01 request frames from correlated reply frames.
type MsgKind uint8

const (
	MsgRequest MsgKind = iota + 1
	MsgResponse
)

// InFlightMsg represents one serialized network packet scheduled for future delivery or drop.
type InFlightMsg struct {
	ID         uint64
	DeliverAt  uint64
	Kind       MsgKind
	From       string
	To         string
	Method     wire.Method
	Meta       transport.AttemptMeta
	ReqPayload wire.Payload
	FrameBytes []byte
	OpErr      error
	Term       uint64
	EntryCount int
}

type simNode struct {
	nodeID      string
	dir         string
	mfs         *testkit.ModeledFS
	store       *raftstore.Store
	eng         *raft.Engine
	identity    *transport.ClusterIdentity
	attempts    *transport.AttemptAllocator
	consumer    *raft.TranscriptConsumer
	rsm         *statemachine.Machine
	rsmPaused   bool
	pendingAck  *stagedRSMApply
	incarnation uint64
	crashed     bool
	maxBatch    int
	lastSnap    NodeSnapshot // Retained only for crash-mode disk reads fallback
}

// RaftClusterSim deterministically runs three real Raft engines + real raftstore +
// real VDBRPC01 wire frames over ModeledFS with explicit logical-time packet control
// and an integrated RaftOracle invariant checker.
type RaftClusterSim struct {
	cfg     config.ClusterConfig
	simCfg  SimConfig
	rng     *detRandReader
	oracle  *RaftOracle
	now     uint64
	stepSeq uint64
	nextMsg uint64

	nodeOrder []string
	nodes     map[string]*simNode
	links     map[string]map[string]LinkFaultPolicy
	queue     []*InFlightMsg
	trace     []TraceEvent

	rsmChecker     *rsmoracle.ClusterChecker
	rsmEvents      []rsmoracle.RSMTraceEvent
	rsmWaiters     map[simWaiterKey]*SimWaiter
	rsmLastInvSeq  uint64
	rsmLastDeliver uint64
}

// NewRaftClusterSim initializes a fresh 3-node cluster with explicitly initialized directories.
func NewRaftClusterSim(cfg config.ClusterConfig, simCfg SimConfig) (*RaftClusterSim, error) {
	if simCfg.ElectionMinTicks == 0 {
		simCfg.ElectionMinTicks = 12
	}
	if simCfg.ElectionMaxTicks <= simCfg.ElectionMinTicks {
		simCfg.ElectionMaxTicks = simCfg.ElectionMinTicks * 2
	}
	if simCfg.HeartbeatTicks == 0 {
		simCfg.HeartbeatTicks = 3
	}
	if simCfg.RetryTicks == 0 {
		simCfg.RetryTicks = 2
	}

	rng := newDetRandReader(simCfg.Seed)
	sorted := cfg.SortedMembers()
	order := []string{sorted[0].NodeID, sorted[1].NodeID, sorted[2].NodeID}
	nodes := make(map[string]*simNode, 3)
	links := make(map[string]map[string]LinkFaultPolicy, 3)

	sim := &RaftClusterSim{
		cfg:       cfg,
		simCfg:    simCfg,
		rng:       rng,
		oracle:    NewRaftOracle(cfg),
		now:       100,
		nodeOrder: order,
		nodes:     nodes,
		links:     links,
	}
	if simCfg.EnableRSM {
		sim.initRSMSim(order, cfg.Limits)
	}

	initEffs := make(map[string]raft.Effects, 3)
	for i, id := range order {
		links[id] = make(map[string]LinkFaultPolicy, 3)
		for _, dst := range order {
			if id != dst {
				links[id][dst] = LinkFaultPolicy{MinDelay: 1, MaxDelay: 2}
			}
		}

		mfs := testkit.NewModeledFS()
		root := filepath.Join(string(filepath.Separator)+"sim", "cluster")
		mfs.SeedRootDir(filepath.Join(string(filepath.Separator) + "sim"))
		mfs.SeedRootDir(root)
		dir := filepath.Join(root, id)

		st, err := raftstore.Init(dir, cfg, id, raftstore.Options{FS: mfs})
		if err != nil {
			sim.Close()
			return nil, fmt.Errorf("init %s: %w", id, err)
		}
		ident, err := transport.NewClusterIdentity(cfg, id)
		if err != nil {
			_ = st.Close()
			sim.Close()
			return nil, err
		}
		alloc, err := transport.NewAttemptAllocatorFromReader(newDetRandReader(rng.nextU64()^uint64(i+1)), 1)
		if err != nil {
			_ = st.Close()
			sim.Close()
			return nil, err
		}

		n := &simNode{
			nodeID:      id,
			dir:         dir,
			mfs:         mfs,
			store:       st,
			identity:    ident,
			attempts:    alloc,
			consumer:    raft.NewTranscriptConsumer(),
			incarnation: 1,
			maxBatch:    simCfg.MaxEntriesPerBatch,
		}
		if simCfg.EnableRSM {
			m, rerr := sim.newNodeMachine(n.incarnation)
			if rerr != nil {
				_ = st.Close()
				sim.Close()
				return nil, rerr
			}
			n.rsm = m
		}
		eng, eff, err := raft.NewEngine(sim.now, sim.makeEngineCfg(id, n.incarnation, rng.nextU64(), n.maxBatch), st)
		if err != nil {
			_ = st.Close()
			sim.Close()
			return nil, err
		}
		n.eng = eng
		nodes[id] = n
		initEffs[id] = eff
	}

	for _, id := range order {
		if err := sim.recordAndEnqueueEffects(id, nodes[id], "init", initEffs[id]); err != nil {
			sim.Close()
			return nil, err
		}
	}

	if err := sim.verifyOracleStep("init", nil); err != nil {
		sim.Close()
		return nil, err
	}
	return sim, nil
}

func (s *RaftClusterSim) makeEngineCfg(nodeID string, inc, seed uint64, maxBatch int) raft.EngineConfig {
	cfg := raft.EngineConfig{
		Cluster:            s.cfg,
		LocalNodeID:        nodeID,
		Incarnation:        inc,
		RandSeed:           seed,
		ElectionMinTicks:   s.simCfg.ElectionMinTicks,
		ElectionMaxTicks:   s.simCfg.ElectionMaxTicks,
		HeartbeatTicks:     s.simCfg.HeartbeatTicks,
		RetryTicks:         s.simCfg.RetryTicks,
		MaxEntriesPerBatch: maxBatch,
		ConsumerAttached:   !s.simCfg.AllowNoConsumer,
		ConsumerMode:       "transcript",
		AllowNoConsumer:    s.simCfg.AllowNoConsumer,
	}
	if s.simCfg.EnableRSM {
		cfg.ConsumerAttached = true
		cfg.ConsumerMode = "replicated-rsm"
		cfg.AllowNoConsumer = false
		cfg.ResolveWaitersOnApply = true
		cfg.RequireLeaderNoopApplied = true
		cfg.MaxPendingWaiters = 64
	}
	return cfg
}

func (s *RaftClusterSim) Close() {
	for _, n := range s.nodes {
		if n != nil && n.store != nil {
			_ = n.store.Close()
			n.store = nil
		}
	}
}

func (s *RaftClusterSim) Now() uint64              { return s.now }
func (s *RaftClusterSim) Oracle() *RaftOracle      { return s.oracle }
func (s *RaftClusterSim) Trace() []TraceEvent      { return slices.Clone(s.trace) }
func (s *RaftClusterSim) InFlight() []*InFlightMsg { return slices.Clone(s.queue) }

// TraceJSONL serializes all recorded simulation trace events in canonical JSON Lines format.
func (s *RaftClusterSim) TraceJSONL() []byte {
	var buf bytes.Buffer
	for _, ev := range s.trace {
		b, _ := json.Marshal(ev)
		buf.Write(b)
		buf.WriteByte('\n')
	}
	return buf.Bytes()
}

func (s *RaftClusterSim) TraceDigestHex() string {
	sum := sha256.Sum256(s.TraceJSONL())
	return hex.EncodeToString(sum[:])
}

func (s *RaftClusterSim) NodeStatus(nodeID string) (raft.EngineStatus, bool) {
	n := s.nodes[nodeID]
	if n == nil || n.crashed || n.eng == nil {
		return raft.EngineStatus{}, false
	}
	return n.eng.Status(s.now), true
}

func (s *RaftClusterSim) StoreView(nodeID string) (raftstore.HardState, []wire.LogEntry) {
	n := s.nodes[nodeID]
	if n == nil {
		return raftstore.HardState{}, nil
	}
	if !n.crashed && n.store != nil {
		return n.store.HardState(), n.store.SnapshotLogView()
	}
	// Read persisted durable files directly for crashed nodes without mutating disk files!
	snap := s.readCrashedNodeDisk(n)
	entries := make([]wire.LogEntry, len(snap.Entries))
	for i, e := range snap.Entries {
		entries[i] = wire.LogEntry{Index: e.Index, Term: e.Term, Kind: e.Kind, Payload: bytes.Clone(e.Payload)}
	}
	return raftstore.HardState{CurrentTerm: snap.CurrentTerm, VotePresent: snap.VotePresent, VotedFor: snap.VotedFor}, entries
}

func (s *RaftClusterSim) SetLink(from, to string, policy LinkFaultPolicy) {
	if s.links[from] != nil {
		s.links[from][to] = policy
	}
}

func (s *RaftClusterSim) Partition(a, b string) {
	pa := s.links[a][b]
	pa.Blocked = true
	s.links[a][b] = pa
	pb := s.links[b][a]
	pb.Blocked = true
	s.links[b][a] = pb
}

func (s *RaftClusterSim) Isolate(nodeID string) {
	for _, peer := range s.nodeOrder {
		if peer != nodeID {
			s.Partition(nodeID, peer)
		}
	}
}

func (s *RaftClusterSim) HealAll() {
	for _, a := range s.nodeOrder {
		for _, b := range s.nodeOrder {
			if a != b {
				p := s.links[a][b]
				p.Blocked = false
				p.DropPermille = 0
				p.DupPermille = 0
				s.links[a][b] = p
			}
		}
	}
}

// ForceTimeout triggers an immediate legal election timer on nodeID by sampling the node's own
// active TimerGen at a logical time >= its pending timeout (used in scripted schedules).
func (s *RaftClusterSim) ForceTimeout(nodeID string) error {
	n := s.nodes[nodeID]
	if n == nil || n.crashed || n.eng == nil {
		return fmt.Errorf("cannot timeout crashed/unknown node %s", nodeID)
	}
	st := n.eng.Status(s.now)
	eff := n.eng.HandleElectionTimer(s.now+s.simCfg.ElectionMaxTicks+10, st.TimerGen)
	return s.applyTransition(nodeID, n, "force_timeout", eff)
}

func (s *RaftClusterSim) Advance(dt uint64) error {
	s.now += dt
	for _, id := range s.nodeOrder {
		n := s.nodes[id]
		if n.crashed || n.eng == nil {
			continue
		}
		eff := n.eng.Tick(s.now)
		if err := s.applyTransition(id, n, "tick", eff); err != nil {
			return err
		}
	}
	return s.DeliverDue()
}

func (s *RaftClusterSim) Propose(nodeID string, cmdBytes []byte) (raft.ProposalToken, uint64, error) {
	n := s.nodes[nodeID]
	if n == nil || n.crashed || n.eng == nil {
		return raft.ProposalToken{}, 0, fmt.Errorf("node %s unavailable", nodeID)
	}
	tok, wid, eff, err := n.eng.Propose(s.now, cmdBytes, true)
	if err != nil {
		return raft.ProposalToken{}, 0, err
	}
	if aerr := s.applyTransition(nodeID, n, "propose", eff); aerr != nil {
		return raft.ProposalToken{}, 0, aerr
	}
	return tok, wid, nil
}

func (s *RaftClusterSim) CrashNode(nodeID string, powerLoss bool) error {
	n := s.nodes[nodeID]
	if n == nil || n.crashed {
		return nil
	}
	n.lastSnap = s.snapshotNode(n)
	if n.eng != nil {
		_ = n.eng.Shutdown(s.now)
	}
	if n.store != nil {
		_ = n.store.Close()
	}
	n.eng = nil
	n.store = nil
	n.attempts = nil
	n.consumer = nil
	n.rsm = nil
	n.pendingAck = nil
	n.crashed = true
	if powerLoss {
		n.mfs.CrashPowerLoss()
	}
	s.stepSeq++
	ev := TraceEvent{
		StepSeq:     s.stepSeq,
		Time:        s.now,
		NodeID:      nodeID,
		Incarnation: n.incarnation,
		Action:      "crash",
		Detail:      fmt.Sprintf("power_loss=%v", powerLoss),
	}
	s.trace = append(s.trace, ev)
	if s.simCfg.EnableRSM {
		s.onRSMNodeCrash(nodeID, n.incarnation)
	}
	return s.verifyOracleStep("crash:"+nodeID, []TraceEvent{ev})
}

func (s *RaftClusterSim) RecoverNode(nodeID string) error {
	n := s.nodes[nodeID]
	if n == nil || !n.crashed {
		return nil
	}
	st, _, err := raftstore.Open(n.dir, s.cfg, nodeID, raftstore.Options{FS: n.mfs})
	if err != nil {
		return fmt.Errorf("RecoverNode Open(%s): %w", nodeID, err)
	}
	alloc, err := transport.NewAttemptAllocatorFromReader(newDetRandReader(s.rng.nextU64()^n.incarnation), 1)
	if err != nil {
		_ = st.Close()
		return err
	}
	n.incarnation++
	n.store = st
	n.attempts = alloc
	n.consumer = raft.NewTranscriptConsumer()
	if s.simCfg.EnableRSM {
		m, rerr := s.newNodeMachine(n.incarnation)
		if rerr != nil {
			_ = st.Close()
			return rerr
		}
		n.rsm = m
		n.pendingAck = nil
		s.onRSMNodeRecover(nodeID, n.incarnation)
	}
	n.crashed = false
	eng, eff, err := raft.NewEngine(s.now, s.makeEngineCfg(nodeID, n.incarnation, s.rng.nextU64(), n.maxBatch), st)
	if err != nil {
		_ = st.Close()
		return err
	}
	n.eng = eng
	return s.applyTransition(nodeID, n, "recover", eff)
}

// DropQueued removes in-flight packets matching predicate and optionally delivers transport errors cleanly.
func (s *RaftClusterSim) DropQueued(pred func(m *InFlightMsg) bool) int {
	kept := s.queue[:0]
	dropped := 0
	for _, m := range s.queue {
		if pred(m) {
			dropped++
			continue
		}
		kept = append(kept, m)
	}
	s.queue = kept
	return dropped
}

// DeliverMatching delivers the oldest queued packet matching pred; returns (true, err) if one existed.
func (s *RaftClusterSim) DeliverMatching(pred func(m *InFlightMsg) bool) (bool, error) {
	for idx, m := range s.queue {
		if pred(m) {
			s.queue = append(s.queue[:idx], s.queue[idx+1:]...)
			return true, s.deliverMsg(m)
		}
	}
	return false, nil
}

// DeliverAllMatching drains packets matching pred up to maxSteps cleanly.
func (s *RaftClusterSim) DeliverAllMatching(maxSteps int, pred func(m *InFlightMsg) bool) (int, error) {
	count := 0
	for count < maxSteps {
		found, err := s.DeliverMatching(pred)
		if err != nil {
			return count, err
		}
		if !found {
			break
		}
		count++
	}
	return count, nil
}

// DeliverDue delivers all messages whose DeliverAt <= s.now in stable arrival order.
func (s *RaftClusterSim) DeliverDue() error {
	for {
		pickedIdx := -1
		for i, m := range s.queue {
			if m.DeliverAt <= s.now {
				pickedIdx = i
				break
			}
		}
		if pickedIdx < 0 {
			return nil
		}
		m := s.queue[pickedIdx]
		s.queue = append(s.queue[:pickedIdx], s.queue[pickedIdx+1:]...)
		if err := s.deliverMsg(m); err != nil {
			return err
		}
	}
}

func (s *RaftClusterSim) deliverMsg(m *InFlightMsg) error {
	pol := s.links[m.From][m.To]
	if pol.Blocked {
		// Partition/blocked links fail outbound RPCs or return attempt timeout error for dropped replies
		// so peer inflight slots never wedge permanently across partition heal.
		if m.Kind == MsgRequest {
			s.enqueueNetworkError(m, errors.New("link partitioned"))
			return nil
		}
		if m.OpErr == nil {
			m.OpErr = errors.New("link partitioned (response blocked)")
		}
		m.FrameBytes = nil
	}

	if m.Kind == MsgRequest {
		dst := s.nodes[m.To]
		if dst == nil || dst.crashed || dst.eng == nil || dst.store == nil {
			s.enqueueNetworkError(m, errors.New("peer crashed/offline"))
			return nil
		}
		bounds, err := dst.identity.BoundsForMethod(m.Method)
		if err != nil {
			return err
		}
		frame, err := wire.DecodeFrame(m.FrameBytes, bounds)
		if err != nil {
			return fmt.Errorf("sim decode request frame: %w", err)
		}
		srcID, err := dst.identity.ValidateInboundHeader(frame.Header)
		if err != nil {
			return fmt.Errorf("sim validate inbound header: %w", err)
		}
		var respPayload wire.Payload
		var eff raft.Effects
		switch m.Method {
		case wire.MethodRequestVote:
			resp, e, rerr := dst.eng.HandleRequestVote(s.now, srcID, *frame.Payload.VoteReq)
			if rerr != nil {
				// Storage/unhealthy failure prevents response delivery; sender gets network failure.
				s.enqueueNetworkError(m, rerr)
				return s.applyTransition(m.To, dst, "recv_rv_err", e)
			}
			respPayload = wire.Payload{VoteResp: &resp}
			eff = e
		case wire.MethodAppendEntries:
			resp, e, aerr := dst.eng.HandleAppendEntries(s.now, srcID, *frame.Payload.AppendReq)
			if aerr != nil {
				s.enqueueNetworkError(m, aerr)
				return s.applyTransition(m.To, dst, "recv_ae_err", e)
			}
			respPayload = wire.Payload{AppendResp: &resp}
			eff = e
		default:
			return fmt.Errorf("unexpected method in sim: %v", m.Method)
		}

		// Record receiver transitions BEFORE scheduling reply back to sender.
		if err := s.applyTransition(m.To, dst, "recv_"+m.Method.String(), eff); err != nil {
			return err
		}

		respBytes, err := wire.EncodeFrame(wire.Frame{
			Header: wire.EnvelopeHeader{
				Version:       config.WireProtocolVersion,
				Direction:     wire.DirectionResponse,
				Method:        m.Method,
				Status:        wire.StatusOK,
				InstanceToken: frame.Header.InstanceToken,
				AttemptSeq:    frame.Header.AttemptSeq,
				Cluster:       s.cfg.ClusterID[:],
				Source:        []byte(m.To),
				Destination:   []byte(m.From),
			},
			Payload: respPayload,
		}, bounds)
		if err != nil {
			return fmt.Errorf("sim encode response frame: %w", err)
		}
		s.enqueueResponseFrame(m.To, m.From, m.Method, m.Meta, m.ReqPayload, respBytes, nil)
		return nil
	}

	// MsgResponse delivery back to original requester (m.To).
	sender := s.nodes[m.To]
	if sender == nil || sender.crashed || sender.eng == nil || sender.attempts == nil {
		return nil
	}
	if m.Meta.InstanceToken != sender.attempts.Token() {
		// Stale incarnation response cannot cross transport instance boundary.
		return nil
	}
	if m.OpErr != nil {
		var eff raft.Effects
		switch m.Method {
		case wire.MethodRequestVote:
			eff = sender.eng.HandleVoteResponse(s.now, m.From, m.Meta.Caller, *m.ReqPayload.VoteReq, wire.RequestVoteResponse{}, m.OpErr)
		case wire.MethodAppendEntries:
			eff = sender.eng.HandleAppendResponse(s.now, m.From, m.Meta.AttemptSeq, m.Meta.Caller, *m.ReqPayload.AppendReq, wire.AppendEntriesResponse{}, m.OpErr)
		}
		return s.applyTransition(m.To, sender, "resp_err", eff)
	}

	bounds, _ := sender.identity.BoundsForMethod(m.Method)
	respFrame, err := transport.ValidateCorrelatedResponse(m.Meta, m.ReqPayload, m.FrameBytes, bounds)
	if err != nil {
		var eff raft.Effects
		if m.Method == wire.MethodAppendEntries {
			eff = sender.eng.HandleAppendResponse(s.now, m.From, m.Meta.AttemptSeq, m.Meta.Caller, *m.ReqPayload.AppendReq, wire.AppendEntriesResponse{}, err)
		}
		return s.applyTransition(m.To, sender, "resp_invalid", eff)
	}

	var eff raft.Effects
	switch m.Method {
	case wire.MethodRequestVote:
		eff = sender.eng.HandleVoteResponse(s.now, m.From, m.Meta.Caller, *m.ReqPayload.VoteReq, *respFrame.Payload.VoteResp, nil)
	case wire.MethodAppendEntries:
		eff = sender.eng.HandleAppendResponse(s.now, m.From, m.Meta.AttemptSeq, m.Meta.Caller, *m.ReqPayload.AppendReq, *respFrame.Payload.AppendResp, nil)
	}
	return s.applyTransition(m.To, sender, "resp_"+m.Method.String(), eff)
}

func (s *RaftClusterSim) enqueueNetworkError(origReq *InFlightMsg, err error) {
	s.enqueueResponseFrame(origReq.To, origReq.From, origReq.Method, origReq.Meta, origReq.ReqPayload, nil, err)
}

func (s *RaftClusterSim) enqueueResponseFrame(from, to string, method wire.Method, origMeta transport.AttemptMeta, reqPayload wire.Payload, frameBytes []byte, opErr error) {
	pol := s.links[from][to]
	if pol.DropPermille > 0 && int(s.rng.nextU64()%1000) < pol.DropPermille {
		// Response dropped cleanly; leave request resolved only by retry/backoff if blocked,
		// OR deliver error after delay so peer unblocks inflight!
		if opErr == nil {
			opErr = errors.New("simulated response drop")
			frameBytes = nil
		}
	}
	delay := s.sampleDelay(pol)
	s.nextMsg++
	msg := &InFlightMsg{
		ID:         s.nextMsg,
		DeliverAt:  s.now + delay,
		Kind:       MsgResponse,
		From:       from,
		To:         to,
		Method:     method,
		Meta:       origMeta,
		ReqPayload: reqPayload,
		FrameBytes: frameBytes,
		OpErr:      opErr,
	}
	s.queue = append(s.queue, msg)
	if opErr == nil && pol.DupPermille > 0 && int(s.rng.nextU64()%1000) < pol.DupPermille {
		s.nextMsg++
		dup := *msg
		dup.ID = s.nextMsg
		dup.DeliverAt += 1
		dup.FrameBytes = bytes.Clone(msg.FrameBytes)
		s.queue = append(s.queue, &dup)
	}
}

func (s *RaftClusterSim) sampleDelay(pol LinkFaultPolicy) uint64 {
	if pol.MaxDelay <= pol.MinDelay {
		if pol.MinDelay == 0 {
			return 1
		}
		return pol.MinDelay
	}
	return pol.MinDelay + (s.rng.nextU64() % (pol.MaxDelay - pol.MinDelay + 1))
}

func (s *RaftClusterSim) applyTransition(nodeID string, n *simNode, action string, eff raft.Effects) error {
	if err := s.recordAndEnqueueEffects(nodeID, n, action, eff); err != nil {
		return err
	}
	if eff.WakeConsumer && !s.simCfg.AllowNoConsumer {
		if err := s.drainNodeConsumer(nodeID, n); err != nil {
			return err
		}
	}
	return nil
}

func (s *RaftClusterSim) drainNodeConsumer(nodeID string, n *simNode) error {
	if s.simCfg.EnableRSM {
		return s.drainRSMConsumer(nodeID, n)
	}
	for {
		rec, ok := n.eng.PopNextCommitRecord()
		if !ok {
			return nil
		}
		cerr := n.consumer.ConsumeCommitted(rec)
		ackEff, aerr := n.eng.AckCommit(s.now, rec.Incarnation, rec.Index, rec.Term, rec.PayloadSHA256, cerr)
		if err := s.recordAndEnqueueEffects(nodeID, n, "consumer_ack", ackEff); err != nil {
			return err
		}
		if cerr != nil || aerr != nil {
			return nil
		}
	}
}

func (s *RaftClusterSim) recordAndEnqueueEffects(nodeID string, n *simNode, action string, eff raft.Effects) error {
	var stepEvents []TraceEvent
	for _, de := range eff.Events {
		s.stepSeq++
		ev := TraceEvent{
			StepSeq:     s.stepSeq,
			Time:        s.now,
			NodeID:      nodeID,
			Incarnation: n.incarnation,
			Action:      action,
			Term:        de.Term,
			Index:       de.Index,
			Peer:        de.Peer,
			DiagKind:    de.Kind,
			Detail:      de.Detail,
		}
		stepEvents = append(stepEvents, ev)
		s.trace = append(s.trace, ev)
	}

	bounds, _ := n.identity.BoundsForMethod(wire.MethodAppendEntries)
	for _, rpc := range eff.SendRPCs {
		seq := rpc.AttemptID
		_, _ = n.attempts.NextSequence()
		meta := transport.AttemptMeta{
			ClusterID:     s.cfg.ClusterID,
			InstanceToken: n.attempts.Token(),
			AttemptSeq:    seq,
			SourceNodeID:  nodeID,
			TargetNodeID:  rpc.TargetPeer,
			Method:        rpc.Method,
			Caller:        rpc.Caller,
		}
		frameBytes, canonicalPayload, err := transport.BuildRequestFrame(meta, rpc.Payload, bounds)
		if err != nil {
			return fmt.Errorf("sim BuildRequestFrame(%s->%s %s): %w", nodeID, rpc.TargetPeer, rpc.Method, err)
		}
		pol := s.links[nodeID][rpc.TargetPeer]
		if pol.Blocked || (pol.DropPermille > 0 && int(s.rng.nextU64()%1000) < pol.DropPermille) {
			// Partitioned/dropped request generates delayed link error so leader unblocks inflight cleanly.
			s.enqueueResponseFrame(rpc.TargetPeer, nodeID, rpc.Method, meta, canonicalPayload, nil, errors.New("simulated network drop"))
			continue
		}
		delay := s.sampleDelay(pol)
		s.nextMsg++
		msg := &InFlightMsg{
			ID:         s.nextMsg,
			DeliverAt:  s.now + delay,
			Kind:       MsgRequest,
			From:       nodeID,
			To:         rpc.TargetPeer,
			Method:     rpc.Method,
			Meta:       meta,
			ReqPayload: canonicalPayload,
			FrameBytes: frameBytes,
			Term:       rpc.Term,
			EntryCount: rpc.EntryCount,
		}
		s.queue = append(s.queue, msg)
		if pol.DupPermille > 0 && int(s.rng.nextU64()%1000) < pol.DupPermille {
			s.nextMsg++
			dup := *msg
			dup.ID = s.nextMsg
			dup.DeliverAt += 1
			dup.FrameBytes = bytes.Clone(msg.FrameBytes)
			s.queue = append(s.queue, &dup)
		}
	}

	if s.simCfg.EnableRSM {
		s.recordRSMDiagAndWaiters(nodeID, n, action, eff)
	}
	return s.verifyOracleStep(action, stepEvents)
}

func (s *RaftClusterSim) verifyOracleStep(label string, events []TraceEvent) error {
	cp := s.Snapshot(label)
	if err := s.oracle.VerifyCheckpoint(cp, events); err != nil {
		return err
	}
	if s.simCfg.EnableRSM {
		return s.verifyRSMOracleStep()
	}
	return nil
}

// Snapshot builds an independent immutable ClusterCheckpoint of all 3 nodes.
func (s *RaftClusterSim) Snapshot(label string) ClusterCheckpoint {
	m := make(map[string]NodeSnapshot, len(s.nodeOrder))
	for _, id := range s.nodeOrder {
		m[id] = s.snapshotNode(s.nodes[id])
	}
	return ClusterCheckpoint{
		StepSeq: s.stepSeq,
		Time:    s.now,
		Label:   label,
		Nodes:   m,
	}
}

func (s *RaftClusterSim) snapshotNode(n *simNode) NodeSnapshot {
	if n == nil {
		return NodeSnapshot{Crashed: true, Role: raft.RoleFollower}
	}
	if n.crashed || n.store == nil || n.eng == nil {
		return s.readCrashedNodeDisk(n)
	}
	hs := n.store.HardState()
	rawEntries := n.store.SnapshotLogView()
	ents := make([]SnapshotEntry, len(rawEntries))
	for i, e := range rawEntries {
		ents[i] = snapshotEntryFromWire(e)
	}
	st := n.eng.Status(s.now)
	var tDig string
	if n.consumer != nil && st.ConsumedIndex > 0 {
		tDig, _ = n.consumer.DigestAt(st.ConsumedIndex)
	}
	return NodeSnapshot{
		NodeID:         n.nodeID,
		Incarnation:    n.incarnation,
		Healthy:        st.Healthy,
		Role:           st.Role,
		CurrentTerm:    hs.CurrentTerm,
		VotePresent:    hs.VotePresent,
		VotedFor:       hs.VotedFor,
		BaseIndex:      0,
		LastLogIndex:   st.LastLogIndex,
		LastLogTerm:    st.LastLogTerm,
		Entries:        ents,
		CommitIndex:    st.CommitIndex,
		ConsumedIndex:  st.ConsumedIndex,
		ConsumerFailed: st.ConsumerFailed,
		LeaderGen:      st.LeaderGen,
		TranscriptDig:  tDig,
	}
}

func (s *RaftClusterSim) readCrashedNodeDisk(n *simNode) NodeSnapshot {
	// Open without lock? No, crashed node already released lock on CrashNode; Verify reads without mutating!
	vrep, err := raftstore.Verify(n.dir, s.cfg, n.nodeID, raftstore.Options{FS: n.mfs})
	if err != nil {
		// Return last known stable snapshot with volatile fields zeroed.
		fallback := n.lastSnap
		fallback.Crashed = true
		fallback.Healthy = false
		fallback.Role = raft.RoleFollower
		fallback.CommitIndex = 0
		fallback.ConsumedIndex = 0
		fallback.LeaderGen = 0
		return fallback
	}
	// Open read-only temporarily? Verify already checked valid clean disk; read log directly via Open if needed.
	st, _, err := raftstore.Open(n.dir, s.cfg, n.nodeID, raftstore.Options{FS: n.mfs})
	if err != nil {
		fallback := n.lastSnap
		fallback.Crashed = true
		fallback.Healthy = false
		fallback.Role = raft.RoleFollower
		fallback.CommitIndex = 0
		fallback.ConsumedIndex = 0
		return fallback
	}
	rawEntries := st.SnapshotLogView()
	hs := st.HardState()
	_ = st.Close()
	ents := make([]SnapshotEntry, len(rawEntries))
	for i, e := range rawEntries {
		ents[i] = snapshotEntryFromWire(e)
	}
	return NodeSnapshot{
		NodeID:       n.nodeID,
		Incarnation:  n.incarnation,
		Crashed:      true,
		Healthy:      false,
		Role:         raft.RoleFollower,
		CurrentTerm:  hs.CurrentTerm,
		VotePresent:  hs.VotePresent,
		VotedFor:     hs.VotedFor,
		LastLogIndex: vrep.LastLogIndex,
		LastLogTerm:  vrep.LastLogTerm,
		Entries:      ents,
	}
}

// RunGeneratedSchedule executes a bounded adversarial randomized fault schedule on a fresh 3-node cluster
// followed by a healed recovery tail, verifying all invariants at every transition and returning trace digest.
func RunGeneratedSchedule(cfg config.ClusterConfig, seed uint64, faultSteps int, healSteps int) (TraceDigest string, events int, maxCommitted uint64, err error) {
	dig, evs, maxC, _, err := RunGeneratedScheduleWithTrace(cfg, seed, faultSteps, healSteps)
	return dig, evs, maxC, err
}

// RunGeneratedScheduleWithTrace behaves identically to RunGeneratedSchedule and also returns the JSONL trace.
func RunGeneratedScheduleWithTrace(cfg config.ClusterConfig, seed uint64, faultSteps int, healSteps int) (TraceDigest string, events int, maxCommitted uint64, traceJSONL []byte, err error) {
	sim, err := NewRaftClusterSim(cfg, SimConfig{
		Seed:             seed,
		ElectionMinTicks: 6,
		ElectionMaxTicks: 14,
		HeartbeatTicks:   2,
		RetryTicks:       2,
	})
	if err != nil {
		return "", 0, 0, nil, err
	}
	defer sim.Close()

	rng := newDetRandReader(seed ^ 0xA5A5A5A5A5A5A5A5)
	propSeq := uint64(1)
	order := sim.nodeOrder

	for step := 0; step < faultSteps; step++ {
		choice := rng.nextU64() % 100
		switch {
		case choice < 35:
			// Advance logical time and deliver due messages.
			if err := sim.Advance(1 + rng.nextU64()%4); err != nil {
				return "", len(sim.trace), sim.oracle.MaxCommitted(), nil, fmt.Errorf("seed=%d step=%d Advance: %w", seed, step, err)
			}
		case choice < 55:
			// Out-of-order single packet delivery.
			if q := sim.InFlight(); len(q) > 0 {
				pick := q[int(rng.nextU64()%uint64(len(q)))]
				if _, err := sim.DeliverMatching(func(m *InFlightMsg) bool { return m.ID == pick.ID }); err != nil {
					return "", len(sim.trace), sim.oracle.MaxCommitted(), nil, fmt.Errorf("seed=%d step=%d Deliver: %w", seed, step, err)
				}
			}
		case choice < 68:
			// Propose user command onto any current leader (if present).
			for _, id := range order {
				if st, ok := sim.NodeStatus(id); ok && st.Role == raft.RoleLeader {
					cmd, _ := model.EncodeUserCommand(model.UserCommand{
						ClientID:  model.ClientID{1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1, 1},
						Sequence:  model.Sequence(propSeq),
						Mutations: []model.Mutation{model.NewPutMutation([]byte(fmt.Sprintf("k%d", propSeq)), []byte(fmt.Sprintf("v%d", step)))},
					}, cfg.Limits)
					propSeq++
					_, _, _ = sim.Propose(id, cmd)
					break
				}
			}
		case choice < 80:
			// Network asymmetric policy / partition / heal.
			a := order[int(rng.nextU64()%3)]
			b := order[int(rng.nextU64()%3)]
			if a != b {
				sub := rng.nextU64() % 4
				switch sub {
				case 0:
					sim.SetLink(a, b, LinkFaultPolicy{Blocked: true})
				case 1:
					sim.SetLink(a, b, LinkFaultPolicy{MinDelay: 1, MaxDelay: 6, DropPermille: 200, DupPermille: 200})
				default:
					sim.HealAll()
				}
			}
		case choice < 90:
			// Crash at most 1 minority node cleanly (keeps 2 alive or crashes all on specific seeds).
			target := order[int(rng.nextU64()%3)]
			if err := sim.CrashNode(target, rng.nextU64()%2 == 0); err != nil {
				return "", len(sim.trace), sim.oracle.MaxCommitted(), nil, fmt.Errorf("seed=%d step=%d Crash(%s): %w", seed, step, target, err)
			}
		default:
			// Recover any crashed node cleanly.
			for _, id := range order {
				if _, ok := sim.NodeStatus(id); !ok {
					if err := sim.RecoverNode(id); err != nil {
						return "", len(sim.trace), sim.oracle.MaxCommitted(), nil, fmt.Errorf("seed=%d step=%d Recover(%s): %w", seed, step, id, err)
					}
					break
				}
			}
		}
	}

	if healSteps > 0 {
		sim.HealAll()
		for _, id := range order {
			if err := sim.RecoverNode(id); err != nil {
				return "", len(sim.trace), sim.oracle.MaxCommitted(), nil, err
			}
		}
		// Flush queued stale drops cleanly across ticks and drive eventual progress.
		for tstep := 0; tstep < healSteps; tstep++ {
			if err := sim.Advance(2); err != nil {
				return "", len(sim.trace), sim.oracle.MaxCommitted(), nil, fmt.Errorf("seed=%d heal=%d Advance: %w", seed, tstep, err)
			}
			for _, id := range order {
				if st, ok := sim.NodeStatus(id); ok && st.Role == raft.RoleLeader && st.CurrentTermEntryCommitted {
					cmd, _ := model.EncodeUserCommand(model.UserCommand{
						ClientID:  model.ClientID{2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2, 2},
						Sequence:  model.Sequence(propSeq),
						Mutations: []model.Mutation{model.NewPutMutation([]byte("final"), []byte(fmt.Sprintf("%d", propSeq)))},
					}, cfg.Limits)
					propSeq++
					if tstep == healSteps/2 {
						_, _, _ = sim.Propose(id, cmd)
					}
					break
				}
			}
		}
	}

	// Keep sort import explicitly exercised if needed.
	_ = sort.StringsAreSorted
	rawTrace := sim.TraceJSONL()
	sum := sha256.Sum256(rawTrace)
	return hex.EncodeToString(sum[:]), len(sim.trace), sim.oracle.MaxCommitted(), rawTrace, nil
}
