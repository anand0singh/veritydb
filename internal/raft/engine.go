package raft

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"sort"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raftstore"
	"veritydb/internal/transport"
	"veritydb/internal/transport/wire"
)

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

func (r *splitMix64) uniformRange(minVal, maxExclusive uint64) uint64 {
	if maxExclusive <= minVal {
		return minVal
	}
	span := maxExclusive - minVal
	return minVal + (r.next() % span)
}

type peerProgress struct {
	nodeID          string
	nextIndex       uint64
	matchIndex      uint64
	inflight        bool
	snapInflight    bool
	activeAttemptID uint64
	retryDue        uint64
	contradicted    bool
	consecutiveErrs uint64
}

type pendingWaiter struct {
	waiterID uint64
	token    ProposalToken
}

type pendingBarrierWaiter struct {
	waiterID uint64
	token    ReadBarrierToken
}

// Engine implements VerityDB's synchronous, deterministic single-owner Raft state machine.
// Engine contains zero goroutines, zero sockets, zero mutexes, and zero wall-clock reads;
// callers (raft.Node or the deterministic simulator) serialize all events through one owner.
type Engine struct {
	cfg          EngineConfig
	store        ConsensusStore
	rng          *splitMix64
	localID      string
	sortedVoters [config.ExpectedVoterCount]string
	voterSet     map[string]bool
	remotePeers  []string

	role        Role
	healthy     bool
	unhealthyRe string

	leaderHint     string
	leaderHintTerm uint64

	basePos                   raftstore.LogPos
	applyGen                  uint64
	selfMatch                 uint64
	commitIndex               uint64
	consumedIndex             uint64
	consumerInflightIdx       uint64
	consumerFailed            bool
	currentTermEntryCommitted bool
	currentTermNoopIndex      uint64
	recoveryTargetIndex       uint64
	localReadReady            bool

	timerGen         uint64
	electionDeadline uint64
	electionGen      uint64
	votesGranted     map[string]bool

	leaderGen    uint64
	heartbeatDue uint64
	peers        map[string]*peerProgress

	nextAttemptID        uint64
	nextWaiterID         uint64
	waiters              map[uint64]pendingWaiter
	nextBarrierAttemptID uint64
	nextBarrierWaiterID  uint64
	barrierWaiters       map[uint64]pendingBarrierWaiter
	eventSeq             uint64
}

// NewEngine constructs an Engine initialized from an already-validated durable store in follower state.
// Commit and consumer positions start strictly at zero (BaseIndex) per Phase 06 volatile commit rules.
func NewEngine(now uint64, cfg EngineConfig, store ConsensusStore) (*Engine, Effects, error) {
	if store == nil {
		return nil, Effects{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "store", "ConsensusStore is required")
	}
	if err := raftstore.ValidateClusterConfig(cfg.Cluster); err != nil {
		return nil, Effects{}, err
	}
	if _, ok := cfg.Cluster.MemberByNodeID(cfg.LocalNodeID); !ok {
		return nil, Effects{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "node_id",
			"local node %q missing from cluster membership", cfg.LocalNodeID)
	}
	if cfg.Incarnation == 0 {
		return nil, Effects{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "incarnation", "incarnation must be positive")
	}
	if cfg.ElectionMinTicks == 0 || cfg.ElectionMaxTicks <= cfg.ElectionMinTicks || cfg.HeartbeatTicks == 0 {
		return nil, Effects{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "timing",
			"invalid positive timer configuration for Engine")
	}
	if cfg.MaxPendingWaiters <= 0 {
		cfg.MaxPendingWaiters = 128
	}
	if cfg.MaxPendingBarriers <= 0 {
		cfg.MaxPendingBarriers = 64
	}
	if cfg.ConsumerMode == "" {
		if cfg.ConsumerAttached {
			cfg.ConsumerMode = "transcript"
		} else {
			cfg.ConsumerMode = "none"
		}
	}
	if err := store.Healthy(); err != nil {
		return nil, Effects{}, err
	}
	bPos := store.BasePos()

	sorted := cfg.Cluster.SortedMembers()
	var sv [config.ExpectedVoterCount]string
	vSet := make(map[string]bool, config.ExpectedVoterCount)
	var remotes []string
	peersMap := make(map[string]*peerProgress, config.ExpectedVoterCount-1)
	for i, m := range sorted {
		sv[i] = m.NodeID
		vSet[m.NodeID] = true
		if m.NodeID != cfg.LocalNodeID {
			remotes = append(remotes, m.NodeID)
			peersMap[m.NodeID] = &peerProgress{nodeID: m.NodeID, nextIndex: bPos.Index + 1}
		}
	}
	sort.Strings(remotes)

	e := &Engine{
		cfg:            cfg,
		store:          store,
		rng:            newSplitMix64(cfg.RandSeed),
		localID:        cfg.LocalNodeID,
		sortedVoters:   sv,
		voterSet:       vSet,
		remotePeers:    remotes,
		role:           RoleFollower,
		healthy:        true,
		basePos:        bPos,
		applyGen:       1,
		selfMatch:      store.LastPos().Index,
		commitIndex:    bPos.Index,
		consumedIndex:  bPos.Index,
		localReadReady: bPos.Index > 0,
		votesGranted:   make(map[string]bool, config.ExpectedVoterCount),
		peers:          peersMap,
		waiters:        make(map[uint64]pendingWaiter),
		barrierWaiters: make(map[uint64]pendingBarrierWaiter),
	}

	var eff Effects
	hs := store.HardState()
	e.emitDiag(&eff, now, DiagProcessStarted, hs.CurrentTerm, e.selfMatch, "", "",
		fmt.Sprintf("role=FOLLOWER last_term=%d", store.LastPos().Term))
	e.resetElectionTimerLocked(now, &eff)
	return e, eff, nil
}

func checkedAddUint64(base, delta uint64) uint64 {
	if delta > math.MaxUint64-base {
		return math.MaxUint64
	}
	return base + delta
}

func (e *Engine) emitDiag(eff *Effects, now uint64, kind DiagEventKind, term, index uint64, peer, digestHex, detail string) {
	e.eventSeq++
	eff.Events = append(eff.Events, DiagEvent{
		Seq:         e.eventSeq,
		Time:        now,
		NodeID:      e.localID,
		Incarnation: e.cfg.Incarnation,
		Kind:        kind,
		Term:        term,
		Index:       index,
		Peer:        peer,
		DigestHex:   digestHex,
		Detail:      detail,
	})
}

func (e *Engine) failClosedLocked(now uint64, reason string, err error, eff *Effects) {
	e.healthy = false
	if err != nil {
		e.unhealthyRe = fmt.Sprintf("%s: %v", reason, err)
	} else {
		e.unhealthyRe = reason
	}
	e.role = RoleFollower
	e.timerGen++
	e.electionGen++
	e.leaderGen++
	e.currentTermNoopIndex = 0
	e.localReadReady = false
	e.cancelLeaderAttemptsLocked()
	storageErr := model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "raft", reason, err)
	e.resolveAllWaitersUnknownLocked(storageErr, eff)
	e.cancelAllBarrierWaitersLocked(now, storageErr, "storage_unhealthy", eff)
	hs := e.store.HardState()
	e.emitDiag(eff, now, DiagStorageUnhealthy, hs.CurrentTerm, e.store.LastPos().Index, "", "", e.unhealthyRe)
}

func (e *Engine) resetElectionTimerLocked(now uint64, eff *Effects) {
	e.timerGen++
	timeout := e.rng.uniformRange(e.cfg.ElectionMinTicks, e.cfg.ElectionMaxTicks)
	deadline := checkedAddUint64(now, timeout)
	e.electionDeadline = deadline
	eff.NewElectionTimer = &TimerSchedule{
		Kind:     "election",
		TimerGen: e.timerGen,
		Deadline: deadline,
	}
}

func (e *Engine) cancelLeaderAttemptsLocked() {
	for _, p := range e.peers {
		p.inflight = false
		p.snapInflight = false
		p.activeAttemptID = 0
		p.retryDue = 0
	}
}

func (e *Engine) resolveAllWaitersUnknownLocked(err error, eff *Effects) {
	if len(e.waiters) == 0 {
		return
	}
	ids := make([]uint64, 0, len(e.waiters))
	for id := range e.waiters {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		w := e.waiters[id]
		delete(e.waiters, id)
		eff.ResolvedWaiters = append(eff.ResolvedWaiters, WaiterResolution{
			WaiterID: id,
			Result: ProposalResult{
				Token:    w.token,
				Admitted: true,
				Outcome:  ProposalUnknown,
				Err:      err,
			},
		})
		if e.cfg.ResolveWaitersOnApply {
			e.emitDiag(eff, 0, DiagWaiterUnknown, w.token.Term, w.token.Index, "", hex.EncodeToString(w.token.CommandSHA256[:8]), "unknown_waiter")
		}
	}
}

func (e *Engine) cancelAllBarrierWaitersLocked(now uint64, err error, reason string, eff *Effects) {
	if len(e.barrierWaiters) == 0 {
		return
	}
	ids := make([]uint64, 0, len(e.barrierWaiters))
	for id := range e.barrierWaiters {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		w := e.barrierWaiters[id]
		delete(e.barrierWaiters, id)
		eff.ResolvedBarriers = append(eff.ResolvedBarriers, BarrierWaiterResolution{
			WaiterID: id,
			Result: ReadBarrierResult{
				Token:      w.token,
				Admitted:   true,
				Authorized: false,
				Err:        err,
			},
		})
		e.emitDiag(eff, now, DiagReadBarrierCanceled, w.token.Term, w.token.Index, "", "",
			fmt.Sprintf("attempt=%d reason=%s", w.token.AttemptID, reason))
	}
}

func (e *Engine) stepDownLocked(now uint64, newTerm uint64, clearHint bool, reason string, eff *Effects) error {
	wasLeader := e.role == RoleLeader
	wasCand := e.role == RoleCandidate
	if err := e.store.UpdateHardState(newTerm, ""); err != nil {
		e.failClosedLocked(now, "failed persisting higher term", err, eff)
		return err
	}
	e.emitDiag(eff, now, DiagTermPersisted, newTerm, e.store.LastPos().Index, "", "", "voted_for=absent")

	e.role = RoleFollower
	e.votesGranted = make(map[string]bool, config.ExpectedVoterCount)
	e.electionGen++
	if clearHint {
		e.leaderHint = ""
		e.leaderHintTerm = 0
	}
	if wasLeader {
		e.leaderGen++
		eff.CancelLeader = true
		e.cancelLeaderAttemptsLocked()
		e.currentTermEntryCommitted = false
		e.currentTermNoopIndex = 0
		stepErr := model.FormatCodedError(model.ErrNotLeader, model.CategoryLeadership, "role",
			"leader stepped down to higher term %d before proposal commit confirmed", newTerm)
		e.resolveAllWaitersUnknownLocked(stepErr, eff)
		e.cancelAllBarrierWaitersLocked(now, model.FormatCodedError(model.ErrNotLeader, model.CategoryLeadership, "role",
			"leader stepped down to higher term %d before read barrier authorized", newTerm), "step_down", eff)
	} else if wasCand {
		eff.CancelElection = e.activeElectionKeysLocked(e.electionGen - 1)
	}
	if wasLeader || wasCand {
		e.emitDiag(eff, now, DiagStepDown, newTerm, e.store.LastPos().Index, "", "", reason)
	}
	e.resetElectionTimerLocked(now, eff)
	return nil
}

func (e *Engine) activeElectionKeysLocked(gen uint64) []AttemptKey {
	keys := make([]AttemptKey, 0, len(e.remotePeers))
	for _, id := range e.remotePeers {
		keys = append(keys, AttemptKey{TargetPeer: id, Method: wire.MethodRequestVote, Generation: gen})
	}
	return keys
}

// Tick processes a periodic logical/monotonic clock sample cleanly inside the owner.
func (e *Engine) Tick(now uint64) Effects {
	var eff Effects
	if !e.healthy {
		return eff
	}
	if e.role == RoleLeader {
		heartbeatDue := now >= e.heartbeatDue
		if heartbeatDue {
			e.heartbeatDue = checkedAddUint64(now, e.cfg.HeartbeatTicks)
			hb := e.heartbeatDue
			eff.NewHeartbeatDue = &hb
		}
		e.sendAppendToPeersLocked(now, heartbeatDue, &eff)
		return eff
	}
	if now >= e.electionDeadline {
		e.startElectionLocked(now, "election_timeout", &eff)
	}
	return eff
}

// HandleElectionTimer handles an explicit timer wakeup for timerGen, ignoring stale/early events.
func (e *Engine) HandleElectionTimer(now uint64, timerGen uint64) Effects {
	var eff Effects
	if !e.healthy || e.role == RoleLeader {
		return eff
	}
	if timerGen != e.timerGen || now < e.electionDeadline {
		return eff
	}
	e.startElectionLocked(now, "election_timer_gen", &eff)
	return eff
}

// HandleHeartbeatTimer fires periodic leader heartbeats and bounded retries cleanly.
func (e *Engine) HandleHeartbeatTimer(now uint64) Effects {
	var eff Effects
	if !e.healthy || e.role != RoleLeader {
		return eff
	}
	if now >= e.heartbeatDue {
		e.heartbeatDue = checkedAddUint64(now, e.cfg.HeartbeatTicks)
		hb := e.heartbeatDue
		eff.NewHeartbeatDue = &hb
		e.sendAppendToPeersLocked(now, true, &eff)
	}
	return eff
}

func (e *Engine) startElectionLocked(now uint64, reason string, eff *Effects) {
	hs := e.store.HardState()
	if hs.CurrentTerm == math.MaxUint64 {
		e.failClosedLocked(now, "term counter exhausted before wrap",
			model.NewError(model.ErrLimitExceeded, model.CategoryInternal, "current_term", "uint64 max term reached"), eff)
		return
	}
	nextTerm := hs.CurrentTerm + 1

	// Mandatory Section 3.1/4.2 ordering: persist (CurrentTerm+1, self) BEFORE emitting any RequestVote.
	if err := e.store.UpdateHardState(nextTerm, e.localID); err != nil {
		e.failClosedLocked(now, "failed persisting candidate self-vote", err, eff)
		return
	}
	e.emitDiag(eff, now, DiagTermPersisted, nextTerm, e.store.LastPos().Index, e.localID, "", "self_vote")

	if e.role == RoleCandidate {
		eff.CancelElection = e.activeElectionKeysLocked(e.electionGen)
	}
	e.role = RoleCandidate
	e.leaderHint = ""
	e.leaderHintTerm = 0
	e.electionGen++
	e.votesGranted = map[string]bool{e.localID: true}
	e.resetElectionTimerLocked(now, eff)

	lastPos := e.store.LastPos()
	e.emitDiag(eff, now, DiagElectionStarted, nextTerm, lastPos.Index, "", "",
		fmt.Sprintf("%s last_term=%d gen=%d", reason, lastPos.Term, e.electionGen))

	for _, peerID := range e.remotePeers {
		e.nextAttemptID++
		eff.SendRPCs = append(eff.SendRPCs, OutboundRPC{
			AttemptID:  e.nextAttemptID,
			TargetPeer: peerID,
			Method:     wire.MethodRequestVote,
			Caller: transport.CallerContext{
				Generation: e.electionGen,
				Purpose:    "request-vote",
			},
			Payload: wire.Payload{
				VoteReq: &wire.RequestVoteRequest{
					CandidateTerm: nextTerm,
					LastLogIndex:  lastPos.Index,
					LastLogTerm:   lastPos.Term,
				},
			},
			Term:       nextTerm,
			Generation: e.electionGen,
		})
	}
}

// HandleRequestVote executes durable term/vote checks and log freshness comparison under the single owner.
func (e *Engine) HandleRequestVote(now uint64, srcPeer string, req wire.RequestVoteRequest) (wire.RequestVoteResponse, Effects, error) {
	var eff Effects
	if !e.healthy {
		return wire.RequestVoteResponse{}, eff, model.NewError(model.ErrPoisoned, model.CategoryStorage, "engine", "node consensus engine unhealthy")
	}
	if !e.voterSet[srcPeer] || srcPeer == e.localID {
		return wire.RequestVoteResponse{}, eff, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "source",
			"unknown or self RequestVote source %q", srcPeer)
	}
	if req.CandidateTerm == 0 || (req.LastLogIndex == 0) != (req.LastLogTerm == 0) || req.LastLogTerm > req.CandidateTerm {
		return wire.RequestVoteResponse{}, eff, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "request_vote",
			"invalid RequestVote fields")
	}

	hs := e.store.HardState()
	if req.CandidateTerm < hs.CurrentTerm {
		return wire.RequestVoteResponse{Term: hs.CurrentTerm, VoteGranted: false}, eff, nil
	}
	if req.CandidateTerm > hs.CurrentTerm {
		if err := e.stepDownLocked(now, req.CandidateTerm, true, "higher_term_request_vote", &eff); err != nil {
			return wire.RequestVoteResponse{}, eff, err
		}
		hs = e.store.HardState()
	}

	lastPos := e.store.LastPos()
	fresh := IsCandidateLogAtLeastAsUpToDate(req.LastLogTerm, req.LastLogIndex, lastPos.Term, lastPos.Index)
	canGrant := fresh && (!hs.VotePresent || hs.VotedFor == srcPeer)
	if !canGrant {
		// Denied same-term outdated request does NOT reset election timer (P06-ELC-07).
		return wire.RequestVoteResponse{Term: hs.CurrentTerm, VoteGranted: false}, eff, nil
	}

	if !hs.VotePresent {
		// Durable persistence MUST succeed before returning VoteGranted=true.
		if err := e.store.UpdateHardState(hs.CurrentTerm, srcPeer); err != nil {
			e.failClosedLocked(now, "failed persisting remote vote grant", err, &eff)
			return wire.RequestVoteResponse{}, eff, err
		}
	}
	e.resetElectionTimerLocked(now, &eff)
	e.emitDiag(&eff, now, DiagVoteGranted, hs.CurrentTerm, lastPos.Index, srcPeer, "", "granted=true")
	return wire.RequestVoteResponse{Term: hs.CurrentTerm, VoteGranted: true}, eff, nil
}

// HandleVoteResponse validates correlated vote responses, adopting higher terms first even for stale
// attempts, counting distinct voter grants only in matching (Candidate, term, electionGen), and
// appending the mandatory leadership no-op before accepting progress.
func (e *Engine) HandleVoteResponse(
	now uint64,
	peerID string,
	caller transport.CallerContext,
	req wire.RequestVoteRequest,
	resp wire.RequestVoteResponse,
	opErr error,
) Effects {
	var eff Effects
	if !e.healthy || !e.voterSet[peerID] || peerID == e.localID {
		return eff
	}
	if opErr != nil {
		// Network error on RequestVote cannot manufacture votes or change terms.
		return eff
	}
	hs := e.store.HardState()
	if resp.Term > hs.CurrentTerm {
		_ = e.stepDownLocked(now, resp.Term, true, "higher_term_vote_response", &eff)
		return eff
	}
	if e.role != RoleCandidate || caller.Generation != e.electionGen {
		return eff
	}
	if req.CandidateTerm != hs.CurrentTerm || resp.Term != hs.CurrentTerm || !resp.VoteGranted {
		return eff
	}
	if e.votesGranted[peerID] {
		return eff // Duplicate grant from same peer does not count twice.
	}
	e.votesGranted[peerID] = true
	if len(e.votesGranted) >= 2 {
		e.becomeLeaderLocked(now, &eff)
	}
	return eff
}

func (e *Engine) becomeLeaderLocked(now uint64, eff *Effects) {
	hs := e.store.HardState()
	preNoop := e.store.LastPos().Index
	if preNoop >= raftstore.MaxRepresentableLogIndex {
		e.failClosedLocked(now, "log index exhausted before leadership noop",
			model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "log_index", "max representable log index reached"), eff)
		return
	}

	e.leaderGen++
	e.role = RoleLeader
	e.timerGen++
	e.leaderHint = e.localID
	e.leaderHintTerm = hs.CurrentTerm
	e.currentTermEntryCommitted = false
	eff.CancelElection = e.activeElectionKeysLocked(e.electionGen)

	noopIdx := preNoop + 1
	e.currentTermNoopIndex = noopIdx
	for _, p := range e.peers {
		p.matchIndex = 0
		p.nextIndex = noopIdx
		p.inflight = false
		p.snapInflight = false
		p.activeAttemptID = 0
		p.retryDue = 0
		p.contradicted = false
		p.consecutiveErrs = 0
	}

	// Unique internal leadership no-op appended and synced BEFORE self-match or peer replication.
	noopEntry := wire.LogEntry{
		Index: noopIdx,
		Term:  hs.CurrentTerm,
		Kind:  wire.EntryKindNoop,
	}
	if err := e.store.AppendEntries([]wire.LogEntry{noopEntry}); err != nil {
		e.failClosedLocked(now, "failed syncing leadership no-op", err, eff)
		return
	}
	e.selfMatch = noopIdx
	e.emitDiag(eff, now, DiagLeaderElected, hs.CurrentTerm, noopIdx, "", "", fmt.Sprintf("leader_gen=%d", e.leaderGen))
	e.emitDiag(eff, now, DiagEntrySynced, hs.CurrentTerm, noopIdx, "", "", "noop")

	e.heartbeatDue = checkedAddUint64(now, e.cfg.HeartbeatTicks)
	hb := e.heartbeatDue
	eff.NewHeartbeatDue = &hb
	e.sendAppendToPeersLocked(now, true, eff)
}

// HandleAppendEntries performs term adoption, same-term leader contradiction detection,
// pure reconciliation planning, durable append/generation-replace, and bounded commit advancement.
func (e *Engine) HandleAppendEntries(now uint64, srcPeer string, req wire.AppendEntriesRequest) (wire.AppendEntriesResponse, Effects, error) {
	var eff Effects
	if !e.healthy {
		return wire.AppendEntriesResponse{}, eff, model.NewError(model.ErrPoisoned, model.CategoryStorage, "engine", "node consensus engine unhealthy")
	}
	if !e.voterSet[srcPeer] || srcPeer == e.localID {
		return wire.AppendEntriesResponse{}, eff, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "source",
			"unknown or self AppendEntries source %q", srcPeer)
	}
	if err := raftstore.ValidateIncomingEntries(req.LeaderTerm, req.PrevLogIndex, req.PrevLogTerm, req.Entries, e.cfg.Cluster.Limits); err != nil {
		return wire.AppendEntriesResponse{}, eff, err
	}

	hs := e.store.HardState()
	if req.LeaderTerm < hs.CurrentTerm {
		return wire.AppendEntriesResponse{Term: hs.CurrentTerm, Success: false, ConflictKind: wire.ConflictNone}, eff, nil
	}
	if req.LeaderTerm > hs.CurrentTerm {
		if err := e.stepDownLocked(now, req.LeaderTerm, true, "higher_term_append_entries", &eff); err != nil {
			return wire.AppendEntriesResponse{}, eff, err
		}
		hs = e.store.HardState()
	} else {
		// Same term: impossible two leaders check, or candidate steps down preserving VotedFor!
		if e.role == RoleLeader {
			err := model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "leader_term",
				"same-term leader contradiction detected from %q in term %d", srcPeer, hs.CurrentTerm)
			e.failClosedLocked(now, "same-term dual-leader contradiction", err, &eff)
			return wire.AppendEntriesResponse{}, eff, err
		}
		if e.role == RoleCandidate {
			e.role = RoleFollower
			eff.CancelElection = e.activeElectionKeysLocked(e.electionGen)
			e.electionGen++
			e.votesGranted = make(map[string]bool, config.ExpectedVoterCount)
			e.emitDiag(&eff, now, DiagStepDown, hs.CurrentTerm, e.store.LastPos().Index, srcPeer, "", "same_term_leader_append")
		}
	}

	// Valid current-term leader contact resets election timer and updates leader hint even on log mismatch.
	e.leaderHint = srcPeer
	e.leaderHintTerm = hs.CurrentTerm
	e.resetElectionTimerLocked(now, &eff)

	plan, err := e.store.PlanAppendReconciliation(e.commitIndex, hs.CurrentTerm, req.PrevLogIndex, req.PrevLogTerm, req.Entries)
	if err != nil {
		return wire.AppendEntriesResponse{}, eff, err
	}

	switch plan.Action {
	case raftstore.ReconcileFailCompactedBase:
		// Phase 10: report compacted durable base without fabricating matchIndex.
		return wire.AppendEntriesResponse{
			Term:          hs.CurrentTerm,
			Success:       false,
			ConflictKind:  wire.ConflictCompactedBoundary,
			ConflictIndex: e.basePos.Index,
			ConflictTerm:  e.basePos.Term,
		}, eff, nil

	case raftstore.ReconcileFailContradiction, raftstore.ReconcileFailProtectedCommit:
		iErr := model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "reconcile", plan.Reason)
		e.failClosedLocked(now, "invariant failure during AppendEntries reconciliation", iErr, &eff)
		return wire.AppendEntriesResponse{}, eff, iErr

	case raftstore.ReconcileRejectMissingSuffix:
		return wire.AppendEntriesResponse{
			Term:          hs.CurrentTerm,
			Success:       false,
			ConflictKind:  wire.ConflictMissingSuffix,
			ConflictIndex: plan.ConflictIndex,
		}, eff, nil

	case raftstore.ReconcileRejectConflictTerm:
		return wire.AppendEntriesResponse{
			Term:          hs.CurrentTerm,
			Success:       false,
			ConflictKind:  wire.ConflictConflictingTerm,
			ConflictIndex: plan.ConflictIndex,
			ConflictTerm:  plan.ConflictTerm,
		}, eff, nil

	case raftstore.ReconcileAppendSuffix:
		if err := e.store.AppendEntries(plan.MutateEntries); err != nil {
			e.failClosedLocked(now, "durable AppendEntries failed", err, &eff)
			return wire.AppendEntriesResponse{}, eff, err
		}
		e.selfMatch = e.store.LastPos().Index
		e.emitDiag(&eff, now, DiagEntrySynced, hs.CurrentTerm, e.selfMatch, srcPeer, "",
			fmt.Sprintf("appended=%d verified=%d", len(plan.MutateEntries), plan.VerifiedMatch))

	case raftstore.ReconcileReplaceSuffix:
		if err := e.store.ReplaceSuffix(plan.ConflictIndex, plan.MutateEntries); err != nil {
			e.failClosedLocked(now, "durable ReplaceSuffix failed", err, &eff)
			return wire.AppendEntriesResponse{}, eff, err
		}
		e.selfMatch = e.store.LastPos().Index
		e.emitDiag(&eff, now, DiagSuffixSelected, hs.CurrentTerm, plan.ConflictIndex, srcPeer, "",
			fmt.Sprintf("replaced=%d verified=%d", len(plan.MutateEntries), plan.VerifiedMatch))

	case raftstore.ReconcileNoMutation:
		e.selfMatch = e.store.LastPos().Index
	}

	e.emitDiag(&eff, now, DiagAppendVerified, hs.CurrentTerm, plan.VerifiedMatch, srcPeer, "",
		fmt.Sprintf("entries=%d", len(req.Entries)))

	if req.LeaderCommit > e.commitIndex {
		newCommit := req.LeaderCommit
		if plan.VerifiedMatch < newCommit {
			newCommit = plan.VerifiedMatch
		}
		if e.selfMatch < newCommit {
			newCommit = e.selfMatch
		}
		if newCommit > e.commitIndex {
			e.commitIndex = newCommit
			e.maybePinRecoveryTargetLocked()
			e.emitDiag(&eff, now, DiagCommitAdvanced, hs.CurrentTerm, e.commitIndex, srcPeer, "", "follower")
			if e.cfg.ConsumerAttached && !e.consumerFailed {
				eff.WakeConsumer = true
			}
		}
	}

	return wire.AppendEntriesResponse{
		Term:       hs.CurrentTerm,
		Success:    true,
		MatchIndex: plan.VerifiedMatch,
	}, eff, nil
}

// HandleAppendResponse processes an outbound AppendEntries completion (error or correlated reply).
func (e *Engine) HandleAppendResponse(
	now uint64,
	peerID string,
	attemptID uint64,
	caller transport.CallerContext,
	req wire.AppendEntriesRequest,
	resp wire.AppendEntriesResponse,
	opErr error,
) Effects {
	var eff Effects
	if !e.healthy || !e.voterSet[peerID] || peerID == e.localID {
		return eff
	}
	p := e.peers[peerID]

	if opErr != nil {
		if e.role == RoleLeader && caller.Generation == e.leaderGen && p.inflight && p.activeAttemptID == attemptID {
			p.inflight = false
			p.activeAttemptID = 0
			p.consecutiveErrs++
			p.retryDue = checkedAddUint64(now, e.cfg.RetryTicks)
		}
		return eff
	}

	hs := e.store.HardState()
	if resp.Term > hs.CurrentTerm {
		_ = e.stepDownLocked(now, resp.Term, true, "higher_term_append_response", &eff)
		return eff
	}

	if e.role != RoleLeader || caller.Generation != e.leaderGen || req.LeaderTerm != hs.CurrentTerm {
		return eff
	}
	if !p.inflight || p.snapInflight || p.activeAttemptID != attemptID || resp.Term != hs.CurrentTerm {
		return eff
	}

	p.inflight = false
	p.activeAttemptID = 0
	p.retryDue = 0
	p.consecutiveErrs = 0

	if resp.Success {
		expectedEnd := req.PrevLogIndex + uint64(len(req.Entries))
		if resp.MatchIndex != expectedEnd || resp.ConflictKind != wire.ConflictNone {
			// Protocol contradiction despite earlier transport check: record & halt unsafe peer tracking.
			p.contradicted = true
			e.emitDiag(&eff, now, DiagStorageUnhealthy, hs.CurrentTerm, expectedEnd, peerID, "",
				fmt.Sprintf("contradictory append success match=%d expected=%d", resp.MatchIndex, expectedEnd))
			return eff
		}
		if expectedEnd > e.store.LastPos().Index {
			p.contradicted = true
			return eff
		}
		prevMatch := p.matchIndex
		if expectedEnd > p.matchIndex {
			p.matchIndex = expectedEnd
			e.emitDiag(&eff, now, DiagMatchAdvanced, hs.CurrentTerm, p.matchIndex, peerID, "", "")
		}
		if p.matchIndex >= p.nextIndex {
			p.nextIndex = p.matchIndex + 1
		} else if len(req.Entries) > 0 && expectedEnd+1 > p.nextIndex {
			p.nextIndex = expectedEnd + 1
		}
		if p.matchIndex > prevMatch {
			e.recomputeLeaderCommitLocked(now, &eff)
		}
		// Immediately pipeline catch-up if peer is still behind leaderLast; commit hint propagation
		// happens promptly on new commits or next heartbeat.
		if p.nextIndex <= e.store.LastPos().Index {
			e.sendAppendToPeerLocked(now, p, &eff)
		}
		return eff
	}

	// Same-term normal rejection: narrow search cursor strictly downward within safe bounds.
	lastPos := e.store.LastPos()
	nextIdx, contra, reason := ComputeNextAfterConflict(lastPos.Index, e.basePos.Index, p.matchIndex, req.PrevLogIndex+1, resp, e.store.LastIndexOfTerm)
	if contra {
		p.contradicted = true
		e.emitDiag(&eff, now, DiagStorageUnhealthy, hs.CurrentTerm, p.matchIndex, peerID, "", reason)
		return eff
	}
	p.nextIndex = nextIdx
	// Defer immediate retry to retryDue on conflict only if we don't spin infinitely within one tick;
	// zero-tick loops are avoided by immediate single catch-up send in normal progress.
	e.sendAppendToPeerLocked(now, p, &eff)
	return eff
}

func (e *Engine) recomputeLeaderCommitLocked(now uint64, eff *Effects) {
	hs := e.store.HardState()
	lastIdx := e.store.LastPos().Index
	matches := make(map[string]uint64, len(e.remotePeers))
	for _, id := range e.remotePeers {
		matches[id] = e.peers[id].matchIndex
	}
	newCommit, advanced := ComputeMajorityCommit(
		e.sortedVoters,
		e.selfMatch,
		e.localID,
		matches,
		e.store.TermAt,
		hs.CurrentTerm,
		e.commitIndex,
		e.basePos.Index,
		lastIdx,
	)
	if !advanced {
		return
	}
	e.commitIndex = newCommit
	e.maybePinRecoveryTargetLocked()
	if t, ok := e.store.TermAt(newCommit); ok && t == hs.CurrentTerm {
		e.currentTermEntryCommitted = true
	}
	e.emitDiag(eff, now, DiagCommitAdvanced, hs.CurrentTerm, e.commitIndex, "", "", "leader_quorum")
	e.resolveWaitersOnCommitLocked(eff)
	if e.cfg.ConsumerAttached && !e.consumerFailed {
		eff.WakeConsumer = true
	}
	// Propagate new commit watermark promptly to idle caught-up peers cleanly.
	e.sendAppendToPeersLocked(now, true, eff)
}

func (e *Engine) maybePinRecoveryTargetLocked() {
	if !e.localReadReady && e.recoveryTargetIndex == 0 && e.commitIndex > 0 {
		e.recoveryTargetIndex = e.commitIndex
	}
}

func (e *Engine) leaderAdmissionReadyLocked() bool {
	return e.healthy && !e.consumerFailed && e.role == RoleLeader &&
		e.currentTermEntryCommitted && e.currentTermNoopIndex > 0 && e.consumedIndex >= e.currentTermNoopIndex
}

func (e *Engine) resolveWaitersOnCommitLocked(eff *Effects) {
	if len(e.waiters) == 0 {
		return
	}
	ids := make([]uint64, 0, len(e.waiters))
	for id := range e.waiters {
		if e.waiters[id].token.Index <= e.commitIndex {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		w := e.waiters[id]
		entry, ok := e.store.EntryAt(w.token.Index)
		if !ok || entry.Term != w.token.Term || entry.Kind != wire.EntryKindUserTxn || sha256.Sum256(entry.Payload) != w.token.CommandSHA256 {
			delete(e.waiters, id)
			eff.ResolvedWaiters = append(eff.ResolvedWaiters, WaiterResolution{
				WaiterID: id,
				Result: ProposalResult{
					Token:    w.token,
					Admitted: true,
					Outcome:  ProposalUnknown,
					Err: model.NewError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "proposal",
						"committed record at index differs from proposed entry term or content"),
				},
			})
			if e.cfg.ResolveWaitersOnApply {
				e.emitDiag(eff, 0, DiagWaiterUnknown, w.token.Term, w.token.Index, "", hex.EncodeToString(w.token.CommandSHA256[:8]), "overwritten")
			}
			continue
		}
		if e.cfg.ResolveWaitersOnApply {
			// Phase 07 RSM waits strictly for matching root publication + AckCommit completion before resolving terminal.
			continue
		}
		delete(e.waiters, id)
		eff.ResolvedWaiters = append(eff.ResolvedWaiters, WaiterResolution{
			WaiterID: id,
			Result: ProposalResult{
				Token:    w.token,
				Admitted: true,
				Outcome:  ProposalCommitted,
			},
		})
	}
}

func (e *Engine) sendAppendToPeersLocked(now uint64, forceHeartbeat bool, eff *Effects) {
	n := len(e.remotePeers)
	if n == 0 {
		return
	}
	// Rotate starting peer index deterministically so caught-up peers cannot starve
	// lagging/retry-due peers when outbound RPC concurrency is tight (e.g. MaxOutboundRPCs=1).
	start := int(now % uint64(n))
	for off := 0; off < n; off++ {
		id := e.remotePeers[(start+off)%n]
		p := e.peers[id]
		if p.inflight || p.contradicted {
			continue
		}
		if p.retryDue > 0 && now < p.retryDue {
			// Respect explicit RPC retry backoff on failed peers so dead peer does not hot-loop.
			continue
		}
		hasUnsent := p.nextIndex <= e.store.LastPos().Index
		if !forceHeartbeat && !hasUnsent {
			continue
		}
		e.sendAppendToPeerLocked(now, p, eff)
	}
}

func (e *Engine) sendAppendToPeerLocked(now uint64, p *peerProgress, eff *Effects) {
	if !e.healthy || e.role != RoleLeader || p.inflight || p.contradicted {
		return
	}
	hs := e.store.HardState()
	lastPos := e.store.LastPos()
	if e.basePos.Index > 0 && p.nextIndex <= e.basePos.Index {
		if p.matchIndex >= e.basePos.Index {
			p.nextIndex = e.basePos.Index + 1
		} else if e.cfg.AutoSnapshotEnabled {
			if ss, ok := e.store.(SnapshotStore); ok && ss.SelectedSnapshot().HasSnapshot() {
				e.nextAttemptID++
				p.inflight = true
				p.snapInflight = true
				p.activeAttemptID = e.nextAttemptID
				eff.SendSnapshots = append(eff.SendSnapshots, OutboundSnapshotTrigger{
					AttemptID:  p.activeAttemptID,
					TargetPeer: p.nodeID,
					LeaderGen:  e.leaderGen,
					Term:       hs.CurrentTerm,
				})
				e.emitDiag(eff, now, DiagAutoSnapshotTriggered, hs.CurrentTerm, e.basePos.Index, p.nodeID, "",
					fmt.Sprintf("next=%d base=%d match=%d", p.nextIndex, e.basePos.Index, p.matchIndex))
				return
			}
		} else {
			p.nextIndex = e.basePos.Index + 1
		}
	}
	if p.nextIndex > lastPos.Index+1 {
		p.nextIndex = lastPos.Index + 1
	}
	prevIdx := p.nextIndex - 1
	prevTerm, ok := e.store.TermAt(prevIdx)
	if !ok {
		return
	}

	batchCap := e.cfg.Cluster.Transport.MaxAppendEntries
	if e.cfg.MaxEntriesPerBatch > 0 && e.cfg.MaxEntriesPerBatch < batchCap {
		batchCap = e.cfg.MaxEntriesPerBatch
	}
	var entries []wire.LogEntry
	if p.nextIndex <= lastPos.Index {
		overhead := wire.HeaderSize + len(e.cfg.Cluster.ClusterID) + len(e.localID) + len(p.nodeID)
		rawSlice, err := e.store.SliceFrom(p.nextIndex, batchCap, e.cfg.Cluster.Transport.MaxOrdinaryFrameBytes)
		if err != nil {
			return
		}
		if len(rawSlice) > 0 {
			fitCount, _, perr := wire.PlanAppendBatch(overhead, e.cfg.Cluster.Transport.MaxOrdinaryFrameBytes, batchCap, rawSlice)
			if perr != nil {
				e.failClosedLocked(now, "failed planning bounded AppendEntries batch", perr, eff)
				return
			}
			if fitCount > 0 {
				entries = rawSlice[:fitCount]
			}
		}
	}

	e.nextAttemptID++
	p.inflight = true
	p.activeAttemptID = e.nextAttemptID
	purpose := "replicate"
	if len(entries) == 0 {
		purpose = "heartbeat"
	}
	req := wire.AppendEntriesRequest{
		LeaderTerm:   hs.CurrentTerm,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		LeaderCommit: e.commitIndex,
		Entries:      entries,
	}
	eff.SendRPCs = append(eff.SendRPCs, OutboundRPC{
		AttemptID:  p.activeAttemptID,
		TargetPeer: p.nodeID,
		Method:     wire.MethodAppendEntries,
		Caller: transport.CallerContext{
			Generation: e.leaderGen,
			Purpose:    purpose,
		},
		Payload: wire.Payload{
			AppendReq: &req,
		},
		Term:         hs.CurrentTerm,
		Generation:   e.leaderGen,
		PrevLogIndex: prevIdx,
		EntryCount:   len(entries),
		CoveredEnd:   prevIdx + uint64(len(entries)),
	})
}

// Propose validates a canonical VDBC UserTxn payload, durably appends it on a healthy leader,
// registers an optional exact-identity waiter before returning, and triggers peer replication.
func (e *Engine) Propose(now uint64, cmdBytes []byte, registerWaiter bool) (ProposalToken, uint64, Effects, error) {
	tok, wid, _, eff, err := e.ProposeTracked(now, cmdBytes, registerWaiter)
	return tok, wid, eff, err
}

// ProposeTracked behaves identically to Propose and additionally returns appendAttempted=true only if
// admission passed every pre-condition and entered Store.AppendEntries (so I/O errors are never reported pre-admission).
func (e *Engine) ProposeTracked(now uint64, cmdBytes []byte, registerWaiter bool) (ProposalToken, uint64, bool, Effects, error) {
	var eff Effects
	if !e.healthy || (e.cfg.ResolveWaitersOnApply && e.consumerFailed) {
		return ProposalToken{}, 0, false, eff, model.NewError(model.ErrPoisoned, model.CategoryStorage, "engine", "node consensus or application engine unhealthy")
	}
	if e.role != RoleLeader {
		return ProposalToken{}, 0, false, eff, model.FormatCodedError(model.ErrNotLeader, model.CategoryLeadership, "role",
			"node %q is not leader (current_term=%d leader_hint=%q)", e.localID, e.store.HardState().CurrentTerm, e.leaderHint)
	}
	if e.cfg.RequireLeaderNoopApplied && !e.leaderAdmissionReadyLocked() {
		return ProposalToken{}, 0, false, eff, model.FormatCodedError(model.ErrVersionNotApplied, model.CategoryLeadership, "readiness",
			"leader %q has not yet committed and applied current-term no-op in term %d", e.localID, e.store.HardState().CurrentTerm)
	}
	if registerWaiter && len(e.waiters) >= e.cfg.MaxPendingWaiters {
		return ProposalToken{}, 0, false, eff, model.FormatCodedError(model.ErrOverload, model.CategoryBackpressure, "waiters",
			"pending proposal waiters reached limit %d", e.cfg.MaxPendingWaiters)
	}

	limits := e.cfg.Cluster.Limits
	cmd, err := model.DecodeUserCommand(cmdBytes, limits)
	if err != nil {
		return ProposalToken{}, 0, false, eff, err
	}
	canon, err := model.EncodeUserCommand(cmd, limits)
	if err != nil {
		return ProposalToken{}, 0, false, eff, err
	}
	if !bytesEqual(canon, cmdBytes) {
		return ProposalToken{}, 0, false, eff, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "command",
			"proposal bytes must match canonical VDBC v1 encoding")
	}

	lastPos := e.store.LastPos()
	if lastPos.Index >= raftstore.MaxRepresentableLogIndex {
		return ProposalToken{}, 0, false, eff, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "log_index",
			"log index space exhausted before uint64 wrap")
	}

	hs := e.store.HardState()
	idx := lastPos.Index + 1
	owned := append([]byte(nil), canon...)
	entry := wire.LogEntry{
		Index:   idx,
		Term:    hs.CurrentTerm,
		Kind:    wire.EntryKindUserTxn,
		Payload: owned,
	}
	if err := e.store.AppendEntries([]wire.LogEntry{entry}); err != nil {
		e.failClosedLocked(now, "failed durable proposal append", err, &eff)
		return ProposalToken{}, 0, true, eff, err
	}
	e.selfMatch = idx
	sum := sha256.Sum256(owned)
	tok := ProposalToken{
		Incarnation:   e.cfg.Incarnation,
		Term:          hs.CurrentTerm,
		Index:         idx,
		CommandSHA256: sum,
	}
	var wid uint64
	if registerWaiter {
		e.nextWaiterID++
		wid = e.nextWaiterID
		e.waiters[wid] = pendingWaiter{waiterID: wid, token: tok}
	}
	if e.cfg.ResolveWaitersOnApply {
		e.emitDiag(&eff, now, DiagProposalAdmitted, hs.CurrentTerm, idx, "", hex.EncodeToString(sum[:8]), "user_txn")
	}
	e.emitDiag(&eff, now, DiagEntrySynced, hs.CurrentTerm, idx, "", hex.EncodeToString(sum[:8]), "user_txn")
	e.sendAppendToPeersLocked(now, false, &eff)
	return tok, wid, true, eff, nil
}

// ProposeReadBarrier admits a fresh empty internal no-op (wire.EntryKindNoop) strictly
// on a healthy, admission-ready current leader for one LINEARIZABLE read attempt.
// If minVersion > 0 and consumedIndex < minVersion, returns ERR_VERSION_NOT_APPLIED
// without appending any barrier entry (conservative ADR-053 policy).
// Returns appendAttempted=true only if admission entered Store.AppendEntries.
func (e *Engine) ProposeReadBarrier(now uint64, minVersion uint64) (ReadBarrierToken, uint64, bool, Effects, error) {
	var eff Effects
	if !e.healthy || (e.cfg.ResolveWaitersOnApply && e.consumerFailed) {
		return ReadBarrierToken{}, 0, false, eff, model.NewError(model.ErrPoisoned, model.CategoryStorage, "engine", "node consensus or application engine unhealthy")
	}
	if e.role != RoleLeader {
		return ReadBarrierToken{}, 0, false, eff, model.FormatCodedError(model.ErrNotLeader, model.CategoryLeadership, "role",
			"node %q is not leader (current_term=%d leader_hint=%q)", e.localID, e.store.HardState().CurrentTerm, e.leaderHint)
	}
	if e.cfg.RequireLeaderNoopApplied && !e.leaderAdmissionReadyLocked() {
		return ReadBarrierToken{}, 0, false, eff, model.FormatCodedError(model.ErrVersionNotApplied, model.CategoryLeadership, "readiness",
			"leader %q has not yet committed and applied current-term no-op in term %d", e.localID, e.store.HardState().CurrentTerm)
	}
	if len(e.barrierWaiters) >= e.cfg.MaxPendingBarriers {
		return ReadBarrierToken{}, 0, false, eff, model.FormatCodedError(model.ErrOverload, model.CategoryBackpressure, "read_barriers",
			"pending strong read barrier waiters reached limit %d", e.cfg.MaxPendingBarriers)
	}
	if minVersion > 0 && e.consumedIndex < minVersion {
		return ReadBarrierToken{}, 0, false, eff, model.FormatCodedError(model.ErrVersionNotApplied, model.CategoryConsistency, "min_version",
			"confirmed applied boundary %d is below requested min_version %d", e.consumedIndex, minVersion)
	}

	lastPos := e.store.LastPos()
	if lastPos.Index >= raftstore.MaxRepresentableLogIndex {
		return ReadBarrierToken{}, 0, false, eff, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "log_index",
			"log index space exhausted before uint64 wrap")
	}
	if e.nextBarrierAttemptID == math.MaxUint64 || e.nextBarrierWaiterID == math.MaxUint64 {
		return ReadBarrierToken{}, 0, false, eff, model.NewError(model.ErrLimitExceeded, model.CategoryInternal, "read_barrier_id",
			"read barrier attempt counter exhausted for this incarnation")
	}

	hs := e.store.HardState()
	idx := lastPos.Index + 1
	entry := wire.LogEntry{
		Index: idx,
		Term:  hs.CurrentTerm,
		Kind:  wire.EntryKindNoop,
	}
	if err := e.store.AppendEntries([]wire.LogEntry{entry}); err != nil {
		e.failClosedLocked(now, "failed durable read barrier append", err, &eff)
		return ReadBarrierToken{}, 0, true, eff, err
	}
	e.selfMatch = idx

	e.nextBarrierAttemptID++
	attemptID := e.nextBarrierAttemptID
	e.nextBarrierWaiterID++
	wid := e.nextBarrierWaiterID

	tok := ReadBarrierToken{
		Incarnation: e.cfg.Incarnation,
		LeaderGen:   e.leaderGen,
		AttemptID:   attemptID,
		Term:        hs.CurrentTerm,
		Index:       idx,
	}
	e.barrierWaiters[wid] = pendingBarrierWaiter{waiterID: wid, token: tok}

	e.emitDiag(&eff, now, DiagReadBarrierAdmitted, hs.CurrentTerm, idx, "", "",
		fmt.Sprintf("attempt=%d leader_gen=%d min=%d", attemptID, e.leaderGen, minVersion))
	e.emitDiag(&eff, now, DiagEntrySynced, hs.CurrentTerm, idx, "", "", "read_barrier_noop")
	e.sendAppendToPeersLocked(now, false, &eff)
	return tok, wid, true, eff, nil
}

// CancelBarrierWaiter releases a pending read barrier waiter without deleting any durable log entry.
func (e *Engine) CancelBarrierWaiter(waiterID uint64, err error) Effects {
	var eff Effects
	w, ok := e.barrierWaiters[waiterID]
	if !ok {
		return eff
	}
	delete(e.barrierWaiters, waiterID)
	if err == nil {
		err = model.NewError(model.ErrCanceled, model.CategoryCanceled, "read_barrier", "caller canceled read barrier waiter")
	}
	eff.ResolvedBarriers = append(eff.ResolvedBarriers, BarrierWaiterResolution{
		WaiterID: waiterID,
		Result: ReadBarrierResult{
			Token:      w.token,
			Admitted:   true,
			Authorized: false,
			Err:        err,
		},
	})
	e.emitDiag(&eff, 0, DiagReadBarrierCanceled, w.token.Term, w.token.Index, "", "",
		fmt.Sprintf("attempt=%d reason=canceled", w.token.AttemptID))
	return eff
}

// CancelWaiter resolves an unresolved proposal waiter with ERR_CANCELED (UNKNOWN_OUTCOME) without deleting durable entries.
func (e *Engine) CancelWaiter(waiterID uint64, err error) Effects {
	var eff Effects
	w, ok := e.waiters[waiterID]
	if !ok {
		return eff
	}
	delete(e.waiters, waiterID)
	if err == nil {
		err = model.NewError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "proposal", "caller canceled after log admission")
	}
	eff.ResolvedWaiters = append(eff.ResolvedWaiters, WaiterResolution{
		WaiterID: waiterID,
		Result: ProposalResult{
			Token:    w.token,
			Admitted: true,
			Outcome:  ProposalUnknown,
			Err:      err,
		},
	})
	if e.cfg.ResolveWaitersOnApply {
		e.emitDiag(&eff, 0, DiagWaiterUnknown, w.token.Term, w.token.Index, "", hex.EncodeToString(w.token.CommandSHA256[:8]), "canceled")
	}
	return eff
}

// PopNextCommitRecord returns the next contiguous committed record at consumedIndex + 1 when attached,
// not failed, no delivery currently in flight, and consumedIndex < commitIndex.
func (e *Engine) PopNextCommitRecord() (CommitRecord, bool) {
	if !e.cfg.ConsumerAttached || e.consumerFailed || e.consumerInflightIdx != 0 {
		return CommitRecord{}, false
	}
	if e.consumedIndex >= e.commitIndex {
		return CommitRecord{}, false
	}
	nextIdx := e.consumedIndex + 1
	entry, ok := e.store.EntryAt(nextIdx)
	if !ok {
		return CommitRecord{}, false
	}
	e.consumerInflightIdx = nextIdx
	return CommitRecord{
		Incarnation:     e.cfg.Incarnation,
		ApplyGen:        e.applyGen,
		Index:           entry.Index,
		Term:            entry.Term,
		Kind:            entry.Kind,
		Payload:         append([]byte(nil), entry.Payload...),
		PayloadSHA256:   sha256.Sum256(entry.Payload),
		CommitWatermark: e.commitIndex,
	}, true
}

// AckCommit records the legacy Phase 06 consumer completion without typed business outcomes.
func (e *Engine) AckCommit(now uint64, incarnation, index, term uint64, digest [32]byte, consumeErr error) (Effects, error) {
	return e.AckCommitWithResult(now, CommitAck{
		Incarnation:    incarnation,
		Index:          index,
		Term:           term,
		PayloadSHA256:  digest,
		AppliedVersion: index,
		Err:            consumeErr,
	})
}

// AckCommitWithResult verifies full delivery identity and state-machine completion before advancing consumedIndex
// and resolving matching Phase 07 apply waiters.
func (e *Engine) AckCommitWithResult(now uint64, ack CommitAck) (Effects, error) {
	var eff Effects
	if ack.Incarnation != e.cfg.Incarnation {
		return eff, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "incarnation",
			"stale consumer completion incarnation %d != active %d", ack.Incarnation, e.cfg.Incarnation)
	}
	if ack.ApplyGen != 0 && ack.ApplyGen != e.applyGen {
		// Stale delivery fenced by a snapshot install reset; ignore without mutating consumedIndex.
		return eff, nil
	}
	if e.consumerFailed {
		return eff, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "consumer",
			"consumer halted after prior failure")
	}
	if ack.Index == 0 || ack.Index != e.consumedIndex+1 || ack.Index != e.consumerInflightIdx || ack.Index > e.commitIndex {
		return eff, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "consumer.index",
			"invalid consumer ack index %d (expected inflight=%d consumed+1=%d commit=%d)",
			ack.Index, e.consumerInflightIdx, e.consumedIndex+1, e.commitIndex)
	}
	entry, ok := e.store.EntryAt(ack.Index)
	if !ok || entry.Term != ack.Term || sha256.Sum256(entry.Payload) != ack.PayloadSHA256 {
		return eff, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "consumer.identity",
			"consumer ack metadata mismatches committed log record")
	}

	e.consumerInflightIdx = 0
	if ack.Err != nil {
		e.consumerFailed = true
		e.localReadReady = false
		e.emitDiag(&eff, now, DiagStorageUnhealthy, ack.Term, ack.Index, "", "",
			fmt.Sprintf("consumer failed without advancing: %v", ack.Err))
		consErr := model.WrapError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "consumer",
			"application worker failed before confirming entry", ack.Err)
		if e.cfg.ResolveWaitersOnApply {
			e.resolveAllWaitersUnknownLocked(consErr, &eff)
		}
		e.cancelAllBarrierWaitersLocked(now, model.WrapError(model.ErrPoisoned, model.CategoryStorage, "consumer",
			"application worker failed before authorizing read barrier", ack.Err), "consumer_failed", &eff)
		return eff, ack.Err
	}
	if ack.AppliedVersion != ack.Index {
		invErr := model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "consumer.boundary",
			"consumer reported applied boundary %d != delivered index %d", ack.AppliedVersion, ack.Index)
		e.consumerFailed = true
		e.localReadReady = false
		e.emitDiag(&eff, now, DiagStorageUnhealthy, ack.Term, ack.Index, "", "", invErr.Error())
		if e.cfg.ResolveWaitersOnApply {
			e.resolveAllWaitersUnknownLocked(invErr, &eff)
		}
		e.cancelAllBarrierWaitersLocked(now, invErr, "consumer_boundary_mismatch", &eff)
		return eff, invErr
	}
	if e.cfg.ResolveWaitersOnApply && ack.Outcome.HasResult {
		badOutcome := false
		if entry.Kind == wire.EntryKindNoop {
			badOutcome = true
		} else {
			switch ack.Outcome.SessionDecision {
			case "":
				// Legacy Phase 07 completion format (no session decision discriminator).
				if !ack.Outcome.Code.IsValid() || ack.Outcome.OutcomeVersion != ack.Index {
					badOutcome = true
				}
			case "ACCEPTED_NEW":
				if !ack.Outcome.Code.IsValid() || ack.Outcome.OutcomeVersion != ack.Index || len(ack.Outcome.CanonicalResult) == 0 {
					badOutcome = true
				}
			case "ACCEPTED_REPLAY":
				if !ack.Outcome.Code.IsValid() || ack.Outcome.OutcomeVersion == 0 || ack.Outcome.OutcomeVersion >= ack.Index || len(ack.Outcome.CanonicalResult) == 0 {
					badOutcome = true
				}
			case "IDENTITY_REFUSED":
				if ack.Outcome.OutcomeVersion != 0 || len(ack.Outcome.CanonicalResult) != 0 {
					badOutcome = true
				}
				if ack.Outcome.RefusalCode != model.ErrRequestIDConflict && ack.Outcome.RefusalCode != model.ErrSequenceGap {
					badOutcome = true
				}
			default:
				badOutcome = true
			}
		}
		if badOutcome {
			invErr := model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "consumer.outcome",
				"incoherent completion metadata for index %d kind=%s decision=%q outcome_ver=%d",
				ack.Index, entry.Kind.String(), ack.Outcome.SessionDecision, ack.Outcome.OutcomeVersion)
			e.consumerFailed = true
			e.localReadReady = false
			e.emitDiag(&eff, now, DiagStorageUnhealthy, ack.Term, ack.Index, "", "", invErr.Error())
			e.resolveAllWaitersUnknownLocked(invErr, &eff)
			e.cancelAllBarrierWaitersLocked(now, invErr, "consumer_outcome_mismatch", &eff)
			return eff, invErr
		}
	}

	e.consumedIndex = ack.Index
	if !e.localReadReady && e.recoveryTargetIndex > 0 && e.consumedIndex >= e.recoveryTargetIndex && e.healthy && !e.consumerFailed {
		e.localReadReady = true
	}
	e.emitDiag(&eff, now, DiagConsumerCompleted, ack.Term, ack.Index, "", hex.EncodeToString(ack.PayloadSHA256[:8]), entry.Kind.String())

	if e.cfg.ResolveWaitersOnApply && len(e.waiters) > 0 {
		var ids []uint64
		for id, w := range e.waiters {
			if w.token.Index == ack.Index {
				ids = append(ids, id)
			}
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		for _, id := range ids {
			w := e.waiters[id]
			delete(e.waiters, id)
			if w.token.Incarnation != ack.Incarnation ||
				entry.Term != w.token.Term ||
				entry.Kind != wire.EntryKindUserTxn ||
				sha256.Sum256(entry.Payload) != w.token.CommandSHA256 ||
				!ack.Outcome.HasResult {
				eff.ResolvedWaiters = append(eff.ResolvedWaiters, WaiterResolution{
					WaiterID: id,
					Result: ProposalResult{
						Token:    w.token,
						Admitted: true,
						Outcome:  ProposalUnknown,
						Err: model.NewError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "proposal",
							"applied record identity mismatched waiter token"),
					},
				})
				e.emitDiag(&eff, now, DiagWaiterUnknown, w.token.Term, w.token.Index, "", hex.EncodeToString(w.token.CommandSHA256[:8]), "identity_mismatch")
				continue
			}
			eff.ResolvedWaiters = append(eff.ResolvedWaiters, WaiterResolution{
				WaiterID: id,
				Result: ProposalResult{
					Token:       w.token,
					Admitted:    true,
					Outcome:     ProposalApplied,
					AppliedTerm: ack.Term,
					TxnOutcome:  ack.Outcome.Clone(),
				},
			})
			e.emitDiag(&eff, now, DiagWaiterTerminal, ack.Term, ack.Index, "", hex.EncodeToString(w.token.CommandSHA256[:8]), string(ack.Outcome.Code))
		}
	}

	if len(e.barrierWaiters) > 0 {
		var bids []uint64
		for id, w := range e.barrierWaiters {
			if w.token.Index == ack.Index {
				bids = append(bids, id)
			}
		}
		sort.Slice(bids, func(i, j int) bool { return bids[i] < bids[j] })
		hs := e.store.HardState()
		for _, id := range bids {
			w := e.barrierWaiters[id]
			delete(e.barrierWaiters, id)
			if !e.healthy || e.consumerFailed {
				errUn := model.NewError(model.ErrPoisoned, model.CategoryStorage, "read_barrier",
					"node unhealthy at read barrier authorization")
				eff.ResolvedBarriers = append(eff.ResolvedBarriers, BarrierWaiterResolution{
					WaiterID: id,
					Result:   ReadBarrierResult{Token: w.token, Admitted: true, Authorized: false, Err: errUn},
				})
				e.emitDiag(&eff, now, DiagReadBarrierCanceled, w.token.Term, w.token.Index, "", "",
					fmt.Sprintf("attempt=%d reason=unhealthy", w.token.AttemptID))
				continue
			}
			if e.role != RoleLeader || w.token.LeaderGen != e.leaderGen {
				errNL := model.NewError(model.ErrNotLeader, model.CategoryLeadership, "read_barrier",
					"leadership changed before read barrier authorization")
				eff.ResolvedBarriers = append(eff.ResolvedBarriers, BarrierWaiterResolution{
					WaiterID: id,
					Result:   ReadBarrierResult{Token: w.token, Admitted: true, Authorized: false, Err: errNL},
				})
				e.emitDiag(&eff, now, DiagReadBarrierCanceled, w.token.Term, w.token.Index, "", "",
					fmt.Sprintf("attempt=%d reason=leader_changed", w.token.AttemptID))
				continue
			}
			if w.token.Incarnation != ack.Incarnation ||
				entry.Kind != wire.EntryKindNoop ||
				len(entry.Payload) != 0 ||
				entry.Term != w.token.Term ||
				ack.Index == e.currentTermNoopIndex {
				errMis := model.NewError(model.ErrVersionUnavailable, model.CategoryConsistency, "read_barrier",
					"committed record identity mismatched admitted read barrier token")
				eff.ResolvedBarriers = append(eff.ResolvedBarriers, BarrierWaiterResolution{
					WaiterID: id,
					Result:   ReadBarrierResult{Token: w.token, Admitted: true, Authorized: false, Err: errMis},
				})
				e.emitDiag(&eff, now, DiagReadBarrierCanceled, w.token.Term, w.token.Index, "", "",
					fmt.Sprintf("attempt=%d reason=identity_mismatch", w.token.AttemptID))
				continue
			}
			eff.ResolvedBarriers = append(eff.ResolvedBarriers, BarrierWaiterResolution{
				WaiterID: id,
				Result: ReadBarrierResult{
					Token:              w.token,
					Admitted:           true,
					Authorized:         true,
					BarrierIndex:       ack.Index,
					BarrierTerm:        ack.Term,
					ObservedRoleAtAuth: e.role,
					ObservedTermAtAuth: hs.CurrentTerm,
				},
			})
			e.emitDiag(&eff, now, DiagReadBarrierAuthorized, ack.Term, ack.Index, "", "",
				fmt.Sprintf("attempt=%d leader_gen=%d", w.token.AttemptID, w.token.LeaderGen))
		}
	}

	if e.consumedIndex < e.commitIndex {
		eff.WakeConsumer = true
	}
	return eff, nil
}

// Shutdown cancels pending proposal waiters safely and records stopped diagnostic metadata.
func (e *Engine) Shutdown(now uint64) Effects {
	var eff Effects
	e.role = RoleFollower
	e.timerGen++
	e.electionGen++
	e.leaderGen++
	e.currentTermNoopIndex = 0
	e.localReadReady = false
	e.cancelLeaderAttemptsLocked()
	e.resolveAllWaitersUnknownLocked(model.NewError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "shutdown",
		"node shutting down before proposal commitment confirmed"), &eff)
	e.cancelAllBarrierWaitersLocked(now, model.NewError(model.ErrVersionUnavailable, model.CategoryAvailability, "shutdown",
		"node shutting down before read barrier authorized"), "shutdown", &eff)
	eff.CancelLeader = true
	eff.CancelElection = e.activeElectionKeysLocked(e.electionGen)
	e.emitDiag(&eff, now, DiagProcessStopped, e.store.HardState().CurrentTerm, e.store.LastPos().Index, "", "", "shutdown")
	return eff
}

// Status returns a synchronized, owned snapshot of Engine state.
func (e *Engine) Status(now uint64) EngineStatus {
	hs := e.store.HardState()
	last := e.store.LastPos()
	votes := make([]string, 0, len(e.votesGranted))
	for id := range e.votesGranted {
		votes = append(votes, id)
	}
	sort.Strings(votes)

	peerList := make([]PeerStatus, 0, len(e.remotePeers))
	for _, id := range e.remotePeers {
		p := e.peers[id]
		peerList = append(peerList, PeerStatus{
			NodeID:          p.nodeID,
			NextIndex:       p.nextIndex,
			MatchIndex:      p.matchIndex,
			Inflight:        p.inflight,
			ActiveAttemptID: p.activeAttemptID,
			RetryDue:        p.retryDue,
			Contradicted:    p.contradicted,
			ConsecutiveErrs: p.consecutiveErrs,
		})
	}
	st := EngineStatus{
		ClusterID:                 e.cfg.Cluster.ClusterID.String(),
		NodeID:                    e.localID,
		Incarnation:               e.cfg.Incarnation,
		Healthy:                   e.healthy,
		UnhealthyReason:           e.unhealthyRe,
		Role:                      e.role,
		CurrentTerm:               hs.CurrentTerm,
		VotedFor:                  hs.VotedFor,
		LeaderHint:                e.leaderHint,
		LeaderHintTerm:            e.leaderHintTerm,
		BaseIndex:                 e.basePos.Index,
		BaseTerm:                  e.basePos.Term,
		LastLogIndex:              last.Index,
		LastLogTerm:               last.Term,
		CommitIndex:               e.commitIndex,
		ConsumedIndex:             e.consumedIndex,
		CurrentTermEntryCommitted: e.currentTermEntryCommitted,
		CurrentTermNoopIndex:      e.currentTermNoopIndex,
		RecoveryTargetIndex:       e.recoveryTargetIndex,
		LocalReadReady:            e.localReadReady,
		LeaderAdmissionReady:      e.leaderAdmissionReadyLocked(),
		TimerGen:                  e.timerGen,
		ElectionGen:               e.electionGen,
		LeaderGen:                 e.leaderGen,
		VotesGranted:              votes,
		Peers:                     peerList,
		PendingWaiters:            len(e.waiters),
		PendingBarriers:           len(e.barrierWaiters),
		ConsumerAttached:          e.cfg.ConsumerAttached,
		ConsumerMode:              e.cfg.ConsumerMode,
		ConsumerFailed:            e.consumerFailed,
		EventSeq:                  e.eventSeq,
		ObservedAt:                now,
		ApplyGen:                  e.applyGen,
	}
	if ss, ok := e.store.(SnapshotStore); ok {
		sm := ss.SelectedSnapshot()
		if sm.HasSnapshot() {
			st.SnapshotGeneration = sm.Generation
			st.SnapshotIndex = sm.Index
			st.SnapshotTerm = sm.Term
		}
	}
	return st
}

func bytesEqual(a, b []byte) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}
