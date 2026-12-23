package raftsim

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raft"
	"veritydb/internal/statemachine"
	"veritydb/internal/testkit/rsmoracle"
	"veritydb/internal/transaction"
)

type stagedRSMApply struct {
	rec  raft.CommitRecord
	comp statemachine.ApplyCompletion
	cerr error
}

type simWaiterKey struct {
	nodeID      string
	incarnation uint64
	waiterID    uint64
}

// SimWaiter tracks one admitted client proposal inside deterministic RSM simulation.
type SimWaiter struct {
	NodeID          string
	Incarnation     uint64
	WaiterID        uint64
	AttemptID       string
	InvocationSeq   uint64
	CommandSHA256   [32]byte
	Token           raft.ProposalToken
	DropResponse    bool
	Resolved        bool
	Outcome         raft.ProposalOutcomeKind
	TxnOutcome      raft.AppliedTxnOutcome
	Err             error
	DeliveredClient bool
}

func (s *RaftClusterSim) initRSMSim(order []string, defaultLimits model.Limits) {
	lim := s.simCfg.RSMLimits
	if lim == (model.Limits{}) {
		lim = defaultLimits
	}
	if lim == (model.Limits{}) {
		lim = model.DefaultLimits()
	}
	s.simCfg.RSMLimits = lim
	s.rsmChecker = rsmoracle.NewClusterChecker(order, lim)
	s.rsmWaiters = make(map[simWaiterKey]*SimWaiter)
}

func (s *RaftClusterSim) newNodeMachine(incarnation uint64) (*statemachine.Machine, error) {
	return statemachine.NewMachine(statemachine.Options{
		Incarnation: incarnation,
		Limits:      s.simCfg.RSMLimits,
	})
}

func (s *RaftClusterSim) RSMChecker() *rsmoracle.ClusterChecker { return s.rsmChecker }

// SetConsumerPaused pauses or resumes automatic committed-entry consumption on nodeID.
func (s *RaftClusterSim) SetConsumerPaused(nodeID string, paused bool) error {
	n := s.nodes[nodeID]
	if n == nil {
		return fmt.Errorf("unknown node %s", nodeID)
	}
	n.rsmPaused = paused
	if !paused && !n.crashed && n.eng != nil && n.rsm != nil {
		return s.drainRSMConsumer(nodeID, n)
	}
	return nil
}

// NodeBoundary returns the current published applied boundary for nodeID (0 if crashed/unavailable).
func (s *RaftClusterSim) NodeBoundary(nodeID string) uint64 {
	m := s.NodeMachine(nodeID)
	if m == nil {
		return 0
	}
	pub, err := m.Snapshot()
	if err != nil {
		return 0
	}
	return pub.Boundary
}

// NodeMachine returns the live statemachine.Machine for nodeID when running in EnableRSM mode.
func (s *RaftClusterSim) NodeMachine(nodeID string) *statemachine.Machine {
	n := s.nodes[nodeID]
	if n == nil || n.crashed {
		return nil
	}
	return n.rsm
}

// WaiterStatus retrieves the live or resolved state of a simulated client proposal waiter.
func (s *RaftClusterSim) WaiterStatus(nodeID string, inc, wid uint64) (*SimWaiter, bool) {
	w, ok := s.rsmWaiters[simWaiterKey{nodeID: nodeID, incarnation: inc, waiterID: wid}]
	return w, ok
}

// ProposeClient submits a canonical user command onto nodeID in RSM mode, tracking full waiter/response causality.
func (s *RaftClusterSim) ProposeClient(nodeID, attemptID string, cmdBytes []byte, dropResponse bool) (*SimWaiter, error) {
	if !s.simCfg.EnableRSM {
		return nil, errors.New("ProposeClient requires SimConfig.EnableRSM")
	}
	n := s.nodes[nodeID]
	if n == nil || n.crashed || n.eng == nil {
		return nil, fmt.Errorf("node %s unavailable", nodeID)
	}
	s.rsmLastInvSeq++
	invSeq := s.rsmLastInvSeq
	sum := sha256.Sum256(cmdBytes)
	inc := n.incarnation
	if attemptID == "" {
		attemptID = fmt.Sprintf("sim-att-%d", invSeq)
	}
	s.rsmEvents = append(s.rsmEvents, rsmoracle.RSMTraceEvent{
		StepSeq:       s.stepSeq + 1,
		Time:          s.now,
		NodeID:        nodeID,
		Incarnation:   inc,
		Kind:          rsmoracle.EventClientInvoke,
		AttemptID:     attemptID,
		InvocationSeq: invSeq,
		PayloadSHA256: sum,
	})

	tok, wid, admitted, eff, err := n.eng.ProposeTracked(s.now, cmdBytes, true)
	if !admitted {
		s.rsmEvents = append(s.rsmEvents, rsmoracle.RSMTraceEvent{
			StepSeq:       s.stepSeq + 1,
			Time:          s.now,
			NodeID:        nodeID,
			Incarnation:   inc,
			Kind:          rsmoracle.EventPreAdmissionReject,
			AttemptID:     attemptID,
			PayloadSHA256: sum,
		})
		_ = s.applyTransition(nodeID, n, "propose_reject", eff)
		return nil, err
	}

	w := &SimWaiter{
		NodeID:        nodeID,
		Incarnation:   inc,
		WaiterID:      wid,
		AttemptID:     attemptID,
		InvocationSeq: invSeq,
		CommandSHA256: sum,
		Token:         tok,
		DropResponse:  dropResponse,
	}
	s.rsmWaiters[simWaiterKey{nodeID: nodeID, incarnation: inc, waiterID: wid}] = w
	s.rsmEvents = append(s.rsmEvents, rsmoracle.RSMTraceEvent{
		StepSeq:       s.stepSeq + 1,
		Time:          s.now,
		NodeID:        nodeID,
		Incarnation:   inc,
		Kind:          rsmoracle.EventProposalAdmitted,
		Term:          tok.Term,
		Index:         tok.Index,
		AttemptID:     attemptID,
		InvocationSeq: invSeq,
		PayloadSHA256: sum,
	})
	if aerr := s.applyTransition(nodeID, n, "propose_rsm", eff); aerr != nil {
		return nil, aerr
	}
	return w, err
}

// CancelClientWaiter simulates client disconnection/timeout on an unresolved admitted waiter.
func (s *RaftClusterSim) CancelClientWaiter(w *SimWaiter) error {
	if w == nil {
		return errors.New("nil waiter")
	}
	n := s.nodes[w.NodeID]
	if n == nil || n.crashed || n.eng == nil || n.incarnation != w.Incarnation {
		return nil
	}
	eff := n.eng.CancelWaiter(w.WaiterID, model.NewError(model.ErrCanceled, model.CategoryCanceled, "client", "canceled"))
	return s.applyTransition(w.NodeID, n, "cancel_waiter", eff)
}

// StepApplyWithoutAck executes PopNextCommitRecord + Machine.ApplyCommitted WITHOUT acknowledging to Raft owner,
// testing P07-APL-04 & P07-ACK-04 cleanly.
func (s *RaftClusterSim) StepApplyWithoutAck(nodeID string) (bool, uint64, error) {
	n := s.nodes[nodeID]
	if n == nil || n.crashed || n.eng == nil || n.rsm == nil {
		return false, 0, fmt.Errorf("node %s unavailable", nodeID)
	}
	if n.pendingAck != nil {
		return true, n.pendingAck.rec.Index, nil
	}
	rec, ok := n.eng.PopNextCommitRecord()
	if !ok {
		return false, 0, nil
	}
	delivery := statemachine.CommitDelivery{
		Incarnation:     rec.Incarnation,
		Index:           rec.Index,
		Term:            rec.Term,
		Kind:            rec.Kind,
		Payload:         rec.Payload,
		PayloadSHA256:   rec.PayloadSHA256,
		CommitWatermark: rec.CommitWatermark,
	}
	comp, cerr := n.rsm.ApplyCommitted(delivery)
	n.pendingAck = &stagedRSMApply{rec: rec, comp: comp, cerr: cerr}
	if cerr == nil {
		s.rsmEvents = append(s.rsmEvents,
			rsmoracle.RSMTraceEvent{
				Time:          s.now,
				NodeID:        nodeID,
				Incarnation:   n.incarnation,
				Kind:          rsmoracle.EventApplyPrepared,
				Term:          rec.Term,
				Index:         rec.Index,
				EntryKind:     rec.Kind,
				PayloadSHA256: rec.PayloadSHA256,
			},
			rsmoracle.RSMTraceEvent{
				Time:          s.now,
				NodeID:        nodeID,
				Incarnation:   n.incarnation,
				Kind:          rsmoracle.EventRootPublished,
				Term:          rec.Term,
				Index:         rec.Index,
				EntryKind:     rec.Kind,
				PayloadSHA256: rec.PayloadSHA256,
				HasOutcome:    comp.HasTerminal,
				Outcome:       toOracleOutcome(comp.Terminal),
			},
		)
		if err := s.verifyRSMOracleStep(); err != nil {
			return true, rec.Index, err
		}
	}
	return true, rec.Index, nil
}

// StepAckCommit completes the previously staged ApplyCommitted on nodeID by acknowledging to the Raft owner.
func (s *RaftClusterSim) StepAckCommit(nodeID string) (bool, error) {
	n := s.nodes[nodeID]
	if n == nil || n.crashed || n.eng == nil || n.rsm == nil {
		return false, fmt.Errorf("node %s unavailable", nodeID)
	}
	if n.pendingAck == nil {
		return false, nil
	}
	st := n.pendingAck
	n.pendingAck = nil
	if err := s.ackStagedRSMApply(nodeID, n, st); err != nil {
		return true, err
	}
	return true, nil
}

// StepDeliverStaleAck injects an obsolete-incarnation CommitAck into n.eng for P07-REC-10 testing.
func (s *RaftClusterSim) StepDeliverStaleAck(nodeID string, ack raft.CommitAck) error {
	n := s.nodes[nodeID]
	if n == nil || n.crashed || n.eng == nil {
		return fmt.Errorf("node %s unavailable", nodeID)
	}
	_, err := n.eng.AckCommitWithResult(s.now, ack)
	return err
}

func (s *RaftClusterSim) drainRSMConsumer(nodeID string, n *simNode) error {
	if n.rsmPaused || n.rsm == nil {
		return nil
	}
	if n.pendingAck != nil {
		st := n.pendingAck
		n.pendingAck = nil
		if err := s.ackStagedRSMApply(nodeID, n, st); err != nil {
			return err
		}
	}
	for !n.rsmPaused {
		rec, ok := n.eng.PopNextCommitRecord()
		if !ok {
			return nil
		}
		comp, cerr := n.rsm.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation:     rec.Incarnation,
			Index:           rec.Index,
			Term:            rec.Term,
			Kind:            rec.Kind,
			Payload:         rec.Payload,
			PayloadSHA256:   rec.PayloadSHA256,
			CommitWatermark: rec.CommitWatermark,
		})
		if cerr == nil {
			s.rsmEvents = append(s.rsmEvents,
				rsmoracle.RSMTraceEvent{
					Time:          s.now,
					NodeID:        nodeID,
					Incarnation:   n.incarnation,
					Kind:          rsmoracle.EventApplyPrepared,
					Term:          rec.Term,
					Index:         rec.Index,
					EntryKind:     rec.Kind,
					PayloadSHA256: rec.PayloadSHA256,
				},
				rsmoracle.RSMTraceEvent{
					Time:          s.now,
					NodeID:        nodeID,
					Incarnation:   n.incarnation,
					Kind:          rsmoracle.EventRootPublished,
					Term:          rec.Term,
					Index:         rec.Index,
					EntryKind:     rec.Kind,
					PayloadSHA256: rec.PayloadSHA256,
					HasOutcome:    comp.HasTerminal,
					Outcome:       toOracleOutcome(comp.Terminal),
				},
			)
		}
		if err := s.ackStagedRSMApply(nodeID, n, &stagedRSMApply{rec: rec, comp: comp, cerr: cerr}); err != nil {
			return err
		}
		if cerr != nil {
			return nil
		}
	}
	return nil
}

func (s *RaftClusterSim) ackStagedRSMApply(nodeID string, n *simNode, st *stagedRSMApply) error {
	rec := st.rec
	comp := st.comp
	cerr := st.cerr
	if cerr == nil {
		s.rsmEvents = append(s.rsmEvents, rsmoracle.RSMTraceEvent{
			Time:        s.now,
			NodeID:      nodeID,
			Incarnation: n.incarnation,
			Kind:        rsmoracle.EventConsumerAck,
			Term:        rec.Term,
			Index:       rec.Index,
			EntryKind:   rec.Kind,
		})
	}
	ack := raft.CommitAck{
		Incarnation:    rec.Incarnation,
		Index:          rec.Index,
		Term:           rec.Term,
		PayloadSHA256:  rec.PayloadSHA256,
		AppliedVersion: comp.AppliedVersion,
		Err:            cerr,
	}
	if comp.HasTerminal {
		var failDet *raft.AppliedFailureDetail
		if comp.Terminal.Failure != nil {
			failDet = &raft.AppliedFailureDetail{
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
			Failure:          failDet,
			EffectiveChanges: comp.Terminal.EffectiveChanges,
			CanonicalResult:  append([]byte(nil), comp.CanonicalResult...),
			RefusalCode:      comp.RefusalCode,
			ExpectedSequence: comp.ExpectedSequence,
		}
	}
	ackEff, aerr := n.eng.AckCommitWithResult(s.now, ack)
	if err := s.recordAndEnqueueEffects(nodeID, n, "rsm_ack", ackEff); err != nil {
		return err
	}
	return aerr
}

func (s *RaftClusterSim) onRSMNodeCrash(nodeID string, inc uint64) {
	s.rsmEvents = append(s.rsmEvents, rsmoracle.RSMTraceEvent{
		StepSeq:     s.stepSeq,
		Time:        s.now,
		NodeID:      nodeID,
		Incarnation: inc,
		Kind:        rsmoracle.EventNodeCrash,
	})
}

func (s *RaftClusterSim) onRSMNodeRecover(nodeID string, inc uint64) {
	s.rsmEvents = append(s.rsmEvents, rsmoracle.RSMTraceEvent{
		StepSeq:     s.stepSeq,
		Time:        s.now,
		NodeID:      nodeID,
		Incarnation: inc,
		Kind:        rsmoracle.EventNodeRecover,
	})
}

func (s *RaftClusterSim) recordRSMDiagAndWaiters(nodeID string, n *simNode, _ string, eff raft.Effects) {
	for _, de := range eff.Events {
		switch de.Kind {
		case raft.DiagLeaderElected:
			s.rsmEvents = append(s.rsmEvents, rsmoracle.RSMTraceEvent{
				Time:        s.now,
				NodeID:      nodeID,
				Incarnation: n.incarnation,
				Kind:        rsmoracle.EventLeaderElected,
				Term:        de.Term,
				Index:       de.Index,
			})
		case raft.DiagCommitAdvanced:
			s.rsmEvents = append(s.rsmEvents, rsmoracle.RSMTraceEvent{
				Time:        s.now,
				NodeID:      nodeID,
				Incarnation: n.incarnation,
				Kind:        rsmoracle.EventCommitAdvanced,
				Term:        de.Term,
				Index:       de.Index,
			})
		}
	}
	for _, wr := range eff.ResolvedWaiters {
		k := simWaiterKey{nodeID: nodeID, incarnation: n.incarnation, waiterID: wr.WaiterID}
		w := s.rsmWaiters[k]
		if w == nil {
			continue
		}
		w.Resolved = true
		w.Outcome = wr.Result.Outcome
		w.TxnOutcome = wr.Result.TxnOutcome
		w.Err = wr.Result.Err
		if wr.Result.Outcome == raft.ProposalApplied && wr.Result.Err == nil {
			status := "ok"
			if wr.Result.TxnOutcome.HasFailure || wr.Result.TxnOutcome.Code != model.ResultOK {
				status = "rejected"
			}
			var fsec, freason string
			var fidx int
			if wr.Result.TxnOutcome.Failure != nil {
				fsec = wr.Result.TxnOutcome.Failure.Section
				fidx = wr.Result.TxnOutcome.Failure.Index
				freason = wr.Result.TxnOutcome.Failure.Reason
			}
			out := rsmoracle.ObservedOutcome{
				Status:           status,
				Code:             wr.Result.TxnOutcome.Code,
				OutcomeVersion:   wr.Result.TxnOutcome.OutcomeVersion,
				HasFailure:       wr.Result.TxnOutcome.HasFailure,
				FailureSection:   fsec,
				FailureIndex:     fidx,
				FailureReason:    freason,
				EffectiveChanges: wr.Result.TxnOutcome.EffectiveChanges,
			}
			s.rsmEvents = append(s.rsmEvents, rsmoracle.RSMTraceEvent{
				Time:        s.now,
				NodeID:      nodeID,
				Incarnation: n.incarnation,
				Kind:        rsmoracle.EventWaiterTerminal,
				Term:        wr.Result.AppliedTerm,
				Index:       wr.Result.Token.Index,
				AttemptID:   w.AttemptID,
				HasOutcome:  true,
				Outcome:     out,
			})
			if !w.DropResponse {
				w.DeliveredClient = true
				s.rsmEvents = append(s.rsmEvents, rsmoracle.RSMTraceEvent{
					Time:        s.now,
					NodeID:      nodeID,
					Incarnation: n.incarnation,
					Kind:        rsmoracle.EventClientDelivered,
					Term:        wr.Result.AppliedTerm,
					Index:       wr.Result.Token.Index,
					AttemptID:   w.AttemptID,
				})
			}
		} else {
			s.rsmEvents = append(s.rsmEvents, rsmoracle.RSMTraceEvent{
				Time:        s.now,
				NodeID:      nodeID,
				Incarnation: n.incarnation,
				Kind:        rsmoracle.EventWaiterUnknown,
				Term:        wr.Result.Token.Term,
				Index:       wr.Result.Token.Index,
				AttemptID:   w.AttemptID,
			})
		}
	}
}

func (s *RaftClusterSim) verifyRSMOracleStep() error {
	if s.simCfg.UsePhase08SessionOracle {
		return nil
	}
	nodes := make(map[string]rsmoracle.NodeRSMState, len(s.nodeOrder))
	for _, id := range s.nodeOrder {
		nodes[id] = s.buildNodeRSMState(id, s.nodes[id])
	}
	evs := s.rsmEvents
	s.rsmEvents = nil
	return s.rsmChecker.Check(nodes, evs)
}

func (s *RaftClusterSim) buildNodeRSMState(id string, n *simNode) rsmoracle.NodeRSMState {
	snap := s.snapshotNode(n)
	entries := make([]rsmoracle.CommittedEntry, len(snap.Entries))
	for i, e := range snap.Entries {
		entries[i] = rsmoracle.CommittedEntry{
			Index:         e.Index,
			Term:          e.Term,
			Kind:          e.Kind,
			Payload:       bytes.Clone(e.Payload),
			PayloadSHA256: e.SHA256,
		}
	}
	stOut := rsmoracle.NodeRSMState{
		NodeID:         id,
		Incarnation:    snap.Incarnation,
		Crashed:        snap.Crashed,
		Healthy:        snap.Healthy,
		ConsumerFailed: snap.ConsumerFailed,
		Role:           string(snap.Role),
		CurrentTerm:    snap.CurrentTerm,
		LastLogIndex:   snap.LastLogIndex,
		CommitIndex:    snap.CommitIndex,
		ConsumedIndex:  snap.ConsumedIndex,
		Entries:        entries,
	}
	if !snap.Crashed && n != nil && n.eng != nil && n.rsm != nil {
		engSt := n.eng.Status(s.now)
		pub, pubErr := n.rsm.Snapshot()
		if pubErr == nil {
			stOut.PublishedApplied = pub.Boundary
			stOut.AppliedTerm = pub.AppliedTerm
		}
		stOut.RecoveryTarget = engSt.RecoveryTargetIndex
		stOut.LocalReadReady = engSt.LocalReadReady

		// Observe full canonical digests & optional keys directly against independent rsmoracle!
		if pubErr == nil {
			obs := &rsmoracle.NodeObservedView{
				Lookups: make(map[string]rsmoracle.RefKeyView, len(s.simCfg.RSMSampleKeys)),
			}
			if diagImg, err := n.rsm.ExportCurrentAt(pub.Boundary); err == nil {
				obs.HasDiagDigest = true
				obs.DiagDigest = diagImg.SHA256
			}
			if histImg, err := n.rsm.ExportHistoryAt(pub.Boundary); err == nil {
				obs.HasHistoryDigest = true
				obs.HistoryDigest = histImg.SHA256
			}
			if len(s.simCfg.RSMSampleKeys) > 0 {
				if rv, err := n.rsm.AcquireAt(pub.Boundary); err == nil {
					for _, k := range s.simCfg.RSMSampleKeys {
						if lr, lerr := rv.Get(k); lerr == nil {
							obs.Lookups[string(k)] = rsmoracle.RefKeyView{
								Status:           rsmoracle.KeyStatus(lr.Item.Status),
								Found:            lr.Item.Found,
								Value:            bytes.Clone(lr.Item.Value),
								MutationIndex:    lr.Item.MutationIndex,
								Deleted:          lr.Item.Deleted,
								TombstoneVersion: lr.Item.TombstoneVersion,
							}
						}
					}
				}
			}
			stOut.Observed = obs
		}
	}
	return stOut
}

func toOracleOutcome(t transaction.TerminalResult) rsmoracle.ObservedOutcome {
	status := "ok"
	if t.HasFailure || t.Code != model.ResultOK {
		status = "rejected"
	}
	var sec, reason string
	var fidx int
	if t.Failure != nil {
		sec = string(t.Failure.Section)
		fidx = t.Failure.Index
		reason = string(t.Failure.Reason)
	}
	return rsmoracle.ObservedOutcome{
		Status:           status,
		Code:             t.Code,
		OutcomeVersion:   uint64(t.OutcomeVersion),
		HasFailure:       t.HasFailure,
		FailureSection:   sec,
		FailureIndex:     fidx,
		FailureReason:    reason,
		EffectiveChanges: t.EffectiveChanges,
	}
}

// RunGeneratedRSMSchedule runs a deterministic RSM cluster fault schedule with randomized binary keys,
// assertions, overflows, deletions/recreations, worker pauses, network faults, and crash/recovery,
// cross-checked at every transition by the independent rsmoracle.ClusterChecker.
func RunGeneratedRSMSchedule(cfg config.ClusterConfig, seed uint64, faultSteps int, healSteps int) (traceDigest string, histDigestHex string, maxCommitted uint64, events int, err error) {
	keySet := [][]byte{
		[]byte("A"),
		[]byte("B"),
		{0x00, 0x01, 0xff},
		[]byte("counter"),
	}
	sim, err := NewRaftClusterSim(cfg, SimConfig{
		Seed:             seed,
		ElectionMinTicks: 6,
		ElectionMaxTicks: 14,
		HeartbeatTicks:   2,
		RetryTicks:       2,
		EnableRSM:        true,
		RSMLimits:        cfg.Limits,
		RSMSampleKeys:    keySet,
	})
	if err != nil {
		return "", "", 0, 0, err
	}
	defer sim.Close()

	rng := newDetRandReader(seed ^ 0x517cc1b727220a95)
	propSeq := uint64(1)
	order := sim.nodeOrder

	// Keep initial A=1000, B=300 helper counter clean across runs.
	// Phase 08 deduplicates repeated (ClientID, Sequence); assign a fresh ClientID (seq=1)
	// per generated command here because Phase 07's rsmoracle checks pre-Phase-08 ACCEPTED_NEW entries.
	// Full Phase 08 duplicate/conflict/gap/replay schedules are verified against sessionoracle in session_sim_test.go.
	genCmd := func(step int) []byte {
		seqNum := propSeq
		propSeq++
		cmdCID := model.ClientID{0x77, byte(seed), byte(seqNum >> 24), byte(seqNum >> 16), byte(seqNum >> 8), byte(seqNum)}
		seq := model.Sequence(1)
		var cmd model.UserCommand
		switch step % 7 {
		case 0:
			// Seed or overwrite integer accounts.
			cmd = model.UserCommand{
				ClientID: cmdCID, Sequence: seq,
				Mutations: []model.Mutation{
					model.NewPutMutation([]byte("A"), model.EncodeInt64(1000)),
					model.NewPutMutation([]byte("B"), model.EncodeInt64(300)),
				},
			}
		case 1:
			amt := int64((rng.nextU64() % 200) + 1)
			tcmd, _ := model.NewTransferCommand(cmdCID, seq, []byte("A"), []byte("B"), amt, cfg.Limits)
			cmd = tcmd
		case 2:
			// Overflow boundary test near MaxInt64 or valid counter add.
			if rng.nextU64()%2 == 0 {
				cmd = model.UserCommand{
					ClientID: cmdCID, Sequence: seq,
					Mutations: []model.Mutation{model.NewPutMutation([]byte("counter"), model.EncodeInt64(9223372036854775807))},
				}
			} else {
				cmd = model.UserCommand{
					ClientID: cmdCID, Sequence: seq,
					Mutations: []model.Mutation{model.NewAddInt64Mutation([]byte("counter"), 5)},
				}
			}
		case 3:
			// Empty value & binary key delete/recreate.
			bk := keySet[2]
			if rng.nextU64()%2 == 0 {
				cmd = model.UserCommand{ClientID: cmdCID, Sequence: seq, Mutations: []model.Mutation{model.NewPutMutation(bk, []byte{})}}
			} else {
				cmd = model.UserCommand{ClientID: cmdCID, Sequence: seq, Mutations: []model.Mutation{model.NewDeleteMutation(bk)}}
			}
		case 4:
			// Assertions mix (abs/exists/int-at-least).
			cmd = model.UserCommand{
				ClientID: cmdCID, Sequence: seq,
				Assertions: []model.Assertion{model.NewAssertExists([]byte("A")), model.NewAssertIntAtLeast([]byte("B"), 500)},
				Mutations:  []model.Mutation{model.NewPutMutation(keySet[2], []byte("conditional-ok"))},
			}
		case 5:
			cmd = model.UserCommand{
				ClientID:  cmdCID,
				Sequence:  seq,
				Mutations: []model.Mutation{model.NewPutMutation([]byte("B"), model.EncodeInt64(450))},
			}
		default:
			tcmd, _ := model.NewTransferCommand(cmdCID, seq, []byte("B"), []byte("A"), 25, cfg.Limits)
			cmd = tcmd
		}
		raw, _ := model.EncodeUserCommand(cmd, cfg.Limits)
		return raw
	}

	var activeWaiters []*SimWaiter
	for step := 0; step < faultSteps; step++ {
		choice := rng.nextU64() % 100
		switch {
		case choice < 45:
			dt := (rng.nextU64() % 3) + 1
			if err := sim.Advance(dt); err != nil {
				return "", "", 0, 0, fmt.Errorf("seed=%d step=%d Advance: %w", seed, step, err)
			}
		case choice < 65:
			// Propose onto ready leader cleanly.
			for _, id := range order {
				if st, ok := sim.NodeStatus(id); ok && st.LeaderAdmissionReady {
					dropResp := (rng.nextU64() % 5) == 0
					w, err := sim.ProposeClient(id, fmt.Sprintf("s%d-p%d", seed, step), genCmd(step), dropResp)
					if err == nil && w != nil {
						activeWaiters = append(activeWaiters, w)
					}
					break
				}
			}
		case choice < 72:
			// Randomly cancel an active unresolved waiter (P07-ACK-06 / INV-15).
			for i, w := range activeWaiters {
				if !w.Resolved {
					if err := sim.CancelClientWaiter(w); err != nil {
						return "", "", 0, 0, fmt.Errorf("seed=%d step=%d cancel: %w", seed, step, err)
					}
					activeWaiters = append(activeWaiters[:i], activeWaiters[i+1:]...)
					break
				}
			}
		case choice < 85:
			// Network faults (asymmetric drops/delays/partitions or heal).
			a := order[int(rng.nextU64()%3)]
			b := order[int(rng.nextU64()%3)]
			if a != b {
				switch rng.nextU64() % 4 {
				case 0:
					sim.SetLink(a, b, LinkFaultPolicy{Blocked: true})
				case 1:
					sim.SetLink(a, b, LinkFaultPolicy{MinDelay: 1, MaxDelay: 5, DropPermille: 200, DupPermille: 200})
				default:
					sim.HealAll()
				}
			}
		case choice < 92:
			// Consumer pause / unpause or minority crash.
			target := order[int(rng.nextU64()%3)]
			if step%2 == 0 {
				if err := sim.SetConsumerPaused(target, rng.nextU64()%3 == 0); err != nil {
					return "", "", 0, 0, fmt.Errorf("seed=%d step=%d pause: %w", seed, step, err)
				}
			} else {
				if err := sim.CrashNode(target, rng.nextU64()%2 == 0); err != nil {
					return "", "", 0, 0, fmt.Errorf("seed=%d step=%d crash: %w", seed, step, err)
				}
			}
		default:
			for _, id := range order {
				if _, ok := sim.NodeStatus(id); !ok {
					if err := sim.RecoverNode(id); err != nil {
						return "", "", 0, 0, fmt.Errorf("seed=%d step=%d recover: %w", seed, step, err)
					}
					break
				}
			}
		}
	}

	if healSteps > 0 {
		sim.HealAll()
		for _, a := range order {
			for _, b := range order {
				if a != b {
					sim.SetLink(a, b, LinkFaultPolicy{MinDelay: 1, MaxDelay: 2})
				}
			}
		}
		for _, id := range order {
			if err := sim.RecoverNode(id); err != nil {
				return "", "", 0, 0, fmt.Errorf("seed=%d heal recover(%s): %w", seed, id, err)
			}
			if err := sim.SetConsumerPaused(id, false); err != nil {
				return "", "", 0, 0, fmt.Errorf("seed=%d heal unpause(%s): %w", seed, id, err)
			}
		}
		finalProposeDone := false
		for tstep := 0; tstep < healSteps*2; tstep++ {
			if err := sim.Advance(1); err != nil {
				return "", "", 0, 0, fmt.Errorf("seed=%d heal=%d Advance: %w", seed, tstep, err)
			}
			if !finalProposeDone && tstep >= healSteps/2 {
				for _, id := range order {
					if st, ok := sim.NodeStatus(id); ok && st.LeaderAdmissionReady {
						_, _ = sim.ProposeClient(id, fmt.Sprintf("s%d-final", seed), genCmd(tstep), false)
						finalProposeDone = true
						break
					}
				}
			}
		}
		// Verify all 3 nodes share exact VDB-HISTORY-01 digest at min(PublishedApplied) & maxCommitted.
		maxC := sim.rsmChecker.MaxCommitted()
		refDig, err := sim.rsmChecker.Evaluator().HistoryDigestAt(maxC)
		if err != nil {
			return "", "", 0, 0, err
		}
		for _, id := range order {
			m := sim.NodeMachine(id)
			if m == nil {
				return "", "", 0, 0, fmt.Errorf("seed=%d healed node %s has nil machine", seed, id)
			}
			pub, perr := m.Snapshot()
			if perr != nil {
				return "", "", 0, 0, perr
			}
			if pub.Boundary < maxC {
				return "", "", 0, 0, fmt.Errorf("seed=%d healed node %s lagging published=%d < maxCommitted=%d", seed, id, pub.Boundary, maxC)
			}
			hImg, herr := m.ExportHistoryAt(maxC)
			if herr != nil {
				return "", "", 0, 0, herr
			}
			if hImg.SHA256 != refDig {
				return "", "", 0, 0, fmt.Errorf("seed=%d node %s history mismatch at %d", seed, id, maxC)
			}
		}
		sum := sha256.Sum256(sim.TraceJSONL())
		return hex.EncodeToString(sum[:]), hex.EncodeToString(refDig[:]), maxC, len(sim.trace), nil
	}

	sum := sha256.Sum256(sim.TraceJSONL())
	return hex.EncodeToString(sum[:]), "", sim.rsmChecker.MaxCommitted(), len(sim.trace), nil
}
