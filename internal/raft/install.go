package raft

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"fmt"
	"io"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raftstore"
	"veritydb/internal/transport"
	"veritydb/internal/transport/wire"
)

const defaultSnapshotChunkBytes = 1 << 20

// CaptureSnapshotTicket returns a pinned (index, term) eligible for local checkpoint capture
// when the engine is healthy, the consumer has not failed, and consumedIndex > 0.
func (e *Engine) CaptureSnapshotTicket() (index uint64, term uint64, ok bool) {
	if !e.healthy || e.consumerFailed || e.consumedIndex == 0 {
		return 0, 0, false
	}
	t, found := e.store.TermAt(e.consumedIndex)
	if !found || t == 0 {
		return 0, 0, false
	}
	return e.consumedIndex, t, true
}

// PrepareInstallSnapshotTerm validates the inbound InstallSnapshot leader term,
// source voter membership, and dual-leader invariants, stepping down on higher term
// (returning steppedDown=true so the caller can abort any stale staging stream).
func (e *Engine) PrepareInstallSnapshotTerm(
	now uint64,
	srcPeer string,
	req wire.InstallSnapshotRequest,
) (hs raftstore.HardState, steppedDown bool, reject bool, resp wire.InstallSnapshotResponse, eff Effects, err error) {
	if !e.healthy {
		return raftstore.HardState{}, false, true, wire.InstallSnapshotResponse{}, eff,
			model.NewError(model.ErrPoisoned, model.CategoryStorage, "engine", "node consensus engine unhealthy")
	}
	if !e.voterSet[srcPeer] || srcPeer == e.localID {
		return raftstore.HardState{}, false, true, wire.InstallSnapshotResponse{}, eff,
			model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "source",
				"unknown or self InstallSnapshot source %q", srcPeer)
	}
	if req.LeaderTerm == 0 || req.LastIncludedIndex == 0 || req.LastIncludedTerm == 0 || req.LastIncludedTerm > req.LeaderTerm {
		return raftstore.HardState{}, false, true, wire.InstallSnapshotResponse{
			Term:       e.store.HardState().CurrentTerm,
			TransferID: req.TransferID,
			Receipt:    wire.ReceiptRejected,
		}, eff, nil
	}
	hs = e.store.HardState()
	if req.LeaderTerm < hs.CurrentTerm {
		return hs, false, true, wire.InstallSnapshotResponse{
			Term:       hs.CurrentTerm,
			TransferID: req.TransferID,
			Receipt:    wire.ReceiptRejected,
		}, eff, nil
	}
	if req.LeaderTerm > hs.CurrentTerm {
		if serr := e.stepDownLocked(now, req.LeaderTerm, true, "higher_term_install_snapshot", &eff); serr != nil {
			return hs, false, true, wire.InstallSnapshotResponse{}, eff, serr
		}
		hs = e.store.HardState()
		steppedDown = true
	} else {
		if e.role == RoleLeader {
			cErr := model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "leader_term",
				"same-term leader contradiction on InstallSnapshot from %q in term %d", srcPeer, hs.CurrentTerm)
			e.failClosedLocked(now, "same-term dual-leader contradiction", cErr, &eff)
			return hs, false, true, wire.InstallSnapshotResponse{}, eff, cErr
		}
		if e.role == RoleCandidate {
			e.role = RoleFollower
			eff.CancelElection = e.activeElectionKeysLocked(e.electionGen)
			e.electionGen++
			e.votesGranted = make(map[string]bool, config.ExpectedVoterCount)
			e.emitDiag(&eff, now, DiagStepDown, hs.CurrentTerm, e.store.LastPos().Index, srcPeer, "", "same_term_leader_install_snapshot")
		}
	}

	e.leaderHint = srcPeer
	e.leaderHintTerm = hs.CurrentTerm
	e.resetElectionTimerLocked(now, &eff)
	return hs, steppedDown, false, wire.InstallSnapshotResponse{}, eff, nil
}

// CheckInstallEligibility enforces conservative Phase 10 install rules:
//   - Exact idempotent proof if the selected snapshot already matches (S, T, len, wireSHA) and consumedIndex >= S.
//   - Reject/defer when S <= A (already applied) or S < C (below known commit).
//   - Fail closed on committed term mismatch when S == C.
func (e *Engine) CheckInstallEligibility(
	now uint64,
	snapIndex, snapTerm, snapLen uint64,
	snapSHA [32]byte,
) (alreadyInstalled bool, eligible bool, reason string, eff Effects) {
	if !e.healthy {
		return false, false, "engine unhealthy", eff
	}
	if ss, ok := e.store.(SnapshotStore); ok {
		sel := ss.SelectedSnapshot()
		if sel.HasSnapshot() &&
			sel.Index == snapIndex && sel.Term == snapTerm &&
			sel.Length == snapLen && sel.SHA256 == snapSHA &&
			e.basePos.Index == snapIndex && e.basePos.Term == snapTerm &&
			e.consumedIndex >= snapIndex && e.localReadReady {
			return true, false, "", eff
		}
	}
	if snapIndex <= e.consumedIndex {
		return false, false, fmt.Sprintf("snapshot %d <= applied boundary %d", snapIndex, e.consumedIndex), eff
	}
	if snapIndex < e.commitIndex {
		return false, false, fmt.Sprintf("snapshot %d < known commit %d", snapIndex, e.commitIndex), eff
	}
	if snapIndex == e.commitIndex {
		if t, ok := e.store.TermAt(snapIndex); ok && t != snapTerm {
			cErr := model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "install.contradiction",
				"committed entry at %d has term %d != snapshot term %d", snapIndex, t, snapTerm)
			e.failClosedLocked(now, "committed term contradiction on InstallSnapshot", cErr, &eff)
			return false, false, cErr.Error(), eff
		}
	}
	return false, true, "", eff
}

// AdvanceAfterSnapshotInstall updates volatile consensus boundaries after durable VDBRMF02
// selection and published combined root reset at newBase = (S, T) have both succeeded.
func (e *Engine) AdvanceAfterSnapshotInstall(
	now uint64,
	newBase raftstore.LogPos,
	newLastPos raftstore.LogPos,
	snapGen uint64,
	srcPeer string,
) Effects {
	var eff Effects
	e.basePos = newBase
	e.selfMatch = newLastPos.Index
	if newBase.Index > e.commitIndex {
		e.commitIndex = newBase.Index
	}
	e.consumedIndex = newBase.Index
	e.consumerInflightIdx = 0
	e.applyGen++
	e.localReadReady = true
	e.recoveryTargetIndex = newBase.Index
	e.emitDiag(&eff, now, DiagSnapshotInstalled, newBase.Term, newBase.Index, srcPeer, "",
		fmt.Sprintf("snap_gen=%d last_index=%d apply_gen=%d", snapGen, newLastPos.Index, e.applyGen))
	if e.consumedIndex < e.commitIndex && e.cfg.ConsumerAttached && !e.consumerFailed {
		eff.WakeConsumer = true
	}
	return eff
}

// HandleInstallSnapshotResponse updates leader replication progress strictly after correlated
// current-term ReceiptInstalled. ReceiptStaged NEVER advances matchIndex or nextIndex.
func (e *Engine) HandleInstallSnapshotResponse(
	now uint64,
	peerID string,
	leaderGen uint64,
	req wire.InstallSnapshotRequest,
	resp wire.InstallSnapshotResponse,
	opErr error,
) Effects {
	var eff Effects
	if !e.healthy || !e.voterSet[peerID] || peerID == e.localID {
		return eff
	}
	p := e.peers[peerID]
	if opErr != nil {
		return eff
	}
	hs := e.store.HardState()
	if resp.Term > hs.CurrentTerm {
		_ = e.stepDownLocked(now, resp.Term, true, "higher_term_install_snapshot_resp", &eff)
		return eff
	}
	if e.role != RoleLeader || leaderGen != e.leaderGen || req.LeaderTerm != hs.CurrentTerm || resp.Term != hs.CurrentTerm {
		return eff
	}
	if resp.TransferID != req.TransferID {
		return eff
	}
	switch resp.Receipt {
	case wire.ReceiptStaged:
		// Never advance matchIndex or nextIndex on staged chunks.
		return eff
	case wire.ReceiptInstalled:
		if !req.Final {
			return eff
		}
		if req.LastIncludedIndex > p.matchIndex {
			p.matchIndex = req.LastIncludedIndex
			e.emitDiag(&eff, now, DiagMatchAdvanced, hs.CurrentTerm, p.matchIndex, peerID, "", "snapshot_installed")
		}
		if req.LastIncludedIndex+1 > p.nextIndex {
			p.nextIndex = req.LastIncludedIndex + 1
		}
		p.inflight = false
		p.snapInflight = false
		p.activeAttemptID = 0
		p.retryDue = 0
		p.consecutiveErrs = 0
		e.recomputeLeaderCommitLocked(now, &eff)
		if p.nextIndex <= e.store.LastPos().Index {
			e.sendAppendToPeerLocked(now, p, &eff)
		}
		return eff
	default:
		p.inflight = false
		p.snapInflight = false
		p.activeAttemptID = 0
		p.retryDue = checkedAddUint64(now, e.cfg.RetryTicks)
		return eff
	}
}

// AdvanceBaseAfterCompaction updates only the Engine's physical base position after a durable
// local compaction selection. It NEVER modifies commitIndex, consumedIndex, selfMatch,
// hard state, remote matchIndex values, or localReadReady.
func (e *Engine) AdvanceBaseAfterCompaction(now uint64, newBase, newLastPos raftstore.LogPos, oldGen, newGen uint64) Effects {
	var eff Effects
	if newBase.Index > e.basePos.Index {
		e.basePos = newBase
	}
	e.emitDiag(&eff, now, DiagCompacted, newBase.Term, newBase.Index, "", "",
		fmt.Sprintf("old_gen=%d new_gen=%d last=%d", oldGen, newGen, newLastPos.Index))
	return eff
}

// ClearSnapshotAttempt releases an auto-triggered snapshot transfer slot cleanly after completion or error.
func (e *Engine) ClearSnapshotAttempt(now uint64, peerID string, attemptID, leaderGen uint64, opErr error) Effects {
	var eff Effects
	p, ok := e.peers[peerID]
	if !ok || leaderGen != e.leaderGen || !p.snapInflight || p.activeAttemptID != attemptID {
		return eff
	}
	p.inflight = false
	p.snapInflight = false
	p.activeAttemptID = 0
	if opErr != nil {
		p.consecutiveErrs++
		p.retryDue = checkedAddUint64(now, e.cfg.RetryTicks)
	}
	return eff
}

// AdvanceBaseAfterCompaction notifies the running single-owner Raft Node that a durable
// local compaction advanced the physical base position.
func (n *Node) AdvanceBaseAfterCompaction(ctx context.Context, newBase, newLastPos raftstore.LogPos, oldGen, newGen uint64) error {
	done := make(chan struct{}, 1)
	if !n.submitControl(func(o *ownerRuntime) {
		eff := o.eng.AdvanceBaseAfterCompaction(o.node.nowMS(), newBase, newLastPos, oldGen, newGen)
		o.processEffects(eff)
		done <- struct{}{}
	}) {
		return context.Canceled
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	case <-n.stopCtx.Done():
		return context.Canceled
	}
}

// CaptureLocalCheckpoint coordinates a pinned local checkpoint capture at the current
// confirmed applied boundary (consumedIndex) without deleting log entries or advancing BaseIndex.
func (n *Node) CaptureLocalCheckpoint(ctx context.Context) (raftstore.SnapshotMeta, error) {
	if n.cfg.SnapshotCoord == nil {
		return raftstore.SnapshotMeta{},
			model.NewError(model.ErrNotImplemented, model.CategoryUnsupported, "snapshot", "SnapshotCoordinator not configured")
	}
	type ticketRes struct {
		idx  uint64
		term uint64
		ok   bool
	}
	ch := make(chan ticketRes, 1)
	if !n.submitControl(func(o *ownerRuntime) {
		i, t, ok := o.eng.CaptureSnapshotTicket()
		ch <- ticketRes{idx: i, term: t, ok: ok}
	}) {
		return raftstore.SnapshotMeta{}, context.Canceled
	}
	var tick ticketRes
	select {
	case tick = <-ch:
	case <-ctx.Done():
		return raftstore.SnapshotMeta{}, ctx.Err()
	case <-n.stopCtx.Done():
		return raftstore.SnapshotMeta{}, context.Canceled
	}
	if !tick.ok {
		return raftstore.SnapshotMeta{},
			model.NewError(model.ErrVersionNotApplied, model.CategoryConsistency, "snapshot", "no applied boundary eligible for local checkpoint")
	}

	meta, err := n.cfg.SnapshotCoord.CaptureCheckpoint(ctx, tick.idx, tick.term)
	if err != nil {
		return raftstore.SnapshotMeta{}, err
	}
	_ = n.submitControl(func(o *ownerRuntime) {
		var eff Effects
		o.eng.emitDiag(&eff, o.node.nowMS(), DiagSnapshotCaptured, tick.term, tick.idx, "", "",
			fmt.Sprintf("gen=%d len=%d", meta.Generation, meta.Length))
		o.processEffects(eff)
	})
	return meta, nil
}

// SendSnapshotResult summarizes a leader-initiated chunked snapshot transfer.
type SendSnapshotResult struct {
	TargetPeer   string
	TransferID   [16]byte
	Index        uint64
	Term         uint64
	TotalBytes   uint64
	ChunksSent   int
	Receipt      wire.SnapshotReceiptKind
	ResponseTerm uint64
}

// SendSnapshotToPeer streams this node's currently selected immutable snapshot to targetPeer
// over VDBRPC01 MethodInstallSnapshot, correlating receipts and updating peer progress only
// upon confirmed current-term ReceiptInstalled.
func (n *Node) SendSnapshotToPeer(ctx context.Context, targetPeer string, chunkBytes int) (SendSnapshotResult, error) {
	if chunkBytes <= 0 {
		chunkBytes = n.cfg.SnapshotChunkBytes
	}
	if chunkBytes <= 0 {
		chunkBytes = defaultSnapshotChunkBytes
	}
	if chunkBytes > wire.DefaultMaxSnapshotChunkBytes {
		chunkBytes = wire.DefaultMaxSnapshotChunkBytes
	}

	st, err := n.Status(ctx)
	if err != nil {
		return SendSnapshotResult{}, err
	}
	if st.Role != RoleLeader {
		return SendSnapshotResult{}, model.FormatCodedError(model.ErrNotLeader, model.CategoryLeadership, "role",
			"node %q is not leader for snapshot send", n.cfg.LocalNodeID)
	}
	leaderTerm := st.CurrentTerm
	leaderGen := st.LeaderGen

	var rc io.ReadCloser
	var meta raftstore.SnapshotMeta
	if ps, ok := interface{}(n.store).(SnapshotPinStore); ok {
		sh, perr := ps.PinSelectedSnapshot()
		if perr != nil {
			return SendSnapshotResult{}, perr
		}
		defer func() { _ = sh.Close() }()
		meta = sh.Meta()
		rc, err = sh.OpenReadOnly()
		if err != nil {
			return SendSnapshotResult{}, err
		}
	} else {
		rc, meta, err = n.store.OpenSelectedSnapshot()
		if err != nil {
			return SendSnapshotResult{}, err
		}
	}
	defer func() { _ = rc.Close() }()

	var xid [16]byte
	if _, err := rand.Read(xid[:]); err != nil {
		return SendSnapshotResult{}, err
	}
	res := SendSnapshotResult{
		TargetPeer: targetPeer,
		TransferID: xid,
		Index:      meta.Index,
		Term:       meta.Term,
		TotalBytes: meta.Length,
	}

	buf := make([]byte, chunkBytes)
	var offset uint64
	for offset < meta.Length {
		rem := meta.Length - offset
		toRead := uint64(len(buf))
		if rem < toRead {
			toRead = rem
		}
		chunk := buf[:toRead]
		if _, err := io.ReadFull(rc, chunk); err != nil {
			return res, model.WrapError(model.ErrIO, model.CategoryStorage, "snapshot.send_read", "failed reading selected snapshot chunk", err)
		}
		endOff := offset + toRead
		isFinal := endOff == meta.Length
		req := wire.InstallSnapshotRequest{
			LeaderTerm:        leaderTerm,
			LastIncludedIndex: meta.Index,
			LastIncludedTerm:  meta.Term,
			TransferID:        xid,
			TotalBytes:        meta.Length,
			ChunkOffset:       offset,
			ImageSHA256:       meta.SHA256,
			ChunkSHA256:       sha256.Sum256(chunk),
			Final:             isFinal,
			ChunkData:         append([]byte(nil), chunk...),
		}

		callCtx, cancel := context.WithTimeout(ctx, n.cfg.RPCTimeout*4)
		callRes, callErr := n.caller.Call(callCtx, targetPeer, transport.CallerContext{
			Generation: leaderGen,
			Purpose:    "install-snapshot",
		}, wire.MethodInstallSnapshot, wire.Payload{SnapshotReq: &req})
		cancel()

		res.ChunksSent++
		var resp wire.InstallSnapshotResponse
		if callErr == nil && callRes.Payload.SnapshotResp != nil {
			resp = *callRes.Payload.SnapshotResp
		}
		n.submitControl(func(o *ownerRuntime) {
			eff := o.eng.HandleInstallSnapshotResponse(o.node.nowMS(), targetPeer, leaderGen, req, resp, callErr)
			o.processEffects(eff)
		})
		if callErr != nil {
			return res, callErr
		}
		res.Receipt = resp.Receipt
		res.ResponseTerm = resp.Term
		if resp.Term > leaderTerm {
			return res, model.FormatCodedError(model.ErrNotLeader, model.CategoryLeadership, "term",
				"peer %q reported higher term %d during snapshot transfer", targetPeer, resp.Term)
		}
		if resp.Receipt == wire.ReceiptRejected {
			return res, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryConsistency, "snapshot.rejected",
				"peer %q rejected snapshot chunk at offset %d (next=%d)", targetPeer, offset, resp.NextExpectedOffset)
		}
		if resp.Receipt == wire.ReceiptInstalled {
			return res, nil
		}
		offset = endOff
	}
	return res, nil
}

func (n *Node) handleInstallSnapshot(ctx context.Context, req transport.InboundRequest) (transport.OutboundReply, error) {
	if n.cfg.SnapshotCoord == nil {
		return transport.OutboundReply{Status: wire.StatusUnsupportedCapability}, nil
	}
	if req.Payload.SnapshotReq == nil {
		return transport.OutboundReply{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "payload", "missing SnapshotReq")
	}
	if n.stopCtx.Err() != nil {
		return transport.OutboundReply{Status: wire.StatusShuttingDown}, nil
	}
	snapReq := *req.Payload.SnapshotReq

	// Serialize inbound snapshot chunk staging & installation cleanly outside the owner loop.
	n.snapMu.Lock()
	defer n.snapMu.Unlock()

	type termCheckRes struct {
		hs          raftstore.HardState
		steppedDown bool
		reject      bool
		resp        wire.InstallSnapshotResponse
		err         error
	}
	tcCh := make(chan termCheckRes, 1)
	if !n.submitControl(func(o *ownerRuntime) {
		hs, stepped, rej, resp, eff, err := o.eng.PrepareInstallSnapshotTerm(o.node.nowMS(), req.SourceNodeID, snapReq)
		o.processEffects(eff)
		tcCh <- termCheckRes{hs: hs, steppedDown: stepped, reject: rej, resp: resp, err: err}
	}) {
		return transport.OutboundReply{Status: wire.StatusShuttingDown}, nil
	}
	var tc termCheckRes
	select {
	case tc = <-tcCh:
	case <-n.stopCtx.Done():
		return transport.OutboundReply{Status: wire.StatusShuttingDown}, nil
	case <-ctx.Done():
		return transport.OutboundReply{}, ctx.Err()
	}
	if tc.err != nil {
		return transport.OutboundReply{Status: wire.StatusInternalFailure}, nil
	}
	if tc.reject {
		return transport.OutboundReply{Status: wire.StatusOK, Payload: wire.Payload{SnapshotResp: &tc.resp}}, nil
	}
	if tc.steppedDown {
		// Higher term arrived: discard any stale staging stream from older term.
		n.cfg.SnapshotCoord.AbortStagingIfOlderTerm(tc.hs.CurrentTerm)
	}

	// Check idempotent already-installed proof or conservative eligibility before staging/finalizing.
	type eligRes struct {
		already  bool
		eligible bool
		reason   string
	}
	elCh := make(chan eligRes, 1)
	if !n.submitControl(func(o *ownerRuntime) {
		al, el, re, eff := o.eng.CheckInstallEligibility(o.node.nowMS(), snapReq.LastIncludedIndex, snapReq.LastIncludedTerm, snapReq.TotalBytes, snapReq.ImageSHA256)
		o.processEffects(eff)
		elCh <- eligRes{already: al, eligible: el, reason: re}
	}) {
		return transport.OutboundReply{Status: wire.StatusShuttingDown}, nil
	}
	var el eligRes
	select {
	case el = <-elCh:
	case <-n.stopCtx.Done():
		return transport.OutboundReply{Status: wire.StatusShuttingDown}, nil
	case <-ctx.Done():
		return transport.OutboundReply{}, ctx.Err()
	}
	if el.already {
		resp := wire.InstallSnapshotResponse{
			Term:               tc.hs.CurrentTerm,
			TransferID:         snapReq.TransferID,
			NextExpectedOffset: snapReq.TotalBytes,
			Receipt:            wire.ReceiptInstalled,
		}
		return transport.OutboundReply{Status: wire.StatusOK, Payload: wire.Payload{SnapshotResp: &resp}}, nil
	}
	if !el.eligible {
		resp := wire.InstallSnapshotResponse{
			Term:       tc.hs.CurrentTerm,
			TransferID: snapReq.TransferID,
			Receipt:    wire.ReceiptRejected,
		}
		return transport.OutboundReply{Status: wire.StatusOK, Payload: wire.Payload{SnapshotResp: &resp}}, nil
	}

	clusterID := n.cfg.ClusterID
	if len(clusterID) == 0 {
		clusterID = n.cfg.Cluster.ClusterID[:]
	}
	nextOff, complete, stagedPath, rejected, serr := n.cfg.SnapshotCoord.AcceptChunk(
		clusterID, req.SourceNodeID, n.cfg.LocalNodeID, n.cfg.Incarnation, tc.hs.CurrentTerm, snapReq,
	)
	if serr != nil || rejected {
		resp := wire.InstallSnapshotResponse{
			Term:               tc.hs.CurrentTerm,
			TransferID:         snapReq.TransferID,
			NextExpectedOffset: nextOff,
			Receipt:            wire.ReceiptRejected,
		}
		return transport.OutboundReply{Status: wire.StatusOK, Payload: wire.Payload{SnapshotResp: &resp}}, nil
	}
	if !complete {
		resp := wire.InstallSnapshotResponse{
			Term:               tc.hs.CurrentTerm,
			TransferID:         snapReq.TransferID,
			NextExpectedOffset: nextOff,
			Receipt:            wire.ReceiptStaged,
		}
		return transport.OutboundReply{Status: wire.StatusOK, Payload: wire.Payload{SnapshotResp: &resp}}, nil
	}

	// Stream complete and whole-image wire SHA-256 verified!
	// Decode & cross-section validate into a private immutable root OUTSIDE the owner goroutine.
	wantIdx := snapReq.LastIncludedIndex
	wantTerm := snapReq.LastIncludedTerm
	wantSHA := snapReq.ImageSHA256
	prep, derr := n.cfg.SnapshotCoord.DecodeAndValidate(
		stagedPath, clusterID, n.store.VoterSetDigest(), wantIdx, wantTerm, wantSHA,
	)
	if derr != nil {
		n.cfg.SnapshotCoord.AbortAllStaging()
		n.submitControl(func(o *ownerRuntime) {
			var eff Effects
			o.eng.emitDiag(&eff, o.node.nowMS(), DiagSnapshotRejected, wantTerm, wantIdx, req.SourceNodeID, "", derr.Error())
			o.processEffects(eff)
		})
		resp := wire.InstallSnapshotResponse{
			Term:       tc.hs.CurrentTerm,
			TransferID: snapReq.TransferID,
			Receipt:    wire.ReceiptRejected,
		}
		return transport.OutboundReply{Status: wire.StatusOK, Payload: wire.Payload{SnapshotResp: &resp}}, nil
	}

	// Quiesce consumer worker cleanly so no apply races with InstallSnapshotPair / root publish.
	if n.cfg.Consumer != nil {
		if qerr := n.quiesceConsumer(ctx); qerr != nil {
			n.cfg.SnapshotCoord.AbortAllStaging()
			return transport.OutboundReply{Status: wire.StatusShuttingDown}, nil
		}
		defer n.resumeConsumer()
	}

	// Re-check term and eligibility right before atomic durable transition.
	type finalCheck struct {
		ok      bool
		already bool
		commit  uint64
		term    uint64
	}
	fcCh := make(chan finalCheck, 1)
	if !n.submitControl(func(o *ownerRuntime) {
		curHS := o.eng.store.HardState()
		if !o.eng.healthy || curHS.CurrentTerm != tc.hs.CurrentTerm || o.eng.role == RoleLeader {
			fcCh <- finalCheck{ok: false, term: curHS.CurrentTerm}
			return
		}
		al, el, _, eff := o.eng.CheckInstallEligibility(o.node.nowMS(), wantIdx, wantTerm, snapReq.TotalBytes, wantSHA)
		o.processEffects(eff)
		fcCh <- finalCheck{ok: el, already: al, commit: o.eng.commitIndex, term: curHS.CurrentTerm}
	}) {
		n.cfg.SnapshotCoord.AbortAllStaging()
		return transport.OutboundReply{Status: wire.StatusShuttingDown}, nil
	}
	var fc finalCheck
	select {
	case fc = <-fcCh:
	case <-n.stopCtx.Done():
		n.cfg.SnapshotCoord.AbortAllStaging()
		return transport.OutboundReply{Status: wire.StatusShuttingDown}, nil
	}
	if fc.already {
		n.cfg.SnapshotCoord.AbortAllStaging()
		resp := wire.InstallSnapshotResponse{
			Term:               fc.term,
			TransferID:         snapReq.TransferID,
			NextExpectedOffset: snapReq.TotalBytes,
			Receipt:            wire.ReceiptInstalled,
		}
		return transport.OutboundReply{Status: wire.StatusOK, Payload: wire.Payload{SnapshotResp: &resp}}, nil
	}
	if !fc.ok {
		n.cfg.SnapshotCoord.AbortAllStaging()
		resp := wire.InstallSnapshotResponse{
			Term:       fc.term,
			TransferID: snapReq.TransferID,
			Receipt:    wire.ReceiptRejected,
		}
		return transport.OutboundReply{Status: wire.StatusOK, Payload: wire.Payload{SnapshotResp: &resp}}, nil
	}

	// Promote verified staging file into immutable raft-snapshot-<gen>.bin.
	gen, finalSnapPath, gerr := n.store.NextSnapshotGeneration()
	if gerr != nil {
		n.cfg.SnapshotCoord.AbortAllStaging()
		return transport.OutboundReply{Status: wire.StatusInternalFailure}, nil
	}
	if perr := n.cfg.SnapshotCoord.PromoteComplete(snapReq.TransferID, finalSnapPath); perr != nil {
		return transport.OutboundReply{Status: wire.StatusInternalFailure}, nil
	}

	snapMeta := raftstore.SnapshotMeta{
		Generation: gen,
		Index:      wantIdx,
		Term:       wantTerm,
		Length:     prep.TotalBytes(),
		SHA256:     prep.WireSHA256(),
	}
	if _, _, ierr := n.store.InstallSnapshotPair(snapMeta, fc.commit, n.cfg.BeforeSnapshotManifestRename); ierr != nil {
		return transport.OutboundReply{Status: wire.StatusInternalFailure}, nil
	}

	if n.cfg.BeforeSnapshotPublish != nil {
		n.cfg.BeforeSnapshotPublish()
	}

	// Publish decoded root atomically BEFORE acknowledging ReceiptInstalled.
	if rerr := prep.Publish(); rerr != nil {
		n.submitControl(func(o *ownerRuntime) {
			var eff Effects
			o.eng.failClosedLocked(o.node.nowMS(), "failed publishing installed snapshot root", rerr, &eff)
			o.processEffects(eff)
		})
		return transport.OutboundReply{Status: wire.StatusInternalFailure}, nil
	}

	newBase := n.store.BasePos()
	newLast := n.store.LastPos()
	ackDone := make(chan struct{}, 1)
	if n.submitControl(func(o *ownerRuntime) {
		eff := o.eng.AdvanceAfterSnapshotInstall(o.node.nowMS(), newBase, newLast, gen, req.SourceNodeID)
		o.processEffects(eff)
		ackDone <- struct{}{}
	}) {
		select {
		case <-ackDone:
		case <-n.stopCtx.Done():
		}
	}
	if n.cfg.OnAppliedBoundary != nil {
		n.cfg.OnAppliedBoundary(n.cfg.Incarnation, newBase.Index)
	}

	resp := wire.InstallSnapshotResponse{
		Term:               fc.term,
		TransferID:         snapReq.TransferID,
		NextExpectedOffset: snapReq.TotalBytes,
		Receipt:            wire.ReceiptInstalled,
	}
	return transport.OutboundReply{Status: wire.StatusOK, Payload: wire.Payload{SnapshotResp: &resp}}, nil
}
