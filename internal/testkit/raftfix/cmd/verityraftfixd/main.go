// Command verityraftfixd is an isolated, test-only Phase 06/07 consensus/RSM supervisor
// binary wrapping server.ConsensusRuntime over a hooked OS filesystem and stdin JSON control.
// It is NEVER imported by production verityd.
package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"sync"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raft"
	"veritydb/internal/raftstore"
	"veritydb/internal/readsvc"
	"veritydb/internal/server"
	"veritydb/internal/statemachine"
	"veritydb/internal/storage/mvcc"
	"veritydb/internal/testkit/raftfix"
	"veritydb/internal/transaction"
	"veritydb/internal/transport/wire"
	"veritydb/pkg/protocol"
)

type rsmPauseState struct {
	mu       sync.Mutex
	cond     *sync.Cond
	armPoint string
	armIndex uint64
	paused   bool
	closed   bool
	writeMsg func(any)
}

func newRSMPauseState(writeMsg func(any)) *rsmPauseState {
	p := &rsmPauseState{writeMsg: writeMsg}
	p.cond = sync.NewCond(&p.mu)
	return p
}

func (p *rsmPauseState) arm(point string, minIndex uint64) {
	p.mu.Lock()
	p.armPoint = point
	p.armIndex = minIndex
	p.mu.Unlock()
}

func (p *rsmPauseState) releaseAll() {
	p.mu.Lock()
	p.armPoint = ""
	p.paused = false
	p.cond.Broadcast()
	p.mu.Unlock()
}

func (p *rsmPauseState) closeAll() {
	p.mu.Lock()
	p.closed = true
	p.armPoint = ""
	p.paused = false
	p.cond.Broadcast()
	p.mu.Unlock()
}

func (p *rsmPauseState) maybePause(point string, index uint64) {
	p.mu.Lock()
	if p.closed || p.armPoint != point || (p.armIndex > 0 && index < p.armIndex) {
		p.mu.Unlock()
		return
	}
	p.armPoint = ""
	p.paused = true
	p.mu.Unlock()

	if p.writeMsg != nil {
		p.writeMsg(map[string]any{
			"type":  "rsm_paused",
			"ok":    true,
			"point": point,
			"index": protocol.Uint64String(index),
		})
	}

	p.mu.Lock()
	for p.paused && !p.closed {
		p.cond.Wait()
	}
	p.mu.Unlock()
}

type fixEventRecorder struct {
	mu     sync.Mutex
	events []any
}

func (r *fixEventRecorder) add(ev any) {
	r.mu.Lock()
	if len(r.events) >= 512 {
		r.events = r.events[1:]
	}
	r.events = append(r.events, ev)
	r.mu.Unlock()
}

func (r *fixEventRecorder) snapshot() []any {
	r.mu.Lock()
	out := make([]any, len(r.events))
	copy(out, r.events)
	r.mu.Unlock()
	return out
}

func main() {
	cfgPath := flag.String("config", "", "cluster config JSON path")
	nodeID := flag.String("node", "", "local node_id")
	dataDir := flag.String("data-dir", "", "consensus directory")
	maxBatch := flag.Int("max-batch", 0, "optional MaxEntriesPerBatch override")
	rsmMode := flag.Bool("rsm", false, "enable Phase 07 replicated transactional state machine")
	flag.Parse()

	if *cfgPath == "" || *nodeID == "" {
		fmt.Fprintln(os.Stderr, "--config and --node required")
		os.Exit(2)
	}
	cfg, err := config.LoadFile(*cfgPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "LoadFile: %v\n", err)
		os.Exit(1)
	}
	dir := *dataDir
	if dir == "" {
		if m, ok := cfg.MemberByNodeID(*nodeID); ok {
			dir = m.DataDir
		}
	}

	var outMu sync.Mutex
	enc := json.NewEncoder(os.Stdout)
	writeMsg := func(msg any) {
		outMu.Lock()
		_ = enc.Encode(msg)
		outMu.Unlock()
	}

	cfs := raftfix.NewCrashFS()
	var tc *raft.TranscriptConsumer
	pauseState := newRSMPauseState(writeMsg)
	rec := &fixEventRecorder{}

	opts := server.ConsensusOptions{
		DataDir:            dir,
		FS:                 cfs,
		MaxEntriesPerBatch: *maxBatch,
		EventSink: func(de raft.DiagEvent) {
			rec.add(map[string]any{"source": "raft", "event": de})
		},
		OnResponseWriteAttempt: func(ev server.ResponseWriteEvent) {
			rec.add(map[string]any{"source": "http_response", "event": ev})
		},
		BeforeSnapshotManifestRename: func() {
			pauseState.maybePause("before_snap_manifest_rename", 0)
		},
		BeforeSnapshotPublish: func() {
			pauseState.maybePause("before_snap_publish", 0)
		},
		CompactionHook: func(stage string) {
			pauseState.maybePause(stage, 0)
		},
	}
	if *rsmMode {
		opts.EnableStateMachine = true
		opts.StateMachineHooks = &statemachine.TestHooks{
			OnAfterPrepareBeforePublish: func(index uint64, _ *mvcc.Root, _ *transaction.TerminalResult) {
				pauseState.maybePause("before_publish", index)
			},
			OnAfterPublishBeforeReturn: func(index uint64, _ *mvcc.Root, _ *transaction.TerminalResult) {
				pauseState.maybePause("after_publish_before_ack", index)
			},
			EventSink: func(ev statemachine.Event) {
				rec.add(map[string]any{"source": "statemachine", "event": ev})
			},
		}
		opts.ResponseHooks = &server.ResponseHooks{
			OnBeforeTxnResponseWrite: func(tok raft.ProposalToken, appliedVersion uint64) {
				pauseState.maybePause("before_response_write", appliedVersion)
			},
		}
		opts.ReadServiceHooks = &readsvc.ServiceHooks{
			OnAfterBarrierAuthBeforeLookup: func(barrierIndex, _ uint64) {
				pauseState.maybePause("after_barrier_auth_before_lookup", barrierIndex)
			},
			OnBeforeEncode: func(_ readsvc.Mode, snapshotVersion uint64) {
				pauseState.maybePause("before_read_encode", snapshotVersion)
			},
		}
	} else {
		tc = raft.NewTranscriptConsumer()
		opts.Consumer = tc
		opts.ConsumerMode = "fixture-transcript"
	}

	cr, err := server.NewConsensusRuntime(cfg, *nodeID, opts)
	if err != nil {
		fmt.Fprintf(os.Stderr, "NewConsensusRuntime: %v\n", err)
		os.Exit(1)
	}
	if err := cr.Start(); err != nil {
		_ = cr.Close()
		fmt.Fprintf(os.Stderr, "Start: %v\n", err)
		os.Exit(1)
	}

	snap := cr.StatusSnapshot()
	writeMsg(map[string]any{
		"type":        "ready",
		"ok":          true,
		"mode":        snap.Mode,
		"node_id":     *nodeID,
		"peer_addr":   cr.PeerAddr(),
		"client_addr": cr.ClientAddr(),
		"incarnation": snap.Consensus.Incarnation,
		"term":        snap.Consensus.CurrentTerm,
		"generation":  snap.Consensus.SelectedGeneration,
	})

	var pauseMu sync.Mutex
	var releaseFn func()
	shutdownCh := make(chan struct{})
	var stopOnce sync.Once
	triggerShutdown := func() {
		stopOnce.Do(func() { close(shutdownCh) })
	}

	var wg sync.WaitGroup
	scanner := bufio.NewScanner(os.Stdin)
	scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
	for scanner.Scan() {
		line := scanner.Bytes()
		var req raftfix.ControlRequest
		if err := json.Unmarshal(line, &req); err != nil {
			writeMsg(raftfix.ControlResponse{ID: req.ID, OK: false, Error: err.Error()})
			continue
		}
		if req.Op == "shutdown" {
			pauseState.closeAll()
			writeMsg(raftfix.ControlResponse{ID: req.ID, OK: true})
			triggerShutdown()
			break
		}

		wg.Add(1)
		go func(r raftfix.ControlRequest) {
			defer wg.Done()
			resp := handleControlReq(r, cfg, cr, tc, cfs, *rsmMode, pauseState, rec, &pauseMu, &releaseFn)
			writeMsg(resp)
		}(req)
	}

	pauseState.closeAll()
	wg.Wait()
	pauseMu.Lock()
	if releaseFn != nil {
		releaseFn()
		releaseFn = nil
	}
	pauseMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = cr.Shutdown(ctx)
	_ = raftstore.FormatVersion
	_ = wire.EntryKindNoop
}

func handleControlReq(
	r raftfix.ControlRequest,
	cfg config.ClusterConfig,
	cr *server.ConsensusRuntime,
	tc *raft.TranscriptConsumer,
	cfs *raftfix.CrashFS,
	rsmMode bool,
	pauseState *rsmPauseState,
	rec *fixEventRecorder,
	pauseMu *sync.Mutex,
	releaseFn *func(),
) raftfix.ControlResponse {
	switch r.Op {
	case "status":
		return raftfix.ControlResponse{ID: r.ID, OK: true, Result: cr.StatusSnapshot()}

	case "propose":
		cmdBytes, err := model.EncodeUserCommand(model.UserCommand{
			ClientID:  model.ClientID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16},
			Sequence:  model.Sequence(r.Seq),
			Mutations: []model.Mutation{model.NewPutMutation([]byte(r.Key), []byte(r.Val))},
		}, cfg.Limits)
		if err != nil {
			code, _ := model.ErrorCodeOf(err)
			return raftfix.ControlResponse{ID: r.ID, OK: false, Code: string(code), Error: err.Error()}
		}
		timeout := 3 * time.Second
		if r.TimeoutMS > 0 {
			timeout = time.Duration(r.TimeoutMS) * time.Millisecond
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		res, perr := cr.Node().Propose(ctx, cmdBytes, r.Wait)
		cancel()
		tv := &raftfix.TokenView{
			Incarnation:   protocol.Uint64String(res.Token.Incarnation),
			Term:          protocol.Uint64String(res.Token.Term),
			Index:         protocol.Uint64String(res.Token.Index),
			CommandSHA256: raftfix.FormatDigest256(res.Token.CommandSHA256),
		}
		if perr != nil {
			code, _ := model.ErrorCodeOf(perr)
			return raftfix.ControlResponse{ID: r.ID, OK: false, Code: string(code), Error: perr.Error(), Outcome: string(res.Outcome), Token: tv}
		}
		if r.Wait && res.Outcome != raft.ProposalCommitted && res.Outcome != raft.ProposalApplied {
			code := ""
			if c, ok := model.ErrorCodeOf(res.Err); ok {
				code = string(c)
			}
			msg := ""
			if res.Err != nil {
				msg = res.Err.Error()
			}
			return raftfix.ControlResponse{ID: r.ID, OK: false, Code: code, Error: msg, Outcome: string(res.Outcome), Token: tv}
		}
		return raftfix.ControlResponse{ID: r.ID, OK: true, Outcome: string(res.Outcome), Token: tv}

	case "transcript":
		if rsmMode {
			m := cr.Machine()
			snap, err := m.Snapshot()
			if err != nil {
				return raftfix.ControlResponse{ID: r.ID, OK: false, Error: err.Error()}
			}
			tr := m.TranscriptSnapshot()
			return raftfix.ControlResponse{
				ID: r.ID,
				OK: true,
				Result: map[string]any{
					"published_boundary": protocol.Uint64String(snap.Boundary),
					"entries":            tr,
				},
			}
		}
		entries := tc.Snapshot()
		idx := tc.ConsumedIndex()
		dig, _ := tc.DigestAt(idx)
		return raftfix.ControlResponse{
			ID:     r.ID,
			OK:     true,
			Digest: dig,
			Result: map[string]any{
				"consumed_index": protocol.Uint64String(idx),
				"entries":        entries,
				"digest":         dig,
			},
		}

	case "digest":
		dig, err := tc.DigestAt(r.Index)
		if err != nil {
			return raftfix.ControlResponse{ID: r.ID, OK: false, Error: err.Error()}
		}
		return raftfix.ControlResponse{ID: r.ID, OK: true, Digest: dig}

	case "history_digest":
		if !rsmMode || cr.Machine() == nil {
			return raftfix.ControlResponse{ID: r.ID, OK: false, Error: "history_digest requires -rsm mode"}
		}
		ver := r.Version
		if ver == 0 {
			ver = r.Index
		}
		img, err := cr.Machine().ExportHistoryAt(ver)
		if err != nil {
			return raftfix.ControlResponse{ID: r.ID, OK: false, Error: err.Error()}
		}
		digHex := hex.EncodeToString(img.SHA256[:])
		return raftfix.ControlResponse{
			ID:     r.ID,
			OK:     true,
			Digest: digHex,
			Result: map[string]any{
				"boundary":        protocol.Uint64String(img.BoundaryVersion),
				"retention_floor": protocol.Uint64String(img.RetentionFloor),
				"sha256":          digHex,
			},
		}

	case "combined_digest":
		if !rsmMode || cr.Machine() == nil {
			return raftfix.ControlResponse{ID: r.ID, OK: false, Error: "combined_digest requires -rsm mode"}
		}
		ver := r.Version
		if ver == 0 {
			ver = r.Index
		}
		img, err := cr.ExportCombinedAt(ver)
		if err != nil {
			return raftfix.ControlResponse{ID: r.ID, OK: false, Error: err.Error()}
		}
		digHex := hex.EncodeToString(img.Summary.SHA256[:])
		return raftfix.ControlResponse{
			ID:     r.ID,
			OK:     true,
			Digest: digHex,
			Result: map[string]any{
				"boundary": protocol.Uint64String(ver),
				"bytes":    len(img.RawBytes),
				"sha256":   digHex,
			},
		}

	case "create_checkpoint":
		if !rsmMode || cr.Node() == nil {
			return raftfix.ControlResponse{ID: r.ID, OK: false, Error: "create_checkpoint requires -rsm mode"}
		}
		timeout := 5 * time.Second
		if r.TimeoutMS > 0 {
			timeout = time.Duration(r.TimeoutMS) * time.Millisecond
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		meta, err := cr.Node().CaptureLocalCheckpoint(ctx)
		cancel()
		if err != nil {
			code, _ := model.ErrorCodeOf(err)
			return raftfix.ControlResponse{ID: r.ID, OK: false, Code: string(code), Error: err.Error()}
		}
		return raftfix.ControlResponse{
			ID:     r.ID,
			OK:     true,
			Digest: hex.EncodeToString(meta.SHA256[:]),
			Result: map[string]any{
				"generation": protocol.Uint64String(meta.Generation),
				"index":      protocol.Uint64String(meta.Index),
				"term":       protocol.Uint64String(meta.Term),
				"length":     protocol.Uint64String(meta.Length),
				"sha256":     hex.EncodeToString(meta.SHA256[:]),
			},
		}

	case "send_snapshot":
		if cr.Node() == nil {
			return raftfix.ControlResponse{ID: r.ID, OK: false, Error: "node not ready"}
		}
		timeout := 10 * time.Second
		if r.TimeoutMS > 0 {
			timeout = time.Duration(r.TimeoutMS) * time.Millisecond
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		sres, err := cr.Node().SendSnapshotToPeer(ctx, r.TargetPeer, r.ChunkBytes)
		cancel()
		if err != nil {
			code, _ := model.ErrorCodeOf(err)
			return raftfix.ControlResponse{
				ID:      r.ID,
				OK:      false,
				Code:    string(code),
				Error:   err.Error(),
				Outcome: sres.Receipt.String(),
			}
		}
		return raftfix.ControlResponse{
			ID:      r.ID,
			OK:      true,
			Outcome: sres.Receipt.String(),
			Result: map[string]any{
				"target_peer": sres.TargetPeer,
				"index":       protocol.Uint64String(sres.Index),
				"term":        protocol.Uint64String(sres.Term),
				"total_bytes": protocol.Uint64String(sres.TotalBytes),
				"chunks_sent": sres.ChunksSent,
				"receipt":     sres.Receipt.String(),
			},
		}

	case "arm_snap_pause":
		pauseState.arm(r.Point, r.Index)
		return raftfix.ControlResponse{ID: r.ID, OK: true}

	case "arm_compact_pause":
		pauseState.arm(r.Point, r.Index)
		return raftfix.ControlResponse{ID: r.ID, OK: true}

	case "compact":
		if cr.Compaction() == nil {
			return raftfix.ControlResponse{ID: r.ID, OK: false, Error: "compaction requires -rsm mode"}
		}
		timeout := 10 * time.Second
		if r.TimeoutMS > 0 {
			timeout = time.Duration(r.TimeoutMS) * time.Millisecond
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		res := cr.Compaction().CompactNow(ctx, r.Reclaim)
		cancel()
		ok := res.Status == "SELECTED" || res.Status == "RECLAIMED" || res.Status == "RECLAMATION_PENDING" || res.Status == "NOTHING_ELIGIBLE"
		return raftfix.ControlResponse{
			ID:      r.ID,
			OK:      ok,
			Outcome: string(res.Status),
			Error:   res.Error,
			Result:  res,
		}

	case "reclaim":
		rres, rerr := cr.Store().ReclaimRetiredGenerations()
		if rerr != nil {
			return raftfix.ControlResponse{ID: r.ID, OK: false, Error: rerr.Error(), Result: rres}
		}
		return raftfix.ControlResponse{ID: r.ID, OK: true, Result: rres}

	case "storage_metrics":
		return raftfix.ControlResponse{ID: r.ID, OK: true, Result: cr.Store().GetStorageMetrics()}

	case "compact_counters":
		if cr.Compaction() == nil {
			return raftfix.ControlResponse{ID: r.ID, OK: false, Error: "compaction requires -rsm mode"}
		}
		return raftfix.ControlResponse{ID: r.ID, OK: true, Result: cr.Compaction().Counters()}

	case "diag_events":
		return raftfix.ControlResponse{ID: r.ID, OK: true, Result: rec.snapshot()}

	case "arm_rsm_pause":
		if !rsmMode {
			return raftfix.ControlResponse{ID: r.ID, OK: false, Error: "arm_rsm_pause requires -rsm mode"}
		}
		pauseState.arm(r.Point, r.Index)
		return raftfix.ControlResponse{ID: r.ID, OK: true}

	case "release_rsm_pause":
		pauseState.releaseAll()
		return raftfix.ControlResponse{ID: r.ID, OK: true}

	case "pause_consumer":
		if rsmMode {
			return raftfix.ControlResponse{ID: r.ID, OK: false, Error: "use arm_rsm_pause in -rsm mode"}
		}
		pauseMu.Lock()
		if *releaseFn != nil {
			(*releaseFn)()
		}
		_, rel := tc.Pause()
		*releaseFn = rel
		pauseMu.Unlock()
		return raftfix.ControlResponse{ID: r.ID, OK: true}

	case "resume_consumer":
		if rsmMode {
			pauseState.releaseAll()
			return raftfix.ControlResponse{ID: r.ID, OK: true}
		}
		pauseMu.Lock()
		if *releaseFn != nil {
			(*releaseFn)()
			*releaseFn = nil
		}
		pauseMu.Unlock()
		return raftfix.ControlResponse{ID: r.ID, OK: true}

	case "fail_consumer":
		if tc == nil {
			return raftfix.ControlResponse{ID: r.ID, OK: false, Error: "fail_consumer requires transcript mode"}
		}
		tc.FailAt(r.Index, errors.New("injected fixture consumer error"))
		return raftfix.ControlResponse{ID: r.ID, OK: true}

	case "arm_crash":
		cfs.Arm(r.Point)
		return raftfix.ControlResponse{ID: r.ID, OK: true}

	default:
		return raftfix.ControlResponse{ID: r.ID, OK: false, Error: "unknown control op: " + r.Op}
	}
}
