// Command verityraftfixd is an isolated, test-only Phase 06 consensus supervisor
// binary wrapping server.ConsensusRuntime over a hooked OS filesystem and stdin JSON control.
// It is NEVER imported by production verityd.
package main

import (
	"bufio"
	"context"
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
	"veritydb/internal/server"
	"veritydb/internal/testkit/raftfix"
	"veritydb/pkg/protocol"
)

func main() {
	cfgPath := flag.String("config", "", "cluster config JSON path")
	nodeID := flag.String("node", "", "local node_id")
	dataDir := flag.String("data-dir", "", "consensus directory")
	maxBatch := flag.Int("max-batch", 0, "optional MaxEntriesPerBatch override")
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

	cfs := raftfix.NewCrashFS()
	tc := raft.NewTranscriptConsumer()
	cr, err := server.NewConsensusRuntime(cfg, *nodeID, server.ConsensusOptions{
		DataDir:            dir,
		FS:                 cfs,
		Consumer:           tc,
		ConsumerMode:       "fixture-transcript",
		MaxEntriesPerBatch: *maxBatch,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "NewConsensusRuntime: %v\n", err)
		os.Exit(1)
	}
	if err := cr.Start(); err != nil {
		_ = cr.Close()
		fmt.Fprintf(os.Stderr, "Start: %v\n", err)
		os.Exit(1)
	}

	var outMu sync.Mutex
	enc := json.NewEncoder(os.Stdout)
	writeMsg := func(msg any) {
		outMu.Lock()
		_ = enc.Encode(msg)
		outMu.Unlock()
	}

	snap := cr.StatusSnapshot()
	writeMsg(map[string]any{
		"type":        "ready",
		"ok":          true,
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
			writeMsg(raftfix.ControlResponse{ID: req.ID, OK: true})
			triggerShutdown()
			break
		}

		wg.Add(1)
		go func(r raftfix.ControlRequest) {
			defer wg.Done()
			resp := handleControlReq(r, cfg, cr, tc, cfs, &pauseMu, &releaseFn)
			writeMsg(resp)
		}(req)
	}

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
}

func handleControlReq(
	r raftfix.ControlRequest,
	cfg config.ClusterConfig,
	cr *server.ConsensusRuntime,
	tc *raft.TranscriptConsumer,
	cfs *raftfix.CrashFS,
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
		if r.Wait && res.Outcome != raft.ProposalCommitted {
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

	case "pause_consumer":
		pauseMu.Lock()
		if *releaseFn != nil {
			(*releaseFn)()
		}
		_, rel := tc.Pause()
		*releaseFn = rel
		pauseMu.Unlock()
		return raftfix.ControlResponse{ID: r.ID, OK: true}

	case "resume_consumer":
		pauseMu.Lock()
		if *releaseFn != nil {
			(*releaseFn)()
			*releaseFn = nil
		}
		pauseMu.Unlock()
		return raftfix.ControlResponse{ID: r.ID, OK: true}

	case "fail_consumer":
		tc.FailAt(r.Index, errors.New("injected fixture consumer error"))
		return raftfix.ControlResponse{ID: r.ID, OK: true}

	case "arm_crash":
		cfs.Arm(r.Point)
		return raftfix.ControlResponse{ID: r.ID, OK: true}

	default:
		return raftfix.ControlResponse{ID: r.ID, OK: false, Error: "unknown control op: " + r.Op}
	}
}
