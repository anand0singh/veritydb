// Command verityfixd is a strictly test-only fixture executable for VerityDB Phase 05.
// It exercises real server.TransportRuntime and httppeer.Client/Server sockets with
// synthetic consensus replies, deterministic pause gates, and a stdin control channel.
// It MUST NOT be built as or imported by the production verityd daemon.
package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/server"
	"veritydb/internal/testkit/transportfix"
	"veritydb/internal/transport"
	"veritydb/internal/transport/httppeer"
	"veritydb/internal/transport/wire"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr))
}

func run(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "usage: verityfixd <serve|probe> ...")
		return 2
	}
	switch args[0] {
	case "serve":
		return runServe(args[1:], stdin, stdout, stderr)
	case "probe":
		return runOneShotProbe(args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "unknown verityfixd subcommand %q\n", args[0])
		return 2
	}
}

type controlCmd struct {
	Op           string `json:"op"`
	Target       string `json:"target,omitempty"`
	ChallengeB64 string `json:"challenge_b64,omitempty"`
	TimeoutMS    int64  `json:"timeout_ms,omitempty"`
	Generation   uint64 `json:"generation,omitempty"`

	// RequestVote params / reply config
	Term        uint64 `json:"term,omitempty"`
	LastIndex   uint64 `json:"last_index,omitempty"`
	LastTerm    uint64 `json:"last_term,omitempty"`
	VoteGranted bool   `json:"vote_granted,omitempty"`

	// AppendEntries params / reply config
	PrevIndex     uint64 `json:"prev_index,omitempty"`
	PrevTerm      uint64 `json:"prev_term,omitempty"`
	LeaderCommit  uint64 `json:"leader_commit,omitempty"`
	NoopCount     int    `json:"noop_count,omitempty"`
	Success       bool   `json:"success,omitempty"`
	MatchIndex    uint64 `json:"match_index,omitempty"`
	ConflictKind  uint8  `json:"conflict_kind,omitempty"`
	ConflictIndex uint64 `json:"conflict_index,omitempty"`
	ConflictTerm  uint64 `json:"conflict_term,omitempty"`

	// InstallSnapshot params / reply config
	TransferHex string `json:"transfer_hex,omitempty"`
	TotalBytes  uint64 `json:"total_bytes,omitempty"`
	ChunkOffset uint64 `json:"chunk_offset,omitempty"`
	DataB64     string `json:"data_b64,omitempty"`
	Final       bool   `json:"final,omitempty"`
	Receipt     uint8  `json:"receipt,omitempty"`

	// Status override & Gate control
	Method     string `json:"method,omitempty"`
	StatusCode uint16 `json:"status_code,omitempty"`
	Match      string `json:"match,omitempty"`
	Action     string `json:"action,omitempty"`
}

func runServe(args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath := fs.String("config", "", "path to cluster JSON config")
	nodeID := fs.String("node", "", "local node_id")
	mode := fs.String("mode", "fixture", "handler mode: fixture or normal")
	controlStdin := fs.Bool("control-stdin", false, "read JSON control lines from stdin")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *configPath == "" || *nodeID == "" {
		fmt.Fprintln(stderr, "usage: verityfixd serve --config PATH --node ID [--mode fixture|normal] [--control-stdin]")
		return 2
	}

	cfg, err := config.LoadFile(*configPath)
	if err != nil {
		fmt.Fprintln(stderr, err.Error())
		return 2
	}

	var handler transport.PeerHandler = httppeer.NormalPeerHandler{}
	var scripted *transportfix.ScriptedHandler
	if *mode == "fixture" {
		scripted = transportfix.NewScriptedHandler()
		handler = scripted
	} else if *mode != "normal" {
		fmt.Fprintf(stderr, "invalid mode %q (want fixture or normal)\n", *mode)
		return 2
	}

	logger := slog.New(slog.NewJSONHandler(stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	rt, err := server.NewTransportRuntime(cfg, *nodeID, server.RuntimeOptions{
		PeerHandler: handler,
		Logger:      logger,
	})
	if err != nil {
		fmt.Fprintln(stderr, err.Error())
		return 2
	}
	if err := rt.Start(); err != nil {
		fmt.Fprintln(stderr, err.Error())
		return 1
	}

	var outMu sync.Mutex
	emitJSON := func(v any) {
		outMu.Lock()
		defer outMu.Unlock()
		_ = json.NewEncoder(stdout).Encode(v)
	}

	st := rt.StatusSnapshot()
	emitJSON(map[string]any{
		"fixture":         true,
		"mode":            *mode,
		"status":          "transport_ready",
		"cluster_id":      st.ClusterID,
		"node_id":         st.NodeID,
		"token_prefix":    st.InstanceTokenPrefix,
		"token_digest":    st.InstanceTokenDigest,
		"peer_addr":       rt.PeerAddr(),
		"client_addr":     rt.ClientAddr(),
		"transport_ready": st.TransportReady,
	})

	sigCtx, cancelSig := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancelSig()

	ctrlDone := make(chan struct{})
	if *controlStdin {
		go func() {
			defer close(ctrlDone)
			scanner := bufio.NewScanner(stdin)
			scanner.Buffer(make([]byte, 64*1024), 8*1024*1024)
			var activeGate *transportfix.GateHandle

			for scanner.Scan() {
				line := scanner.Bytes()
				if len(line) == 0 {
					continue
				}
				var cmd controlCmd
				if err := json.Unmarshal(line, &cmd); err != nil {
					emitJSON(map[string]any{"fixture": true, "ok": false, "err": "bad control JSON: " + err.Error()})
					continue
				}
				if cmd.Op == "shutdown" {
					emitJSON(map[string]any{"fixture": true, "ok": true, "status": "shutting_down"})
					return
				}
				resp := handleControlCmd(rt, scripted, &activeGate, cmd)
				emitJSON(resp)
			}
		}()
	}

	fatalStop := make(chan struct{})
	fatalErrCh := make(chan error, 1)
	go func() {
		t := time.NewTicker(25 * time.Millisecond)
		defer t.Stop()
		for {
			select {
			case <-fatalStop:
				return
			case <-t.C:
				if ferr := rt.FatalErr(); ferr != nil {
					select {
					case fatalErrCh <- ferr:
					default:
					}
					return
				}
			}
		}
	}()

	var runErr error
	if *controlStdin {
		select {
		case <-ctrlDone:
		case <-sigCtx.Done():
		case runErr = <-fatalErrCh:
		}
	} else {
		select {
		case <-sigCtx.Done():
		case runErr = <-fatalErrCh:
		}
	}
	close(fatalStop)

	closeErr := rt.Close()
	if runErr != nil {
		fmt.Fprintln(stderr, runErr.Error())
		return 1
	}
	if closeErr != nil {
		fmt.Fprintln(stderr, closeErr.Error())
		return 1
	}
	return 0
}

func handleControlCmd(rt *server.TransportRuntime, scripted *transportfix.ScriptedHandler, activeGate **transportfix.GateHandle, cmd controlCmd) map[string]any {
	ctx := context.Background()
	var cancel context.CancelFunc
	if cmd.TimeoutMS > 0 {
		ctx, cancel = context.WithTimeout(ctx, time.Duration(cmd.TimeoutMS)*time.Millisecond)
	} else {
		ctx, cancel = context.WithTimeout(ctx, 2*time.Second)
	}
	defer cancel()

	formatCallErr := func(res transport.CallResult, err error) map[string]any {
		if err != nil {
			out := map[string]any{
				"fixture": true,
				"ok":      false,
				"error":   err.Error(),
			}
			var te *transport.TransportError
			if errors.As(err, &te) && te != nil {
				out["err_code"] = string(te.Code)
				out["delivery_uncertain"] = te.DeliveryUncertain
				out["remote_status"] = te.RemoteStatus.String()
				out["attempt_seq"] = te.Attempt.AttemptSeq
				out["token_digest"] = transportfix.ComputeTokenDigest8(te.Attempt.InstanceToken)
			}
			return out
		}
		out := map[string]any{
			"fixture":      true,
			"ok":           true,
			"attempt_seq":  res.Attempt.AttemptSeq,
			"token_digest": transportfix.ComputeTokenDigest8(res.Attempt.InstanceToken),
			"elapsed_ms":   res.Elapsed.Milliseconds(),
		}
		if res.Payload.ProbeResp != nil {
			out["challenge_b64"] = base64.StdEncoding.EncodeToString(res.Payload.ProbeResp.Challenge)
		}
		if res.Payload.VoteResp != nil {
			out["term"] = res.Payload.VoteResp.Term
			out["vote_granted"] = res.Payload.VoteResp.VoteGranted
		}
		if res.Payload.AppendResp != nil {
			out["term"] = res.Payload.AppendResp.Term
			out["success"] = res.Payload.AppendResp.Success
			out["match_index"] = res.Payload.AppendResp.MatchIndex
			out["conflict_kind"] = res.Payload.AppendResp.ConflictKind
			out["conflict_index"] = res.Payload.AppendResp.ConflictIndex
			out["conflict_term"] = res.Payload.AppendResp.ConflictTerm
		}
		if res.Payload.SnapshotResp != nil {
			out["term"] = res.Payload.SnapshotResp.Term
			out["next_expected_offset"] = res.Payload.SnapshotResp.NextExpectedOffset
			out["receipt"] = res.Payload.SnapshotResp.Receipt
		}
		return out
	}

	switch cmd.Op {
	case "probe":
		ch, err := base64.StdEncoding.DecodeString(cmd.ChallengeB64)
		if err != nil {
			return map[string]any{"fixture": true, "ok": false, "error": err.Error()}
		}
		res, cErr := rt.PeerClient().Call(ctx, cmd.Target, transport.CallerContext{Generation: cmd.Generation, Purpose: "fixd-probe"},
			wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: ch}})
		return formatCallErr(res, cErr)

	case "vote":
		res, cErr := rt.PeerClient().Call(ctx, cmd.Target, transport.CallerContext{Generation: cmd.Generation, Purpose: "fixd-vote"},
			wire.MethodRequestVote, wire.Payload{VoteReq: &wire.RequestVoteRequest{
				CandidateTerm: cmd.Term, LastLogIndex: cmd.LastIndex, LastLogTerm: cmd.LastTerm,
			}})
		return formatCallErr(res, cErr)

	case "append":
		var entries []wire.LogEntry
		for i := 0; i < cmd.NoopCount; i++ {
			entries = append(entries, wire.LogEntry{
				Index: cmd.PrevIndex + uint64(i) + 1,
				Term:  cmd.Term,
				Kind:  wire.EntryKindNoop,
			})
		}
		res, cErr := rt.PeerClient().Call(ctx, cmd.Target, transport.CallerContext{Generation: cmd.Generation, Purpose: "fixd-append"},
			wire.MethodAppendEntries, wire.Payload{AppendReq: &wire.AppendEntriesRequest{
				LeaderTerm: cmd.Term, PrevLogIndex: cmd.PrevIndex, PrevLogTerm: cmd.PrevTerm,
				LeaderCommit: cmd.LeaderCommit, Entries: entries,
			}})
		return formatCallErr(res, cErr)

	case "snapshot":
		data, err := base64.StdEncoding.DecodeString(cmd.DataB64)
		if err != nil {
			return map[string]any{"fixture": true, "ok": false, "error": err.Error()}
		}
		var tid [16]byte
		if cmd.TransferHex != "" {
			b, hErr := hex.DecodeString(cmd.TransferHex)
			if hErr != nil || len(b) != 16 {
				return map[string]any{"fixture": true, "ok": false, "error": "invalid transfer_hex"}
			}
			copy(tid[:], b)
		} else {
			tid[0] = 1
		}
		total := cmd.TotalBytes
		if total == 0 {
			total = uint64(len(data))
		}
		res, cErr := rt.PeerClient().Call(ctx, cmd.Target, transport.CallerContext{Generation: cmd.Generation, Purpose: "fixd-snapshot"},
			wire.MethodInstallSnapshot, wire.Payload{SnapshotReq: &wire.InstallSnapshotRequest{
				LeaderTerm:        cmd.Term,
				LastIncludedIndex: cmd.LastIndex,
				LastIncludedTerm:  cmd.LastTerm,
				TransferID:        tid,
				TotalBytes:        total,
				ChunkOffset:       cmd.ChunkOffset,
				ImageSHA256:       sha256.Sum256(data),
				ChunkSHA256:       sha256.Sum256(data),
				Final:             cmd.Final,
				ChunkData:         data,
			}})
		return formatCallErr(res, cErr)

	case "set_vote_reply":
		if scripted == nil {
			return map[string]any{"fixture": true, "ok": false, "error": "not in fixture mode"}
		}
		scripted.SetVoteReply(wire.RequestVoteResponse{Term: cmd.Term, VoteGranted: cmd.VoteGranted})
		return map[string]any{"fixture": true, "ok": true}

	case "set_append_reply":
		if scripted == nil {
			return map[string]any{"fixture": true, "ok": false, "error": "not in fixture mode"}
		}
		scripted.SetAppendReply(wire.AppendEntriesResponse{
			Term: cmd.Term, Success: cmd.Success,
			ConflictKind: wire.ConflictKind(cmd.ConflictKind), MatchIndex: cmd.MatchIndex,
			ConflictIndex: cmd.ConflictIndex, ConflictTerm: cmd.ConflictTerm,
		})
		return map[string]any{"fixture": true, "ok": true}

	case "set_snapshot_reply":
		if scripted == nil {
			return map[string]any{"fixture": true, "ok": false, "error": "not in fixture mode"}
		}
		scripted.SetSnapshotReply(wire.InstallSnapshotResponse{
			Term: cmd.Term, NextExpectedOffset: cmd.ChunkOffset, Receipt: wire.SnapshotReceiptKind(cmd.Receipt),
		})
		return map[string]any{"fixture": true, "ok": true}

	case "set_status":
		if scripted == nil {
			return map[string]any{"fixture": true, "ok": false, "error": "not in fixture mode"}
		}
		var m wire.Method
		switch cmd.Method {
		case "Probe":
			m = wire.MethodProbe
		case "RequestVote":
			m = wire.MethodRequestVote
		case "AppendEntries":
			m = wire.MethodAppendEntries
		case "InstallSnapshot":
			m = wire.MethodInstallSnapshot
		default:
			return map[string]any{"fixture": true, "ok": false, "error": "unknown method"}
		}
		scripted.SetMethodStatus(m, wire.StatusCode(cmd.StatusCode))
		return map[string]any{"fixture": true, "ok": true}

	case "arm_gate":
		if scripted == nil {
			return map[string]any{"fixture": true, "ok": false, "error": "not in fixture mode"}
		}
		act := transportfix.GateWaitUntilReleased
		if cmd.Action == string(transportfix.GateWaitPastDeadline) {
			act = transportfix.GateWaitPastDeadline
		}
		*activeGate = scripted.ArmGate(cmd.Match, act)
		return map[string]any{"fixture": true, "ok": true}

	case "wait_gate_entered":
		if *activeGate == nil {
			return map[string]any{"fixture": true, "ok": false, "error": "no armed gate"}
		}
		select {
		case rec := <-(*activeGate).Entered:
			return map[string]any{"fixture": true, "ok": true, "invocation": rec}
		case <-ctx.Done():
			return map[string]any{"fixture": true, "ok": false, "error": "timed out waiting for gate entry"}
		}

	case "release_gate":
		if *activeGate != nil {
			(*activeGate).Release()
			*activeGate = nil
		}
		return map[string]any{"fixture": true, "ok": true}

	case "invocations":
		if scripted == nil {
			return map[string]any{"fixture": true, "ok": false, "error": "not in fixture mode"}
		}
		return map[string]any{"fixture": true, "ok": true, "invocations": scripted.Invocations()}

	case "status":
		return map[string]any{"fixture": true, "ok": true, "status": rt.StatusSnapshot()}

	default:
		return map[string]any{"fixture": true, "ok": false, "error": "unknown control op " + cmd.Op}
	}
}

func runOneShotProbe(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("probe", flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath := fs.String("config", "", "path to cluster JSON config")
	nodeID := fs.String("node", "", "local node_id")
	target := fs.String("target", "", "target peer node_id")
	challenge := fs.String("challenge", "ping", "probe challenge string")
	timeoutMS := fs.Int64("timeout-ms", 500, "caller timeout ms")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *configPath == "" || *nodeID == "" || *target == "" {
		fmt.Fprintln(stderr, "usage: verityfixd probe --config PATH --node ID --target PEER [--challenge STR]")
		return 2
	}
	cfg, err := config.LoadFile(*configPath)
	if err != nil {
		fmt.Fprintln(stderr, err.Error())
		return 2
	}
	id, err := transport.NewClusterIdentity(cfg, *nodeID)
	if err != nil {
		fmt.Fprintln(stderr, err.Error())
		return 2
	}
	alloc, err := transport.NewAttemptAllocator()
	if err != nil {
		fmt.Fprintln(stderr, err.Error())
		return 1
	}
	cl, err := httppeer.NewClient(id, alloc, httppeer.ClientOptions{})
	if err != nil {
		fmt.Fprintln(stderr, err.Error())
		return 1
	}
	defer cl.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(*timeoutMS)*time.Millisecond)
	defer cancel()
	res, cErr := cl.Call(ctx, *target, transport.CallerContext{Purpose: "one-shot-probe"}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte(*challenge)}})
	if cErr != nil {
		out := map[string]any{"fixture": true, "ok": false, "error": cErr.Error()}
		if code, ok := transport.ErrorCodeOf(cErr); ok {
			out["err_code"] = string(code)
		}
		var te *transport.TransportError
		if errors.As(cErr, &te) && te != nil {
			out["delivery_uncertain"] = te.DeliveryUncertain
		}
		_ = json.NewEncoder(stdout).Encode(out)
		return 1
	}
	_ = json.NewEncoder(stdout).Encode(map[string]any{
		"fixture":       true,
		"ok":            true,
		"source":        *nodeID,
		"target":        *target,
		"attempt_seq":   res.Attempt.AttemptSeq,
		"token_digest":  transportfix.ComputeTokenDigest8(res.Attempt.InstanceToken),
		"challenge_str": string(res.Payload.ProbeResp.Challenge),
	})
	_ = model.ErrInvalidCommand
	return 0
}
