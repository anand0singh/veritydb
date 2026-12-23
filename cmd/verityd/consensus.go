package main

import (
	"bufio"
	"context"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raftstore"
	"veritydb/internal/server"
	"veritydb/pkg/protocol"
)

func runConsensus(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "usage: verityd consensus <init|verify|run> --config <path> --node <id> [--data-dir <path>] [--json]")
		return 2
	}
	switch args[0] {
	case "init":
		return runConsensusInit(args[1:], stdout, stderr)
	case "verify":
		return runConsensusVerify(args[1:], stdout, stderr)
	case "run":
		return runConsensusRun(args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "unknown consensus subcommand %q (want init|verify|run)\n", args[0])
		return 2
	}
}

func resolveConsensusFlags(sub string, args []string, stdout, stderr io.Writer, allowStdinEOF bool) (config.ClusterConfig, string, string, bool, bool, int) {
	fs := flag.NewFlagSet("consensus "+sub, flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath := fs.String("config", "", "path to cluster JSON configuration")
	nodeID := fs.String("node", "", "local static node_id")
	dataDir := fs.String("data-dir", "", "consensus data directory (defaults to configured member data_dir)")
	jsonOut := fs.Bool("json", false, "output JSON")
	var stopOnStdinEOF *bool
	if allowStdinEOF {
		stopOnStdinEOF = fs.Bool("stop-on-stdin-eof", false, "gracefully shut down when stdin reaches EOF")
	}
	if err := fs.Parse(args); err != nil {
		return config.ClusterConfig{}, "", "", false, false, 2
	}
	if *configPath == "" || *nodeID == "" {
		code := writeError(stderr, *jsonOut, 2, model.NewError(
			model.ErrInvalidConfig, model.CategoryConfig, "flags",
			"--config and --node are required"))
		return config.ClusterConfig{}, "", "", false, false, code
	}
	cfg, err := config.LoadFile(*configPath)
	if err != nil {
		return config.ClusterConfig{}, "", "", false, false, writeError(stderr, *jsonOut, 1, err)
	}
	m, ok := cfg.MemberByNodeID(*nodeID)
	if !ok {
		code := writeError(stderr, *jsonOut, 1, model.FormatCodedError(
			model.ErrInvalidConfig, model.CategoryConfig, "node",
			"unknown local node_id %q in static cluster membership", *nodeID))
		return config.ClusterConfig{}, "", "", false, false, code
	}
	dir := *dataDir
	if dir == "" {
		dir = m.DataDir
	}
	stdinEOF := false
	if stopOnStdinEOF != nil {
		stdinEOF = *stopOnStdinEOF
	}
	return cfg, *nodeID, dir, *jsonOut, stdinEOF, 0
}

func runConsensusInit(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("consensus init", flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath := fs.String("config", "", "path to cluster JSON configuration")
	nodeIDFlag := fs.String("node", "", "local static node_id")
	dataDir := fs.String("data-dir", "", "consensus data directory (defaults to configured member data_dir)")
	semanticsEpoch := fs.Uint("semantics-epoch", uint(raftstore.AppSemanticsEpoch8), "application semantics epoch (8 for Phase 08, 0 for legacy consensus-only fixture)")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *configPath == "" || *nodeIDFlag == "" {
		return writeError(stderr, *jsonOut, 2, model.NewError(
			model.ErrInvalidConfig, model.CategoryConfig, "flags",
			"--config and --node are required"))
	}
	if *semanticsEpoch != 0 && *semanticsEpoch != uint(raftstore.AppSemanticsEpoch8) {
		return writeError(stderr, *jsonOut, 2, model.FormatCodedError(
			model.ErrUnsupportedVersion, model.CategoryCompatibility, "semantics_epoch",
			"unsupported --semantics-epoch %d (supported: 8, or 0 for legacy consensus-only fixture)", *semanticsEpoch))
	}
	cfg, err := config.LoadFile(*configPath)
	if err != nil {
		return writeError(stderr, *jsonOut, 1, err)
	}
	m, ok := cfg.MemberByNodeID(*nodeIDFlag)
	if !ok {
		return writeError(stderr, *jsonOut, 1, model.FormatCodedError(
			model.ErrInvalidConfig, model.CategoryConfig, "node",
			"unknown local node_id %q in static cluster membership", *nodeIDFlag))
	}
	dir := *dataDir
	if dir == "" {
		dir = m.DataDir
	}
	nodeID := *nodeIDFlag
	st, err := raftstore.Init(dir, cfg, nodeID, raftstore.Options{})
	if err != nil {
		return writeError(stderr, *jsonOut, 1, err)
	}
	if *semanticsEpoch == uint(raftstore.AppSemanticsEpoch8) {
		if err := st.WriteAppSemanticsMarker(raftstore.AppSemanticsEpoch8); err != nil {
			_ = st.Close()
			return writeError(stderr, *jsonOut, 1, err)
		}
	}
	idDig := st.IdentityDigest()
	vDig := st.VoterSetDigest()
	gen := st.Generation()
	hs := st.HardState()
	if cerr := st.Close(); cerr != nil {
		return writeError(stderr, *jsonOut, 1, cerr)
	}

	if *jsonOut {
		_ = json.NewEncoder(stdout).Encode(map[string]any{
			"status":              "initialized",
			"protocol_version":    protocol.PhaseIdentifier,
			"cluster_id":          cfg.ClusterID.String(),
			"node_id":             nodeID,
			"data_dir":            dir,
			"semantics_epoch":     *semanticsEpoch,
			"selected_generation": protocol.Uint64String(gen),
			"current_term":        protocol.Uint64String(hs.CurrentTerm),
			"identity_digest":     hex.EncodeToString(idDig[:]),
			"voter_set_digest":    hex.EncodeToString(vDig[:]),
		})
		return 0
	}
	fmt.Fprintf(stdout, "initialized consensus directory %s for node %s (cluster=%s epoch=%d gen=%d id_digest=%s)\n",
		dir, nodeID, cfg.ClusterID.String(), *semanticsEpoch, gen, hex.EncodeToString(idDig[:8]))
	return 0
}

func runConsensusVerify(args []string, stdout, stderr io.Writer) int {
	cfg, nodeID, dir, jsonOut, _, exitCode := resolveConsensusFlags("verify", args, stdout, stderr, false)
	if exitCode != 0 {
		return exitCode
	}
	rep, err := raftstore.Verify(dir, cfg, nodeID, raftstore.Options{})
	if err != nil {
		if jsonOut {
			_ = json.NewEncoder(stdout).Encode(rep)
		}
		return writeError(stderr, jsonOut, 1, err)
	}
	if jsonOut {
		_ = json.NewEncoder(stdout).Encode(rep)
		return 0
	}
	fmt.Fprintf(stdout, "verified consensus directory %s for node %s: valid=%v gen=%d term=%d last=%d/%d scan=%s\n",
		dir, nodeID, rep.Valid, rep.SelectedGeneration, rep.CurrentTerm, rep.LastLogIndex, rep.LastLogTerm, rep.ScanStatus)
	return 0
}

func runConsensusRun(args []string, stdout, stderr io.Writer) int {
	cfg, nodeID, dir, jsonOut, stopOnStdinEOF, exitCode := resolveConsensusFlags("run", args, stdout, stderr, true)
	if exitCode != 0 {
		return exitCode
	}
	rt, err := server.NewConsensusRuntime(cfg, nodeID, server.ConsensusOptions{DataDir: dir})
	if err != nil {
		return writeError(stderr, jsonOut, 1, err)
	}
	if err := rt.Start(); err != nil {
		_ = rt.Close()
		return writeError(stderr, jsonOut, 1, err)
	}

	snap := rt.StatusSnapshot()
	selGen := protocol.Uint64String(rt.RecoveryReport().SelectedGeneration)
	if snap.Consensus != nil {
		selGen = snap.Consensus.SelectedGeneration
	}
	if jsonOut {
		_ = json.NewEncoder(stdout).Encode(map[string]any{
			"status":                "ready",
			"mode":                  snap.Mode,
			"protocol_version":      snap.ProtocolVersion,
			"cluster_id":            snap.ClusterID,
			"node_id":               snap.NodeID,
			"data_dir":              dir,
			"peer_addr":             rt.PeerAddr(),
			"client_addr":           rt.ClientAddr(),
			"instance_token_prefix": snap.InstanceTokenPrefix,
			"config_fingerprint":    snap.ConfigFingerprint,
			"selected_generation":   selGen,
		})
	} else {
		fmt.Fprintf(stdout, "verityd consensus-only ready: node=%s cluster=%s dir=%s peer=%s client=%s gen=%d\n",
			snap.NodeID, snap.ClusterID, dir, rt.PeerAddr(), rt.ClientAddr(), uint64(selGen))
	}

	return awaitRuntimeLifecycle(rt, stopOnStdinEOF, stderr, jsonOut)
}

func awaitRuntimeLifecycle(rt *server.ConsensusRuntime, stopOnStdinEOF bool, stderr io.Writer, jsonOut bool) int {
	sigCtx, cancelSig := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancelSig()

	stdinEOF := make(chan struct{})
	if stopOnStdinEOF {
		go func() {
			r := bufio.NewReader(os.Stdin)
			for {
				if _, err := r.ReadByte(); err != nil {
					close(stdinEOF)
					return
				}
			}
		}()
	}

	fatalTicker := time.NewTicker(100 * time.Millisecond)
	defer fatalTicker.Stop()

	var fatalErr error
	for fatalErr == nil {
		select {
		case <-sigCtx.Done():
			goto shutdown
		case <-stdinEOF:
			goto shutdown
		case <-fatalTicker.C:
			if ferr := rt.FatalErr(); ferr != nil {
				fatalErr = ferr
			}
		}
	}

shutdown:
	sdCtx, sdCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer sdCancel()
	if err := rt.Shutdown(sdCtx); err != nil {
		return writeError(stderr, jsonOut, 1, err)
	}
	if fatalErr != nil {
		return writeError(stderr, jsonOut, 1, fatalErr)
	}
	return 0
}
