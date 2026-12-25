package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"strings"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/obs"
	"veritydb/internal/server"
	"veritydb/pkg/protocol"
)

func runServe(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("serve", flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath := fs.String("config", "", "path to cluster JSON configuration")
	nodeIDFlag := fs.String("node", "", "local static node_id")
	dataDir := fs.String("data-dir", "", "consensus data directory (defaults to configured member data_dir)")
	stopOnStdinEOF := fs.Bool("stop-on-stdin-eof", false, "gracefully shut down when stdin reaches EOF")
	metricsAddr := fs.String("metrics-addr", "", "optional loopback/private operations listener for GET /metrics (disabled by default)")
	obsModeStr := fs.String("obs-mode", string(obs.ModeDisabled), "observer mode: disabled, sampled, or detailed")
	obsDir := fs.String("obs-dir", "", "optional dedicated non-symlink telemetry directory for NDJSON logs")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *configPath == "" || *nodeIDFlag == "" {
		return writeError(stderr, *jsonOut, 2, model.NewError(
			model.ErrInvalidConfig, model.CategoryConfig, "flags",
			"--config and --node are required"))
	}
	obsMode := obs.Mode(strings.TrimSpace(*obsModeStr))
	if !obsMode.Valid() {
		return writeError(stderr, *jsonOut, 2, model.FormatCodedError(
			model.ErrInvalidConfig, model.CategoryConfig, "obs_mode",
			"unsupported --obs-mode %q (want disabled, sampled, or detailed)", *obsModeStr))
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

	var observer *obs.Observer
	if obsMode != obs.ModeDisabled {
		observer, err = obs.New(obs.Options{
			Mode:      obsMode,
			ClusterID: cfg.ClusterID.String(),
			NodeID:    nodeID,
			Dir:       *obsDir,
		})
		if err != nil {
			return writeError(stderr, *jsonOut, 1, err)
		}
		defer func() { _ = observer.Close() }()
	}

	// Production verityd serve enables the real replicated transactional state machine
	// cleanly with ZERO fault-injection or test pause hooks attached.
	rt, err := server.NewConsensusRuntime(cfg, nodeID, server.ConsensusOptions{
		DataDir:            dir,
		EnableStateMachine: true,
		MetricsAddr:        strings.TrimSpace(*metricsAddr),
		Observer:           observer,
	})
	if err != nil {
		return writeError(stderr, *jsonOut, 1, err)
	}
	if err := rt.Start(); err != nil {
		_ = rt.Close()
		return writeError(stderr, *jsonOut, 1, err)
	}

	snap := rt.StatusSnapshot()
	selGen := protocol.Uint64String(rt.RecoveryReport().SelectedGeneration)
	if snap.Consensus != nil {
		selGen = snap.Consensus.SelectedGeneration
	}
	if jsonOut := *jsonOut; jsonOut {
		payload := map[string]any{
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
			"obs_mode":              string(obsMode),
		}
		if oa := rt.OpsAddr(); oa != "" {
			payload["metrics_addr"] = oa
		}
		_ = json.NewEncoder(stdout).Encode(payload)
	} else {
		fmt.Fprintf(stdout, "verityd replicated-rsm ready: node=%s cluster=%s dir=%s peer=%s client=%s gen=%d obs=%s\n",
			snap.NodeID, snap.ClusterID, dir, rt.PeerAddr(), rt.ClientAddr(), uint64(selGen), obsMode)
	}

	return awaitRuntimeLifecycle(rt, *stopOnStdinEOF, stderr, *jsonOut)
}
