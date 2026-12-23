package main

import (
	"encoding/json"
	"fmt"
	"io"

	"veritydb/internal/server"
	"veritydb/pkg/protocol"
)

func runServe(args []string, stdout, stderr io.Writer) int {
	cfg, nodeID, dir, jsonOut, stopOnStdinEOF, exitCode := resolveConsensusFlags("serve", args, stdout, stderr, true)
	if exitCode != 0 {
		return exitCode
	}

	// Production verityd serve enables the real replicated transactional state machine
	// cleanly with zero fault-injection or test pause hooks attached.
	rt, err := server.NewConsensusRuntime(cfg, nodeID, server.ConsensusOptions{
		DataDir:            dir,
		EnableStateMachine: true,
	})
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
		fmt.Fprintf(stdout, "verityd replicated-rsm ready: node=%s cluster=%s dir=%s peer=%s client=%s gen=%d\n",
			snap.NodeID, snap.ClusterID, dir, rt.PeerAddr(), rt.ClientAddr(), uint64(selGen))
	}

	return awaitRuntimeLifecycle(rt, stopOnStdinEOF, stderr, jsonOut)
}
