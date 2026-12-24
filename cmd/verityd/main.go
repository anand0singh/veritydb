// Command verityd is the VerityDB node daemon entry point.
// Supports Phase 07-12 replicated state machine serving (`verityd serve` over an initialized Raft directory),
// passive health probing (`verityd health` for shell-free container healthchecks),
// Phase 06 consensus-only inspection/execution (`verityd consensus init|verify|run`),
// Phase 05 transport-only execution (`verityd transport`), and version/capabilities/config checks.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/pkg/protocol"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printUsage(stderr)
		return 2
	}
	switch args[0] {
	case "-h", "--help", "help":
		printUsage(stdout)
		return 0
	case "version":
		return runVersion(args[1:], stdout, stderr)
	case "capabilities":
		return runCapabilities(args[1:], stdout, stderr)
	case "config":
		return runConfig(args[1:], stdout, stderr)
	case "transport":
		return runTransport(args[1:], stdout, stderr)
	case "consensus":
		return runConsensus(args[1:], stdout, stderr)
	case "serve":
		return runServe(args[1:], stdout, stderr)
	case "health":
		return runHealth(args[1:], stdout, stderr)
	case "start", "status":
		return writeError(stderr, hasJSONFlag(args[1:]), 1, model.FormatCodedError(
			model.ErrNotImplemented, model.CategoryUnsupported, "command",
			"verityd %q is not a standalone daemon command (use `verityd serve` or `veritycluster up|status`)", args[0]))
	default:
		fmt.Fprintf(stderr, "unknown command %q\n", args[0])
		printUsage(stderr)
		return 2
	}
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, `verityd (VerityDB Replicated Transactional KV Node Daemon)

Supported commands:
  version [--json]                                       Show build and phase identifier
  capabilities [--json]                                  Disclose supported and unsupported capabilities
  config check --file <path> [--node <id>] [--json]      Validate static cluster configuration (nonmutating)
  health [--addr host:port|url] [--live] [--timeout-ms N] [--json]  Passive HTTP health probe (no read barrier)
  transport --config <path> --node <id> [--json]         Start bounded peer/client transport listeners (transport-only)
  consensus init --config <path> --node <id> [--json]    Explicitly initialize empty consensus directory under exclusive lock
  consensus verify --config <path> --node <id> [--json]  Read-only integrity check of initialized consensus directory
  consensus run --config <path> --node <id> [--json]     Start consensus-only Raft peer & status runtime
  serve --config <path> --node <id> [--json]             Start full replicated transactional Raft + MVCC state machine runtime`)
}

func hasJSONFlag(args []string) bool {
	for _, a := range args {
		if a == "--json" || a == "-json" {
			return true
		}
	}
	return false
}

func runVersion(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("version", flag.ContinueOnError)
	fs.SetOutput(stderr)
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintln(stderr, "unexpected positional arguments")
		return 2
	}
	if *jsonOut {
		_ = json.NewEncoder(stdout).Encode(map[string]string{
			"component": "verityd",
			"version":   protocol.BuildVersion,
			"phase":     protocol.PhaseIdentifier,
		})
		return 0
	}
	fmt.Fprintf(stdout, "verityd %s (%s)\n", protocol.BuildVersion, protocol.PhaseIdentifier)
	return 0
}

func runCapabilities(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("capabilities", flag.ContinueOnError)
	fs.SetOutput(stderr)
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintln(stderr, "unexpected positional arguments")
		return 2
	}
	caps := protocol.Capabilities{
		Component: "verityd",
		Phase:     protocol.PhaseIdentifier,
		Version:   protocol.BuildVersion,
		SupportedCommands: []string{
			"version",
			"capabilities",
			"config check",
			"health (passive)",
			"transport (transport-only)",
			"consensus init",
			"consensus verify",
			"consensus run (consensus-only)",
			"serve (replicated-rsm)",
		},
		UnsupportedCapabilities: []string{
			"expanded-observability-and-fault-controls (Phase 13)",
			"stress-campaign-and-release-freeze (Phase 14-15)",
		},
	}
	if *jsonOut {
		_ = json.NewEncoder(stdout).Encode(caps)
		return 0
	}
	fmt.Fprintf(stdout, "component: %s\nphase: %s\nversion: %s\nsupported: %v\nunsupported: %v\n",
		caps.Component, caps.Phase, caps.Version, caps.SupportedCommands, caps.UnsupportedCapabilities)
	return 0
}

func runConfig(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] != "check" {
		fmt.Fprintln(stderr, "usage: verityd config check --file <path> [--node <id>] [--json]")
		return 2
	}
	fs := flag.NewFlagSet("config check", flag.ContinueOnError)
	fs.SetOutput(stderr)
	filePath := fs.String("file", "", "path to cluster JSON configuration")
	nodeID := fs.String("node", "", "optional node_id to inspect")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *filePath == "" {
		fmt.Fprintln(stderr, "usage: verityd config check --file <path> [--node <id>] [--json]")
		return 2
	}

	cfg, err := config.LoadFile(*filePath)
	if err != nil {
		code, _ := model.ErrorCodeOf(err)
		exitCode := 2
		if code == model.ErrIO {
			exitCode = 1
		}
		return writeError(stderr, *jsonOut, exitCode, err)
	}

	if *nodeID != "" {
		m, ok := cfg.MemberByNodeID(*nodeID)
		if !ok {
			return writeError(stderr, *jsonOut, 2, model.FormatCodedError(
				model.ErrInvalidConfig, model.CategoryConfig, "node",
				"node_id %q is not present in static 3-voter membership", *nodeID))
		}
		if *jsonOut {
			_ = json.NewEncoder(stdout).Encode(map[string]any{
				"status":      "valid_static_config",
				"nonmutating": true,
				"cluster_id":  cfg.ClusterID.String(),
				"member": map[string]string{
					"node_id":     m.NodeID,
					"peer_addr":   m.PeerAddr,
					"client_addr": m.ClientAddr,
					"data_dir":    m.DataDir,
				},
			})
			return 0
		}
		fmt.Fprintf(stdout, "config valid (nonmutating static check): cluster=%s node=%s peer=%s client=%s data_dir=%s\n",
			cfg.ClusterID.String(), m.NodeID, m.PeerAddr, m.ClientAddr, m.DataDir)
		return 0
	}

	if *jsonOut {
		_ = json.NewEncoder(stdout).Encode(map[string]any{
			"status":         "valid_static_config",
			"nonmutating":    true,
			"schema_version": cfg.SchemaVersion,
			"cluster_id":     cfg.ClusterID.String(),
			"member_count":   len(cfg.Members),
		})
		return 0
	}
	fmt.Fprintf(stdout, "config valid (nonmutating static check): schema=%d cluster=%s voters=%d\n",
		cfg.SchemaVersion, cfg.ClusterID.String(), len(cfg.Members))
	return 0
}

func writeError(stderr io.Writer, jsonOut bool, exitCode int, err error) int {
	if jsonOut {
		_ = json.NewEncoder(stderr).Encode(protocol.ErrorEnvelopeFrom(err))
	} else {
		fmt.Fprintln(stderr, err.Error())
	}
	return exitCode
}
