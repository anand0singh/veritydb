// Command veritycluster is the VerityDB cluster launcher and lifecycle controller.
// Currently only version, capability disclosure, and nonmutating static cluster
// configuration checks are supported; lifecycle actions fail honestly until Phase 12.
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
	case "init", "up", "status", "leader", "stop-node", "start-node", "kill-node", "restart-node", "partition", "heal", "demo", "down":
		return writeError(stderr, hasJSONFlag(args[1:]), 1, model.FormatCodedError(
			model.ErrNotImplemented, model.CategoryUnsupported, "command",
			"veritycluster %q is not implemented in %s (cluster launcher is deferred to Phase 12)", args[0], protocol.PhaseIdentifier))
	default:
		fmt.Fprintf(stderr, "unknown command %q\n", args[0])
		printUsage(stderr)
		return 2
	}
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, `veritycluster (VerityDB Cluster Orchestrator — Static Config Check Only)

Supported commands:
  version [--json]                  Show build and phase identifier
  capabilities [--json]             Disclose supported and unsupported capabilities
  config check --file <path> [--json]  Validate static 3-node configuration (nonmutating)

Unsupported until Phase 12 (exits 1 with ERR_NOT_IMPLEMENTED):
  init, up, status, leader, stop-node, start-node, kill-node, restart-node, partition, heal, demo, down`)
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
			"component": "veritycluster",
			"version":   protocol.BuildVersion,
			"phase":     protocol.PhaseIdentifier,
		})
		return 0
	}
	fmt.Fprintf(stdout, "veritycluster %s (%s)\n", protocol.BuildVersion, protocol.PhaseIdentifier)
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
		Component: "veritycluster",
		Phase:     protocol.PhaseIdentifier,
		Version:   protocol.BuildVersion,
		SupportedCommands: []string{
			"version",
			"capabilities",
			"config check",
		},
		UnsupportedCapabilities: []string{
			"process-launching (Phase 12)",
			"quorum-readiness-probe (Phase 12)",
			"fault-injection-control (Phase 13)",
			"recovery-demo-campaign (Phase 14-15)",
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
		fmt.Fprintln(stderr, "usage: veritycluster config check --file <path> [--json]")
		return 2
	}
	fs := flag.NewFlagSet("config check", flag.ContinueOnError)
	fs.SetOutput(stderr)
	filePath := fs.String("file", "", "path to cluster JSON configuration")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *filePath == "" {
		fmt.Fprintln(stderr, "usage: veritycluster config check --file <path> [--json]")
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

	members := make([]map[string]string, 0, len(cfg.Members))
	for _, m := range cfg.Members {
		members = append(members, map[string]string{
			"node_id":     m.NodeID,
			"peer_addr":   m.PeerAddr,
			"client_addr": m.ClientAddr,
			"data_dir":    m.DataDir,
		})
	}
	if *jsonOut {
		_ = json.NewEncoder(stdout).Encode(map[string]any{
			"status":         "valid_static_config",
			"nonmutating":    true,
			"schema_version": cfg.SchemaVersion,
			"cluster_id":     cfg.ClusterID.String(),
			"members":        members,
		})
		return 0
	}
	fmt.Fprintf(stdout, "cluster config valid (nonmutating): cluster=%s voters=%d\n",
		cfg.ClusterID.String(), len(cfg.Members))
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
