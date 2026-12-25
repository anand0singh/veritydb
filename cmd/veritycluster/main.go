// Command veritycluster is the VerityDB native three-process cluster launcher,
// explicit crash-aware initializer, and local IPC lifecycle controller.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"veritydb/internal/clusterctl"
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
	case "init":
		return runInit(args[1:], stdout, stderr)
	case "up":
		return runUp(args[1:], stdout, stderr)
	case "status", "leader", "down":
		return runControlNoNode(args[0], args[1:], stdout, stderr)
	case "stop-node", "start-node", "restart-node", "kill-node":
		return runControlNode(args[0], args[1:], stdout, stderr)
	case "partition", "heal":
		return writeError(stderr, hasJSONFlag(args[1:]), 1, model.FormatCodedError(
			model.ErrNotImplemented, model.CategoryUnsupported, "command",
			"veritycluster %q is fixture-only (internal/testkit/raftfix); release binaries expose no network fault controls", args[0]))
	case "demo":
		return runDemo(args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "unknown command %q\n", args[0])
		printUsage(stderr)
		return 2
	}
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, `veritycluster (VerityDB Native Three-Process Cluster Launcher)

Supported commands:
  version [--json]
  capabilities [--json]
  config check --file <path> [--json]
  init --workspace <dir> [--cluster-id UUID] [--peer-base-port 17001] [--client-base-port 18001] [--resume] [--json]
  up --workspace <dir> [--verityd <path>] [--wait=true|false] [--startup-timeout-ms 30000] [--stop-timeout-ms 6000] [--json]
  status --workspace <dir> [--json]
  leader --workspace <dir> [--json]
  stop-node --workspace <dir> --node <node-1|node-2|node-3> [--json]
  start-node --workspace <dir> --node <node-1|node-2|node-3> [--json]
  restart-node --workspace <dir> --node <node-1|node-2|node-3> [--json]
  kill-node --workspace <dir> --node <node-1|node-2|node-3> [--json]
  down --workspace <dir> [--json]
  demo --scenario post-ack-retry [--workspace <dir>] [--verityd <path>] [--peer-base-port 19001] [--client-base-port 19101] [--json]

Fixture-only (refused on release binaries; exits 1 with ERR_NOT_IMPLEMENTED):
  partition, heal`)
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
			"init",
			"init --resume",
			"up",
			"status",
			"leader",
			"stop-node",
			"start-node",
			"restart-node",
			"kill-node",
			"down",
			"demo --scenario post-ack-retry",
		},
		UnsupportedCapabilities: []string{
			"network-fault-injection (fixture-only internal/testkit/raftfix)",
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

func runInit(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("init", flag.ContinueOnError)
	fs.SetOutput(stderr)
	ws := fs.String("workspace", "", "target cluster workspace directory")
	clusterID := fs.String("cluster-id", "", "optional explicit UUID for fresh workspace")
	peerBase := fs.Int("peer-base-port", clusterctl.DefaultNativePeerBasePort, "base loopback peer port (uses p, p+1, p+2)")
	clientBase := fs.Int("client-base-port", clusterctl.DefaultNativeClientBasePort, "base loopback client port (uses p, p+1, p+2)")
	resume := fs.Bool("resume", false, "resume interrupted init or verify existing ready workspace read-only")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *ws == "" {
		fmt.Fprintln(stderr, "usage: veritycluster init --workspace <dir> [--cluster-id UUID] [--peer-base-port N] [--client-base-port N] [--resume] [--json]")
		return 2
	}

	res, err := clusterctl.InitWorkspace(*ws, clusterctl.PlanOptions{
		ClusterID:      *clusterID,
		PeerBasePort:   *peerBase,
		ClientBasePort: *clientBase,
		Resume:         *resume,
	})
	if err != nil {
		return writeError(stderr, *jsonOut, exitForClusterErr(err), err)
	}
	if *jsonOut {
		_ = json.NewEncoder(stdout).Encode(res)
		return 0
	}
	fmt.Fprintf(stdout, "initialized workspace=%s cluster=%s phase=%s already_ready=%v config=%s\n",
		res.WorkspaceDir, res.ClusterID, res.Phase, res.AlreadyReady, res.ClusterCfgPath)
	return 0
}

func runUp(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("up", flag.ContinueOnError)
	fs.SetOutput(stderr)
	ws := fs.String("workspace", "", "initialized cluster workspace directory")
	veritydBin := fs.String("verityd", "", "optional explicit path to verityd binary")
	waitReady := fs.Bool("wait", true, "wait for passive local health and functional LINEARIZABLE readiness probe")
	startupMS := fs.Int("startup-timeout-ms", 30000, "startup readiness deadline in ms")
	stopMS := fs.Int("stop-timeout-ms", 6000, "graceful child stop deadline in ms")
	jsonOut := fs.Bool("json", false, "output JSON readiness event on stdout")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *ws == "" || *startupMS <= 0 || *stopMS <= 0 {
		fmt.Fprintln(stderr, "usage: veritycluster up --workspace <dir> [--verityd <path>] [--wait=true|false] [--startup-timeout-ms N] [--stop-timeout-ms N] [--json]")
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	err := clusterctl.Run(ctx, *ws, clusterctl.RunOptions{
		VeritydBin:  *veritydBin,
		WaitReady:   *waitReady,
		StartupWait: time.Duration(*startupMS) * time.Millisecond,
		StopTimeout: time.Duration(*stopMS) * time.Millisecond,
		ReadyCallback: func(obs clusterctl.ControlResponse) {
			if *jsonOut {
				_ = json.NewEncoder(stdout).Encode(map[string]any{
					"event":       "ready",
					"cluster_id":  obs.ClusterID,
					"incarnation": obs.Incarnation,
					"leader":      obs.LeaderNode,
					"leader_addr": obs.LeaderAddr,
					"term":        obs.LeaderTerm,
					"nodes":       obs.Nodes,
				})
				return
			}
			fmt.Fprintf(stdout, "cluster ready: cluster=%s leader=%s addr=%s term=%d (foreground supervisor; Ctrl-C or `down` stops gracefully)\n",
				obs.ClusterID, obs.LeaderNode, obs.LeaderAddr, obs.LeaderTerm)
		},
	})
	if err != nil {
		return writeError(stderr, *jsonOut, exitForClusterErr(err), err)
	}
	return 0
}

func runControlNoNode(action string, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet(action, flag.ContinueOnError)
	fs.SetOutput(stderr)
	ws := fs.String("workspace", "", "active cluster workspace directory")
	timeoutMS := fs.Int("timeout-ms", 10000, "control IPC timeout in ms")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *ws == "" || *timeoutMS <= 0 {
		fmt.Fprintf(stderr, "usage: veritycluster %s --workspace <dir> [--timeout-ms N] [--json]\n", action)
		return 2
	}
	resp, err := clusterctl.SendControl(*ws, clusterctl.ControlRequest{Action: action}, time.Duration(*timeoutMS)*time.Millisecond)
	if err != nil {
		return writeError(stderr, *jsonOut, 1, err)
	}
	if *jsonOut {
		_ = json.NewEncoder(stdout).Encode(resp)
	} else {
		fmt.Fprintf(stdout, "action=%s ok=%v cluster=%s leader=%s term=%d ambiguous=%v\n",
			action, resp.OK, resp.ClusterID, resp.LeaderNode, resp.LeaderTerm, resp.Ambiguous)
		for _, n := range resp.Nodes {
			fmt.Fprintf(stdout, "  %s proc=%s pid=%d role=%s term=%d base=%d commit=%d applied=%d local_ready=%v\n",
				n.NodeID, n.ProcessState, n.PID, n.Role, n.Term, n.BaseIndex, n.CommitIndex, n.AppliedIndex, n.LocalReadReady)
		}
	}
	if !resp.OK {
		return 1
	}
	return 0
}

func runControlNode(action string, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet(action, flag.ContinueOnError)
	fs.SetOutput(stderr)
	ws := fs.String("workspace", "", "active cluster workspace directory")
	nodeID := fs.String("node", "", "configured member node_id")
	timeoutMS := fs.Int("timeout-ms", 15000, "control IPC timeout in ms")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *ws == "" || *nodeID == "" || *timeoutMS <= 0 {
		fmt.Fprintf(stderr, "usage: veritycluster %s --workspace <dir> --node <node-id> [--timeout-ms N] [--json]\n", action)
		return 2
	}
	resp, err := clusterctl.SendControl(*ws, clusterctl.ControlRequest{Action: action, NodeID: *nodeID}, time.Duration(*timeoutMS)*time.Millisecond)
	if err != nil {
		return writeError(stderr, *jsonOut, 1, err)
	}
	if *jsonOut {
		_ = json.NewEncoder(stdout).Encode(resp)
	} else if resp.OK {
		fmt.Fprintf(stdout, "%s node=%s ok=true cluster=%s leader=%s\n", action, *nodeID, resp.ClusterID, resp.LeaderNode)
	} else {
		fmt.Fprintf(stderr, "%s node=%s failed: %s (%s)\n", action, *nodeID, resp.Error, resp.ErrorCode)
	}
	if !resp.OK {
		return 1
	}
	return 0
}

func exitForClusterErr(err error) int {
	code, ok := model.ErrorCodeOf(err)
	if !ok {
		return 1
	}
	switch code {
	case model.ErrInvalidConfig, model.ErrInvalidCommand, model.ErrUnsupportedVersion:
		return 2
	default:
		return 1
	}
}

func writeError(stderr io.Writer, jsonOut bool, exitCode int, err error) int {
	if jsonOut {
		_ = json.NewEncoder(stderr).Encode(protocol.ErrorEnvelopeFrom(err))
	} else {
		fmt.Fprintln(stderr, err.Error())
	}
	return exitCode
}
