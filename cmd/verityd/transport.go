package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/server"
)

func runTransport(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("transport", flag.ContinueOnError)
	fs.SetOutput(stderr)
	configPath := fs.String("config", "", "path to cluster JSON configuration")
	nodeID := fs.String("node", "", "local static node_id")
	jsonOut := fs.Bool("json", false, "output JSON")
	stopOnStdinEOF := fs.Bool("stop-on-stdin-eof", false, "gracefully shut down when stdin reaches EOF (supervisor control)")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *configPath == "" || *nodeID == "" {
		fmt.Fprintln(stderr, "usage: verityd transport --config <path> --node <id> [--json] [--stop-on-stdin-eof]")
		return 2
	}

	cfg, err := config.LoadFile(*configPath)
	if err != nil {
		code, _ := model.ErrorCodeOf(err)
		exitCode := 2
		if code == model.ErrIO {
			exitCode = 1
		}
		return writeError(stderr, *jsonOut, exitCode, err)
	}

	logger := slog.New(slog.NewJSONHandler(stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	rt, err := server.NewTransportRuntime(cfg, *nodeID, server.RuntimeOptions{Logger: logger})
	if err != nil {
		return writeError(stderr, *jsonOut, 2, err)
	}
	if err := rt.Start(); err != nil {
		return writeError(stderr, *jsonOut, 1, err)
	}

	st := rt.StatusSnapshot()
	if *jsonOut {
		_ = json.NewEncoder(stdout).Encode(map[string]any{
			"status":          "transport_ready",
			"mode":            "transport-only",
			"cluster_id":      st.ClusterID,
			"node_id":         st.NodeID,
			"token_prefix":    st.InstanceTokenPrefix,
			"peer_addr":       rt.Identity().LocalMember().PeerAddr,
			"client_addr":     rt.Identity().LocalMember().ClientAddr,
			"transport_ready": st.TransportReady,
		})
	} else {
		fmt.Fprintf(stdout, "verityd transport ready (mode=transport-only): cluster=%s node=%s peer=%s client=%s\n",
			st.ClusterID, st.NodeID, rt.Identity().LocalMember().PeerAddr, rt.Identity().LocalMember().ClientAddr)
	}

	sigCtx, cancelSig := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancelSig()

	stdinDone := make(chan struct{})
	if *stopOnStdinEOF {
		go func() {
			_, _ = io.Copy(io.Discard, os.Stdin)
			close(stdinDone)
		}()
	}

	fatalMonitorStop := make(chan struct{})
	fatalTriggered := make(chan error, 1)
	go func() {
		ticker := time.NewTicker(25 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-fatalMonitorStop:
				return
			case <-ticker.C:
				if ferr := rt.FatalErr(); ferr != nil {
					select {
					case fatalTriggered <- ferr:
					default:
					}
					return
				}
			}
		}
	}()

	var runtimeErr error
	select {
	case <-sigCtx.Done():
	case <-stdinDone:
	case ferr := <-fatalTriggered:
		runtimeErr = ferr
	}
	close(fatalMonitorStop)

	closeErr := rt.Close()
	if runtimeErr != nil {
		return writeError(stderr, *jsonOut, 1, runtimeErr)
	}
	if closeErr != nil {
		return writeError(stderr, *jsonOut, 1, closeErr)
	}
	return 0
}
