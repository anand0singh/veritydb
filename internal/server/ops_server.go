package server

import (
	"context"
	"net"
	"net/http"
	"strconv"
	"time"

	"veritydb/internal/metrics"
	"veritydb/internal/obs"
	"veritydb/internal/raft"
)

// opsServer serves GET /metrics ONLY on an explicitly configured operations listener.
// Never exposes pprof, expvar, dynamic log config, or fault-control routes.
type opsServer struct {
	ln     net.Listener
	srv    *http.Server
	reg    *metrics.Registry
	nodeID string
}

func startOpsServer(addr string, reg *metrics.Registry, refresh func()) (*opsServer, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", reg.Handler(refresh))
	srv := &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 2 * time.Second,
		ReadTimeout:       2 * time.Second,
		WriteTimeout:      3 * time.Second,
		IdleTimeout:       10 * time.Second,
	}
	osrv := &opsServer{
		ln:  ln,
		srv: srv,
		reg: reg,
	}
	go func() { _ = srv.Serve(ln) }()
	return osrv, nil
}

func (s *opsServer) Addr() string {
	if s == nil || s.ln == nil {
		return ""
	}
	return s.ln.Addr().String()
}

func (s *opsServer) Shutdown(ctx context.Context) error {
	if s == nil || s.srv == nil {
		return nil
	}
	return s.srv.Shutdown(ctx)
}

// OpsAddr returns the bound operations /metrics listener address, or empty if disabled.
func (c *ConsensusRuntime) OpsAddr() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.opsSrv == nil {
		return ""
	}
	return c.opsSrv.Addr()
}

// MetricsRegistry returns this runtime's per-instance bounded metrics registry (may be nil).
func (c *ConsensusRuntime) MetricsRegistry() *metrics.Registry { return c.metricsReg }

// Observer returns this runtime's per-instance bounded NDJSON observer (may be nil).
func (c *ConsensusRuntime) Observer() *obs.Observer { return c.observer }

func (c *ConsensusRuntime) bridgeDiagEvent(ev raft.DiagEvent) {
	if c.opts.EventSink != nil {
		c.opts.EventSink(ev)
	}
	reg := c.metricsReg
	ob := c.observer
	if reg == nil && ob == nil {
		return
	}

	var eventName string
	subsystem := "raft"
	level := "info"
	var fromRole, toRole string

	switch ev.Kind {
	case raft.DiagElectionStarted:
		eventName = "raft.election.started"
		if reg != nil {
			_ = reg.IncCounter("veritydb_raft_elections_total", 1)
		}
	case raft.DiagVoteGranted:
		eventName = "raft.vote.persisted"
		if reg != nil {
			_ = reg.IncCounter("veritydb_raft_votes_total", 1, "grant")
		}
	case raft.DiagLeaderElected:
		eventName = "raft.role.changed"
		fromRole = "candidate"
		toRole = "leader"
		if reg != nil {
			_ = reg.IncCounter("veritydb_raft_role_transitions_total", 1, "candidate", "leader")
		}
	case raft.DiagStepDown:
		eventName = "raft.role.changed"
		fromRole = "leader"
		toRole = "follower"
		if reg != nil {
			_ = reg.IncCounter("veritydb_raft_role_transitions_total", 1, "leader", "follower")
		}
	case raft.DiagEntrySynced:
		eventName = "raft.append.durable"
	case raft.DiagCommitAdvanced:
		eventName = "raft.commit.advanced"
	case raft.DiagConsumerCompleted:
		eventName = "rsm.apply.confirmed"
		subsystem = "rsm"
	default:
		return
	}

	if ob != nil {
		durable := true
		oe := obs.Event{
			Event:     eventName,
			Level:     level,
			Subsystem: subsystem,
			FromRole:  fromRole,
			ToRole:    toRole,
			Detail:    ev.Detail,
		}
		if ev.Term > 0 {
			oe.Term = strconv.FormatUint(ev.Term, 10)
		}
		if ev.Index > 0 {
			oe.Index = strconv.FormatUint(ev.Index, 10)
		}
		if eventName == "raft.vote.persisted" || eventName == "raft.append.durable" {
			oe.Durable = &durable
		}
		_ = ob.Emit(oe)
	}
}

func (c *ConsensusRuntime) bridgeResponseEvent(ev ResponseWriteEvent) {
	if c.opts.OnResponseWriteAttempt != nil {
		c.opts.OnResponseWriteAttempt(ev)
	}
	if reg := c.metricsReg; reg != nil {
		class := "unknown"
		switch ev.Classification {
		case "TERMINAL":
			class = "terminal"
		case "NOT_ADMITTED":
			class = "not_admitted"
		}
		_ = reg.IncCounter("veritydb_transaction_attempts_total", 1, class)
	}
	if ob := c.observer; ob != nil {
		oe := obs.Event{
			Event:      "client.response.completed",
			Level:      "info",
			Subsystem:  "client_api",
			AttemptTag: ev.AttemptID,
			Decision:   ev.Classification,
		}
		if ev.Term > 0 {
			oe.Term = strconv.FormatUint(ev.Term, 10)
		}
		if ev.Index > 0 {
			oe.Index = strconv.FormatUint(ev.Index, 10)
		}
		_ = ob.Emit(oe)
	}
}

func (c *ConsensusRuntime) refreshScrapeGauges() {
	reg := c.metricsReg
	if reg == nil {
		return
	}
	st := c.StatusSnapshot()
	boolGauge := func(b bool) float64 {
		if b {
			return 1
		}
		return 0
	}
	_ = reg.SetGauge("veritydb_runtime_health", boolGauge(st.Live), "live")
	_ = reg.SetGauge("veritydb_runtime_health", boolGauge(st.LocalReadReady), "local_ready")
	_ = reg.SetGauge("veritydb_runtime_health", boolGauge(st.Recovering), "recovering")
	_ = reg.SetGauge("veritydb_runtime_health", boolGauge(c.stopping.Load()), "draining")
	if cs := st.Consensus; cs != nil {
		_ = reg.SetGauge("veritydb_runtime_health", boolGauge(!cs.Healthy), "fatal")
		_ = reg.SetGauge("veritydb_runtime_health", boolGauge(cs.Role == "LEADER"), "leader_observed")
		_ = reg.SetGauge("veritydb_raft_term", float64(cs.CurrentTerm))
		_ = reg.SetGauge("veritydb_raft_last_index", float64(cs.LastLogIndex))
		_ = reg.SetGauge("veritydb_raft_base_index", float64(cs.BaseIndex))
		_ = reg.SetGauge("veritydb_raft_commit_index", float64(cs.CommitIndex))
		_ = reg.SetGauge("veritydb_raft_applied_index", float64(cs.PublishedAppliedIndex))
		_ = reg.SetGauge("veritydb_transaction_waiters", float64(cs.PendingWaiters))

		roles := []string{"follower", "candidate", "leader"}
		curRole := ""
		switch cs.Role {
		case "FOLLOWER":
			curRole = "follower"
		case "CANDIDATE":
			curRole = "candidate"
		case "LEADER":
			curRole = "leader"
		}
		for _, rl := range roles {
			_ = reg.SetGauge("veritydb_raft_role", boolGauge(rl == curRole), rl)
		}
		if cs.Storage != nil {
			_ = reg.SetGauge("veritydb_storage_log_bytes", float64(cs.Storage.ActiveLogBytes))
			_ = reg.SetGauge("veritydb_storage_snapshot_bytes", float64(cs.Storage.SelectedSnapshotBytes))
			_ = reg.SetGauge("veritydb_storage_obsolete_bytes", float64(cs.Storage.RetiredLogBytes+cs.Storage.RetiredSnapshotBytes))
			_ = reg.SetGauge("veritydb_storage_staging_bytes", float64(cs.Storage.StagingBytes))
			_ = reg.SetGauge("veritydb_storage_generation_pins", float64(cs.Storage.PinnedLogs), "log")
			_ = reg.SetGauge("veritydb_storage_generation_pins", float64(cs.Storage.PinnedSnaps), "image")
		}
	}
	if ob := c.observer; ob != nil {
		os := ob.Stats()
		_ = reg.SetGauge("veritydb_telemetry_queue_bytes", float64(os.QueuedBytes))
	}
}
