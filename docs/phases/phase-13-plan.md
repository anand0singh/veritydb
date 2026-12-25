# Phase 13 Implementation Plan — Observability, Controlled Fault Injection, and Operational Resilience

**Specification:** `FTTDB-P13-01` revision 1.0  
**Baseline:** `506942b` (Phase 12 native `GO`, container `BLOCKED` due to absent Docker engine; `origin/main` synced)  
**Environment:** Windows host + WSL2 Linux `ext4` (`go1.27.1`, `gcc 15.2.0`, `CGO_ENABLED=1`). Docker remains absent; `P13-OPS-10` container runtime case will be honestly reported **`BLOCKED`**.

## 1. Architecture & Reuse Mapping

| Deliverable | Package / Location | Reuse Basis |
| --- | --- | --- |
| Bounded NDJSON observer & redaction | `internal/obs` | Subscribes to `raft.DiagEvent` & `server.ResponseWriteEvent`; zero recovery authority |
| Bounded Prometheus metrics & exporter | `internal/metrics` | Fixed-bucket histograms, finite enum labels, checked `2048` series cap, `2` scrape conc, `2 MiB` cap, `2s` timeout |
| Isolated fault controller & scenario grammar | `internal/faultctl` | Run-ID + incarnation fenced finite action lifecycle; never compiled into release handlers |
| Independent trace & evidence analyzer | `internal/evidence` | NDJSON parser, bundle manifest SHA-256 verification, read-history linearizability checker, negative controls |
| Optional loopback ops `/metrics` server | `internal/server/ops_server.go` | Disabled by default; no `pprof`, `expvar`, or fault controls; zero impact on passive health |
| Real-process directed-link fault wrapper | `internal/testkit/raftfix/proxy.go` | Already exists (`LinkRelay`) — reused directly for `P13-OPS-03` minority stale-leader isolation |
| Daemon flags | `cmd/verityd/serve.go` | Optional `--metrics-addr`, `--obs-mode disabled|sampled|detailed`, `--obs-dir` (no fault flags!) |
| Runbooks & spec | `docs/spec/observability-and-faults.md`, `docs/guides/runbooks.md` | Nonmutating triage procedures for all 8 operational failure classes |
| Harness & tests | `scripts/phase13/main.go`, `tests/ops_fault_process_test.go`, `Makefile` | Real 3-process failover, 5 fresh-write + 5 replay trials, overhead comparison, WSL2 `-race` gate |

## 2. Explicit Non-Goals & Preserved Invariants

- Zero changes to `VDBAPP01` epoch `8`, `VDBRMF02`, `VDBSNP01`, `VDBRLG01`, `VDBCLI08`, `VDBC`, or `VDBRES01`.
- Zero changes to `internal/raft` dependency graph (`TestP06INT11` and `TestP07INT10` remain green).
- No external telemetry collectors/brokers/dependencies (pure Go stdlib).
- No `pprof`, `expvar`, dynamic log reconfiguration, or fault-control routes on release binaries (`verityd`, `verityctl`, `veritycluster`).
- No fabricated container evidence (`P13-OPS-10` honestly marked `BLOCKED` until run on a Docker host).
- Phase 14 (20-run campaign & full stress/benchmark freeze) and Phase 15 (final release audit) are not started.
