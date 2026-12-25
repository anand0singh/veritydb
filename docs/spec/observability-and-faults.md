# Observability, Metrics, and Controlled Fault Injection Specification

**Version:** `0.13.0-obs` (`phase-13`, semantics epoch `8`)  
**Parent Spec:** `FTTDB-P13-01` revision 1.0

## 1. Observer Semantics & Authority Boundary
- Telemetry (`internal/obs`, `internal/metrics`) has **zero** consensus, application, or recovery authority.
- Disabled, sampled (`1:100` on high-volume success; failures/votes/role-changes unsampled), and detailed modes execute identical deterministic database logic.
- Event vocabulary: `raft.election.started`, `raft.vote.persisted`, `raft.role.changed`, `raft.append.durable`, `raft.commit.advanced`, `rsm.entry.published`, `rsm.apply.confirmed`, `client.result.selected`, `client.response.completed`, `sdk.pending.durable`, `sdk.result.durable`, `sdk.receipt.acknowledged`, `read.barrier.authorized`, `read.snapshot.selected`, `snapshot.capture.completed`, `snapshot.install.selected`, `compaction.manifest.durable`, `storage.reclamation.completed`, `runtime.admission.refused`, `runtime.lifecycle.transition`, `fault.action.observed`.
- Limits: `4096` queued events, `8 MiB` queued encoded bytes, `4096`-byte max event, `16 MiB` segment rotation, max `4` closed segments, non-symlink dedicated telemetry dir.

## 2. Metrics Exposition (`GET /metrics`)
- Served strictly on optional `--metrics-addr` (disabled by default; no `pprof`, `expvar`, or fault controls).
- Pure stdlib Prometheus text format; finite enumerated label values only; checked `2048`-series cardinality cap; `2` concurrent scrapes cap; `2 MiB` output cap; `2s` deadline.
- Latency buckets (s): `0.0001, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, +Inf`.
- Maintenance buckets (s): `0.01, 0.1, 0.5, 1, 5, 10, 30, 60, 120, +Inf`.
- Exact uint64 Raft indexes remain authoritative in JSON `/v1/status`, not float64 scrape text.

## 3. Fault Isolation
- `internal/faultctl` and `internal/testkit/raftfix` are strictly fixture-only. Release binaries (`verityd`, `verityctl`, `veritycluster`) register **zero** fault-control HTTP routes or enabling flags.
- Every fixture action requires `run_id`, `target` member, active `incarnation`, bounded `duration_ms` (`<= 60000`), and `max_occurrences` (`<= 1000`).
