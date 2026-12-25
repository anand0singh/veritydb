# Phase 13 Verification Report — Observability, Controlled Fault Injection, and Operational Resilience

- **Specification:** `FTTDB-P13-01` revision 1.0
- **Source revision:** `9ffabcc` (`dirty_tree: false`)
- **Authoritative run ID:** `20261225T001203Z-467` (`linux/amd64`, `go1.27.1`, `CGO_ENABLED=1`, `ext4` WSL2)
- **Source tree SHA-256:** `fea5c2416b86973812e0fbe1e7c04c66afb51cced2eda28a87d5c926f7bee398`
- **Artifacts:** `artifacts/phase-13/20261225T001203Z-467/`
- **Native Gate Decision:** **`GO`** (`13/13` native checks PASS, `0` failures, `0` data races)
- **Container Runtime Gate Decision:** **`BLOCKED`** (`docker` / Compose engine not installed on Windows host or WSL2 guest)
- **Overall Phase 13 Complete-Distribution Decision:** **`NO-GO`** (required container operational path `P13-OPS-10` remains `BLOCKED` until executed on a Docker-enabled host via `make verify-phase-13-container`)

## 1. Delivered Components

- **Bounded NDJSON Observer (`internal/obs`):** Per-instance allowlisted typed event sink subscribing to `raft.DiagEvent` and `server.ResponseWriteEvent` with zero recovery authority, secret redaction, deterministic sampling independent of election RNG, `4096` records / `8 MiB` queue cap, `4096`-byte max event size, `16 MiB` segment rotation, and max `4` closed segments. Verified with unit tests and `FuzzParseNDJSONLine`.
- **Bounded Prometheus Metrics Registry & Exporter (`internal/metrics`):** Pure-stdlib exposition with finite enum labels, checked `2048`-series cardinality budget, fixed-bucket histograms, negative-duration rejection, `2` concurrent scrapes cap, `2 MiB` output cap, `2s` deadline, and independent `ParseExposition` validator. Verified with unit tests and `FuzzMetricLabels`.
- **Isolated Fixture Fault Controller (`internal/faultctl`):** Run-ID and incarnation fenced scenario validator and controller with bounded lifetime/occurrence caps and finite action enum. Never compiled into release binaries (`verityd`, `verityctl`, `veritycluster`). Verified with unit tests and `FuzzParseAndValidateScenario`.
- **Independent Trace & Evidence Analyzer (`internal/evidence`):** NDJSON trace validator, bundle manifest SHA-256 verification, clock-domain guard, read-history linearizability checker, secret-leak scanner, and negative controls.
- **Optional Loopback Operations Server (`internal/server/ops_server.go`):** Disabled by default; enabled via `verityd serve --metrics-addr --obs-mode --obs-dir`. Exposes only bounded `/metrics` (zero `pprof`, `expvar`, dynamic log reconfiguration, or fault-control routes). Pulls storage gauges from `raftstore.StorageMetrics` (`ActiveLogBytes`, `SelectedSnapshotBytes`, `RetiredLogBytes+RetiredSnapshotBytes`, `StagingBytes`, `PinnedLogs`, `PinnedSnaps`).
- **Specs, Runbooks, & Verification Harness:** `docs/phases/phase-13-plan.md`, `docs/adr/ADR-071..074.md`, `docs/spec/observability-and-faults.md`, `docs/guides/runbooks.md`, `docs/requirements.{json,md}` (`phase: "13"`, `OPS-01`, `P13-INV-*`, `P13-EVD-*`), `scripts/phase13/main.go`, `Makefile` (`verify-phase-13`, `verify-phase-13-container`, `verify-ops-processes`), and `tests/ops_fault_process_test.go`.
- **Protocol bump:** `pkg/protocol.PhaseIdentifier = "phase-13"`, `BuildVersion = "0.13.0-obs"`.

## 2. Authoritative WSL2 Linux `-race` Verification Results (`20261225T001203Z-467`)

| Check | Command | Exit | Duration | Status |
| --- | --- | ---: | ---: | --- |
| `gofmt_check` | `gofmt -l .` | 0 | 0 ms | PASS |
| `go_vet` | `go vet ./...` | 0 | 676 ms | PASS |
| `go_build_all` | `go build ./...` | 0 | 2,249 ms | PASS |
| `test_obs` | `go test -v -count=1 ./internal/obs/...` | 0 | 357 ms | PASS |
| `test_metrics` | `go test -v -count=1 ./internal/metrics/...` | 0 | 405 ms | PASS |
| `test_faultctl` | `go test -v -count=1 ./internal/faultctl/...` | 0 | 303 ms | PASS |
| `test_evidence` | `go test -v -count=1 ./internal/evidence/...` | 0 | 262 ms | PASS |
| `test_requirements_registry` | `go test -v -count=1 -run TestRequirementsRegistryConsistency ./internal/testkit/...` | 0 | 595 ms | PASS |
| `fuzz_obs` | `go test ./internal/obs -run=^$ -fuzz=^FuzzParseNDJSONLine$ -fuzztime=3s` | 0 | 4,491 ms | PASS |
| `fuzz_metrics` | `go test ./internal/metrics -run=^$ -fuzz=^FuzzMetricLabels$ -fuzztime=3s` | 0 | 4,605 ms | PASS |
| `fuzz_faultctl` | `go test ./internal/faultctl -run=^$ -fuzz=^FuzzParseAndValidateScenario$ -fuzztime=3s` | 0 | 4,322 ms | PASS |
| `go_test_race_all` | `go test -race -count=1 ./...` | 0 | 172,371 ms | PASS (0 data races) |
| `test_p13_processes` | `go test -v -count=1 -run TestP13 ./tests/...` | 0 | 20,134 ms | PASS |
| `docker_ops_runtime` | `docker compose config && docker compose build` | 0 | 0 ms | **BLOCKED** (no `docker` binary) |

## 3. Key Native Runtime Evidence

- **Release binary fault-surface audit (`TestP13FLT01_ReleaseBinaryHasNoFaultSurface`, `2.26s`):** `verityd serve --enable-faults` refused as unknown flag; `/fault/arm`, `/debug/pprof/`, `/debug/vars`, and `/admin/kill` all refused on the client listener.
- **Live ops `/metrics`, passive health, and redaction (`TestP13MET01_06_09_LiveOpsMetricsPassiveHealthAndRedaction`, `2.67s`):**
  - Converged follower `node-1` (`p13_metrics_sample.txt`: `veritydb_raft_term 1`, `veritydb_raft_role{role="follower"} 1`, `veritydb_raft_last_index 3`, `veritydb_raft_commit_index 3`, `veritydb_raft_applied_index 3`, `veritydb_storage_log_bytes 243`, `veritydb_telemetry_queue_bytes 0`, `live=1`, `local_ready=1`, `fatal=0`, `recovering=0`).
  - `200` consecutive passive `GET /health/ready` probes produced zero `commit_index` and zero `last_log_index` growth across all 3 cluster nodes.
  - Independent `metrics.ParseExposition` validated `/metrics`; `evidence.AnalyzeTrace` validated `veritydb-telemetry.ndjson`; `evidence.ScanForSecrets` confirmed zero leaks of sentinel secret values or keys across `/metrics`, stdout, and NDJSON telemetry.
- **Five leader-kill replay trials (`p13_replay_trials.json`):** `5/5` success (`0` failures), elapsed: **min `376.472 ms`**, **p50 `418.693 ms`**, **max `500.532 ms`**.
  - Raw trials: `node-2 -> node-1` (`376.472 ms`, `orig=4, carry=6`), `node-1 -> node-3` (`500.532 ms`, `orig=7, carry=9`), `node-3 -> node-2` (`377.412 ms`, `orig=10, carry=12`), `node-2 -> node-1` (`418.693 ms`, `orig=13, carry=15`), `node-1 -> node-2` (`499.924 ms`, `orig=16, carry=18`).
- **Five leader-kill fresh-write trials (`p13_fresh_write_trials.json`):** `5/5` success (`0` failures), elapsed: **min `376.042 ms`**, **p50 `418.192 ms`**, **max `458.996 ms`**.
  - Raw trials: `node-2 -> node-3` (`376.042 ms`, `ver=21`), `node-3 -> node-1` (`418.192 ms`, `ver=23`), `node-1 -> node-2` (`458.996 ms`, `ver=25`), `node-2 -> node-1` (`457.671 ms`, `ver=27`), `node-1 -> node-3` (`377.903 ms`, `ver=29`).
- **Minority stale-leader isolation & telemetry modes (`p13_ops03_minority_isolation.json`, `2.91s`):** Using real directional `raftfix.LinkRelay` proxies, isolated old leader `node-1`, elected successor `node-3`, confirmed stale linearizable read on `node-1` was rejected (`stale_read_rejected: true`, `stale_read_http: 504`), and verified catch-up after heal (`healed_applied: 3`).
- **Isolation audits:** `TestP06INT11BuildGraphIsolationAndRuntimeSecurity` and `TestP07INT10BoundaryAndIsolationAudit` PASS inside `go_test_race_all` (`internal/raft` unchanged).

## 4. Issues Found & Fixed During Phase 13 Verification

Initial WSL2 Run 1 (`20261225T000609Z-575`, commit `5be7b6a`) had `12 passed, 1 failed, 1 blocked` (`go_test_race_all` failed on 3 tests in `veritydb/tests`). All 3 were fixed in `9ffabcc` with zero changes to production consensus/storage code:

1. **`TestP13MET01_06_09_LiveOpsMetricsPassiveHealthAndRedaction` (`commit_index: 2 -> 3`):** `node-1` was a follower whose in-flight replication of the secret write (`index 3`) completed during the 200 `/health/ready` calls. Updated the test to wait for all 3 nodes to converge to matching `CommitIndex`, `LastLogIndex`, and `PublishedAppliedIndex` before capturing the baseline, then assert zero log/commit growth across all 3 nodes.
2. **`TestP06INT02AbruptFollowerCrashBeforeAndAfterAppendSync` (`address already in use` on `34111`) & `TestP08INT02RecoveryAvailabilityTrials` (duplicate port `44291`):** Linux's ephemeral port range (`32768..60999`) collided with close-in-loop `net.Listen("tcp", "127.0.0.1:0")` reservations. Updated `reserveUniqueLoopbackAddrs` in `tests/rsm_process_test.go` to reserve simultaneous consecutive free ports in a dedicated non-ephemeral range (`18000..23900`, disjoint from `launcher_process_test.go`'s `24000..29500`) guarded by a mutex, and reused it in `newRaftClusterHarness`, `newRSMClusterHarness`, and `TestP08RTY07LegacyPhase07DirectoryRefused`.

## 5. Known Blockers & Limitations

- **BLOCKED (`P13-OPS-10` container operational path):** Docker Engine and Compose v2 are absent in both Windows and WSL2 environments (`docker_ops_runtime.log`). To close this gate on a Docker-enabled host, run:
  ```bash
  make verify-phase-13-container
  ```
- **Security boundary:** Trusted local/private networks only; no TLS, client authentication, RBAC, dynamic membership, rolling epoch upgrades, or hostile-peer tolerance.
- **Scope boundary:** Phases 14–15 (20-run stress campaign, benchmark freeze, and final release audit) are not started.
