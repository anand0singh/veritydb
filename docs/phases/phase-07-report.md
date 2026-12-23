# VerityDB Phase 07 Completion Report — Replicated Transactional State Machine

**Document ID:** `FTTDB-P07-REPORT-01`  
**Specification:** `FTTDB-P07-01` rev 1.0 (`FTTDB-MASTER-01` rev 1.0)  
**Target Protocol / Build:** `phase-07` / `0.7.0-rsm`  
**Verified Source Revision:** `189a408` (`main`)  
**Source Digest (SHA-256):** `69f09a4c0462706ce02bd728a3e09b1ea459a1e29ec3bf5bdd46393c147b5cea`  
**Authoritative Linux Run ID:** `20261223T141033Z-544` (`artifacts/phase-07/20261223T141033Z-544/manifest.json`)  
**Final Decision:** **`GO`** (`authoritative_linux_verified: true`, `27/27` checks `PASS`, `87/87` Phase 07 requirements/invariants `PASS`, `0` data races)

---

## 1. Environment & Platform Authority

| Environment | OS / Arch | Go Version | CGO / Compiler | Status |
| :--- | :--- | :--- | :--- | :--- |
| **Authoritative WSL2 Ubuntu (`ext4`)** | `linux/amd64` | `go1.27.1` | `CGO_ENABLED=1` (`gcc 15.2.0`) | **`GO`** — `27/27` checks `PASS`, `-race` `0` races |
| **Windows Dev Host (`NTFS`)** | `windows/amd64` | `go1.27.1` | `CGO_ENABLED=0` (no Windows `gcc`) | `go test -count=1 ./...` **`PASS`** (exit `0`) |

---

## 2. Delivered Components & Architecture

- **Pure MVCC View & Export Factoring (`internal/storage/mvcc/{view,export}.go`):** Extracted `ReadView`, `VersionedItem`, `VersionedRead`, `BatchRead`, `DiagnosticImage`, `HistoryImage`, `VDB-DIAG-01`, and `VDB-HISTORY-01` encoders out of `internal/storage` while keeping thin type aliases for full Phase 02–04 compatibility.
- **Memory-Only Replicated State Machine (`internal/statemachine`):** Implemented pure `Transition`, single-writer `Machine` (`applyMu`, `atomic.Pointer[PublishedState]`, bounded diagnostic transcript ring, fatal error latch, optional test-only pause/fault hooks). Zero imports of `LocalStore`, `local.wal`, `fsutil`, `raft`, or `raftstore`.
- **Raft Apply Waiters, Exact Cancel Arbitration & Readiness (`internal/raft`):** Added `ResolveWaitersOnApply`, `RequireLeaderNoopApplied`, `AckCommitWithResult`, pinned startup `RecoveryTargetIndex` (`LocalReadReady`), `CurrentTermNoopIndex` (`LeaderAdmissionReady`), mutex-serialized `admQueued -> admRejectedBeforeAdmission | admAdmissionStarted -> admAdmitted` cancel arbitration, `64` pending waiters, and `32 MiB` ingress byte lease tracking.
- **Strict JSON Codec & Client HTTP API (`pkg/protocol/rsm_dto.go`, `internal/txncodec`, `internal/server/rsm_api.go`):** Exposed `verityd serve` (`mode: "replicated-rsm"`), `POST /v1/transactions` (`command_b64` or structured `protocol_version: 1`, `TERMINAL` / `NOT_ADMITTED` / `UNKNOWN`, `not_deduplicated: true`), `POST /v1/read` (`LOCAL` / `HISTORICAL` subset, `24 MiB` cap, `STRONG` `501`), `GET /health/ready`, and coherent `GET /v1/status` (`cluster_write_ready: false`, `strong_read_ready: false`).
- **One-Attempt Client & CLI (`internal/rsmclient`, `cmd/verityctl/client.go`):** Redirects disabled (`ErrUseLastResponse`), zero proxy leakage (`Proxy: nil`), zero automatic `POST` retries, strict correlation checks (`authority`, `outcome_version == carrying_entry_index`, status/code agreement), and `verityctl client <status|txn|transfer|read>`.
- **Independent Oracle, Deterministic Simulator & Real-Process Fixture (`internal/testkit/rsmoracle`, `internal/testkit/raftsim/rsm_sim.go`, `internal/testkit/raftfix`):** Zero-dependency `math/big` + plain-map reference evaluator & cross-layer trace checker with negative control suite, RSM fault simulator (30 generated seeds + exact replay + both branches of `P07-REC-03`), and isolated `verityraftfixd -rsm` (`arm_rsm_pause`, `history_digest`, `diag_events`).
- **Specs, ADRs & Automation:** Added `docs/spec/replicated-state-machine.md`, `docs/spec/client-api.md`, `docs/adr/ADR-040..044.md`, `scripts/phase07/{main,main_test}.go`, `Makefile` `verify-phase-07`, and updated `docs/requirements.{json,md}` (`phase="07"`, `RSM-01` + `P07-INV-01..26` + 60 catalog entries).

---

## 3. Authoritative Verification Matrix (`20261223T141033Z-544`)

All **27** automated checks passed on `linux/amd64` (`ext4`, `CGO_ENABLED=1`):

| Check | Status | Duration | Evidence Log |
| :--- | :---: | ---: | :--- |
| `go_version` | `PASS` | 86ms | `go_version.log` |
| `go_fmt_check` | `PASS` | 122ms | `go_fmt_check.log` |
| `go_vet_native` | `PASS` | 1066ms | `go_vet_native.log` |
| `go_vet_linux_amd64` | `PASS` | 287ms | `go_vet_linux_amd64.log` |
| `go_build_verityd` | `PASS` | 626ms | `go_build_verityd.log` |
| `go_build_verityctl` | `PASS` | 609ms | `go_build_verityctl.log` |
| `go_build_veritycluster` | `PASS` | 380ms | `go_build_veritycluster.log` |
| `go_build_verityraftfixd` | `PASS` | 616ms | `go_build_verityraftfixd.log` |
| `go_build_linux_amd64` | `PASS` | 571ms | `go_build_linux_amd64.log` |
| `isolation_p07` | `PASS` | 1023ms | `isolation_p07.log` |
| `registry_consistency` | `PASS` | 338ms | `registry_consistency.log` |
| `go_test_statemachine` | `PASS` | 557ms | `go_test_statemachine.log` |
| `go_test_txncodec` | `PASS` | 392ms | `go_test_txncodec.log` |
| `go_test_rsmclient` | `PASS` | 528ms | `go_test_rsmclient.log` |
| `go_test_raft_rsm` | `PASS` | 2500ms | `go_test_raft_rsm.log` |
| `go_test_server_rsm` | `PASS` | 5179ms | `go_test_server_rsm.log` |
| `go_test_testkit_all` | `PASS` | 2916ms | `go_test_testkit_all.log` |
| `go_test_p07_processes` | `PASS` | 16872ms | `go_test_p07_processes.log` |
| `go_test_all` | `PASS` | 109422ms | `go_test_all.log` |
| `go_test_repeat_p07` | `PASS` | 7195ms | `go_test_repeat_p07.log` |
| `go_test_race` | `PASS` | 113575ms | `go_test_race.log` |
| `go_test_cover_p07` | `PASS` | 3674ms | `go_test_cover_p07.log` |
| `go_tool_cover_func` | `PASS` | 437ms | `go_tool_cover_func.log` (`total: 74.1%`) |
| `go_fuzz_txncodec` | `PASS` | 5042ms | `go_fuzz_txncodec.log` (`199,933 execs`) |
| `go_fuzz_model_command` | `PASS` | 2407ms | `go_fuzz_model_command.log` (`185,677 execs`) |
| `go_bench_statemachine` | `PASS` | 5376ms | `go_bench_statemachine.log` |
| `go_bench_durable_workload` | `PASS` | 2848ms | `go_bench_durable_workload.log` |

### Requirements & Deterministic Replay
- **Phase 07 Requirements/Invariants:** `87 / 87 PASS` (`RSM-01`, `P07-INV-01..26`, `P07-{SEM,APL,ACK,REC,API,INT}-01..10`).
- **Deterministic Seed-42 RSM Replay (`rsm_seed42_replay.json`):** `replay_match: true`, `trace_events: 297`, `max_committed: 21`, `trace_digest: 6463c703c3642c46ec7b948003d812c8d81d7e5570e94899a262c5012ce34dce`, `hist_digest: d62edf5082bec7916ba8fb389837d3293c361843eec281ef9a2d647da6309972`.

---

## 4. Real Three-Process Acceptance & Failover Telemetry (`linux/amd64`)

### 4.1 `P07-INT-01` Section 7.2 Transfer & Leader Kill
- **Boundaries:** `b=2` (`A=1000, B=300`), `t=3` (`A=875, B=425`, single submission of 125 transfer), `u=5` (`A=900, B=400`, fresh 25 back-transfer on elected successor).
- **Timings:** `ack_to_kill_ms=0.00`, `exit_ms=0.88`, `election_ms=352.52`, `resume_after_kill_ms=359.85`, `resume_after_exit_ms=358.97`.
- **Post-Stop Disk Audit:** Zero `local.wal`/`local.meta`/`snapshot*` files in consensus dirs; original 125-transfer command verified **exactly once** across all 3 replicas; canonical `VDB-HISTORY-01` digest `3fc41cd0d9218d97` matched across all 3 replicas and independent `rsmoracle.RefEvaluator`.

### 4.2 `P07-INT-02` 10-Trial Failover Campaign (`failover_telemetry.json`)
Configuration: `heartbeat_ms=45`, `election_min_ms=200`, `election_max_ms=360`, real loopback `verityd serve` processes on `linux/amd64`. All `10/10` trials passed (`0` failed/censored).

| Metric | Min (ms) | Median (ms) | Max (ms) |
| :--- | ---: | ---: | ---: |
| `ack_to_kill_ms` | 0.00 | 0.00 | 0.00 |
| `election_ready_ms` | 241.678 | 276.9565 | 683.975 |
| `resume_after_kill_ms` | 246.72 | 283.88 | 690.702 |
| `resume_after_exit_ms` | 245.754 | 283.0615 | 689.85 |

*(Sample-size caveat: descriptive statistics over N=10 real loopback trials; percentiles omitted. Trials 3 and 5 experienced one split-vote term bump `1 -> 3`, retained in full.)*

| Trial | Old -> New Leader | Terms | `kill_to_exit_ms` | `election_ready_ms` | `resume_after_kill_ms` | `resume_after_exit_ms` | Outcome |
| ---: | :---: | :---: | ---: | ---: | ---: | ---: | :---: |
| 1 | `node-1 -> node-3` | `1 -> 2` | 0.853 | 320.274 | 325.687 | 324.834 | `PASS` |
| 2 | `node-2 -> node-1` | `1 -> 2` | 0.784 | 289.923 | 297.895 | 297.110 | `PASS` |
| 3 | `node-3 -> node-1` | `1 -> 3` | 1.155 | 504.843 | 513.109 | 511.954 | `PASS` |
| 4 | `node-1 -> node-2` | `1 -> 2` | 0.955 | 260.588 | 266.585 | 265.630 | `PASS` |
| 5 | `node-2 -> node-1` | `1 -> 3` | 0.852 | 683.975 | 690.702 | 689.850 | `PASS` |
| 6 | `node-3 -> node-2` | `1 -> 2` | 0.966 | 241.678 | 246.720 | 245.754 | `PASS` |
| 7 | `node-1 -> node-2` | `1 -> 2` | 0.883 | 257.872 | 263.595 | 262.711 | `PASS` |
| 8 | `node-1 -> node-3` | `1 -> 2` | 1.092 | 256.082 | 262.029 | 260.936 | `PASS` |
| 9 | `node-2 -> node-3` | `1 -> 2` | 0.851 | 263.990 | 269.865 | 269.013 | `PASS` |
| 10 | `node-1 -> node-2` | `1 -> 2` | 1.007 | 346.079 | 351.907 | 350.900 | `PASS` |

---

## 5. Benchmarks (`linux/amd64`, `i5-10300H`)

| Benchmark | Iterations | Latency | Throughput / p50 | Allocations |
| :--- | ---: | ---: | ---: | ---: |
| `BenchmarkP07StateMachineTransitionAndApply-8` | 10,000 | 463,554 ns/op | — | 1,170,143 B/op, 66 allocs/op |
| `BenchmarkP07ReadViewAndHistoryExport/latest_batch_4keys-8` | 566,223 | 363.0 ns/op | — | 384 B/op, 6 allocs/op |
| `BenchmarkP07ReadViewAndHistoryExport/historical_cutoff_export_500entries-8` | 7,358 | 32,107 ns/op | — | 23,664 B/op, 332 allocs/op |
| `BenchmarkP07DurableLocalVsReplicatedWorkload/local_durable_wal_sync-8` | 15 | 1,877,533 ns/op | — | 3,625 B/op, 70 allocs/op |
| `BenchmarkP07DurableLocalVsReplicatedWorkload/replicated_3node_verityd_serve-8` | 15 | 4,861,314 ns/op | `p50_ms=4.81` (`ok=15 rej=0 unk=0`) | 24,236 B/op, 312 allocs/op |

*(All durable benchmarks kept synchronous `fsync` enabled.)*

---

## 6. Adversarial Audit Fixes Applied Prior to Verification

Direct line-by-line review of all Phase 07 production files resolved two defects before the `189a408` authoritative run:
1. **`internal/server/rsm_api.go`:** Wrapped `readStrictBody` errors on `POST /v1/read` via `writeReadError` so all read error responses conform strictly to `protocol.ReplicatedReadResponse`.
2. **`internal/rsmclient/client.go`:** Strengthened `SubmitCanonicalBytesOnce` `TERMINAL` correlation checks to enforce `authority == "replicated_raft_rsm"`, `outcome_version == carrying_entry_index`, and `status`/`code` consistency.

---

## 7. Explicit Handoff & Post-Phase-07 Boundaries

The following items remain **intentionally unimplemented** and fail closed as documented:
- **Phase 08 (`SESSION-01`):** Durable client session deduplication. Phase 07 explicitly reports `not_deduplicated: true` and demonstrated double application in `TestP07INT04CompetingTransfersAnd05DuplicateDemo/P07_INT_05_separate_disposable_duplicate_limitation`. Automatic retries after `UNKNOWN` are **unsafe** until Phase 08 lands.
- **Phase 09 (`READ-01`):** Strong/linearizable ReadIndex barrier reads (`strong_read_ready: false`; `POST /v1/read` `mode: "STRONG"` returns `501 ERR_NOT_IMPLEMENTED`).
- **Phases 10–11 (`SNAP-01/02`, `COMPACT-01`):** Snapshot installation & prefix compaction (`RetentionFloor = 0`, `cluster_write_ready: false`). Full-history MVCC memory and genesis replay remain expected until Phases 10–11.
- **Phase 12 (`SDK-01`, `OPS-01`):** Full cluster launcher (`verityd start|status`, `veritycluster up|leader|...`) and durable retry client SDK.

**Phase 08 Admission Gate:** Cleared (`Final Decision: GO` on `linux/amd64` `ext4` with `CGO_ENABLED=1`).
