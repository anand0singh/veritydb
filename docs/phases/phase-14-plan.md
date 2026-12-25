# Phase 14 Implementation & Verification Plan — Correctness Verification, Adversarial Stress, and Performance Benchmarking

**Specification:** `FTTDB-P14-01` revision 1.0  
**Baseline:** `c0a1bb0` (Phase 13 native `GO` `13/13`, container `BLOCKED` due to absent Docker engine)  
**Authoritative Reference Environment:** WSL2 Linux `ext4` (`Linux 6.18.33.2-microsoft-standard-WSL2 x86_64`, `Intel Core i5-10300H`, 8 logical CPUs, `7.7Gi` RAM, `/dev/sdd ext4`, `go1.27.1`, `gcc 15.2.0`, `CGO_ENABLED=1`). Docker Engine / Compose v2 remain absent (`docker=MISSING`), so container runtime rows (`P14-ACC-09` container leg, matched container benchmark rows, `P14-BEN-08` container leg) will be honestly reported **`BLOCKED`**.

## 1. Frozen Campaign Parameters

| Parameter | Frozen Value |
| --- | --- |
| Sequential model campaign (`P14-MDL-04`) | `100` seeds × `100` legal ordered decisions + `20` long seeds × `1,000` decisions |
| Mixed bounded history campaign (`P14-MDL-10`) | `200` seeded small histories (≤ `10` logical ops, `250,000` expanded-state budget, `5s` timeout/history) + brute-force cross-check on ≤ `6` ops |
| Deterministic Raft+RSM simulation (`P14-RFT-09`) | `300` distinct recorded schedule seeds × up to `2,000` transitions each |
| Named acceptance campaign (`P14-ACC-01/02/03`) | `20` valid target repetitions of `TestPostAckLeaderFailureRetryExactlyOnce` (max `24` attempts cap to accommodate any invalid kill cut; all attempts retained) |
| Exit-gated recovery cohort (`P14-ACC-04`) | Separate `20` trials starting fresh-write probe strictly at `tExitObserved` (zero intervening replay/read verification) |
| Mixed high-contention stress (`P14-BEN-04`) | `3` distinct seeds × `10,000` attempted logical operations across durable clients (100 synthetic accounts, transfers + retries + conflicts + business rejections + strong/local/historical reads) |
| Codec fuzz campaign (`P14-BEN-07`) | All `18` existing fuzz targets: `9` primary codecs at `60s` each + `9` secondary targets at `10s` each (total `~10.5 min`), sequentially recorded |
| Benchmark matrix (`P14-BEN-01..06`) | Durable reference settings (`fsync` on, epoch `8`, full histories, read barriers on); `5s` warm-up, `10s` measurement × `3` repeats (headline 3-node concurrency & local baseline) + deterministic single/repeat rows for batch, value size, read modes, multi-key, mixed, slow follower, snapshot/compaction/restart |
| Percentile method (`P14-BEN-09`) | Exact integer-nanosecond sort; min `x[0]`, max `x[n-1]`, median midpoint (even) / middle (odd), nearest-rank p95 `x[ceil(0.95*n)-1]`; `n=0` → `null`; timeouts/failures reported separately, never zeroed |
| Artifact root | `artifacts/phase-14/<revision>/<campaign-id>/` with `histories/`, `simulation/`, `faults/`, `acceptance/`, `benchmarks/`, `reports/`, `manifest.json` |

## 2. Architecture & Reuse

| Work Package | Deliverable | Reuse / Independence Basis |
| --- | --- | --- |
| A | `docs/phases/phase-14-plan.md`, `ADR-075..078`, `docs/requirements.{json,md}`, `pkg/protocol` bump (`phase-14` / `0.14.0-rc`) | Preserves all Phase 01–13 contracts and formats untouched |
| B | `internal/testkit/p14verify` (`linearizability.go`, `campaign.go`, `stats.go`, `audit.go`, `p14verify_test.go`) | Pure independent oracle: imports only stdlib + `internal/model` + `internal/testkit/sessionoracle` (zero production engine/storage/raft imports) |
| C | `internal/testkit/raftsim/p14_sim_test.go` | Reuses real `raft.Engine` + `statemachine.Machine` + `testkit.ModeledFS` inside `RaftClusterSim`; adds 300-seed exploration, earlier-term negative control, deterministic reducer, and transition-order race enumeration |
| D | `cmd/veritycluster/demo.go` + `cmd/veritycluster/main.go` | Implements `veritycluster demo --scenario post-ack-retry` over shipped `clusterctl` + `pkg/client` + release `verityd` (zero fault routes/flags) |
| E | `tests/p14_acceptance_test.go` | `TestPostAckLeaderFailureRetryExactlyOnce`, `TestP14ACC02_TwentyValidTargetTrials`, `TestP14ACC04_TwentyExitGatedFreshWriteTrials`, plus `P14-FLT-01..10` and `P14-SNP-01..10` audit mapping |
| F | `tests/p14_model_test.go` & `tests/p14_stress_bench_test.go` | Drives real `statemachine`, `storage`, `snapshot`, `compaction`, `verityd`, `pkg/client`, and `raftfix.LinkRelay`; emits raw JSONL samples & transcripts checked by `p14verify` |
| G | `scripts/phase14/main.go`, `Makefile`, `docs/phases/phase-14-report.md` | Orchestrates all stages (`model`, `simulation`, `faults`, `acceptance`, `stress`, `fuzz`, `bench`, `report`, `container`, `all`), writes SHA-256 manifest, independently verifies report integrity |

## 3. Explicit Non-Goals & Preserved Safety Guarantees

- Zero changes to `VDBLOC02`, `VDBRMF02`, `VDBSNP01`, `VDBRLG01`, `VDBSTA08`, `VDBCLI08`, `VDBC`, `VDBRES01`, or `VDBAPP01` epoch `8`.
- Zero changes to `internal/raft` dependency graph (`TestP06INT11` and `TestP07INT10` remain green).
- No SQL, dynamic membership, TLS/auth, read leases, history pruning, session retirement, or unsafe benchmark modes.
- Release binaries (`verityd`, `verityctl`, `veritycluster`) retain zero fault-injection endpoints (`partition`/`heal` remain refused on release `veritycluster`; directed-link faults stay isolated in `internal/testkit/raftfix`).
- No fabricated container evidence (`P14-ACC-09` container leg and container benchmark rows stay honestly `BLOCKED` until executed on a Docker-enabled host).
- Phase 15 (final release freeze & independent audit) is not started.
