# Phase 14 Verification Report — Comprehensive Correctness Verification, Adversarial Stress, and Performance Benchmarking

- **Specification:** `FTTDB-P14-01` revision 1.0
- **Source revision:** `2c89920` (`dirty_tree: false`)
- **Authoritative campaign ID:** `20261225T003209Z-506` (`linux/amd64`, `Linux 6.18.33.2-microsoft-standard-WSL2`, `Intel Core i5-10300H`, 8 logical CPUs, `7.7Gi` RAM, `/dev/sdd ext4`, `go1.27.1`, `gcc 15.2.0`, `CGO_ENABLED=1`)
- **Source tree SHA-256:** `8ad44704eb2a982df8e4917ff5351139738f0ca3bd9015b0d36c2cbe646810b8`
- **Artifacts:** `artifacts/phase-14/2c89920/20261225T003209Z-506/` (`87` evidence files SHA-256 verified by `p14verify.LoadAndVerifyManifest` + `manifest.json`)
- **Native Gate Decision:** **`GO`** (`33/33` native checks PASS, `0` failures, `0` data races, `0` panics across `41,562,135` fuzz executions)
- **Container Runtime Gate Decision:** **`BLOCKED`** (`docker` / Compose engine not installed on Windows host or WSL2 guest)
- **Overall Phase 14 Complete-Distribution Decision:** **`NO-GO`** (required container runtime cases — `P14-ACC-09` container leg, matched container benchmark rows, and `P14-BEN-08` container leg — remain honestly `BLOCKED` until executed on a Docker-enabled host via `make verify-phase-14-container`)

## 1. Delivered Verification Infrastructure & Release-Safe Demo

- **Independent oracle & checker library (`internal/testkit/p14verify`):** Imports only stdlib, `internal/model`, and `internal/testkit/sessionoracle` (enforced via AST import guard test; zero imports from production Raft/storage/state-machine/session/server/SDK packages).
  - `linearizability.go`: bounded real-time backtracking checker with optional/ambiguous candidates (`OpTxnAmbiguous`), collision-free exact byte-serialized memoization keys (zero bare hash pruning), state/time budget exhaustion returning `INCONCLUSIVE` (never `PASS`), independent unpruned brute-force permutation cross-check (`CheckBruteForce`), and white-box `CheckPrefixWitness` (verifying `ACCEPTED_NEW`/`ACCEPTED_REPLAY`/`IDENTITY_REFUSED`, fresh barrier authorization, exact cut, positional metadata, and no-quorum refusal).
  - `campaign.go`: deterministic legal `VDBC` sequential trace generator exercising `PUT`, same-value `PUT`, empty values, absent/present `DELETE`, zero `ADD`, transfers with assertions, signed extrema/overflow, replays, conflicts, gaps, and no-ops.
  - `stats.go`: exact integer-nanosecond aggregator (`min`, midpoint median, nearest-rank `p95 = x[ceil(0.95*n)-1]`, `n=0 -> null`, negative-duration rejection, incompatible-cohort pooling refusal, signed `tFresh - tExitObserved` preservation without clipping).
  - `audit.go`: `ClassifyTrial`, `RecomputeAcceptanceSummary` (rejecting duplicate run IDs, mixed cohorts, altered mutation versions, digest mismatches), and `VerifyCampaignManifest` (symlink exclusion, path confinement, byte length + SHA-256 verification).
- **Extended deterministic simulation (`internal/testkit/raftsim/p14_sim_test.go`):** `300`-seed Raft+RSM fault schedule campaign (`78,699` total events, `300/300` fair-heal convergence, deterministic replay verified on 3 seeds), delta-debugging schedule reducer with negative control, and transition-order race enumeration.
- **Release-safe demo CLI (`cmd/veritycluster/demo.go`):** `veritycluster demo --scenario post-ack-retry [--workspace ...] [--verityd ...] [--json]` exercising shipped `clusterctl` + `pkg/client` + release `verityd serve` (zero fault flags/routes; `partition` and `heal` remain refused on release binaries).
- **Acceptance, model, stress & benchmark suites:** `tests/p14_acceptance_test.go`, `tests/p14_model_test.go`, `tests/p14_stress_bench_test.go`, `scripts/phase14/main.go`, `Makefile` (`verify-phase-14*`).
- **Docs & registry:** `docs/phases/phase-14-plan.md`, `docs/adr/ADR-075..078.md`, `docs/requirements.{json,md}` (`TEST-01`, `TEST-02`, `P14-INV-01..30` AST-verified via `TestRequirementsRegistryConsistency`).
- **Protocol bump:** `pkg/protocol.PhaseIdentifier = "phase-14"`, `BuildVersion = "0.14.0-rc"`. Zero changes to `internal/raft`, wire formats, storage formats (`VDBLOC02`, `VDBRMF02`, `VDBSNP01`, `VDBRLG01`, `VDBSTA08`, `VDBCLI08`, `VDBC`, `VDBRES01`), or `VDBAPP01` epoch `8`.

## 2. Authoritative Campaign Results (`20261225T003209Z-506`, `21m27s`)

| Stage | Check | Duration | Status |
| --- | --- | ---: | --- |
| baseline | `gofmt_check`, `go_vet`, `go_build_all`, `test_requirements_registry` | 5,358 ms total | PASS (4/4) |
| model | `test_p14verify`, `test_p14_model_campaigns` | 2,891 ms total | PASS (2/2) |
| simulation | `test_raftsim_p14` | 6,740 ms | PASS |
| faults | `go_test_race_all` (`go test -race -count=1 -timeout 20m ./...`, uninstrumented env separate from benchmarks) | 369,812 ms | PASS (0 races) |
| acceptance | `test_post_ack_named`, `test_p14_acc02_20_target`, `test_p14_acc04_20_exit_gated` | 64,415 ms total | PASS (3/3) |
| stress | `test_p14_ben04_3x10k_stress` | 8,346 ms | PASS |
| fuzz | All `18` codec fuzz targets (`9 × 60s` primary + `9 × 10s` secondary; `41,562,135` total execs) | 652,418 ms total | PASS (18/18, 0 crashes) |
| bench | `test_p14_ben01_local`, `test_p14_ben02_03_matrix`, `test_p14_ben06_snapshot` (`VERITYDB_PHASE14_BENCH_FULL=1`) | 169,709 ms total | PASS (3/3) |
| container | `docker_container_runtime` | 0 ms | **BLOCKED** (no `docker` binary) |
| audit | `manifest_self_audit` (`p14verify.LoadAndVerifyManifest`) | — | PASS (`87/87` files SHA-256 verified) |

## 3. Correctness, Model, Simulation & Stress Evidence

- **Sequential oracle campaign (`histories/sequential_campaign.json`):** `100` short seeds × `100` decisions (checked at every boundary) + `20` long seeds × `1,000` decisions (checked at 250-step checkpoints) = **`30,000` legal ordered decisions**, `100%` exact match on decision, business code, refusal code, canonical 90-byte `VDBRES01`, and ternary `(status, value, mutation_version)`. Class coverage: `put=7735`, `del_present=2508`, `conflict=2493`, `overflow=2487`, `noop=2485`, `gap=2481`, `transfer=2481`, `add_zero=2475`, `same_put=2453`, `replay=2402`.
- **Mixed linearizability histories (`histories/mixed_200_histories.json`):** **`200/200` PASS** (`0` inconclusive), verified by both `CheckPrefixWitness` and `CheckLinearizable`; `148` histories (`<= 6` ops) additionally cross-checked against unpruned `CheckBruteForce` (`max_states=7`).
- **Deterministic Raft+RSM simulation (`simulation/raft_300_seeds.json`):** **`300/300` seeds** (`fault_steps=160, heal_steps=60`), **`78,699` total events**, `300/300` converged under fair-heal tail, deterministic replay verified (`seeds 14001, 14701, 16094`), reducer and transition-order races verified.
- **High-contention mixed stress (`benchmarks/mixed_stress_3x10k.json`):** **`3` seeds × `10,000` ops = `30,000` total logical operations** across `100` synthetic accounts (initial sum `1,000,000`), checking transfers, replays (`949–1023/seed`), business rejections (`391–416/seed`), conflicts (`492–533/seed`), gaps (`286–298/seed`), and strong/local/historical reads (`1989–2010/seed`). All 3 seeds conserved exact `math/big` sum **`1000000`** and matched `sessionoracle`.
- **Fuzz campaign (`reports/fuzz_*.log`):** **`41,562,135` executions** across all 18 targets, `0` panics/crashes:
  - Primary (`60s` each): `FuzzDecodeAcceptedResult` (`7,595,714`), `FuzzDecodeFrame` (`5,513,259`), `FuzzDecodeEnvelope` (`5,173,849`), `FuzzDecodeCommand` (`4,804,445`), `FuzzRaftStoreFormats` (`3,943,653`), `FuzzDecodeSnapshot` (`3,912,331`), `FuzzDecodeClientSessionFile` (`3,148,472`), `FuzzDecodeClientTxnEnvelope` (`1,647,906`), `FuzzDecodeReadV2Response` (`1,393,135`).
  - Secondary (`10s` each): `FuzzDecodeCombinedExport` (`1,090,682`), `FuzzDecodeMethod` (`963,774`), `FuzzValidateResponse` (`728,594`), `FuzzFramePrefix` (`596,956`), `FuzzMetricLabels` (`366,028`), `FuzzDecodeReadV2Request` (`233,544`), `FuzzParseAndValidateScenario` (`220,627`), `FuzzTxnPrefix` (`119,396`), `FuzzParseNDJSONLine` (`109,770`).

## 4. Named Acceptance Scenario & Dual 20-Trial Recovery Cohorts

- **Named acceptance (`acceptance/named_post_ack.json`):** `cluster_id`: `a8b66dea-8d7f-48fa-b0c6-7fc8a51f2f86`, `init_version: 3`, `transfer_version: 4`, `replay_carry_version: 7`, killed leader `node-1` (`ack_term: 1`), successor `node-3`, byte-identical `VDBRES01` SHA-256 `30e95d34ce81ea037815431e83ad31612dca3cf513f9c8fbc6e21ec9a51f4179`, `A=875`, `B=425`, `sum=1300`, `mut_ver_a=4`, `mut_ver_b=4`, `accepted_effects_x1=1`, `conflict_rejected=true`, `rejoin_converged=true`, no-quorum refusal + restore PASS (`P14-INV-18`), `fresh_probe_effect_ver=5`, `replay_minus_kill=1483.00 ms`, `fresh_minus_exit=1480.70 ms`.
- **Shipped release demo CLI (`acceptance/demo_cli_output.json`):** `veritycluster demo --scenario post-ack-retry --json` exited `0`, `ok: true`, `node-1 -> node-3`, `A=875`, `B=425`, `sum=1300`, `V=4`, `carry=6`, `result_bytes_match=true`, `conflict_rejected=true`, `rejoin_converged=true`, `replay=458.17 ms`, `fresh=458.44 ms`.
- **Target post-ack cohort (`acceptance/target_summary.json`, separate cohort):** `20/20` planned/attempted/valid/success (`0` timeouts, `0` failures, `0` invalid cuts, `0` preceded exit). Killed leader dist: `node-1: 16`, `node-2: 4`; successor dist: `node-1: 3`, `node-2: 6`, `node-3: 11`.
  - `replay_minus_kill`: min **`376.238 ms`**, median **`405.289 ms`**, nearest-rank p95 **`535.226 ms`**, max **`538.549 ms`**.
  - `fresh_minus_kill`: min **`376.468 ms`**, median **`405.423 ms`**, nearest-rank p95 **`535.007 ms`**, max **`538.103 ms`**.
  - `fresh_minus_exit_after_exit_only`: min **`374.221 ms`**, median **`403.223 ms`**, nearest-rank p95 **`532.652 ms`**, max **`535.731 ms`**.
- **Exit-gated fresh-write cohort (`acceptance/exit_gated_summary.json`, separate cohort, probe started strictly at `tExitObserved`):** `20/20` planned/attempted/valid/success (`0` timeouts, `0` failures, `0` invalid cuts). Killed leader dist: `node-1: 19`, `node-2: 1`; successor dist: `node-2: 9`, `node-3: 11`.
  - `fresh_minus_exit_after_exit_only`: min **`349.109 ms`**, median **`407.223 ms`**, nearest-rank p95 **`525.659 ms`**, max **`962.204 ms`**.
  - Master nonbinding local targets: **`median < 2s` (`PASS`)**, **`p95 < 5s` (`PASS`)**.

## 5. Uninstrumented Durable Performance Matrix (WSL2 Linux `ext4`)

- **Local WAL baseline (`benchmarks/local_baseline.json`, 200 txns after 20 warm-up, no replication/consensus):**
  - `local_wal_batch_1`: min `0.0027 ms`, median `0.0079 ms`, p95 `0.0201 ms`, max `0.0440 ms` (note: single-node local store micro-benchmark on WSL2 virtualized `ext4` page-cache/barrier semantics; not comparable to 3-node quorum replication).
  - `local_wal_batch_8`: min `0.0121 ms`, median `0.0369 ms`, p95 `0.0864 ms`, max `0.4783 ms`.
- **Three-node distributed matrix (`benchmarks/distributed_matrix.json`, `warmup=3s`, `measure=8s`, `0` timeouts, `0` failures across all 15 rows; raw samples in `benchmarks/raw_samples.jsonl`):**

| Workload | TPS | Unique OK | Min (ms) | Median (ms) | p95 (ms) | Max (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `3node_writes_c1` | 445.2 | 3,563 | 0.885 | 1.899 | 4.431 | 8.978 |
| `3node_writes_c4` | 555.8 | 4,447 | 1.524 | 6.884 | 11.310 | 17.301 |
| `3node_writes_c16` | 708.5 | 5,685 | 6.977 | 22.241 | 29.926 | 43.561 |
| `3node_batch_2` (c=1) | 425.8 | 3,407 | 1.316 | 2.022 | 4.257 | 7.087 |
| `3node_batch_8` (c=1) | 375.5 | 3,004 | 1.433 | 2.273 | 4.941 | 14.477 |
| `3node_batch_32` (c=1) | 260.0 | 2,080 | 1.931 | 3.224 | 7.527 | 13.167 |
| `3node_val_8B` (c=1) | 501.3 | 4,011 | 1.241 | 1.705 | 3.759 | 9.032 |
| `3node_val_1024B` (c=1) | 495.2 | 3,962 | 1.320 | 1.779 | 3.490 | 18.326 |
| `3node_val_4096B` (c=1) | 472.6 | 3,782 | 1.401 | 1.929 | 3.291 | 9.233 |
| `read_linearizable_1key` (c=4) | 1,180.1 | 9,452 | 1.036 | 2.867 | 6.850 | 14.230 |
| `read_local_1key` (c=4) | 9,461.1 | 75,693 | 0.155 | 0.374 | 0.713 | 10.763 |
| `read_at_version_1key` (c=4) | 9,613.6 | 76,914 | 0.164 | 0.372 | 0.685 | 14.093 |
| `read_linearizable_16keys` (c=1) | 573.8 | 4,591 | 1.229 | 1.626 | 2.506 | 7.098 |
| `read_linearizable_64keys` (c=1) | 423.5 | 3,388 | 1.625 | 2.221 | 3.347 | 6.748 |
| `read_linearizable_256keys` (c=1) | 226.9 | 1,816 | 3.316 | 4.330 | 5.618 | 9.023 |

- **Snapshot encode/decode (`benchmarks/snapshot_metrics.json`):** `250` entries (`session_records=250`), image `76,052` bytes, `encode=1.3915 ms`, `decode_validate=1.9070 ms`, SHA-256 `ae4f90aac6703b029b61a28fcc9eabe428ae4126fac60667b57c43ad993881fb`. *(Audit note: `EncodeCombinedTo` does not populate `HistoryRecordCount` on the encoder summary; only `DecodeAndBuild.Summary` computes it.)*

## 6. Known Blockers, Limitations & Phase 15 Handoff Notes

1. **BLOCKED (Container runtime gate):** Docker Engine and Compose v2 are absent on both Windows and WSL2 (`reports/docker_container_runtime.log`). `P14-ACC-09` container leg, matched container benchmark rows, and `P14-BEN-08` container leg remain unexecuted and are **not** claimed PASS. Run `make verify-phase-14-container` (plus `make verify-phase-12-container` / `make verify-phase-13-container`) on a Docker-enabled host to close them.
2. **Observation notes for Phase 15:**
   - Physical power-loss testing is not performed; crash evidence comprises (a) real OS process kills on WSL2 `ext4` and (b) modeled stable/volatile `ModeledFS` crash cuts.
   - `local_wal_batch_*` latency (`~8 µs` median) reflects virtualized WSL2 disk sync behavior on this laptop; bare-metal NVMe/HDD `fsync` latency will be higher.
   - `EncodeCombinedTo`'s returned `ImageSummary.HistoryRecordCount` is `0` (populated only by `DecodeAndBuild`); safe diagnostic polish if Phase 15 wants symmetry.
   - `TestP14BEN02_03_DistributedBenchMatrix` covers `c=1,4,16` (15 rows); `c=64` concurrency, 3-repeat multi-run benchmark aggregation, and a dedicated slow-follower TPS benchmark row were not run in this single-pass matrix (slow-follower correctness is covered by `TestP05INT04`, `TestP09INT04`, and `TestP13OPS03`).
3. **Security & scope boundary:** Trusted local/private networks only; no TLS, client authentication, RBAC, dynamic membership, SQL, read leases, history pruning, or session retirement.
4. **Phase 15 readiness:** Native candidate `2c89920` has zero unresolved correctness failures, zero races, zero fuzz crashes, and complete SHA-256-audited native evidence ready for Phase 15 final freeze, independent audit, and portfolio packaging.
