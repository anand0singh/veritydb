# VerityDB Phase 08 Acceptance Report

**Specification:** `FTTDB-P08-01`, revision 1.0  
**Final Decision:** **`GO`** (`authoritative_linux_verified: true`)  
**Verified Revision:** `af9453a` (`main`, clean tree)  
**Authoritative Run ID:** `20261223T150016Z-675`  
**Source Tree SHA-256:** `9e2fcdf056984f347ebf563b8a8c998ea64a9ed8a1cfc5f655fa2c586c49c928`  
**Environment:** WSL2 Ubuntu `linux/amd64` on `ext4`, `go1.27.1`, `gcc 15.2.0`, `CGO_ENABLED=1`, `i5-10300H`  
**Artifact Bundle:** `artifacts/phase-08/20261223T150016Z-675/`

## 1. Prerequisite Status & Deviations
- **Phase 07 Baseline:** Clean `GO` at `41d7539` (run `20261223T141033Z-544`).
- **Intentional Regression Replacement (`P08-RTY-09`):** Phase 07's `P07_INT_05_separate_disposable_duplicate_limitation` (which asserted double mutation `800/200`) was replaced in `tests/rsm_process_test.go` with `P08_RTY_09_positive_replay_deduplication`, asserting `ACCEPTED_NEW` then `ACCEPTED_REPLAY` (`900/100`, identical 90-byte `VDBRES01` bytes, `carrying_entry_index > outcome_version`). Legacy local WAL mode (`internal/storage`) remains non-deduplicated and isolated.
- **Format Reuse:** `VDBC` v1 and `model.CommandFingerprint` (plain SHA-256 of canonical `VDBC` bytes) were reused verbatim. All Phase 04/07 business result codes and failure details fit losslessly inside the exact **90-byte big-endian `VDBRES01`** format.
- **Sidecar Activation (`VDBAPP01`):** `verityd consensus init` defaults to `--semantics-epoch=8` (writing 64-byte `app-semantics.bin`); `--semantics-epoch=0` remains available exclusively for legacy consensus-only fixtures. `verityd serve` strictly refuses unmarked/corrupt/mismatched directories before opening listeners or mutating bytes.
- **Pre-existing Raft Liveness Fix Discovered & Fixed (`af9453a`):** Under `-race` with `MaxOutboundRPCs=1`, `internal/raft/engine.go`'s `sendAppendToPeersLocked` iterated `remotePeers` in fixed alphabetical order, allowing caught-up `node-2` heartbeats to starve lagging `node-3` (`TestNodeOutboundRPCSemSaturationRecovery`). Rotating the starting index (`now % len(e.remotePeers)`) resolved the starvation (`5/5` pass under `-race` in `1.994s`).

## 2. Authoritative Verification Run (`20261223T150016Z-675`)

| Check | Status | Duration (ms) | Notes |
|---|---|---:|---|
| `gofmt_check` | PASS | 0 | Clean |
| `go_vet` | PASS | 884 | Clean |
| `go_build_all` | PASS | 1,478 | Zero external deps |
| `test_session` | PASS | 282 | `P08-SEM-01..10`, `P08-STA-01,02,06..08` |
| `test_raftstore_marker` | PASS | 321 | `VDBAPP01` + `ClusterIdentityDigest` (`P08-RTY-08`) |
| `test_statemachine_combined` | PASS | 420 | Atomic combined root, pause seams, immutability (`P08-STA-03,04`) |
| `test_clientsession` | PASS | 402 | `VDBCLI08` codec, lock, atomic failure matrix, retry (`P08-CLI-01..10`, `P08-RTY-01..04`) |
| `test_sessionoracle` | PASS | 277 | Independent `math/big` oracle + all 8 §8.3 negative controls |
| `test_raftsim_p08` | PASS | 529 | Partitions, isolated old leader no-cache-hit, replay, `VDBSTA08` equality |
| `test_requirements_registry` | PASS | 710 | `SESSION-01` + `INV-P08-01..30` + `P08-*` AST verified |
| `go_test_race_all` | PASS | 113,771 | **0 data races** across entire repository (incl. Phase 01–07 regressions) |
| `test_p08_processes` | PASS | 9,213 | `P08-INT-01`, `P08-INT-02` (10/10), `P08-INT-03`, `P08-INT-04`, `P08-RTY-07` |
| `fuzz_vdbres01` | PASS | 5,531 | 624,663 execs, 0 failures |
| `fuzz_vdbsta08` | PASS | 5,415 | 613,252 execs, 0 failures |
| `fuzz_vdbcli08` | PASS | 5,629 | 289,760 execs, 0 failures |
| `bench_session_new_vs_replay` | PASS | 11,438 | See §4 |

**Summary:** `16 passed, 0 failed, 0 blocked -> GO`.

## 3. Real Three-Process Failover & Recovery Results

### `P08-INT-01` (Section 8.1 Acknowledged Transfer -> Kill Leader -> Real RPC Retry)
- Killed exact serving leader: **`node-3`** (after durable client receipt at `original_version_T = 3`).
- `resp_to_kill_req_ms`: `4.43 ms`
- Successor elected & ready: **`node-1`** (`kill_to_succ_ready_ms = 256.58 ms`)
- Real RPC retry returned `ACCEPTED_REPLAY` with `original_version = 3`, `duplicate_carrying_index = 5`, identical 90-byte `VDBRES01`:
  - `exit_to_duplicate_verify_ms`: `257.12 ms`
  - `kill_to_duplicate_verify_ms`: `258.02 ms`
- Fresh 25 back-transfer committed at `fresh_version = 6` (`kill_to_fresh_verify_ms = 271.10 ms`, includes intervening historical read verification).
- Pre-transfer snapshot verified `1000/300`; `T=3` and `R=5` verified `875/425` with mutation versions still `3` and sum `1300`; restarted `node-3` caught up to `900/400`; repeated old `C/1` retry still returned `ACCEPTED_REPLAY` at `T=3`.

### `P08-INT-02` (10 Immediate Fresh-Write Recovery Trials)
- **Passed:** `10 / 10` (zero censored/failed trials)
- `kill_to_fresh_ok_ms`: min **`221.89 ms`**, median **`284.35 ms`**, max **`564.84 ms`** (trial 9 had an election retry taking 19 attempts; all 10 raw samples retained in `p08_int_02_recovery_trials.json`).

### `P08-INT-03` & `P08-INT-04` (Response Gate Loss, Client Restart & Immutable Rejection)
- Real HTTP reverse-proxy gate dropped the `200 TERMINAL` response after server commit & apply while the client persisted `PENDING`. Reopening a fresh `verityctl session resume` process retrieved `ACCEPTED_REPLAY` with exact original `VDBRES01` bytes and single transfer balance `60/90`.
- Dropped business rejection (`ASSERTION_FAILED`) followed by another client adding `1000` still returned exit code **`3`**, `ACCEPTED_REPLAY`, and exact original rejection bytes/version (`1060/90`).

## 4. Benchmarks (`linux/amd64`, `i5-10300H`)
- `BenchmarkP08SessionNewVsReplay/replay_boundary_only-8`: `394,062 ns/op` (`1,000,792 B/op`, `31 allocs/op`)
- `BenchmarkP08SessionNewVsReplay/new_distinct_clients-8`: `698,136 ns/op` (`1,677,414 B/op`, `57 allocs/op`)

*Honest performance note:* Replays avoid invoking the business evaluator and copying `session.Table` / `mvcc.Root` maps, running ~1.77× faster than new distinct-client inserts. Full copy-on-write map copies scale linearly with distinct client count; unbounded retained `VDBRES01` records and carrying Raft log entries require capacity planning until Phase 10/11 snapshots & compaction.

## 5. Prior Failures Retained (Audit Trail)
1. **Run `20261223T145104Z-489` (`NO-GO`, 15/16):** `bench_session_new_vs_replay` failed because `idx := uint64(3)` reset inside `b.Run` calibration (`31ebba9` fixed).
2. **Run `20261223T145415Z-4893` (`NO-GO`, 15/16):** `go_test_race_all` failed on ephemeral port collision in `TestP06INT06` and `rpcSem=1` starvation in `TestNodeOutboundRPCSemSaturationRecovery` (`a6af46d` added unique port helper + absolute artifact path; `af9453a` rotated `sendAppendToPeersLocked`).
3. **Run `20261223T145706Z-4802` (`NO-GO`, 15/16):** `go_test_race_all` failed on `TestNodeOutboundRPCSemSaturationRecovery`; resolved in `af9453a`.
4. **Run `20261223T150016Z-675` (`GO`, 16/16):** Final clean authoritative verification on `af9453a`.

## 6. Explicit Exclusions & Handover to Phase 09
- **Still Disabled:** Strong distributed reads (`STRONG`/`LINEARIZABLE` return `501 ERR_NOT_IMPLEMENTED`, `strong_read_ready: false`), snapshot installation (`StatusUnsupportedCapability`), log compaction/prefix deletion (`RetentionFloor: 0`), session TTL/eviction/retirement, dynamic membership, Byzantine fault tolerance, and in-place legacy Phase 07 migration.
- **No Server-Side Session WAL:** The Raft log remains the sole distributed recovery authority. `session.bin` (`VDBCLI08`) carries zero consensus authority.
- **Handover to Phase 09:** Strong read fences can pin `statemachine.PublishedState` directly via `Machine.Snapshot()` / `Machine.AcquireAt(boundary)` once a quorum-verified read barrier index is established and `ConsumedIndex >= barrierIndex`.

## 7. Key Deliverables
- Specs: [client-sessions.md](../spec/client-sessions.md), [client-session-file.md](../spec/client-session-file.md), [replicated-state.md](../spec/replicated-state.md)
- ADRs: [ADR-045](../adr/ADR-045.md) .. [ADR-050](../adr/ADR-050.md)
- Plan: [phase-08-plan.md](phase-08-plan.md)
- Code: `internal/session`, `internal/clientsession`, `internal/config/digest.go`, `internal/raftstore/app_semantics.go`, `internal/statemachine/machine.go`, `internal/raft/{types,engine}.go`, `pkg/protocol/{protocol,rsm_dto}.go`, `internal/server/{consensus,rsm_api}.go`, `internal/rsmclient/client.go`, `cmd/verityd/consensus.go`, `cmd/verityctl/{main,client,session}.go`
- Oracle & Harness: `internal/testkit/sessionoracle`, `internal/testkit/raftsim/session_sim_test.go`, `tests/{session_process_test,session_bench_test}.go`, `scripts/phase08/main.go`, `Makefile` (`verify-phase-08`, `verify-session-processes`)
