# VerityDB Phase 06 Report — Raft Consensus & Quorum Commitment

**Document ID:** `FTTDB-P06-REPORT-01`  
**Specification:** `FTTDB-P06-01` rev 1.0 (`FTTDB-MASTER-01` rev 1.0)  
**Active Protocol / Build ID:** `phase-06` / `0.6.0-raft`  
**Toolchain & Host:** `go1.27.1`, `windows/amd64`, `CGO_ENABLED=0`  
**Canonical Evidence Run:** [`artifacts/phase-06/20261222T014907Z-8384/manifest.json`](../../artifacts/phase-06/20261222T014907Z-8384/manifest.json) (`SourceSHA256`: `d8218522a8d7d7e9eb16bc1a5989967945281bb1c4ca9f1f59165791e465479b`, `SourceRevision`: `b7e3a49-dirty`)

---

## 1. Executive Gate Decision

| Gate Criterion | Outcome | Evidence Summary |
| :--- | :---: | :--- |
| Format, Vet & Cross-Arch Build | **PASS** | `gofmt -l .` empty; native `go vet ./...`, `linux/amd64` vet, `linux/arm64` vet, `linux/386` build, `darwin/amd64` pkg build all PASS |
| Production Build-Graph Isolation | **PASS** | `pkg_isolation_audit` & `TestP06INT11` confirm zero imports of `storage*`, `transaction`, `testkit*`, `transport/sim`, or `testing` |
| Full Repository Regression & Phase 06 Suites | **PASS** | `go_test_all` (`150,938 ms`, Phases 01–06), `raftstore`, `raft`, `raftsim` (120 seeds + Section 9.3), `TestP06*` processes, `3×` repeatability all PASS |
| Bounded Fuzzing & Benchmarks | **PASS** | `FuzzRaftStoreFormats`, `FuzzDecodeEnvelope`, `FuzzDecodeCommand` (0 failures); OSFS/ModeledFS/loopback benchmarks PASS |
| Authoritative Linux POSIX Runtime | **BLOCKED** | Non-Linux host (`windows/amd64`): `flock`, `fsync(dirfd)`, `renameat2(RENAME_NOREPLACE)`, and `SIGKILL` live on Linux pending |
| Race Detector (`go test -race -count=1 ./...`) | **BLOCKED** | `CGO_ENABLED=0` / no gcc toolchain on Windows (`go_test_race.log`: `go: -race requires cgo; enable cgo by setting CGO_ENABLED=1`) |
| **Aggregate Phase 06 Decision** | **`NO-GO`** | **35/36 checks PASS, 0 FAIL, 1 BLOCKED** (`go_test_race` + non-Linux host -> fail-closed `NO-GO`, exit `1`) |

VerityDB Phase 06 satisfies every functional, durability-ordering, safety-oracle, concurrency-owner, CLI, build-isolation, repeatability, and cross-platform compilation requirement executable on Windows. Because `go test -race` and authoritative Linux `ext4` POSIX execution remain `BLOCKED` on this host, the overall Phase 06 gate is **honestly `NO-GO`** until verified on a cgo-capable Linux host.

---

## 2. Phase 06 Architecture & Package Boundaries

```mermaid
flowchart TD
    CLI["cmd/verityd (consensus init | verify | run)"] --> SRV["internal/server (ConsensusRuntime + HTTP routes)"]
    SRV --> NODE["internal/raft (Node single-owner loop & decoupled CommitConsumer)"]
    SRV --> STORE["internal/raftstore (Store, format codecs, PlanReconciliation)"]
    SRV --> TX["internal/transport & httppeer (VDBRPC01 peer RPCs)"]
    NODE --> STORE
    NODE --> ENG["internal/raft (Engine, ComputeMajorityCommit)"]
    STORE --> FSU["internal/fsutil (OSFS Windows/Linux + File/LockHandle interfaces)"]
    ENG --> WIRE["internal/transport/wire (LogEntry, RequestVote, AppendEntries)"]

    SIM["internal/testkit/raftsim (Sim + Independent RaftOracle)"] --> ENG
    SIM --> STORE
    SIM --> TK["internal/testkit (ModeledFS)"]
    FIX["internal/testkit/raftfix (CrashFS + LinkRelay + verityraftfixd)"] --> SRV
    FIX --> FSU
```

- **Strict Consensus-Only Public Boundaries:**
  - `verityd consensus init|verify|run` initializes, inspects cleanly (read-only), and runs a 3-voter consensus node.
  - Public `/v1/transactions` and `/v1/read` return **`501 ERR_NOT_IMPLEMENTED`**, `/health/ready` returns **`503 STATE_MACHINE_NOT_IMPLEMENTED`**, `/health/live` and `/health/transport` return `200`, and `/v1/status` publishes `mode="consensus-only"`, `cluster_write_ready=false`, `strong_read_ready=false`, and base-10 string-encoded consensus metadata.
  - Legacy Phase 01/05 command surfaces (`verityd serve|start|status`) continue returning exit code `1` with `ERR_NOT_IMPLEMENTED`.

---

## 3. On-Disk Storage Formats & Durability Guarantees (`internal/raftstore`)

Phase 06 keeps consensus persistence completely isolated from Phase 04's single-node WAL (`local.wal`):

| Artifact | Magic / Layout | Purpose & Durability Contract |
| :--- | :--- | :--- |
| `LOCK` | Exclusive OS lock (`LockFileEx` / `flock`) | Acquired once in `Init`/`Open`; released only in `Close()` after all `raft.Node` workers exit. |
| `identity.bin` | `VDBRID01` (`52 + len(cluster) + len(node)`) | Binds `ClusterID`, `NodeID`, and `VoterSetDigest` (`SHA-256("VDBVOTERS-V1\x00" \|\| sorted voter IDs)`). Written temp -> `Sync` -> `Close` -> `RenameNoReplace` -> `SyncDir`. |
| `hardstate.bin` | `VDBRHS01` (`72 + len(votedFor)`) | Persists `(CurrentTerm, VotePresent, VotedFor)` bound to `IdentityDigest`. Same-term term regressions or vote changes/clears fail closed (`ERR_INVARIANT_VIOLATION`). Writes before sending `RequestVote` or returning `VoteGranted=true`. |
| `raft-manifest.bin` | `VDBRMF01` (`72` B fixed) | Points atomically to active log generation (`SelectedGeneration`), `BaseIndex`, `BaseTerm` (`0/0` in Phase 06; non-zero fails closed with `ERR_NOT_IMPLEMENTED`). |
| `raft-log-<20d>.bin` | `VDBRLG01` (`72` B hdr + `24+len(payload)+4` B records) | Record header uses identical layout to `wire.LogEntry` (`Index`, `Term`, `Kind`, `0`, `PayloadLen`), plus `CRC32-C` trailer over header+payload. Limits `MaxRepresentableLogIndex = MaxUint64 - 1`. |

- **Recovery Matrix (`Open` vs read-only `Verify`):**
  - Leftover `*.tmp.*` files are flagged (`LeftoverTempFileSeen=true`) and never auto-promoted.
  - Orphan `raft-log-<gen>.bin` files outside `SelectedGeneration` are reported and excluded; `RemoveUnreferencedGenerations` cleans them up safely post-install.
  - Incomplete torn tail records (short header/body/trailer at physical EOF) are truncated and directory-synced on `Open` (preserving clean prefix), whereas middle-of-file CRC errors, index discontinuities, term regressions, terms exceeding `HardState.CurrentTerm`, or invalid canonical `VDBC` user payloads fail closed (`ERR_CORRUPT`).
  - `ReplaceSuffix(conflictIndex, entries)` allocates `SelectedGeneration + 1`, writes prefix `[base+1..conflictIndex-1]` + suffix into temp file, `Sync`s, `RenameNoReplace`s to new log file, `SyncDir`s, writes & `Sync`s new manifest temp, `RenameReplace`s `raft-manifest.bin`, `SyncDir`s, switches file descriptor, and closes old generation handle.

---

## 4. Consensus Invariants, Section 9.3 Counterexample & Adversarial Audit Fixes

### 4.1 Section 9.3 Reachable Earlier-Term Counterexample (`TestP06CMT04ReachableOldTermCounterexample`)
Verified in [`go_test_raftsim.log`](../../artifacts/phase-06/20261222T014907Z-8384/go_test_raftsim.log):
- Drives `node-1 (A)`, `node-2 (B)`, `node-3 (C)` strictly via legal election timers and 1-entry `AppendEntries` to term 3 where entry `e` at `(index=2, term=1)` resides on majority `{A, C}` while remaining uncommitted (`CommitIndex=1`).
- **Branch 1 (`branch1_preserve_e_with_term3_noop`):** `A` elects in term 3, commits its term-3 no-op at index 3 (`CommitIndex=3`), indirectly committing `e` (`trace=ce188089a7e539c3`, `events=59`).
- **Branch 2 (`branch2_overwrite_e_in_term4`):** `A->C` replication for `[3@3]` is blocked and `A` is isolated; `B` (already holding term-2 no-op at `(index=2, term=2)`) starts term 4 and wins `{B, C}` because `(lastTerm=2) > (C's lastTerm=1)`, then replicates `(2,2)` and `(3,4)` onto `C`, legitimately overwriting uncommitted `e` (`trace=f0637811f78edda8`).
- **Negative Oracle Proof:** Mutating the checkpoint so `node-1` claims `CommitIndex=2` for old-term entry `(2, 1)` during term 3 triggers immediate oracle rejection: `oracle: leader node-1 committed index 2 from old term 1 in term 3 (P06-INV-15 violated!)`.

### 4.2 Adversarial Critic Audit Findings & Remediations
An internal security/concurrency review identified five edge cases, all resolved with dedicated regression tests verified in the canonical run:
1. **`[HIGH]` Outbound `rpcSem` saturation stalling peer replication (`internal/raft/node.go`):** Exhausting `rpcSem` previously returned without clearing `p.inflight`, stalling heartbeats/replication to that peer until step-down. **Fix:** Saturated RPCs are rejected back through `applyRPCResult(..., errOutboundRPCSaturated)` to clear `p.inflight` and arm `retryTimer`. **Test:** `TestNodeOutboundRPCSemSaturationRecovery` (`1.00s`, `PASS`).
2. **`[HIGH]` `Store.Close()` / `LOCK` release racing still-active `Node` workers on `Close(ctx)` timeout (`internal/raft/node.go`, `internal/server/consensus.go`):** Prior `Node.Close` set `n.closed = true` before waiting and `ConsensusRuntime.Shutdown` unconditionally closed `Store`. **Fix:** `Node.Close` uses `waitOnce` + `doneCh` so repeated/post-timeout calls continue blocking until `wg.Wait()` and `rpcWG.Wait()` complete; `ConsensusRuntime.Shutdown` skips `st.Close()` while `nodeClosed == false` and synchronizes `Node()`/`Store()` under `c.mu`. **Tests:** `TestNodeCloseTimeoutRetryAndAdmissionCancelNoWaiterLeak` (`0.22s`, `PASS`), `TestConsensusRuntimeShutdownTimeoutPreservesStoreLock` (`PASS`).
3. **`[MEDIUM]` Potential infinite mutex spin in `Store.nextTempPathLocked` (`internal/raftstore/store.go`):** Non-`IsNotExist` `Lstat` errors (e.g., `EACCES`/`EIO`) previously spun forever under `s.mu`. **Fix:** Fails fast on non-`IsNotExist` errors, caps probes at `4096`, and poisons `Store`. **Test:** `TestRaftStoreNextTempPathNonENOENTNoSpin` (`0.00s`, `PASS`).
4. **`[LOW]` Potential nil `snap.Consensus` dereference on startup (`cmd/verityd/consensus.go`):** Fallback to `rt.RecoveryReport().SelectedGeneration` when `snap.Consensus == nil`.
5. **`[LOW]` Admission cancel waiter leak in `Node.Propose` (`internal/raft/node.go`):** Shared `atomic.Bool` + late-reply control cleanup cancels registered waiters cleanly if `ctx` cancels mid-admission.

---

## 5. Phases 01–05 Re-Analysis & Alignment Check

Re-analyzing all earlier phases alongside Phase 06 delivery checked cross-phase compatibility, CLI truth-in-advertising, shared abstractions, traceability, and runner health:

| Area Re-Analyzed | Findings & Actions Taken | Verification Outcome |
| :--- | :--- | :--- |
| **Shared Durability Package (`internal/fsutil` & `internal/storage/journal`)** | Confirmed Phase 02/03/04 WAL storage now aliases `fsutil` cleanly with zero duplicated OS adapters and full Phase 02–04 semantics intact across `store_test.go`, `journal_test.go`, `journal_v2_test.go`, and `tests/txn_crash_test.go`. | `internal/storage/...` PASS (`11.484s`, `2.590s`, `1.078s`), `internal/transaction` PASS (`0.748s`), `go test -count=1 ./...` PASS |
| **CLI Capability Disclosure (`cmd/verityctl/main.go`, `cmd/veritycluster/main.go`)** | Found stale `"Phase 04"` / `"Phases 04-12"` and `"Phase 01"` usage/error strings and unnuanced `verityctl` capability text (`distributed-transport (Phase 05)` / `raft-consensus (Phase 06)`). Updated both binaries to disclose honestly that peer transport and consensus live in `verityd` (`Phases 05-06`) while distributed client RPCs & cluster launcher remain deferred (`Phases 07-12`), preserving substrings checked by `TestLocalCLICapabilitiesAndRegressions`. | `cmd/verityctl` PASS (`1.677s`), `cmd/verityd` PASS (`2.457s`), `TestCLISubprocess*` & `TestLocalCLI*` PASS inside `tests` (`136.413s`) |
| **Verification Scripts (`scripts/verify_phase_01.go`, `scripts/phase02..05`)** | Verified Phases 01–05 CLI smoke expectations (including `verityd capabilities --json` containing `"transport (transport-only)"`) and failure-propagation self-tests remain green alongside new `scripts/phase06` + `Makefile` targets. | `scripts/phase02..06` self-tests ALL PASS (`0.793s`, `0.884s`, `0.782s`, `0.944s`, `0.815s`) |
| **Requirements Registry & Docs (`docs/requirements.json`, `docs/testing.md`, `README.md`)** | Fixed JSON comma bug in `docs/requirements.json`, updated `docs/testing.md` with Phases 02–06 implemented layers, and updated `README.md` + `Makefile` (`verify-phase-06`, `verify-raft-scenarios`, `verify-raft-processes`). | `TestRequirementsRegistryConsistency` PASS (`1.302s` package total across all 417 requirements in Phases 01–06 + Phases 07–14) |
| **Remaining Pre-Phase-07 Gaps / Honest Deferrals** | `go test -race` and live Linux `ext4` POSIX runs (`flock`, `fsync(dirfd)`, `renameat2`, `SIGKILL`) are blocked only by host environment (`windows/amd64`, `CGO_ENABLED=0`). RSM/MVCC application (Phase 07), durable session dedup (Phase 08), strong reads (Phase 09), snapshots (Phase 10), compaction (Phase 11), and cluster launcher (Phase 12) remain intentionally deferred and fail closed. | Verified in `TestP06INT09`, `TestP05INT07`, `TestCLISubprocessUnsupported` |

---

## 6. Complete Verification Evidence (`run-20261222T014907Z-8384`)

### 6.1 Check Ledger (`35 PASS`, `0 FAIL`, `1 BLOCKED`)

| Check | Status | Duration | Command |
| :--- | :---: | ---: | :--- |
| `go_version` / `go_env` / `go_list_packages` / `go_list_modules` | **PASS** | 75 / 67 / 818 / 65 ms | `go version`, `go env ...`, `go list ./...`, `go list -m all` |
| `gofmt_check` | **PASS** | 161 ms | `gofmt -l .` (clean) |
| `go_vet` / `go_vet_linux_amd64` / `go_vet_linux_arm64` | **PASS** | 3,517 / 11,454 / 19,151 ms | `go vet ./...` (host, `linux/amd64`, `linux/arm64`) |
| `go_build_linux_386` / `go_build_darwin_amd64_pkg` | **PASS** | 4,295 / 1,702 ms | Cross-arch builds (`linux/386` full, `darwin/amd64` consensus pkgs) |
| `pkg_isolation_audit` | **PASS** | 529 ms | Production deps audit via `go list -f '{{.ImportPath}} {{.Deps}}'` |
| `build_verityd` / `verityctl` / `veritycluster` / `verityfixd` / `verityraftfixd` | **PASS** | 1,132–1,329 ms | All 5 executables built cleanly into disposable dir |
| `smoke_verityd_*` (`capabilities`, `config_check`, `consensus init/verify`, `serve` refused, `uninit run` refused) | **PASS** | 16–88 ms | Verified `consensus init` gen=1 `0.6.0-raft` / `CLEAN_EOF` verify / honest `ERR_NOT_IMPLEMENTED` & `ERR_NOT_FOUND` |
| `go_test_all` | **PASS** | 150,938 ms | `go test -count=1 ./...` (entire repository Phases 01–06) |
| `go_test_raftstore` / `go_test_raft` / `go_test_raftsim` | **PASS** | 3,064 / 4,789 / 3,074 ms | Explicit Phase 06 unit, store crash, live loopback & simulator oracle suites |
| `go_test_p06_processes` | **PASS** | 16,005 ms | `go test -v -count=1 ./tests -run TestP06` (`TestP06INT01..09, 11`) |
| `go_test_repeat_p06` | **PASS** | 8,480 ms | `go test -count=3 ./internal/fsutil ./internal/raftstore ./internal/raft ./internal/testkit/raftsim ./internal/server ./cmd/verityd` |
| `go_test_race` | **BLOCKED** | 49 ms | `go test -race -count=1 ./...` (`requires cgo` with `CGO_ENABLED=0`) |
| `go_test_cover_p06` / `go_tool_cover_func` | **PASS** | 8,847 / 337 ms | Combined Phase 06 packages statement coverage |
| `go_fuzz_raftstore_formats` / `wire_envelope` / `model_command` | **PASS** | 4,817 / 5,669 / 3,945 ms | Bounded fuzz smokes across Phases 01, 05, 06 decoders |
| `go_bench_p06_raftstore` / `go_bench_p06_raft` | **PASS** | 4,045 / 5,345 ms | OSFS durability, suffix rewrite scaling, CPU quorum commit, live 3-node loopback commit |

### 6.2 Statement Coverage, Fuzzing, Simulator Replay & Real Process Recovery Metrics
- **Statement Coverage (`go_test_cover_p06.log`, `go_tool_cover_func.log`):**
  - `veritydb/internal/raftstore`: **`78.5%`**
  - `veritydb/internal/raft`: **`85.2%`**
  - `veritydb/internal/testkit/raftsim`: **`82.5%`**
  - `veritydb/internal/server`: **`79.5%`**
  - `veritydb/internal/fsutil`: `0.0%` standalone (tested via downstream `storage`, `raftstore`, `server`, `tests`)
  - **Total Combined Phase 06 Packages:** **`76.0%`**
- **Bounded Fuzzing (8 workers, 0 failures):**
  - `FuzzRaftStoreFormats` (`3s`): `167,050` execs (`55,213/sec`), baseline `46` -> total `47` interesting inputs.
  - `FuzzDecodeEnvelope` (`2s`): `175,453` execs (`77,393/sec`), baseline `41` -> total `45` interesting inputs.
  - `FuzzDecodeCommand` (`2s`): `120,240` execs (`56,580/sec`), baseline `46` -> total `46` interesting inputs.
- **Deterministic Simulator (`go_test_raftsim.log`, `manifest.json -> scenario_runs`):**
  - `TestP06INT10GeneratedFaultSchedulesAndReplay`: **120 seeds** all invariant-clean and converged after recovery (`20,918` total events).
  - Canonical Replay (`seed=42`, `120` fault steps + `50` healed steps): `188` events, `max_committed=6`, `replay_match=true`, SHA-256 `bb26f393a4a85295a2f810fa5510a5b5dc6a4db62285a59e9ca24431be979aa3` ([`raftsim_seed42_trace.jsonl`](../../artifacts/phase-06/20261222T014907Z-8384/raftsim_seed42_trace.jsonl)).
- **Real Subprocess Failover Timing (`go_test_p06_processes.log` -> `TestP06INT05LeaderKilledAfterDiagnosticAcknowledgment`):**
  - `5` independent OS process leader-kill -> election -> new commit trials: `[241.0579ms, 285.957ms, 308.3108ms, 238.1984ms, 321.5747ms]` (`min=238.1984ms`, `median=285.957ms`, `max=321.5747ms`).

### 6.3 Benchmarks (`Intel(R) Core(TM) i5-10300H CPU @ 2.50GHz`, `windows/amd64`, `-benchtime=500ms`)

| Benchmark | Substrate / Scope | Iterations | Latency | Bytes / op | Allocs / op |
| :--- | :--- | ---: | ---: | ---: | ---: |
| `BenchmarkRaftStoreAppendSyncOSFS-8` | Real NTFS `WriteAll` + `FlushFileBuffers` (`Sync`) | 1,078 | `845,444 ns/op` | 3,442 B | 25 |
| `BenchmarkRaftStoreReplaceSuffixScaling/retained=10-8` | `ModeledFS` generation log rewrite (`N=10`) | 17,511 | `31,595 ns/op` | 23,536 B | 195 |
| `BenchmarkRaftStoreReplaceSuffixScaling/retained=500-8` | `ModeledFS` generation log rewrite (`N=500`) | 768 | `675,270 ns/op` | 492,820 B | 5,591 |
| `BenchmarkComputeMajorityCommit-8` | Pure CPU/memory quorum intersection scan | 4,666,114 | `125.4 ns/op` | 80 B | 3 |
| `BenchmarkLiveThreeNodeCommitSync-8` | Live 3-node loopback HTTP Raft quorum commit (`Sync`) | 346 | `1,864,744 ns/op` | 541,478 B | 803 |

### 6.4 Requirements Registry Breakdown (`docs/requirements.json`, `owning_phase == 6`)
- **`85` Phase 06 requirements total:** **`81` PASS**, **`4` BLOCKED** (`P06-DUR-02`, `P06-CMT-11`, `P06-INT-09`, `P06-INT-12` — exclusively because each includes `go_test_race` in its mapped verification set), **`0` FAIL**.

---

## 7. Honest Scope Limits & Handover Contract for Phase 07

1. **Linux Authoritative Execution Required Before `GO`:** Run `go test -race -count=1 ./...` and `go run ./scripts/phase06 --mode all` on a cgo-capable Linux host (`ext4` / POSIX `flock` / `fsync(dirfd)` / `SIGKILL`) to discharge the `4` blocked race/Linux parity items.
2. **No Log Compaction or Snapshots Yet:** `raftstore.Options` assumes `BaseIndex == 0, BaseTerm == 0` (`Open` fails closed with `ERR_NOT_IMPLEMENTED` on non-zero manifests), and `MethodInstallSnapshot` returns `StatusUnsupportedCapability`. Log prefixes grow monotonically (`DefaultMaxRetainedEntries=131072`, `DefaultMaxRetainedBytes=256 MiB`) until Phases 10–11.
3. **Exact Phase 07 Integration Seams (Replicated State Machine & Write Pipeline):**
   - Implement an ordered `raft.CommitConsumer` in the state-machine layer that accepts contiguous `(Incarnation, Index, Term, Kind, Payload, PayloadSHA256)` records from `raft.Node`'s decoupled `runConsumer` worker and calls `AckCommit`.
   - Entry index `1..N` includes `wire.EntryKindNoop` records (`Payload` empty) mixed with `wire.EntryKindUserTxn` canonical `VDBC` command payloads; Phase 07 must advance `AppliedIndex` deterministically across no-ops (no-op leaves MVCC state unchanged while advancing `AppliedIndex`) and execute `UserTxn` deterministically through Phase 04's pure `transaction.Evaluate` + `mvcc.Root.ApplyBatch` + durable commit-consumer state persistence without reusing Phase 04's standalone `local.wal`.
   - Replace the temporary `501 ERR_NOT_IMPLEMENTED` `/v1/transactions` handler and `503 STATE_MACHINE_NOT_IMPLEMENTED` `/health/ready` gate once quorum write submission (`Node.Propose`), `NOT_LEADER` / `LeaderHint` error translation (`UNKNOWN_OUTCOME` on step-down/timeout), and applied-prefix publication (`AppliedIndex` visibility separation from `CommitIndex`) are wired end-to-end.
