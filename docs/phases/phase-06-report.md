# VerityDB Phase 06 Report — Raft Consensus & Quorum Commitment

**Document ID:** `FTTDB-P06-REPORT-01`  
**Specification:** `FTTDB-P06-01` rev 1.0 (`FTTDB-MASTER-01` rev 1.0)  
**Active Protocol / Build ID:** `phase-06` / `0.6.0-raft`  
**Toolchain & Host:** `go1.27.1`, `windows/amd64`, `CGO_ENABLED=0`  
**Verified Clean Code Commit:** `5b7def0` (`feat(phase-05,phase-06): VerityDB peer transport, fault simulator, and Raft consensus`)  
**Canonical Phase 06 Evidence:** [`artifacts/phase-06/20261222T203428Z-36224/manifest.json`](../../artifacts/phase-06/20261222T203428Z-36224/manifest.json) (`SourceRevision`: `5b7def0`, `SourceSHA256`: `ef50243252648d61459565428a2b125f3b0d926dbe3692ac6aa78b6f7a8b5d79`, `DurationMS`: `229799`)  
**Clean Phase 05 Regression Run:** [`artifacts/phase-05/20261222T202947Z/manifest.json`](../../artifacts/phase-05/20261222T202947Z/manifest.json) (`27/28 PASS`, `0 FAIL`, `1 BLOCKED` on `go_test_race`)

---

## 1. Executive Gate Decision

| Gate Criterion | Outcome | Evidence Summary |
| :--- | :---: | :--- |
| Format, Vet & Cross-Arch Build | **PASS** | `gofmt -l .` clean; native `go vet ./...`, `linux/amd64` vet, `linux/arm64` vet, `linux/386` build, `darwin/amd64` pkg build PASS |
| Production Build-Graph Isolation | **PASS** | `pkg_isolation_audit` & `TestP06INT11` confirm zero imports of `storage*`, `transaction`, `testkit*`, `transport/sim`, or `testing` |
| Full Repository Regression & Phase 06 Suites | **PASS** | `go_test_all` (`147,528 ms`), `raftstore`, `raft`, `raftsim` (120 seeds + Section 9.3), `TestP06*` processes (`17.234s`), `3×` repeatability PASS |
| Bounded Fuzzing, Coverage & Benchmarks | **PASS** | `76.3%` combined statement coverage (non-cached `-count=1`); `FuzzRaftStoreFormats`, `FuzzDecodeEnvelope`, `FuzzDecodeCommand` (`0` fails); OSFS/ModeledFS/loopback benchmarks PASS |
| Authoritative Linux POSIX Runtime | **BLOCKED** | Non-Linux host (`windows/amd64`): live `flock`, `fsync(dirfd)`, `renameat2(RENAME_NOREPLACE)`, and POSIX `SIGKILL` recovery pending |
| Race Detector (`go test -race -count=1 ./...`) | **BLOCKED** | `CGO_ENABLED=0` and no `gcc` compiler on host ([`go_test_race.log`](../../artifacts/phase-06/20261222T203428Z-36224/go_test_race.log): `go: -race requires cgo; enable cgo by setting CGO_ENABLED=1`) |
| **Aggregate Phase 06 Decision** | **`NO-GO`** | **35/36 checks PASS, 0 FAIL, 1 BLOCKED** (`81/85` requirements PASS, `4/85` BLOCKED solely by `-race`/Linux host -> fail-closed `NO-GO`, exit `1`) |

VerityDB Phase 06 passes every build, static analysis, durability-ordering, deterministic oracle, live concurrent runtime, multi-process crash/partition, fuzzing, and cross-phase regression gate executable on Windows. Because `-race` (`cgo`/`gcc`) and authoritative Linux `ext4` POSIX runtime execution remain unverified on this Windows host, the admission gate is **honestly `NO-GO`** until verified on a cgo-capable Linux host.

---

## 2. Architecture, Build Isolation & Fixture Separation

```mermaid
flowchart TD
    CLI["cmd/verityd (consensus init | verify | run)"] --> SRV["internal/server (ConsensusRuntime + HTTP routes)"]
    SRV --> NODE["internal/raft (Node single-owner loop + bounded rpcSem=32 + runConsumer)"]
    SRV --> STORE["internal/raftstore (Store + format codecs + PlanReconciliation)"]
    SRV --> TX["internal/transport & httppeer (VDBRPC01 peer RPCs)"]
    NODE --> STORE
    NODE --> ENG["internal/raft (Engine + ComputeMajorityCommit)"]
    STORE --> FSU["internal/fsutil (OSFS Windows/Linux + LockHandle/File)"]
    ENG --> WIRE["internal/transport/wire (LogEntry, RequestVote, AppendEntries)"]

    SIM["internal/testkit/raftsim (RaftClusterSim + Independent RaftOracle)"] --> ENG
    SIM --> STORE
    SIM --> TK["internal/testkit (ModeledFS)"]
    FIX["internal/testkit/raftfix (CrashFS + LinkRelay + verityraftfixd)"] --> SRV
    FIX --> FSU
```

### Proof of Fixture Route & Package Isolation
- Production `verityd` mounts only peer routes (`/v1/peer/...` in `internal/transport/httppeer`) and client endpoints (`/health/live`, `/health/transport`, `/health/ready`, `/v1/status`, `/v1/transactions`, `/v1/read` in [`internal/server/client_api.go`](../../internal/server/client_api.go)):
  - `/v1/transactions` and `/v1/read` return **`501 ERR_NOT_IMPLEMENTED`** (or `400`/`405` on bad shape/method).
  - `/health/ready` returns **`503 STATE_MACHINE_NOT_IMPLEMENTED`**.
  - `/v1/status` publishes `mode="consensus-only"`, `cluster_write_ready=false`, `strong_read_ready=false`, and base-10 uint64 strings in `consensus`.
- Test-only proposal submission (`Node.Propose`), `CrashFS` failpoints (`before_log_sync_partial`, `after_log_sync`, etc.), and consumer pause/fail controls (`pause_consumer`, `fail_consumer`, `transcript`, `digest`) exist **only** inside [`internal/testkit/raftfix/cmd/verityraftfixd/main.go`](../../internal/testkit/raftfix/cmd/verityraftfixd/main.go) over local `stdin`/`stdout` JSON control lines.
- `pkg_isolation_audit` and `TestP06INT11BuildGraphIsolationAndRuntimeSecurity` prove `./cmd/verityd`, `./internal/server`, `./internal/transport/...`, `./internal/raft`, `./internal/raftstore`, and `./internal/fsutil` never depend on `internal/storage*`, `internal/transaction`, `internal/testkit*`, `internal/transport/sim`, or `testing`.

---

## 3. Binary Formats, Directory Ownership & Recovery Tables (`internal/raftstore`)

All binary integers are big-endian, reserved byte fields must be zero, every CRC is `CRC32-Castagnoli`, and every durable mutation uses atomic `WriteAll -> Sync -> Close -> RenameNoReplace/RenameReplace -> SyncDir` ordering.

### 3.1 File Inventory & Byte Layouts

| File | Constant / Size | Exact Byte Layout (`[start:end]`) |
| :--- | :--- | :--- |
| `LOCK` | `LockFileName` (`0` B advisory lock) | Held via `LockFileEx` (Windows) / `flock(LOCK_EX\|LOCK_NB)` (Linux) before inspecting or mutating state; closed only after `raft.Node.Close` finishes. |
| `identity.bin` | `VDBRID01` (`IdentityTotalBase = 52 + C + N`) | `[0:8]` `"VDBRID01"`, `[8:10]` `Version=1`, `[10:12]` `0`, `[12:14]` `ClusterLen=C`, `[14:16]` `NodeLen=N`, `[16:48]` `VoterSetDigest`, `[48:48+C]` `ClusterID`, `[48+C:48+C+N]` `NodeID`, `[48+C+N:52+C+N]` `CRC32C`. File SHA-256 = `IdentityDigest`. |
| `hardstate.bin` | `VDBRHS01` (`HardStateTotalBase = 72 + V`) | `[0:8]` `"VDBRHS01"`, `[8:10]` `Version=1`, `[10:12]` `0`, `[12:44]` `IdentityDigest`, `[44:52]` `CurrentTerm`, `[52]` `VotePresent (0\|1)`, `[53:60]` `0`, `[60:62]` `VoteLen=V`, `[62:68]` `0`, `[68:68+V]` `VotedFor`, `[68+V:72+V]` `CRC32C`. |
| `raft-manifest.bin` | `VDBRMF01` (`ManifestSize = 72`) | `[0:8]` `"VDBRMF01"`, `[8:10]` `Version=1`, `[10:12]` `0`, `[12:44]` `IdentityDigest`, `[44:52]` `SelectedGeneration (>=1)`, `[52:60]` `BaseIndex`, `[60:68]` `BaseTerm`, `[68:72]` `CRC32C`. |
| `raft-log-<20d>.bin` hdr | `VDBRLG01` (`LogHeaderSize = 72`) | `[0:8]` `"VDBRLG01"`, `[8:10]` `Version=1`, `[10:12]` `0`, `[12:44]` `IdentityDigest`, `[44:52]` `Generation`, `[52:60]` `BaseIndex`, `[60:68]` `BaseTerm`, `[68:72]` `CRC32C`. |
| `raft-log-<20d>.bin` rec | `RecordHeaderSize = 24 + P + 4` | `[0:8]` `Index (1..MaxUint64-1)`, `[8:16]` `Term`, `[16]` `Kind (Noop\|UserTxn)`, `[17:20]` `0`, `[20:24]` `PayloadLen=P`, `[24:24+P]` canonical payload (`0` B for `Noop`, canonical `VDBC` for `UserTxn`), `[24+P:28+P]` `CRC32C`. |

### 3.2 Directory Initialization & Ownership Procedure
1. `Init(dir, cfg, localNodeID, opts)` validates config & voter-set (`ValidateClusterConfig`), cleans path (`fsutil.CleanValidateDir`, rejecting blanks/NUL/drive-relative/root), refuses symlinks along target, creates dir (`Perm 0o700`), syncs parent dir on fresh creation, acquires `LOCK` exclusively, verifies directory contains no prior consensus/WAL state (nor `local.wal`), stages `raft-log-00000000000000000001.bin.tmp.*`, `raft-manifest.bin.tmp.*`, `hardstate.bin.tmp.*`, `identity.bin.tmp.*` with individual `Sync` + `Close` + `RenameNoReplace` + final `SyncDir`.
2. Any failure during `Init` keeps `identity.bin` absent until last (or leaves cleanly diagnosable non-initialized dir without false success). Subsequent `Init` on a populated directory fails closed (`ERR_ALREADY_EXISTS`). `Open` on an uninitialized directory fails closed (`ERR_NOT_FOUND`) without creating files.

### 3.3 Recovery State Transition Tables (`Open`, `Verify`, `ReplaceSuffix`)

| On-Disk Observation | `Verify` (Read-Only, `No LOCK Mutation`) | `Open` (Authoritative Runtime Startup) |
| :--- | :--- | :--- |
| Clean `VDBRID01` + `VDBRHS01` + `VDBRMF01` + `VDBRLG01` (`CLEAN_EOF`, `Base == 0/0`) | `Valid=true`, returns report (`ScanCleanEOF`), zero disk writes | Rebuilds in-memory entries, seeks `appendOffset = ValidEndOffset`, `Store` ready |
| Physical EOF cuts last record mid-header/body/trailer (`INCOMPLETE_TAIL`) | `Valid=false`, reports `ScanIncompleteTail` + `TruncatedTailBytes`, zero truncation | Truncates file to `ValidEndOffset`, calls `Sync()` + `SyncDir()`, proceeds cleanly |
| Mid-file CRC mismatch, non-zero reserved bits, index gap, term regression, `entry.Term > HardState.CurrentTerm`, or non-canonical `VDBC` (`CORRUPT`) | `Valid=false`, `ScanCorrupt` + `InvalidOffset`, fails closed | Fails closed (`ERR_CORRUPT`), refuses partial truncation or startup |
| Non-zero `BaseIndex` / `BaseTerm` in manifest or log header | Fails closed (`ERR_NOT_IMPLEMENTED`) | Fails closed (`ERR_NOT_IMPLEMENTED` — Phases 10–11 compaction) |
| Leftover `*.tmp.*` files (`LeftoverTempFileSeen=true`) or orphan `raft-log-<gen>.bin` | Reported cleanly in `RecoveryReport` (`OrphanGenerations`); never auto-promoted | Never auto-promotes `*.tmp.*`; opens `SelectedGeneration` exclusively |
| `ReplaceSuffix(conflictIndex, suffix)` | N/A | Writes `gen+1` log tmp -> `Sync` -> `RenameNoReplace` -> `SyncDir` -> writes manifest tmp -> `Sync` -> `RenameReplace` -> `SyncDir` -> swaps open handle -> closes old handle |

---

## 4. Consensus Safety Rationale, Counterexample & Critic Remediations

### 4.1 Why Five Mechanisms Are Strictly Jointly Necessary
1. **One-Vote Durability:** Without persisting `(CurrentTerm, VotedFor)` to `hardstate.bin` (via `Sync` + atomic `RenameReplace` + `SyncDir`) *before* sending `RequestVote` or returning `VoteGranted=true`, a node that crashes and restarts in the same term could vote for a second candidate, producing two leaders in one term (`P06-INV-03`, `P06-INV-04`, `TestP06ELC04`).
2. **Term-First Election Freshness (`IsCandidateLogAtLeastAsUpToDate`):** Comparing `(lastLogTerm, lastLogIndex)` lexicographically prevents an out-of-date voter from winning a majority and truncating committed entries held only on members of the prior quorum (`P06-INV-05`, `TestP06ELC02`).
3. **Predecessor Prefix Checking (`PrevLogIndex`, `PrevLogTerm`):** Before appending or replacing any suffix, a follower verifies exact `(PrevLogIndex, PrevLogTerm)` match, preventing holes and conflicting suffixes; any mismatch on already-committed or protected base indices fails closed (`ReconcileFailProtectedCommit`, `P06-INV-09..11`).
4. **Current-Term Quorum Commitment (`ComputeMajorityCommit`):** A leader may advance `CommitIndex` only to an index `N` stored in a quorum **where `TermAt(N) == CurrentTerm`**. Allowing direct commitment of an earlier-term entry present on a majority lets a higher-term leader legally overwrite it (Section 9.3 below).
5. **Volatile `CommitIndex` & `ConsumedIndex` Recovery (`P06-INT-06`):** `CommitIndex` and `ConsumedIndex` are *not* blindly read from an untrusted disk checkpoint or unconfirmed follower suffix; after full restart, nodes recover durable `(Term, VotedFor, Log)` at `CommitIndex=0, ConsumedIndex=0` and advance again only after current-term leadership re-establishes commit knowledge, rejecting any attempt to feed uncommitted entries to `CommitConsumer`.

### 4.2 Section 9.3 Reachable Counterexample & Leader-Kill-After-Ack Trace
- **`TestP06CMT04ReachableOldTermCounterexample`** ([`go_test_raftsim.log`](../../artifacts/phase-06/20261222T203428Z-36224/go_test_raftsim.log)):
  - Drives `node-1 (A)`, `node-2 (B)`, `node-3 (C)` via legal elections and `MaxEntriesPerBatch=1` to term 3 where entry `e` at `(index=2, term=1)` sits on majority `{A, C}` while `CommitIndex=1` and `B` holds `(index=2, term=2)`.
  - **Branch 1 (`branch1_preserve_e_with_term3_noop`):** `A` elects in term 3 and commits its term-3 no-op at index 3 (`CommitIndex=3`), indirectly committing `e` (`trace=ce188089a7e539c3`, `59` events).
  - **Branch 2 (`branch2_overwrite_e_in_term4`):** `[3@3]` from `A->C` is blocked and `A` isolated; `B` wins term 4 over `{B, C}` (`lastTerm 2 > 1`) and replicates `(2,2)` and `(3,4)` over `C`, legitimately overwriting uncommitted `e` (`trace=f0637811f78edda8`).
  - **Negative Oracle Proof:** Mutating `A`'s checkpoint to claim `CommitIndex=2` in term 3 is immediately rejected by independent `RaftOracle`: `oracle: leader node-1 committed index 2 from old term 1 in term 3 (P06-INV-15 violated!)`.
- **`TestP06INT05LeaderKilledAfterDiagnosticAcknowledgment`** ([`go_test_p06_processes.log`](../../artifacts/phase-06/20261222T203428Z-36224/go_test_p06_processes.log)):
  - Across `5` live OS subprocess trials (`verityraftfixd`), killing the leader immediately after committed diagnostic acknowledgment triggers successor election + catch-up + new committed entry preserving the prior acknowledged `CommandSHA256` in `[305.7524ms, 244.7812ms, 303.2457ms, 302.6766ms, 322.3774ms]` (`min=244.7812ms`, `median=303.2457ms`, `max=322.3774ms`).

### 4.3 Adversarial Critic Audit Fixes Applied
1. **`[HIGH]` Outbound `rpcSem` saturation stall ([`internal/raft/node.go`](../../internal/raft/node.go)):** Returning early when `rpcSem` (`32` max concurrent RPC goroutines) was full previously left `peerProgress.inflight == true` permanently. Fixed by routing saturated RPCs through shared `applyRPCResult(..., errOutboundRPCSaturated)` to clear `inflight` and arm `retryTimer`; verified by `TestNodeOutboundRPCSemSaturationRecovery` (`PASS`).
2. **`[HIGH]` Premature `Store.Close()` / `LOCK` release on `Close(ctx)` timeout ([`internal/raft/node.go`](../../internal/raft/node.go), [`internal/server/consensus.go`](../../internal/server/consensus.go)):** Replaced eager `n.closed` gating in `Node.Close` with `waitOnce` + `doneCh`; guarded `ConsensusRuntime.Shutdown` so `Store.Close()` only runs once `node.Close(ctx)` completes cleanly (`nodeClosed == true`), and synchronized `Node()`/`Store()` under `c.mu`. Verified by `TestNodeCloseTimeoutRetryAndAdmissionCancelNoWaiterLeak` and `TestConsensusRuntimeShutdownTimeoutPreservesStoreLock` (`PASS`).
3. **`[MEDIUM]` Unbounded `Lstat` error loop under `Store.mu` ([`internal/raftstore/store.go`](../../internal/raftstore/store.go)):** `nextTempPathLocked` now fails fast and poisons `Store` on non-`IsNotExist` `Lstat` errors (`4096`-probe ceiling). Verified by `TestRaftStoreNextTempPathNonENOENTNoSpin` (`PASS`).
4. **`[LOW]` CLI startup `snap.Consensus` nil guard ([`cmd/verityd/consensus.go`](../../cmd/verityd/consensus.go)):** Falls back to `rt.RecoveryReport().SelectedGeneration` when `snap.Consensus == nil`.
5. **`[LOW]` Proposal mid-admission cancel waiter leak ([`internal/raft/node.go`](../../internal/raft/node.go)):** Added shared `atomic.Bool` cancellation + late-reply cleanup to unregister waiters cleanly on `ctx.Done()`.

---

## 5. Phases 01–05 Re-Analysis & Cross-Phase Alignment

Re-verifying earlier phases against Phase 06 established:
1. **Shared OS Durability Layer (`internal/fsutil` & `internal/storage/journal`):** Phase 02/03/04 WAL adapters alias [`internal/fsutil`](../../internal/fsutil) cleanly without breaking Phase 02–04 behavior (`internal/storage/...` & `internal/transaction` pass in `go_test_all`; `tests/txn_crash_upgrade_test.go`, `tests/local_crash_test.go`, `tests/mvcc_crash_test.go` pass).
2. **Honest CLI Disclosure Alignment (`cmd/verityctl`, `cmd/veritycluster`):** Updated stale Phase 01/04/05 usage banners in [`cmd/verityctl/main.go`](../../cmd/verityctl/main.go) and [`cmd/veritycluster/main.go`](../../cmd/veritycluster/main.go) to reflect Phases 05–06 (`verityd transport`, `verityd consensus`) and Phase 07–12 deferrals while preserving all JSON schemas (`TestCLISubprocess*` and `TestLocalCLI*` pass). Phase 04 `verityctl local ...` commands and Phase 05 `VDBRPC01` wire grammar remain unchanged.
3. **Requirements Registry & Previous-Phase Verification Suites:** Fixed [`docs/requirements.json`](../../docs/requirements.json), updated [`docs/testing.md`](../../docs/testing.md) and [`README.md`](../../README.md), added `verify-phase-06`, `verify-raft-scenarios`, and `verify-raft-processes` to [`Makefile`](../../Makefile), verified `scripts/phase02..06` self-tests (`Test*VerifyRunnerFailurePropagation`) pass, and executed [`scripts/phase05/main.go`](../../scripts/phase05/main.go) on clean commit `5b7def0` (run [`20261222T202947Z`](../../artifacts/phase-05/20261222T202947Z/manifest.json): **`27/28` PASS**, `0` FAIL, `1` BLOCKED (`go_test_race`), `seed-1007` replay `5a807cc6fc024916bc4fa879ceedd422682f6dc3f58fb09c5c323028844c1902` PASS).

---

## 6. Disposable 3-Process Runbook & Reproducibility

### 6.1 Running 3 Normal `verityd consensus` Processes with Disposable Directories
Using a disposable temporary directory (e.g., `./tmp-cluster`) and distinct loopback addresses in a temporary `cluster.json`:
```sh
# 1. Validate static configuration (nonmutating)
go run ./cmd/verityd config check --file /tmp/cluster.json --node node-1 --json

# 2. Initialize all 3 disposable consensus directories explicitly
for n in node-1 node-2 node-3; do
  go run ./cmd/verityd consensus init --config /tmp/cluster.json --node "$n" --data-dir "/tmp/data/$n" --json
done

# 3. Verify clean read-only before launching
go run ./cmd/verityd consensus verify --config /tmp/cluster.json --node node-1 --data-dir /tmp/data/node-1 --json

# 4. Run each consensus-only node (cleanly stops on SIGTERM/SIGINT or stdin EOF when --stop-on-stdin-eof is set)
go run ./cmd/verityd consensus run --config /tmp/cluster.json --node node-1 --data-dir /tmp/data/node-1 --stop-on-stdin-eof --json
```

### 6.2 Inspecting Live Status & Terminating Fixture Children Safely
- **Client HTTP inspection:** Query `http://<client_addr>/v1/status` (returns JSON with `mode`, `consensus.role`, `current_term`, `commit_index`, `consumed_index`, `peers[]`) and `/health/ready` (`503 STATE_MACHINE_NOT_IMPLEMENTED` in Phase 06).
- **Test fixture (`verityraftfixd`):** Run `go run ./internal/testkit/raftfix/cmd/verityraftfixd -config <cfg> -node <id> -data-dir <dir>` and drive `status`, `propose`, `transcript`, `digest`, `pause_consumer`, `resume_consumer`, `fail_consumer`, `arm_crash`, or clean `{"id":N,"op":"shutdown"}` over `stdin`; closing `stdin` cleanly drains inflight workers and releases `LOCK` via `ConsensusRuntime.Shutdown`.
- **Reproducing deterministic scenarios & counterexample:**
  ```sh
  go test -v -count=1 ./internal/testkit/raftsim
  go test -v -count=1 ./internal/testkit/raftsim -run TestP06CMT04ReachableOldTermCounterexample
  go test -v -count=1 ./tests -run TestP06
  ```

---

## 7. Complete Verification Evidence (`5b7def0` / `run-20261222T203428Z-36224`)

### 7.1 Check Ledger (`35 PASS`, `0 FAIL`, `1 BLOCKED`)

| Check | Status | Duration | Command |
| :--- | :---: | ---: | :--- |
| `go_version` / `go_env` / `go_list_packages` / `go_list_modules` | **PASS** | 49 / 51 / 681 / 53 ms | `go version`, `go env ...`, `go list ./...`, `go list -m all` |
| `gofmt_check` | **PASS** | 194 ms | `gofmt -l .` (empty / clean) |
| `go_vet` / `go_vet_linux_amd64` / `go_vet_linux_arm64` | **PASS** | 722 / 653 / 2,753 ms | `go vet ./...` across host, `linux/amd64`, `linux/arm64` |
| `go_build_linux_386` / `go_build_darwin_amd64_pkg` | **PASS** | 1,904 / 1,040 ms | `linux/386` full build; `darwin/amd64` `fsutil`/`raftstore`/`raft` build |
| `pkg_isolation_audit` | **PASS** | 497 ms | Production `go list -f '{{.ImportPath}} {{.Deps}}'` boundary check |
| `build_verityd` / `verityctl` / `veritycluster` / `verityfixd` / `verityraftfixd` | **PASS** | 1,143–1,177 ms | All 5 binaries compiled to disposable temp dir |
| `smoke_verityd_*` (`capabilities`, `config_check`, `consensus init/verify`, `serve` refused, `uninit run` refused) | **PASS** | 16–93 ms | Verified CLI JSON outputs & fail-closed exit codes (`0` vs `1`) |
| `go_test_all` | **PASS** | 147,528 ms | `go test -count=1 ./...` (entire repository Phases 01–06) |
| `go_test_raftstore` / `go_test_raft` / `go_test_raftsim` | **PASS** | 2,961 / 4,234 / 3,225 ms | Explicit Phase 06 unit, crash-cut, live HTTP, and simulator suites |
| `go_test_p06_processes` | **PASS** | 18,526 ms | `go test -v -count=1 ./tests -run TestP06` (`TestP06INT01..09, 11`) |
| `go_test_repeat_p06` | **PASS** | 8,610 ms | `go test -count=3 ./internal/{fsutil,raftstore,raft,testkit/raftsim,server} ./cmd/verityd` |
| `go_test_race` | **BLOCKED** | 57 ms | `go test -race -count=1 ./...` (`go: -race requires cgo`) |
| `go_test_cover_p06` / `go_tool_cover_func` | **PASS** | 6,408 / 298 ms | `-count=1` non-cached statement coverage across Phase 06 packages |
| `go_fuzz_raftstore_formats` / `wire_envelope` / `model_command` | **PASS** | 5,416 / 3,788 / 3,857 ms | Bounded fuzz smokes across Phases 01, 05, 06 decoders |
| `go_bench_p06_raftstore` / `go_bench_p06_raft` | **PASS** | 4,570 / 5,423 ms | OSFS sync append, suffix rewrite scaling, CPU commit, 3-node loopback commit |

### 7.2 Coverage, Fuzzing, Simulator & Benchmark Measurements (`20261222T203428Z-36224`)
- **Statement Coverage (`go_test_cover_p06.log`, `go_tool_cover_func.log`, non-cached):**
  - `veritydb/internal/raftstore`: **`78.5%`** | `veritydb/internal/raft`: **`86.4%`** | `veritydb/internal/testkit/raftsim`: **`82.5%`** | `veritydb/internal/server`: **`78.6%`** | `veritydb/internal/fsutil`: `0.0%` standalone (covered via `raftstore`, `storage`, `server`, `tests`) | **Combined Total: `76.3%`**.
- **Bounded Fuzzing (`8` workers, `0` failures):**
  - `FuzzRaftStoreFormats` (`3s`): `179,123` execs (`59,681/sec`), corpus `50 -> 52`.
  - `FuzzDecodeEnvelope` (`2s`): `130,330` execs (`63,132/sec`), corpus `56 -> 57`.
  - `FuzzDecodeCommand` (`2s`): `144,387` execs (`68,285/sec`), corpus `46 -> 46`.
- **Simulator Determinism (`go_test_raftsim.log`, `manifest.json -> scenario_runs`):**
  - `120` adversarial fault seeds (`20,918` events) invariant-clean and converged after recovery.
  - Exact Replay (`seed=42`, `120` fault steps + `50` healed steps): `188` events, `max_committed=6`, `replay_match=true`, SHA-256 `bb26f393a4a85295a2f810fa5510a5b5dc6a4db62285a59e9ca24431be979aa3` ([`raftsim_seed42_trace.jsonl`](../../artifacts/phase-06/20261222T203428Z-36224/raftsim_seed42_trace.jsonl)).
- **Benchmarks (`Intel(R) Core(TM) i5-10300H CPU @ 2.50GHz`, `windows/amd64`, `-benchtime=500ms`):**

| Benchmark | Substrate / Scope | Iterations | Latency | Bytes / op | Allocs / op |
| :--- | :--- | ---: | ---: | ---: | ---: |
| `BenchmarkRaftStoreAppendSyncOSFS-8` | Real NTFS `WriteAll` + `FlushFileBuffers` (`Sync`) | 960 | `1,014,107 ns/op` | 3,457 B | 25 |
| `BenchmarkRaftStoreReplaceSuffixScaling/retained=10-8` | `ModeledFS` generation log rewrite (`N=10`) | 16,652 | `31,184 ns/op` | 23,790 B | 195 |
| `BenchmarkRaftStoreReplaceSuffixScaling/retained=500-8` | `ModeledFS` generation log rewrite (`N=500`) | 1,219 | `651,074 ns/op` | 493,186 B | 5,591 |
| `BenchmarkComputeMajorityCommit-8` | Pure CPU quorum intersection scan | 4,522,574 | `128.7 ns/op` | 80 B | 3 |
| `BenchmarkLiveThreeNodeCommitSync-8` | Live 3-node loopback HTTP Raft quorum commit | 344 | `1,881,138 ns/op` | 541,755 B | 802 |

### 7.3 Complete Phase 06 Requirements Traceability Matrix (`85` IDs: `81` `PASS`, `4` `BLOCKED`)

#### Parent & Protocol Invariants (`RAFT-01..03`, `P06-INV-01..24`)
| ID | Status | Verification Tests |
| :--- | :---: | :--- |
| `RAFT-01` | **PASS** | `TestP06DUR04HardStateTransitionsAndIllegalVoteChanges`, `TestP06DUR05HardStateReplacementCrashCuts`, `TestP06ELC04PersistedVoteAfterProcessCrash`, `TestP06ELC05CandidateCrashAfterSelfVote`, `TestP06ELC08HigherTermFromRequestWithNoLogMatch`, `TestP06ELC09HigherTermFromLateCorrelatedResponse` |
| `RAFT-02` | **PASS** | `TestP06DUR08SuffixGenerationReplacement`, `TestP06DUR09GenerationReplacementCrashMatrix`, `TestP06APP02MissingPredecessorAndConflictHints`, `TestP06APP05FirstGenuineConflictAndSuffixReplacement`, `TestP06APP06SameTermIndexWithDifferentBytes`, `TestP06APP07ProtectedPrefixOverwriteRefusal` |
| `RAFT-03` | **PASS** | `TestP06ELC11ExactlyOneLeadershipNoopAndExhaustion`, `TestP06CMT01SelfOnlyDurabilityIsNotQuorum`, `TestP06CMT03ExactQuorumArithmeticAndCurrentTermPredicate`, `TestP06CMT04ReachableOldTermCounterexample`, `TestP06CMT10LeaderCompletenessThroughRepeatedElections`, `TestP06INT05LeaderKilledAfterDiagnosticAcknowledgment` |
| `P06-INV-01` | **PASS** | `TestP06DUR01ExplicitGenesisAndIdentity`, `TestP06ELC01GenesisElectionAndDistinctGrants`, `TestP06CMT01SelfOnlyDurabilityIsNotQuorum`, `TestP06CMT03ExactQuorumArithmeticAndCurrentTermPredicate` |
| `P06-INV-02` | **PASS** | `TestP06DUR04HardStateTransitionsAndIllegalVoteChanges`, `TestP06ELC11ExactlyOneLeadershipNoopAndExhaustion`, `TestP06INT10GeneratedFaultSchedulesAndReplay` |
| `P06-INV-03` | **PASS** | `TestP06DUR04HardStateTransitionsAndIllegalVoteChanges`, `TestP06ELC03OneVotePerTermAndDuplicateGrants`, `TestP06ELC04PersistedVoteAfterProcessCrash` |
| `P06-INV-04` | **PASS** | `TestP06ELC12GeneratedElectionSafety`, `TestP06INT10GeneratedFaultSchedulesAndReplay` |
| `P06-INV-05` | **PASS** | `TestP06ELC02VoteFreshnessMatrix`, `TestP06CMT10LeaderCompletenessThroughRepeatedElections` |
| `P06-INV-06` | **PASS** | `TestP06ELC08HigherTermFromRequestWithNoLogMatch`, `TestP06ELC09HigherTermFromLateCorrelatedResponse` |
| `P06-INV-07` | **PASS** | `TestNodeLifecycleElectionProposeAndProbe`, `TestNodeSlowAndFailingConsumerIsolation` |
| `P06-INV-08` | **PASS** | `TestP06DUR06OrdinaryAppendAndRestart`, `TestP06DUR11LogicalIndexTermAndCapacityArithmetic` |
| `P06-INV-09` | **PASS** | `TestP06APP06SameTermIndexWithDifferentBytes`, `TestP06INT10GeneratedFaultSchedulesAndReplay` |
| `P06-INV-10` | **PASS** | `TestP06APP04HeartbeatAndShortMatchingBatchPreserveTail`, `TestP06APP05FirstGenuineConflictAndSuffixReplacement` |
| `P06-INV-11` | **PASS** | `TestP06APP07ProtectedPrefixOverwriteRefusal`, `TestP06CMT10LeaderCompletenessThroughRepeatedElections` |
| `P06-INV-12` | **PASS** | `TestP06APP01GenesisAndOrdinaryDurableAppend`, `TestP06CMT06And07MonotoneMatchAndExactValidation` |
| `P06-INV-13` | **PASS** | `TestP06DUR05HardStateReplacementCrashCuts`, `TestP06DUR08SuffixGenerationReplacement`, `TestP06DUR09GenerationReplacementCrashMatrix` |
| `P06-INV-14` | **PASS** | `TestP06CMT06And07MonotoneMatchAndExactValidation`, `TestP06CMT08BacktrackingAndAcceleratedHintBounds` |
| `P06-INV-15` | **PASS** | `TestP06CMT03ExactQuorumArithmeticAndCurrentTermPredicate`, `TestP06CMT04ReachableOldTermCounterexample` |
| `P06-INV-16` | **PASS** | `TestP06APP08BoundedFollowerCommitKnowledge`, `TestP06CMT11And12TranscriptWaitersAndTokens` |
| `P06-INV-17` | **PASS** | `TestP06CMT10LeaderCompletenessThroughRepeatedElections`, `TestP06INT04MajorityStoredReplyLostLeaderCrash` |
| `P06-INV-18` | **PASS** | `TestP06INT09ConsumerOrderFailuresAndRestartFencing`, `TestNodeSlowAndFailingConsumerIsolation` |
| `P06-INV-19` | **PASS** | `TestP06INT06RestartAllAndReacquireCommitKnowledge` |
| `P06-INV-20` | **PASS** | `TestP06ELC11ExactlyOneLeadershipNoopAndExhaustion` |
| `P06-INV-21` | **PASS** | `TestP06CMT11And12TranscriptWaitersAndTokens`, `TestNodeCancelProposalWithoutDeletingLog` |
| `P06-INV-22` | **PASS** | `TestP06APP10WireBoundsAndMalformedEntryIsolation`, `TestP06CMT09BatchSizingAndCatchUpFairness` |
| `P06-INV-23` | **PASS** | `TestConsensusRuntimeLifecycleRollbackAndTruthfulAPI`, `TestP06INT11BuildGraphIsolationAndRuntimeSecurity` |
| `P06-INV-24` | **PASS** | `TestP06DUR02ExclusiveDirectoryOwnership`, `TestP06DUR10IOFaultsAndFailClosedState`, `TestP06DUR12CrossFileConsistencyAndLossDetection` |

#### Durability, Election, AppendEntries, Commitment & Integration Catalog (`P06-DUR/ELC/APP/CMT/INT`)
| Range / IDs | Status & Mapped Verification Tests |
| :--- | :--- |
| `P06-DUR-01..12` | **`11 PASS`**, **`1 BLOCKED` (`P06-DUR-02` includes `go_test_race`)**: `TestP06DUR01ExplicitGenesisAndIdentity`, `TestP06DUR02ExclusiveDirectoryOwnership` (*BLOCKED `-race`*), `TestP06DUR03BinaryGoldenFormatsAndExactBounds`, `TestP06DUR04HardStateTransitionsAndIllegalVoteChanges`, `TestP06DUR05HardStateReplacementCrashCuts`, `TestP06DUR06OrdinaryAppendAndRestart`, `TestP06DUR07TornAppendTailVersusCompleteCorruption` + `FuzzRaftStoreFormats`, `TestP06DUR08SuffixGenerationReplacement`, `TestP06DUR09GenerationReplacementCrashMatrix`, `TestP06DUR10IOFaultsAndFailClosedState`, `TestP06DUR11LogicalIndexTermAndCapacityArithmetic`, `TestP06DUR12CrossFileConsistencyAndLossDetection`. *(Plus critic regression `TestRaftStoreNextTempPathNonENOENTNoSpin`.)* |
| `P06-ELC-01..12` | **`12 PASS`**: `TestP06ELC01GenesisElectionAndDistinctGrants`, `TestP06ELC02VoteFreshnessMatrix`, `TestP06ELC03OneVotePerTermAndDuplicateGrants`, `TestP06ELC04PersistedVoteAfterProcessCrash`, `TestP06ELC05CandidateCrashAfterSelfVote`, `TestP06ELC06SplitVoteAndEventualProgress`, `TestP06ELC07StaleTimerGenerationAndDeniedVoteTimeout`, `TestP06ELC08HigherTermFromRequestWithNoLogMatch`, `TestP06ELC09HigherTermFromLateCorrelatedResponse`, `TestP06ELC10OldGrantsAndRoleTransition`, `TestP06ELC11ExactlyOneLeadershipNoopAndExhaustion`, `TestP06ELC12GeneratedElectionSafety`. |
| `P06-APP-01..10` | **`10 PASS`**: `TestP06APP01GenesisAndOrdinaryDurableAppend`, `TestP06APP02MissingPredecessorAndConflictHints`, `TestP06APP03OverlappingPrefixAndAppendMissingSuffix`, `TestP06APP04HeartbeatAndShortMatchingBatchPreserveTail`, `TestP06APP05FirstGenuineConflictAndSuffixReplacement`, `TestP06APP06SameTermIndexWithDifferentBytes`, `TestP06APP07ProtectedPrefixOverwriteRefusal`, `TestP06APP08BoundedFollowerCommitKnowledge`, `TestP06APP09TermRejectionCancellationAndPersistenceFailure`, `TestP06APP10WireBoundsAndMalformedEntryIsolation`. |
| `P06-CMT-01..12` | **`11 PASS`**, **`1 BLOCKED` (`P06-CMT-11` includes `go_test_race`)**: `TestP06CMT01SelfOnlyDurabilityIsNotQuorum`, `TestP06CMT02MajorityOfTwoWithOneFailedFollower`, `TestP06CMT03ExactQuorumArithmeticAndCurrentTermPredicate`, `TestP06CMT04ReachableOldTermCounterexample`, `TestP06CMT05StaleSuccessesAfterLeadershipChange`, `TestP06CMT06And07MonotoneMatchAndExactValidation`, `TestP06CMT08BacktrackingAndAcceleratedHintBounds`, `TestP06CMT09BatchSizingAndCatchUpFairness`, `TestP06CMT10LeaderCompletenessThroughRepeatedElections`, `TestP06CMT11And12TranscriptWaitersAndTokens` (*BLOCKED `-race` on `P06-CMT-11`*), `TestP06CMT11And12TranscriptWaitersAndTokens` + `TestNodeCancelProposalWithoutDeletingLog` (`P06-CMT-12`). |
| `P06-INT-01..12` | **`10 PASS`**, **`2 BLOCKED` (`P06-INT-09`, `P06-INT-12` include `go_test_race`)**: `TestP06INT01RealThreeProcessElectionAndDurableProgress`, `TestP06INT02AbruptFollowerCrashBeforeAndAfterAppendSync`, `TestP06INT03LeaderFailureBeforeDurableMajority`, `TestP06INT04MajorityStoredReplyLostLeaderCrash`, `TestP06INT05LeaderKilledAfterDiagnosticAcknowledgment`, `TestP06INT06RestartAllAndReacquireCommitKnowledge`, `TestP06INT07IsolatedOldLeaderAndAsymmetricConnectivity`, `TestP06INT08NoMajorityRefusalAndLaterRecovery`, `TestP06INT09ConsumerOrderFailuresAndRestartFencing` + `TestNodeSlowAndFailingConsumerIsolation` (*BLOCKED `-race`*), `TestP06INT10GeneratedFaultSchedulesAndReplay`, `TestP06INT11BuildGraphIsolationAndRuntimeSecurity` + `TestConsensusRuntimeLifecycleRollbackAndTruthfulAPI` + `TestVeritydConsensusCLIInitVerifyAndRunFailure` + `TestNodeLifecycleElectionProposeAndProbe`, `scripts/phase06/main.go` + `TestPhase06VerifyRunnerFailurePropagation` + `TestRequirementsRegistryConsistency` (*BLOCKED `-race` / non-Linux host*). |

---

## 8. Phase 07 Handover Contract, Risks & `NO-GO` Repair Plan

### 8.1 Exact Handover Interfaces & Threading Model (`internal/raft`, `internal/server`)
- **Runtime Construction & Lifecycle ([`internal/server/consensus.go`](../../internal/server/consensus.go), [`internal/raft/node.go`](../../internal/raft/node.go)):**
  - `server.NewConsensusRuntime(cfg config.ClusterConfig, localNodeID string, opts ConsensusOptions) (*ConsensusRuntime, error)` -> `Start() error` -> `Shutdown(ctx context.Context) error` / `Close() error`.
  - Pass a Phase 07 MVCC consumer via `ConsensusOptions.Consumer` (replacing `raft.NewTranscriptConsumer()`). `Node.Close(ctx)` waits unconditionally on `n.wg.Wait()` (`runOwner` + `runConsumer`) and `n.rpcWG.Wait()` before `ConsensusRuntime.Shutdown` calls `Store.Close()`.
- **Proposal Admission & Waiter Correlation (`internal/raft/node.go`, `internal/raft/types.go`):**
  - `(*Node).Propose(ctx context.Context, cmdBytes []byte, wait bool) (ProposalResult, error)`
  - Returns `ProposalToken{Incarnation, Term, Index, CommandSHA256}` and `ProposalResult{Token, Outcome, Err}` where `Outcome` is `ProposalCommitted` (`"COMMITTED_LOG_ENTRY"`), `ProposalUnknown` (`"UNKNOWN_OUTCOME"`), or `ProposalRejected` (`"REJECTED"`).
  - *Phase 07 obligation:* A committed diagnostic log entry is **not** yet applied KV state; Phase 07 must additionally correlate waiter resolution with `AppliedIndex >= token.Index` and terminal MVCC outcome (without duplicating Phase 08 session dedup).
- **Decoupled Ordered Commit Feed (`internal/raft/consumer.go`, `internal/raft/engine.go`, `internal/raft/node.go`):**
  - Interface: `CommitConsumer` (`ConsumeCommitted(rec CommitRecord) error`).
  - Record: `CommitRecord{Incarnation, Index, Term, Kind wire.EntryKind, Payload []byte, PayloadSHA256 [32]byte}` where `Payload` is an independent `bytes.Clone` copy (`nil` when `Kind == wire.EntryKindNoop`).
  - **Callback threading & error fencing:** `runConsumer` runs in its own goroutine **strictly outside** `runOwner`, pulling `(*Engine).PopNextCommitRecord()` (contiguous index `consumedIndex + 1 <= commitIndex`), calling `ConsumeCommitted(rec)`, and reporting the error back via `(*Engine).AckCommit(now, incarnation, index, term, digest, err)`. Returning `err != nil` sets `ConsumerFailed=true`, halts further offers (`PopNextCommitRecord` returns `false`), and preserves `ConsumedIndex` without blocking Raft heartbeats or elections.
- **Status, Errors & Boundary Guards:**
  - `(*Node).Status(ctx) (EngineStatus, error)` and `ConsensusRuntime.StatusSnapshot()` expose `Role`, `CurrentTerm`, `LeaderHint`, `LeaderHintTerm`, `CommitIndex`, `ConsumedIndex`, `CurrentTermEntryCommitted`, `ConsumerFailed`, and `Healthy`.
  - Phase 04's `local.wal` (`internal/storage`) must **not** independently journal replicated commands; the Raft log generation files remain the sole distributed WAL.

### 8.2 Known Unresolved Risks & Concrete `NO-GO` Repair Plan
1. **Uncompacted Log & Full Suffix Rewrite Scaling:** Because snapshots (`MethodInstallSnapshot`, Phase 10) and log truncation (Phase 11) are disabled (`BaseIndex == 0`), retained entries grow toward `DefaultMaxRetainedEntries=131072` / `DefaultMaxRetainedBytes=256 MiB`, and `ReplaceSuffix` scales linearly with retained prefix size (`651,074 ns` at `500` entries). **Mitigation:** Phases 10–11 add verified snapshots and bounded prefix compaction.
2. **Synchronous `ConsumeCommitted(rec)` Without `context.Context`:** Because `CommitConsumer.ConsumeCommitted` has no cancellation context, a blocked consumer stalls `Node.Close(ctx)` until `ConsumeCommitted` returns. **Handling:** `Node.Close` and `ConsensusRuntime.Shutdown` keep `Store.Close()` / `LOCK` held on timeout cleanly rather than racing; Phase 07's non-blocking/bounded apply engine must return promptly on shutdown.
3. **`NO-GO` Repair Plan (Promoting Phase 06 to `GO`):**
   - Check out clean commit `5b7def0` (or the final docs commit) on a cgo-capable Linux (`ext4`) host with `gcc` installed.
   - Run `go test -race -count=1 ./...` and `go run ./scripts/phase06 --mode all`.
   - Fix any Linux POSIX or `-race` finding if triggered, re-run until exit `0` (`Final Decision: GO`), update this report with the Linux manifest path, and tag the baseline before beginning Phase 07.
