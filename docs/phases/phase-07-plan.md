# VerityDB Phase 07 Execution Plan — Replicated Transactional State Machine

**Document ID:** `FTTDB-P07-PLAN-01`  
**Specification:** `FTTDB-P07-01` rev 1.0 (`FTTDB-MASTER-01` rev 1.0, `FTTDB-P01-01`..`FTTDB-P06-01`)  
**Baseline Git Revision:** `5b03aaa797e960c8c67fc68f5b3d541efee39d2a` (`main`, clean working tree)  
**Target Protocol / Build Identifiers:** `phase-07` / `0.7.0-rsm` (migrating from `phase-06` / `0.6.0-raft`)  

---

## 1. Baseline Environment, Prior Reports & Verification Gate

### 1.1 Host & Target Runtime Platforms
- **Windows Host (`d:\projects\pyscript`):** `go1.27.1`, `windows/amd64`, `CGO_ENABLED=0` (NTFS; no Windows `gcc`, so `-race` stays explicitly deferred to WSL2 Linux).
- **WSL2 Ubuntu Linux (`~/pyscript`):** `go1.27.1`, `linux/amd64`, `gcc (Ubuntu 15.2.0-16ubuntu1) 15.2.0`, `CGO_ENABLED=1`, `ext4` POSIX filesystem (`flock(LOCK_EX|LOCK_NB)`, `fsync(dirfd)`, `renameat2`, `SIGKILL`). Verified synced at `5b03aaa` (`git status` clean).
- **Go Module & Dependencies (`go.mod`):** `module veritydb`, `go 1.27.1`, zero external dependencies (Go standard library only).

### 1.2 Prior Milestone Statuses
| Phase | Report | Verification Summary on Predecessor Baseline |
| :--- | :--- | :--- |
| **Phase 01** | [`phase-01-report.md`](phase-01-report.md) | Model/VDBC codec/config/CLIs implemented (`16/17 PASS` on Windows, `-race` `BLOCKED` on Windows). |
| **Phase 02** | [`phase-02-report.md`](phase-02-report.md) | Durable `VDBLOC01`/`VL01` local WAL (`20/21 PASS` on Windows, Linux/`-race` `BLOCKED` there). |
| **Phase 03** | [`phase-03-report.md`](phase-03-report.md) | Pure `mvcc.Root`, `ReadView`, `VDB-HISTORY-01` (`25/26 PASS` on Windows, Linux/`-race` `BLOCKED` there). |
| **Phase 04** | [`phase-04-report.md`](phase-04-report.md) | Deterministic `transaction.Prepare`, `VDBLOC02`/`VL02`, `UpgradeLocal` (`37` non-race checks `PASS` on Windows). |
| **Phase 05** | [`phase-05-report.md`](phase-05-report.md) | `VDBRPC01` HTTP peer transport, `sim`, `verityfixd` (`27/28 PASS`, `77/81` reqs `PASS` on `5b7def0` Windows; `-race` `BLOCKED` on Windows). |
| **Phase 06** | [`phase-06-report.md`](phase-06-report.md) | **Authoritative `Final Decision: GO`** on WSL2 Linux `ext4` + `CGO_ENABLED=1` (`20261223T022057Z-48122` on `dea12af`: **`36/36 PASS`**, **`85/85` reqs `PASS`**, `go test -race -count=1 ./...` **`0` races**, `authoritative_linux_verified: true`). Phase 07 admission prerequisite cleared. |

### 1.3 Live Baseline Test Runs Executed on `5b03aaa`
Executed prior to any code edit:
1. Full repository + subprocess regression (`go test -count=1 ./pkg/... ./internal/storage/... ./internal/transaction/... ./internal/transport/... ./internal/raftstore ./internal/raft ./internal/testkit/raftsim ./internal/server ./cmd/...` and `go test -count=1 ./tests -run "TestLocal|TestTxnCrash|TestCLISubprocess|TestP05|TestP06"`): **exit `0`** (`2m30s` total; `tests` `131.075s`, `transaction` `0.666s`, `storage` `13.403s`, `mvcc` `1.260s`, `transport` `1.272s`, `wire` `2.813s`, `raftstore` `7.544s`, `raft` `6.451s`, `raftsim` `6.896s`, `server` `4.023s`).
2. Targeted Phase 04 evaluator & transaction crash/concurrency tests (`go test -v -count=1 ./internal/transaction` `0.487s`; `go test -v -count=1 ./internal/storage -run "TestTxn"` `1.411s`; `go test -count=1 ./tests -run "TestTxnCrash|TestLocalCrash|TestLocalCLI"` `18.271s`): all **exit `0`**.
3. Targeted Phase 05 codec/framing tests (`go test -v -count=1 ./internal/transport/wire -run "TestP05FRM"` `0.787s`): **exit `0`**.
4. Targeted Phase 06 durable votes, generation replacement, committed-only feed, and Section 9.3 counterexample (`go test -v -count=1 ./internal/raftstore -run "TestP06DUR0(4|5|8|9)"` `0.891s`; `go test -v -count=1 ./internal/raft -run "TestNode|TestP06(ELC04|CMT11)"` `2.768s`; `go test -v -count=1 ./internal/testkit/raftsim -run "TestP06CMT04"` `0.609s`): all **exit `0`**.

---

## 2. Existing Code Contracts, Ownership Rules & Refactoring Seams

### 2.1 Observed Relevant Source Paths & Signatures
- **`pkg/protocol/protocol.go`**: `PhaseIdentifier`, `BuildVersion`, `Uint64String`, `Int64String`, `FailureDetailDTO`, `TxnResultDTO`, `ErrorEnvelope`, `ErrorEnvelopeFrom`, `Capabilities`.
- **`internal/model/{errors,types,command,codec}.go`**: `ErrorCode` (25 codes), `ErrorCategory` (14 categories), `BusinessResultCode` (`OK`, `ASSERTION_FAILED`, `KEY_ABSENT`, `INVALID_INTEGER`, `INTEGER_OVERFLOW`), `Limits` (`MaxKeyBytes=1024`, `MaxValueBytes=65536`, `MaxAssertions=128`, `MaxMutations=128`, `MaxCommandBytes=1048576`, `MaxReadBatchKeys=256`), `UserCommand`, `ValidateUserCommand`, `EncodeUserCommand`, `DecodeUserCommand`, `CommandFingerprint`, `NewTransferCommand`.
- **`internal/storage/mvcc/root.go`**: Pure immutable `Root`, `Builder`, `ApplyBatch(expectedNextVersion, ops)`, `LookupLatest`, `LookupAt`, `SnapshotAt`, `HistoryStatsAt`, `VisitHistoryAt`, `appendIsolated` (zero imports beyond `internal/model` + stdlib).
- **`internal/transaction/transaction.go`**: Pure deterministic `Evaluate`, `Prepare(base *mvcc.Root, next uint64, cmd model.UserCommand, limits model.Limits) (Prepared, error)`, `ApplyToBuilder`, `TerminalResult`, `FailureDetail` (zero disk/sync/mutex imports; imports only `internal/model` & `internal/storage/mvcc`).
- **`internal/storage/{store.go,view.go,export.go,upgrade.go}`**: `LocalStore` (`writeMu` held across `Prepare` + `local.wal` `Sync()` + `stateMu.Lock()` swap). **`ReadView`, `VersionedItem`, `BatchRead`, `VDB-DIAG-01`, and `VDB-HISTORY-01` currently live inside `internal/storage` alongside `LocalStore`/`local.wal`.**
- **`internal/raft/{types.go,engine.go,node.go,consumer.go,quorum.go}`**:
  - `Engine` is lock-free single-owner state machine driven by `Node.runOwner` (or `RaftClusterSim`).
  - `PopNextCommitRecord() (CommitRecord, bool)` enforces single outstanding delivery (`consumedIndex < commitIndex`, `consumerInflightIdx == 0`).
  - `AckCommit(now, incarnation, index, term, digest, consumeErr)` verifies identity and advances `consumedIndex`.
  - **Gap:** `Engine.Propose` + `resolveWaitersOnCommitLocked` currently resolve waiters upon `CommitIndex >= tok.Index` *before* application, and `Engine` has no leader-noop-applied readiness tracking or pinned local-read recovery target.
  - **Gap:** `Node.Propose` `ctx.Done()` vs `ownerRuntime.handleProposal` uses an `atomic.Bool` instead of mutex-serialized `QUEUED -> REJECTED_BEFORE_ADMISSION | ADMISSION_STARTED`, and does not track a 32 MiB ingress byte budget or configurable `MaxPendingWaiters=64`.
- **`internal/server/{client_api.go,consensus.go,runtime.go}`**:
  - `ConsensusRuntime` owns `raftstore.Store`, `raft.Node`, `TransportRuntime`, and enforces `Store.Close()` only after `node.Close(ctx)` succeeds (`c.nodeClosed`).
  - **Gaps:** `ClientHandler` hardcodes `"transport-only"` on `/health/live` & `/health/transport-ready`, returns `503` on `/health/ready`, and rejects `/v1/transactions` & `/v1/read` with `501`; `TransportRuntime.clientSrv.WriteTimeout` defaults to `AttemptTimeout()+2s` (`2.25s`) and `MaxAdmittedClientReq = 8`.
- **`cmd/{verityd,verityctl,veritycluster}/`**:
  - `verityd` implements `transport` and `consensus <init|verify|run>`, while refusing `serve|start|status`.
  - `verityctl` implements `local ...` (including `parseStrictTxnJSON` in `cmd/verityctl/txn.go`) while refusing cluster ops.

### 2.2 Planned Package & Ownership Architecture
```text
  cmd/verityd (serve | consensus init/verify/run | transport)
  cmd/verityctl (client txn/transfer/read/status | local ... | model ...)
        |                                       |
        v                                       v
  internal/server (ClientHandler, API,     internal/storage (LocalStore + local.wal)
    ConsensusRuntime + WaiterCoordinator)        |   (re-exports mvcc.ReadView/Exports)
        |                     \                  |
        v                      v                 v
  internal/raft (Owner)    internal/statemachine (Machine + Apply worker)
        |                             |
        v                             v
  internal/raftstore        internal/transaction (Prepare)
        |                             |
        v                             v
  internal/fsutil           internal/storage/mvcc (Root, Builder, ReadView, VDB-DIAG-01/HISTORY-01)
                                      |
                                      v
                                internal/model + pkg/protocol
```

**Strict Dependency Rules:**
1. `internal/storage/mvcc`, `internal/transaction`, and `internal/statemachine` NEVER import `internal/storage` (`LocalStore`), `internal/storage/journal` (`local.wal`), `internal/fsutil`, `internal/raft`, or `internal/raftstore`.
2. `internal/raft`, `internal/raftstore`, `internal/fsutil`, and `internal/transport/*` NEVER import `internal/statemachine`, `internal/transaction`, or `internal/storage*`.
3. `cmd/verityd`, `internal/server`, and `internal/statemachine` NEVER import `veritydb/internal/storage` (`LocalStore`), `veritydb/internal/storage/journal`, `internal/testkit*`, `internal/transport/sim`, or `testing`.
4. Test-only pause/crash hooks (`verityraftfixd -rsm`, `CrashFS`, `LinkRelay`) remain strictly isolated under `internal/testkit/raftfix` and absent from production `verityd`.

### 2.3 Refactoring Seams & Interface Changes
1. **Pure ReadView & Canonical Export Factoring (`internal/storage/mvcc` + `internal/storage` aliases):**
   - Move `ReadView`, `VersionedItem`, `VersionedRead`, `BatchRead`, `DiagnosticImage`, `HistoryImage`, `HistoryExportSummary`, `VDB-DIAG-01`, and `VDB-HISTORY-01` encoders into `internal/storage/mvcc`, accepting an optional batch-lookup hook callback for Phase 03/04 whitebox tests. Keep Go type/const aliases inside `internal/storage` so zero Phase 02–04 signatures change.
2. **Replicated State Machine Package (`internal/statemachine`):**
   - Pure transition `Transition(base *mvcc.Root, index uint64, kind wire.EntryKind, payload []byte, limits model.Limits) (*mvcc.Root, *transaction.TerminalResult, error)`: handles `EntryKindNoop` via `base.ApplyBatch(index, nil)` and `EntryKindUserTxn` via canonical `DecodeUserCommand` exact-roundtrip + `transaction.Prepare`.
   - `Machine`: single-worker consumer & atomic root publisher (`atomic.Pointer[mvcc.Root]` via `ConsumeCommittedResult(rec)` + `LatestView()` / `ViewAt(v)` + bounded recent transcript ring + fatal error latch + optional test-only pause hooks between prepare/publish/ack).
3. **Owner-Controlled Apply-Waiter & Readiness Protocol (`internal/raft`):**
   - Add `ResolveWaitersOnApply bool`, `RequireLeaderNoopApplied bool`, `MaxProposalQueueBytes int` to `EngineConfig`/`NodeConfig`. Preserve zero-value behavior for Phase 06 consensus-only callers.
   - Extend `Engine`:
     - Waiters resolve via `AckCommitWithResult(now, incarnation, index, term, digest, completion)` matching `(incarnation, index, term, digest)` against `consumerInflightIdx` and verifying `AppliedVersion == index`.
     - If an uncommitted entry at `tok.Index` is replaced before commitment, `resolveWaitersOnCommitLocked` fails that waiter early with `ProposalUnknown`.
     - On `becomeLeaderLocked`, record `currentTermNoopIndex`; `LeaderAdmissionReady` requires `role == RoleLeader && healthy && !consumerFailed && currentTermEntryCommitted && consumedIndex >= currentTermNoopIndex`.
     - On `commitIndex > 0` while `recoveryTargetIndex == 0 && !localReadReady`, pin `recoveryTargetIndex = commitIndex`; `localReadReady` turns `true` once `consumedIndex >= recoveryTargetIndex` and `!consumerFailed`.
   - Extend `Node.Propose`: mutex-serialized `admissionState` (`QUEUED -> REJECTED_BEFORE_ADMISSION | ADMISSION_STARTED -> ADMITTED`) so caller cancel proves definitive `NOT_ADMITTED` iff it wins before `ADMISSION_STARTED`; enforce `MaxPendingWaiters = 64` and `MaxProposalQueueBytes = 32 MiB` ingress byte budget in RSM mode.
4. **Replicated Client HTTP API, Status & CLI (`internal/server`, `pkg/protocol`, `internal/rsmclient`, `cmd/verityd`, `cmd/verityctl`):**
   - `ConsensusRuntime` supports `EnableStateMachine bool` (`mode = "replicated-rsm"` for `verityd serve`, keeping `"consensus-only"` for `verityd consensus run` and `"transport-only"` for `verityd transport`).
   - `POST /v1/transactions`: supports canonical `"command_b64"` and canonical structured JSON fields (`protocol_version: 1`, `client_id`, `sequence`, `assertions`, `mutations`, optional `attempt_id`), `2 MiB` request cap, exact `TERMINAL` / `NOT_ADMITTED` / `UNKNOWN` classification.
   - `POST /v1/read`: explicit `mode: "LOCAL" | "HISTORICAL"` subset (`version` required strictly for `HISTORICAL`, rejected if future `> publishedApplied`, `24 MiB` response cap, `MaxReadBatchKeys=256`, `STRONG` refused with `501 ERR_NOT_IMPLEMENTED`).
   - Coherent `ClientStatus`: tracks `known_commit_index`, `published_applied_index`, `consumer_acknowledged_index`, `local_read_ready`, `recovering`, `leader_admission_ready`, `cluster_write_ready=false`, `strong_read_ready=false`.
   - Narrow one-attempt client helper (`internal/rsmclient`) & `verityctl client <status|txn|transfer|read>` (redirects disabled, zero automatic POST retry, explicit Phase 08 duplicate warning on ambiguity).

---

## 3. Vertical Implementation Slices & Traceability

| Slice | Deliverables | Traceability IDs Covered |
| :--- | :--- | :--- |
| **1. Plan & Registry Scaffolding** | `docs/phases/phase-07-plan.md`, check Phase 05/06 isolation script updates for pure `mvcc`/`transaction` reuse | `P07-INV-23` |
| **2. Pure MVCC View Factor & `internal/statemachine`** | `mvcc` `ReadView`/exports + `internal` transition, atomic root publisher, pause/fatal hooks, unit tests vs `LocalStore` | `P07-SEM-01..10`, `P07-APL-03,08,09,10`, `P07-INV-01..11,18,22,25` |
| **3. Raft Owner <-> Worker Feed, Waiters & Readiness** | `Engine` `ResolveWaitersOnApply`, pinned `recoveryTargetIndex`, `LeaderAdmissionReady`, `Node.Propose` state machine + 32 MiB budget | `P07-APL-01..08`, `P07-ACK-01..09`, `P07-INV-02..05,12..19` |
| **4. Server Runtime, HTTP API, One-Attempt Client & CLIs** | `ConsensusRuntime` RSM integration, `/v1/transactions`, `/v1/read` (`LOCAL`/`HISTORICAL`), `/health/ready`, `verityd serve`, `verityctl client` | `P07-API-01..10`, `P07-ACK-10`, `P07-REC-01`, `P07-INV-21,22,23,24` |
| **5. Independent Reference Oracle, Deterministic Simulator & Negative Controls** | Spec-only oracle (`math/big` + map snapshots + cross-restart history), `raftsim` RSM mode + trace checker + injected violation negative controls | `P07-INT-06,07`, `P07-REC-02..10`, `P07-INV-11,19,20` |
| **6. Subprocess Acceptance, Crash Matrix, Benchmarks & Gate Automation** | `verityraftfixd -rsm`, `TestP07INT01..10` (incl. 10+ failover recovery trials), `scripts/phase07/main.go`, `Makefile` `verify-phase-07`, `docs/requirements.*`, `docs/spec/*`, `docs/phases/phase-07-report.md` | `RSM-01`, `P07-INV-01..26`, all 60 catalog cases `P07-{SEM,APL,ACK,REC,API,INT}-01..10` |

---

## 4. Open Risks & Mitigations Mapped Before Coding
1. **HTTP Server `WriteTimeout` vs Admitted Waiter Latency:** `TransportRuntime.clientSrv` previously used `AttemptTimeout() + 2s` (`2.25s`). Replicated `POST /v1/transactions` waiting through election/apply/failover tests needs bounded configurable request timeouts without `net/http` prematurely closing active handlers. Mitigation: configure longer `WriteTimeout` on RSM `clientSrv` while strictly enforcing handler-level `context.WithTimeout` + `ReadHeaderTimeout`.
2. **Legacy Isolation Tests (`TestP05INT07`, `TestP06INT11`, `scripts/phase05`, `scripts/phase06`):** Earlier isolation audits used substring matching on `"veritydb/internal/storage"` or blocked `verityd`/`server` from importing `transaction` and `storage/mvcc`. Mitigation: update isolation checks honestly across Phases 05–07 to allow pure `internal/storage/mvcc`, `internal/transaction`, and `internal/statemachine` in `verityd`/`server`, while keeping `internal/storage` (`LocalStore`), `internal/storage/journal`, `testkit*`, `sim`, and `testing` strictly forbidden everywhere in production `verityd`/`server`/`raft`/`raftstore`.
3. **Full-History Memory & Replay Scaling:** With snapshots (Phase 10) and compaction (Phase 11) deferred, all committed logs replay from genesis after restart and all MVCC key versions stay in memory. Keep resource caps (`128` handlers, `64` waiters, `32 MiB` ingress queue, `24 MiB` multi-key read response) explicit and measure restart replay latency directly in benchmarks.
4. **WSL2 Linux `-race` & `SIGKILL` Authority:** Final `GO` requires running the full `scripts/phase07` suite (including `-race`, `ext4` process kills, and 10+ failover recovery trials) in WSL2 Ubuntu Linux (`CGO_ENABLED=1`), not Windows alone.
