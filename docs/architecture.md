# VerityDB Architecture and Ownership Boundaries

**Document ID:** FTTDB-ARCH-01  
**Revision:** 3.0 (Phase 04 Local Atomic Transactions Baseline)  

---

## 1. Repository Layout: Current (Phases 01–04) vs. Planned (Phases 05–15)

### Implemented in Phases 01–04
```text
cmd/verityd/              Daemon CLI (Phase 01: version, config check; serve refused honestly)
cmd/verityctl/            Client CLI (Phase 04: local init/put/get [--at-version]/get-many/delete/txn/upgrade/status/verify/export [--history])
cmd/veritycluster/        Cluster CLI (Phase 01: version, config check; lifecycle ops refused honestly)
internal/config/          Strict JSON cluster configuration loader, path normalizer, and static validator
internal/model/           Canonical primitives, typed errors, structural validation, NewTransferCommand, VDBC v1 binary codec
internal/transaction/     Phase 04: Pure deterministic transaction evaluator & Prepare(base, next, cmd, limits) transition
internal/storage/         Phase 04: Single-node LocalStore controller (Execute, ExecuteBytes, Put, Delete), UpgradeLocal, ReadView, exports
internal/storage/mvcc/    Phase 03–04: Pure immutable MVCC Root, COW history chains, ApplyBatch, private Builder + LookupLatest + Freeze()
internal/storage/journal/ Phase 02–04: VDBLOC01/VL01 + VDBLOC02/VL02 framing, mixed prefix scanner, VDBC tail classifier, RenameReplace FS
internal/testkit/         Deterministic seeded fixture generator, spec-only oracles (MVCC + Txn), trace vocabulary, inode-modeled FS
pkg/protocol/             External error/capability/lossless-uint64/int64/txn-result DTO vocabulary
scripts/                  Portable Go verification runners (verify_phase_01.go, phase02..phase04)
tests/                    Subprocess CLI, OS process-kill txn/upgrade crash recovery & historical replay suites
configs/                  Validated 3-node loopback sample configuration
docs/                     Specifications, ADRs, requirements registry, testing guide, phase reports
artifacts/                Local verification output (excluded from Git)
```

### Planned for Future Phases (Not Yet Created)
```text
internal/transport/     Phase 05: Bounded peer RPC, client HTTP adapters, fault-controlled simulator
internal/raft/          Phase 06: Three-voter Raft state machine and timers
internal/raftstore/     Phase 06, 11: Durable hard state, segmented/generation log, manifest
internal/statemachine/  Phase 07–08: Replicated apply loop, proposal waiters, session table
internal/server/        Phase 07, 09, 13: Integrated node lifecycle, read barriers, HTTP surface
internal/snapshot/      Phase 10–11: Canonical recovery snapshot serialization & installation
internal/observability/ Phase 13: Structured logs, bounded-cardinality metrics, status export
pkg/client/             Phase 12: Public SDK (durable sessions, leader discovery, retry/backoff)
deploy/                 Phase 12: Multi-stage Dockerfile and 3-node Compose configuration
benchmarks/             Phase 14: Throughput, latency, and recovery benchmark harness
```

---

## 2. Package Dependency Rules and Ownership

```mermaid
flowchart TD
    CMD["cmd/* (verityd, verityctl, veritycluster)"] --> CFG["internal/config"]
    CMD --> MOD["internal/model"]
    CMD --> PROTO["pkg/protocol"]
    CMD --> STOR["internal/storage"]
    CMD --> JRN["internal/storage/journal"]
    STOR --> TXN["internal/transaction"]
    STOR --> MVCC["internal/storage/mvcc"]
    STOR --> JRN
    STOR --> MOD
    TXN --> MVCC
    TXN --> MOD
    MVCC --> MOD
    JRN --> MOD
    CFG --> MOD
    PROTO --> MOD
    TESTKIT["internal/testkit (test-only)"] --> MOD
    TESTKIT --> CFG
    TESTKIT --> JRN
```

| Package | Sole Responsibility | Permitted Dependencies | Prohibited Dependencies |
|---|---|---|---|
| `internal/model` | Opaque keys/values, checked int64, `ClientID`/`Sequence`/`Version`, `CodedError`, structural validation, `VDBC` codec & SHA-256 fingerprint | Go stdlib only | `internal/config`, `internal/testkit`, networking, OS filesystem, globals |
| `internal/storage/mvcc` | Pure immutable versioned root `(applied, H)`, COW chains, private `Builder` + `Freeze()`, binary-search lookup | Go stdlib (`bytes`, `math`, `sort`) + `internal/model` | `internal/storage`, `journal`, `os`, `sync`, clocks, `internal/testkit` |
| `internal/transaction` | Pure deterministic assertion/mutation evaluator, checked arithmetic planning, `Prepare` & `ApplyToBuilder` | Go stdlib (`bytes`, `math`) + `internal/model`, `internal/storage/mvcc` | `internal/storage`, `journal`, `os`, `sync`, clocks, `internal/testkit` |
| `internal/storage/journal` | `VDBLOC01`/`VL01` + `VDBLOC02`/`VL02` framing, CRC32C, mixed-prefix scanner, `KindTxn` tail classifier, OS lock/sync/replace-rename FS | Go stdlib + `internal/model` | `internal/storage`, `mvcc`, `transaction`, `internal/testkit`, network |
| `internal/storage` | Durable `LocalStore` lifecycle (`Put`/`Delete`/`Execute`/`UpgradeLocal`), exclusive `LOCK`, WAL append/sync/publication gate, `ReadView`, exports | Go stdlib + `internal/model`, `internal/storage/mvcc`, `internal/storage/journal`, `internal/transaction` | `internal/testkit`, network, Raft |
| `internal/config` | Strict JSON parsing, duplicate-key rejection, endpoint/path/timing/limit static validation | Go stdlib + `internal/model` | `os` directory creation/locking, sockets, DNS, `internal/testkit` |
| `pkg/protocol` | Publicly exposed error classification, lossless uint64 JSON string, capability summary types | Go stdlib + `internal/model` | Server internals, config I/O, storage, Raft |
| `internal/testkit` | Seeded fixture generation, specification-only transfer/storage/MVCC oracles, event-trace vocabulary, `ModeledFS` | Go stdlib + `internal/model`, `internal/config`, `internal/storage/journal` | Never imported by `cmd/*` or production packages (`mvcc` stays unimported to keep oracle independent) |
| `cmd/*` | CLI flag/subcommand routing, strict JSON input parsing, exit codes (`0`/`1`/`2`/`3`), JSON/text formatting | Go stdlib + `internal/config`, `internal/model`, `pkg/protocol`, `internal/storage`, `internal/storage/journal`, `internal/transaction` | `internal/testkit`, unimplemented raft stubs |

---

## 3. Execution Flows: Phase 04 Local Atomic Transactions vs. Target Replicated Architecture

```mermaid
sequenceDiagram
    autonumber
    participant Client as CLI / Caller
    participant Ctrl as internal/storage.LocalStore
    participant Txn as internal/transaction.Prepare
    participant WAL as local.wal (VDBLOC02/VL02)
    participant MVCC as mvcc.Root / Builder
    participant View as storage.ReadView

    rect rgb(235, 245, 255)
        Note over Client,View: Phase 04 Active Local Transaction & Replay Path
        Client->>Ctrl: Execute(ctx, cmd) [validate & canonical VDBC encode before writeMu]
        Ctrl->>Txn: Under writeMu: Prepare(curRoot, next=v+1, cmd, limits)
        Txn->>MVCC: LookupLatest against curRoot S(v), plan private BatchOps, ApplyBatch(next)
        MVCC-->>Txn: Immutable nextRoot at n (shared map on rejection/no-op)
        Txn-->>Ctrl: Prepared{NextRoot, TerminalResult}
        Ctrl->>WAL: WriteAll(VL02 KindTxn frame) + Sync()
        Ctrl->>Ctrl: stateMu.Lock() -> s.root = NextRoot -> Unlock()
        Ctrl-->>Client: TerminalResult{Code, OutcomeVersion=n, HasFailure, Failure, EffectiveChanges}
        Client->>Ctrl: AcquireLatest() / AcquireAt(v)
        Ctrl-->>Client: *ReadView(immutable *mvcc.Root, boundary v)
    end

    rect rgb(245, 240, 235)
        Note over Client,View: Future Phase 05-11 Path (NOT IMPLEMENTED IN PHASE 04)
        Note right of Ctrl: Peer/Client Transport -> Raft Majority Commit -> RSM Prepare() + Session Dedup Cache -> Quorum Read Fence -> Snapshots/Compaction
    end
```

---

## 4. Value Ownership and Concurrency Hygiene

1. **No Slice Aliasing:** `DecodeEnvelope`, `EncodeEnvelope`, and command constructors copy caller-provided byte slices (`Key`, `Value`) into owned buffers so mutating caller slices or input byte buffers after construction/decoding never alters an admitted command or its SHA-256 fingerprint.
2. **No Package-Level Mutable Singletons:** No global clocks, no global `math/rand` calls, no global config state, and no `init()` side effects. Every generator (`testkit.NewGenerator(seed)`) and parser owns isolated state.


---

## Phase 05 Transport Layer Boundaries (`FTTDB-P05-01`)

- **`internal/transport/wire`**: Imports `internal/model` and stdlib only. Owns `VDBRPC01` v1 framing, method codecs, canonical `EntryKindUserTxn` validation, batch sizing helpers, and copy-on-decode byte isolation.
- **`internal/transport`**: Imports `internal/model`, `internal/config`, `internal/transport/wire`, stdlib. Owns `PeerCaller` / `PeerHandler` contracts, immutable static peer resolution, crypto-random `AttemptAllocator`, `CallerContext` & `AttemptMeta`, and typed `TransportError`.
- **`internal/transport/httppeer`**: Imports `internal/model`, `internal/config`, `internal/transport`, `internal/transport/wire`, stdlib/`net/http`. Owns fixed-route peer HTTP/1.1 client/server adapters, `limitListener`, slot/control-reserve/byte budgets, `NormalPeerHandler`, and diagnostics snapshot.
- **`internal/server`**: Imports `pkg/protocol`, `internal/config`, `internal/model`, `internal/transport`, `internal/transport/httppeer`, stdlib. Owns client listener (`/health/live`, `/health/transport-ready`, `/health/ready`, `/v1/status`, unsupported `/v1/transactions` & `/v1/read`) and two-listener `TransportRuntime` startup/rollback/shutdown supervision.
- **`internal/transport/sim`**: Test-and-simulation deterministic logical-clock transport scheduler, link fault matrix, canonical JSONL trace writer, and independent trace verifier (`VerifyTrace`). Zero imports from production `internal/transport`, `internal/transport/httppeer`, `internal/server`, or `cmd/verityd`.
- **`internal/testkit/transportfix`**: Test-only fixture `PeerHandler`, gated pause hooks, local `FaultProxy`, and standalone `verityfixd` executable; never imported by `cmd/*` or production packages.

---

## Phase 06 Consensus & Durable Raft Store Boundaries (`FTTDB-P06-01`)

- **`internal/fsutil`**: Pure OS filesystem, symlink check, exclusive advisory lock (`LOCK`), `WriteAll`, `RenameNoReplace`/`RenameReplace`, `Remove`, and `SyncDir` primitives (`internal/model` + stdlib only; aliased by `internal/storage/journal` so `internal/storage*` stays completely unimported by consensus and network packages).
- **`internal/raftstore`**: Imports `internal/fsutil`, `internal/config`, `internal/model`, `internal/transport/wire`, stdlib. Owns `VDBRID01` identity binding (`identity.bin`), `VDBRHS01` atomic hard state (`hardstate.bin`), `VDBRMF01` manifest (`raft-manifest.bin`), and generation-based `VDBRLG01` log files (`raft-log-%020d.bin`), torn-tail recovery, generation suffix replacement, and sticky poisoning on ambiguous I/O. Zero network or MVCC/WAL dependencies.
- **`internal/raft`**: Imports `internal/config`, `internal/model`, `internal/transport`, `internal/transport/wire`, stdlib. Defines `ConsensusStore`, `Engine` (single-owner synchronous state machine returning explicit effects after durability), `Node` (single owner goroutine + prioritized control/proposal queues + bounded RPC workers), `ProposalWaiter`, and ordered `CommitConsumer` (`TranscriptConsumer` for tests).
- **`internal/server` & `cmd/verityd`**: Extends runtime to host optional `ConsensusRuntime` (`verityd consensus init|verify|run`, `mode: "consensus-only"`, truthful `/v1/status` with lossless `Uint64String`, `/health/ready` `503 STATE_MACHINE_NOT_IMPLEMENTED`, `/v1/transactions` & `/v1/read` `501 ERR_NOT_IMPLEMENTED`) while keeping `verityd transport` and unsupported `serve`/`start`/`status` intact.
- **`internal/testkit/raftfix` & `verityraftfixd`**: Strictly test-only fixture supervisor exposing JSON-over-stdin diagnostic proposals, ordered transcript inspection, and deterministic crash checkpoints (`os.Exit`) over the real production `raft.Node` + `raftstore.Store` + `server` runtime. Never imported by `cmd/verityd`.

---

## Phase 07 Architecture Additions (`phase-07` / `0.7.0-rsm`)

- **`internal/storage/mvcc` (`view.go`, `export.go`) & `internal/statemachine`**: Pure `ReadView`, `VersionedRead`, `BatchRead`, `VDB-DIAG-01`, `VDB-HISTORY-01` encoders, pure `Transition`, single-writer `Machine`, atomic `PublishedState`, bounded diagnostic transcript, and fatal error latch. Zero `LocalStore`, `local.wal`, `fsutil`, `raft`, or `raftstore` imports.
- **`internal/txncodec`**: Canonical strict JSON transaction parser and serializer shared across `cmd/verityctl local txn`, `internal/rsmclient`, and `internal/server`.
- **`internal/raft`**: Owner-controlled apply waiters (`ResolveWaitersOnApply`), `RequireLeaderNoopApplied` (`LeaderAdmissionReady`), pinned startup `RecoveryTargetIndex` (`LocalReadReady`), mutex-serialized `Node.Propose` cancel arbitration (`NOT_ADMITTED` vs `UNKNOWN`), `64` pending waiters, and `32 MiB` ingress queue cap.
- **`internal/server` & `cmd/verityd serve`**: Connects `ConsensusRuntime` (`EnableStateMachine: true`, `mode: "replicated-rsm"`) cleanly to `POST /v1/transactions`, `POST /v1/read` (`LOCAL` / `HISTORICAL`), `GET /health/ready`, and coherent `GET /v1/status` (`cluster_write_ready: false`, `strong_read_ready: false`).
- **`internal/rsmclient` & `cmd/verityctl client`**: Bounded single-attempt HTTP client helper (redirects/proxies disabled, zero POST retry) and CLI (`status|txn|transfer|read`).
- **`internal/testkit/rsmoracle`, `raftsim` RSM mode & `verityraftfixd -rsm`**: Independent `math/big` + plain-map oracle and cross-layer checker, RSM fault simulation, and isolated real-process pause/crash controls (`before_publish`, `after_publish_before_ack`, `before_response_write`, `after_barrier_auth_before_lookup`, `before_read_encode`).

## Phase 09 — Distributed Read Consistency Diagrams (`FTTDB-P09-01`)

### 1. Successful `LINEARIZABLE` Strong Read (Logged No-op Barrier)
```mermaid
sequenceDiagram
    participant C as Client
    participant H as HTTP /v2/read & readsvc
    participant O as Raft Single Owner (raft.Engine)
    participant S as Durable Log (raftstore)
    participant F as Follower Quorum
    participant M as State Machine Worker (statemachine)

    C->>H: POST /v2/read (mode omitted -> LINEARIZABLE, keys)
    H->>H: Validate strict JSON, acquire strongSem permit
    H->>O: Status() -> verify healthy leader & leaderAdmissionReady
    H->>O: ProposeReadBarrier(minVersion)
    O->>S: Append empty EntryKindNoop at B (term T, fsync)
    O->>F: AppendEntries(B, T, noop)
    F-->>O: Durable success match >= B (majority)
    O->>O: Advance commitIndex >= B (current-term rule)
    O->>M: PopNextCommitRecord(B)
    M->>M: Advance boundary to B (no user/session mutation), atomic Publish
    M-->>O: AckCommitWithResult(inc, B, T, noop)
    O-->>H: Authorize exact cutoff (B, T, leaderGen)
    H->>H: Acquire workerSem, AcquireAt(B), GetMany(keys), reserve bytes
    H-->>C: 200 OK (mode=LINEARIZABLE, snapshot_version=B, barrier=B@T)
    C->>C: Validate cluster, mode, barrier_index==snapshot_version, key order
```

### 2. Isolated Former Leader Rejects Fresh Strong Read
```mermaid
sequenceDiagram
    participant C as Client
    participant L1 as Isolated Old Leader (minority)
    participant L2 as Elected Successor (majority)

    C->>L2: POST /v1/transactions (transfer 125 at T)
    L2-->>C: 200 OK TERMINAL (875/425, outcome_version=T)
    Note over L1,L2: Peer links severed in both directions; L1 stays alive
    C->>L1: POST /v2/read LINEARIZABLE (no redirect/retry)
    L1->>L1: ProposeReadBarrier -> local append cannot reach majority
    L1-->>C: 504/409 Typed Error (no barrier authorized, no stale data)
    C->>L1: POST /v2/read LOCAL (explicit stale-allowed)
    L1-->>C: 200 OK (mode=LOCAL, stale_allowed=true, 1000/300, no barrier)
```

### 3. Overlapping Write `C > B` While Authorized Read at `B` Is Paused
```mermaid
sequenceDiagram
    participant R as Strong Read Worker (B)
    participant M as State Machine PublishedState
    participant W as Conflicting Write (C > B)

    Note over R: Owner authorized exact barrier B
    R->>R: Paused after auth before lookup
    W->>M: Commit & publish conflicting write/delete at C > B
    Note over M: Root now at C, retaining full history including B
    R->>M: AcquireAt(B) (strict cutoff B, NOT latest C)
    M-->>R: Immutable historical view at B
    R-->>R: Return exact values/metadata at B (legal under overlap)
```
