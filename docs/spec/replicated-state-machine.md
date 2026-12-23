# Replicated Transactional State Machine (`FTTDB-P07-01`)

**Document ID:** `FTTDB-RSM-01`  
**Phase:** `07` (`phase-07`, `0.7.0-rsm`)  
**Parent Specifications:** `FTTDB-MASTER-01` rev 1.0, `FTTDB-P07-01` rev 1.0

---

## 1. Purpose and Scope

Phase 07 connects VerityDB's deterministic Phase 04 transaction evaluator (`internal/transaction`) and immutable copy-on-write Phase 03 MVCC roots (`internal/storage/mvcc`) to the Phase 06 Raft consensus log (`internal/raft` + `internal/raftstore`).

The replicated state machine is strictly **memory-only**: it reconstructs `S(0..i)` purely from validated committed Raft entries in generation-selected consensus logs (`raft-manifest.bin`, `raft-log-<gen>.bin`, `hardstate.bin`, `identity.bin`). It never creates or reads `local.wal` (`internal/storage`, `internal/storage/journal`).

### Deferred Post-Phase-07 Capabilities (Explicitly Disabled)
- **Phase 08 (`SESSION-01`):** Durable client session deduplication (`not_deduplicated` is always `true`; identical repeated submissions execute twice).
- **Phase 09 (`READ-01`):** Strong/linearizable Quorum ReadIndex barriers (`strong_read_ready: false`, `POST /v1/read` `mode: "STRONG"` fails with `501 ERR_NOT_IMPLEMENTED`).
- **Phase 10–11 (`SNAP-01/02`, `COMPACT-01`):** Snapshot installation and log compaction (`retention_floor` fixed at `0`; `cluster_write_ready: false`).
- **Phase 12 (`SDK-01`, `OPS-01`):** Cluster retry SDK, auto-retry CLI/daemon orchestration (`verityd start|status`, `veritycluster up|leader`).

---

## 2. Package Layering & Ownership Rules

1. **`internal/storage/mvcc` & `internal/transaction` & `internal/statemachine`:** Pure domain logic and immutable root transition state. Never import `internal/storage` (`LocalStore`), `internal/storage/journal`, `internal/fsutil`, `internal/raft`, or `internal/raftstore`.
2. **`internal/raft` & `internal/raftstore` & `internal/fsutil` & `internal/transport/*`:** Consensus durability, single-owner protocol state, replication RPCs, and ordered delivery. Never import `internal/statemachine`, `internal/transaction`, or `internal/storage*`.
3. **`internal/server` (`ConsensusRuntime`) & `cmd/verityd`:** Runtime coordinator driving client HTTP APIs, Raft `Node`, and memory-only `statemachine.Machine`. Never import `internal/storage`, `internal/storage/journal`, `internal/testkit*`, `internal/transport/sim`, or `testing`.

---

## 3. State Definition & Deterministic Transition

- **Initial State:** `S(0) = mvcc.NewRoot()` with `Boundary = 0`, `RetentionFloor = 0`, `AppliedTerm = 0`.
- **Entry Execution (`statemachine.Transition`):** Given immutable `priorRoot = S(i-1)` and committed entry `(index = i, term, kind, payload)`:
  - `EntryKindNoop`: invokes `priorRoot.ApplyBatch(i, nil)`, advancing boundary `i` without mutating user key histories or producing a user `TerminalResult`.
  - `EntryKindUserTxn`: decodes canonical `VDBC` v1 `UserCommand`, re-encodes to verify exact canonical bytes, and evaluates assertions/mutations strictly against `priorRoot` via `transaction.Prepare`.
    - **Deterministic Business Rejection** (`ASSERTION_FAILED`, `KEY_ABSENT`, `INVALID_INTEGER`, `INTEGER_OVERFLOW`): advances boundary to `i` (`EffectiveChanges = 0`, user key histories unchanged) and produces deterministic rejection coordinates (`FailureSection`, `FailureIndex`, `FailureReason`).
    - **Committed Acceptance** (`OK`): atomically publishes all effective mutations together at exact `MutationVersion = i` in one immutable `mvcc.Root`.
  - **Corrupt / Nonconsecutive Entry:** Never silently skipped or converted into a business rejection; triggers fatal application poisoning (`Machine.FatalErr()` + `ConsensusRuntime.triggerFatal()`), stopping public read/write service while allowing remaining healthy quorum to continue.

---

## 4. Ordered Delivery, Atomic Publication, and Owner Waiters

1. **Single Outstanding Commit Delivery:** `raft.Engine` offers `PopNextCommitRecord()` only when `consumedIndex < commitIndex && consumerInflightIdx == 0`.
2. **Private Apply -> Atomic Publish -> Owner Ack:** `statemachine.Machine` runs under `applyMu`, prepares `PreparedRoot`, atomically swaps `atomic.Pointer[PublishedState]` (`Boundary = i`), and only then returns `ApplyCompletion` to `Node`'s consumer worker, which delivers `CommitAck` (`AckCommitWithResult`) back to the single Raft owner.
3. **Waiter Correlation & Readiness Gates:**
   - **Pre-Admission Cancel Arbitration (`Node.Propose`):** Protected under mutex state transitions `admQueued -> admRejectedBeforeAdmission | admAdmissionStarted -> admAdmitted`. If a caller cancels before `admAdmissionStarted`, `NOT_ADMITTED` (`Admitted = false`) is proven; once admitted (`admAdmitted`), cancellation or leader step-down yields `UNKNOWN_OUTCOME` without deleting durable log records.
   - **Waiter Apply Gate (`ResolveWaitersOnApply = true`):** Committed waiters resolve to `ProposalApplied` (`TERMINAL`) **strictly inside `AckCommitWithResult`** after confirming matching `(Incarnation, Term, Index, PayloadSHA256)` and `AppliedVersion == Index`. If an uncommitted entry at `tok.Index` is replaced before commitment, waiters resolve early with `ProposalUnknown`.
   - **Admission Readiness (`RequireLeaderNoopApplied = true`):** `LeaderAdmissionReady` requires `Role == LEADER && Healthy && !ConsumerFailed && CurrentTermEntryCommitted && ConsumedIndex >= CurrentTermNoopIndex`.
   - **Restart Local Read Readiness (`RecoveryTargetIndex`):** On first positive `commitIndex` knowledge after startup while `!LocalReadReady`, `Engine` pins `recoveryTargetIndex = commitIndex`; `LocalReadReady` becomes `true` once `!ConsumerFailed && ConsumedIndex >= recoveryTargetIndex`.

---

## 5. Safety Invariants (`P07-INV-01` .. `P07-INV-26`)

| ID | Normative Invariant | Primary Enforcement |
|---|---|---|
| **P07-INV-01** | Distributed root starts at genesis `S(0)` and reconstructs strictly from validated Raft log, never `local.wal` | `ConsensusRuntime`, `Machine`, `P07-REC-01` |
| **P07-INV-02** | Only genuine owner-authorized committed entries reach production application | `PopNextCommitRecord`, `ClusterChecker` |
| **P07-INV-03** | Each incarnation applies one consecutive committed index at a time without gaps or double publication | `Machine.ApplyCommitted`, `Engine.AckCommitWithResult` |
| **P07-INV-04** | `ConsumedIndex <= PublishedApplied <= KnownCommitIndex <= LastLogIndex` within every incarnation | Coherent `StatusSnapshot`, `ClusterChecker` |
| **P07-INV-05** | Published boundary may lead owner acknowledgment by at most 1 under single-outstanding delivery | `Engine` single inflight delivery + `rsm_sim` |
| **P07-INV-06** | Leadership no-op advances boundary without user mutation records or user terminal outcome | `Transition(EntryKindNoop)` |
| **P07-INV-07** | All predicates and mutation computations read strictly one preceding immutable root `S(i-1)` | `transaction.Prepare` |
| **P07-INV-08** | Successful batch mutations share exact `MutationVersion = i` and become visible atomically | `mvcc.Root.ApplyBatch` + atomic swap |
| **P07-INV-09** | Deterministic business rejection advances boundary without altering user key histories | `transaction.Evaluate` rejection plan |
| **P07-INV-10** | Historical `ReadView` at retained cutoff `v` is immutable and isolated from concurrent future batches | `mvcc.NewReadView` |
| **P07-INV-11** | Identical committed prefix yields equivalent histories & outcomes across all replicas and reference oracle | `rsmoracle.RefEvaluator` cross-checks |
| **P07-INV-12** | No terminal result precedes commitment, root publication, and consumer acknowledgment | `AckCommitWithResult`, `ResponseHooks` |
| **P07-INV-13** | Waiter matching enforces exact `(Incarnation, Attempt, Term, Index, CommandSHA256)` | `ProposalToken` + `AckCommitWithResult` |
| **P07-INV-14** | Each single attempt selects at most one outcome (`TERMINAL`, `NOT_ADMITTED`, or `UNKNOWN`) | Waiter state machine + `rsm_test` |
| **P07-INV-15** | Losing a caller waiter never undoes, deletes, or cancels an admitted Raft proposal | `CancelWaiter` |
| **P07-INV-16** | `NOT_ADMITTED` requires proof command never crossed admission boundary | `admQueued` mutex arbitration |
| **P07-INV-17** | Step-down preserves authorized committed application while failing unresolved waiters `UNKNOWN` | `stepDownLocked`, `applyLoop` |
| **P07-INV-18** | Internal apply/invariant errors fail closed rather than becoming business rejections | `FatalErr`, `triggerFatal` |
| **P07-INV-19** | Restart does not infer commit from durable log suffix length before legitimate quorum knowledge | `RecoveryTargetIndex`, `P07-REC-02,08` |
| **P07-INV-20** | Acknowledged committed effects survive supported leader crashes and quorum recovery | `TestP07INT01`, `TestP07INT02` |
| **P07-INV-21** | Local/historical reads declare exact snapshot version & `stale_local_semantics: true` when applicable | `POST /v1/read` |
| **P07-INV-22** | Bounded ingress bytes (`32 MiB`), pending waiters (`64`), handlers (`128`), and read caps (`24 MiB`) | `Engine`, `Node`, `ClientHandler` |
| **P07-INV-23** | Local mode keeps existing WAL semantics cleanly isolated from consensus dirs (`LOCK`, `VDBRID01`) | `verityctl local` + `verityd serve` |
| **P07-INV-24** | Same `(ClientID, Sequence)` at distinct indexes is not deduplicated (`not_deduplicated: true`) | `TestP07INT05` + `rsm_api.go` |
| **P07-INV-25** | `VDB-HISTORY-01` exports remain diagnostic only; snapshot install & compaction are disabled | `Machine.ExportHistoryAt`, capability gate |
| **P07-INV-26** | Real-process harness separates election observation, ack, kill, process exit, and resumed writes | `TestP07INT01`, `TestP07INT02` |
