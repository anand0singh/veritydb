# VerityDB Proof Obligations and Safety Argument

**Document ID:** FTTDB-SPEC-PROOFS-01  
**Revision:** 1.0 (Phase 01 Baseline)  
**Parent Contract:** FTTDB-MASTER-01, rev 1.0  

---

## 1. Purpose

This document separates each architectural mechanism from the safety obligation it discharges and identifies the concrete evidence required in future phases to discharge it. Phase 01 claims **zero** runtime safety proofs; it defines the proof structure that Phases 02–15 must satisfy.

---

## 2. Separated Obligations

### 2.1 Quorum Intersection vs. Raft Election & Commitment Rules
- **Why quorum intersection alone is insufficient:** Two 2-of-3 majorities always overlap in at least 1 node, which guarantees that an entry committed in term `T` is held by at least one node in any subsequent majority. However, without (a) the **election log-freshness check** (comparing `lastLogTerm` then `lastLogIndex`), a stale node could win election and overwrite committed entries; (b) **durable `(CurrentTerm, VotedFor)`**, a node could crash and vote twice in the same term, electing two leaders; and (c) the **current-term commit restriction** (`INV-COMMIT-01`), an earlier-term entry on a majority could be committed and subsequently overwritten by a future leader.
- **Discharged by:** Phase 06 deterministic Raft state-machine simulations (`INV-TERM-01`, `INV-LOG-01`, `INV-COMMIT-01`) + crash-after-vote tests.

### 2.2 Commit Index vs. Applied Index & Publication Boundary
- **Separation:** `CommitIndex` is a consensus guarantee that a prefix is durable and irrevocable; `AppliedIndex` is the state-machine boundary visible to local readers. An entry at `CommitIndex` is NOT visible until the serial apply loop evaluates it and atomically publishes the new logical root.
- **Discharged by:** Phase 03/07 pause-before-publish concurrency tests, proposal waiter `(Term, LogIndex, ClientID, Sequence)` correlation, and `-race` verification.

### 2.3 Log Persistence vs. Session Deduplication Persistence
- **Separation:** An in-memory deduplication map on the leader cannot survive leader failover. Because the session table is updated deterministically inside the state machine and included in every recovery snapshot, any successor node replaying the committed log or installing a snapshot reconstructs the identical session table at `OutcomeVersion`.
- **Discharged by:** Phase 08 post-ack leader-kill + retry test (`TEST-01`) and Phase 10 snapshot-vs-genesis equivalence suite (`INV-SNAP-01`).

### 2.4 Recovery Snapshot Generation vs. Log Compaction
- **Separation:** Taking a snapshot at `(S, T)` does not authorize deleting log prefix `1..S`. Prefix truncation is safe only when the recovery snapshot contains *all* MVCC key histories and *all* session outcomes up to `S`, matches genesis replay identically, and is atomically selected by a synced manifest alongside a valid compatible suffix `S+1..`.
- **Discharged by:** Phase 10 replay-equivalence gate (while full log is still retained) preceding Phase 11 compaction enablement (`INV-COMPACT-01`).

### 2.5 Exact Historical Reads vs. Linearizable Reads
- **Separation:** An `AT_VERSION` read asks for deterministic state `stateAt(v)` already replicated; any replica with `AppliedIndex >= v` can serve it without contacting a quorum. A `LINEARIZABLE` read requires real-time freshness after all prior completed writes: a leader must obtain a quorum-committed current-term read barrier (ordered after read invocation) and wait until `AppliedIndex >= barrierIndex` before reading `stateAt(applied)`.
- **Discharged by:** Phase 09 stale-leader isolation tests and bounded linearizability history checker (`INV-READ-01`).

---

## 3. Phase 04 Induction Over Ordered Mixed Journal Prefix & Visibility Separation

### 3.1 Prefix Induction (`P04-I01`..`P04-I08`, `P04-I13`, `P04-I15`)
- **Base case (`n = 0`):** Empty store `S(0)` has `Version() == 0`, zero key histories, and answers `NEVER_MUTATED` for all keys.
- **Inductive step (`n-1 -> n`):** Assume preceding immutable root `S(n-1)` equals the exact histories of validated frames `1..n-1`.
  - Structural admission validates the next frame against persisted limits before any transition: a malformed transaction is rejected with `error != nil` and receives no index `n`.
  - If valid at consecutive index `n`:
    - For `KindPut` / `KindDelete`, apply Phase 02/03 transition rules at `n`.
    - For `KindTxn`, `Evaluate(S(n-1), n, cmd, limits)` evaluates all assertions sequentially against `S(n-1)` alone; any failure halts at smallest failing index `i` with empty delta and `ASSERTION_FAILED`. If all assertions pass, mutations `0..M-1` (already proven key-distinct by byte equality) plan changes against `S(n-1)` using checked `int64` arithmetic; any failure discards the entire private delta (`KEY_ABSENT`, `INVALID_INTEGER`, `INTEGER_OVERFLOW`) leaving all key histories untouched. A passing delta produces effective records strictly at version `n` and `ApplyBatch(n, ops)` builds a new immutable `Root` at `n` without mutating any slice or map reachable from `S(n-1)`.
  - Since outcomes and deltas depend exclusively on the persisted canonical command and `S(n-1)`, both live `Execute` and `OpenLocal` replay via `ApplyToBuilder` produce identical `S(n)` and terminal results. Malformed/corrupt/unsupported frames fail closed rather than entering the induction.

### 3.2 Visibility Atomicity vs. Durability vs. Format Upgrade
- **Atomic visibility:** Candidate roots remain private under `writeMu` during WAL write and `walFile.Sync()`; overlapping readers capturing under `stateMu.RLock()` see complete `S(n-1)` until `stateMu.Lock()` atomically installs `S(n)`. Previously acquired `*ReadView`s remain unchanged by immutability.
- **Durability & Upgrade:** Single-frame writes are followed synchronously by `walFile.Sync()` prior to publication and caller response. Under `UpgradeLocal`, clean `v1` files are copied to `local.wal.upgrade`, synced, re-scanned/replayed/digest-compared before atomic `RenameReplace` + `SyncDir`, then re-verified under `LOCK`.
- **Honest scope limits:** These arguments do NOT establish Raft quorum safety, exactly-once `(ClientID, Sequence)` retry deduplication across crashes/resubmissions (deferred to Phase 08), recovery under storage hardware lying about `fsync`, or multi-call external read-modify-write isolation without encoding predicates in one admitted command.
