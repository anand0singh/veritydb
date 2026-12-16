# VerityDB System Correctness Vocabulary and Invariants

**Document ID:** FTTDB-SPEC-CORRECTNESS-01  
**Revision:** 1.0 (Phase 01 Baseline)  
**Parent Contract:** FTTDB-MASTER-01, rev 1.0  

---

## 1. Purpose and Scope

This document defines the normative vocabulary, state abstraction, and safety/liveness invariants for VerityDB. All code comments, wire fields, CLI diagnostics, test assertions, and phase reports must use these definitions identically.

In Phase 01, these invariants serve as the **authoritative design contract**. Storage, consensus, session deduplication, linearizable reads, snapshots, and compaction are **not implemented in Phase 01**; each invariant specifies its owning milestone and verification strategy.

---

## 2. Normative Vocabulary

| Term | Exact Definition |
|---|---|
| **Term** | A monotonically nondecreasing `uint64` consensus election epoch persisted in Raft hard state. Term `0` represents uninitialized consensus state before any election. |
| **Log Index** | A monotonically increasing `uint64` logical position in a node's Raft log. Real entries have positive indexes (`>= 1`). Logical indexes are never renumbered by compaction. |
| **Entry Identity** | The ordered pair `(LogIndex, Term)` identifying a retained entry's position and creation epoch. Not a wall-clock timestamp. |
| **Commit Index** | A node's greatest known committed prefix boundary (`LogIndex`). Local commit knowledge need not be identical across all nodes at every instant. |
| **Applied Index** | The greatest consecutively processed committed `LogIndex` represented in a node's atomically published logical state. Always satisfies `AppliedIndex <= CommitIndex`. |
| **Database Version (`Version`)** | A logical state boundary (`uint64`) equal to the `AppliedIndex` in replicated mode, or the synthetic ordered command index in local single-node mode. `Version == 0` is the empty initial database `stateAt(0)`. Every applied entry (including no-ops, deterministic rejections, and duplicates) may advance the database version; only successful first-time mutations create new key-record versions at that entry's index. |
| **Record Mutation Version** | The `Version` at which a specific key's latest value or tombstone was created. Need not equal the `Version` of a read snapshot observing that key. |
| **Outcome Version** | The original `Version` at which an accepted `(ClientID, Sequence)` identity first produced its terminal result. A later duplicate entry at log index `L > OutcomeVersion` advances the node's `AppliedIndex` to `L` but preserves the original `OutcomeVersion` and original terminal response. |
| **Read Snapshot** | An immutable logical view `stateAt(v)` of the database at an exact supported boundary `v`. |
| **Recovery Snapshot** | A durable, canonical serialized state-machine image at boundary `S` paired with the Raft term `T` of entry `S` (or `(0, 0)` for genesis), containing all retained per-key histories, tombstones, and client session records. |
| **Transaction** | One bounded, self-contained, deterministic command containing at least one assertion or mutation (assertion-only commands are valid; entirely empty user commands are invalid). Not an interactive multi-statement SQL session. |
| **Terminal Command Result** | The deterministic outcome (`OK` or a state-dependent business rejection such as `ASSERTION_FAILED`, `KEY_ABSENT`, `INVALID_INTEGER`, `INTEGER_OVERFLOW`) produced when a newly accepted `(ClientID, Sequence)` is applied, together with its `OutcomeVersion` and immutable response payload. |
| **Unknown Outcome** | A client-visible state after transmission or ambiguous attempt failure (e.g., timeout, connection loss, leadership change, caller cancellation after send) where the client cannot prove whether the command committed or will commit. Never assumed aborted. |
| **Tombstone** | An explicit logical deletion record at a `Version`, distinct from both "never written" and "present with 0-byte value". |

---

## 3. Abstract State Model

Define `stateAt(v)` as the logical database state after applying the ordered committed prefix `E[1..v]`:

1. `stateAt(0)` has every key absent and an empty session table.
2. For any key `k` and retained boundary `v`, `lookup(stateAt(v), k)` inspects the mutation record for `k` with the greatest mutation version `m <= v`:
   - If no record exists with `m <= v`, `k` is **Absent**.
   - If the latest record at `m <= v` is a **Tombstone**, `k` is **Absent** (tombstone metadata may be retained internally with mutation version `m`).
   - If the latest record at `m <= v` is a **Value**, `k` is **Present** with exact immutable bytes and mutation version `m` (including zero-length `[]byte{}`).
3. For a transaction `C` evaluated at `v - 1` -> `v`:
   - All assertions in `C` are evaluated strictly against `stateAt(v - 1)` in declared order.
   - Mutations are computed into a private delta against `stateAt(v - 1)`. Assertions never observe intermediate mutation effects.
   - If all assertions and arithmetic/type checks succeed, all mutations publish atomically at version `v` (absent delete is a user-record no-op; same-value `put` and `add(0)` record a version `v` mutation).
   - If any assertion or arithmetic/type check fails, zero user keys change, and the terminal business rejection is recorded at `OutcomeVersion = v`.

---

## 4. Safety vs. Liveness and Quorum Model

- **Safety:** Prohibited states never occur under any permitted crash, reorder, duplicate, delay, or partition schedule—even if the cluster loses quorum and makes zero progress.
- **Liveness:** Provided a majority (`>= 2` of `3`) of configured voters are healthy, mutually reachable, have functioning stable storage, and message delays/elections remain sufficiently stable, the cluster eventually elects/maintains a leader and makes progress. No fixed timeout guarantees progress under enduring total partition.
- **Three-Voter Quorum Intersection:** With 3 static voters, any two majorities have size `>= 2` and intersect in at least 1 voter. Set intersection alone is **insufficient** for Raft safety; safety additionally requires durable term/vote persistence, election log-freshness checks, log matching, current-term commit restriction, ordered state machine application, and snapshot boundary preservation.
- **Version Differences Are Not Clocks:** `v2 - v1` measures discrete applied boundaries (which include no-ops, rejections, and duplicates), never elapsed wall-clock duration.

---

## 5. Formal Invariant Catalog

| ID | Statement | Assumptions | Owner (Package / Phase) | Verification Strategy |
|---|---|---|---|---|
| **INV-TERM-01** | At most one leader is elected in any given `Term`. Each voter persists `(CurrentTerm, VotedFor)` before acknowledging a granted vote or advancing term. | Crash-recovery model with durable hard-state sync. | `internal/raft`, `internal/raftstore` (Phase 06) | Deterministic Raft simulation; crash-after-vote tests. |
| **INV-LOG-01** | **Log Matching:** If two retained logs contain an entry with the same `(LogIndex, Term)`, they store the exact same command and are identical in all preceding entries through `LogIndex`. | Non-Byzantine peers; no disk tampering beyond torn tails. | `internal/raft`, `internal/raftstore` (Phase 06) | Prefix-check unit tests; deterministic conflict/truncation simulations. |
| **INV-COMMIT-01** | **Leader Completeness & Safe Commitment:** A leader only commits an entry by majority count if that entry belongs to the leader's `CurrentTerm` (indirectly committing earlier-term prefix entries). | `INV-TERM-01`, `INV-LOG-01`, election freshness rule. | `internal/raft` (Phase 06) | Figure-8 / old-term majority negative simulation test. |
| **INV-APPLY-01** | **Prefix-Ordered Application:** Each node applies committed entries consecutively (`1, 2, ...` or from verified snapshot `S+1`), at most once per logical `LogIndex`, with `AppliedIndex <= CommitIndex`. | Single serial apply loop; atomic root publication. | `internal/statemachine` (Phase 03, 07) | Apply-gap rejection tests; restart replay tests; `-race`. |
| **INV-MVCC-01** | **Exact Historical Read & Isolation:** A read at boundary `v` observes `stateAt(v)` atomically across all requested keys. An unavailable future or compacted boundary returns a typed error rather than falling back to latest. | Immutable root / pinned version chains; retention floor `0` in v1. | `internal/storage`, `internal/statemachine` (Phase 03, 09) | Multi-key snapshot atomicity tests; concurrent reader/writer tests. |
| **INV-TXN-01** | **All-or-Nothing Batch Atomicity:** A transaction either publishes all mutations at a single `Version` or leaves all user keys unchanged. | Deterministic evaluator; private delta before publication. | `internal/transaction`, `internal/statemachine` (Phase 04) | Reference oracle comparison; pause-before-publish visibility tests. |
| **INV-SESSION-01** | **At-Most-Once Logical Mutation:** For any accepted `(ClientID, Sequence)`, at most one logical evaluation mutates user keys. Retries with identical canonical fingerprint return the original terminal result and `OutcomeVersion`; differing payloads return `REQUEST_ID_CONFLICT`; gaps return `SEQUENCE_GAP`. | Replicated session table; durable client identity; no silent TTL eviction. | `internal/statemachine`, `pkg/client` (Phase 08) | Post-ack leader-kill + retry test (`TEST-01`); conflict/gap tests. |
| **INV-READ-01** | **Linearizable Read Fence:** A `LINEARIZABLE` read linearizes at a quorum-verified current-term barrier applied at or after the read's invocation, never from an isolated leader's local clock or stale commit index. | Majority quorum reachable for fence; valid current-term commit. | `internal/server`, `internal/raft` (Phase 09) | Stale-leader isolation read tests; bounded linearizability history checker. |
| **INV-SNAP-01** | **Snapshot Replay Equivalence:** Reconstructing state from a recovery snapshot at `(S, T)` plus committed suffix yields canonical state, histories, and session outcomes identical to genesis replay. | Deterministic canonical encoding; verified boundary `(S, T)`. | `internal/snapshot` (Phase 10) | Genesis vs. snapshot replay equivalence suite across curated/fuzzed traces. |
| **INV-COMPACT-01** | **Safe Prefix Compaction:** Log entries `<= S` may be removed only after a recovery snapshot at `(S, T)` covering all required histories and sessions is durably staged, verified, and atomically selected by manifest. | Atomic manifest/generation protocol; directory sync. | `internal/raftstore`, `internal/snapshot` (Phase 11) | Lagging-follower catch-up after compaction; crash-during-manifest tests. |
| **INV-DUR-01** | **Fail-Closed Persistence:** No write success or vote grant is acknowledged before required data and metadata synchronization completes. Corrupted committed prefixes or missing manifest targets halt startup rather than discarding committed state. | Platform filesystem `fsync`/rename guarantees (authoritative on Linux local FS). | `internal/storage`, `internal/raftstore` (Phase 02, 06) | Modeled disk fault injection; subprocess `SIGKILL` recovery tests. |
| **INV-CODEC-01** | **Canonical Command & Structural Purity (Active Phase 01):** Every valid command satisfies `decode(encode(C)) == C` and `encode(decode(B)) == B`; invalid counts, tags, inactive fields, repeated mutation keys, or trailing bytes fail deterministically before allocation/admission. | Bounded lengths; explicit big-endian format. | `internal/model` (Phase 01) | Golden byte fixtures, round-trip property tests, slice-alias tests, fuzzing. |
