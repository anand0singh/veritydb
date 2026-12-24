# VerityDB Architecture Decision Records (ADR Index)

All decisions below were authored and self-reviewed by the implementing engineering agent during Phase 01 under parent contract `FTTDB-MASTER-01` (rev 1.0). No external human sign-off is claimed.

| ID | Title | Status | Owning Milestone |
|---|---|---|---|
| [ADR-001](ADR-001.md) | Go Language Selection and Zero-External-Core Dependency Policy | Accepted | Phase 01 |
| [ADR-002](ADR-002.md) | Static Three-Voter Single-Shard Cluster Topology | Accepted | Phase 01 / 06 |
| [ADR-003](ADR-003.md) | Logical Boundary Versions vs. Wall-Clock Time | Accepted | Phase 01 / 03 |
| [ADR-004](ADR-004.md) | Deterministic Bounded Transactions and Evaluation Semantics | Accepted | Phase 01 / 04 |
| [ADR-005](ADR-005.md) | Explicit Canonical Binary Command Format (`VDBC` v1) and SHA-256 Fingerprint | Accepted | Phase 01 |
| [ADR-006](ADR-006.md) | Durable Session Identities and Strict Sequential Request Admission | Accepted | Phase 01 / 08 |
| [ADR-007](ADR-007.md) | Storage and Durability Authority Separation (Local Journal vs. Raft Log) | Accepted | Phase 02 / 06 |
| [ADR-008](ADR-008.md) | Strong Read Fences via Quorum-Committed Read Barriers | Accepted (Phase 09) | Phase 09 |
| [ADR-009](ADR-009.md) | Recovery Snapshots, History Retention, and Gated Log Compaction | Accepted (Phase 10 snapshots; Phase 11 compaction pending) | Phase 10 / 11 |
| [ADR-010](ADR-010.md) | Strict Configuration Schema, Semantic vs. Operational Limits | Accepted | Phase 01 |
| [ADR-011](ADR-011.md) | Transport Boundary and Bounded Peer/Client RPC Adapters | Accepted (Phase 05) | Phase 05 / 12 |
| [ADR-012](ADR-012.md) | Deterministic Testability, Independent Oracles, and Fault Isolation | Accepted | Phase 01+ |
| [ADR-013](ADR-013.md) | Single Append-Only `local.wal` as Sole Local Recovery Authority | Accepted | Phase 02 |
| [ADR-014](ADR-014.md) | Physical Journal Format (`VDBLOC01` / `VL01`) and Castagnoli CRC32C | Accepted | Phase 02 |
| [ADR-015](ADR-015.md) | Store Directory Identity, `LOCK` Advisory Ownership, and Symlink Policy | Accepted | Phase 02 |
| [ADR-016](ADR-016.md) | Explicit `CreateLocal` / `OpenLocal` / `VerifyLocal` Lifecycle and Staging | Accepted | Phase 02 |
| [ADR-017](ADR-017.md) | Narrow Incomplete-Tail Truncation Policy and Prefix Feasibility | Accepted | Phase 02 |
| [ADR-018](ADR-018.md) | Synchronous Write Barriers and Sticky Instance Poisoning | Accepted | Phase 02 |
| [ADR-019](ADR-019.md) | Lock Order, Map Publication, and Immutable Byte Ownership | Accepted | Phase 02 |
| [ADR-020](ADR-020.md) | Canonical `VDB-DIAG-01` Diagnostic Image Format and Bounds | Accepted | Phase 02 |
| [ADR-021](ADR-021.md) | Authoritative Linux Durability Target vs. Windows NTFS Adapter | Accepted | Phase 02 |
| [ADR-022](ADR-022.md) | Immutable Copy-on-Write Root (`internal/storage/mvcc`), Isolated Slices, and Absent-Delete Map Sharing | Accepted | Phase 03 |
| [ADR-023](ADR-023.md) | Garbage-Collected `ReadView` Lifetime Policy Across Writes, Poisoning, and Close | Accepted | Phase 03 |
| [ADR-024](ADR-024.md) | Explicit Boundary, Found-Mutation, and Tombstone Metadata Separation | Accepted | Phase 03 |
| [ADR-025](ADR-025.md) | Single-Use Private `mvcc.Builder` with Irreversible `Freeze()` for Journal Replay | Accepted | Phase 03 |
| [ADR-026](ADR-026.md) | Canonical Full-History Diagnostic Encoding (`VDB-HISTORY-01`) and Streaming Export Contract | Accepted | Phase 03 |
| [ADR-027](ADR-027.md) | `VDBLOC02`/`VL02` Journal Format, Mixed Legacy Prefix, and Explicit Copy-and-Install Upgrade | Accepted | Phase 04 |
| [ADR-028](ADR-028.md) | Local `(ClientID, Sequence)` Persistence Without Premature Session Deduplication | Accepted | Phase 04 |
| [ADR-029](ADR-029.md) | Deterministic Business Rejection Ordering, Explicit Failure Presence, and Boundary Advancement | Accepted | Phase 04 |
| [ADR-030](ADR-030.md) | `MUTATION_VERSION_EQUAL` Tombstone Absence and Version-Zero Policy | Accepted | Phase 04 |
| [ADR-031](ADR-031.md) | Bounded Incremental Incomplete-Tail Classifier for `VDBC` Transaction Frames | Accepted | Phase 04 |
| [ADR-032](ADR-032.md) | Single-Writer Transaction Preparation, Cancellation Boundary, and Atomic Publication | Accepted | Phase 04 |
| [ADR-033](ADR-033.md) | Shared Pure OS Durability Layer (`internal/fsutil`) for Phase 06 Storage Isolation | Accepted | Phase 06 |
| [ADR-034](ADR-034.md) | Consensus Store Binary Grammars (`VDBRID01`, `VDBRHS01`, `VDBRMF01`, `VDBRLG01`) | Accepted | Phase 06 |
| [ADR-035](ADR-035.md) | Atomic Hard State, Generation-Manifest Log Replacement, and Sticky Store Poisoning | Accepted | Phase 06 |
| [ADR-036](ADR-036.md) | Single-Owner `raft.Engine` Transition Machine Separated from Runtime IO | Accepted | Phase 06 |
| [ADR-037](ADR-037.md) | Timer Generations, Prioritized Fair Queues, and Per-Peer Replication Serialization | Accepted | Phase 06 |
| [ADR-038](ADR-038.md) | Current-Term Quorum Commitment, Leadership No-op, and Volatile Commit Reconstruction | Accepted | Phase 06 |
| [ADR-039](ADR-039.md) | Ordered Commit-Only Consumer Seam and Isolated Consensus Fixture Binary (`verityraftfixd`) | Accepted | Phase 06 |
| [ADR-040](ADR-040.md) | Pure MVCC View Factoring and Memory-Only Replicated State Machine (`internal/statemachine`) | Accepted | Phase 07 |
| [ADR-041](ADR-041.md) | Owner-Controlled Apply Waiters, Pre-Admission Cancel Arbitration, and 32 MiB Ingress Budget | Accepted | Phase 07 |
| [ADR-042](ADR-042.md) | Pinned Recovery Read Target (`LocalReadReady`) and Applied Leadership No-op Readiness (`LeaderAdmissionReady`) | Accepted | Phase 07 |
| [ADR-043](ADR-043.md) | Strict Client Envelope Codec (`internal/txncodec`), Explicit `LOCAL`/`HISTORICAL` Read Subset, and Phase 07 HTTP Boundaries | Accepted | Phase 07 |
| [ADR-044](ADR-044.md) | One-Attempt Client Helper (`internal/rsmclient`, `verityctl client`) and Isolated `-rsm` Crash/Pause Fixture | Accepted | Phase 07 |
| [ADR-045](ADR-045.md) | Fresh-Genesis Application Semantics Epoch (`VDBAPP01`) and Legacy Phase 07 Refusal | Accepted | Phase 08 |
| [ADR-046](ADR-046.md) | Unbounded Retained Accepted Session Results and Resource Limits | Accepted | Phase 08 |
| [ADR-047](ADR-047.md) | Consensus-Ordered Retries Without Local or Follower Cache Hits | Accepted | Phase 08 |
| [ADR-048](ADR-048.md) | Canonical 90-Byte Accepted Result Codec (`VDBRES01`) vs. Carrying Decision vs. Attempt Envelope | Accepted | Phase 08 |
| [ADR-049](ADR-049.md) | Combined Immutable Root Publication and Streaming `VDBSTA08` Logical Export | Accepted | Phase 08 |
| [ADR-050](ADR-050.md) | Durable Client Session File (`VDBCLI08`), Stable Lock Ownership, and Explicit Local Receipt | Accepted | Phase 08 |
| [ADR-051](ADR-051.md) | Reuse Existing Empty Internal No-op (`wire.EntryKindNoop`) for Per-Read Barriers | Accepted | Phase 09 |
| [ADR-052](ADR-052.md) | Exact Barrier Cutoff `B` Even When Backing Root Has Advanced | Accepted | Phase 09 |
| [ADR-053](ADR-053.md) | Conservative `min_version` Passive Waiting Without Barrier Chase Loops | Accepted | Phase 09 |
| [ADR-054](ADR-054.md) | Conservative Role-Change Authorization Policy for Read Barriers | Accepted | Phase 09 |
| [ADR-055](ADR-055.md) | Versioned `POST /v2/read` (Default `LINEARIZABLE`) and Preserved `/v1/read` Adapter | Accepted | Phase 09 |
| [ADR-056](ADR-056.md) | Bounded Read Resource Limits, `VersionNotifier`, and Bounded Linearizability Checker | Accepted | Phase 09 |
| [ADR-057](ADR-057.md) | Canonical `VDBSNP01` Recovery Snapshot Envelope Wrapping `VDBSTA08` | Accepted | Phase 10 |
| [ADR-058](ADR-058.md) | Single 136-Byte `VDBRMF02` Manifest for Atomic Log + Snapshot Selection | Accepted | Phase 10 |
| [ADR-059](ADR-059.md) | Local Checkpoint vs. Remote Install With Zero Compaction in Phase 10 | Accepted | Phase 10 |
| [ADR-060](ADR-060.md) | Contiguous Per-Chunk-Synced Staging and Receipt Semantics | Accepted | Phase 10 |
| [ADR-061](ADR-061.md) | Conservative Install Eligibility, Apply Fencing, and Base-Aware Raft | Accepted | Phase 10 |
