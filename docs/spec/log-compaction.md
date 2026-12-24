# VerityDB Safe Log Compaction & Generation Management (`FTTDB-P11-01`)

Normative implementation summary for Phase 11 (Milestone 11 of 15).

## 1. Two Distinct Histories
- **Physical Raft retention (`B+1..L`):** May shrink via compaction strictly to the exact selected, validated, committed, and confirmed-applied snapshot boundary `S` (`B <= S <= A <= P <= C <= L`). `S == B` is an idempotent no-op.
- **Logical MVCC & session retention (floor `0`):** Never pruned or evicted. Every historical key version, tombstone, delete/recreate transition, and accepted client result (`VDBRES01`, original outcome version `X`, fingerprint) survives compaction inside `VDBSNP01`.
- Zero new on-disk formats; `VDBRMF02` (136 bytes), `VDBSNP01`, `VDBRLG01` (72-byte header), and `VDBAPP01` semantics epoch `8` remain unchanged.

## 2. Compaction Transaction (`internal/raftstore/compact.go`)
1. `PrepareCompactionTicket(confirmedApplied)` pins the selected log generation `G` and selected snapshot generation `J`, computes the exact suffix SHA-256 over `S+1..L0` (including uncommitted suffix entries), and captures `mutationRev`.
2. `PrepareCompactedLog(ticket, maxPrepBytes, hook)` reserves `G2 > maxSeenGen`, writes a complete `VDBRLG01` header (`BaseIndex=S, BaseTerm=T`) + exact suffix frames, syncs, independently scans back with `ScanLogReader` verifying `CleanEOF`, exact record count, exact digest, and `LastPos == L0`, then promotes with `RenameNoReplace` + `SyncDir`.
3. `SelectCompacted(cand, confirmedApplied, hook)` revalidates `mutationRev`, manifest pair, selected snapshot, and `S <= A` under `Store.mu`. On any concurrent append, conflict rewrite, checkpoint advance, or remote install it returns `ErrStaleGeneration` without mutating authority. Otherwise it writes and syncs `VDBRMF02`, atomically renames, syncs dir, and swaps in-memory descriptors while preserving `hardstate.bin`, `commitIndex`, `consumedIndex`, `selfMatch`, `localReadReady`, and remote `matchIndex`.

## 3. Pin Registry & Restricted Reclamation
- `PinLog()` / `PinSelectedSnapshot()` return idempotent reference-counted handles protecting physical files from unlink.
- `ReclaimRetiredGenerations()` deletes only canonical unselected, unreserved, unpinned `raft-log-*.bin` / `raft-snapshot-*.bin` (and stale tool `.tmp` siblings) inside the exclusively locked node directory, skipping symlinks, subdirectories, `LOCK`, `identity.bin`, `hardstate.bin`, `raft-manifest.bin`, `app-semantics.bin`, unknown files, and external archives.
- Optional `EnableStartupCleanup` runs only after authoritative pair validation and `SyncDir`.

## 4. Automatic Scheduler-Driven Snapshot Catch-Up (`internal/raft/`)
- Single active replication path per peer (`AppendEntries` or `InstallSnapshot`).
- When `p.nextIndex - 1 < e.basePos.Index && p.matchIndex < e.basePos.Index`, the scheduler emits `Effects.SendSnapshots` automatically (no clamping over missing history, no forced install).
- `ReceiptStaged` never advances `matchIndex`; correlated current-term `ReceiptInstalled` advances `matchIndex = max(matchIndex, S)` and `nextIndex = max(nextIndex, S+1)`, then resumes ordinary suffix `AppendEntries`.

## 5. Conservative Policy (`internal/compaction/coordinator.go`)
- Reference defaults: `10,000` retained entries OR `64 MiB` record bytes (excluding header); min progress `1,000` entries OR `8 MiB`; min interval `30s`; max backoff `5m`; prep cap `256 MiB`; single coalesced job per node; explicit `Enabled` flag.
- Disabling automatic maintenance never rolls back a durable base or blocks required snapshot catch-up.

## 6. Deferred Features
- MVCC history pruning and client session eviction.
- Dynamic membership, sharding, arbitrary-file restore, reverse downgrade of compacted directories, and mixed-version rolling upgrades.
- Complete cluster launcher, container packaging, and retry-aware SDK (Phase 12).
