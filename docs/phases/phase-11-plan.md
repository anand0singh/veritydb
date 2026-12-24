# VerityDB Phase 11 Plan — Safe Log Compaction & Generation Management

**Specification:** `FTTDB-P11-01` rev 1.0 (Milestone 11 of 15)  
**Baseline:** Phase 10 `GO` at `969b30c` (`20261224T003614Z-4010`, `linux/amd64`, `CGO_ENABLED=1`, `-race`, `12/12 PASS`, `0` races)

## Implementation Slices
1. **ADRs (`ADR-062`..`ADR-066`)** documenting exact Phase 11 storage, pinning, reclamation, scheduling, and automatic catch-up contracts.
2. **Compaction Store & Pin Registry (`internal/raftstore/compact.go`, `store.go`, `manifest_v2.go`):**
   - Typed errors (`ErrCompacted`, `ErrUnavailableIndex`, `ErrStaleGeneration`, `ErrNoEligibleSnapshot`, `ErrMaintenanceBusy`, `ErrResourceLimit`, `ErrCorruptSelected`).
   - Base-aware strict lookup (`TermStrict`, `EntryStrict`, half-open `ReadRange`), `mutationRev`, reference-counted log/snapshot handles, and in-incarnation non-reuse reservation sets.
   - Two-phase optimistic compaction (`PrepareCompactionTicket`, `PrepareCompactedLog`, `SelectCompacted`) reusing `VDBRMF02` (136B) and `VDBRLG01` (72B) with exact uncommitted suffix preservation and independent readback verification.
   - Restricted orphan reclamation (`ReclaimRetiredGenerations`) and optional startup cleanup after directory durability barrier.
3. **Automatic Snapshot Catch-Up (`internal/raft/{engine,install,node,types}.go`):**
   - Single active path per peer; when `p.nextIndex - 1 < e.basePos.Index && p.matchIndex < e.basePos.Index`, emit `Effects.SendSnapshots` automatically instead of clamping over missing history.
   - Base-aware `ConflictCompactedBoundary` handling and `AdvanceBaseAfterCompaction`.
4. **Compaction Coordinator & Policy (`internal/compaction/coordinator.go`):**
   - Configurable thresholds (`10,000` entries / `64 MiB`), min progress (`1,000` entries / `8 MiB`), min interval (`30s`), prep cap (`256 MiB`), single coalesced job, injected monotonic clock, exponential backoff, explicit enable flag.
5. **Server, CLI & Fixture Wiring (`internal/server/*`, `internal/testkit/raftfix/*`):**
   - Storage status/metrics, `compact`/`reclaim`/`storage_metrics`/`arm_compact_pause` fixture ops, updated capabilities (`log-compaction-v1`, `generation-reclamation-v1`).
6. **Tests & Benchmarks (`internal/raftstore/compact_test.go`, `internal/raft/compact_test.go`, `internal/compaction/coordinator_test.go`, `tests/compact_process_test.go`, `tests/compact_bench_test.go`):**
   - Real 3-process offline-follower automatic catch-up without forced `send_snapshot`, physical old-log removal, compacted restart with only authoritative files, post-ack leader kill with compacted successor session replay (`875/425`, total `1300`, original `X`), concurrent writes during compaction, mixed compacted bases restart, real log reduction & growth measurements, 10 recovery trials.
7. **Harness, Docs & Authoritative WSL2 Gate:**
   - `scripts/phase11/main.go`, `Makefile` (`verify-phase-11`), `docs/spec/log-compaction.md`, `docs/requirements.{json,md}`, direct adversarial audit, WSL2 `CGO_ENABLED=1` `-race` `GO`, `docs/phases/phase-11-report.md`.
