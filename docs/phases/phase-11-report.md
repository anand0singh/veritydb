# VerityDB Phase 11 Report — Safe Log Compaction & Generation Management

**Specification:** `FTTDB-P11-01` rev 1.0 (Milestone 11 of 15)  
**Authoritative Decision:** **`GO`** (`authoritative_linux_verified: true`)  
**Authoritative Run:** `20261224T185535Z-7462` on commit `d367d0d` (`linux/amd64`, `go1.27.1`, `CGO_ENABLED=1`, `ext4`, clean tree)  
**Source Tree Digest:** `398508a55dfb278eb4fb5a25569cc58fc3d0798b200f01151e737ba68c7d1ced`  
**Artifacts:** [verification.json](../../artifacts/phase-11/20261224T185535Z-7462/verification.json)

---

## 1. Summary of Delivered Scope
- **No new on-disk formats; epoch `8` preserved:** Reuses Phase 10's 136-byte `VDBRMF02` manifest, canonical `VDBSNP01` snapshot envelope, and 72-byte `VDBRLG01` log header. MVCC history pruning and session eviction remain disabled (logical retention floor `0`).
- **Compaction store, strict lookup & pin registry (`internal/raftstore/compact.go`, `store.go`, `manifest_v2.go`):**
  - Typed sentinel errors: `ErrCompacted`, `ErrUnavailableIndex`, `ErrStaleGeneration`, `ErrNoEligibleSnapshot`, `ErrMaintenanceBusy`, `ErrResourceLimit`, `ErrCorruptSelected`.
  - Strict base-aware `TermStrict`, `EntryStrict`, and half-open `ReadRange` with overflow/inversion guards.
  - Reference-counted `LogHandle` / `SnapshotHandle` pins (`PinLog`, `PinSelectedSnapshot`) and in-incarnation non-reuse reservation sets.
  - Two-phase optimistic compaction (`PrepareCompactionTicket` -> `PrepareCompactedLog` -> `SelectCompacted`) preserving exact uncommitted suffix frames `S+1..L0`, independently verifying via `ScanLogReader`, revalidating `mutationRev` + manifest + snapshot + `S <= A` before atomic `VDBRMF02` rename + `SyncDir`, and never modifying `hardstate.bin`, `commitIndex`, `consumedIndex`, `selfMatch`, or remote `matchIndex`.
  - Restricted `ReclaimRetiredGenerations` (canonical unselected/unreserved/unpinned files inside the exclusively locked directory only; skips symlinks, subdirectories, `LOCK`, `identity.bin`, `hardstate.bin`, `raft-manifest.bin`, `app-semantics.bin`, unknown files, active staging files, and external archives). Optional `EnableStartupCleanup` runs only after authoritative pair validation and `SyncDir`.
- **Automatic scheduler-driven snapshot catch-up (`internal/raft/{types,engine,install,node}.go`):**
  - Single active replication path per peer (`AppendEntries` or `InstallSnapshot`).
  - When `p.nextIndex - 1 < e.basePos.Index && p.matchIndex < e.basePos.Index`, the scheduler emits `Effects.SendSnapshots` automatically (no clamping over missing history, no forced install).
  - `SendSnapshotToPeer` pins the selected snapshot handle for the full transfer duration. `ReceiptStaged` never advances match; correlated current-term `ReceiptInstalled` advances `matchIndex = max(matchIndex, S)` and `nextIndex = max(nextIndex, S+1)`.
- **Conservative compaction coordinator (`internal/compaction/coordinator.go`):**
  - Reference defaults: `10,000` retained entries OR `64 MiB` record bytes (excluding header); min progress `1,000` entries OR `8 MiB`; min interval `30s`; max backoff `5m`; prep cap `256 MiB`; single coalesced job per node; explicit `Enabled` flag; injected monotonic clock.
- **Server & fixture wiring (`internal/server/{client_api,consensus}.go`, `verityraftfixd`):**
  - Exposes `ConsensusStatus.Storage` (`*raftstore.StorageMetrics`), adds `log-compaction-v1` and `generation-reclamation-v1` to `SupportedCapabilities`, and removes `log-compaction (Phase 11)` from `UnsupportedCapabilities` (leaving `cluster-launcher-and-session-sdk (Phase 12)`).
  - Fixture control ops: `compact`, `reclaim`, `storage_metrics`, `compact_counters`, `arm_compact_pause`.

---

## 2. Authoritative WSL2 Verification Results (`20261224T185535Z-7462`)

| Check | Status | Duration |
|---|---|---:|
| `gofmt_check` | `PASS` | 0 ms |
| `go_vet` | `PASS` | 497 ms |
| `go_build_all` | `PASS` | 2,208 ms |
| `test_raftstore_compact` | `PASS` | 461 ms |
| `test_compaction_policy` | `PASS` | 366 ms |
| `test_raft_compact` | `PASS` | 521 ms |
| `test_requirements_registry` | `PASS` | 669 ms |
| `go_test_race_all` (`go test -race -count=1 ./...`) | `PASS` (0 data races) | 136,067 ms |
| `test_p11_processes` (`TestP11INT`) | `PASS` | 7,584 ms |
| `bench_compaction` | `PASS` | 590 ms |

**Totals:** `10` passed, `0` failed, `0` blocked → **`GO`**.

### Key Measured Evidence
- **Mandatory 3-process automatic offline-follower workflow (`p11_int01_summary.json`):**
  - `leader_id`: `node-3`, `follower_id`: `node-1` (stopped cleanly at index `4`).
  - `orig_xfer_version`: `3`, `snap_target_base`: `12`, `final_commit`: `13`.
  - **Physical log reclamation on `node-3`:** `active_log_before` **`25,634` B** → `active_log_after` **`72` B** (exact header-only `VDBRLG01`), `reclaimed_bytes` **`25,634` B** (`raft-log-00000000000000000001.bin` physically removed; only `raft-log-00000000000000000002.bin` + `raft-snapshot-00000000000000000001.bin` remain).
  - **Automatic catch-up (no forced `send_snapshot`):** `auto_snapshot_fired: true`; `node-1` automatically installed `BaseIndex=12` and converged with `node-2` and `node-3` at `final_commit=13` to identical `VDBSTA08` SHA-256 `043c64ae981cbb73f3c727564a79b8c3557d228331a597905d033eabd232568b`.
  - **Historical read below base:** `AT_VERSION 3` (`< B=12`) returned exact `875/425` at mutation version `3`.
  - **Post-kill compacted successor replay:** Killed `node-3`; **`node-1` legally won election as `successor_id`**; retrying the original transfer returned **`ACCEPTED_REPLAY`** with exact original version `3`, exact canonical result bytes, balances **`A: 875, B: 425, total: 1300`**, followed by old rejection replay, fresh write, and fresh `LINEARIZABLE` strong read.
- **Compacted restart (`TestP11INT02`) & kill-before-publish (`TestP11INT04`):** Both passed cleanly on authoritative files only.
- **10 compacted leader-kill recovery trials (`p11_int09_trials.json`):**
  - `kill_to_leader_ms`: min `250.086`, median `273.337`, max `334.947`
  - `kill_to_new_write_ms`: min `251.984`, median `275.250`, max `337.222`
  - `kill_to_read_ms`: min `253.391`, median `276.848`, max `339.222`
- **Compaction & recovery benchmark (`linux/amd64`, `ext4`, `bench_compaction.log`):**
  - `compact_select_reclaim_200`: `346,850 ns/op` (`84,215 B/op`, `795 allocs/op`)
  - `compacted_recovery_180_plus_20`: `1,314,740 ns/op` (`772,753 B/op`, `2,976 allocs/op`)

---

## 3. Earlier Run Note (Resolved Before `GO`)
- Run `20261224T185140Z-6107` (`1171819`): `9/10 PASS`, `0` data races, `0` functional failures. The sole failure was the old Phase 10 assertion in `tests/snapshot_process_test.go:348` expecting `log-compaction (Phase 11)` in `UnsupportedCapabilities`. Updated in `d367d0d` to assert `Phase 12` remains unsupported.

---

## 4. Known Limitations & Phase 12 Handover
- Optimistic compaction aborts and defers (`ErrStaleGeneration`) under continuous write pressure; no lock-free progress guarantee.
- Total database directory size may grow on unique-key or unique-session workloads because logical MVCC and session retention floor remains `0`.
- Reverse downgrade of compacted directories to pre-Phase-10 binaries is unsupported.
- Ready for **Phase 12** (complete retry-aware client SDK, cluster launcher, and container packaging).

## 5. Commits
- `1171819`: Phase 11 implementation (28 files, +3111/-53)
- `d367d0d`: Update Phase 10 capability assertion after `log-compaction-v1` shipped
