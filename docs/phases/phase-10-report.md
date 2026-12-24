# VerityDB Phase 10 Report — Recovery Snapshots and Installation

**Specification:** `FTTDB-P10-01` rev 1.0 (Milestone 10 of 15)  
**Authoritative Decision:** **`GO`** (`authoritative_linux_verified: true`)  
**Authoritative Run:** `20261224T003614Z-4010` on commit `942fbaa` (`linux/amd64`, `go1.27.1`, `CGO_ENABLED=1`, `ext4`, clean tree)  
**Source Tree Digest:** `d68d5ffcd8ba253a47c083c9d95bb83680e36cacae38fd601b799ed33373a1fe`  
**Artifacts:** [verification.json](../../artifacts/phase-10/20261224T003614Z-4010/verification.json)

---

## 1. Summary of Delivered Scope
- **Canonical `VDBSNP01` envelope (`internal/snapshot/format.go`, `internal/snapshot/import.go`):** 128-byte big-endian header, exact `cluster_id` bytes, exact canonical `VDBSTA08` combined state body (MVCC histories + durable client session records), 32-byte trailer SHA-256, 4 integrity domains, cross-section semantic validation, and independent re-export digest verification. `VDBAPP01` semantics epoch remains `8`.
- **Atomic `VDBRMF02` dual-selection manifest (`internal/raftstore/manifest_v2.go`, `format.go`, `store.go`):** 136-byte big-endian record at `raft-manifest.bin` selecting both `raft-log-%020d.bin` and optional `raft-snapshot-%020d.bin` while preserving read compatibility for legacy 72-byte `VDBRMF01`.
  - **Local checkpoint** (`SelectLocalCheckpoint` / `CaptureLocalCheckpoint`): upgrades manifest to `VDBRMF02`, preserves `BaseIndex` and `selected_log_generation`, and retains all log entries.
  - **Remote install** (`InstallSnapshotPair`): writes a new compatible `VDBRLG01` generation at base `(S, T)`, retains matching suffix entries when `term(S) == T`, discards only incompatible uncommitted suffixes logically, **retains all old physical log and snapshot files**, preserves `hardstate.bin` untouched, and atomically flips `raft-manifest.bin` last.
- **Bounded chunked transfer & staging (`internal/snapshot/staging.go`, `capture.go`):** Reuses `VDBRPC01` `MethodInstallSnapshot` on `/peer/v1/snapshot-chunk`, single active inbound stream per receiver, contiguous prefix starting at offset `0`, per-chunk `Sync()`, exact-byte duplicate verification, abort on differing duplicate or higher-term preemption.
- **Base-aware Raft & decoupled coordinator (`internal/raft/{types,quorum,engine,node,install}.go`, `internal/server/consensus.go`):** Supports nonzero `BaseIndex`, `TermAt(B)`, header-only base `RequestVote` freshness, `AppendEntries` at `prev == B` and `ConflictCompactedBoundary` hints without fabricating `matchIndex`, `applyGen` fencing for stale consumer acks, conservative `S > A && S >= C` install eligibility, and pure layering via `SnapshotCoordinator` / `PreparedSnapshot` interfaces (preserving `TestP06INT11` and `TestP07INT10` isolation invariants).
- **Explicit exclusions retained:** No automatic log prefix compaction or deletion of donor/old recipient log generations (Phase 11), no MVCC pruning, no session eviction, no arbitrary-file restore, no dynamic membership, and no cluster launcher/SDK packaging (Phase 12).

---

## 2. Authoritative WSL2 Verification Results (`20261224T003614Z-4010`)

| Check | Status | Duration |
|---|---|---:|
| `gofmt_check` | `PASS` | 0 ms |
| `go_vet` | `PASS` | 325 ms |
| `go_build_all` | `PASS` | 1,809 ms |
| `test_snapshot` | `PASS` | 435 ms |
| `test_raftstore_v2` | `PASS` | 391 ms |
| `test_raft_install` | `PASS` | 485 ms |
| `test_snaporacle` | `PASS` | 343 ms |
| `test_requirements_registry` | `PASS` | 689 ms |
| `go_test_race_all` (`go test -race -count=1 ./...`) | `PASS` (0 data races) | 125,658 ms |
| `test_p10_processes` (`TestP10INT`) | `PASS` | 4,859 ms |
| `fuzz_decode_snapshot` (`-fuzztime=5s`) | `PASS` | 5,717 ms |
| `bench_recovery` | `PASS` | 548 ms |

**Totals:** `12` passed, `0` failed, `0` blocked → **`GO`**.

### Key Evidence
- **3-process multi-chunk install (`p10_int01_summary.json`):** Leader `node-3` captured local checkpoint at `snap_target=6` (`raft-snapshot-00000000000000000001.bin`, retaining `raft-log-00000000000000000001.bin`), streamed `3,137` bytes across **`7` chunks** over HTTP `/peer/v1/snapshot-chunk` to isolated follower `node-1` (`receipt: "installed"`), verified `BaseIndex=6` and idempotent re-send `receipt: "installed"`, retained old recipient log `raft-log-00000000000000000001.bin` alongside `raft-log-00000000000000000002.bin`, and converged all 3 processes at `final_commit=7` to identical `VDBSTA08` SHA-256 `4b92fb0dc37f13d4e7abe2f0199328727e9229ea8639f8c2fac8c53d6e6648cf`.
- **Kill after `VDBRMF02` rename before root publication (`TestP10INT03`):** Brutally killed follower at `before_snap_publish`, restarted cleanly straight from nonzero `BaseIndex == snapTarget`, converged to exact `VDBSTA08` digest, replayed original transfer at original version, elected a successor after leader stop, and served a `LINEARIZABLE` read.
- **Mixed checkpoints full restart (`TestP10INT06`):** All 3 nodes restarted cleanly (checkpointed leader `BaseIndex=0, SnapshotIndex=S` + uncheckpointed followers), matched exact `VDBSTA08` digest, and served post-restart `LINEARIZABLE` read.
- **10 recovery trials (`p10_int09_trials.json`):**
  - `restart_ready_ms`: min `37.343`, median `37.831`, max `68.755`
  - `post_write_ms`: min `1.416`, median `1.469`, max `1.536`
  - `post_read_ms`: min `1.137`, median `1.296`, max `1.533`
- **Recovery benchmark (`linux/amd64`, `bench_recovery.log`):**
  - `genesis_replay_200`: `1,915,475 ns/op` (`3,034,170 B/op`, `7,197 allocs/op`)
  - `snapshot_180_plus_suffix_20`: `1,066,580 ns/op` (`772,749 B/op`, `2,976 allocs/op`) — **1.80× faster, 3.93× fewer bytes allocated** (including full SHA-256, cross-section validation, and re-export verification).
- **Fuzz smoke (`fuzz_decode_snapshot.log`):** `354,994` executions in `5.368s` (`62,691/sec`), `3` new interesting corpus entries, `0` crashes/panics.

---

## 3. Earlier Run Notes (Resolved Before `GO`)
1. Run `20261224T002813Z-1367` (`1be3bb7`): `11/12 PASS`, `0` data races; `TestP06INT11` and `TestP07INT10` flagged `internal/raft` importing `internal/storage/mvcc`. Fixed cleanly in `0840dc0` by introducing `SnapshotCoordinator` / `PreparedSnapshot` interfaces hosted by `server/consensus.go`.
2. Run `20261224T003245Z-3195` (`0840dc0`): `11/12 PASS`, `0` data races, both isolation audits green; `TestP05LIF06CancellationRaceHTTP` hit a pre-existing timing race checking `InflightIncoming == 0` immediately after `cancel()` without waiting for handler `defer`. Fixed in `942fbaa` by polling up to `500ms`.

---

## 4. Commits
- `1be3bb7`: Phase 10 implementation (42 files, +5804/-173)
- `0840dc0`: `SnapshotCoordinator` decoupling from `mvcc`/`session`/`snapshot`
- `942fbaa`: `TestP05LIF06CancellationRaceHTTP` cleanup poll under `-race`
