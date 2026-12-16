# VerityDB Phase 03 Completion Report

**Phase:** 03 of 15 — Multiversion storage, immutable version histories, pinned snapshots, and exact historical reads  
**Phase Specification:** `FTTDB-P03-01` (rev 1.0)  
**Parent Contracts:** `FTTDB-MASTER-01` (rev 1.0), `FTTDB-P01-01`, `FTTDB-P02-01`  
**Verification Run ID:** `run-20261215T233148Z-6612`  
**Evidence Manifest:** [`artifacts/phase-03/run-20261215T233148Z-6612/manifest.json`](../../artifacts/phase-03/run-20261215T233148Z-6612/manifest.json)

---

## 1. Executive Decision

**Decision: NO-GO** (blocked on missing host `-race` C compiler toolchain and unexecuted authoritative Linux local-filesystem target)

- **25 of 26** checks in `run-20261215T233148Z-6612` **PASSED** on `windows/amd64` (`go1.27.1`, `NTFS`), including `gofmt -l .`, `go vet ./...`, cross-target `GOOS=linux GOARCH=amd64 go vet ./...`, binary builds, CLI MVCC workflow smokes, full unit/model/concurrency/compatibility/export tests (`go_test_all`, `TestRequirementsRegistryConsistency`), 3× storage repeatability (`go_test_storage_repeat`), explicit OS subprocess kill MVCC crash suite (`go_test_mvcc_crash_explicit`), storage statement coverage (`68.4%`), bounded codec fuzzing (`FuzzDecodeFrame`: `525,621` execs; `FuzzFramePrefix`: `837,633` execs), and microbenchmarks (`go_bench_storage`).
- **Two mandatory environment gates prevent issuing `GO`:**
  1. `go_test_race` (`go test -race -count=1 ./...`) is **BLOCKED** (exit `2`: `go: -race requires cgo; enable cgo by setting CGO_ENABLED=1`) because this host has `CGO_ENABLED=0` and lacks `gcc`/`clang`, WSL, or Docker.
  2. `FTTDB-P03-01` §12 designates a Linux local filesystem as the authoritative durability & concurrency gate environment (`authoritative_linux_verified: false` on `windows/amd64`).
- **Action required for `GO`:** Execute `go run ./scripts/phase03` (or `make verify-phase-03`) on a cgo/gcc-capable Linux local filesystem host.

---

## 2. Baseline Verification, Environment, and Package Graph

- **Pre-change Baseline:** Confirmed unmodified Phase 02 working tree passed `make fmt-check vet test` cleanly prior to Phase 03 edits (`run-20261215T213228Z-25932` preserved under `artifacts/phase-02/`).
- **Environment:** `go version go1.27.1 windows/amd64`, `CGO_ENABLED=0`, `GOTOOLCHAIN=auto`, CPU `Intel(R) Core(TM) i5-10300H CPU @ 2.50GHz`, filesystem `NTFS` (`D:`), `source_identifier: working-tree-no-git-repo`.
- **Module Packages (14 total):** `veritydb/cmd/{veritycluster,verityctl,verityd}`, `veritydb/internal/{config,model,storage,storage/journal,storage/mvcc,testkit}`, `veritydb/pkg/protocol`, `veritydb/scripts`, `veritydb/scripts/{phase02,phase03}`, `veritydb/tests`. No external third-party dependencies were added.

---

## 3. Changed/Created Files and Actual Implemented Capabilities

### New & Updated Source Packages
- **Pure MVCC Engine (`internal/storage/mvcc`):**
  - [`root.go`](../../internal/storage/mvcc/root.go): Immutable `Root` (`version`, `retentionFloor = 0`, `keys`, `liveCount`, `totalRecords`), zero exported struct fields, `LookupStatus` (`NEVER_MUTATED`, `PRESENT`, `DELETED`), `RecordKind` (`KindPut`, `KindDelete`), `ApplyPut`, `ApplyDelete`, atomic `ApplyBatch` (Phase 04 seam), checked `MaxUint64` continuity, binary search via unsigned `>` (`LookupAt`, `LookupLatest`), capacity-isolated `appendIsolated`, map sharing on absent deletes, `SnapshotAt`, `HistoryStatsAt`, `HistoryAt`, `VisitHistoryAt`, and single-use `Builder` with irreversible `Freeze()`.
  - [`root_whitebox_test.go`](../../internal/storage/mvcc/root_whitebox_test.go) & [`root_test.go`](../../internal/storage/mvcc/root_test.go): Discontinuity rejections, injected `MaxUint64` lookup & overflow checks, spare-capacity COW branch canary test, Section 3.3 pure walk, builder buffer-reuse & post-`Freeze()` safety.
- **Durable MVCC Store Controller & Views (`internal/storage`):**
  - [`view.go`](../../internal/storage/view.go): GC-retained immutable `*ReadView` (no OS files/locks, zero-value fail closed `ErrInvalidCommand`), `VersionedItem` (separating `MutationIndex` > 0 only for `Found` and `TombstoneVersion` > 0 only for `Deleted`), `VersionedRead`, `BatchRead`, `Get`, and ordered duplicate-preserving `GetMany` (batch limit default `256` + checked `DefaultMaxReadResponseBytes = 16 MiB`).
  - [`store.go`](../../internal/storage/store.go): Single immutable `*mvcc.Root` guarded by `writeMu -> stateMu`; private root preparation prior to WAL I/O; atomic swap post-`Sync()`; `AcquireLatest`, `AcquireAt` (`ErrVersionNotApplied` nonblocking), `GetLatest`, `GetAt`, `GetManyLatest`, `GetManyAt`, Phase 02-compatible `Get`, `OpenLocal` / `VerifyLocal` replaying `VDBLOC01` via `mvcc.Builder`, expanded `StoreStatus` & `TestHooks`.
  - [`export.go`](../../internal/storage/export.go): Unchanged `VDB-DIAG-01` (`ExportCurrent`, `ExportAt`) plus canonical `VDB-HISTORY-01` (`ExportHistory`, `ExportHistoryAt`, streaming `ExportHistoryTo`, `ExportHistoryToAt`, and `ReadView` equivalents) enforcing `MaxExportBytes` cleanly and treating stream sink `io.Writer` failures as `ErrIO` without poisoning `LocalStore`.
- **Protocol, CLI, Oracle, Verification, & Docs:**
  - [`pkg/protocol/protocol.go`](../../pkg/protocol/protocol.go): Bumped `PhaseIdentifier = "phase-03"`, `BuildVersion = "0.3.0-local-mvcc"`, added strict `Uint64String`.
  - [`cmd/verityctl/main.go`](../../cmd/verityctl/main.go): Added `local get --at-version N` (distinct from omitted latest), `local get-many` (ordered repeatable `--key`/`--key-b64` and strict `--keys-json`), `local export --history [--at-version N] [--out FILE]` (rejecting `--out` targeting or resolving inside store directory), updated `local status` and `capabilities`.
  - [`internal/testkit/mvcc_oracle.go`](../../internal/testkit/mvcc_oracle.go): Independent sequential operation-slice oracle (no `internal/storage` / `mvcc` imports) computing `LookupAt`, `ReplayHistoriesAt`, `VDB-DIAG-01`, and `VDB-HISTORY-01`.
  - [`scripts/phase03/main.go`](../../scripts/phase03/main.go) & [`Makefile`](../../Makefile): `make verify-phase-03`.
  - Specs & ADRs: [`docs/spec/mvcc.md`](../spec/mvcc.md), [`docs/spec/local-storage.md`](../spec/local-storage.md), [`docs/spec/local-journal.md`](../spec/local-journal.md), [`docs/spec/errors.md`](../spec/errors.md), [`docs/architecture.md`](../architecture.md), [`ADR-022`](../adr/ADR-022.md)–[`ADR-026`](../adr/ADR-026.md), [`docs/requirements.md`](../requirements.md), [`docs/requirements.json`](../requirements.json), [`README.md`](../../README.md).

### Explicitly Deferred Scope (Phases 04–15)
- Multi-key atomic write transactions, assertions, and `AddInt64` (`Phase 04`); network transport & Raft (`Phases 05–07`); session deduplication (`Phase 08`); linearizable quorum read barriers (`Phase 09`); durable recovery snapshots & log/history compaction (`Phases 10–11`); SDK, Compose, and cluster campaigns (`Phases 12–15`).

---

## 4. Architecture Decisions, Compatibility, and Proof Summary

- **ADRs (`ADR-022`–`ADR-026`):** All self-reviewed by the implementing engineering agent; no external human sign-off claimed.
- **Physical WAL Compatibility (`P03-REC-01`):** `VDBLOC01`/`VL01` bytes are **completely unchanged**. Verified against BOTH Phase 02's [`golden_4cmd_wal.hex`](../../internal/storage/journal/testdata/golden_4cmd_wal.hex) and an independently PowerShell-constructed 10-command Phase 02 fixture [`phase02_compat_wal.hex`](../../internal/storage/testdata/phase02_compat_wal.hex) (`431` bytes, SHA-256 `0dec9f8a393a07de7381c6ac5f1b7fdc2ee689eaa12f79860ba46cad1d7004e8`; legacy Phase 02 binary executable itself was not run separately; conformance verified against the independent fixture and Phase 02 `journal.ScanReader`). WAL bytes & SHA-256 remained identical before/after read-only MVCC access, and post-Phase-03 appends validated cleanly under `journal.ScanReader`.
- **`VDB-HISTORY-01` Golden Fixtures:** Independently generated in PowerShell:
  - [`golden_history_empty.hex`](../../internal/storage/testdata/golden_history_empty.hex): `38` bytes (`BoundaryVersion=0, Floor=0, KeyCount=0`), SHA-256 `d4e16434f09b210c7b4450e5d7566e1ef9be008f183b97aef98e19285f7ec600`.
  - [`golden_history_sample.hex`](../../internal/storage/testdata/golden_history_sample.hex): `104` bytes (`Put("a","")`, `Delete("a")`, `Put("b","x")`), SHA-256 `a7e17a23e1c118029f1bd90001b9825c4e9d02631670062440cd8d2d96a6d681`.
- **Correctness Proof Summary ([`docs/spec/mvcc.md`](../spec/mvcc.md) §7):**
  - *Prefix history induction:* Base root `(0, {})` answers `NEVER_MUTATED`; inductive transition `i-1 -> i` appends only at `i == applied + 1`, isolates modified slice capacities (`make(..., len+1)`), clones `keys` (sharing only on no-effect absent deletes), and matches naive prefix replay. Private `mvcc.Builder` enforces identical rules and freezes irreversibly (`b.keys = nil`) prior to store publication.
  - *Publication linearization & limitations:* Candidate roots stay private under `writeMu` until `walFile.Sync()` returns `nil`; `stateMu.Lock()` atomically swaps `s.root`. Readers release `stateMu.RLock()` immediately after capturing immutable `*mvcc.Root`. Guarantees assume crash-stop/recovery without Byzantine tampering or disks lying about `fsync`.

---

## 5. Adversarial Code Review Summary (`security-critic`)

Prior to the final verification run (`run-20261215T233148Z-6612`), an adversarial review (`327536a2`) inspected all Phase 03 code and found **1 HIGH**, **1 MEDIUM**, and **3 LOW** defects (core MVCC/locking/ownership internals passed clean):
1. **[HIGH]** `validateSafeExportOutPath` permitted case-insensitive/symlink aliases (`LOCAL.WAL`, `DB\local.wal`) to overwrite store WAL/LOCK. -> **Fixed:** resolved symlinks (`filepath.EvalSymlinks`), checked `strings.EqualFold` + `os.SameFile` on parent directory and reserved store files, and held `LOCK` until write completion.
2. **[MEDIUM]** Writing `--out` files/temps inside `storeDir` broke `OpenLocal`/`VerifyLocal` directory hygiene. -> **Fixed:** prohibited all `--out` paths resolving inside `storeDir`.
3. **[LOW]** Missing `!st.Mode().IsRegular()` check for non-regular targets. -> **Fixed.**
4. **[LOW]** `(*LocalStore).Status()` lacked nil-receiver guard. -> **Fixed.**
5. **[LOW]** `verityctl local export --history --out` created temp file before validating `--at-version`. -> **Fixed** (acquire `ReadView` first).
Regression tests for all fixes passed in [`tests/mvcc_cli_test.go`](../../tests/mvcc_cli_test.go) and [`internal/storage/mvcc_history_test.go`](../../internal/storage/mvcc_history_test.go).

---

## 6. Safety Invariant Status (`P03-INV-01`..`P03-INV-16`, `MVCC-01`)

| ID | Status | Owner | Supporting Test(s) |
|---|---|---|---|
| `MVCC-01` | **PASS** (Win NTFS; `-race`/Linux pending) | `mvcc`, `storage` | `TestReferenceWorkedHistory3_3`, `TestSeededHistoricalOracleExploration`, `TestMVCCCLIWorkflow` |
| `P03-INV-01` | **PASS** | `mvcc`, `storage` | `TestMVCCEmptyRootAndZero`, `TestMVCCTransitionRejectsDiscontinuity` |
| `P03-INV-02` | **PASS** | `mvcc` | `TestMVCCOverwriteAndBoundarySearch`, `TestMVCCTransitionRejectsDiscontinuity` |
| `P03-INV-03` | **PASS** | `mvcc` | `TestMVCCSameValuePutCreatesVersion`, `TestMVCCAbsentDeleteBoundaryOnly` |
| `P03-INV-04` | **PASS** | `mvcc` | `TestMVCCDeleteRepeatedDeleteRecreate`, `TestReferenceWorkedHistory3_3` |
| `P03-INV-05` | **PASS** | `mvcc` | `TestMVCCEmptyZeroByteVsAbsent`, `TestMVCCBinaryKeysBoundsAndComparison` |
| `P03-INV-06` | **PASS** | `mvcc`, `storage` | `TestMVCCFutureBoundaryAndMaxArithmetic`, `TestReferenceWorkedHistory3_3` |
| `P03-INV-07` | **PASS** | `mvcc` | `TestMVCCIndependentBranchesSpareCapacity`, `TestViewLatestCaptureRemainsPinned` |
| `P03-INV-08` | **PASS** | `storage`, `mvcc` | `TestViewCallerBufferOwnership`, `TestViewReturnedBufferOwnership` |
| `P03-INV-09` | **PASS** | `storage` | `TestNoMixedRootGetMany`, `TestViewHistoricalCaptureFromLaterRoot` |
| `P03-INV-10` | **PASS** | `storage` | `TestPrivatePrepareInvisible`, `TestDurableNotPublishedBoundary`, `TestPublishedBeforeAckLinearizability` |
| `P03-INV-11` | **PASS** | `storage` | `TestViewClosedStoreLifetime`, `TestViewPoisonedStoreLifetime` |
| `P03-INV-12` | **PASS** | `storage` | `TestReplayFullHistoryEquivalence`, `TestGoldenPhase02JournalCompatibility` |
| `P03-INV-13` | **PASS** | `storage`, `journal` | `TestEligibleTailPreservesFullHistory`, `TestCorruptionAndIOErrorsFailClosedHistory` |
| `P03-INV-14` | **PASS** | `storage` | `TestGoldenPhase02JournalCompatibility`, `TestExportNotRecoveryAuthority` |
| `P03-INV-15` | **PASS** | `storage` | `TestHistoryExportGoldenAndEmpty`, `TestHistoricalExportOmitsFuture`, `TestPinnedExportDuringWrites` |
| `P03-INV-16` | **PASS** | `mvcc`, `storage` | `TestMVCCFutureBoundaryAndMaxArithmetic`, `TestViewWholeBatchValidationLimits`, `TestExportLimitsAndSinkFailures` |

---

## 7. Mandatory Verification Catalog Status (All 53 Cases)

| ID Range | Executed Tests | Status & Notes |
|---|---|---|
| `P03-HIST-01`..`10` | `TestMVCCEmptyRootAndZero`, `TestMVCCOverwriteAndBoundarySearch`, `TestMVCCSameValuePutCreatesVersion`, `TestMVCCAbsentDeleteBoundaryOnly`, `TestMVCCDeleteRepeatedDeleteRecreate`, `TestMVCCEmptyZeroByteVsAbsent`, `TestMVCCBinaryKeysBoundsAndComparison`, `TestMVCCFutureBoundaryAndMaxArithmetic`, `TestMVCCTransitionRejectsDiscontinuity`, `TestReferenceWorkedHistory3_3` | **PASS** (all 10 passed in `mvcc` whitebox/unit and real NTFS store tests) |
| `P03-VIEW-01`..`09` | `TestViewLatestCaptureRemainsPinned`, `TestViewHistoricalCaptureFromLaterRoot`, `TestViewCallerBufferOwnership`, `TestViewReturnedBufferOwnership`, `TestMVCCIndependentBranchesSpareCapacity`, `TestViewMultiKeyOrderDuplicatesSingleVersion`, `TestViewWholeBatchValidationLimits`, `TestViewClosedStoreLifetime`, `TestViewPoisonedStoreLifetime` | **PASS** (all 9 passed; ModeledFS + real NTFS + `mvcc` canary test) |
| `P03-VIEW-10` | `TestViewSharedConcurrentReaders` | **PASS (non-race)** / **BLOCKED (`-race`)** (`go test -race` blocked by `CGO_ENABLED=0`) |
| `P03-CON-01`..`07` | `TestPrivatePrepareInvisible`, `TestBlockedDiskSyncReadersProceed`, `TestDurableNotPublishedBoundary`, `TestPublishedBeforeAckLinearizability`, `TestNoMixedRootGetMany`, `TestConcurrentWritersReferenceOrdering`, `TestRealtimePrecedenceAndCloseRace` | **PASS** (deterministic hook/channel handshakes + real-time precedence + `-count=3` storage repeatability) |
| `P03-REC-01`..`08` | `TestGoldenPhase02JournalCompatibility`, `TestReplayFullHistoryEquivalence`, `TestReplayBufferOwnershipAndBuilderFreeze`, `TestEligibleTailPreservesFullHistory`, `TestCorruptionAndIOErrorsFailClosedHistory`, `TestFailedSyncVolatileSuffixLostHistory`, `TestFailedSyncCompleteSuffixRetainedHistory`, `TestExportNotRecoveryAuthority` | **PASS** (real NTFS + ModeledFS volatile/stable sync failures + chunked read reuse) |
| `P03-CRASH-01`..`06` | `TestMVCCCrashKillBeforeAppend`, `TestMVCCCrashKillPartialHeaderPayloadTrailer`, `TestMVCCCrashKillCompleteWriteBeforeSync`, `TestMVCCCrashKillAfterSyncBeforePublish`, `TestMVCCCrashKillAfterPublishBeforeResp`, `TestMVCCCrashKillAfterExternalAck` | **PASS (Win NTFS)** / **BLOCKED (Linux runtime)** (all 6 real subprocess `Kill()` cases passed in `1.131s`) |
| `P03-EXP-01`..`06` | `TestLegacyCurrentExportCompatibility`, `TestHistoryExportGoldenAndEmpty`, `TestHistoricalExportOmitsFuture`, `TestExportOrderingAndLogicalDistinction`, `TestPinnedExportDuringWrites`, `TestExportLimitsAndSinkFailures` | **PASS** |
| `P03-CLI-01`..`03` | `TestMVCCCLIWorkflow`, `TestMVCCCLIGetManyAndInvalidArgs`, `TestMVCCCLIExportVerifyAndCapabilities`, `TestVerityctlMVCCValidationAndWriterFailures` | **PASS** (real built `verityctl.exe` subprocesses + unit pipe/batch checks) |
| `P03-MODEL-01` | `TestSeededHistoricalOracleExploration` | **PASS** (`seeds 1337, 424242, 987654`; 35 steps/seed, exhaustive `0..v` checks & reopens every 7 steps) |
| `P03-MODEL-02` | `TestMixedConcurrentStressAndPrecedence` | **PASS (non-race)** / **BLOCKED (`-race`)** (4 writers, 5 readers, seeds `7000..7004` & `900..903`, `-count=3` PASS) |
| `P03-GATE-01` | `scripts/phase03/main.go`, `TestPhase03VerifyRunnerFailurePropagation` | **BLOCKED** (runner self-test PASS; overall gate `NO-GO` due to `go_test_race` `BLOCKED` & non-Linux host) |

---

## 8. Process Termination Traces (`tests/mvcc_crash_test.go`)

Observed in [`go_test_mvcc_crash_explicit.log`](../../artifacts/phase-03/run-20261215T233148Z-6612/go_test_mvcc_crash_explicit.log):
- `P03-CRASH-01` (`TestMVCCCrashKillBeforeAppend`): killed at `before_append` (seed `v=5`); reopened `status=CLEAN_EOF applied=5 final_size=251`, `LOCK` intact, full history matched `MVCCOracle`.
- `P03-CRASH-02` (`TestMVCCCrashKillPartialHeaderPayloadTrailer`):
  - `mvcc_kill_mid_header`: `discarded=10 repaired=true applied=5`
  - `mvcc_kill_mid_body`: `discarded=30 repaired=true applied=5`
  - `mvcc_kill_mid_trailer`: `discarded=61 repaired=true applied=5`
  All three continued cleanly at index `6` and reopened cleanly a second time with zero repeat repair.
- `P03-CRASH-03` (`TestMVCCCrashKillCompleteWriteBeforeSync`): observed `status=CLEAN_EOF applied_index=6 final_size=297` (Windows page cache retained the complete unsynced write); both index 5 and 6 match `MVCCOracle` contract.
- `P03-CRASH-04` (`TestMVCCCrashKillAfterSyncBeforePublish`): killed before root swap; reopened `applied=6 size=297`, preserving prior `v1` value and `v3` tombstone on key `"a"`.
- `P03-CRASH-05` (`TestMVCCCrashKillAfterPublishBeforeResp`): child verified `GetAt("a", 6)` post-publish before kill; parent recovered `applied=6` cleanly.
- `P03-CRASH-06` (`TestMVCCCrashKillAfterExternalAck`): killed immediately after 10-op Section 3.3 ACK (`ack_index=10 wal_size=431`); parent verified all boundaries `0..10`, `VDB-HISTORY-01` SHA-256 `ae20b9ed5f345e5c9d17163b0bd385c2d8f43d99bbee5dcd54a567449c43f95a`, and second clean reopen.

---

## 9. Benchmarks and Complexity Analysis (`go_bench_storage.log`)

Measured via `go test -bench=. -benchmem -benchtime=250ms ./internal/storage -run=^$` on `go1.27.1 windows/amd64` (`i5-10300H`, NTFS, 8 hardware threads):

| Benchmark | Classification | Iterations | Time / op | Bytes / op | Allocs / op |
|---|---|---:|---:|---:|---:|
| `BenchmarkLocalStoreDurablePut-8` | **Real synchronous NTFS `Sync()`** | `350` | `866647 ns/op` | `5727 B/op` | `14 allocs/op` |
| `BenchmarkMVCCLookupPure/short_hist_1_latest-8` | Pure CPU/memory | `6415396` | `102.9 ns/op` | `64 B/op` | `1 allocs/op` |
| `BenchmarkMVCCLookupPure/med_hist_100_mid-8` | Pure CPU/memory | `4816483` | `60.69 ns/op` | `64 B/op` | `1 allocs/op` |
| `BenchmarkMVCCLookupPure/long_hist_1000_mid-8` | Pure CPU/memory | `4417233` | `62.45 ns/op` | `64 B/op` | `1 allocs/op` |
| `BenchmarkMVCCLookupPure/absent_gap_1000-8` | Pure CPU/memory | `16893318` | `15.26 ns/op` | `0 B/op` | `0 allocs/op` |
| `BenchmarkMVCCGetManyPure/batch_1-8` | Pure CPU/memory | `3265539` | `92.44 ns/op` | `144 B/op` | `2 allocs/op` |
| `BenchmarkMVCCGetManyPure/batch_16-8` | Pure CPU/memory | `230856` | `1245 ns/op` | `2304 B/op` | `17 allocs/op` |
| `BenchmarkMVCCGetManyPure/batch_64-8` | Pure CPU/memory | `59522` | `4469 ns/op` | `8960 B/op` | `65 allocs/op` |
| `BenchmarkMVCCGetManyPure/batch_256-8` | Pure CPU/memory | `15580` | `18860 ns/op` | `35456 B/op` | `257 allocs/op` |
| `BenchmarkMVCCPureTransitions/distinct_keys_100_cow-8` | Pure CPU/memory (`O(K)` map clone) | `68822` | `15357 ns/op` | `20186 B/op` | `10 allocs/op` |
| `BenchmarkMVCCPureTransitions/hot_key_1000_cow-8` | Pure CPU/memory (`O(H)` chain clone) | `16296` | `22798 ns/op` | `41520 B/op` | `7 allocs/op` |
| `BenchmarkMVCCPureTransitions/absent_delete_shared_map-8` | Pure CPU/memory (`O(1)` shared map) | `2302525` | `158.5 ns/op` | `160 B/op` | `3 allocs/op` |
| `BenchmarkMVCCReplayAndExport/export_vdb_diag_01-8` | Pure CPU/memory (50 keys) | `12704` | `23796 ns/op` | `20928 B/op` | `104 allocs/op` |
| `BenchmarkMVCCReplayAndExport/export_vdb_history_01_mem-8` | Pure CPU/memory (500 records) | `2672` | `141998 ns/op` | `99936 B/op` | `559 allocs/op` |
| `BenchmarkMVCCReplayAndExport/export_vdb_history_01_stream-8` | Pure streaming (`io.Discard`) | `2457` | `133957 ns/op` | `51816 B/op` | `558 allocs/op` |
| `BenchmarkMVCCReplayAndExport/open_local_replay_500-8` | Real NTFS open/verify/freeze (500 recs) | `102` | `2982842 ns/op` | `233488 B/op` | `2255 allocs/op` |

**Interpretation:** Binary search (`~60-103 ns/op`) and `GetMany` scales linearly with batch size and allocates independent response byte slices (`1 alloc/present value`). Live COW transitions copy the map (`~15.4 µs` at 100 keys) and target slice (`~22.8 µs` at 1,000 history records), whereas synchronous disk `FlushFileBuffers` (`~0.87 ms/op`) dominates durable write latency by ~38×. Absent deletes avoid map cloning completely (`158.5 ns/op`). Streaming export nearly halves allocation overhead vs. in-memory `VDB-HISTORY-01`.

---

## 10. Known Limitations & Phase 04 Handoff

### Limitations & Blocked Checks
1. `go test -race` is `BLOCKED` on this `CGO_ENABLED=0` Windows host; must pass on Linux/cgo CI before issuing `GO`.
2. Linux runtime durability (`fs_linux.go` `flock`, `fsync(dirfd)`, `renameat2`) is cross-vetted cleanly (`go_vet_linux_amd64`: `PASS`) but not executed live on Linux.
3. No history pruning/compaction exists (`retentionFloor = 0`): all retained versions accumulate in RAM and `local.wal`, and long-lived `*ReadView`s retain old map/slice graphs until garbage-collected.

### Exact Handoff Contract for Phase 04 — Atomic Transaction Processing
- **Pure MVCC Transition Seam:** [`mvcc.Root.ApplyBatch`](../../internal/storage/mvcc/root.go) (`internal/storage/mvcc`) already applies a set of distinct key mutations (`[]mvcc.BatchOp`) atomically at `expectedNextVersion == Applied()+1`, clones the map once per transaction (or shares the immutable map on assertion-only / rejected / absent-delete boundaries), and allows multiple keys to receive records at the same database version. `mvcc.Root.LookupAt` returns `MutationVersion` cleanly for `AssertVersionEquals`.
- **View & Controller Seams:** [`LocalStore`](../../internal/storage/store.go) (`internal/storage/store.go`), [`ReadView`](../../internal/storage/view.go) (`internal/storage/view.go`), [`VDBC` v1 command codec](../../internal/model/codec.go) (`internal/model`), and [`testkit.TransferSpecOracle`](../../internal/testkit/oracle.go) (`internal/testkit/oracle.go`).
- **Phase 04 Must Build:** Deterministic transaction evaluator in `internal/transaction` evaluating assertions strictly against `stateAt(v-1)` before building private `[]mvcc.BatchOp`, a single atomic transaction frame format (rather than multiple primitive frames), and single-publication integration in `LocalStore` while keeping all Phase 02/03 compatibility and full-history guarantees intact.
