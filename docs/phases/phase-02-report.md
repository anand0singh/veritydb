# VerityDB Phase 02 Completion Report

**Phase:** 02 of 15 — Single-node persistent storage, write-ahead journal, and crash recovery  
**Phase Specification:** `FTTDB-P02-01` (rev 1.0)  
**Parent Contract:** `FTTDB-MASTER-01` (rev 1.0)  
**Verification Run ID:** `run-20261215T213228Z-25932`  
**Evidence Manifest:** [`artifacts/phase-02/run-20261215T213228Z-25932/manifest.json`](../../artifacts/phase-02/run-20261215T213228Z-25932/manifest.json)

---

## 1. Executive Decision

**Decision: NO-GO** (blocked on host `-race` toolchain and non-Linux execution environment)

- **20 of 21** checks in `run-20261215T213228Z-25932` **PASSED** on `windows/amd64` (`NTFS`), including `gofmt -l .`, `go vet ./...`, all Phase 01 regression tests, all `internal/storage/journal` golden/negative/prefix-feasibility tests, all `internal/storage` modeled-disk and real-NTFS tests, all `verityctl local` CLI subprocess tests, all 9 real OS process-kill crash/lock tests (`TestLocalCrash*`, `TestCrossProcessLockExclusion`, `TestCrashReleasesLockWithoutDeleting`), 3× storage repeatability, and two 15-second fuzz runs (`FuzzDecodeFrame`: `681,146` execs; `FuzzFramePrefix`: `1,258,065` execs; 0 failures).
- Cross-compilation and `go vet ./...` succeeded across `linux/amd64`, `linux/arm64`, `linux/386`, `linux/arm`, `freebsd/amd64`, and `windows/amd64`.
- **Two critical host-environment gates prevent `GO`:**
  1. `go_test_race` (`go test -race -count=1 ./...`) is **BLOCKED** (exit `2`: `go: -race requires cgo; enable cgo by setting CGO_ENABLED=1`) because this host has `CGO_ENABLED=0` and no `gcc`/`clang`, WSL distribution, or Docker daemon.
  2. `FTTDB-P02-01` §2 and §12 designate a documented **Linux local filesystem** as the authoritative crash/durability test environment; Linux runtime execution (`flock`, `fsync(dirfd)`, `renameat2`) has not been executed on this Windows host (`authoritative_linux_verified: false`).
- **Action required for `GO`:** Execute `go run ./scripts/phase02` (or `make verify-phase-02`) on a cgo/gcc-capable Linux local filesystem host.

---

## 2. Prerequisite Verification and Phase 01 Baseline

- **Phase 01 Baseline:** Prior [`docs/phases/phase-01-report.md`](phase-01-report.md) was `NO-GO` on this same host exclusively due to the missing `-race` C compiler (`P01-BUILD-04`). Baseline regression re-run (`run-20261215T210806Z-25668`) confirmed all 16 non-race Phase 01 checks remained `PASS`.
- **Coherent Phase 01 Extensions in Phase 02:**
  - Added `ErrAlreadyExists`, `ErrNotFound`, `ErrLocked`, and `ErrPoisoned` to `internal/model/errors.go` and `docs/spec/errors.md` without breaking any Phase 01 error wrapping or sentinel tests.
  - Updated `TestRequirementsRegistryConsistency` (`internal/testkit/testkit_test.go`) to read `phase` dynamically from `docs/requirements.json` (`"02"`) so active Phase 01 + 02 test references are validated while Phases 03–15 remain `DEFERRED` with zero tests.
  - Updated `pkg/protocol` `PhaseIdentifier = "phase-02"` and `BuildVersion = "0.2.0-local-wal"`.

---

## 3. Actual Implemented Scope and Explicit Exclusions

### Implemented
- `internal/storage/journal`: `VDBLOC01` 64-byte file header, `VL01` 24-byte frame header + payload + 4-byte Castagnoli CRC32C trailer, canonical streaming scanner `ScanReaderChecked` with strict prefix feasibility, `WriteAll` short-write/zero-progress handler, and build-tagged OS directory/lock/sync adapters (`fs_linux.go` + per-arch `sysRenameat2`, `fs_windows.go`, `fs_other.go`).
- `internal/storage`: `CreateLocal`, `OpenLocal`, `VerifyLocal`, `Put`, `Delete`, `Get`, `Status`, `ExportCurrent` (`VDB-DIAG-01`), `Close`, sticky instance poisoning, and narrow test-only `TestHooks`.
- `internal/testkit`: `ModeledFS` (volatile vs. stable file/dir separation, partial write/read/sync/dir-sync fault injection, `CrashPowerLoss`) and independent `StorageOracle`.
- `cmd/verityctl`: `local init|put|get|delete|status|verify|export` with strict base64, explicit empty vs. omitted value detection, and decimal-string 64-bit indices.
- `tests/`: Subprocess CLI tests (`tests/local_cli_test.go`) and isolated OS subprocess kill crash suite (`tests/local_crash_test.go`).

### Explicitly Excluded (Deferred to Phases 03–15)
- Historical MVCC reads (`GetAtVersion`) and tombstones in storage map (`Phase 03`)
- Multi-key assertions, `AddInt64`, and atomic batches (`Phase 04`)
- Peer/client RPC transport (`Phase 05`), 3-voter Raft (`Phase 06`), replicated application (`Phase 07`)
- Durable client session deduplication (`Phase 08`), linearizable read barriers (`Phase 09`)
- Recovery snapshots & log compaction (`Phases 10–11`), SDK/Docker (`Phase 12`), observability (`Phase 13`), benchmarks/post-ack leader failover campaign (`Phases 14–15`).
- `verityd serve`, `veritycluster up`, and `verityctl transfer|txn|put|get` remain explicitly refused with exit `1` and `ERR_NOT_IMPLEMENTED`.

---

## 4. Architecture and Chosen ADRs

- Package graph obeys strict acyclic layering (`cmd/*` -> `internal/storage` -> `internal/storage/journal` -> `internal/model`). `internal/model` and `internal/config` have zero dependencies on `storage` or `testkit`.
- Added ADRs [`ADR-013`](../adr/ADR-013.md) through [`ADR-021`](../adr/ADR-021.md) (all self-reviewed by the implementing agent; no external human sign-off claimed):
  - `ADR-013`: Single append-only `local.wal` as sole local recovery authority.
  - `ADR-014`: Physical `VDBLOC01`/`VL01` format and Castagnoli CRC32C (`0xe3069283`).
  - `ADR-015`: Store identity, kernel `LOCK` advisory locks (`flock` / `LockFileEx`), and symlink/junction exclusion.
  - `ADR-016`: Explicit `CreateLocal` / `OpenLocal` / `VerifyLocal` and conservative refusal of `local.wal.init`.
  - `ADR-017`: Strict prefix-feasibility incomplete-tail truncation policy.
  - `ADR-018`: Synchronous `writeAll` -> `Sync` -> publication barriers and sticky poison state.
  - `ADR-019`: Lock order (`LOCK` -> `writeMu` -> `stateMu`) and immutable byte copies.
  - `ADR-020`: Canonical `VDB-DIAG-01` export image and `MaxExportBytes` cap.
  - `ADR-021`: Authoritative Linux durability target vs. Windows NTFS parity (`CreateFileW` + `FlushFileBuffers`, `MoveFileExW` without replace-existing).

---

## 5. File Format and Compatibility Implications

- **Journal (`local.wal`):** 64B `VDBLOC01` header (`FormatVersion=1`, `Purpose=1`, `Encoding=1`, nonzero 128-bit `StoreID`, persisted `MaxKeyBytes`, `MaxValueBytes` >= `8`, `MaxPayloadBytes = 8 + MaxKeyBytes + MaxValueBytes`, 16B zero reserved, CRC32C). Preserves Phase 01's stricter `MinMaxValueBytes = 8` floor (`model.Limits.Validate()`).
- **Golden Fixtures (`internal/storage/journal/testdata/`):** Independently constructed via PowerShell bitwise Castagnoli CRC32C:
  - `golden_header.hex` (64B)
  - `golden_4cmd_wal.hex` (212B: Header `[0..64]`, PUT `a=x` `[64..102]`, PUT `00ff=""` `[102..140]`, DELETE `a` `[140..173]`, DELETE `missing` `[173..212]`)
- **Compatibility:** Modifying header layout, frame layout, or persisted limits requires bumping `FormatVersion` (`>= 2`); v1 open/verify rejects incompatible headers, unknown record kinds, and mismatched `ExpectedStoreID`/`Limits` before reading frames.

---

## 6. Storage API, Lifecycle, and Proof-Obligation Code Review Trace

An adversarial systems & security review (`d7b4555b`) identified one critical `linux/amd64` compile failure (`syscall.SYS_RENAMEAT2` undefined), two medium issues (`CreateLocal` creating dir/`LOCK` before rejecting zero `ExpectedStoreID`; Windows `os.ModeIrregular` missing in junction checks), and low edge-case items. All were fixed and verified before `run-20261215T213228Z-25932`:

- **Create barrier trace (`store.go:CreateLocal`):** Validates dir, limits, export bounds, and `ExpectedStoreID` first -> `EnsureDir` (syncs parent if created) -> verifies dir empty -> `AcquireLock(LOCK, true)` -> re-checks dir -> generates nonzero `StoreID` -> opens `local.wal.init` (`O_CREATE|O_EXCL`) -> `WriteAll` -> `Sync` -> `Close` -> `RenameNoReplace` -> `SyncDir(dir)` -> `SyncDir(parent)` -> opens `local.wal` -> `ScanReaderChecked` -> `Sync` -> returns ready `*LocalStore` (any failure closes `init`/`wal`/`LOCK` without returning a partial store).
- **Write & poison trace (`store.go:applyWrite`):** Copies/validates slices before `writeMu` -> under `writeMu`, checks `!closed && healthy` and `CheckedNextIndex` -> encodes `VL01` frame -> checks `CheckedAddInt64Offset` -> `WriteAll` -> `walFile.Sync()` -> on any write/short-count/sync failure, calls `s.poison(err)` under `stateMu` and returns `ERR_STORAGE_FAILURE`; subsequent `Put`/`Delete`/`Get`/`ExportCurrent` fail with `ERR_POISONED` without touching disk.
- **Publication & read trace (`store.go:applyWrite`, `Get`, `Status`, `ExportCurrent`):** Only after `walFile.Sync()` returns `nil` does `applyWrite` acquire `stateMu.Lock()` to update `(entries, appliedIndex, publishedOffset)` atomically. Readers acquire `stateMu.RLock()` only (never `writeMu` or file I/O) and copy returned byte slices.
- **Scanner & repair trace (`scanner.go`, `store.go:OpenLocal`, `VerifyLocal`):** `OpenLocal` and `VerifyLocal` share `journal.ScanReaderChecked`. Only `OpenLocal` (never `VerifyLocal`), while holding exclusive `LOCK` and after verifying file size unchanged, calls `Truncate(ValidEndOffset)` + `Sync()` when `ScanStatus == ScanIncompleteTail`. Complete bad-CRC frames and `ScanIOError` never enter the truncate path.

---

## 7. Safety Invariants (`P02-I01`..`P02-I15`)

| Invariant | Status | Implementation Owner | Evidence |
|---|---|---|---|
| `P02-I01` | **PASS** (Win NTFS + ModeledFS; Linux runtime pending) | `journal/fs_*.go`, `store.go` | `TestSameProcessLockExclusion`, `TestCrossProcessLockExclusion`, `TestCrashReleasesLockWithoutDeleting`, `TestPathSafetyAndSymlinkPolicy` |
| `P02-I02` | **PASS** | `journal/format.go`, `store.go` | `TestBadOrIncompatibleFileHeader`, `TestPersistedLimitsAndExpectedIdentity` |
| `P02-I03` | **PASS** | `journal/format.go`, `journal/scanner.go`, `store.go` | `TestBoundsAndInvalidAdmission`, `TestDecoderOwnershipAndGiantLengths` |
| `P02-I04` | **PASS** | `journal/format.go`, `journal/scanner.go`, `store.go` | `TestIndexContinuityAndArithmetic`, `TestBasicCRUDAndBoundarySemantics` |
| `P02-I05` | **PASS** | `store.go` | `TestSerializedConcurrentWriters`, `TestReadDuringBlockedSyncAndPublication`, `TestFailedSyncVolatileSuffixLost`, `TestLocalCrashKillAfterExternalAck` |
| `P02-I06` | **PASS** (`-race` blocked) | `store.go` | `TestSerializedConcurrentWriters`, `TestReadDuringBlockedSyncAndPublication`, `TestConcurrentReadExportStatusAndWrites` |
| `P02-I07` | **PASS** | `store.go`, `testkit/storage_oracle.go` | `TestRandomizedModelAndReopenEquivalence` |
| `P02-I08` | **PASS** (Win NTFS + ModeledFS; Linux runtime pending) | `store.go`, `journal/scanner.go` | `TestCleanReopenAfterAcknowledgedWrites`, `TestExhaustiveValidTailCutPoints`, `TestCompleteValidUnacknowledgedSuffix`, `TestLocalCrashKillAfterSyncBeforePublish`, `TestLocalCrashKillAfterPublishBeforeResp`, `TestLocalCrashKillAfterExternalAck` |
| `P02-I09` | **PASS** | `journal/scanner.go`, `store.go` | `TestReadIOErrorIsNotEOF`, `TestContradictoryShortTails`, `TestCompleteLastFrameCorruption`, `TestMiddleCorruptionNoResync` |
| `P02-I10` | **PASS** | `store.go`, `journal/fs.go` | `TestPositiveShortWritesAndZeroProgress`, `TestAppendErrorBeforeBytesAndMidFrame`, `TestFailedSyncVolatileSuffixLost`, `TestFailedSyncStableSuffixRetained` |
| `P02-I11` | **PASS** | `store.go`, `journal/format.go`, `export.go` | `TestMutableCallerAndReaderBuffers`, `TestDecoderOwnershipAndGiantLengths` |
| `P02-I12` | **PASS** | `cmd/verityctl`, `docs/` | `TestLocalCLICapabilitiesAndRegressions` |
| `P02-I13` | **PASS** | `store.go`, `export.go` | `TestReadOnlyVerificationPurity`, `TestDeterministicExportAndOracle` |
| `P02-I14` | **PASS** | `store.go` | `TestFreshInitializationAndBarriers`, `TestMissingAndConflictingDirectoryLifecycle` |
| `P02-I15` | **PASS** | `cmd/verityctl`, `cmd/verityd`, `cmd/veritycluster` | `TestLocalCLICapabilitiesAndRegressions` |

---

## 8. Mandatory Verification Catalog Status

| Test ID | Status | Layer(s) Executed | Supporting Test(s) & Notes |
|---|---|---|---|
| `STOR-01` | **PASS (Win NTFS)** / **BLOCKED (Linux runtime)** | Real NTFS subprocess + ModeledFS | `TestLocalCrashKillAfterExternalAck`, `TestExhaustiveValidTailCutPoints` |
| `P02-FMT-01` | **PASS** | Pure codec + independent golden hex | `TestFileHeaderGoldenBytes` |
| `P02-FMT-02` | **PASS** | Pure codec + independent golden hex | `TestPrimitiveFrameGoldenBytes` |
| `P02-FMT-03` | **PASS** | Pure codec + scanner | `TestBadOrIncompatibleFileHeader` |
| `P02-FMT-04` | **PASS** | Real NTFS | `TestPersistedLimitsAndExpectedIdentity` |
| `P02-FMT-05` | **PASS** | Pure scanner | `TestInvalidRecordHeaderComplete` |
| `P02-FMT-06` | **PASS** | Pure scanner | `TestCanonicalPayloadAndTrailerRejection` |
| `P02-FMT-07` | **PASS** | Pure scanner + arithmetic helpers | `TestIndexContinuityAndArithmetic` |
| `P02-FMT-08` | **PASS** | Pure + 15s×2 fuzz (`681,146` & `1,258,065` execs) | `TestDecoderOwnershipAndGiantLengths`, `FuzzDecodeFrame`, `FuzzFramePrefix` |
| `P02-OWN-01` | **PASS** | ModeledFS trace + Real NTFS | `TestFreshInitializationAndBarriers` |
| `P02-OWN-02` | **PASS** | Real NTFS | `TestMissingAndConflictingDirectoryLifecycle` |
| `P02-OWN-03` | **PASS** | Real NTFS (same-process + cross-process) | `TestSameProcessLockExclusion`, `TestCrossProcessLockExclusion` |
| `P02-OWN-04` | **PASS** | Real NTFS subprocess `Kill` | `TestCrashReleasesLockWithoutDeleting` |
| `P02-OWN-05` | **PASS** (Real OS symlink skipped on Win) | ModeledFS + real NTFS (`runtime.GOOS != "windows"` guards OS symlink creation) | `TestPathSafetyAndSymlinkPolicy` |
| `P02-OWN-06` | **PASS** | ModeledFS | `TestInitializationFailureBeforeInstall` |
| `P02-OWN-07` | **PASS** | ModeledFS (visible-vs-stable dir) | `TestInitializationFailureAtInstallAndDirSync` |
| `P02-OWN-08` | **PASS** | ModeledFS + Real NTFS | `TestLifecycleCleanupAndCloseSemantics` |
| `P02-KV-01` | **PASS** | Real NTFS | `TestBasicCRUDAndBoundarySemantics` |
| `P02-KV-02` | **PASS** | Real NTFS + Oracle | `TestEmptyAndBinaryValues` |
| `P02-KV-03` | **PASS** | ModeledFS | `TestBoundsAndInvalidAdmission` |
| `P02-KV-04` | **PASS** | Real NTFS | `TestMutableCallerAndReaderBuffers` |
| `P02-KV-05` | **PASS** | Real NTFS | `TestSameValuePutAndAbsentDelete` |
| `P02-KV-06` | **PASS** | Real NTFS + Oracle | `TestDeterministicExportAndOracle` |
| `P02-KV-07` | **PASS** | Real NTFS + Seeded Generator + Oracle | `TestRandomizedModelAndReopenEquivalence` (`seeds 101, 20202, 99991`) |
| `P02-CON-01` | **BLOCKED (`-race`)** | Real NTFS (`-count=3` PASS; `-race` BLOCKED) | `TestSerializedConcurrentWriters` |
| `P02-CON-02` | **PASS** | ModeledFS + `OnSyncBlock` + `TestHooks` | `TestReadDuringBlockedSyncAndPublication` |
| `P02-CON-03` | **BLOCKED (`-race`)** | Real NTFS (`-count=3` PASS; `-race` BLOCKED) | `TestConcurrentReadExportStatusAndWrites` |
| `P02-IO-01` | **PASS** | ModeledFS | `TestPositiveShortWritesAndZeroProgress` |
| `P02-IO-02` | **PASS** | ModeledFS | `TestAppendErrorBeforeBytesAndMidFrame` |
| `P02-IO-03` | **PASS** | ModeledFS (volatile lost) | `TestFailedSyncVolatileSuffixLost` |
| `P02-IO-04` | **PASS** | ModeledFS (stable retained) | `TestFailedSyncStableSuffixRetained` |
| `P02-IO-05` | **PASS** | ModeledFS | `TestTruncateAndRepairSyncErrors` |
| `P02-IO-06` | **PASS** | ModeledFS | `TestReadIOErrorIsNotEOF` |
| `P02-IO-07` | **PASS** | ModeledFS (`ENOSPC`, `EACCES`) + Real NTFS parent-file fail | `TestStorageFullPermissionAndSyncErrors` |
| `P02-REC-01` | **PASS** | Real NTFS + Oracle | `TestCleanReopenAfterAcknowledgedWrites` |
| `P02-REC-02` | **PASS** | Real NTFS exhaustive cuts (`0..full`) | `TestExhaustiveValidTailCutPoints` |
| `P02-REC-03` | **PASS** | Real NTFS | `TestContradictoryShortTails` |
| `P02-REC-04` | **PASS** | Real NTFS | `TestCompleteLastFrameCorruption` |
| `P02-REC-05` | **PASS** | Real NTFS | `TestMiddleCorruptionNoResync` |
| `P02-REC-06` | **PASS** | ModeledFS | `TestCompleteValidUnacknowledgedSuffix` |
| `P02-REC-07` | **PASS** | ModeledFS | `TestReadOnlyVerificationPurity` |
| `P02-CRASH-01` | **PASS** | Real NTFS subprocess `Kill` | `TestLocalCrashKillBeforeAppend` |
| `P02-CRASH-02` | **PASS** | Real NTFS subprocess `Kill` + `partialOSFS` | `TestLocalCrashKillMidHeader` |
| `P02-CRASH-03` | **PASS** | Real NTFS subprocess `Kill` + `partialOSFS` | `TestLocalCrashKillMidBodyAndTrailer` |
| `P02-CRASH-04` | **PASS** | Real NTFS subprocess `Kill` | `TestLocalCrashKillAfterWriteBeforeSync` |
| `P02-CRASH-05` | **PASS** | Real NTFS subprocess `Kill` | `TestLocalCrashKillAfterSyncBeforePublish` |
| `P02-CRASH-06` | **PASS** | Real NTFS subprocess `Kill` | `TestLocalCrashKillAfterPublishBeforeResp` |
| `P02-CRASH-07` | **PASS** | Real NTFS subprocess `Kill` + Oracle | `TestLocalCrashKillAfterExternalAck` |
| `P02-CLI-01` | **PASS** | Built `verityctl.exe` subprocesses | `TestLocalCLIWorkflow` |
| `P02-CLI-02` | **PASS** | Built `verityctl.exe` + `cmd/verityctl` unit test | `TestLocalCLIInvalidAndUncertain`, `TestVerityctlBase64PredecodeAndStdoutFailure` |
| `P02-CLI-03` | **PASS** | Built `verityctl.exe`, `verityd.exe`, `veritycluster.exe` | `TestLocalCLICapabilitiesAndRegressions` |
| `P02-GATE-01` | **BLOCKED** | Go runner (`run-20261215T213228Z-25932`) | Runner failure propagation `PASS` (`TestVerifyRunnerFailurePropagation`); overall gate `NO-GO` due to `go_test_race` & Windows host |

---

## 9. Verification Commands, Results, and Optional Benchmark

Executed via `go run ./scripts/phase02` (`run-20261215T213228Z-25932`, total `71,972 ms`, exit `1` due to `NO-GO`):
- `go_version`, `go_env`, `go_list_packages` (12 packages), `go_list_modules` (`veritydb` only), `gofmt_check`, `go_vet` -> **PASS**
- `build_verityd`, `build_verityctl`, `build_veritycluster`, `smoke_verityctl_local_{init,put,get,verify}` -> **PASS**
- `go test -v -count=1 ./...` -> **PASS** (`18,371 ms`)
- `go test -count=3 ./internal/storage/...` -> **PASS** (`6,381 ms`)
- `go test -count=1 -v ./tests -run "TestLocalCrash|TestCrossProcessLock|TestCrashReleasesLock"` -> **PASS** (`1,825 ms`)
- `go test -race -count=1 ./...` -> **BLOCKED** (exit `2`, `47 ms`: missing `cgo`/`gcc`)
- `go test -coverprofile=... ./internal/storage/...` + `go tool cover -func` -> **PASS** (`68.5%` per-package statement coverage; `fs_windows.go` exercised via `internal/storage` and `tests` integration packages)
- `FuzzDecodeFrame` (`-fuzztime=15s`, `681,146` execs) & `FuzzFramePrefix` (`-fuzztime=15s`, `1,258,065` execs) -> **PASS**
- Cross-compile & vet (`linux/amd64`, `linux/arm64`, `linux/386`, `linux/arm`, `freebsd/amd64`, `windows/amd64`) -> **PASS**
- `make fmt-check vet test` -> **PASS** (exit `0`)

### Optional Synchronous Durable Write Measurement (Windows NTFS, Informational Only)
- Command: `go test -bench=BenchmarkLocalStoreDurablePut -benchmem -benchtime=1s ./internal/storage -run=^$`
- Environment: `go1.27.1 windows/amd64`, `Intel(R) Core(TM) i5-10300H CPU @ 2.50GHz`, NTFS (`D:`), per-write `FlushFileBuffers` sync enabled, 128-byte value.
- Observed Result: `BenchmarkLocalStoreDurablePut-8`: `1836` ops, **`820,528 ns/op`** (~`0.82 ms/op`), `599 B/op`, `8 allocs/op`.

---

## 10. Actual Crash Recovery Matrix

| Fault / Checkpoint | Verification Mechanism | Pre-Recovery State | Observed Recovery |
|---|---|---|---|
| Kill before append (`P02-CRASH-01`) | Real subprocess `Kill()` on NTFS | Index `1` intact | `AppliedIndex=1`, `RepairedTail=false`, unappended key absent |
| Kill mid-header (`P02-CRASH-02`) | Real subprocess `Kill()` + `partialOSFS` (10B) | Prefix + 10B tail | `AppliedIndex=1`, `RepairedTail=true`, `DiscardedBytes=10`, next write index `2` ok |
| Kill mid-body & mid-trailer (`P02-CRASH-03`) | Real subprocess `Kill()` + `partialOSFS` | Prefix + 28B / `len-2` tail | `AppliedIndex=1`, `RepairedTail=true`, no partial binary key, next write ok |
| Kill after write before sync (`P02-CRASH-04`) | Real subprocess `Kill()` | Complete frame in OS page cache (`152` bytes) | Observed `CLEAN_EOF`, `AppliedIndex=2`, `final_size=152` (OS retained written page); ModeledFS `CrashPowerLoss` covers volatile drop (`AppliedIndex=1`) |
| Kill after sync before publish (`P02-CRASH-05`) | Real subprocess `Kill()` | Synced frame, unpublished map | `AppliedIndex=2`, `synced="must-exist"` recovered |
| Kill after publish before response (`P02-CRASH-06`) | Real subprocess `Kill()` | Synced & published, no client ACK | `AppliedIndex=2`, `pub="must-exist"` recovered |
| Kill after external ACK (`P02-CRASH-07`) | Real subprocess `Kill()` post-ACK | 4 acknowledged ops (`Put`×3, `Delete`×1) | `AppliedIndex=4`, `RepairedTail=false`, `DiscardedBytes=0`, exact `StorageOracle` digest match, post-recovery index `5` persists |
| Sync failure (volatile lost vs. stable retained) | `ModeledFS` `SyncQueue` + `CrashPowerLoss` | Unsynced / post-sync failure | Both return `ERR_STORAGE_FAILURE` & poison (`ERR_POISONED`); volatile drop recovers index `1`, stable retention recovers index `2` |

---

## 11. Known Defects, Limitations, and Blocked Checks

1. **`go test -race` BLOCKED:** No `cgo`/`gcc` installed on Windows host.
2. **Authoritative Linux Execution Pending:** `fs_linux.go` cross-compiles and passes `go vet`, but Linux `flock`, `fsync(dirfd)`, and `renameat2` runtime/process-kill behavior must be executed on a Linux host (`authoritative_linux_verified: false`).
3. **Host Symlink Test Scope:** Real OS `os.Symlink` creation in `TestPathSafetyAndSymlinkPolicy` is skipped on Windows (symlink coverage exercised via `ModeledFS`).
4. **Inherent Format Limitation:** As documented in `ADR-017` and `docs/spec/local-storage.md`, `local.wal` has no independent ack-boundary sidecar; an artificial external truncation inside a previously acknowledged durable frame cannot be distinguished on disk from an eligible torn append tail.

---

## 12. Handoff to Phase 03 — Versioned Storage and Snapshot Reads

Phase 03 should build on the verified Phase 02 primitives without breaking `local.wal` compatibility:
- **Reuse Directly:**
  - `internal/storage/journal`: `VDBLOC01`/`VL01` format, `ScanReaderChecked`, `OSFS` locks/syncs, `Record` (`KindPut`, `KindDelete` already preserve every deletion in `local.wal`!).
  - `internal/model`: `Version`, `OptionalVersion`, `Limits`, `CodedError` (`ErrVersionUnavailable`, `ErrVersionCompacted`, `ErrVersionNotApplied`).
  - `internal/testkit`: `ModeledFS`, `Generator` (extend `StorageOracle` to MVCC `stateAt(v)`).
- **Phase 03 Responsibilities:**
  1. Replace the single-version `entries` map in `internal/storage` with immutable per-key version histories + explicit tombstone records (distinguishing absent vs. deleted vs. present empty `[]byte{}` at any `v`).
  2. Support `Version(0)` (empty), historical `GetAt(key, v)`, multi-key pinned `GetManyAt(keys, v)` / current atomic read snapshot, rejecting `v > appliedIndex` (`ERR_VERSION_NOT_APPLIED`) rather than falling back to latest.
  3. Preserve all Phase 02 `local.wal` golden fixtures, `OpenLocal`/`VerifyLocal`/`CreateLocal` contracts, and crash-recovery regression suites while replaying historical `PUT`/`DELETE` chains from existing journals.
