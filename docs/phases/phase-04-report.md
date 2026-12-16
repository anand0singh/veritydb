# VerityDB Phase 04 Verification & Architecture Report (`FTTDB-P04-01`)

- **Phase Specification:** `FTTDB-P04-01` (rev 1.0) — Atomic Transaction Processing
- **Parent Specification:** `FTTDB-MASTER-01` (rev 1.0)
- **Verification Run ID:** `20261216T003655Z` ([artifacts/phase-04/20261216T003655Z/manifest.json](../../artifacts/phase-04/20261216T003655Z/manifest.json))
- **Source Identity:** `working-tree-no-git-repo` (Tree SHA-256: `104254eb57c2c0bde06263bb95081a34cf232bf74d33a858253f722fe14ef07a`)
- **Host / Toolchain:** `windows/amd64` (`Microsoft Windows NT 10.0.26300.0`, NTFS volume), `go1.27.1`, `CGO_ENABLED=0`, `GOTOOLCHAIN=auto`
- **Aggregate Release Gate Status:** **`NO-GO`** (all 37 non-race verification checks `PASS`, including Linux cross-vet, full regressions, 3x repeatability, 18 subprocess crash/upgrade checkpoints, CLI smokes, bounded fuzzing, and benchmarks; **`go_test_race` is `BLOCKED`** due to `CGO_ENABLED=0` / absent `gcc`, and authoritative Linux local-FS verification requires a Linux host).

---

## 1. Implementation Scope & Explicit Exclusions

### Delivered in Phase 04
1. **Pure Transaction Evaluator (`internal/transaction`):**
   - Deterministic `Evaluate`, `Prepare`, and `ApplyToBuilder` operating over an immutable `StateReader` / `*mvcc.Root` (`next = base.Version() + 1`).
   - Strict ordering: structural validation (`ValidateUserCommand` + canonical size check) before logical evaluation; assertions in input order against preceding snapshot (`EXISTS`, `ABSENT`, `VALUE_EQUAL`, `MUTATION_VERSION_EQUAL`, `INTEGER_AT_LEAST`, `INTEGER_EQUAL`); checked distinct-key mutations (`PUT`, `DELETE`, `ADD_INT64`) via `CheckedAddInt64`; first failing assertion or mutation selected deterministically (`Section`, `Index`, `Reason`); zero user history mutations on any rejection.
2. **Atomic Multi-Key MVCC Batch Application (`internal/storage/mvcc`):**
   - `Builder.LookupLatest` and two-phase atomic `Builder.ApplyBatch`: validates and stages all effective mutations in a private delta before committing any key chain, tombstone, `liveCount`, `totalRecords`, or `version` advance.
3. **Versioned Journal Format & Tail Classifier (`internal/storage/journal`):**
   - Added `VDBLOC02` 64-byte header (default for new stores; preserves `FormatVersion1`/`VDBLOC01` via explicit option) persisting `MaxKeyBytes`, `MaxValueBytes`, `TransactionLimit` (default `1,048,576` B), `MaxAssertions` (default `128`), and `MaxMutations` (default `128`).
   - Added `VL02` 24-byte frame header + `KindTxn` (`Kind = 3`) carrying exact canonical `VDBC` v1 `UserTxn` payload + 4-byte CRC32C trailer.
   - Enforces `VL01`-before-`VL02` mixed-prefix ordering (legacy `VL01` prohibited after any `VL02` frame).
   - Added bounded incremental prefix feasibility classifier (`CheckPartialTxnPayload`) rejecting bad VDBC magic/kind/zero-id/zero-seq, infeasible counts, impossible `3..5`-byte post-assertion remainders, duplicate completed mutation keys, and 256-completion key-byte collisions while allowing valid incomplete prefixes (and valid 255-completion prefixes) to classify as `ScanIncompleteTail`.
   - Preserved frozen `DecodeHeaderV1` / `ScanReaderV1Strict` rejecting `VDBLOC02`.
   - Added atomic `RenameReplace` (`renameat`/`rename` + sync on Linux; `MoveFileExW` with `MOVEFILE_REPLACE_EXISTING|MOVEFILE_WRITE_THROUGH` on Windows) and closed Windows reparse-point TOCTOU gaps (`CreateFileW` + `FILE_FLAG_OPEN_REPARSE_POINT` + `GetFileInformationByHandle`).
4. **Controller Execution & Explicit Upgrade (`internal/storage`):**
   - `LocalStore.Execute` & `LocalStore.ExecuteBytes`: serialized via shared `writeMu` with `Put`/`Delete`/`Close`, enforces `VDBLOC02` (`ERR_UPGRADE_REQUIRED` on v1), evaluates & prepares privately before disk write, writes & `Sync()`s one complete `KindTxn` frame, atomically publishes `s.root`, poisons store on uncertain write/sync errors without WAL truncation.
   - `UpgradeLocal`: explicit crash-safe offline `v1 -> v2` journal format upgrade using `LOCK`, read-only replay, `ERR_REPAIR_REQUIRED` refusal on torn tails, `UpgradeOutcomeAlreadyV2` idempotence on clean v2, streaming copy into `local.wal.upgrade` with raw suffix SHA-256 + MVCC full/diag digest verification + `RenameReplace` + `SyncDir` + reverify. Leftover `local.wal.upgrade` fails closed without auto-promotion.
   - Pre-commit and upgrade `TestHooks` for deterministic white-box, `ModeledFS`, concurrency, and subprocess crash testing.
5. **CLI, Strict JSON, & Independent Oracle (`internal/config`, `pkg/protocol`, `cmd/verityctl`, `internal/testkit`):**
   - `config.DecodeStrictJSONObject`: reflection-verified exact case-sensitive field-tag validation on top of duplicate-key/null/depth/trailing-token checks, wired across `config.ParseBytes`, `verityctl local txn`, and `verityctl local get-many --keys-json`.
   - `protocol.Int64String` & `protocol.Uint64String` rejecting non-canonical leading zeros (`"00"`, `"01"`, `"-0"`, `"-00"`, `"-01"`).
   - `verityctl local txn` (exit `0`/`1`/`2`/`3`, `--json`, `not_deduplicated_phase04: true` disclosure) & `verityctl local upgrade`, plus `--format-version 1|2` on `local init` and sample fixtures in `configs/transactions/`.
   - Independent `math/big` oracle `testkit.LocalTxnOracle` (no imports of `transaction`, `mvcc`, or `storage`), and upgraded `testkit.ModeledFS` supporting inode directories and `PromotePendingRenameOnCrash`.

### Explicit Exclusions (Not Implemented in Phase 04)
- **Local Request Deduplication:** `(ClientID, Sequence)` is structurally validated and stored verbatim in `KindTxn`, but Phase 04 does **not** maintain a local deduplication cache (starts Phase 08). Repeated identical submissions re-evaluate and advance ordered versions.
- **Distributed Phases (05–15):** Peer RPC/transport (`verityd serve`), Raft consensus (`veritycluster up`), replicated sessions, linearizable read barriers, durable recovery snapshots, log compaction, SDK, and multi-node fault campaigns remain unimplemented (`ERR_NOT_IMPLEMENTED`).

---

## 2. Pre-Change Baseline & Legacy Preservation

Baseline recorded in [artifacts/phase-04/baseline.txt](../../artifacts/phase-04/baseline.txt) at `2026-12-15T23:52:24.5068124Z` prior to any Phase 04 edits:
- `gofmt -l .`: exit `0`
- `go vet ./...`: exit `0`
- `go test -count=1 ./...`: exit `0` across all 14 Go packages (`cmd/verityctl`, `internal/{config,model,storage,storage/journal,storage/mvcc,testkit}`, `pkg/protocol`, `scripts/{phase02,phase03}`, `tests`)
- `go test -race -count=1 ./...`: exit `2` (`go: -race requires cgo; enable cgo by setting CGO_ENABLED=1`)
- Authentic untouched Phase 03 legacy `VDBLOC01` 7-record store (`373` B WAL) captured prior to Phase 04 edits at [phase03_legacy_v1_wal.hex](../../internal/storage/testdata/phase03_legacy_v1_wal.hex) + [phase03_legacy_manifest.json](../../internal/storage/testdata/phase03_legacy_manifest.json), plus untouched Phase 02 fixtures ([golden_4cmd_wal.hex](../../internal/storage/journal/testdata/golden_4cmd_wal.hex), [phase02_compat_wal.hex](../../internal/storage/testdata/phase02_compat_wal.hex)).

---

## 3. Changed & Added File Inventory

| Area | Files Created / Updated |
|---|---|
| **Domain & Protocol** | `internal/model/{command.go,codec.go,errors.go}`, `internal/config/{config.go,config_test.go}`, `pkg/protocol/{protocol.go,protocol_test.go}` |
| **Transaction & MVCC** | `internal/transaction/{transaction.go,transaction_test.go,transaction_model_oracle_test.go}`, `internal/storage/mvcc/{root.go,root_batch_test.go}` |
| **Journal & OS FS** | `internal/storage/journal/{format.go,scanner.go,fs.go,fs_linux.go,fs_windows.go,fs_other.go,journal_v2_test.go}`, `internal/storage/journal/testdata/{golden_v2_header.hex,golden_v2_frames.json,golden_v2_migrated_wal.hex}` |
| **Storage & Upgrade** | `internal/storage/{store.go,upgrade.go,recovery_io_test.go,mvcc_recovery_export_test.go,txn_admission_semantics_test.go,txn_concurrency_test.go,txn_upgrade_recovery_test.go,txn_whitebox_test.go,txn_bench_test.go}`, `internal/storage/testdata/{phase03_legacy_v1_wal.hex,phase03_legacy_manifest.json}` |
| **CLI & Fixtures** | `cmd/verityctl/{main.go,txn.go,main_test.go}`, `configs/transactions/{transfer,assertion_only,business_rejection,invalid_duplicate_mut}.example.json` |
| **Testkit & E2E Tests** | `internal/testkit/{disk.go,local_txn_oracle.go}`, `tests/{local_cli_test.go,txn_cli_test.go,txn_crash_upgrade_test.go}` |
| **Docs, Specs & Gate** | `docs/spec/{transactions,local-journal,local-storage,errors,proof-obligations,fault-model}.md`, `docs/{architecture,requirements}.md`, `docs/requirements.json`, `docs/adr/{README,ADR-027..032}.md`, `docs/phases/phase-04-report.md`, `README.md`, `Makefile`, `scripts/phase04/{main.go,main_test.go}` |

---

## 4. Architectural Decisions & Security Audit Counterexamples

### Key Decisions (`ADR-027`..`ADR-032`)
- **ADR-027:** Pure `transaction.Prepare` evaluates assertions against preceding snapshot, then checked distinct-key mutations with deterministic lowest-index failure attribution (`ASSERTION` before `MUTATION`).
- **ADR-028:** Two-phase `mvcc.Builder.ApplyBatch` isolates all staged history updates until every mutation succeeds; `LocalStore.Execute` advances boundary once per complete `KindTxn` frame including durable business rejections (`ASSERTION_FAILED`, `KEY_ABSENT`, `INVALID_INTEGER`, `INTEGER_OVERFLOW`).
- **ADR-029:** `VDBLOC02` (default for new stores; explicit v1 option preserved) & `VL02` `KindTxn` store full canonical `VDBC` command envelopes; strict `VL01`-before-`VL02` rule supports zero-copy legacy suffix upgrades while prohibiting post-v2 legacy appends.
- **ADR-030:** Bounded incremental `CheckPartialTxnPayload` proves prefix feasibility without tail guessing or full-file buffering.
- **ADR-031:** Explicit `UpgradeLocal` streaming copy, suffix SHA-256 + MVCC digest verification, atomic `RenameReplace` + `SyncDir`, and fail-closed `ERR_REPAIR_REQUIRED` / leftover-staging discipline.
- **ADR-032:** Honest CLI/protocol disclosure (`not_deduplicated_phase04: true`, exit `3` for durable business rejections vs exit `2` for structural/JSON errors vs exit `1` for operational/uncertain failures).

### Issues Found & Resolved During Development and Adversarial Audit
1. **Case-insensitive JSON tag fallback (High — `security-critic`):** Go's `encoding/json` accepted `{"CLIENT_ID":...}` or `{"client_id":...,"CLIENT_ID":...}` after `ValidateStrictJSONObject`. Fixed via `config.DecodeStrictJSONObject` verifying exact struct field tags before decoding (`TestConfigExactCaseJSONKeys`, `TestVerityctlTxnStrictInputAndStdoutFailure`).
2. **`--keys-json` strict validation gap (Medium — `security-critic`):** `parseBatchKeysJSON` bypassed `ValidateStrictJSONObject`, letting `{"key":null,"key_b64":"YQ=="}` and duplicates through. Routed through `config.DecodeStrictJSONObject`.
3. **Impossible `3..5`-byte post-assertion remainders in `CheckPartialTxnPayload` (Medium — `security-critic`):** Remainders of `3`, `4`, or `5` bytes after assertions cannot encode valid `MutationCount (0)` (`2`B) or `>= 1` mutation (`>= 6`B). Tightened checks at `keyLen`, `valLen`, and `MutationCount` boundaries so `ScanReader` returns `ScanCorrupt` instead of `ScanIncompleteTail`.
4. **CR/LF in strict base64 (Medium — `security-critic`):** `base64.StdEncoding.Strict()` ignores `\r`/`\n`. Added `decodeCanonicalBase64` rejecting `\r`/`\n` with `ErrInvalidCommand`.
5. **`--json` stdout failure plain-text stderr leak (Medium — `security-critic`):** Passing `*jsonOut` to post-commit & JSON stdout failure `writeError` calls ensures JSON `ErrorEnvelope` output on `stderr` in `--json` mode.
6. **Non-canonical `"-00"` and leading-zero integer strings (Medium — `security-critic`):** `Int64String`, `Uint64String`, and `parseStrictUint64Flag` now reject leading zeros (`"00"`, `"01"`, `"-00"`, `"-01"`).
7. **Windows symlink/reparse TOCTOU in `OSFS` (Medium — `security-critic`):** Switched `OSFS.OpenFile` to `CreateFileW` + `FILE_FLAG_OPEN_REPARSE_POINT` and verified `syscall.GetFileInformationByHandle` (`FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT == 0`) on opened `OpenFile` and `AcquireLock` handles.
8. **Unsupported VDBC version vs prohibited non-user kind tail consistency (Low — `security-critic`):** Preserved `ErrUnsupportedVersion` in `DecodePayloadForHeader`/`scanReader` and aligned `CommandKind != CommandKindUserTxn` to `ScanCorrupt` across `nBody == PayloadLen` and `nBody >= PayloadLen+1`.
9. **Minor CLI & candidate verification hardenings (Low — `security-critic`):** `verityctl model inspect --json` now outputs `sequence` as base-10 string; `runLocalVerify` prints `digest=unavailable` when `!rep.HasPrefixDigest`; `writeStreamFileAtomically` propagates `SyncDir` errors and guards `local.wal.upgrade`; `verifyCandidateV2File` bounds-checks `Read` counts.

---

## 5. Persisted Binary Format & Compatibility Plan

- **`VDBLOC02` Header (`64` bytes big-endian):** `[0..8)` Magic `VDBLOC02`, `[8..12)` Version=2, `[12..14)` Purpose=0, `[14..16)` Encoding=0, `[16..32)` 16B `StoreID`, `[32..36)` `MaxKeyBytes` (default `1024`), `[36..40)` `MaxValueBytes` (default `65536`), `[40..44)` `MaxPayloadBytes` (`8 + MaxKey + MaxValue`), `[44..48)` `TransactionLimit` (default `1048576`), `[48..50)` `MaxAssertions` (default `128`), `[50..52)` `MaxMutations` (default `128`), `[52..60)` Zero reserved (`8` bytes), `[60..64)` Header CRC32C (Castagnoli).
- **`VL02` Frame Layout:** `24B` header (`VL02` + `uint32 PayloadLen` + `uint64 Index` + `uint8 Kind (1=Put,2=Delete,3=Txn)` + `uint8 Flags=0` + `uint16 Reserved=0` + `uint32 HeaderCRC32C`) + `PayloadLen` bytes + `4B` Frame CRC32C (`crc32c(header[0:24] || payload)`). Maximum default `KindTxn` frame size: `24 + 1,048,576 + 4 = 1,048,604` bytes.
- **`VDBC` v1 `UserTxn` Payload:** `[0..4)` `VDBC` + `[4..6)` Version=1 + `[6]` Kind=`0x01` + `[7..23)` nonzero `ClientID` + `[23..31)` nonzero `Sequence` + `uint16 AssertionCount` + encoded assertions + `uint16 MutationCount` + distinct-key encoded mutations.
- **Upgrade & Compatibility Plan:** Empty/existing `VDBLOC01` stores remain readable and accept primitive `Put`/`Delete` emitting `VL01`, refuse transactions with `ERR_UPGRADE_REQUIRED` without mutating `local.wal`, and upgrade only via explicit offline `UpgradeLocal` / `verityctl local upgrade`.

---

## 6. Supported CLI Transfer, Upgrade & Boundary Evidence (`20261216T003655Z`)

Captured directly from `verityctl` smoke logs in `artifacts/phase-04/20261216T003655Z/`:
1. **Seed (`v1`=`acct/A=1000`, `v2`=`acct/B=300`):** `smoke_p04_get_many_v2.log` -> `snapshot_version="2"`, `acct/A`=`1000@1` (`YWNjdC9B` = `AAAAAAAAA+g=`), `acct/B`=`300@2` (`YWNjdC9C` = `AAAAAAAAASw=`), total `1300`.
2. **Transfer `125` (`transfer.example.json`):** `smoke_p04_txn_transfer.log` (exit `0`) -> `{"authority":"local_single_node_wal","status":"ok","code":"OK","outcome_version":"3","has_failure":false,"effective_changes":2,"not_deduplicated_phase04":true}`.
3. **Assertion-only (`assertion_only.example.json`):** `smoke_p04_txn_assert_only.log` (exit `0`) -> `effective_changes:0`, `outcome_version:"4"`.
4. **Business rejection (`business_rejection.example.json`):** `smoke_p04_txn_reject.log` (exit `3`) -> `{"authority":"local_single_node_wal","status":"rejected","code":"ASSERTION_FAILED","outcome_version":"5","has_failure":true,"failure":{"section":"ASSERTION","index":0,"reason":"INT_COMPARISON_FALSE"},"effective_changes":0,"not_deduplicated_phase04":true}`.
5. **Invalid duplicate mutation (`invalid_duplicate_mut.example.json`):** `smoke_p04_txn_invalid_dup.log` (exit `2`) -> `ERR_INVALID_COMMAND` on `stderr`, zero WAL growth.
6. **Post-restart/Latest check & Digests:** `smoke_p04_get_many_latest.log` (`snapshot_version="5"`, `acct/A=875@3` (`AAAAAAAAA2s=`), `acct/B=425@3` (`AAAAAAAAAak=`), total `1300`); `smoke_p04_history_export.log` (`VDB-HISTORY-01`, `158` B, SHA-256 `08835d9d17daa791e84181e520d6a4b2eb7d7b4177405eab2e17ef2ce3d4d170`); `smoke_p04_verify.log` (`CLEAN_EOF`, `472` B, `last_valid_index="5"`, matching `prefix_history_digest_sha256`).
7. **Legacy v1 Upgrade:** `smoke_p04_v1_txn_refused.log` (`ERR_UPGRADE_REQUIRED`, exit `1`) -> `smoke_p04_v1_upgrade.log` (`UPGRADED`, `1->2`, `114` B, `diag=e113980d...`, `history=6179ece0...`) -> `smoke_p04_v1_upgrade_idempotent.log` (`ALREADY_V2`, unchanged `114` B and digests).

---

## 7. Model Exploration, Max-Command & Fuzzing Results

- **Oracle Seeds (`TestTxnSeededOracleAndLiveVsReplayEquivalence`):**
  - `seed=20260401`: `80` steps, boundary `77`, outcomes `OK:19`, `ASSERTION_FAILED:35`, `KEY_ABSENT:5`, `INVALID_INTEGER:2` — exact match at every boundary `0..77` and full replay equivalence.
  - `seed=20260402`: `80` steps, boundary `77`, outcomes `OK:14`, `ASSERTION_FAILED:32`, `KEY_ABSENT:6`, `INVALID_INTEGER:9` — exact match at every boundary `0..77` and full replay equivalence.
- **Pure Oracle (`TestStructuralAdmissionExtremaAndRootOrderEquivalence`):** Checked signed extrema + 500 seeded pairs against `math/big` with zero discrepancies.
- **Exact Physical Ceiling (`TestMaxCommandCeilingAndInvalidAdmissions`):** Exact `1,048,576`-byte `UserTxn` (`1,048,604`-byte `VL02` frame) committed cleanly (`elapsed=4.4263ms`), `+1` byte excess rejected pre-admission without I/O.
- **Bounded Fuzzing (`-fuzztime=2s` each, 0 failures):**
  - `FuzzDecodeCommand` (`go_fuzz_decode_command.log`): `192,417` execs (`90,989/sec`), baseline `46`
  - `FuzzDecodeFrame` (`go_fuzz_decode_frame.log`): `133,453` execs (`44,477/sec`), baseline `15`
  - `FuzzFramePrefix` (`go_fuzz_frame_prefix.log`): `86,297` execs (`40,989/sec`), total corpus `70`
  - `FuzzTxnPrefix` (`go_fuzz_txn_prefix.log`): `19,168` execs (`6,388/sec`), total corpus `18`
- **Test Coverage (`go_tool_cover_func.log`):** `72.4%` total statements across `./internal/{transaction,storage/mvcc,storage/journal,storage}` (`ApplyBatch` `94.7%`/`93.4%`, `CheckPartialTxnPayload` `85.6%`, `Execute`/`ExecuteBytes` `100.0%`, `executeCommon` `79.3%`, `UpgradeLocal` `79.5%`, `Evaluate` `83.1%`).

---

## 8. Process Crash & Modeled Fault Injection Evidence

### Real OS Subprocess Crash Matrix (`go_test_p04_crash_upgrade.log`, `PASS`, `2.236s`)
| Suite / Checkpoint | Hook / Cut | Verified Recovery Outcome | Duration |
|---|---|---|---|
| **P04-REC-04** (`upgrade_staging_create`) | `OnBeforeUpgradeStagingCreate` | No staging file, v1 WAL untouched; resume upgrade to v2 succeeds, digests match | `0.03s` |
| **P04-REC-04** (`upgrade_header_write`) | `OnAfterUpgradeHeaderWrite` | v1 WAL intact; leftover `local.wal.upgrade` blocks silent auto-promote; resume upgrade succeeds | `0.04s` |
| **P04-REC-04** (`upgrade_copy_before_sync`) | `OnAfterUpgradeCopyBeforeSync` | v1 WAL intact; leftover staging blocked; operator remove -> upgrade succeeds | `0.03s` |
| **P04-REC-04** (`upgrade_sync_before_close`) | `OnAfterUpgradeSyncBeforeClose` | v1 WAL intact; leftover staging blocked; operator remove -> upgrade succeeds | `0.07s` |
| **P04-REC-04** (`upgrade_before_rename`) | `OnBeforeUpgradeRename` | v1 WAL intact (not auto-promoted); operator remove -> upgrade succeeds | `0.05s` |
| **P04-REC-04** (`upgrade_after_rename_before_dir`) | `OnAfterUpgradeRenameBeforeDir` | Clean v1 or v2 without tearing; `AppliedIndex=7`, exact digests; txn 8 succeeds | `0.05s` |
| **P04-REC-04** (`upgrade_after_dir_sync`) | `OnAfterUpgradeDirSyncBeforeReopen` | Clean v2; repeat upgrade=`ALREADY_V2`; txn 8 succeeds & persists | `0.05s` |
| **P04-REC-04** (`upgrade_after_return`) | `OnAfterUpgradeVerifyBeforeReturn` | Clean v2; repeat upgrade=`ALREADY_V2`; txn 8 succeeds & persists | `0.08s` |
| **P04-REC-07** (`txn_before_append`) | `OnBeforeTxnAppend` | `AppliedIndex=2`, `RepairedTail=false`, A=1000@1, B=300@2; next txn=3 | `0.10s` |
| **P04-REC-07** (`txn_partial_header`) | `partialOSFS(10B)` | `AppliedIndex=2`, `RepairedTail=true`, A=1000, B=300; next txn=3 | `0.16s` |
| **P04-REC-07** (`txn_partial_payload`) | `partialOSFS(32B)` | `AppliedIndex=2`, `RepairedTail=true`, A=1000, B=300; next txn=3 | `0.09s` |
| **P04-REC-07** (`txn_partial_trailer`) | `partialOSFS(-2B)` | `AppliedIndex=2`, `RepairedTail=true`, A=1000, B=300; next txn=3 | `0.14s` |
| **P04-REC-07** (`txn_after_append_before_sync`) | `OnAfterTxnAppendBeforeSync` | Either `AppliedIndex=2` or complete `3` (`RepairedTail=false`), A+B=1300 | `0.09s` |
| **P04-REC-08** (`txn_after_sync_before_publish`) | `OnAfterTxnSyncBeforePublish` | Committed OK recovered: `AppliedIndex=3`, A=750@3, B=550@3 | `0.09s` |
| **P04-REC-08** (`txn_after_publish_before_resp`) | `OnAfterExecutePublishBeforeReturn` | In-process GetMany saw v3 before kill; reopened `AppliedIndex=3`, 750/550 | `0.08s` |
| **P04-REC-08** (`txn_reject_after_sync_before_publish`) | `OnAfterTxnSyncBeforePublish` | Durable `ASSERTION_FAILED` recovered at v3; A=1000@1, B=300@2 | `0.08s` |
| **P04-REC-08** (`txn_reject_after_publish_before_resp`) | `OnAfterExecutePublishBeforeReturn` | Durable `ASSERTION_FAILED` recovered at v3; A=1000@1, B=300@2 | `0.07s` |
| **P04-REC-08** (`after_external_ack_oracle_and_boundaries`) | `ack` at v5 | Boundaries `0..5` match `DiagDigestAt` & `HistoryDigestAt`; post-crash txn 6 OK | `0.10s` |

### Modeled Disk Fault Injection (`TestModeledFSUpgradeOutcomesAndTxnFailures`, `PASS`, `0.00s`)
- Exercised `ModeledFS` failures on `staging_open_err`, `staging_write_err`, `staging_sync_err`, `rename_err`, `sync_dir_err_uncertain` (`OutcomeUncertain=true`), BOTH pre-`SyncDir` crash outcomes (`PromotePendingRenameOnCrash=false` keeping valid v1 vs `true` committing valid v2), `txn_sync_err_volatile_lost`, and `txn_sync_err_complete_survived` (plus store poisoning). ModeledFS errors validate error paths & crash semantics where real Windows syscall errors cannot deterministically fail mid-`SyncDir`; they are not claimed as hardware tests.

---

## 9. Benchmarks (Observed Windows/NTFS Baseline, Sync Active)

Environment: `Intel(R) Core(TM) i5-10300H CPU @ 2.50GHz`, `windows/amd64`, NTFS with real `FlushFileBuffers` (`Sync()`) active on all durable writes (`-benchmem`, `-benchtime=250ms` for Phase 04, `-benchtime=200ms` for Phase 03 regression).

| Benchmark (`internal/storage`) | Iterations (`N`) | Latency (`ns/op`) | Alloc Bytes (`B/op`) | Allocs (`allocs/op`) | Notes |
|---|---:|---:|---:|---:|---|
| `BenchmarkTxnPreparePure/ok_muts_1` | 13,390 | 67,391 | 49,816 | 19 | Pure in-memory CoW plan (`500` keys) |
| `BenchmarkTxnPreparePure/ok_muts_2` | 9,987 | 42,288 | 50,176 | 27 |  |
| `BenchmarkTxnPreparePure/ok_muts_8` | 9,272 | 29,699 | 52,512 | 75 |  |
| `BenchmarkTxnPreparePure/ok_muts_32` | 10,000 | 35,891 | 65,520 | 273 |  |
| `BenchmarkTxnPreparePure/ok_muts_128` | 5,174 | 69,624 | 113,264 | 1,041 | Max default `MaxMutations` |
| `BenchmarkTxnPreparePure/assertion_failed` | 703,267 | 509.0 | 384 | 10 | Short-circuits before mutation cloning |
| `BenchmarkLocalStoreDurableTxn/durable_sync_muts_1` | 372 | 829,235 | 9,630 | 36 | Real `WriteAll` + `Sync()` |
| `BenchmarkLocalStoreDurableTxn/durable_sync_muts_2` | 322 | 884,207 | 16,329 | 56 |  |
| `BenchmarkLocalStoreDurableTxn/durable_sync_muts_8` | 370 | 970,043 | 72,022 | 178 |  |
| `BenchmarkLocalStoreDurableTxn/durable_sync_muts_32` | 387 | 1,100,967 | 310,382 | 676 |  |
| `BenchmarkLocalStoreDurableTxn/durable_sync_muts_128` | 192 | 1,727,704 | 713,047 | 2,596 |  |
| `BenchmarkLocalStoreDurableTxn/durable_sync_rejected_assertion` | 278 | 1,025,616 | 1,429 | 35 | Durable rejection still syncs `VL02` |
| `BenchmarkGetManyUnderTxnLoad` | 993,607 | 283.6 | 227 | 4 | Concurrent reader vs active txns |
| `BenchmarkMixedReplayAndUpgrade/mixed_replay_102_records` | 146 | 2,365,070 | 1,236,142 | 3,710 | `OpenLocal` over 102 mixed records |
| `BenchmarkMixedReplayAndUpgrade/upgrade_v1_100_records` | 33 | 8,415,673 | 2,631,480 | 3,556 | Full copy+verify+replace+reverify |
| `BenchmarkMVCCLookupPure/long_hist_1000_mid` | 3,149,928 | 68.45 | 64 | 1 | Phase 03 regression baseline |
| `BenchmarkMVCCReplayAndExport/open_local_replay_500` | 61 | 3,816,911 | 1,283,501 | 2,760 | Phase 03 regression baseline |

---

## 10. Traceability Matrix (`P04-I01`..`I18`, `TXN-01`, and All 58 Catalog Cases)

### Invariants & Master Requirement (`TXN-01`, `P04-I01`..`P04-I18`)
| ID | Source Owner | Test Evidence (`go_test_all`) | Status |
|---|---|---|---|
| `TXN-01` | `internal/transaction`, `internal/storage/mvcc`, `internal/storage` | `TestPureAssertionsAndMutationSemantics`, `TestBuilderBatchAtomicityLookupAndFreeze`, `TestWorkedHistoryTransferNonDedupAndRawFrames`, `TestPhase04CLITransferAndRejectionWorkflow` | PASS |
| `P04-I01` | `internal/model`, `internal/storage`, `cmd/verityctl` | `TestStructuralAdmissionExtremaAndRootOrderEquivalence`, `TestMaxCommandCeilingAndInvalidAdmissions`, `TestVerityctlTxnStrictInputAndStdoutFailure` | PASS |
| `P04-I02` | `internal/transaction` | `TestPureAssertionsAndMutationSemantics`, `TestPrecedenceAtomicityOverflowAndNoAliasing` | PASS |
| `P04-I03` | `internal/transaction` | `TestPrecedenceAtomicityOverflowAndNoAliasing`, `TestStructuralAdmissionExtremaAndRootOrderEquivalence` | PASS |
| `P04-I04` | `internal/model`, `internal/transaction` | `TestStructuralAdmissionExtremaAndRootOrderEquivalence`, `TestInt64CanonicalEncoding`, `TestCheckedAddInt64AgainstBigInt` | PASS |
| `P04-I05` | `internal/transaction`, `internal/storage/mvcc`, `internal/storage` | `TestOverflowAtomicityTransfersAndExportIsolation`, `TestPrecedenceAtomicityOverflowAndNoAliasing`, `TestWorkedHistoryTransferNonDedupAndRawFrames` | PASS |
| `P04-I06` | `internal/storage/mvcc`, `internal/storage` | `TestWorkedHistoryTransferNonDedupAndRawFrames`, `TestBuilderBatchAtomicityLookupAndFreeze` | PASS |
| `P04-I07` | `internal/storage`, `internal/storage/mvcc` | `TestWorkedHistoryTransferNonDedupAndRawFrames`, `TestTxnSeededOracleAndLiveVsReplayEquivalence` | PASS |
| `P04-I08` | `internal/storage/journal`, `internal/storage` | `TestV2TransactionFrameGoldensAndContinuity`, `TestWorkedHistoryTransferNonDedupAndRawFrames` | PASS |
| `P04-I09` | `internal/storage` | `TestTxnConcurrencyReadersAcrossStagesAndPinnedViews`, `TestTxnCrashPostSyncAndRejectedMatrix` | PASS |
| `P04-I10` | `internal/storage` | `TestModeledFSUpgradeOutcomesAndTxnFailures`, `TestTxnWriteSerializationCancelCloseAndPoisoning` | PASS |
| `P04-I11` | `internal/storage`, `internal/storage/mvcc` | `TestTxnConcurrencyReadersAcrossStagesAndPinnedViews`, `TestTxnConcurrencyCASAddsAndTransfers` | PASS |
| `P04-I12` | `internal/model`, `internal/storage` | `TestMutableSliceOwnership`, `TestTxnConcurrencyReadersAcrossStagesAndPinnedViews`, `TestTxnWriteSerializationCancelCloseAndPoisoning` | PASS |
| `P04-I13` | `internal/storage`, `internal/transaction` | `TestTxnSeededOracleAndLiveVsReplayEquivalence`, `TestTxnCrashPostSyncAndRejectedMatrix` | PASS |
| `P04-I14` | `internal/storage/journal`, `internal/storage` | `TestContradictoryTxnPartialTails`, `TestCompleteCorruptTxnFramesAndNonResync`, `TestV2FormatConfusionUnknownKindsAndFrozenV1Decoder` | PASS |
| `P04-I15` | `internal/storage/journal`, `internal/storage` | `TestLegacyV1CompatibilityAndExplicitUpgrade`, `TestUpgradeUnsafeAndInvalidPreconditions`, `TestUpgradeCrashRecoveryMatrix` | PASS |
| `P04-I16` | `internal/storage` | `TestTxnWriteSerializationCancelCloseAndPoisoning`, `TestTxnSeededOracleAndLiveVsReplayEquivalence` | PASS |
| `P04-I17` | `internal/storage`, `cmd/verityctl`, `pkg/protocol` | `TestLocalCLICapabilitiesAndRegressions`, `TestPhase04CLINonDeduplicatedResubmission`, `TestWorkedHistoryTransferNonDedupAndRawFrames` | PASS |
| `P04-I18` | `internal/storage` | `TestOverflowAtomicityTransfersAndExportIsolation`, `TestWorkedHistoryTransferNonDedupAndRawFrames`, `TestPhase04CLITransferAndRejectionWorkflow` | PASS |

### Mandatory 58 Catalog Cases (`P04-ADM-01` .. `P04-INT-08`)
| Catalog ID | Primary Source / Package | Verification Evidence | Gate Result |
|---|---|---|---|
| `P04-ADM-01` | `internal/model`, `internal/storage` | `TestWorkedHistoryTransferNonDedupAndRawFrames`, `TestV2TransactionFrameGoldensAndContinuity` | PASS |
| `P04-ADM-02` | `internal/transaction`, `internal/storage` | `TestPureAssertionsAndMutationSemantics`, `TestWorkedHistoryTransferNonDedupAndRawFrames` | PASS |
| `P04-ADM-03` | `internal/model`, `internal/transaction` | `TestStructuralAdmissionExtremaAndRootOrderEquivalence`, `TestRepeatedMutationKeysRejected` | PASS |
| `P04-ADM-04` | `internal/model`, `cmd/verityctl`, `internal/storage` | `TestUnknownVersionsAndTags`, `TestMaxCommandCeilingAndInvalidAdmissions`, `TestVerityctlTxnStrictInputAndStdoutFailure` | PASS |
| `P04-ADM-05` | `internal/model`, `internal/storage` | `TestCommandCountAndSizeCeilings`, `TestMaxCommandCeilingAndInvalidAdmissions`, `TestStructuralAdmissionExtremaAndRootOrderEquivalence` | PASS |
| `P04-ADM-06` | `internal/transaction`, `internal/storage`, `tests` | `TestWorkedHistoryTransferNonDedupAndRawFrames`, `TestPrecedenceAtomicityOverflowAndNoAliasing`, `TestPhase04CLINonDeduplicatedResubmission` | PASS |
| `P04-ADM-07` | `internal/storage`, `internal/storage/mvcc` | `TestControllerOverflowAndCheckedArithmetic`, `TestMVCCFutureBoundaryAndMaxArithmetic` | PASS |
| `P04-SEM-01`..`04` | `internal/transaction` | `TestPureAssertionsAndMutationSemantics` | PASS |
| `P04-SEM-05`..`06`, `08` | `internal/transaction` | `TestPrecedenceAtomicityOverflowAndNoAliasing` | PASS |
| `P04-SEM-07` | `internal/transaction`, `internal/storage` | `TestStructuralAdmissionExtremaAndRootOrderEquivalence`, `TestWorkedHistoryTransferNonDedupAndRawFrames` | PASS |
| `P04-MUT-01` | `internal/storage/mvcc`, `internal/storage` | `TestBuilderBatchAtomicityLookupAndFreeze`, `TestTxnSeededOracleAndLiveVsReplayEquivalence` | PASS |
| `P04-MUT-02`..`03` | `internal/transaction`, `internal/storage` | `TestPureAssertionsAndMutationSemantics`, `TestWorkedHistoryTransferNonDedupAndRawFrames`, `TestBuilderBatchAtomicityLookupAndFreeze` | PASS |
| `P04-MUT-04` | `internal/transaction`, `internal/storage` | `TestPrecedenceAtomicityOverflowAndNoAliasing`, `TestOverflowAtomicityTransfersAndExportIsolation` | PASS |
| `P04-MUT-05` | `internal/transaction`, `internal/model` | `TestStructuralAdmissionExtremaAndRootOrderEquivalence`, `TestPrecedenceAtomicityOverflowAndNoAliasing`, `TestCheckedAddInt64AgainstBigInt` | PASS |
| `P04-MUT-06` | `internal/transaction`, `internal/storage` | `TestPrecedenceAtomicityOverflowAndNoAliasing`, `TestOverflowAtomicityTransfersAndExportIsolation` | PASS |
| `P04-MUT-07` | `internal/storage`, `tests` | `TestWorkedHistoryTransferNonDedupAndRawFrames`, `TestPhase04CLITransferAndRejectionWorkflow` | PASS |
| `P04-MUT-08` | `internal/storage` | `TestOverflowAtomicityTransfersAndExportIsolation`, `TestWorkedHistoryTransferNonDedupAndRawFrames` | PASS |
| `P04-MUT-09` | `internal/storage` | `TestWorkedHistoryTransferNonDedupAndRawFrames`, `TestTxnSeededOracleAndLiveVsReplayEquivalence` | PASS |
| `P04-CON-01`..`02` | `internal/storage` | `TestTxnConcurrencyReadersAcrossStagesAndPinnedViews` | PASS |
| `P04-CON-03`..`05` | `internal/storage` | `TestTxnConcurrencyCASAddsAndTransfers` | PASS |
| `P04-CON-06` | `internal/storage` | `TestTxnWriteSerializationCancelCloseAndPoisoning` | PASS |
| `P04-CON-07` | `internal/storage`, `internal/storage/mvcc` | `TestTxnWriteSerializationCancelCloseAndPoisoning`, `TestMVCCIndependentBranchesSpareCapacity` (`go_test_race` `BLOCKED`) | PARTIAL / BLOCKED (-race) |
| `P04-CON-08` | `internal/storage` | `TestTxnWriteSerializationCancelCloseAndPoisoning` (`go_test_race` `BLOCKED`) | PARTIAL / BLOCKED (-race) |
| `P04-FMT-01` | `internal/storage/journal` | `TestV2IndependentHeaderAndCRCFixture` | PASS |
| `P04-FMT-02` | `internal/storage/journal` | `TestV2TransactionFrameGoldensAndContinuity` | PASS |
| `P04-FMT-03` | `internal/storage` | `TestLegacyV1CompatibilityAndExplicitUpgrade` | PASS |
| `P04-FMT-04` | `internal/storage/journal` | `TestV2FormatConfusionUnknownKindsAndFrozenV1Decoder` | PASS |
| `P04-FMT-05` | `internal/storage/journal` | `TestExhaustiveValidTxnFrameCutPoints` | PASS |
| `P04-FMT-06` | `internal/storage/journal` | `TestContradictoryTxnPartialTails` | PASS |
| `P04-FMT-07` | `internal/storage/journal` | `TestCompleteCorruptTxnFramesAndNonResync` | PASS |
| `P04-FMT-08` | `internal/model`, `internal/storage/journal` | `FuzzTxnPrefix`, `FuzzDecodeCommand`, `FuzzDecodeFrame`, `FuzzFramePrefix`, `TestCompleteCorruptTxnFramesAndNonResync` | PASS |
| `P04-FMT-09` | `internal/storage`, `internal/storage/journal` | `TestMaxCommandCeilingAndInvalidAdmissions`, `TestV2IndependentHeaderAndCRCFixture` | PASS |
| `P04-REC-01` | `internal/storage` | `TestLegacyV1CompatibilityAndExplicitUpgrade` | PASS |
| `P04-REC-02` | `internal/storage` | `TestUpgradeUnsafeAndInvalidPreconditions` | PASS |
| `P04-REC-03` | `internal/storage` | `TestModeledFSUpgradeOutcomesAndTxnFailures` | PASS |
| `P04-REC-04` | `tests` | `TestUpgradeCrashRecoveryMatrix` (8 real OS subprocess checkpoints) | PASS |
| `P04-REC-05` | `internal/storage` | `TestTxnSeededOracleAndLiveVsReplayEquivalence` | PASS |
| `P04-REC-06` | `internal/storage` | `TestModeledFSUpgradeOutcomesAndTxnFailures` | PASS |
| `P04-REC-07` | `tests` | `TestTxnCrashPreSyncMatrix` (5 real OS subprocess checkpoints) | PASS |
| `P04-REC-08` | `tests` | `TestTxnCrashPostSyncAndRejectedMatrix` (5 real OS subprocess checkpoints, committed & rejected) | PASS |
| `P04-REC-09` | `internal/storage` | `TestTxnPostSyncPublicationInvariantPoisonAndNoTruncate`, `TestTxnTailRepairTruncateAndSyncFailures` | PASS |
| `P04-INT-01` | `tests`, `cmd/verityctl` | `TestPhase04CLITransferAndRejectionWorkflow` + CLI smokes in run `20261216T003655Z` | PASS |
| `P04-INT-02` | `cmd/verityctl`, `tests` | `TestVerityctlTxnStrictInputAndStdoutFailure`, `TestPhase04CLITransferAndRejectionWorkflow`, `TestLocalCLICapabilitiesAndRegressions` | PASS |
| `P04-INT-03` | `internal/storage`, `internal/testkit` | `TestTxnSeededOracleAndLiveVsReplayEquivalence` | PASS |
| `P04-INT-04` | `scripts/phase04`, all packages | `go_test_all`, `go_vet`, `go_vet_linux`, fuzzing `PASS`; `go_test_race` **`BLOCKED`** (`CGO_ENABLED=0`) | PARTIAL / BLOCKED (-race) |
| `P04-INT-05` | `internal/storage/txn_bench_test.go` | `go_bench_p04_txn_storage`, `go_bench_p03_mvcc_baseline` | PASS |
| `P04-INT-06` | `internal/storage` | `TestOverflowAtomicityTransfersAndExportIsolation`, `TestWorkedHistoryTransferNonDedupAndRawFrames` | PASS |
| `P04-INT-07` | `cmd/verityctl`, `tests` | `TestVerityctlTxnStrictInputAndStdoutFailure`, `TestPhase04CLIV1UpgradeAndTxnWorkflow`, `TestPhase04CLINonDeduplicatedResubmission` | PASS |
| `P04-INT-08` | `scripts/phase04`, `internal/testkit`, `tests` | `TestPhase04VerifyRunnerFailurePropagation`, `TestRequirementsRegistryConsistency`, `TestPhase04CLITransferAndRejectionWorkflow` | PASS |

---

## 11. Known Correctness Limitations vs. Potential Optimizations

### Correctness Limitations & Honest Gate Boundaries (Unchanged by Design in Phase 04)
- **No Request Deduplication (`Phase 08`):** Re-submitting identical `(ClientID, Sequence)` re-evaluates and appends a new boundary; after a post-commit `stdout` delivery error (`exit 1`), callers must check state (e.g. `MUTATION_VERSION_EQUAL` or `get-many`) rather than assuming idempotent replay.
- **Host Environment Gate (`NO-GO`):** `go test -race` is `BLOCKED` on this Windows host without `gcc`/`cgo`, and Windows NTFS does not substitute for final Linux `ext4`/`xfs` POSIX durability sign-off (`fsync`/`fdatasync`/`renameat`). Running `make verify-phase-04` on Linux with `CGO_ENABLED=1` is required before issuing `GO`.
- **Single-Node Authority:** All reads, assertions, and transactions are local single-shard WAL barriers only (`Phase 05–09` add transport, Raft quorum commit, and linearizable reads).
- **Uncompacted Retention (`Phase 11`):** Every version `0..applied` (including durable rejections) stays in memory and `local.wal`.

### Non-Blocking Optimization Opportunities (Not Safety Defects)
- `Root.ApplyBatch` clones the full top-level key map (`O(K)` per committed batch) rather than using a persistent radix/HAMT structure.
- `CheckPartialTxnPayload` allocates a small `map[string]struct{}` proportional to completed mutations (`<= 128` by default) rather than scanning without allocation.
- `OpenLocal` replays sequentially from offset 64 until recovery snapshots (`Phase 10`) are implemented.
