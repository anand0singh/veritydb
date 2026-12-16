# VerityDB Phase 01 Completion Report

**Phase:** 01 of 15 — Engineering foundation and correctness specification  
**Phase Specification:** `FTTDB-P01-01` (rev 1.0)  
**Parent Contract:** `FTTDB-MASTER-01` (rev 1.0)  
**Verification Run ID:** `run-20261215T205436Z-11556`  
**Evidence Manifest:** [`artifacts/phase-01/run-20261215T205436Z-11556/manifest.json`](../../artifacts/phase-01/run-20261215T205436Z-11556/manifest.json)

---

## 1. Executive Decision

**Decision: NO-GO** (conditional on host race-detector verification)

- **16 of 17** automated verification checks in `run-20261215T205436Z-11556` **PASSED** (`go version`, `go env`, `go list ./...`, `go list -m all`, nonmutating `gofmt -l .`, `go vet ./...`, compiling all 3 CLI binaries, CLI smoke checks, all unit/integration/oracle/registry tests, 3x repeatability tests, coverage profile `87.8%` statements, and a 10-second `FuzzDecodeCommand` smoke run totaling `907,704` executions with zero panics or round-trip violations).
- **1 critical check is BLOCKED (`P01-BUILD-04` race sub-check):** `go test -race -count=1 ./...` exited with code `2` (`go: -race requires cgo; enable cgo by setting CGO_ENABLED=1`) because this `windows/amd64` host has `CGO_ENABLED=0`, no C compiler (`gcc`/`clang`), no installed WSL distribution, and no Docker daemon.
- Per `FTTDB-P01-01` §1.1, §12, §13, and §15, a blocked critical check yields **NO-GO** until `go test -race -count=1 ./...` is executed on a cgo/gcc-capable host (or Linux CI) and returns `0`.

---

## 2. Intended Scope and Actual Scope

- **Intended Scope:** Establish the Go module, toolchain pinning, specifications (correctness vocabulary, `VDBC` v1 command format, error taxonomy, strict configuration contract, fault model, proof obligations, testing strategy), 12 ADRs, requirements registry, executable domain primitives, checked arithmetic, structural validator, canonical binary codec, strict nonmutating configuration loader, narrow local CLI binaries, deterministic testkit with spec-only transfer oracle, and automated verification runner.
- **Actual Scope Delivered:** All intended Phase 01 deliverables were implemented and verified (except `-race` instrumentation on this host). Zero storage, WAL, MVCC, consensus, transport, or launcher runtime behavior was fabricated; all unimplemented runtime CLI commands fail honestly with exit code `1` and `ERR_NOT_IMPLEMENTED`.

---

## 3. Baseline and Final Repository Identifiers

- **Workspace:** `D:\projects\pyscript`
- **Baseline State:** Empty project directory; no `.git` repository initialized (`source_identifier: "working-tree-no-git-repo"`).
- **Toolchain Observed:** `go version go1.27.1 windows/amd64` (`GOOS=windows`, `GOARCH=amd64`, `CGO_ENABLED=0`, `GOTOOLCHAIN=auto`), `GNU Make 4.4.1`, `git version 2.55.0.windows.3`.
- **Module:** `veritydb` pinned to `go 1.27.1` in `go.mod`, zero external dependencies (no `go.sum`).

---

## 4. Implementation Summary and Package Ownership

| File / Package | Owner / Responsibility |
|---|---|
| `go.mod`, `.gitignore`, `Makefile`, `README.md` | Module root, ignore rules, portable build/verify entry points |
| `internal/model/errors.go` | Typed `CodedError`, `ErrorCode`, `ErrorCategory`, `BusinessResultCode`, `errors.Is`/`errors.As` support |
| `internal/model/types.go` | `Limits`, `Version`, `OptionalVersion`, `LogIndex`, `Term`, `Sequence`, `ClientID`, `ClusterID`, `Fingerprint`, big-endian `int64` codec, `CheckedAddInt64` |
| `internal/model/command.go` | `CommandEnvelope`, `UserCommand`, `Assertion`, `Mutation`, defensive copy constructors, `NewTransferCommand`, `ValidateUserCommand`, `ValidateEnvelope` |
| `internal/model/codec.go` | `VDBC` v1 canonical encoder/decoder (`EncodeEnvelope`, `DecodeEnvelope`, `DecodeUserCommand`, `CommandFingerprint`) |
| `internal/model/testdata/*` | Independently verified hex golden fixtures (`golden_transfer.hex` [71 B], `golden_empty_put.hex` [51 B], `golden_manifest.json`) |
| `internal/model/model_test.go` | Model, command, codec, golden, slice-aliasing, and `FuzzDecodeCommand` tests |
| `internal/config/config.go`, `config_test.go` | Strict `schema_version: 1` JSON loader, duplicate-key/null/trailing-token/depth checks, endpoint & nonmutating `data_dir` validation |
| `pkg/protocol/protocol.go`, `protocol_test.go` | Sanitized `ErrorEnvelope` and `Capabilities` DTOs |
| `internal/testkit/generator.go`, `oracle.go`, `trace.go`, `testkit_test.go` | Isolated splitmix64 `Generator`, spec-only `TransferSpecOracle`, `Scenario`/`TraceEvent` validator, requirements registry verifier |
| `cmd/verityd/main.go`, `cmd/verityctl/main.go`, `cmd/veritycluster/main.go` | Local CLI tools (`version`, `capabilities`, `config check`, `model inspect`) and explicit `ERR_NOT_IMPLEMENTED` refusal for deferred commands |
| `tests/cli_test.go` | Subprocess CLI verification building real binaries to `t.TempDir()` |
| `configs/cluster.local.example.json` | Validated 3-voter loopback cluster sample configuration |
| `scripts/verify_phase_01.go` | Portable Go verification runner writing `artifacts/phase-01/<run-id>/manifest.json` |
| `docs/architecture.md`, `docs/testing.md`, `docs/requirements.md`, `docs/requirements.json`, `docs/spec/*`, `docs/adr/*` | Specifications, 12 ADRs, traceability map, and this phase report |

---

## 5. Adopted and Refined Architectural Decisions

1. **All-zero `ClientID` and nil `ClusterID` prohibited (`ADR-006`, `docs/spec/command-format.md`):** `ClientID` uses 32 lowercase hex digits (no hyphens) and rejects `[16]byte{}`; `ClusterID` uses canonical lowercase hyphenated UUID (`8-4-4-4-12`) and rejects the nil UUID, keeping client and cluster identities syntactically distinct.
2. **Inactive field strictness + nil-to-empty `Value` normalization (`ADR-004`, `ADR-005`):** On `AssertValueEquals` and `MutPut`, `Value == nil` normalizes to canonical `[]byte{}`. On tags where `Value` is inactive (`AssertExists`, `AssertAbsent`, `MutDelete`, etc.), even a non-nil `[]byte{}` is rejected as an extra inactive field.
3. **JSON explicit `null` and duplicate keys (`ADR-010`):** A streaming `json.Decoder` token walker validates syntax, nesting depth (`<= 16`), zero duplicate keys at all object levels, zero explicit `null` values, and absence of trailing tokens before struct unmarshaling (`DisallowUnknownFields()`).
4. **System commands isolated from user admission (`VDBC` v1):** `CommandKindSystemNoop (0x02)` and `CommandKindSystemReadBarrier (0x03)` serialize as 7-byte headers with zero payload and are rejected by `DecodeUserCommand` (`P01-CMD-05`).
5. **Adversarial review fixes applied prior to final verification:** Added depth increment in `walkJSONArray`, enforced the documented 64-byte minimum `max_command_bytes` floor in `Limits.Validate()`, fixed `testkit.Generator` mutation key generation for `MaxKeyBytes < 8`, bounded `--hex-file` reads in `verityctl` via `io.LimitReader`, rejected ASCII control characters in endpoints, rejected Windows drive-relative `data_dir` values (e.g., `C:data`), and validated `EventKind` values in `ValidateScenario`.

---

## 6. Requirement-by-Requirement Status

### Phase 01 Requirements

| Req ID | Status | Supporting Evidence (Tests / Inspection) |
|---|---|---|
| `P01-BUILD-01` | **PASS** | `go_version`, `go_env`, `go_list_packages`, `go_list_modules` (9 internal/cmd/pkg/test packages, 0 external modules) |
| `P01-BUILD-02` | **PASS** | `gofmt_check` (clean), `go_vet` (exit 0) |
| `P01-BUILD-03` | **PASS** | `build_verityd`, `build_verityctl`, `build_veritycluster`, `smoke_verityd_config_check`, `smoke_verityctl_model_inspect` |
| `P01-BUILD-04` | **BLOCKED** | `go_test_repeat` (`-count=3`) **PASS**; `go_test_race` (`-race`) **BLOCKED** (exit 2: `cgo`/`gcc` unavailable on Windows host) |
| `P01-CFG-01` | **PASS** | `TestConfigValidMembership` (verifies defaults, `MemberByNodeID`, no directory creation, example file) |
| `P01-CFG-02` | **PASS** | `TestConfigCardinalityAndUniqueness` (0/1/2/4 members, duplicate `node_id`, nil `cluster_id`, uppercase `node_id`) |
| `P01-CFG-03` | **PASS** | `TestConfigEndpoints` (port 0/65536, missing host, whitespace, control char, scheme, wildcards, IPv6 normalization & collision) |
| `P01-CFG-04` | **PASS** | `TestConfigPathsAndNoSideEffects` (relative lexical duplicates, root path, Windows drive-relative path, nonmutating load) |
| `P01-CFG-05` | **PASS** | `TestConfigTimingAndBounds` (valid boundary, explicit 0, negative, `< 3x`, inverted range, duration overflow) |
| `P01-CFG-06` | **PASS** | `TestConfigStrictJSONGrammar` (unknown field, top/nested duplicate keys, trailing JSON, explicit `null`, depth limit, bad version) |
| `P01-CFG-07` | **PASS** | `TestConfigLimitsConsistency` (contradictory `max_command_bytes`, zero `max_value_bytes`, undersized `max_http_body_bytes`) |
| `P01-CFG-08` | **PASS** | `TestConfigFileErrorsAndSizeLimit` (missing file `ERR_IO`, >1 MiB `ERR_LIMIT_EXCEEDED`) |
| `P01-MOD-01` | **PASS** | `TestOpaqueKeysAndValues` (NUL/high/NFC/NFD bytes, 0-byte value, empty key rejected, max key length) |
| `P01-MOD-02` | **PASS** | `TestInt64CanonicalEncoding` (independent hex fixtures for `0, 1, -1, 125, -125, MaxInt64, MinInt64`; len 0/7/9 rejected) |
| `P01-MOD-03` | **PASS** | `TestCheckedAddInt64AgainstBigInt` (verified exhaustively across boundary grid against `math/big.Int`) |
| `P01-MOD-04` | **PASS** | `TestClientIDAndSequence`, `TestClusterID` (canonical hex/UUID, all-zero rejected, `Sequence(0)` & `MaxUint64` exhaustion) |
| `P01-MOD-05` | **PASS** | `TestVersionLogIndexAndTerm` (`Version(0)`, `OptionalVersion` vs `0`, `MaxUint64` checked increment) |
| `P01-CMD-01` | **PASS** | `TestValidTransactionShapes` (put, nil-put, delete, add, assertion-only, multi-mutation; empty user txn rejected) |
| `P01-CMD-02` | **PASS** | `TestAssertionsAndActiveFields` (all 6 assertion & 3 mutation tags, prohibited inactive fields, unknown tags) |
| `P01-CMD-03` | **PASS** | `TestRepeatedMutationKeysRejected` (same key rejected; NFC vs NFD distinct byte keys permitted) |
| `P01-CMD-04` | **PASS** | `TestCommandCountAndSizeCeilings` (exact max assertions/mutations/values, +1 rejected, 1 MiB combined cap) |
| `P01-CMD-05` | **PASS** | `TestInternalVsUserRecords` (`SystemNoop`/`SystemReadBarrier` rejected by user decoder; forbid user payload/trailing bytes) |
| `P01-CODEC-01` | **PASS** | `TestIndependentGoldenFixtures` (`golden_transfer.hex` [71 B], `golden_empty_put.hex` [51 B], independent SHA-256) |
| `P01-CODEC-02` | **PASS** | `TestSemanticRoundTrip` (semantic field and order equality) |
| `P01-CODEC-03` | **PASS** | `TestCanonicalByteRoundTrip` (exact byte round-trip + trailing byte rejection) |
| `P01-CODEC-04` | **PASS** | `TestTruncatedAndMaliciousLengths` (all proper prefixes `0..70`, `0xFFFF` counts/key lens, `0xFFFFFFFF` val len) |
| `P01-CODEC-05` | **PASS** | `TestUnknownVersionsAndTags` (magic, version `2`, kind `0x99`, assertion/mutation tag `0x77`) |
| `P01-CODEC-06` | **PASS** | `TestFingerprintDomain` (key, amount, sequence, client ID, mutation order sensitivity & stability) |
| `P01-CODEC-07` | **PASS** | `TestMutableSliceOwnership` (caller slice & decode input buffer mutations do not alias stored command/fingerprint) |
| `P01-CODEC-08` | **PASS** | `go_fuzz_smoke` (`FuzzDecodeCommand`, `-fuzztime=10s`, `907,704` execs, `0` failures) |
| `P01-ERR-01` | **PASS** | `TestErrorClassificationAndWrapping`, `TestErrorEnvelopeFrom` (`errors.Is`/`errors.As`, sanitized `ErrorEnvelope`) |
| `P01-CLI-01` | **PASS** | `TestCLISubprocessSupported` (real built binaries: `version`, `capabilities`, `config check`, `model inspect`) |
| `P01-CLI-02` | **PASS** | `TestCLISubprocessUnsupported` (exit `1` + `ERR_NOT_IMPLEMENTED` for `serve`, `put`, `transfer`, `up`, `demo`, etc.; exit `2` for malformed input) |
| `P01-FIX-01` | **PASS** | `TestDeterministicGeneratorIsolation` (parallel isolated seeded generators + tiny `MaxKeyBytes=1` test) |
| `P01-SPEC-01` | **PASS** | `TestTransferSpecOracle` (model-only evidence: `1000/300 -> 875/425`, duplicate `OutcomeVersion=2` at v3, rejection at v5, mixed-snapshot demo, 3-voter quorum intersection) |
| `P01-SPEC-02` | **PASS** | `TestRequirementsRegistryConsistency` + agent self-review of `docs/spec/*`, `docs/adr/*` (no external human sign-off claimed) |
| `P01-GATE-01` | **BLOCKED** | `scripts/verify_phase_01.go` ran all 17 checks and generated `manifest.json`; aggregate `NO-GO` due to `go_test_race` blocker |

### Master Requirements (Deferred to Phases 02–15)

`STOR-01`, `MVCC-01`, `TXN-01`, `NET-01`, `RAFT-01`, `RAFT-02`, `RAFT-03`, `RSM-01`, `SESSION-01`, `READ-01`, `SNAP-01`, `SNAP-02`, `COMPACT-01`, `SDK-01`, `OPS-01`, `TEST-01`, `TEST-02` are all **DEFERRED** to their owning phases (`docs/requirements.md`).

---

## 7. Actual Verification Commands and Results

Executed via `go run ./scripts/verify_phase_01.go` (`run-20261215T205436Z-11556`, total `27472ms`, exit `1`):

| Check | Command | Exit | Duration | Status | Output Log |
|---|---|---|---|---|---|
| `go_version` | `go version` | 0 | 44ms | PASS | `go_version.log` |
| `go_env` | `go env GOOS GOARCH CGO_ENABLED GOTOOLCHAIN` | 0 | 47ms | PASS | `go_env.log` |
| `go_list_packages` | `go list ./...` | 0 | 135ms | PASS | `go_list_packages.log` |
| `go_list_modules` | `go list -m all` | 0 | 55ms | PASS | `go_list_modules.log` |
| `gofmt_check` | `gofmt -l .` | 0 | 25ms | PASS | `gofmt_check.log` |
| `go_vet` | `go vet ./...` | 0 | 498ms | PASS | `go_vet.log` |
| `build_verityd` | `go build -o .../verityd.exe ./cmd/verityd` | 0 | 743ms | PASS | `build_verityd.log` |
| `build_verityctl` | `go build -o .../verityctl.exe ./cmd/verityctl` | 0 | 743ms | PASS | `build_verityctl.log` |
| `build_veritycluster` | `go build -o .../veritycluster.exe ./cmd/veritycluster` | 0 | 727ms | PASS | `build_veritycluster.log` |
| `smoke_verityd_config_check` | `verityd.exe config check --file configs\cluster.local.example.json --json` | 0 | 179ms | PASS | `smoke_verityd_config_check.log` |
| `smoke_verityctl_model_inspect` | `verityctl.exe model inspect --hex-file internal\model\testdata\golden_transfer.hex --json` | 0 | 225ms | PASS | `smoke_verityctl_model_inspect.log` |
| `go_test_all` | `go test -v -count=1 ./...` | 0 | 8017ms | PASS | `go_test_all.log` |
| `go_test_repeat` | `go test -count=3 ./internal/model ./internal/config ./internal/testkit` | 0 | 1436ms | PASS | `go_test_repeat.log` |
| `go_test_race` | `go test -race -count=1 ./...` | 2 | 69ms | **BLOCKED** | `go_test_race.log` |
| `go_test_cover` | `go test -coverprofile=.../coverage.out ./internal/... ./pkg/...` | 0 | 2141ms | PASS | `go_test_cover.log` |
| `go_tool_cover_func` | `go tool cover -func=.../coverage.out` | 0 | 253ms | PASS | `go_tool_cover_func.log` (`87.8%` total statements) |
| `go_fuzz_smoke` | `go test ./internal/model -run=^$ -fuzz=^FuzzDecodeCommand$ -fuzztime=10s` | 0 | 12062ms | PASS | `go_fuzz_smoke.log` (`907,704` execs) |

Additionally verified GNU Make wrapper on Windows:
- `make fmt-check vet test` -> exited `0` (`12s`).

---

## 8. Known Defects, Limitations, and Blocked Checks

1. **Blocked Check (`go test -race`):** Host lacks `cgo` (`CGO_ENABLED=0`) and `gcc`/WSL/Docker. Race detection must be executed on a supported cgo/gcc host or Linux CI (`make verify-phase-01`) to promote Phase 01 from `NO-GO` to `GO`.
2. **Host `C:` Temp Space Constraint:** During initial fuzzing, `%TEMP%` on `C:` had only ~82 MiB free, causing Go's ~100 MiB fuzz coverage mmap allocation to fail. `scripts/verify_phase_01.go` now isolates temporary build/fuzz directories inside the workspace run folder on `D:` (`artifacts/phase-01/<run-id>/`) and removes them after execution.
3. **Static Config Limitations:** Static config validation checks lexical paths and normalized endpoints only; runtime symlink/case aliases, directory locks, DNS aliases, and port availability belong to Phases 02 and 05.
4. **Windows vs. Linux Durability:** Authoritative crash/durability testing for Phase 02+ targets a documented Linux local filesystem; Windows development does not prove identical `fsync`/directory-sync guarantees.

---

## 9. Future Capabilities Explicitly Not Implemented

- Durable WAL / local journal (`Phase 02`), MVCC versioned storage & snapshot reads (`Phase 03`), deterministic transaction evaluation (`Phase 04`), peer/client RPC transport & simulator (`Phase 05`), 3-voter Raft consensus (`Phase 06`), replicated state machine (`Phase 07`), durable client session deduplication (`Phase 08`), linearizable read barriers (`Phase 09`), recovery snapshots & log compaction (`Phases 10–11`), SDK/launcher/Docker (`Phase 12`), observability & fault injection (`Phase 13`), benchmarks & 20-run post-ack leader-kill acceptance campaign (`Phases 14–15`).

---

## 10. Compatibility Implications of Codec and Config Choices

- **`VDBC` v1 (`internal/model`):** Any change to field order, tag semantics, active/prohibited fields, or fingerprint preimage requires incrementing `ProtocolVersion` (`>= 2`) while preserving `v1` decoding for replay compatibility.
- **Cluster Configuration (`internal/config`):** `schema_version: 1` rejects unknown keys, duplicate keys, explicit `null`, and `max_value_bytes < 8` or `max_command_bytes < 64`. Future config fields require bumping `schema_version` or extending `v1` deliberately with updated tests and fixtures.

---

## 11. Handover Instructions for Phase 02

Phase 02 (**Single-node persistent storage and journal**) should build on the verified Phase 01 packages:
- **Reuse directly:** `internal/model` opaque keys/values, `Limits`, `CodedError` (`ErrIO`, `ErrCorruption`, `ErrLimitExceeded`, `ErrInvalidCommand`), `ClientID`/`Sequence`/`Version` types, and `internal/testkit.Generator` for deterministic byte fixtures.
- **Owned by Phase 02 (`internal/storage`):**
  1. Define a distinct **local primitive journal format** (separate magic/header/framing from `VDBC` command envelopes; never confuse a local journal record with a replicated Raft log entry or completed distributed transaction).
  2. Implement CRC32C record framing, bounded header/payload reads, explicit `write()` + flush + `fsync()` ordering, torn-tail detection/truncation on uncommitted final records vs. fail-closed `ErrCorruption` on committed prefixes, and exclusive data-directory lock + atomic file replacement (`temp -> sync -> rename -> dir sync`).
  3. Implement basic single-node persistent put/get/delete storage and crash-reopen recovery oracle tests (distinguishing empty `[]byte{}` values from missing/deleted keys) without yet advertising MVCC history queries or Raft deduplication.
  4. **Prerequisite before Phase 02 completion:** Execute `go test -race -count=1 ./...` on a cgo/gcc-capable Linux/Windows environment to clear the `P01-BUILD-04` race gate.
