# VerityDB Phase 08 Implementation Plan

**Specification:** `FTTDB-P08-01`, revision 1.0  
**Parent Baseline:** Phase 07 verified `GO` (`41d7539` on `main`, WSL2 Linux `ext4` + `CGO_ENABLED=1` run `20261223T141033Z-544`, `27/27` checks `PASS`, `87/87` requirements `PASS`, `0` races).  
**Reference Toolchain & OS:** Go `1.27.1`, zero external dependencies (stdlib only). Windows `amd64` (`CGO_ENABLED=0`) for development/quick checks; WSL2 Ubuntu `linux/amd64` on `ext4` with `gcc 15.2.0` and `CGO_ENABLED=1` as the authoritative `-race` and POSIX durability verification environment.

## 1. Predecessor Inspection Summary & Deviations

Verified directly against source on `41d7539`:

- **Canonical Command & Fingerprint:** `internal/model/codec.go` defines `VDBC` v1 (`ProtocolVersion1 = 1`) and `CommandFingerprint(cmd, limits)` = plain `sha256.Sum256(EncodeUserCommand(cmd, limits))` with no extra domain separator. Reused verbatim.
- **Client ID & Sequence:** `internal/model/types.go` defines `ClientID [16]byte` (nonzero, 32 lowercase hex) and `Sequence uint64` (`>= 1`, `CheckedNext()` fails at `MaxUint64`). Reused verbatim.
- **Business Result Codes & Failure Details:** `internal/model/errors.go` defines `OK`, `ASSERTION_FAILED`, `KEY_ABSENT`, `INVALID_INTEGER`, `INTEGER_OVERFLOW`. `internal/transaction/transaction.go` defines `FailureSection` (`ASSERTION`, `MUTATION`) and 7 `FailureReason` values (`KEY_MISSING`, `KEY_PRESENT`, `VALUE_MISMATCH`, `VERSION_MISMATCH`, `INVALID_INTEGER_WIDTH`, `INT_COMPARISON_FALSE`, `INTEGER_OVERFLOW`). All fit losslessly in the exact **90-byte big-endian `VDBRES01`** layout without extension.
- **Identity & Cluster Digests:** `internal/raftstore/format.go` defines node-bound `IdentityDigest` (SHA-256 of `VDBRID01` covering `cluster_id`, `local_node_id`, and `voter_set_digest`) and cluster-only `ComputeVoterSetDigestFromConfig` (`VDBVOTERS-V1\x00` + `cluster_id` + sorted voter IDs). `internal/config/digest.go` exposes the identical pure cluster-only digest without making `internal/clientsession` depend on `raftstore`.
- **FS Durability Primitives:** `internal/fsutil` provides cross-platform symlink checks, exclusive non-replaced `AcquireLock`, `WriteAll`, `RenameNoReplace`, `RenameReplace`, and `SyncDir`. Reused for both `VDBAPP01` and client `VDBCLI08`.
- **Intentional Phase 07 Regression Replacement:** `tests/rsm_process_test.go` previously contained `P07_INT_05_separate_disposable_duplicate_limitation` asserting double-execution of repeated `(ClientID, Sequence)`. Under Phase 08 (`FTTDB-P08-01` §1.2, `P08-RTY-09`), normal Phase 08 clusters MUST deduplicate repeated identities, so that test is replaced with positive replay deduplication assertions while explicitly documenting the change. Legacy local WAL mode (`internal/storage`) remains unchanged and non-deduplicated.

## 2. New & Modified Component Contracts

| Component | Package / Files | Contract |
|---|---|---|
| Pure Session Domain & `VDBRES01` | `internal/session/{result.go,session.go,export.go}` | Zero-I/O 90-byte `VDBRES01` codec, immutable CoW `Table`, pure `Classify`/`ApplyNew`, boundary-qualified streaming `VDBSTA08` export + bounded validator decoder. |
| App Semantics Epoch Marker | `internal/raftstore/app_semantics.go` | 64-byte big-endian `VDBAPP01` (`app-semantics.bin`, version `1`, epoch `8`, node-bound `IdentityDigest`, 16 zero bytes, CRC32C). Written explicitly by `verityd consensus init` (default epoch `8`; `--semantics-epoch 0` preserves legacy Phase 06/07 dir creation for refusal tests). Strictly required by `verityd serve` (`EnableStateMachine: true`) before binding listeners. |
| Cluster-Only Digest | `internal/config/digest.go` | Pure `ClusterIdentityDigest(ClusterConfig)` matching `VDBVOTERS-V1\x00` domain tag so clients never depend on `raftstore`. |
| Combined Immutable Root | `internal/statemachine/machine.go` | Single `PublishedState` containing `*mvcc.Root` + `*session.Table` + `Boundary` + `AppliedTerm` swapped in ONE `atomic.Pointer[PublishedState]` store. Deep-copied slices, pause hooks before classify / after user delta / after session prep / before publish / after publish before return. |
| Opaque Raft Completion | `internal/raft/{types.go,engine.go}` | `AppliedTxnOutcome` carries `SessionDecision` (`ACCEPTED_NEW` \| `ACCEPTED_REPLAY` \| `IDENTITY_REFUSED`), `CanonicalResult` (`90` bytes), `RefusalCode`, `ExpectedSequence`, `CarryingIndex`. Engine verifies structural coherence without learning balances or session policy. |
| Strict Response DTOs & HTTP API | `pkg/protocol/{protocol.go,rsm_dto.go}`, `internal/server/rsm_api.go`, `internal/rsmclient/client.go` | `PhaseIdentifier = "phase-08"`, `SemanticsEpoch = 8`, `Decision`, `Refusal`, `CanonicalResultB64` (all optional fields `,omitempty` for `DecodeStrictJSONObject`). Zero early cache hit. |
| Durable Client Session Store & Retry | `internal/clientsession/{file.go,store.go,retry.go}` | `VDBCLI08` (128-byte header + command + result + CRC32C, max `1,052,804` bytes), stable `session.lock`, states `IDLE`/`PENDING`/`RESULT_READY`/`EXHAUSTED`, atomic temp/sync/close/rename/dirsync, explicit `ack-result`, bounded retry controller with injectable clock/RNG. |
| Narrow CLI | `cmd/verityctl/{main.go,session.go,txn.go,client.go}` | `session init\|status\|begin\|resume\|result\|ack-result` + updated stateless `client txn`/`client transfer` with distinct documented exit codes `0..5`. |
| Oracle, Simulator & Fixtures | `internal/testkit/rsmoracle/`, `internal/testkit/raftsim/`, `internal/testkit/raftfix/cmd/verityraftfixd/` | Independent `math/big` Phase 08 session oracle, independent `VDBRES01` encoder, copied-trace negative controls (all 8 §8.3 violations), adversarial schedules, `-rsm` pause hooks + response gate. |
| Verification & Docs | `scripts/phase08/`, `Makefile`, `tests/session_process_test.go`, `tests/rsm_process_test.go`, `docs/spec/`, `docs/requirements.{json,md}` | `verify-phase-08`, 30 invariants (`INV-P08-01..30`), 60 cases (`P08-{SEM,STA,ACK,CLI,RTY,INT}-01..10`), real 3-process experiments (`P08-INT-01..04`), benchmarks, and WSL2 Linux `-race` `GO` gate. |

## 3. Explicit Non-Goals (Phase 09+)

- Strong distributed reads (`STRONG` / `LINEARIZABLE` remain HTTP `501 ERR_NOT_IMPLEMENTED`, `strong_read_ready: false`).
- Recovery snapshot installation (`MethodInstallSnapshot` remains `StatusUnsupportedCapability`).
- Log compaction, prefix deletion, session TTL/LRU/eviction/retirement (`RetentionFloor: 0`).
- In-place migration of nonempty legacy Phase 07 directories (fail closed without mutation).
- Server-side session WAL or sidecar holding completed requests.
- Public SDK packaging, container launcher, dynamic membership, Byzantine fault tolerance.

## 4. Increment Sequence

1. Plan & ADRs (`ADR-045..050`).
2. Pure `internal/session` (`VDBRES01`, immutable `Table`, `Classify`, `VDBSTA08`) + unit/golden/fuzz tests (`P08-SEM-01..10`, `P08-STA-01,02,06..08`).
3. `internal/config/digest.go`, `internal/raftstore/app_semantics.go`, `internal/statemachine` combined immutable root + pause seams + export (`P08-STA-03..05,09,10`, `P08-RTY-07,08`).
4. `internal/raft` opaque outcome fields, `pkg/protocol`, `internal/server`, `internal/rsmclient` strict validation (`P08-ACK-01..10`).
5. `internal/clientsession` (`VDBCLI08` + retry controller) + `cmd/verityctl session` (`P08-CLI-01..10`, `P08-RTY-01..06,09,10`).
6. Independent oracle, negative controls, adversarial simulator, real 3-process experiments (`P08-INT-01..09`), and benchmarks.
7. `scripts/phase08`, `Makefile`, specs, `docs/requirements.{json,md}`, direct adversarial audit, Windows test pass, commit, WSL2 Linux `ext4` `-race` authoritative gate, `docs/phases/phase-08-report.md`.
