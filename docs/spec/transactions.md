# VerityDB Atomic Transaction Processing and Evaluation Specification

**Document ID:** FTTDB-SPEC-TRANSACTIONS-01  
**Revision:** 1.0 (Phase 04 Single-Node Atomic Transactions)  
**Parent Contracts:** `FTTDB-MASTER-01` (rev 1.0), `FTTDB-SPEC-COMMAND-01`, `FTTDB-SPEC-MVCC-01`, `FTTDB-SPEC-LOCAL-STORAGE-01`, `FTTDB-SPEC-LOCAL-JOURNAL-01`

---

## 1. Scope, Ordering Model, and Explicit Limitations

Phase 04 implements bounded atomic multi-key transactions over the Phase 03 single-node MVCC engine inside an upgraded `VDBLOC02` local journal:

- **Serial single-command atomicity:** Each admitted transaction evaluates all assertions against one immutable preceding state `S(v)`, plans all mutations against that same state `S(v)`, persists as **one canonical `VL02` (`KindTxn = 3`) journal frame**, synchronizes `local.wal`, and publishes one complete immutable MVCC `Root` at `n = v + 1`.
- **Same-boundary mutation visibility:** Every effective mutation in a successful transaction shares exact mutation version `n`. No concurrent reader or crash recovery state may ever observe a proper subset of a transaction's writes.
- **Boundary advancement for terminal rejections and no-ops:** Admitted transactions whose assertions or state-dependent mutations fail, assertion-only successes, and absent-key deletes all consume `n = v + 1`, persist durably in `local.wal`, and advance `AppliedIndex` to `n` without mutating user key histories.
- **Canonical `(ClientID, Sequence)` without deduplication (CRITICAL):** Phase 04 structurally validates (`ClientID != 0`, `Sequence >= 1`) and durably persists exact `VDBC` v1 `UserTxn` bytes, including `(ClientID, Sequence)`. **However, Phase 04 does NOT deduplicate repeated submissions.** Resubmitting identical `(ClientID, Sequence)` bytes to `LocalStore.Execute` / `verityctl local txn` is admitted as a new local command at `n + 1` and may execute again if assertions pass. Durable exactly-once session deduplication requires replicated consensus + session tables (Phase 08).
- **Not provided in Phase 04:** General SQL transactions, multi-statement interactive sessions, range scans/predicates, secondary indexes, peer/client networking, Raft consensus, quorum read barriers, rollback of acknowledged writes, automatic retry on ambiguous disk failure (`ERR_STORAGE_FAILURE`), durable recovery snapshots, history garbage collection/compaction, or journal format downgrade (`v2 -> v1`).

---

## 2. Canonical Command Grammar and Structural Admission

Phase 04 uses the Phase 01 `VDBC` v1 `UserTxn` wire format exclusively (`docs/spec/command-format.md`):

- **Allowed command kind:** `CommandKindUserTxn` (`0x01`) with `ProtocolVersion == 1`. System kinds (`CommandKindSystemNoop = 0x02`, `CommandKindSystemReadBarrier = 0x03`) and empty transactions (`len(Assertions) + len(Mutations) == 0`) are rejected before durable admission.
- **Persistent semantic limits (from `VDBLOC02` header):**
  - Reference defaults: `MaxKeyBytes = 1024`, `MaxValueBytes = 65536`, `MaxAssertions = 128`, `MaxMutations = 128`, `TransactionLimit (MaxCommandBytes) = 1048576` (1 MiB).
  - Hard safety ceilings: `HardMaxKeyBytes = 65536`, `HardMaxValueBytes = 1048576`, `HardMaxAssertions = 4096`, `HardMaxMutations = 4096`, `HardMaxCommandBytes = 16777216`.
- **Strict key equality & non-duplication:**
  - `Mutations[i].Key` across `0..M-1` MUST be pairwise distinct by exact byte equality (`bytes.Equal`). No Unicode normalization, trimming, or canonicalization is applied. Even `DELETE`/`DELETE` on an absent key or `PUT`/`PUT` with identical values is structurally invalid if keys match byte-for-byte.
  - Multiple `Assertions` targeting the same key ARE permitted and evaluated strictly in input order.
- **CLI JSON limits & strict parsing:**
  - `verityctl local txn --file <path>` enforces a bounded file read (`2 * HardMaxCommandBytes + 65536`), rejects duplicate JSON object keys at any nesting depth, rejects unknown fields, rejects `null` literals, rejects trailing JSON data, and requires exact decimal string `Uint64String` for `sequence` and `expected_version`, and exact signed 64-bit string `Int64String` (or unambiguous strict integer representation if JSON integer? — `Int64String` / JSON checked!) for `int_value` and `delta` so all 64 bits remain lossless.
- **Boundary exhaustion:** Attempting execution when `base.Version() == math.MaxUint64` returns `ERR_LIMIT_EXCEEDED` prior to frame encoding or I/O.

---

## 3. Predicate Evaluation Semantics (Against Preceding `S(v)` Only)

After structural validation and index checks pass, all `Assertions[0..A-1]` are evaluated strictly in slice order against `S(v)` (never observing effects of `Mutations`):

| Kind (`Tag`) | Condition Evaluated Against `S(v)` (`LookupLatest`) | Deterministic Failure Detail (`ResultAssertionFailed`) |
|---|---|---|
| `EXISTS` (`0x01`) | `lr.Status == StatusPresent` (includes `[]byte{}` and int64 `0`) | `SectionAssertion`, idx, `KEY_MISSING` |
| `ABSENT` (`0x02`) | `lr.Status != StatusPresent` (`StatusNeverMutated` or `StatusDeleted`) | `SectionAssertion`, idx, `KEY_PRESENT` |
| `VALUE_EQUAL` (`0x03`) | `lr.Status == StatusPresent && bytes.Equal(lr.Value, a.Value)` | `KEY_MISSING` if absent/deleted; `VALUE_MISMATCH` otherwise |
| `MUTATION_VERSION_EQUAL` (`0x04`) | `lr.Status == StatusPresent && lr.MutationVersion == *a.ExpectedVersion` | `KEY_MISSING` if never mutated OR tombstoned; `VERSION_MISMATCH` otherwise |
| `INTEGER_AT_LEAST` (`0x05`) | `lr.Status == StatusPresent`, `len(lr.Value) == 8`, signed BE `int64 >= *a.IntValue` | `KEY_MISSING`, `INVALID_INTEGER_WIDTH` (`!= 8` bytes), or `INT_COMPARISON_FALSE` |
| `INTEGER_EQUAL` (`0x06`) | `lr.Status == StatusPresent`, `len(lr.Value) == 8`, signed BE `int64 == *a.IntValue` | `KEY_MISSING`, `INVALID_INTEGER_WIDTH` (`!= 8` bytes), or `INT_COMPARISON_FALSE` |

- **Priority rule 1 (Structural before Logical):** Structural/limit errors return a nonterminal `*model.CodedError` before admission and consume no index.
- **Priority rule 2 (Assertions before Mutations):** If assertion `i` fails AND a later mutation would target a missing key, invalid integer width, or overflowing addition, the transaction returns `ASSERTION_FAILED` at assertion index `i` (at boundary `n = v + 1`).
- **Priority rule 3 (Smallest index wins):** Among multiple failing assertions, the smallest `i` is selected deterministically.

---

## 4. Mutation Planning, Checked Arithmetic, and Private Delta

Only if all `Assertions` pass does evaluation inspect `Mutations[0..M-1]` in slice order against `S(v)`:

1. **`PUT(k, val)` (`0x01`):** Always stages an effective `mvcc.KindPut` record at version `n` with cloned bytes, even if `val` equals `S(v)[k]`.
2. **`DELETE(k)` (`0x02`):** Stages a `mvcc.KindDelete` tombstone at version `n` **iff** `lr.Status == StatusPresent`; deleting an already missing or tombstoned key stages no record (succeeds cleanly as a boundary-advancing no-op).
3. **`ADD_INT64(k, delta)` (`0x03`):**
   - If `lr.Status != StatusPresent`: reject with `KEY_ABSENT` (`SectionMutation`, idx, `KEY_MISSING`).
   - If `len(lr.Value) != 8`: reject with `INVALID_INTEGER` (`SectionMutation`, idx, `INVALID_INTEGER_WIDTH`).
   - Decode signed big-endian two's-complement `cur = DecodeInt64(lr.Value)` and call `model.CheckedAddInt64(cur, delta)` (`b > 0 && a > MaxInt64-b`, `b < 0 && a < MinInt64-b`; never negating `MinInt64` or relying on wraparound).
   - On overflow/underflow: reject with `INTEGER_OVERFLOW` (`SectionMutation`, idx, `INTEGER_OVERFLOW`).
   - Otherwise encode canonical 8-byte big-endian `sum` (even when `delta == 0`) and stage `mvcc.KindPut` at `n`.
4. **All-or-nothing rollback of private delta:** On the first failing mutation `j`, all earlier staged mutations (`0..j-1`) are discarded completely, `EffectiveChanges = 0`, and the transition constructs an immutable `Root` at `n` sharing `S(v)`'s key map with zero user history modifications.

---

## 5. Outcome Taxonomy and Result Contract (`internal/transaction.TerminalResult`)

VerityDB strictly preserves the separation between operational errors (`error != nil`) and deterministic terminal outcomes (`TerminalResult`, `error == nil`):

| Outcome / Error | `TerminalResult.Code` | `OutcomeVersion` | `HasFailure` | `EffectiveChanges` | `error` | Journal Written? |
|---|---|---|---|---|---|---|
| Transaction committed | `OK` | `v + 1` | `false` (`Failure == nil`) | `# effective records` | `nil` | Yes (`1` frame) |
| Assertion failed | `ASSERTION_FAILED` | `v + 1` | `true` (`SectionAssertion`, `Index`, `Reason`) | `0` | `nil` | Yes (`1` frame) |
| Add target missing | `KEY_ABSENT` | `v + 1` | `true` (`SectionMutation`, `Index`, `KEY_MISSING`) | `0` | `nil` | Yes (`1` frame) |
| Add target wrong width | `INVALID_INTEGER` | `v + 1` | `true` (`SectionMutation`, `Index`, `INVALID_INTEGER_WIDTH`) | `0` | `nil` | Yes (`1` frame) |
| Add signed overflow/underflow | `INTEGER_OVERFLOW` | `v + 1` | `true` (`SectionMutation`, `Index`, `INTEGER_OVERFLOW`) | `0` | `nil` | Yes (`1` frame) |
| Malformed command / limits | *(zero)* | `0` | `false` | `0` | `ERR_INVALID_COMMAND` / `ERR_LIMIT_EXCEEDED` | No |
| Legacy `VDBLOC01` store | *(zero)* | `0` | `false` | `0` | `ERR_UPGRADE_REQUIRED` | No |
| Pre-admission cancel | *(zero)* | `0` | `false` | `0` | `ERR_CANCELED` | No |
| Append / `Sync()` I/O failure | *(zero)* | `0` | `false` | `0` | `ERR_STORAGE_FAILURE` (poisons store) | Uncertain |

---

## 6. Transfer Construction Policy (`model.NewTransferCommand`)

`model.NewTransferCommand(clientID, seq, srcKey, dstKey, amount, limits)` constructs a canonical user command with zero privileged engine logic:
1. Rejects `amount <= 0` (`ERR_INVALID_COMMAND`).
2. Rejects `bytes.Equal(srcKey, dstKey)` (`ERR_INVALID_COMMAND`).
3. Negates `amount` only after proving `amount > 0` (`-amount` cannot hit `MinInt64`).
4. Emits `Assertions: [AssertIntAtLeast(srcKey, amount)]` and `Mutations: [AddInt64(srcKey, -amount), AddInt64(dstKey, amount)]`.
5. Validates all bounds (including `limits.MaxCommandBytes`) and clones all slices via `ValidateUserCommand`.
- Missing source fails `ASSERTION_FAILED` (`SectionAssertion`, `0`, `KEY_MISSING`); insufficient balance fails `ASSERTION_FAILED` (`0`, `INT_COMPARISON_FALSE`); missing destination fails `KEY_ABSENT` (`SectionMutation`, `1`, `KEY_MISSING`); destination overflow fails `INTEGER_OVERFLOW` (`SectionMutation`, `1`, `INTEGER_OVERFLOW`) without debiting source. Generic `MutAddInt64` continues to support negative balances for non-transfer callers.

---

## 7. Reproducible Worked Examples

### 7.1 Mixed History, Conditional Transfer, No-Effect Boundaries, and Structural Rejection
1. **v0**: Empty database (`acct/A` and `acct/B` `NEVER_MUTATED`).
2. **v1 (Primitive `Put`)**: `acct/A = int64(1000)` (`MutationIndex = 1`).
3. **v2 (Primitive `Put`)**: `acct/B = int64(300)` (`MutationIndex = 2`). Capture `ReadView` at `v2`: `(acct/A=1000@1, acct/B=300@2)`.
4. **v3 (Transfer `125` A->B)**: `AssertIntAtLeast(A, 125)`, `AddInt64(A, -125)`, `AddInt64(B, +125)` -> `OK`, `OutcomeVersion = 3`, `EffectiveChanges = 2`, `(acct/A=875@3, acct/B=425@3)`. Pinned `v2` view remains `(1000@1, 300@2)`.
5. **v4 (Rejected transfer `1000` A->B)**: Fails `AssertIntAtLeast(A, 1000)` -> `ASSERTION_FAILED` (`SectionAssertion`, `Index = 0`, `INT_COMPARISON_FALSE`), `OutcomeVersion = 4`, `EffectiveChanges = 0`. Latest snapshot boundary is `v4`, while `acct/A=875@3` and `acct/B=425@3` still carry mutation version `3`.
6. **v5 (Assertion-only command)**: `AssertIntEquals("acct/B", 425)` -> `OK`, `OutcomeVersion = 5`, `EffectiveChanges = 0`.
7. **v6 (Absent delete)**: `Delete("never")` -> `OK`, `OutcomeVersion = 6`, `EffectiveChanges = 0` (no tombstone created).
8. **v7 (`AddInt64("acct/A", 0)`)**: `OK`, `OutcomeVersion = 7`, `EffectiveChanges = 1` (`acct/A=875@7`, `acct/B=425@3`).
9. **Rejected duplicate mutation (`Put("acct/A","1"), Put("acct/A","2")`)**: Returns `ERR_INVALID_COMMAND` pre-admission; no WAL frame written; next valid command gets boundary **v8**.

### 7.2 Debit-Before-Overflow Atomicity Failure & Wrong-Width vs. Malformed Distinction
- Starting from `acct/A = int64(100)`, `acct/B = int64(MaxInt64)` (`9223372036854775807`):
  - Transfer `amount = 1` evaluates `AssertIntAtLeast(A, 1)` (true), plans `A -> 99` (mutation 0 succeeds privately), then plans `B -> MaxInt64 + 1` (mutation 1 overflows).
  - Returns `INTEGER_OVERFLOW`, `OutcomeVersion = v+1`, `HasFailure = true`, `Failure = {Section: "MUTATION", Index: 1, Reason: "INTEGER_OVERFLOW"}`, `EffectiveChanges = 0`. Private plan for `acct/A = 99` is discarded completely; `acct/A` stays `100` at its prior mutation version and `acct/B` stays `MaxInt64`.
- Contrast with malformed input: if mutation `1` had an unknown tag `0x99` while assertion `0` would fail, structural validation rejects with `ERR_INVALID_COMMAND` before durable admission (`OutcomeVersion = 0`, no frame written), whereas a valid `AddInt64` targeting a 3-byte ASCII `"100"` value is structurally valid and consumes boundary `v+1` with `INVALID_INTEGER`.

---

## 8. Journal Compatibility, Upgrade, and Execution Path

- New stores created with `CreateLocal` default to **`VDBLOC02`** (format version `2`). Legacy `VDBLOC01` stores remain openable for reads and primitive `Put`/`Delete`, returning `ERR_UPGRADE_REQUIRED` for `Execute`/`ExecuteBytes` until explicitly upgraded via `UpgradeLocal` (`verityctl local upgrade --dir PATH`).
- See `docs/spec/local-journal.md` (`VDBLOC02`/`VL02` framing, mixed legacy-prefix rules, and incremental `VDBC` tail classifier) and `docs/spec/local-storage.md` (`Execute`, `UpgradeLocal`, `RenameReplace`, write lock ordering, cancellation, and poisoning).
