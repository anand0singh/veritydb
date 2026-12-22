# VerityDB Error Taxonomy and Semantic Boundaries

**Document ID:** FTTDB-SPEC-ERRORS-01  
**Revision:** 2.0 (Phase 04 Local Atomic Transactions)  
**Parent Contract:** FTTDB-MASTER-01, rev 1.0  

---

## 1. Error Categories vs. Business Results

VerityDB strictly separates three outcome classes:

1. **Admission / Transport / Structural Rejections (`CodedError`):** Rejected *before* consensus ordering or state-machine evaluation (e.g., malformed bytes, unsupported version, size limit exceeded, invalid config). Never consumes a client `Sequence` and is never cached in the session table.
2. **Terminal Business Results (`ResultCode`):** Deterministic outcomes produced when an accepted command is evaluated against `stateAt(v-1)` in the ordered state machine (`OK`, `ASSERTION_FAILED`, `KEY_ABSENT`, `INVALID_INTEGER`, `INTEGER_OVERFLOW`, etc.). Consumes `(ClientID, Sequence)` and is durably cached at `OutcomeVersion = v`.
3. **Unknown Outcomes (`ERR_UNKNOWN_OUTCOME`, `ERR_CANCELED`, post-send `ERR_NO_QUORUM` / timeout):** The client attempted transmission and lost confirmation (dropped response, leader crash, timeout, or post-send cancellation). The command *may* have committed or may still commit; the SDK must **never** rotate `ClientID` or discard `Sequence` on retry.

---

## 2. Typed Error Code Registry

Codes active in Phase 01 vs. registered for future phases:

| Code | Category | Phase Active | Source Layer | May Have Committed? | Cached Terminal Result Expected? | Caller / SDK Action |
|---|---|---|---|---|---|---|
| `ERR_INVALID_COMMAND` | `CategoryValidation` | **Phase 01** | Codec / Validator | No (if caught pre-admission) | No | Fix payload; do not consume sequence. |
| `ERR_UNSUPPORTED_VERSION` | `CategoryCompatibility` | **Phase 01** | Codec / Config | No | No | Upgrade/downgrade protocol version; do not retry unchanged. |
| `ERR_LIMIT_EXCEEDED` | `CategoryValidation` | **Phase 01** | Codec / Config / HTTP | No | No | Reduce payload size; do not retry unchanged. |
| `ERR_INVALID_CONFIG` | `CategoryConfig` | **Phase 01** | Config Loader | No | No | Fix config file; node must refuse startup. |
| `ERR_NOT_IMPLEMENTED` | `CategoryUnsupported` | **Phase 01** | CLI / Stub Boundary | No | No | Operation unavailable in current milestone. |
| `ERR_IO` | `CategoryStorage` | **Phase 01** (file read) | OS / Config Loader | No (config) / Uncertain (WAL) | No | Inspect local filesystem/permissions. |
| `ERR_SEQUENCE_GAP` | `CategorySession` | Phase 08 | State Machine | No | No | Send missing prior `Sequence` first; do not skip. |
| `ERR_REQUEST_ID_CONFLICT` | `CategorySession` | Phase 08 | State Machine | Prior identity already committed | Original cached result exists under original bytes | Stop; inspect original request; never overwrite identity. |
| `ERR_NOT_LEADER` | `CategoryLeadership` | Phase 06/07 | Peer / Server | **Uncertain** if prior attempt was transmitted | Maybe (if earlier attempt landed) | Follow validated leader hint or retry same `(ClientID, Sequence)`. |
| `ERR_NO_QUORUM` | `CategoryAvailability` | Phase 06/07 | Consensus / Server | **Uncertain** if transmitted | Maybe | Retry same `(ClientID, Sequence)` with backoff until deadline. |
| `ERR_VERSION_UNAVAILABLE` | `CategoryConsistency` | **Phase 03** / 09 | Storage / Server | N/A (read) | N/A | Inspect `VERSION_COMPACTED` vs `VERSION_NOT_APPLIED`. |
| `ERR_VERSION_COMPACTED` | `CategoryConsistency` | **Phase 03** / 11 | Storage | N/A (read) | N/A | Do not fall back to latest; report retention floor (`0` in Phase 03). |
| `ERR_VERSION_NOT_APPLIED` | `CategoryConsistency` | **Phase 03** / 09 | Storage / Server | N/A (read) | N/A | Target requested version `> applied`; retry acquisition after advance or use lower version. |
| `ERR_OVERLOAD` | `CategoryBackpressure` | Phase 13 | Server | **No** if rejected at admission queue; **Uncertain** after send | Maybe if uncertain | Back off and retry same identity. |
| `ERR_CANCELED` | `CategoryCanceled` | **Phase 04+** | Local `Execute` ctx / Client | **No** (if rejected pre-append) / **Yes, possibly** after transport send | Maybe | Do not treat post-send cancel as rollback; in Phase 04 local `Execute`, cancellation aborts only before durable append. |
| `ERR_UNKNOWN_OUTCOME` | `CategoryAmbiguous` | Phase 07/08 | SDK / Client | **Yes, possibly** | Maybe | Persist pending identity; retry/resume with same `(ClientID, Sequence)`. |
| `ERR_STORAGE_FAILURE` | `CategoryStorage` | **Phase 02** | Journal / RaftStore | Uncertain | Node must fail closed | Halt writes/reads (`ERR_POISONED`); close & reopen verified durable state. |
| `ERR_CORRUPTION` | `CategoryCorruption` | **Phase 02** | Journal / Snapshot | Uncertain | Node must fail closed | Fail closed; run read-only `verify`; preserve bytes for investigation. |
| `ERR_INVARIANT_VIOLATION` | `CategoryInternal` | **Phase 02+** | Storage / State Machine / Raft | Uncertain | Halt affected node | Fail closed; capture trace; bug/corruption report. |
| `ERR_ALREADY_EXISTS` | `CategoryStorage` | **Phase 02** | Storage Lifecycle | N/A (`CreateLocal`) | N/A | Do not overwrite existing directory; open explicitly if intended. |
| `ERR_NOT_FOUND` | `CategoryStorage` | **Phase 02** | Storage Lifecycle | N/A (`OpenLocal`/`VerifyLocal`) | N/A | Verify path or initialize explicitly with `local init`. |
| `ERR_LOCKED` | `CategoryStorage` | **Phase 02** | OS Directory Lock | N/A | N/A | Stop/wait for active process holding `LOCK`; never delete `LOCK`. |
| `ERR_POISONED` | `CategoryStorage` | **Phase 02** | LocalStore | Prior write uncertain | Reopen required | Close poisoned instance and reopen (`OpenLocal`) to validate disk state. |
| `ERR_UPGRADE_REQUIRED` | `CategoryCompatibility` | **Phase 04** | LocalStore (`Execute`) | No (rejected pre-admission) | No | Run `verityctl local upgrade --dir PATH` (or `UpgradeLocal`) before submitting transactions to a `VDBLOC01` store. |
| `ERR_REPAIR_REQUIRED` | `CategoryStorage` | **Phase 04** | `UpgradeLocal` | Old `local.wal` untouched | N/A | Clean incomplete tail first via explicit `OpenLocal` (e.g. `local status`) before re-running `local upgrade`. |

---

## 3. Deterministic Business Result Codes (Evaluated in Phase 04+)

| Result Code | Meaning | User Keys Mutated? | Consumes `(ClientID, Sequence)`? |
|---|---|---|---|
| `OK` | All assertions and mutations succeeded atomically | Yes (unless assertion-only or absent-delete) | Yes |
| `ASSERTION_FAILED` | Assertion at `FailedIndex` evaluated false against `stateAt(v-1)` | No | Yes |
| `KEY_ABSENT` | `MutAddInt64` targeted a missing/tombstoned key | No | Yes |
| `INVALID_INTEGER` | `MutAddInt64` targeted a value whose length `!= 8` | No | Yes |
| `INTEGER_OVERFLOW` | `MutAddInt64` overflowed/underflowed signed `int64` | No | Yes |

*(Note: `REQUEST_ID_CONFLICT` and `SEQUENCE_GAP` are session-layer rejections defined in Section 2; they do not mutate user keys and do not overwrite or consume the conflicted/skipped sequence. In Phase 04 single-node local mode, `TerminalResult` returns `HasFailure bool` and `*FailureDetail` (`Section`, `Index`, `Reason`) so index `0` failures are unambiguous; `(ClientID, Sequence)` is validated and persisted in WAL frames but **not** deduplicated locally.)*

---

## 4. Go Wrapping and Sanitization Rules

- Errors implement `Error() string` and `Unwrap() error`, preserving typed inspection via `errors.As(err, &coded)` and `errors.Is(err, target)`.
- Never wrap coded errors with `fmt.Errorf("...: %v", err)` (which strips type identity); use `%w` or typed wrapping.
- Public error messages must not include raw opaque key/value bytes (which may hold arbitrary binary data or user payloads), full session records, or sensitive absolute host paths where avoidable; expose field names, byte lengths, indexes, and typed codes.

---

## 5. CLI Exit Status Convention

| Exit Code | Meaning |
|---|---|
| `0` | Supported local command completed successfully (e.g., `version`, `capabilities`, `config check`, `model inspect`, `local txn` -> `OK`, `local upgrade` -> `UPGRADED`/`ALREADY_V2`). |
| `1` | Operational failure, I/O error, lock busy (`ERR_LOCKED`), upgrade/repair required (`ERR_UPGRADE_REQUIRED`, `ERR_REPAIR_REQUIRED`), post-commit stdout delivery error, or explicitly unsupported runtime command (`ERR_NOT_IMPLEMENTED`). |
| `2` | Usage error, invalid CLI flags, malformed/duplicate-key JSON, invalid command payload (`ERR_INVALID_COMMAND`, `ERR_LIMIT_EXCEEDED`), or invalid configuration (`ERR_INVALID_CONFIG`). |
| `3` | Deterministic terminal business rejection (`ASSERTION_FAILED`, `KEY_ABSENT`, `INVALID_INTEGER`, `INTEGER_OVERFLOW`) from `local txn` after durable WAL commit and MVCC root publication; structured `TerminalResult` with `outcome_version` is emitted on `stdout`. |


---

## Phase 05 Transport Error Separation & Wire Status Registry

Transport errors (`internal/transport.TransportError`) and `VDBRPC01` response status codes (`internal/transport/wire.StatusCode`) remain strictly disjoint from Raft domain rejections (`VoteGranted=false`, `AppendEntries.Success=false`) and Phase 04 `model.CodedError` business rejections (`ASSERTION_FAILED`, `KEY_ABSENT`, etc.):

- **Wire Response Statuses (`wire.StatusCode`, HTTP 200 correlated nonzero with empty payload):**
  - `0` `StatusOK`, `1` `StatusUnsupportedCapability`, `2` `StatusOverloaded`, `3` `StatusReceiverDeadline`, `4` `StatusInternalFailure`, `5` `StatusShuttingDown`.
- **Client Operational Error Taxonomy (`transport.TransportErrorCode` + `DeliveryUncertain`):**
  - Pre-send / unambiguous non-execution (`DeliveryUncertain = false`): `ErrInvalidArgument`, `ErrUnknownTarget`, `ErrSequenceExhausted`, `ErrDialFailed`, `ErrRemoteUnsupported`, `ErrOverloaded` (local admission or remote `StatusOverloaded`), pre-send `ErrCanceled` / `ErrTimeout` / `ErrClosed`.
  - Conservative uncertain execution (`DeliveryUncertain = true`): post-send `ErrCanceled` / `ErrTimeout` / `ErrClosed`, `ErrConnFailed`, `ErrHTTPRejected`, `ErrMalformedResponse`, `ErrMismatchedResponse`, `ErrRemoteDeadline` (`StatusReceiverDeadline`), `ErrRemoteInternal` (`StatusInternalFailure` / `StatusShuttingDown`).
  - `TransportError.Unwrap()` preserves `errors.Is(err, context.Canceled)` and `errors.Is(err, context.DeadlineExceeded)` without conflating cancellation with non-delivery on the remote peer.
