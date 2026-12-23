# VerityDB Client Sessions, Deduplication and Retry-Safe Execution

**Specification:** `FTTDB-P08-01`, revision 1.0  
**Semantics Epoch:** `8` (`VDBAPP01`)

## 1. Guarantee Scope
VerityDB provides **retry-safe logical execution** for replicated mode:
- At most one accepted deterministic evaluation per `(ClientID, Sequence)` within a cluster.
- Repeatable retrieval of the original immutable canonical 90-byte `VDBRES01` outcome through a new committed Raft entry when a healthy quorum makes progress and the client preserves its identity and canonical payload.
- Local WAL mode (`internal/storage`) remains a separate, non-deduplicated mode.

## 2. Logical Identity and Canonical Fingerprint
- `ClientID`: 16 bytes, non-zero (32 lowercase hex chars). Generated via `crypto/rand` only on explicit `session init`.
- `Sequence`: `uint64 >= 1`, serialized in JSON as canonical decimal string (`protocol.Uint64String`).
- Canonical fingerprint: SHA-256 over canonical `VDBC` v1 command bytes (`model.CommandFingerprint`). Transport metadata (`attempt_id`, peer address, deadline, retry count) is excluded.

## 3. Deterministic State Transition Table
For an authorized committed user entry at carrying index `n = b + 1` after preceding immutable `(H, D, b)`:

| Condition | Action | User Histories | Session Table | Carrying Decision |
|---|---|---|---|---|
| Unknown client, `seq = 1` | `ACCEPT_NEW` | Evaluate once | Insert record 1 | `ACCEPTED_NEW` (`VDBRES01`, `original_version = n`) |
| Known client, `last < MaxUint64`, `seq = last + 1` | `ACCEPT_NEW` | Evaluate once | Append record; `last = seq` | `ACCEPTED_NEW` (`VDBRES01`, `original_version = n`) |
| `1 <= seq <= last`, equal fingerprint | `REPLAY_ACCEPTED` | Unchanged | Unchanged | `ACCEPTED_REPLAY` (cached `VDBRES01`, `original_version < n`) |
| `1 <= seq <= last`, different fingerprint | `REFUSE_CONFLICT` | Unchanged | Unchanged | `IDENTITY_REFUSED` (`ERR_REQUEST_ID_CONFLICT`) |
| Unknown client `seq > 1`, or `seq > last + 1` | `REFUSE_GAP` | Unchanged | Unchanged | `IDENTITY_REFUSED` (`ERR_SEQUENCE_GAP`, `expected_sequence`) |
| Missing/corrupt accepted record `<= last` | `FATAL` | Unchanged | Unchanged | Fail closed (no publication, no response) |

Business rejections (`ASSERTION_FAILED`, `KEY_ABSENT`, `INVALID_INTEGER`, `INTEGER_OVERFLOW`) and zero-effect commands (assertion-only success, absent delete) **are accepted** and advance `last`. `IDENTITY_REFUSED` is ordered and observable when committed, carries **no** accepted `VDBRES01` payload or `original_version`, and never discloses another payload's outcome.

## 4. Canonical Accepted Result (`VDBRES01`, 90 Bytes Big-Endian)

| Offset | Width | Field |
|---:|---:|---|
| 0 | 8 | ASCII magic `VDBRES01` |
| 8 | 2 | Format version `1` |
| 10 | 2 | Business code (`0=OK`, `1=ASSERTION_FAILED`, `2=KEY_ABSENT`, `3=INVALID_INTEGER`, `4=INTEGER_OVERFLOW`) |
| 12 | 16 | `client_id` |
| 28 | 8 | `sequence` |
| 36 | 32 | Canonical `VDBC` SHA-256 fingerprint |
| 68 | 8 | `original_version` (`>= 1`) |
| 76 | 1 | Failure stage (`0=none`, `1=assertion`, `2=mutation`) |
| 77 | 1 | Reserved zero |
| 78 | 2 | Zero-based failure position (`0xffff` when absent) |
| 80 | 2 | Stable failure reason (`0..7`) |
| 82 | 2 | Effective mutation count (`0` for failures) |
| 84 | 6 | Reserved zero |

## 5. CLI Exit Codes (`verityctl session`)
- `0`: success (`ACCEPTED_NEW` / `ACCEPTED_REPLAY` `OK`, `init`, `status`, `result`, `ack-result`)
- `1`: operational / local I/O / `NOT_ADMITTED`
- `2`: invalid usage / structural validation
- `3`: accepted business rejection (durable!)
- `4`: ordered identity refusal (`ERR_REQUEST_ID_CONFLICT` / `ERR_SEQUENCE_GAP`, NOT accepted)
- `5`: `UNKNOWN` / retry budget exhausted / unresolved `PENDING`
