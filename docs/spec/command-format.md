# VerityDB Data Contract and Canonical Command Format

**Document ID:** FTTDB-SPEC-COMMAND-01  
**Revision:** 1.0 (Phase 01 Baseline)  
**Parent Contract:** FTTDB-MASTER-01, rev 1.0  

---

## 1. Domain Primitives and Bounds

### 1.1 Byte Keys and Values
- **Key:** Opaque nonempty byte slice (`1 <= len(key) <= MaxKeyBytes`). Default `MaxKeyBytes = 1024`.
  - Compared lexicographically by unsigned byte value (`bytes.Compare`).
  - No Unicode normalization, case folding, or whitespace trimming.
- **Value:** Opaque byte slice (`0 <= len(value) <= MaxValueBytes`). Default `MaxValueBytes = 65536` (64 KiB).
  - An empty slice (`len == 0`) is a valid present value, distinct from key absence / tombstone.
  - In Go structs where a field is active (such as `MutPut.Value` and `AssertValueEquals.Value`), `nil` and `[]byte{}` normalize to canonical empty `[]byte{}`. Where `Value` is inactive for an operation tag, any non-nil slice (including `[]byte{}`) is rejected as an extra inactive field.

### 1.2 Signed 64-Bit Integer Encoding & Checked Arithmetic
- Canonical encoding: **exactly 8 bytes, big-endian two's-complement signed 64-bit integer** (`int64`).
  - `0` -> `00 00 00 00 00 00 00 00`
  - `1` -> `00 00 00 00 00 00 00 01`
  - `-1` -> `ff ff ff ff ff ff ff ff`
  - `MaxInt64` (`9223372036854775807`) -> `7f ff ff ff ff ff ff ff`
  - `MinInt64` (`-9223372036854775808`) -> `80 00 00 00 00 00 00 00`
- Any byte slice of length `!= 8` (including `0`, `7`, or `9`) is rejected as `INVALID_INTEGER`.
- Checked addition `CheckedAddInt64(a, b int64) (int64, error)`:
  - If `b > 0 && a > math.MaxInt64 - b` -> `INTEGER_OVERFLOW`
  - If `b < 0 && a < math.MinInt64 - b` -> `INTEGER_OVERFLOW`
  - Never negates `MinInt64` or relies on signed wraparound.

### 1.3 Distinct Typed Quantities
| Type | Underlying | Valid Domain | Zero Meaning |
|---|---|---|---|
| `ClientID` | `[16]byte` (128 bits) | Non-zero (`!= [16]byte{}`) | Reserved / rejected at admission; canonical text is **32 lowercase hex digits** without hyphens (`[0-9a-f]{32}`). |
| `Sequence` | `uint64` | `>= 1` (`1..MaxUint64`) | `0` is invalid for user transactions. `Next()` fails with overflow at `MaxUint64` (never wraps). |
| `Version` | `uint64` | `0..MaxUint64` | `0` is empty initial state `stateAt(0)`. Absent outcome version uses an explicit optional wrapper `OptionalVersion` (`Valid bool`, `Value Version`) so missing outcome is never confused with `Version(0)`. |
| `LogIndex` | `uint64` | `1..MaxUint64` for entries; `0` sentinel for empty log | `CheckedNext()` fails at `MaxUint64`. |
| `Term` | `uint64` | `0..MaxUint64` | `0` is uninitialized election state. |

### 1.4 Reference Semantic vs. Operational Limits
- **Cluster-semantic limits** (must match identically on all 3 nodes):
  - `MaxKeyBytes`: default `1024` (hard safety ceiling `65536`)
  - `MaxValueBytes`: default `65536` (hard safety ceiling `1048576`)
  - `MaxAssertions`: default `128` (hard safety ceiling `4096`)
  - `MaxMutations`: default `128` (hard safety ceiling `4096`)
  - `MaxCommandBytes`: default `1048576` (1 MiB; hard safety ceiling `16777216`)
  - `MaxReadBatchKeys`: default `256` (hard safety ceiling `4096`)
  - `MaxScanKeys`: default `1000` (hard safety ceiling `10000`, if scans are implemented later)
- **Operational limits** (HTTP/RPC/local):
  - `MaxHTTPBodyBytes`: default `2097152` (2 MiB, accommodating base64 4/3 expansion + JSON envelope overhead)
  - `MaxSnapshotChunkBytes`: default `4194304` (4 MiB)
  - `MaxInflightProposals`: default `256`

---

## 2. Transaction Structural Rules

1. A `UserTxn` must contain **at least 1 assertion or at least 1 mutation** (`len(Assertions) + len(Mutations) >= 1`). Entirely empty user transactions are rejected (`ERR_INVALID_COMMAND`). Assertion-only transactions (`len(Assertions) >= 1 && len(Mutations) == 0`) are **valid**.
2. **Repeated mutation keys are prohibited:** All `Mutations[i].Key` within one command must be pairwise distinct by exact byte equality (`bytes.Equal`).
3. **Multiple assertions on the same key are permitted** and evaluated in stated slice order.
4. **System command kinds** (`SystemNoop`, `SystemReadBarrier`) cannot carry a `ClientID`, `Sequence`, assertions, or mutations, and are rejected by user-command admission encoders/validators.

---

## 3. Canonical Binary Format (`VDBC` v1)

All multi-byte integers are **big-endian**. No padding or trailing bytes are allowed.

### 3.1 Envelope Header (7 bytes)
| Offset | Width | Field | Allowed Values |
|---|---|---|---|
| `0` | 4 bytes | `Magic` | ASCII `"VDBC"` (`0x56, 0x44, 0x42, 0x43`) |
| `4` | 2 bytes (`uint16`) | `ProtocolVersion` | `1` (`0x0001`). Any other value -> `ERR_UNSUPPORTED_VERSION`. |
| `6` | 1 byte (`uint8`) | `CommandKind` | `1` (`UserTxn`), `2` (`SystemNoop`), `3` (`SystemReadBarrier`). Any other -> `ERR_INVALID_COMMAND`. |

If `CommandKind == 2` (`SystemNoop`) or `CommandKind == 3` (`SystemReadBarrier`), the encoding ends immediately at byte 7. Any extra bytes fail decoding.

### 3.2 `UserTxn` Body (`CommandKind == 1`, starts at offset 7)
| Field | Width | Constraints |
|---|---|---|
| `ClientID` | 16 bytes | Must not be all-zero (`[16]byte{}`). |
| `Sequence` | 8 bytes (`uint64`) | Must be `>= 1`. |
| `AssertionCount` | 2 bytes (`uint16`) | `0 <= AssertionCount <= limits.MaxAssertions`. |
| `Assertions` | variable | `AssertionCount` serialized `Assertion` records in order. |
| `MutationCount` | 2 bytes (`uint16`) | `0 <= MutationCount <= limits.MaxMutations`, and `AssertionCount + MutationCount >= 1`. |
| `Mutations` | variable | `MutationCount` serialized `Mutation` records in order. |

### 3.3 Assertion Record Encoding
| Field | Width | Notes |
|---|---|---|
| `Tag` | 1 byte (`uint8`) | `1`..`6` (see table below). |
| `KeyLen` | 2 bytes (`uint16`) | `1 <= KeyLen <= limits.MaxKeyBytes`. |
| `Key` | `KeyLen` bytes | Raw opaque bytes. |
| `Payload` | tag-dependent | Exact fields defined below; nothing else allowed. |

| Tag | Name | Active Fields in Go Struct | Prohibited Fields in Go Struct | Wire Payload After `Key` |
|---|---|---|---|---|
| `0x01` | `AssertExists` | `Key` | `Value`, `ExpectedVersion`, `IntValue` | *(none)* |
| `0x02` | `AssertAbsent` | `Key` | `Value`, `ExpectedVersion`, `IntValue` | *(none)* |
| `0x03` | `AssertValueEquals` | `Key`, `Value` (`<= MaxValueBytes`) | `ExpectedVersion`, `IntValue` | `ValLen (uint32)` + `Value (ValLen bytes)` |
| `0x04` | `AssertVersionEquals` | `Key`, `ExpectedVersion` | `Value`, `IntValue` | `Version (uint64, 8 bytes)` |
| `0x05` | `AssertIntAtLeast` | `Key`, `IntValue` | `Value`, `ExpectedVersion` | `IntValue (int64, 8 bytes)` |
| `0x06` | `AssertIntEquals` | `Key`, `IntValue` | `Value`, `ExpectedVersion` | `IntValue (int64, 8 bytes)` |

### 3.4 Mutation Record Encoding
| Field | Width | Notes |
|---|---|---|
| `Tag` | 1 byte (`uint8`) | `1`..`3` (see table below). |
| `KeyLen` | 2 bytes (`uint16`) | `1 <= KeyLen <= limits.MaxKeyBytes`. |
| `Key` | `KeyLen` bytes | Raw opaque bytes; pairwise distinct across mutations. |
| `Payload` | tag-dependent | Exact fields defined below; nothing else allowed. |

| Tag | Name | Active Fields in Go Struct | Prohibited Fields in Go Struct | Wire Payload After `Key` |
|---|---|---|---|---|
| `0x01` | `MutPut` | `Key`, `Value` (`<= MaxValueBytes`) | `Delta` | `ValLen (uint32)` + `Value (ValLen bytes)` |
| `0x02` | `MutDelete` | `Key` | `Value`, `Delta` | *(none)* |
| `0x03` | `MutAddInt64` | `Key`, `Delta` | `Value` | `Delta (int64, 8 bytes)` |

---

## 4. Command Fingerprint

For any valid `UserTxn`, its **Canonical Fingerprint** is `SHA-256(EncodeEnvelope(cmd))`:
- Covers magic, protocol version `1`, `CommandKind = 1`, 16-byte `ClientID`, 8-byte `Sequence`, ordered assertions, and ordered mutations.
- Excludes all transient transport metadata (target node address, request deadline, retry count, trace ID).
- Encoded identically on every platform, yielding 32 bytes (64 lowercase hex characters in textual diagnostics).

---

## 5. Golden Walkthrough: Canonical Account Transfer (`125` from `A` to `B`)

Suppose:
- `ClientID = 00112233445566778899aabbccddeeff` (16 bytes)
- `Sequence = 1` (`0000000000000001`)
- `Assertions[0] = AssertIntAtLeast(Key="A", IntValue=125)`
- `Mutations[0] = MutAddInt64(Key="A", Delta=-125)`
- `Mutations[1] = MutAddInt64(Key="B", Delta=125)`

Exact byte breakdown (71 bytes total):
- `56 44 42 43` — Magic `"VDBC"` (4B)
- `00 01` — ProtocolVersion `1` (2B)
- `01` — CommandKind `UserTxn` (1B)
- `00 11 22 33 44 55 66 77 88 99 aa bb cc dd ee ff` — ClientID (16B)
- `00 00 00 00 00 00 00 01` — Sequence `1` (8B)
- `00 01` — AssertionCount `1` (2B)
- `05` — Assertion[0].Tag `AssertIntAtLeast` (1B)
- `00 01` — Assertion[0].KeyLen `1` (2B)
- `41` — Assertion[0].Key `"A"` (1B)
- `00 00 00 00 00 00 00 7d` — Assertion[0].IntValue `125` (8B)
- `00 02` — MutationCount `2` (2B)
- `03` — Mutation[0].Tag `MutAddInt64` (1B)
- `00 01` — Mutation[0].KeyLen `1` (2B)
- `41` — Mutation[0].Key `"A"` (1B)
- `ff ff ff ff ff ff ff 83` — Mutation[0].Delta `-125` (8B)
- `03` — Mutation[1].Tag `MutAddInt64` (1B)
- `00 01` — Mutation[1].KeyLen `1` (2B)
- `42` — Mutation[1].Key `"B"` (1B)
- `00 00 00 00 00 00 00 7d` — Mutation[1].Delta `125` (8B)

This exact fixture and its independently computed SHA-256 digest live in `internal/model/testdata/golden_transfer.hex` and `golden_manifest.json`.
