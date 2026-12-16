# VerityDB Local Write-Ahead Journal Format (`VDBLOC01`/`VL01` & `VDBLOC02`/`VL02`)

**Document ID:** FTTDB-SPEC-LOCAL-JOURNAL-01  
**Revision:** 2.0 (Phase 04 Mixed Primitive & Transaction Format `VDBLOC02` Added; `VDBLOC01` Preserved)  
**Parent Contract:** FTTDB-MASTER-01, rev 1.0  

---

## 1. Purpose and Authority Separation

`local.wal` is the **sole durable authority** for VerityDB single-node local mode (Phase 02). It is a single append-only regular binary file inside an exclusively locked data directory.
- This format is deliberately **distinct** from the distributed `VDBC` v1 transaction envelope (`internal/model`) and from future Raft logs (Phase 06).
- There is no secondary data file, sidecar `last_ack` metadata file, or undo log.
- Checksums use **CRC32C (Castagnoli polynomial `0x1EDC6F41` / reflected `0x82F63B78`)** in big-endian `uint32`. Reference test vector: `CRC32C("123456789") == 0xe3069283`.

---

## 2. File Header (64 Bytes, Fixed)

All multi-byte integers are unsigned **big-endian**. Byte ranges `[start, end)` are zero-based.

| Offsets | Width | Field | Required Value / Rules |
|---|---|---|---|
| `0..8` | 8 | `Magic` | ASCII `"VDBLOC01"` (`56 44 42 4c 4f 43 30 31`) |
| `8..10` | 2 | `FormatVersion` | `1` (`00 01`) |
| `10..12` | 2 | `HeaderLength` | `64` (`00 40`) |
| `12..14` | 2 | `Purpose` | `1` (`00 01` = single-node local primitive journal) |
| `14..16` | 2 | `Encoding` | `1` (`00 01` = big-endian primitive encoding) |
| `16..32` | 16 | `StoreID` | 128-bit nonzero store UUID generated via `crypto/rand` at `CreateLocal` |
| `32..36` | 4 | `MaxKeyBytes` | Validated positive key bound (`1 <= MaxKeyBytes <= 65536`, default `1024`) |
| `36..40` | 4 | `MaxValueBytes` | Validated value bound (`8 <= MaxValueBytes <= 1048576`, default `65536`; consistent with `model.Limits`) |
| `40..44` | 4 | `MaxPayloadBytes` | Must equal `8 + MaxKeyBytes + MaxValueBytes` (checked arithmetic; default `66568`) |
| `44..60` | 16 | `Reserved` | All zero bytes (`00 * 16`) in version 1 |
| `60..64` | 4 | `HeaderCRC32C` | `CRC32C(bytes[0:60])` |

### Header Validation (Fail-Closed)
- A valid empty journal has size **exactly 64 bytes**; record 1 starts at byte offset `64`.
- Empty files (`0` bytes), truncated headers (`1..63` bytes), bad magic, unsupported version/purpose/encoding, non-zero reserved bytes, all-zero `StoreID`, out-of-range limits, inconsistent `MaxPayloadBytes`, or checksum mismatches fail closed (`ERR_CORRUPTION` or `ERR_UNSUPPORTED_VERSION`). Never treated as an empty store or auto-repaired.

---

## 3. Record Frame Layout (`VL01`)

Each frame has a **24-byte header**, **L-byte payload**, and **4-byte CRC32C trailer** (no alignment padding; max default frame = `24 + 66568 + 4 = 66596` bytes).

| Offsets | Width | Field | Required Value / Rules |
|---|---|---|---|
| `0..4` | 4 | `RecordMagic` | ASCII `"VL01"` (`56 4c 30 31`) |
| `4..8` | 4 | `PayloadLen` (`L`) | Exact payload length in bytes (`L <= MaxPayloadBytes`) |
| `8..16` | 8 | `Index` | `uint64`; strictly `expectedNextIndex` (`prev + 1`, starting at `1`; never `0`) |
| `16..17` | 1 | `Kind` | `1` (`PUT`) or `2` (`DELETE`). Any other tag -> corruption/unsupported |
| `17..18` | 1 | `Flags` | `0x00` |
| `18..20` | 2 | `Reserved` | `0x0000` |
| `20..24` | 4 | `HeaderCRC32C` | `CRC32C(frame[0:20])` |
| `24..24+L` | `L` | `Payload` | Canonical kind-specific bytes |
| `24+L..28+L` | 4 | `FrameCRC32C` | `CRC32C(frame[0 : 24+L])` (covers header + payload) |

### Kind-Specific Payload Layouts
1. **`PUT` (`Kind == 1`):**
   - `KeyLen` (`uint32`, 4B): `1 <= KeyLen <= MaxKeyBytes`
   - `ValLen` (`uint32`, 4B): `0 <= ValLen <= MaxValueBytes`
   - `Key` (`KeyLen` bytes), followed by `Value` (`ValLen` bytes)
   - Exact invariant: `L == 8 + KeyLen + ValLen`, so `9 <= L <= 8 + MaxKeyBytes + MaxValueBytes`.
2. **`DELETE` (`Kind == 2`):**
   - `KeyLen` (`uint32`, 4B): `1 <= KeyLen <= MaxKeyBytes`
   - `Key` (`KeyLen` bytes), no `ValLen` field
   - Exact invariant: `L == 4 + KeyLen`, so `5 <= L <= 4 + MaxKeyBytes`.

---

## 4. Scanner Classification & Prefix Feasibility Rules

The canonical streaming scanner (`journal.ScanReader`) classifies the end of a valid contiguous prefix `[64 .. ValidEndOffset)` into:
1. **`ScanCleanEOF`**: Exact `0` bytes read at the next frame boundary after a valid header + `N >= 0` valid complete frames.
2. **`ScanIncompleteTail`**: Unexpected EOF inside the final partial frame **only if** all surviving bytes pass strict prefix feasibility:
   - **Partial Header (`1..23` bytes):**
     - Bytes `0..3`: must match prefix of `"VL01"`.
     - Bytes `4..7` (if all 4 present): `L` must be `>= 5` and `<= MaxPayloadBytes` (and if `Kind` at byte `16` is present: `>= 9` for `PUT`, `5 <= L <= 4 + MaxKeyBytes` for `DELETE`).
     - Bytes `8..15` (if all 8 present): `Index == expectedNextIndex`; if only a prefix of bytes `8..15` is present, each visible byte must equal the corresponding big-endian byte of `expectedNextIndex`.
     - Byte `16` (if present): `Kind` must be `1` or `2`.
     - Byte `17` (if present): `Flags == 0`.
     - Bytes `18..19` (if present): must equal `0x00` each.
     - Bytes `20..23` (if `>= 21` bytes present): visible prefix of `HeaderCRC32C` must match the big-endian bytes of `CRC32C(hdr[0:20])`.
   - **Complete Valid Header + Partial Payload (`0 <= gotPayload < L`):**
     - First, full 24-byte header passes magic, `HeaderCRC32C`, `Index == expectedNextIndex`, `Kind`, `Flags == 0`, `Reserved == 0`, and kind-specific bounds on `L`.
     - If `Kind == 2` (`DELETE`): if `gotPayload >= 4`, `KeyLen` must equal `L - 4` and `1 <= KeyLen <= MaxKeyBytes`. If `1 <= gotPayload < 4`, the interval `[minU32, maxU32]` formed by completing missing low bytes must contain `L - 4`.
     - If `Kind == 1` (`PUT`):
       - If `gotPayload >= 4`, `KeyLen` must satisfy `1 <= KeyLen <= MaxKeyBytes` and `KeyLen <= L - 8` and `(L - 8 - KeyLen) <= MaxValueBytes`.
       - If `1 <= gotPayload < 4`, the completion interval of `KeyLen` must intersect `[max(1, L-8-MaxValueBytes), min(MaxKeyBytes, L-8)]`.
       - If `gotPayload >= 8`, `ValLen` must satisfy `KeyLen + ValLen == L - 8` (checked in `uint64`) and `ValLen <= MaxValueBytes`.
       - If `4 < gotPayload < 8`, the completion interval of `ValLen` must contain `L - 8 - KeyLen` (and satisfy `<= MaxValueBytes`).
   - **Complete Header & Payload + Partial Trailer (`1..3` trailer bytes):**
     - Exact payload structural checks pass, and every visible trailer byte equals the corresponding big-endian byte of `CRC32C(frame[0:24+L])`.
3. **`ScanCorrupt`**: Any full frame with bad CRC, bad index, invalid payload lengths, or any partial tail violating the feasibility rules above. **Never truncated automatically.**
4. **`ScanUnsupportedFormat`**: Unknown version, purpose, encoding, or record kind on a checksum-valid header/frame.
5. **`ScanIOError`**: Underlying OS/disk read error (or zero-progress read loop) distinct from EOF.

---

## 5. Golden 4-Command Walkthrough (`internal/storage/journal/testdata/`)

With `StoreID = 00112233445566778899aabbccddeeff`, `MaxKeyBytes = 1024`, `MaxValueBytes = 65536`:
1. **Header (`0..64`):** 64 bytes (`MaxPayloadBytes = 66568`).
2. **Record 1 (`64..102`):** `PUT("a", "x")` at `Index = 1` — payload `00000001000000016178` (`L = 10`), frame `38` bytes, next offset `102`.
3. **Record 2 (`102..140`):** `PUT(0x00ff, "")` at `Index = 2` — payload `000000020000000000ff` (`L = 10`), frame `38` bytes, next offset `140`.
4. **Record 3 (`140..173`):** `DELETE("a")` at `Index = 3` — payload `0000000161` (`L = 5`), frame `33` bytes, next offset `173`.
5. **Record 4 (`173..212`):** `DELETE("missing")` at `Index = 4` — payload `000000076d697373696e67` (`L = 11`), frame `39` bytes, next offset `212`.

Final logical state after replaying bytes `0..212`: `AppliedIndex = 4`, single present entry `Key = 0x00ff`, `Value = []byte{}`, `MutationIndex = 2`.

---

## 6. Canonical Diagnostic Image Formats (`VDB-DIAG-01` & `VDB-HISTORY-01`)

Used solely for testing and operator inspection (`ExportCurrent`, `ExportHistory`); **not** installable Phase 10 recovery snapshots:
- **`VDB-DIAG-01` (Current / Point-in-Time Present State, Phase 02+):**
  - Domain tag: ASCII `"VDB-DIAG-01"` (11 bytes)
  - `AppliedIndex` (`uint64`, 8B big-endian)
  - `EntryCount` (`uint64`, 8B big-endian)
  - Entries sorted ascending by unsigned byte value (`bytes.Compare`):
    - `KeyLen` (`uint32`, 4B)
    - `ValLen` (`uint32`, 4B)
    - `MutationIndex` (`uint64`, 8B)
    - `Key` (`KeyLen` bytes)
    - `Value` (`ValLen` bytes)
  - Digest: `SHA-256` over the complete `VDB-DIAG-01` byte stream.
- **`VDB-HISTORY-01` (Complete Versioned History Image, Phase 03):** Defined normatively in [`mvcc.md`](mvcc.md) §6. The underlying `local.wal` (`VDBLOC01`/`VL01`) physical format is **unchanged** in Phase 03; all tombstones and historical versions are reconstructed exclusively from existing Phase 02 primitive records.

---

## 7. Version-Two Journal Header (`VDBLOC02`, Phase 04+)

Phase 04 introduces `VDBLOC02`/`VL02` for new stores and explicitly upgraded legacy stores while preserving `VDBLOC01`/`VL01` backward compatibility for primitives (`FTTDB-P04-01` §5):

| Offsets | Width | Field | Required Value / Rules |
|---|---|---|---|
| `0..8` | 8 | `Magic` | ASCII `"VDBLOC02"` (`56 44 42 4c 4f 43 30 32`) |
| `8..10` | 2 | `FormatVersion` | `2` (`00 02`) |
| `10..12` | 2 | `HeaderLength` | `64` (`00 40`) |
| `12..14` | 2 | `Purpose` | `2` (`00 02` = local mixed primitive and transaction journal) |
| `14..16` | 2 | `Encoding` | `2` (`00 02` = version-two local record envelopes) |
| `16..32` | 16 | `StoreID` | 128-bit nonzero store UUID (preserved identically across `v1 -> v2` upgrade) |
| `32..36` | 4 | `MaxKeyBytes` | Validated persisted key bound (`1 <= MaxKeyBytes <= 65536`) |
| `36..40` | 4 | `MaxValueBytes` | Validated persisted value bound (`8 <= MaxValueBytes <= 1048576`) |
| `40..44` | 4 | `MaxPayloadBytes` | Exact `max(8 + MaxKeyBytes + MaxValueBytes, TransactionLimit)` (checked; default `1048576`) |
| `44..48` | 4 | `TransactionLimit` | Persisted canonical `VDBC` ceiling (`minCmdBytes <= TransactionLimit <= 16777216`; default `1048576`) |
| `48..50` | 2 | `MaxAssertions` | Persisted max assertions (`1 <= MaxAssertions <= 4096`; default `128`) |
| `50..52` | 2 | `MaxMutations` | Persisted max mutations (`1 <= MaxMutations <= 4096`; default `128`) |
| `52..60` | 8 | `Reserved` | All zero bytes (`00 * 8`) |
| `60..64` | 4 | `HeaderCRC32C` | `CRC32C(bytes[0:60])` |

- `minCmdBytes` follows `model.Limits.Validate()`: `max(64, 35 + 1 + 2 + MaxKeyBytes + 4 + MaxValueBytes)`.
- Under reference defaults (`MaxKeyBytes=1024`, `MaxValueBytes=65536`, `TransactionLimit=1048576`), `MaxPayloadBytes = 1,048,576` and max physical record length is `24 + 1,048,576 + 4 = 1,048,604` bytes.
- A frozen `VDBLOC01` decoder (`DecodeHeaderV1` / `ScanReaderV1Strict`) rejects `"VDBLOC02"` explicitly (`ERR_UNSUPPORTED_VERSION`) and never truncates or misinterprets upgraded files.

---

## 8. Version-Two Frame Layout (`VL02`) and Mixed-Prefix Ordering

`VL02` uses the exact same 24-byte header and 4-byte full-frame `CRC32C` trailer structure as `VL01`, with `RecordMagic = "VL02"` (`56 4c 30 32`):
- **Kind `1` (`PUT`):** Identical payload layout to `VL01`, strictly bounded by `9 <= L <= 8 + MaxKeyBytes + MaxValueBytes` (primitive bounds remain enforced even when `TransactionLimit` is `1 MiB`).
- **Kind `2` (`DELETE`):** Identical payload layout to `VL01`, strictly bounded by `5 <= L <= 4 + MaxKeyBytes`.
- **Kind `3` (`TXN`, `VL02` only):** Carries the exact canonical `VDBC` v1 `CommandKindUserTxn` bytes (`MinUserTxnBytes = 39 <= L <= TransactionLimit`). Must consume every byte cleanly under persisted header limits (`MaxKeyBytes`, `MaxValueBytes`, `MaxAssertions`, `MaxMutations`, `TransactionLimit`). System command kinds, trailing bytes, or checksum-valid invalid envelopes fail closed (`ScanCorrupt`). Both committed (`OK`) and deterministic business rejections persist identically as `KindTxn` frames.

### Mixed-Prefix Rule (Reference Upgrade Policy)
- **Within `VDBLOC01`:** Only `VL01` frames (`KindPut`, `KindDelete`) are allowed; any `VL02` or `KindTxn` fails closed.
- **Within `VDBLOC02`:**
  - Before the first `VL02` frame (`!sawV2Frame`): intact `VL01` primitive frames (`KindPut`, `KindDelete`, legacy bounds) copied verbatim during `v1 -> v2` upgrade are valid and accepted alongside `VL02`.
  - Once any `VL02` frame is observed (`sawV2Frame == true`): any subsequent complete or partial (`>= 4`-byte magic `"VL01"`) legacy frame is strictly rejected as `ScanCorrupt`, never eligible for tail repair.
  - All new writes (`Put`, `Delete`, `Execute`) on a `VDBLOC02` store emit `VL02` frames exclusively.

---

## 9. Incremental Incomplete-Tail Classifier (`VL02` `KindTxn`)

When scanning reaches unexpected EOF inside the trailing frame after a validated prefix, `ScanIncompleteTail` is classified **only** if all surviving bytes satisfy strict prefix feasibility:
1. **Partial header (`1..23B`):** Must match `"VL02"` (or `"VL01"` only if `v1` or `v2` before first `VL02`), feasible `PayloadLen` interval (`[MinUserTxnBytes, TransactionLimit]` once `KindTxn` is visible at byte `16`), big-endian prefix match of `expectedNextIndex`, zero `Flags`/`Reserved`, and partial `HeaderCRC32C` match from byte `20`.
2. **Partial `KindTxn` payload (`0..L-1` bytes of `VDBC` v1):** Zero untrusted allocations; checks monotonically via byte-budget cursor `pos`:
   - `VDBC` magic (`0..4`), `ProtocolVersion == 1` (`4..6`), `CommandKind == 0x01` (`6`), nonzero `ClientID` once 23B reached, nonzero `Sequence` once 31B reached.
   - `AssertionCount` `A <= MaxAssertions` and remaining tail budget `>= 4*A + 2 + (4 if A == 0)`.
   - Each visible `Assertion[i]` tag (`1..6`), bounded `KeyLen`, `Key` bytes, `ValueLen`/`Value` (tag `0x03`) or 8B fixed payload (`0x04..0x06`), maintaining remaining minimum budget across `A-1-i` assertions + `2B` `MutationCount`.
   - `MutationCount` `M <= MaxMutations`, `A + M >= 1`, and remaining budget `4*M <= remAfterM <= M * maxMutBytes`.
   - Each visible `Mutation[j]` tag (`1..3`), bounded `KeyLen` (with exact remaining-length equality enforced when `j == M-1` for `DELETE` and `ADD_INT64`, and minimum `KeyLen` lower-bound enforced when `j == M-1` for `PUT`), and mutation key uniqueness:
     - Completed key present in `seenKeys` fails immediately (`ScanCorrupt`).
     - Partial key missing `>= 2` bytes is guaranteed extendable (`256^missing >= 65536 > HardMaxMutations`) -> `ScanIncompleteTail`.
     - Partial key missing `1` byte fails closed **only if** all 256 possible final-byte completions already appear in `seenKeys`; otherwise `ScanIncompleteTail`.
3. **Complete payload + partial trailer (`1..3B`):** Full payload must pass `model.DecodeUserCommand` under header limits, and partial trailer bytes must match the big-endian prefix of `CRC32C(frame[0 : 24+L])`.

---

## 10. Explicitly Deferred

- Raft log framing and consensus replication (Phase 06), replicated session deduplication tables (Phase 08), recovery snapshot serialization (Phase 10), and prefix compaction (Phase 11).
