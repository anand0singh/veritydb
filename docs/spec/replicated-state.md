# VerityDB Replicated Combined State, Export and Epoch Compatibility

**Packages:** `internal/statemachine`, `internal/session`, `internal/raftstore`

## 1. Combined Immutable Root
A single `statemachine.PublishedState` struct holds:
- `Root *mvcc.Root` (user key histories `H`)
- `Sessions *session.Table` (retained client session table `D`)
- `Boundary uint64` (applied index `b`)
- `AppliedTerm uint64`, `EntryKind wire.EntryKind`, `EntryDigest [32]byte`

Published in **one** `atomic.Pointer[PublishedState].Store`. Separate pointers for user state and session state are prohibited.

## 2. Application Semantics Epoch Marker (`VDBAPP01`, `app-semantics.bin`, 64 Bytes)
Created only during explicit `verityd consensus init` (default `--semantics-epoch=8`; `--semantics-epoch=0` creates unmarked legacy consensus-only fixtures).

| Offset | Width | Field |
|---:|---:|---|
| 0 | 8 | ASCII magic `VDBAPP01` |
| 8 | 2 | Format version `1` |
| 10 | 2 | Semantics epoch `8` |
| 12 | 32 | Node-bound `raftstore.IdentityDigest` (SHA-256 of `VDBRID01`) |
| 44 | 16 | Reserved zero |
| 60 | 4 | Castagnoli CRC32C over bytes `0..59` |

`verityd serve` (`EnableStateMachine: true`) validates `app-semantics.bin` before opening listeners or mutating any file. Legacy unmarked Phase 07 directories fail closed with `ERR_UNSUPPORTED_VERSION`.

## 3. Streaming Combined Logical Export (`VDBSTA08`)
- Prefix (28 bytes): `VDBSTA08`(8) | version=`1`(2) | epoch=`8`(2) | `boundary`(8) | `history_bytes_len`(8)
- Exact canonical `VDB-HISTORY-01` bytes at cutoff `t <= b`
- `session_count`(8)
- Sorted by unsigned 16-byte `client_id`: `client_id`(16) | `last`(8) | `record_count`(8) | ascending accepted records (`sequence`(8) | `fingerprint`(32) | `original_version`(8) | `result_len`(4) | exact `VDBRES01` bytes)

Only accepted records with `original_version <= t` are included; sessions with zero included records are omitted. Validation decoder `DecodeAndValidateCombinedExport` is strictly bounded and never publishes roots or bootstraps consensus state.

## 4. Phase 09+ Handover Boundaries
- Strong distributed reads (`STRONG`/`LINEARIZABLE`): HTTP `501 ERR_NOT_IMPLEMENTED`, `strong_read_ready: false`.
- Snapshot installation (`MethodInstallSnapshot`): `StatusUnsupportedCapability`.
- Log compaction / prefix deletion / session TTL / retirement: disabled (`RetentionFloor: 0`).
- Raft log remains the sole distributed recovery authority.
