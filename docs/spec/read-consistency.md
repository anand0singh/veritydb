# VerityDB Distributed Read Consistency Reference (`FTTDB-P09-01`)

## 1. Consistency Modes (`POST /v2/read`)

| Mode | Default? | Quorum Barrier? | Stale Allowed? | Version Bound Field | `barrier` Proof Returned? |
|---|---|---|---|---|---|
| **`LINEARIZABLE`** | **Yes** (omitted `mode`) | Fresh empty `wire.EntryKindNoop` per attempt | `false` | Optional `min_version` | Yes (`barrier_index == snapshot_version`) |
| **`AT_VERSION`** | No | None | `true` | Required `at_version` (`0` = empty genesis) | Omitted |
| **`LOCAL`** | No | None | `true` | Optional `min_version` | Omitted |

- **Legacy Compatibility:** `POST /v1/read` retains its exact Phase 07/08 contract (`mode` required: `LOCAL` or `HISTORICAL`; `STRONG`/`LINEARIZABLE` return HTTP `501 ERR_NOT_IMPLEMENTED`). No silent downgrade exists on either route.
- **No Shortcuts Enabled:** Read leases, unverified `ReadIndex`, barrier batching across unrelated reads, snapshot installation (Phase 10), log compaction (Phase 11), and session eviction/TTL are all disabled.

## 2. Version Vocabulary & Boundary Distinctions
- **`snapshot_version`**: The exact logical cut at which every position in a `GetMany` batch is evaluated (`snapshot_version == barrier_index` for `LINEARIZABLE`).
- **`mutation_version`**: Last mutation index of an individual present key at or before `snapshot_version` (`0` when absent/deleted).
- **`tombstone_version`**: Last deletion index of a tombstoned key (`0` when present or never mutated).
- **Worked example (missing, empty, tombstone, duplicate):**
  - `V1`: leadership no-op (`A` never mutated).
  - `V2`: init `A=1000`, `B=300`, `empty=""`, `del="temp"`.
  - `V3`: transfer `A=875`, `B=425`, delete `del`.
  - `V4`: duplicate carrying entry for the `V3` transfer (`mutation_version` remains `3`, original outcome version remains `3`).
  - `V5`: strong read barrier no-op (`snapshot_version=5`, `barrier_index=5`, `A=875@3`, `B=425@3`, `empty=""@2`, `del=DELETED@3`, `never=NEVER_MUTATED@0`).

## 3. Strict Grammar & Validation Rules
- **Endpoint:** `POST /v2/read`, `Content-Type: application/json`, no compressed `Content-Encoding`.
- **Body cap:** `512 KiB` (`524,288` bytes). Duplicate keys, unknown fields (including client-supplied `barrier_index`, `barrier_term`, `proof`, `role`), explicit `null`, and trailing JSON are rejected.
- **`keys`:** Required, `1..256` canonical standard padded base64 strings, raw `1..1024` bytes, binary-safe, repeated positions preserved in request order (zero deduplication).
- **Version fields:** Strict canonical unsigned base-10 quoted strings (`Uint64String`, e.g. `"0"`, `"9007199254740993"`, `"18446744073709551615"`). No signs, whitespace, or leading zeros.
  - `AT_VERSION`: requires `at_version`, forbids `min_version`.
  - `LOCAL` / `LINEARIZABLE`: forbid `at_version`, allow `min_version`.
  - `wait=true`: requires `at_version` or `min_version`.
- **`timeout_ms`:** Optional canonical positive `Uint64String`. Default `5000ms`, hard cap `30000ms`. Zero/unbounded is rejected.
- **Response budget:** `24 MiB` (`25,165,824` bytes) max encoded response, `64 MiB` aggregate reservation, `64` max strong read waiters, `16` max read workers.

## 4. Conservative Policies (ADR-053, ADR-054)
- **Passive `min_version` waiting:** If local confirmed applied boundary `< M`, returns `ERR_VERSION_NOT_APPLIED` (`409`) when `wait=false`, or waits passively on `VersionNotifier` when `wait=true` (zero peer probes, zero repeated barriers).
- **Role-change authorization:** Any role/term change before owner-serialized terminal authorization inside `AckCommitWithResult` cancels unresolved leader-scoped barrier waiters (`ERR_NOT_LEADER`). Once authorized at exact `B`, the pinned immutable view may finish within deadline.
- **Health & Readiness:** `strong_read_ready` on `/v1/status` and `/health/ready` is descriptive (healthy + `leader_admission_ready`), **not** a lease or guarantee that the next strong read will succeed.

## 5. CLI Examples
```sh
# Default LINEARIZABLE strong read (with bounded retry across configured endpoints)
verityctl client read-v2 --config cluster.json --key account/A --key account/B --json

# Exact historical read at original outcome version T
verityctl client read-v2 --endpoint http://127.0.0.1:8101 --mode AT_VERSION --at-version 3 --key account/A --key account/B --json

# Explicit stale-permitted LOCAL read with minimum bound
verityctl client read-v2 --endpoint http://127.0.0.1:8102 --mode LOCAL --min-version 3 --wait --timeout-ms 2000 --key account/A --json
```

## 6. Format Compatibility & Phase 10 Handoff
- `VDBAPP01` semantics epoch remains **`8`**. `VDBSTA08`, `VDBRES01`, `VDBCLI08`, and Raft log framing are unchanged.
- Phase 10 (Recovery Snapshots) captures an immutable combined root `(Root, Sessions, Boundary)` via `Machine.Snapshot()` / `ExportCombinedAt(S)` paired with the Raft term at `S`. Transient read waiters, barrier tokens, and `VersionNotifier` state are NOT part of persistent snapshots.
