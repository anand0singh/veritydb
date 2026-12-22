# VerityDB Cluster Configuration Contract

**Document ID:** FTTDB-SPEC-CONFIG-01  
**Revision:** 1.0 (Phase 01 Baseline)  
**Parent Contract:** FTTDB-MASTER-01, rev 1.0  

---

## 1. Purpose and Non-Mutating Validation Boundary

This document defines the strict JSON configuration schema (`schema_version: 1`) for a static three-voter VerityDB cluster. In Phase 01, configuration loading and `veritycluster config check` / `verityd config check` perform **pure static validation**:
- Reads and bounds-checks the JSON file (`<= 1 MiB`).
- Normalizes `data_dir` relative to the configuration file's directory.
- Does **not** create directories, acquire locks, open sockets, resolve DNS, or test peer reachability.

---

## 2. Strict JSON Parsing Rules

1. Maximum file size: `1,048,576` bytes (1 MiB). Oversized files are rejected before reading the full stream into memory (`ERR_LIMIT_EXCEEDED`).
2. Unknown fields at any object level are **rejected** (`ERR_INVALID_CONFIG`).
3. Duplicate object keys at any nesting level (even if syntactically valid JSON) are **rejected** (`ERR_INVALID_CONFIG`) via a streaming `json.Decoder` token pre-validator.
4. Trailing JSON tokens/documents after the closing `}` of the root object are **rejected**.
5. Explicit `null` for any required field or typed scalar/object field is **rejected** rather than silently converted to a default or zero value.
6. Distinction between omitted optional fields and explicit `0`: optional limit/timing structs or fields may be omitted to inherit documented defaults, whereas an explicit `0` on a positive-bounded field (`heartbeat_ms`, `max_key_bytes`, etc.) is **rejected**.

---

## 3. Schema Specification (`schema_version: 1`)

### 3.1 Top-Level Fields
| Field | Type | Required | Rules & Defaults |
|---|---|---|---|
| `schema_version` | `int` | Yes | Must equal `1`. Any other value -> `ERR_UNSUPPORTED_VERSION`. |
| `cluster_id` | `string` | Yes | Canonical lowercase hyphenated UUID (`8-4-4-4-12` hex, e.g. `11111111-1111-4111-8111-111111111111`). Must not be all-zero nil UUID (`00000000-0000-0000-0000-000000000000`). Distinct from 32-hex `ClientID`. |
| `members` | `[]Member` | Yes | **Exactly 3** static voters. |
| `timing` | `Timing` | Optional | Omitted -> defaults applied. If present, validated strictly (explicit `0` rejected). |
| `limits` | `Limits` | Optional | Cluster-semantic limits. Omitted -> reference defaults applied. |
| `operational` | `Operational` | Optional | Node-local operational limits. Omitted -> reference defaults applied. |

### 3.2 `Member` Fields
| Field | Type | Required | Rules |
|---|---|---|---|
| `node_id` | `string` | Yes | `[a-z0-9][a-z0-9_-]{0,63}`; pairwise unique across the 3 members. |
| `peer_addr` | `string` | Yes | `host:port` (bracketed IPv6 allowed, e.g. `[::1]:7101`); no whitespace, no scheme; `1 <= port <= 65535`; host non-empty and not wildcard (`0.0.0.0`, `::`, `*`) because peer address must be routable/advertisable. |
| `client_addr` | `string` | Yes | `host:port`; `1 <= port <= 65535`; host non-empty; no whitespace/scheme. Must not collide with any `peer_addr` or another member's `client_addr` after host/port normalization. |
| `data_dir` | `string` | Yes | Non-empty path. Relative paths resolved relative to the directory containing the config file and cleaned (`filepath.Clean`). Root-like paths (`/`, `C:\`, `.` at filesystem root) are rejected. Normalized lexical paths must be pairwise distinct across all 3 members. |

*(Static check caveat: lexical normalization cannot detect symlink aliases, case-insensitive filesystem aliases, or DNS/NAT endpoint aliases; those require runtime verification in Phase 02+ and Phase 05+.)*

### 3.3 `Timing` Fields (Unit: integer milliseconds)
| Field | Default | Rules & Overflow Guards |
|---|---|---|
| `heartbeat_ms` | `75` | `1 <= heartbeat_ms <= 60000` |
| `election_timeout_min_ms` | `350` | `election_timeout_min_ms >= 3 * heartbeat_ms` and `<= 300000` |
| `election_timeout_max_ms` | `650` | `election_timeout_max_ms > election_timeout_min_ms` and `<= 600000` |

All durations are checked for overflow before conversion to `time.Duration` (`ms <= math.MaxInt64 / int64(time.Millisecond)`). Note: timing values are liveness parameters; whether a given host meets them requires runtime observation, not static checking.

### 3.4 `Limits` Fields (Cluster-Semantic — must match across all nodes)
| Field | Default | Bounds |
|---|---|---|
| `max_key_bytes` | `1024` | `1 <= v <= 65536` |
| `max_value_bytes` | `65536` | `0 <= v <= 1048576` (note: explicit `0` only valid if intentionally zero-byte values only, wait—better require `>= 1` or allow `>= 0`? Let's require `1 <= v <= 1048576` if config explicitly sets it to 0? Section 8 says "reject ... zero lengths where the corresponding field requires a positive bound". Allow `>= 0` or require `>= 1`? Empty values have length 0, so `max_value_bytes >= 0` allows 0-byte-only values, or require `>= 1`? Wait: setting `max_value_bytes: 0` would forbid any non-empty value including 8-byte ints! Requiring `max_value_bytes >= 8` ensures canonical `int64` arithmetic remains representable, OR `>= 1`? Requiring `max_value_bytes >= 8` or `>= 1` and documenting it is super clear; let's require `max_value_bytes >= 8` so integer arithmetic keys are always representable, and test `0` as invalid!) |
| `max_assertions` | `128` | `1 <= v <= 4096` |
| `max_mutations` | `128` | `1 <= v <= 4096` |
| `max_command_bytes` | `1048576` (1 MiB) | `64 <= v <= 16777216`, AND must be `>= 7 + 16 + 8 + 2 + 2 + (1 + 2 + max_key_bytes + 4 + max_value_bytes)` (i.e., large enough to encode at least one maximal single `MutPut` command!). |
| `max_read_batch_keys` | `256` | `1 <= v <= 4096` |
| `max_scan_keys` | `1000` | `1 <= v <= 10000` |

*Compatibility note:* Setting `max_command_bytes` to its default `1 MiB` while `max_mutations = 128` and `max_value_bytes = 64 KiB` means a single command cannot simultaneously carry 128 mutations of 64 KiB each (`~8 MiB > 1 MiB`); the whole-command ceiling intentionally bounds combined batch size.

### 3.5 `Operational` Fields (Node-Local)
| Field | Default | Bounds |
|---|---|---|
| `max_http_body_bytes` | `2097152` (2 MiB) | Must be `>= ((max_command_bytes + 2) / 3) * 4 + 4096` (using overflow-safe `uint64` arithmetic) so base64-encoded commands fit within the HTTP envelope. |
| `max_snapshot_chunk_bytes` | `4194304` (4 MiB) | `4096 <= v <= 67108864` |
| `max_inflight_proposals` | `256` | `1 <= v <= 16384` |


---

## Phase 05 Transport Configuration Additions (`schema_version: 1`)

Phase 05 adds an optional top-level `"transport"` object while preserving `schema_version: 1` compatibility for existing Phase 01–04 configuration files (omitted `"transport"` resolves the documented reference defaults below; explicit invalid, null, unknown, zero, negative, or overflowing values fail with `ErrInvalidConfig`).

### Cluster-Semantic Wire Limits (Included in `SemanticFingerprint`)
- `max_identity_bytes` (`int`, default `128`, range `[64..128]`): wire identity field limit covering `NodeID` (`<= 64` B) and `ClusterID` (`16` B).
- `max_append_entries` (`int`, default `64`, range `[1..1024]`): maximum entries in one `AppendEntries` RPC.
- `max_ordinary_frame_bytes` (`int`, omitted default `max(2097152, 52+3*max_identity_bytes+36+24+limits.max_command_bytes)`): must accommodate at least one maximum legal `VDBC` user command with envelope and entry headers; max `33,554,432`. Decoupled from `operational.max_http_body_bytes` (which applies to client JSON+base64 requests).
- `max_snapshot_frame_bytes` (`int`, omitted default `operational.max_snapshot_chunk_bytes + 4096`): must accommodate `52 + 3*max_identity_bytes + 128 + operational.max_snapshot_chunk_bytes`; max `operational.max_snapshot_chunk_bytes + 65536`.

### Node-Local Operational Tuning (Excluded from `SemanticFingerprint`)
- `attempt_timeout_ms` (`250`, `[1..60000]`)
- `handler_budget_ms` (`200`, `[1..attempt_timeout_ms]`)
- `snapshot_attempt_budget_ms` (`5000`, `[attempt_timeout_ms..300000]`)
- `dial_timeout_ms` (`150`, `[1..attempt_timeout_ms]`)
- `response_header_timeout_ms` (`200`, `[1..attempt_timeout_ms]`)
- `header_read_timeout_ms` (`2000`, `[1..60000]`)
- `idle_conn_timeout_ms` (`30000`, `[1..600000]`)
- `shutdown_timeout_ms` (`2000`, `[1..60000]`)
- `max_http_header_bytes` (`16384`, `[4096..1048576]`)
- `max_inflight_per_peer` (`4`, `[1..256]`)
- `max_admitted_peer_requests` (`16`, `[2..1024]`)
- `control_reserve_slots` (`4`, `[1..max_admitted_peer_requests-1]`)
- `max_admitted_client_requests` (`8`, `[1..1024]`)
- `max_peer_connections` (`32`, `[max_admitted_peer_requests..4096]`)
- `max_client_connections` (`32`, `[max_admitted_client_requests..4096]`)
- `max_snapshot_admitted_slots` (`2`, `[1..16]`)
- `max_peer_admitted_bytes` (`max(33554432, max_ordinary_frame_bytes + max_snapshot_frame_bytes)`, `[max_ordinary_frame_bytes+max_snapshot_frame_bytes..536870912]`)
