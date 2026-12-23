# VerityDB Phase 07 HTTP Client API & CLI Contract (`FTTDB-P07-API`)

**Document ID:** `FTTDB-API-01`  
**Phase:** `07` (`phase-07`, `0.7.0-rsm`)  

---

## 1. Daemon Entry Points (`verityd serve`)

`verityd serve --config <path> --node <id> [--data-dir <dir>] [--json] [--stop-on-stdin-eof]`

Starts both peer (`VDBRPC01`) and client HTTP listeners with `EnableStateMachine: true` (`mode: "replicated-rsm"`), reconstructing state solely from `raftstore`. `verityd start` and `verityd status` remain disabled (`1 ERR_NOT_IMPLEMENTED`, reserved for Phase 12).

---

## 2. Client HTTP Endpoints

All JSON objects are decoded using `config.DecodeStrictJSONObject` (unknown fields, duplicate keys, trailing tokens, explicit `null` values, and depth > 16 are rejected).

### `GET /health/live` & `GET /health/transport-ready`
- Return `200 OK` when process listeners are healthy; return `503` if fatal error latched or runtime stopped.

### `GET /health/ready`
- `200 OK` only when `mode == "replicated-rsm"`, `healthy`, `!consumer_failed`, `fatal_err == nil`, and `local_read_ready == true` (meaning pinned `recovery_target_index` has been applied if positive commit knowledge was observed). Returns `503 Service Unavailable` otherwise (always `503` in `consensus-only` and `transport-only` modes).

### `GET /v1/status`
Returns coherent node/consensus/state-machine metadata (`ClientStatus`), including:
- `mode`: `"replicated-rsm"` (`cluster_write_ready: false`, `strong_read_ready: false`)
- `local_read_ready`, `recovering`, `leader_admission_ready`
- `consensus`: `incarnation`, `role`, `current_term`, `last_log_index`, `commit_index`, `consumed_index`, `published_applied_index`, `applied_term`, `current_term_noop_index`, `recovery_target_index`, `pending_waiters`, `consumer_failed`, `peers`.

### `POST /v1/transactions` (`<= 2 MiB` HTTP body cap)
Accepts strictly ONE representation per request:
1. Canonical `VDBC` bytes (`"command_b64"`, optional `"protocol_version": 1`) OR
2. Canonical structured fields (`"protocol_version": 1`, `"client_id"`, `"sequence"`, `"assertions"`, `"mutations"`), both optionally carrying printable `"attempt_id"` (`<= 128` bytes).

Discriminated response classification:
- **`TERMINAL`** (`200 OK`): Entry was committed AND applied at `result.outcome_version == result.carrying_entry_index`. Carries `result.authority: "COMMITTED_AND_APPLIED"`, `result.status: "ok"|"rejected"`, `result.code`, optional `result.failure`, `result.effective_changes`, `result.not_deduplicated: true`.
- **`NOT_ADMITTED`** (`400`/`403`/`413`/`415`/`429`/`503`): Proven NOT to have entered Raft admission (`ErrInvalidCommand`, `ErrNotLeader`, `ErrOverload`, etc.).
- **`UNKNOWN`** (`504`/`500`/`503`): Proposal crossed or may have crossed admission before cancellation, timeout, step-down, fatal fault, or connection drop. Carries `retry_warning` explaining Phase 08 deduplication is not yet enabled.

### `POST /v1/read` (`24 MiB` encoded response budget)
- Requires `"protocol_version": 1`, `"mode": "LOCAL" | "HISTORICAL"`, `"keys_b64"` (`1..256` non-empty keys <= 1024 bytes).
- **`HISTORICAL`:** `"version"` (decimal uint64 string) is strictly required; fails with `ErrVersionNotApplied` if `version > published_applied_index`. Never falls back to weaker state.
- **`LOCAL`:** `"version"` must be omitted; reads node's current `PublishedAppliedIndex` with `stale_local_semantics: true`.
- **`STRONG`:** Fails closed with `501 ERR_NOT_IMPLEMENTED` (Phase 09).

---

## 3. One-Attempt Client & CLI (`internal/rsmclient`, `verityctl client`)

- Redirects disabled (`http.ErrUseLastResponse`), env proxies disabled (`Proxy: nil`), zero automatic `POST` retries, endpoint/identity pinning via `Options`.
- CLI subcommands:
  - `verityctl client status (--endpoint URL | --config PATH) [--json]`
  - `verityctl client txn --endpoint URL --file JSON [--structured] [--attempt-id ID] [--timeout-ms N] [--json]`
  - `verityctl client transfer --endpoint URL --client-id HEX --seq N --src K --dst K --amount N [--json]`
  - `verityctl client read --endpoint URL --mode LOCAL|HISTORICAL [--version N] (--key S | --key-b64 B)... [--json]`
- Exit codes: `0` = `TERMINAL OK` / success, `3` = `TERMINAL` business rejection, `1` = `NOT_ADMITTED` / `UNKNOWN` / error, `2` = CLI argument usage error.
