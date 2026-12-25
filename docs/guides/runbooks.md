# VerityDB Operational Runbooks (`FTTDB-P13-01` §7)

All procedures start with **nonmutating inspection**. Never delete Raft data directories, `session.bin`, or lock files as a routine repair, and never manually assign a leader or reset term/vote.

## 1. No Quorum
- **Observe:** `veritycluster status --workspace <ws> --json` and `verityctl status --config <ws>/cluster.json --json`.
- **Evidence:** Fewer than 2 reachable healthy voters; `LINEARIZABLE` reads and writes fail with exit `5` (`NOT_ADMITTED` / `NO_QUORUM`) or exit `6` (`UNKNOWN`).
- **Action:** Inspect stopped member logs under `<ws>/logs/node-*.log`. Restart healthy stopped members via `veritycluster start-node --workspace <ws> --node <id>`. Confirm recovery with a fresh `verityctl get` (`LINEARIZABLE`).

## 2. Lagging Follower
- **Observe:** Compare `commit_index` vs `published_applied_index` and `base_index` across members in `veritycluster status`.
- **Evidence:** Follower lags behind leader `base_index` (triggers automatic Phase 11 `InstallSnapshot`).
- **Action:** Keep the follower running; do **not** copy donor directories. Wait for `published_applied_index` to converge; verify via `AT_VERSION` read at the common boundary.

## 3. Slow Disk / High Fsync Latency
- **Observe:** Check `veritydb_storage_sync_duration_seconds` on optional `/metrics` listener and `logs/node-*.log`.
- **Action:** Verify local filesystem health and headroom. Never disable fsync or checksums.

## 4. Overloaded Handlers / Read Reservations
- **Observe:** Check `veritydb_transaction_admission_refused_total{reason="overload"}`, `veritydb_transaction_waiters`, and `veritydb_read_response_reserved_bytes`.
- **Action:** Reduce client request concurrency or batch size (`max_read_batch_keys` `256`, `24 MiB` response cap, `64 MiB` shared budget).

## 5. Snapshot Staging Quota Refusal
- **Observe:** Check `veritydb_storage_staging_bytes` and `veritydb_snapshot_operations_total{outcome="error"}`.
- **Action:** Free space outside active data directories; never remove selected or pinned snapshot generations.

## 6. Corrupt Selected Manifest or Log
- **Observe:** Node refuses startup with `ERR_CORRUPTION` and leaves files untouched.
- **Action:** Preserve the entire member directory for forensics. Do **not** auto-select an older generation or re-initialize in place.

## 7. Pending Client After Timeout (`exit 6`)
- **Observe:** `verityctl session status --dir <sess> --config <cfg> --json` (zero network call).
- **Action:** Run `verityctl session resume --dir <sess> --config <cfg> --json` with **no replacement arguments**. Never generate a new client ID to bypass an ambiguous `PENDING` slot.

## 8. Maintenance Deferral
- **Observe:** Check `veritydb_compaction_operations_total{outcome="deferred"}` and `veritydb_storage_obsolete_bytes`.
- **Action:** Release active read/snapshot pins (finish slow readers) or wait for headroom; optional compaction never deletes selected state.

## 9. Sanitized Support Bundle & Clean Stop
- Stop cleanly without deleting data: `veritycluster down --workspace <ws> --json`.
- Collect only `plan.json`, `workspace.json`, `logs/lifecycle.jsonl`, sanitized `/v1/status` JSON, and optional `/metrics` scrape — **exclude** `data/`, `session.bin`, and raw payloads.
