# VerityDB CLI Reference

Three release executables ship with VerityDB (zero fault-injection flags or routes):

- **`verityd`:** Daemon (`config check`, `consensus init|verify|run`, `serve`, `health`, `transport`, `version`, `capabilities`).
- **`verityctl`:** Client CLI (`txn`, `put`, `delete`, `add`, `transfer`, `get`, `get-many`, `status`, `validate-config`, `session init|status|begin|resume|result|ack-result`, `local ...`, `model inspect`, `version`, `capabilities`).
- **`veritycluster`:** Native 3-process supervisor (`init [--resume]`, `up [--wait]`, `status`, `leader`, `stop-node`, `start-node`, `restart-node`, `kill-node`, `down`, `demo --scenario post-ack-retry`, `config check`, `version`, `capabilities`). `partition` and `heal` remain fixture-only and exit `1` (`ERR_NOT_IMPLEMENTED`) on release binaries.

Full command tables, flags, `--json` envelopes, and exit-code mapping (`0` accepted OK, `2` validation/usage, `3` accepted business rejection, `4` identity refusal, `5` unknown/ambiguous, etc.) are maintained normatively in [docs/guides/cli-reference.md](guides/cli-reference.md).

## Key Operational Distinctions

- `verityd health` queries passive `/health/ready` (or `/health/live`) without appending a Raft read barrier.
- `verityctl session result` reads the locally saved `VDBCLI08` `RESULT_READY` receipt (**zero** network RPC; not a fresh strong read or server replay).
- `verityctl txn --session <dir>` persists `PENDING` before dispatch and never auto-acknowledges a receipt; always inspect structured JSON fields, not exit code alone.
