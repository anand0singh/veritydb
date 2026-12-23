# VerityDB Durable Client Session File (`VDBCLI08`)

**Package:** `internal/clientsession`  
**Maximum Size:** `1,052,804` bytes (`128 + 1,048,576 + 4,096 + 4`)

## 1. Directory Layout and Exclusive Ownership
- `session.lock`: Stable, never-replaced OS exclusive lock acquired via `fsutil.AcquireLock` and held for the entire controller lifetime.
- `session.bin`: Authoritative state file replaced strictly via sibling temp file -> `WriteAll` -> `Sync` -> `Close` -> `RenameReplace` -> `SyncDir`.
- Orphan `*.tmp` files are **never** auto-promoted. Missing or corrupt `session.bin` fails closed without generating a replacement `client_id`.

## 2. Binary Layout (Big-Endian)

| Offset | Width | Field |
|---:|---:|---|
| 0 | 8 | ASCII magic `VDBCLI08` |
| 8 | 2 | File format version `1` |
| 10 | 2 | Application semantics epoch `8` |
| 12 | 1 | State: `1=IDLE`, `2=PENDING`, `3=RESULT_READY`, `4=EXHAUSTED` |
| 13 | 1 | Reserved zero |
| 14 | 2 | Reserved zero |
| 16 | 32 | Cluster-only identity digest (`VDBVOTERS-V1\x00` + `cluster_id` + sorted voters) |
| 48 | 16 | Non-zero logical `client_id` |
| 64 | 8 | Monotonic positive local file generation |
| 72 | 8 | Next unused sequence (`0` only when `EXHAUSTED` or `RESULT_READY` at `MaxUint64`) |
| 80 | 8 | Slot sequence (`0` when no command stored) |
| 88 | 4 | Canonical command length (`<= 1,048,576`) |
| 92 | 4 | Canonical accepted result length (`<= 4,096`; `90` when `RESULT_READY`) |
| 96 | 32 | SHA-256 of stored canonical command (zero when absent) |
| 128 | cmd_len | Canonical `VDBC` command bytes |
| 128 + cmd_len | res_len | Canonical `VDBRES01` result bytes |
| end - 4 | 4 | Castagnoli CRC32C over all preceding bytes |

## 3. State Transitions
- `IDLE -> PENDING`: `session begin` validates command, writes & syncs `PENDING` **before** any network send.
- `PENDING -> RESULT_READY`: Verified `ACCEPTED_NEW` or `ACCEPTED_REPLAY` (including business rejection) persists exact command + 90-byte `VDBRES01` and computed `next_sequence` (`0` if `slot == MaxUint64`).
- `RESULT_READY -> IDLE | EXHAUSTED`: Explicit local `session ack-result` clears the slot with zero network RPC. Never auto-acknowledged before caller delivery.
- `UNKNOWN`, `NOT_ADMITTED`, `IDENTITY_REFUSED`, and caller cancellation always leave `PENDING` intact.
- Ambiguous post-rename persistence errors poison the in-memory handle until reopened under lock.
