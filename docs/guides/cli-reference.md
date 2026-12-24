# CLI Reference, Exit Codes, and Troubleshooting

## `verityctl` Exit Codes (`FTTDB-P12-01` §5.1)

| Exit Code | Category | Automation Decision |
| --- | --- | --- |
| `0` | `OK` / `ACCEPTED_OK` | Success. For durable writes, inspect receipt and call `session ack-result` before next command. |
| `2` | `VALIDATION_ERROR` / `SESSION_CONFLICT` | Fix flags/command file or handle existing `PENDING`/`RESULT_READY` slot. No mutation sent. |
| `3` | `ACCEPTED_REJECTION` | Deterministic committed rejection (sequence **consumed**). Receipt saved; call `session ack-result`. |
| `4` | `IDENTITY_REFUSED` | Ordered `REQUEST_ID_CONFLICT` or `SEQUENCE_GAP`. **Do not** retry automatically or advance sequence. |
| `5` | `NOT_ADMITTED` / `READ_UNAVAILABLE` | No write committed on that attempt / read deadline expired. Safe to retry reads or `session resume`. |
| `6` | `UNKNOWN_RESUME_REQUIRED` | Ambiguous outcome. **Never** create a new client ID; run `verityctl session resume --dir <sess>`. |
| `7` | `LOCAL_IO_ERROR` / `LOCAL_PERSIST_FAILED` / `SESSION_LOCKED` | Check disk/lock owner. After `LOCAL_PERSIST_FAILED`, reopen and inspect `session status` before retrying. |
| `8` | `PROTOCOL_INCOMPATIBLE` | Version/epoch/cluster mismatch. Stop automation and verify binary/config compatibility. |
| `9` | `OPERATIONAL_ERROR` | Unexpected failure; preserve logs and inspect stderr. |

## Common Troubleshooting

- **Busy `session.lock`:** Wait for or stop the owning process. Never delete lock files to bypass OS ownership.
- **Ambiguous (`exit 6`):** Run `verityctl session resume --dir <path> --config <path> --json`. Do not pass replacement command arguments or generate a new session.
- **Saved receipt (`RESULT_READY`):** Run `verityctl session result` (zero RPC) and `verityctl session ack-result`.
- **Occupied port on `veritycluster up`:** Re-initialize a fresh workspace with different `--peer-base-port` / `--client-base-port`. Never kill unrelated processes occupying ports.
- **Corrupt storage / wrong member directory:** Preserve all files under `<workspace>/data/node-*` for inspection; startup fails closed and never resets data.
- **Security boundary:** Local/private trusted networks only. No TLS or cryptographic authentication is implemented in v1.
