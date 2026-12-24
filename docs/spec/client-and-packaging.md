# Client SDK, CLI, Launcher, and Deployment Packaging Specification

**Version:** `0.12.0-dist` (`phase-12`, semantics epoch `8`)  
**Parent Spec:** `FTTDB-P12-01` revision 1.0

## Compatibility Matrix

| Artifact | Format / Version | Compatible Reopen | Unsupported / Refused |
| --- | --- | --- | --- |
| Application semantics | `VDBAPP01` epoch `8` | Yes | Phase 07 legacy epoch-0 RSM data (no silent upgrade) |
| Consensus manifest | `VDBRMF02` (and read `VDBRMF01`) | Yes | Older binary lacking `VDBRMF02` |
| Recovery snapshot | `VDBSNP01` | Yes | Corrupt or mismatched image digest |
| Durable client session | `VDBCLI08` | Yes | Wrong cluster digest, corrupt CRC/header, legacy format |
| Public client API | `POST /v1/transactions`, `POST /v2/read`, `GET /v1/status`, `GET /health/{live,ready}` | Yes | Unconfigured host redirect / unknown endpoint hint |
| Peer RPC | `VDBRPC01` on dedicated peer listener | Yes | Never accept client mutations on peer port or vice versa |

## Identifier Scopes
- **Cluster UUID** (`cluster_id`): static 3-voter deployment identity persisted across restarts.
- **Workspace ID** (`workspace_id`): advisory launcher directory identifier (not consensus authority).
- **Member ID** (`node_id`): logical voter identity bound to one data directory.
- **Logical client ID & sequence**: idempotency key for epoch-8 deduplication.
- **Attempt ID**: per-HTTP-send transport correlation token (changes on every retry).
- **Original outcome version vs carrying entry index**: `ACCEPTED_NEW` has `orig == carry`; `ACCEPTED_REPLAY` preserves `orig < carry`.
- **Snapshot version**: exact MVCC read cut returned by `Get` / `GetMany`.

## Security Limitations
This reference deployment provides **crash-fault tolerance on trusted local/private networks only**. It does **not** include TLS, client authentication, RBAC, dynamic membership, rolling epoch upgrades, or defense against a hostile local process or compromised peer.
