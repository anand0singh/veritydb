# VerityDB Protocol Reference

This hub links the normative wire, command, HTTP, and error contracts implemented by VerityDB (`phase-14`, `0.14.0-rc`, candidate `0.1.0-rc.1`). Release binaries expose no unrestricted fault routes.

## Normative Specifications

- **Peer wire envelope (`VDBRPC01`):** [docs/spec/peer-protocol.md](spec/peer-protocol.md) — magic, fixed header, endianness, RPC method/entry tags, cluster/member/attempt correlation, conflict hints, snapshot chunk framing, and digest domains.
- **Canonical command format (`VDBC`):** [docs/spec/command-format.md](spec/command-format.md) — assertion and mutation tags, big-endian signed 64-bit integer encoding, duplicate-key rejection, and size limits.
- **Client HTTP API (`/v1/transactions`, `/v1/read`, `/v1/status`, `/health/*`):** [docs/spec/client-api.md](spec/client-api.md) — strict JSON rules (decimal string uint64/int64, base64, unknown/duplicate key refusal), consistency metadata, and passive health contract.
- **Read consistency & barriers:** [docs/spec/read-consistency.md](spec/read-consistency.md) — `LINEARIZABLE` fresh logged no-op barrier, explicit `LOCAL`, exact `AT_VERSION` (including `0`), and `min_version`.
- **Sessions & immutable result (`VDBRES01`):** [docs/spec/client-sessions.md](spec/client-sessions.md) — `ACCEPTED_NEW`, `ACCEPTED_REPLAY`, `REQUEST_ID_CONFLICT`, `SEQUENCE_GAP`, `original_version` vs `carrying_entry_index`.
- **Error taxonomy & configuration:** [docs/spec/errors.md](spec/errors.md), [docs/spec/configuration.md](spec/configuration.md).
- **Observability (`/metrics` & NDJSON):** [docs/spec/observability-and-faults.md](spec/observability-and-faults.md) — optional loopback-only exposition, finite enum labels, redaction, and fault isolation.

## Compatibility Summary

| Artifact | Current Identifier | Rule |
| --- | --- | --- |
| Application semantics | `VDBAPP01` epoch `8` | Phase 07 unmarked/epoch-0 directories refused on `serve` |
| Wire protocol | `VDBRPC01` | Strict magic/version/cluster check; unknown fields rejected |
| Accepted outcome | `VDBRES01` (90 bytes) | Immutable across replays, snapshots, and compaction |
| Client identity | `VDBCLI08` | Exclusive OS lock, cluster-bound, no silent reset |
| Packaging version | `0.1.0-rc.1` (`phase-14`) | Distinct from wire and storage epoch numbers |
