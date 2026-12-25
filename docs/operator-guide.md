# VerityDB Operator Guide

Operational procedures are grounded strictly in the implemented release binaries (`verityd`, `verityctl`, `veritycluster`) and preserve all consensus, durability, and identity invariants.

## Detailed Procedures

- **Native 3-process quickstart & lifecycle:** [docs/guides/native-quickstart.md](guides/native-quickstart.md)
- **Docker Compose quickstart (runtime currently `BLOCKED` without Docker):** [docs/guides/compose-quickstart.md](guides/compose-quickstart.md)
- **Incident runbooks (8 failure classes):** [docs/guides/runbooks.md](guides/runbooks.md) — covers normal startup/restart, failed member catch-up, isolated minority leader, quorum loss, unknown client outcomes / conflict / gap, corrupt client session, corrupt selected server storage, and slow application / compaction quota / telemetry saturation.
- **Observability & bounded `/metrics`:** [docs/spec/observability-and-faults.md](spec/observability-and-faults.md) — optional loopback-only listener enabled via `verityd serve --metrics-addr 127.0.0.1:<port> --obs-mode sampled|detailed --obs-dir <dir>` (disabled by default; zero `pprof`, `expvar`, or fault routes).

## Non-Negotiable Safety Rules for Operators

1. Never delete or manually edit `identity.bin`, `hardstate.bin`, `raft-manifest.bin`, selected logs/snapshots, or `VDBCLI08` session files to "unstick" a node or client.
2. Never start `veritycluster init` against an existing populated cluster directory expecting repair; normal restart uses `up` / `start-node` with original data directories.
3. Never treat a live PID, `status` role, or passive `/health/ready` probe as quorum proof; use a real `LINEARIZABLE` read or write.
4. Ordinary `down` preserves all persistent directories/volumes and signals only verified owned child handles.
