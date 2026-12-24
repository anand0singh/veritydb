# Docker Compose Quickstart

> **Verification Status:** In the development environment used for Phase 12 (`FTTDB-P12-01`), Docker Engine is **not installed** on the Windows host or WSL2 guest. All container runtime cases are therefore marked **`BLOCKED`** until executed on a host with Docker Engine + Compose v2.

## Prerequisites
- Docker Engine with Compose v2 plugin and local Linux volume backing.
- Build and run from the repository root (paths containing spaces are supported when quoted).

## Workflow

```bash
# 1. Validate static Compose configuration
docker compose config

# 2. Build the pinned multi-stage non-root image
docker compose build

# 3. Explicitly initialize each independent voter volume once
docker compose --profile init run --rm --no-deps init-node1
docker compose --profile init run --rm --no-deps init-node2
docker compose --profile init run --rm --no-deps init-node3

# 4. Start the 3 voters (peer ports 17000 remain internal to veritynet; client ports bind 127.0.0.1:18001..18003)
docker compose up -d node1 node2 node3

# 5. Run CLI commands inside the isolated network using the durable client_sessions volume
docker compose --profile cli run --rm cli session init --dir /var/lib/veritydb-sessions/c1 --config /etc/veritydb/cluster.json --json
docker compose --profile cli run --rm cli transfer --config /etc/veritydb/cluster.json --session /var/lib/veritydb-sessions/c1 --src acct:A --dst acct:B --amount 125 --json
docker compose --profile cli run --rm cli get-many --config /etc/veritydb/cluster.json --key acct:A --key acct:B --json

# 6. Stop containers without deleting named volumes
docker compose down
```

Never pass `-v` unless deliberately destroying a disposable project's volumes. Do not run global `docker volume prune`.
