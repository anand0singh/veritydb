# VerityDB

VerityDB is a crash-recoverable, stdlib-only Go three-voter Raft transactional key-value database implementing durable consensus ordering, atomic multi-key assertions and checked 64-bit arithmetic, immutable MVCC version histories, replicated client-session deduplication with immutable original results, fresh logged-barrier linearizable reads, canonical recovery snapshots, physical log-prefix compaction, a durable Go client SDK, native process supervision, and Compose deployment packaging.

> **Release Candidate Status (`0.1.0-rc.1`, runtime baseline `2c89920`, Go `1.27.1`, zero external dependencies):**
> - **Native Linux `ext4` (`linux/amd64`, `CGO_ENABLED=1`):** **`GO`** — Phase 14 campaign `20261225T003209Z-506` passed `33/33` native checks (`0` failures, `0` data races, `0` panics across `41,562,135` fuzz executions, `87/87` artifacts SHA-256 verified).
> - **Container Runtime (`docker` / Compose v2):** **`BLOCKED`** — Docker Engine is unavailable on the development Windows host and WSL2 guest; `Dockerfile` and `docker-compose.yml` are provided but unexecuted at runtime.
> - **Complete-Distribution Gate (`FTTDB-P15-01`):** **`NO-GO`** until the container runtime checks pass on a Docker-enabled host.
> - **License:** No license file is currently assigned in this repository; redistribution terms require explicit authorization from the repository owner.
> - **Scope:** Trusted local/private networks only; crash/recovery and unreliable communication among 3 non-Byzantine voters. Not SQL, not multi-region, no TLS/auth/RBAC, no dynamic membership, no regulated financial certification.

## Conceptual Architecture

```text
  Client SDK / verityctl (durable VDBCLI08 session: PENDING -> RESULT_READY -> ack)
           |
           v  HTTP/JSON (127.0.0.1 client listener; /v1/transactions, /v1/read, /health/ready)
  +------------------------------------------------------------------------+
  |  verityd serve  (node-1 | node-2 | node-3)                             |
  |  Single Raft Owner -> Durable HardState & Selected Log (VDBRMF02)      |
  |         |                                     ^                        |
  |         v  committed-only consecutive stream  |  VDBRPC01 peer HTTP    |
  |  Immutable MVCC Root + Replicated Session Table (VDBAPP01 epoch 8)     |
  |         |                                     |                        |
  |         v  Snapshot (VDBSNP01) & Physical Log-Prefix Compaction        |
  |  Optional Loopback /metrics & Bounded NDJSON Telemetry (disabled def.) |
  +------------------------------------------------------------------------+
  Supervised locally by veritycluster (ownership lock, OS-handle lifecycle only)
```

*(Diagram is conceptual architecture, not runtime output. Detailed sequence diagrams and ownership boundaries are in [docs/architecture.md](docs/architecture.md).)*

## Native Quickstart (Linux / WSL2 / Go `1.27.1`)

```sh
# 1. Build release binaries (zero external module dependencies)
go build -trimpath -o ./bin/verityd ./cmd/verityd
go build -trimpath -o ./bin/verityctl ./cmd/verityctl
go build -trimpath -o ./bin/veritycluster ./cmd/veritycluster

# 2. Initialize a disposable epoch-8 three-voter workspace (explicit init required)
./bin/veritycluster init --workspace ./tmp-cluster --peer-base-port 17001 --client-base-port 18001 --json

# 3. Start foreground supervisor (Ctrl-C or `down` stops gracefully and preserves data)
./bin/veritycluster up --workspace ./tmp-cluster --verityd ./bin/verityd --wait --json

# 4. In a second shell, run durable transactions, strong reads, and non-destructive shutdown
./bin/verityctl status --config ./tmp-cluster/cluster.json --json
./bin/verityctl session init --dir ./tmp-sess --config ./tmp-cluster/cluster.json --json
./bin/verityctl txn --config ./tmp-cluster/cluster.json --session ./tmp-sess --file ./configs/transactions/init_accounts.example.json --json
./bin/verityctl session ack-result --dir ./tmp-sess --config ./tmp-cluster/cluster.json --json
./bin/verityctl transfer --config ./tmp-cluster/cluster.json --session ./tmp-sess --src acct:A --dst acct:B --amount 125 --json
./bin/verityctl get-many --config ./tmp-cluster/cluster.json --key acct:A --key acct:B --json
./bin/veritycluster down --workspace ./tmp-cluster --json
```

See [docs/guides/native-quickstart.md](docs/guides/native-quickstart.md) and [docs/guides/compose-quickstart.md](docs/guides/compose-quickstart.md) *(Compose runtime verification currently `BLOCKED` without Docker)*.

## Named Post-Ack Leader-Kill Demonstration

The shipped release binary includes the end-to-end post-acknowledgment leader-kill demonstration using real `verityd serve` processes and `pkg/client` (zero fault-injection routes or flags):

```sh
./bin/veritycluster demo --scenario post-ack-retry --verityd ./bin/verityd --json
```

It initializes `A=1000, B=300`, commits atomic transfer `X/1` (`125` units `A -> B`), abruptly kills the exact serving leader immediately after acknowledgment, starts an independent fresh-write probe concurrently at kill initiation, retries `X/1` over the network on the surviving majority (`ACCEPTED_REPLAY` with byte-identical `VDBRES01` and immutable `original_version = V < carry_index`), rejects a conflicting altered payload (`REQUEST_ID_CONFLICT`), verifies `A=875, B=425, sum=1300` with both mutation versions equal to `V` and historical `AT_VERSION V-1 = 1000/300`, restarts the killed member, and checks common-cut convergence.

## Key Verified Results (WSL2 Linux `ext4`, campaign `20261225T003209Z-506`, commit `2c89920`)

- **Post-ack target cohort (`20/20` valid/success, `0` timeouts/invalid):** `replay_minus_kill` min `376.2 ms`, median **`405.3 ms`**, nearest-rank p95 **`535.2 ms`**, max `538.5 ms`.
- **Separate exit-gated fresh-write cohort (`20/20` valid/success, `0` timeouts/invalid):** `fresh_minus_exit` min `349.1 ms`, median **`407.2 ms`**, nearest-rank p95 **`525.7 ms`**, max `962.2 ms` (meets nonbinding master targets: `median < 2s`, `p95 < 5s`).
- **3-node durable workloads (uninstrumented, `warmup=3s`, `measure=8s`, `0` timeouts/failures):**
  - Writes (`c=1` / `c=4` / `c=16`): **`445.2` / `555.8` / `708.5 TPS`** (median `1.90` / `6.88` / `22.24 ms`).
  - Reads (`c=4`): `LINEARIZABLE` **`1,180.1 TPS`** (median `2.87 ms`), `LOCAL` **`9,461.1 TPS`** (median `0.37 ms`), `AT_VERSION` **`9,613.6 TPS`** (median `0.37 ms`).
- **Verification scale:** `30,000` sequential oracle decisions, `200` mixed linearizability histories (`148` brute-force cross-checked), `300` Raft+RSM fault seeds (`78,699` events), `3 × 10,000` high-contention stress ops (`math/big` sum conserved), `41,562,135` fuzz execs across `18` targets (`0` crashes), `go test -race -count=1 -timeout 20m ./...` (`0` races).

## Verification Commands

```sh
gofmt -l .
go vet ./...
go test -race -count=1 -timeout 20m ./...   # Linux/CGO required for -race
go run ./scripts/phase14 --mode all         # Full Phase 14 campaign
go run ./scripts/phase15 --mode all         # Final Phase 15 audit, double-build & release check
```

*(Or use `make verify-phase-14`, `make verify-phase-15`, `make verify-phase-15-container`.)*

## Documentation Index

- **Architecture & Internals:** [docs/architecture.md](docs/architecture.md), [docs/protocol.md](docs/protocol.md), [docs/storage.md](docs/storage.md), [docs/adr/README.md](docs/adr/README.md)
- **Developer & Operator Guides:** [docs/sdk.md](docs/sdk.md), [docs/cli.md](docs/cli.md), [docs/guides/native-quickstart.md](docs/guides/native-quickstart.md), [docs/guides/compose-quickstart.md](docs/guides/compose-quickstart.md), [docs/operator-guide.md](docs/operator-guide.md)
- **Reports & Audit:** [docs/recovery-report.md](docs/recovery-report.md), [docs/benchmarks.md](docs/benchmarks.md), [docs/limitations.md](docs/limitations.md), [docs/interview-guide.md](docs/interview-guide.md), [docs/requirements.md](docs/requirements.md), [CHANGELOG.md](CHANGELOG.md)
- **Phase Reports:** [Phase 12](docs/phases/phase-12-report.md), [Phase 13](docs/phases/phase-13-report.md), [Phase 14](docs/phases/phase-14-report.md), [Phase 15](docs/phases/phase-15-report.md)
