# Phase 12 Implementation Plan — Client SDK, Durable Sessions, CLI, Native Cluster Launcher, and Deployment Packaging

**Specification:** `FTTDB-P12-01` revision 1.0  
**Baseline:** `c3fd225` (Phase 11 `GO`, run `20261224T185535Z-7462`, 10/10 PASS, 0 races on WSL2 Linux `ext4` + `CGO_ENABLED=1`)  
**Environment observation:**
- Go toolchain: `go1.27.1` (Windows host + WSL2 Linux `ext4` at `/usr/local/go/bin/go`, `gcc 15.2.0`, `CGO_ENABLED=1`).
- Docker / Compose engine: **NOT installed** on Windows host (`where.exe docker` returned empty) or WSL2 (`which docker` returned empty). Container runtime verification (`P12-DKR-01..10` runtime parts, `P12-INT-04`, `P12-INT-05`) will be honestly reported **`BLOCKED`**, never fabricated or substituted with native execution.

## 1. Reference-to-Actual Mapping

| Spec Reference | Actual Repository Artifact |
| --- | --- |
| Public protocol DTOs | `pkg/protocol` (`protocol.go`, `rsm_dto.go`, `read_v2_dto.go`) |
| Public Go SDK | `pkg/client` (new — pure exported types, wraps `internal/model`, `internal/config`, `internal/rsmclient`, `internal/clientsession`, `internal/readsvc`, `internal/txncodec` without exposing `internal/*` in signatures) |
| Node daemon | `cmd/verityd` (add narrow passive `verityd health --addr <host:port|url> [--timeout-ms N] [--ready] [--json]` helper for shell-free container healthchecks) |
| Automation & human CLI | `cmd/verityctl` (thin wrapper over `pkg/client`; promotes top-level `txn`, `put`, `delete`, `add`, `transfer`, `get`, `get-many`, `status`, `validate-config`, and aligns `session` / exit codes while keeping `local`, `model`, `client` working) |
| Native 3-process launcher | `cmd/veritycluster` + `internal/clusterctl` (versioned cluster plan, crash-aware `init [--resume]`, foreground `up [--wait]`, local IPC control socket, `status`, `leader`, `stop-node`, `start-node`, `restart-node`, `kill-node`, `down`, `config check`; `partition`/`heal`/`demo` remain Phase 13 or explicitly documented) |
| Durable session file | `internal/clientsession` (`VDBCLI08`, stable `session.lock`, atomic `session.bin` replacement — reused directly, zero duplicate session store) |
| Read consistency API | `POST /v2/read` (`LINEARIZABLE` default, `AT_VERSION`, `LOCAL`) + `POST /v1/read` (`LOCAL`/`HISTORICAL` legacy subset) |
| Write API | `POST /v1/transactions` (`TERMINAL`: `ACCEPTED_NEW` / `ACCEPTED_REPLAY` / `IDENTITY_REFUSED`, `NOT_ADMITTED`, `UNKNOWN`) |
| Health / status endpoints | `GET /health/live`, `GET /health/transport-ready`, `GET /health/ready`, `GET /v1/status` |
| Deployment packaging | `Dockerfile`, `.dockerignore`, `docker-compose.yml`, `configs/cluster.compose.example.json` |
| External SDK example | `examples/sdk_quickstart/` (standalone `go.mod` importing only `veritydb/pkg/client`) |
| Docs & quickstarts | `docs/spec/client-and-packaging.md`, `docs/guides/{native-quickstart,compose-quickstart,cli-reference,troubleshooting}.md` |

## 2. Work Packages & Gates

- **WP-A (Contracts & Public SDK Core):** Freeze `pkg/client` exported types (`ClientID`, `ClusterID`, `Fingerprint`, `ClusterConfig`, `CommandBuilder`, `Command`, `NewTransferCommand`, `Client`, `TxnOutcome`, `ReadResult`, typed errors). Enforce deep byte ownership, strict JSON/response/correlation checks, endpoint allowlist, disabled redirects, no proxy leakage, borrowed transport ownership, and idempotent `Close()`. Update `protocol.PhaseIdentifier` to `"phase-12"` and `BuildVersion` to `"0.12.0-dist"`.
- **WP-B (Durable Sessions, Discovery & Retry Scheduler):** Wrap `internal/clientsession.Store` directly in `pkg/client.Session` with deterministic endpoint discovery cache, cooldowns, bounded parallel status probe, Phase 12 default policy (`750ms` attempt, `10s` total, `25ms..500ms` backoff + jitter, `16` max attempts), strict ambiguity preservation (`UNKNOWN` survives later `NOT_ADMITTED` or protocol errors), and `ErrResultPersistFailed` separation. Implement `Get` / `GetMany` across `LINEARIZABLE`, `AT_VERSION`, and `LOCAL` with strict mode/min/exact validation.
- **WP-C (CLI & `verityd health`):** Update `cmd/verityctl` to wrap `pkg/client`, emit single complete JSON documents to `--json` stdout, separate stderr, enforce Phase 12 exit codes (`0,2,3,4,5,6,7,8,9`), preserve `--stateless --client-id --sequence`, and support binary/base64 keys/values and strict `--at-version`/`--min-version` presence checks. Add `verityd health` for passive shell-free healthchecks.
- **WP-D (Cluster Plan, Crash-Aware Init & Native Supervisor):** Implement `internal/clusterctl` and wire `cmd/veritycluster`: versioned plan (`plan.json`), canonical UUID generation once, symlink/alias/port/overlap validation, crash-aware `init [--resume]` invoking verified genesis `raftstore.Init` + epoch-8 marker per member, workspace lock distinct from node locks, foreground `up [--wait]` spawning 3 real `verityd serve` processes via argv with OS-handle-only signaling, bounded per-node logs, authenticated local IPC control channel (Unix domain socket on Linux; loopback token-authenticated TCP socket on Windows), passive health vs real `LINEARIZABLE GetMany` functional readiness probe.
- **WP-E (Packaging, Guides & Example):** Write multi-stage `Dockerfile` (pinned `golang:1.27`, minimal runtime, non-root numeric UID/GID `65532:65532`, exec-form `ENTRYPOINT`, passive `HEALTHCHECK`), `.dockerignore`, `docker-compose.yml` (3 voters, isolated bridge network, distinct named volumes, loopback-only client ports `127.0.0.1:18001..18003:18000`, zero published peer ports, explicit `init` profile, separate `verityctl` session volume), standalone `examples/sdk_quickstart`, synthetic fixtures, and operator guides.
- **WP-F (Tests, Harness, Registry & WSL2 Verification):** Add unit, fuzz, integration, and real 3-process tests (`pkg/client/*_test.go`, `internal/clusterctl/*_test.go`, `tests/launcher_process_test.go`, updated `tests/cli_test.go`, `tests/local_cli_test.go`, `tests/snapshot_process_test.go`), `scripts/phase12/main.go`, `Makefile` (`verify-phase-12`, `verify-phase-12-container`), `docs/requirements.{json,md}`, and run full authoritative WSL2 `-race` verification.
- **WP-G (Report & Honest Gate):** Write `docs/phases/phase-12-report.md` with exact evidence paths, real native 10-trial recovery numbers, and candid **`BLOCKED`** status for Docker runtime cases until run on a Docker-enabled host.

## 3. Explicit Non-Goals & Preserved Invariants

- Do not alter `VDBAPP01` epoch `8`, `VDBRMF02`, `VDBSNP01`, `VDBRLG01`, `VDBCLI08`, or `VDBC`/`VDBRES01` bytes.
- Preserve `internal/raft` isolation (`TestP06INT11`, `TestP07INT10`).
- No MVCC pruning, session TTL/eviction, dynamic membership, rolling epoch upgrades, TLS/auth for untrusted networks, `partition`/`heal` fault controls (Phase 13), or automatic progression to Phase 13.
- Do not fabricate Docker/container runtime results or substitute native tests for container evidence.
