# Phase 12 Verification Report — Client SDK, Durable Sessions, CLI, Native Cluster Launcher, and Deployment Packaging

- **Specification:** `FTTDB-P12-01` revision 1.0
- **Source revision:** `23fa62f` (`dirty_tree: false`)
- **Authoritative run ID:** `20261224T193826Z-475` (`linux/amd64`, `go1.27.1`, `CGO_ENABLED=1`, `ext4` WSL2)
- **Source tree SHA-256:** `d5c7d83bec87a242118f8f1f2307575afe7dfb9443c35a63cc401e8c145e6287`
- **Artifacts:** `artifacts/phase-12/20261224T193826Z-475/`
- **Native Gate Decision:** **`GO`** (`9/9` native checks PASS, `0` failures, `0` data races)
- **Container Runtime Gate Decision:** **`BLOCKED`** (`docker` / Compose engine not installed on Windows host or WSL2 guest)
- **Overall Phase 12 Complete-Distribution Decision:** **`NO-GO`** (per `FTTDB-P12-01` §12.2, required container runtime cases remain `BLOCKED` until executed on a Docker-enabled host via `make verify-phase-12-container`)

## 1. Delivered Components

- **Public Go SDK (`pkg/client`):** Pure exported types (`ClientID`, `ClusterID`, `Fingerprint`, `ClusterConfig`, `CommandBuilder`, `DraftCommand`, `Command`, `NewTransferCommand`, `Client`, `Session`, `TxnOutcome`, `ReadResult`, typed errors) with zero `internal/*` types in exported signatures. Verified by standalone external module `examples/sdk_quickstart/` (`go.mod` importing only `veritydb/pkg/client`).
  - Reuses `internal/model`, `internal/txncodec`, `internal/readsvc`, `internal/clientsession` (`VDBCLI08`), and `internal/config` directly (no duplicate serializers or session stores).
  - Phase 12 defaults: `750ms` attempt timeout, `10s` overall deadline, `25ms..500ms` exponential backoff with injectable jitter, `16` max attempts, term-aware route cache with cooldowns, disabled HTTP redirects, `Proxy: nil`, borrowed transport ownership, strict `Content-Type` and duplicate-key JSON checks, sticky `UNKNOWN` over later `NOT_ADMITTED` or protocol errors, and `ErrResultPersistFailed` separation.
- **Daemon Passive Health (`cmd/verityd/health.go`):** `verityd health [--addr host:port|url] [--live] [--timeout-ms N] [--json]` — shell-free passive HTTP probe (zero logged read barriers).
- **Automation-Ready CLI (`cmd/verityctl/sdk_cmds.go`, `main.go`, `session.go`):** Top-level `txn`, `put`, `delete`, `add`, `transfer`, `get`, `get-many`, `status`, `validate-config` over `pkg/client`; single-JSON `--json` stdout envelope; separate stderr; exact Phase 12 exit codes (`0`, `2`, `3`, `4`, `5`, `6`, `7`, `8`, `9`); durable `--session` (omitted identity assigned by session via `DecodeStrictTxnOrDraftFile`) and explicit `--stateless --client-id --sequence`; `--command` and `--receipt` aliases on `session`.
- **Native 3-Process Launcher (`internal/clusterctl`, `cmd/veritycluster/main.go`):** Versioned `plan.json`, single cryptographic UUID, non-symlink/alias/port validation, crash-aware `init [--resume]` invoking verified `raftstore.Init` + epoch-8 marker, distinct `workspace.lock`, foreground `up [--wait]` spawning 3 real `verityd serve` processes via argv with OS-handle-only signaling, bounded node logs (`10 MiB` cap + `.1` rotation), `lifecycle.jsonl`, authenticated local IPC (Unix socket `0600` on Linux; loopback token-authenticated TCP on Windows), passive health vs real `LINEARIZABLE GetMany` functional readiness probe.
- **Packaging & Docs:** Multi-stage `Dockerfile` (`golang:1.27-bookworm` -> `gcr.io/distroless/static-debian12:nonroot`, UID/GID `65532:65532`, exec-form entrypoint, passive `HEALTHCHECK`), `.dockerignore`, `docker-compose.yml` (3 voter services, isolated bridge network, distinct named volumes at `/var/lib/veritydb/node-{1,2,3}`, read-only config mounts, loopback-only client ports `127.0.0.1:18001..18003:18000`, zero published peer ports, explicit `init` profile, durable `client_sessions` volume), `configs/cluster.compose.example.json` (validated via `verityd config check`), `configs/transactions/init_accounts.example.json` (big-endian int64 `1000` / `300`), `docs/guides/{native-quickstart,compose-quickstart,cli-reference}.md`, `docs/spec/client-and-packaging.md`, `docs/adr/ADR-067..070.md`, `scripts/phase12/main.go`, `Makefile` (`verify-phase-12`, `verify-phase-12-container`, `verify-launcher-processes`).
- **Protocol bump:** `pkg/protocol.PhaseIdentifier = "phase-12"`, `BuildVersion = "0.12.0-dist"`; server capabilities updated (`client-sdk-v1`, `cluster-launcher-v1`; Phase 13–15 disclosed unsupported).

## 2. Authoritative WSL2 Linux `-race` Verification Results (`20261224T193826Z-475`)

| Check | Command | Exit | Duration | Status |
| --- | --- | ---: | ---: | --- |
| `gofmt_check` | `gofmt -l .` | 0 | 0 ms | PASS |
| `go_vet` | `go vet ./...` | 0 | 726 ms | PASS |
| `go_build_all` | `go build ./...` | 0 | 2,325 ms | PASS |
| `example_sdk_build` | `go build -o /dev/null .` (`examples/sdk_quickstart`) | 0 | 575 ms | PASS |
| `test_pkg_client` | `go test -v -count=1 ./pkg/client/...` | 0 | 533 ms | PASS |
| `test_clusterctl` | `go test -v -count=1 ./internal/clusterctl/...` | 0 | 528 ms | PASS |
| `test_requirements_registry` | `go test -v -count=1 -run TestRequirementsRegistryConsistency ./internal/testkit/...` | 0 | 677 ms | PASS |
| `go_test_race_all` | `go test -race -count=1 ./...` | 0 | 156,134 ms | PASS (0 data races) |
| `test_p12_processes` | `go test -v -count=1 -run TestP12 ./tests/...` | 0 | 18,669 ms | PASS |
| `docker_compose_runtime` | `docker compose config && docker compose build` | 0 | 0 ms | **BLOCKED** (no `docker` binary) |

## 3. Key Native Runtime Evidence

- **Clean quickstart (`p12_int01_quickstart.json`):** `cluster_id`: `8a47c41e-5899-40c9-8e43-192880d89828`, binary path containing spaces, 12 passive `verityd health` probes produced zero commit-index advance (`passive_no_delta: true`), second supervisor refused under `workspace.lock`, durable `txn` init (`A=1000, B=300`), premature write before `ack-result` exited `2`, durable `transfer` (`125` A→B, `transfer_ver: "4"`), deterministic rejection exited `3`, binary empty-value `put` preserved `PRESENT` with `""`, strong `get-many` with duplicate keys returned `875/425` (total `1300`), `AT_VERSION 0` returned `NEVER_MUTATED`, graceful `down`/`up` preserved UUID and balances.
- **Post-ack leader kill & exact successor replay (`p12_int02_leader_kill_replay.json`):** Killed exact serving leader `node-1` via `veritycluster kill-node` (`5.467 ms` kill ack); surviving successor `node-3` returned **`ACCEPTED_REPLAY`** with byte-identical `VDBRES01` (`result_bytes_match: true`), immutable `original_version_T: 4`, `original_carry_index: 4`, `replay_carry_index: 6`, single strong `GetMany` confirmed `875/425` (total `1300`) and both `mutation_version: 4`; conflicting stateless replay exited `4` (`IDENTITY_REFUSED`).
- **Ten fresh-write recovery trials (`p12_int03_trials.json`):** `10/10` success (`0` failures), default `350..650 ms` election timeouts, `kill_to_fresh_write_ms`: **min `376.431 ms`**, **p50 `417.969 ms`**, **p95/max `540.297 ms`**.
  - Raw samples (ms): `376.431, 376.589, 377.162, 417.337, 417.969, 457.658, 458.598, 458.645, 510.722, 540.297`.
- **Isolation audits:** `TestP06INT11BuildGraphIsolationAndRuntimeSecurity` and `TestP07INT10BoundaryAndIsolationAudit` PASS inside `go_test_race_all`.
- **Bugs caught & fixed during Phase 12 verification:**
  1. `configs/transactions/init_accounts.example.json` initially encoded `1000`/`300` as little-endian instead of VerityDB's big-endian `EncodeInt64` (`AAAAAAAAA+g=` / `AAAAAAAAASw=`).
  2. `verityctl txn --session` initially rejected command JSON omitting `client_id`/`sequence`; added `client.DecodeStrictTxnOrDraftFile`.
  3. `TestP12INT01` previously raced `up --wait`'s barrier commit; updated `startNativeCluster` to wait for `{"event":"ready"}` via mutex-guarded `syncBuffer`.
  4. `internal/clusterctl` `Plan.Members` changed from `[3]MemberPlan` to `[]MemberPlan` and `loadWorkspaceState` switched to `ValidateStrictJSONObject` + `json.Unmarshal` for strict map decoding.
  5. `cmd/verityd/main_test.go`, `tests/cli_test.go`, `tests/local_cli_test.go`, and `tests/snapshot_process_test.go` updated for Phase 12 shipped capabilities; `tests/launcher_process_test.go` moved test ports to `24000..29500` to avoid Linux ephemeral port collisions with `TestP11INT09`.

## 4. Known Blockers & Limitations

- **BLOCKED (Container runtime gate):** Docker Engine and Compose v2 are absent in both Windows and WSL2 environments (`docker_compose_runtime.log`). Cases `P12-DKR-01..10` (runtime execution), `P12-INT-04`, and `P12-INT-05` have **not** been executed and are **not** claimed PASS. To close this gate on a Docker host, run:
  ```bash
  make verify-phase-12-container
  ```
  and execute the workflow in `docs/guides/compose-quickstart.md`.
- **Security boundary:** Trusted local/private networks only; no TLS, client authentication, RBAC, dynamic membership, rolling epoch upgrades, or hostile-peer tolerance.
- **Scope boundary:** Phase 13 (`partition`/`heal`, expanded observability/fault controls) and Phases 14–15 (stress campaign, release freeze) are not started.
