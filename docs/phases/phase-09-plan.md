# VerityDB Phase 09 Plan — Distributed Read Consistency (`FTTDB-P09-01` rev 1.0)

## 1. Predecessor Baseline Inventory (Clean Commit `d3edc2b`)
- **Module / Toolchain:** `module veritydb`, `go 1.27.1`, zero external dependencies (stdlib only).
- **Verified Phase 08 Gate:** Authoritative WSL2 Linux `ext4` run `20261223T150016Z-675` on `af9453a` (`GO`, `16/16` checks `PASS`, `0` data races).
- **Compatibility Preserved:**
  - `VDBAPP01` semantics epoch: **`8`** (`raftstore.AppSemanticsEpoch8`, `protocol.SemanticsEpoch8`).
  - `VDBSTA08` combined state export (`internal/session/export.go`).
  - `VDBRES01` 90-byte canonical accepted result (`internal/session/result.go`).
  - `VDBCLI08` durable client session file (`internal/clientsession/file.go`).
  - Raft log entry framing (`wire.EntryKindNoop = 1`, empty payload, 24B header + 4B CRC32C = 28B record overhead).
- **Exact Existing Interfaces Reused:**
  - `internal/raft/types.go`, `engine.go`, `node.go`: single-owner `Engine` (`leaderAdmissionReadyLocked()`, `AckCommitWithResult`, `stepDownLocked`, `Shutdown`, `sendAppendToPeersLocked`).
  - `internal/statemachine/machine.go`: `PublishedState`, `Snapshot()`, `AcquireLatest()`, `AcquireAt(version)`, `ExportCombinedAt(boundary)`, `Metrics()`, `FatalErr()`.
  - `internal/storage/mvcc/view.go`: immutable `ReadView` (`GetMany(keys)` preserving duplicates and order, `Version()`, `RetentionFloor()`).
  - `internal/server/rsm_api.go`, `client_api.go`, `runtime.go`, `consensus.go`: dual-listener runtime, strict body reader, `handleReplicatedRead` (`/v1/read` legacy adapter).
  - `internal/rsmclient/client.go`: zero-proxy, no-redirect, strict JSON client with cluster/node pinning.
  - `cmd/verityctl/client.go`: CLI client adapter.
  - `internal/testkit/raftfix/cmd/verityraftfixd/main.go`: isolated `-rsm` crash/pause test fixture.

## 2. Dependency Graph & Package Layout
- `pkg/protocol/read_v2_dto.go` (strict `POST /v2/read` request/response DTOs, `ReadModeATVersion`, `ReadV2Request`, `ReadV2Response`, `BarrierAuthDTO`).
- `internal/raft/{types.go,engine.go,node.go}` (internal `ProposeReadBarrier`, `ReadBarrierToken`, `ReadBarrierResult`, transient `barrierWaiter` registry, exact authorization in `AckCommitWithResult`, cancellation on `stepDownLocked`/`Shutdown`/`consumerFailed`, no-op payload safety).
- `internal/readsvc/{spec.go,notifier.go,service.go}` (request validation, `VersionNotifier` broadcast channel, bounded admission/worker/memory budgets, `LINEARIZABLE` / `AT_VERSION` / `LOCAL` execution, pause hooks for whitebox/process tests).
- `internal/server/{client_api.go,consensus.go,read_v2_api.go,runtime.go}` (mounts `POST /v2/read` while keeping `POST /v1/read` Phase 07/08 contract intact; updates `/v1/status` and `/health/ready` truthfully).
- `internal/rsmclient/read_v2.go` (`GetMany`, `GetAtVersion`, `GetLocal` with strict validation and single-deadline retry across configured endpoints).
- `cmd/verityctl/client.go` (`client read-v2` preserving `client read`).
- `internal/testkit/readoracle/{oracle.go,checker.go}` (independent prefix oracle + bounded client-history linearizability checker with `INCONCLUSIVE` on budget exhaustion + negative controls).
- `internal/testkit/raftsim/read_sim_test.go` (deterministic schedule tests for barrier, lag, role-change, and recovery races).
- `tests/{read_process_test.go,read_bench_test.go}` (real 3-process experiments `P09-INT-01..09`, `P09-REC-01..04`, benchmarks).
- `scripts/phase09/main.go` & `Makefile` (`verify-phase-09`, `verify-read-processes`).

## 3. Architectural Decisions
- **ADR-051:** Reuse `wire.EntryKindNoop` for per-read barriers (epoch `8` unchanged).
- **ADR-052:** Exact barrier cutoff `B` even when backing root has advanced to `C > B`.
- **ADR-053:** Conservative `min_version` passive waiting (no barrier chase loop).
- **ADR-054:** Conservative role-change authorization policy (cancel before auth; allow pinned view after auth).
- **ADR-055:** Versioned `POST /v2/read` (default `LINEARIZABLE`) + preserved `POST /v1/read` compatibility adapter.
- **ADR-056:** Bounded resource limits, `VersionNotifier`, and bounded linearizability checker (`INCONCLUSIVE` on exhaustion).

## 4. Ordered Implementation Slices
1. Plan, ADRs, and baseline confirmation.
2. `pkg/protocol/read_v2_dto.go` + `internal/readsvc/{spec.go,notifier.go}` + unit/fuzz tests.
3. `internal/raft` read-barrier admission & terminal authorization + `P09-BAR-*` tests.
4. `internal/readsvc/service.go` + `internal/server` + `internal/rsmclient` + `cmd/verityctl` + `P09-API-*`, `P09-VIEW-*`, `P09-LIFE-*` tests.
5. `internal/testkit/readoracle` + `internal/testkit/raftsim/read_sim_test.go` + negative controls + `P09-REC-05..09`.
6. `tests/read_process_test.go` + `tests/read_bench_test.go` + `verityraftfixd` hooks.
7. `scripts/phase09/main.go`, `Makefile`, `docs/spec/read-consistency.md`, `docs/architecture.md` (3 diagrams), `docs/requirements.{json,md}` (`phase: "09"`).
8. Direct adversarial audit, commit on `main`, authoritative WSL2 Linux `ext4` + `CGO_ENABLED=1` `-race` verification, artifact copy, and `docs/phases/phase-09-report.md`.
