# VerityDB Phase 05 Engineering Verification Report

**Milestone:** Phase 05 — Distributed Transport and Fault-Controlled Messaging (`FTTDB-P05-01 rev 1.0`, parent `FTTDB-MASTER-01 rev 1.0`)
**Verification Run ID:** `20261216T121021Z`
**Timestamp (UTC):** `2026-12-16T12:10:21Z`
**Source Revision:** `b7e3a49e91c1adcbf010d768175e40d33f28fb7c`
**Source Digest (SHA-256):** `fab387da3c7d47be7e1b478beb5c36fc2870e11d780a2871cd674e16a0a45d66`
**Host Environment:** `go1.27.1 windows/amd64` (`CGO_ENABLED=0`, `GOTOOLCHAIN=auto`, CPU `Intel(R) Core(TM) i5-10300H CPU @ 2.50GHz`, module `veritydb`, stdlib only)
**Prior Phase Gate:** `docs/phases/phase-04-report.md` + `artifacts/phase-04/20261216T003655Z/manifest.json` (`37` non-race `PASS`; `go_test_race` `BLOCKED` on Windows `CGO_ENABLED=0`; `NO_GO`)

---

## 1. Final Gate Decision: `NO-GO`

**Decision:** **`NO-GO`** (`"final_decision": "NO_GO"` in [manifest.json](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/manifest.json)).

| Gate Dimension | Outcome | Details |
| :--- | :---: | :--- |
| Manifest Checks (`28` total) | **27 PASS / 1 BLOCKED / 0 FAIL** | All workspace unit tests (`go test -count=1 ./...`), `3x` concurrency repeat runs, `linux/amd64` vet, `linux/386` 32-bit cross-compile, package isolation audit, 4 binary builds, 3 `go test -fuzz` targets, 3 benchmark suites, deterministic simulator + oracle replay, and all 7 `TestP05INT*` multi-process suites passed. |
| Requirement Rollup (`81` IDs) | **77 PASS / 4 BLOCKED / 0 FAIL** | `NET-01`, `P05-I01..P05-I20`, and 56 of 60 verification catalog IDs passed completely. Four concurrency/ownership IDs (`P05-FRM-07`, `P05-LIF-03`, `P05-LIF-06`, `P05-LIF-08`) passed all functional and `3x` repeat tests and are marked `BLOCKED` solely because `go test -race` requires CGO. |
| Data-Race & POSIX Sign-Off | **BLOCKED (Windows)** | `go test -race -count=1 ./...` exited with `go: -race requires cgo; enable cgo by setting CGO_ENABLED=1` ([go_test_race.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_test_race.log)). Windows loopback sockets and process kill semantics do not substitute for Linux `-race` and POSIX signal (`SIGTERM`/`SIGINT`) verification. |

This `NO-GO` decision is strictly environment-driven: Linux CGO `-race` and native POSIX execution are required before clearing the Phase 05 gate for Phase 06 acceptance.

---

## 2. Architecture, Package Layout & Build-Graph Isolation Audit

Phase 05 implements a bounded, stdlib-only peer messaging substrate for static 3-node clusters while preserving clean separation between production binaries, deterministic simulation, and synthetic fault/fixture harnesses:

- **Production transport & server packages:**
  - `veritydb/internal/config` — strict static 3-member configuration validation, semantic wire ceiling validation, and operational timeouts/limits (`TransportConfig`).
  - `veritydb/internal/transport/wire` — `VDBRPC01` v1 big-endian binary envelope codec, fixed routes (`RoutePeerRPC = "/peer/v1/rpc"`, `RouteSnapshotChunk = "/peer/v1/snapshot-chunk"`), media type (`application/vnd.veritydb.peer.v1+binary`), overflow-checked `PlanAppendBatch`, response context validators, and copy-on-decode ownership.
  - `veritydb/internal/transport` — immutable `ClusterIdentity`, CSPRNG 128-bit `AttemptAllocator` with wraparound fail-closed guard, `PeerCaller` / `PeerHandler` interfaces, typed `TransportError`, and 7-tuple `ValidateCorrelatedResponse`.
  - `veritydb/internal/transport/httppeer` — HTTP/1.1 keep-alive peer client & server with TCP connection caps, control-reserve admission slots (`ControlReserveSlots`), admitted-byte caps (`MaxPeerAdmittedBytes`), snapshot slot caps (`MaxSnapshotAdmittedSlots`), strict origin-form request-URI validation, redirect/proxy blocks, and `NormalPeerHandler` (rejects consensus RPCs with `StatusUnsupportedCapability`).
  - `veritydb/internal/server` — `TransportRuntime` dual-listener supervision (`peer_addr` vs `client_addr`) and truthful `ClientHandler` endpoints (`/health/live`, `/health/transport-ready`, `/health/ready`, `/v1/status`, `/v1/transactions`, `/v1/read`).
  - `veritydb/cmd/verityd` — production daemon CLI exposing Phase 05 subcommands (`version`, `capabilities`, `config check`, `transport`).
- **Verification, simulation, and test-only packages (never linked into `verityd`):**
  - `veritydb/internal/transport/sim` — wall-clock-free priority-heap logical-clock simulator (`Simulator`), canonical JSONL trace recorder (`VDBSIM-TRACE-V1`), finite seed scenario corpus generator, and independent causal oracle (`VerifyTrace`).
  - `veritydb/internal/testkit/transportfix` & `veritydb/internal/testkit/transportfix/cmd/verityfixd` — synthetic `ScriptedHandler` (bounded at `MaxRecordedInvocations = 4096`), deterministic gates, loopback `FaultProxy`, and `verityfixd` subprocess harness (`serve` and `probe`).
  - `veritydb/tests` — multi-process subprocess & proxy integration suite (`TestP05INT*`) plus Phase 01–04 CLI/transaction suites.
  - `veritydb/scripts/phase05` — reproducible verification runner producing `manifest.json` and artifact logs.

**Build-Graph & Dependency Isolation Proof:**
- External module dependencies (`go list -m all`, [go_list_modules.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_list_modules.log)): `veritydb` only (standard library only).
- Package dependency audit (`pkg_isolation_audit`, [pkg_isolation_audit.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/pkg_isolation_audit.log)) confirms that `veritydb/cmd/verityd`, `veritydb/internal/server`, `veritydb/internal/transport`, `veritydb/internal/transport/wire`, and `veritydb/internal/transport/httppeer` have zero direct or transitive imports of `internal/storage*`, `internal/transaction`, `internal/testkit*`, or `internal/transport/sim`.

---

## 3. Wire Protocol (`VDBRPC01` v1), Sizing Arithmetic & Supported CLI Syntax

### 3.1 `VDBRPC01` v1 Framing & Max-Command Envelope Calculation

| Parameter | Value / Formula | Source / Evidence |
| :--- | :--- | :--- |
| Protocol Magic & Version | `"VDBRPC01"`, `Version = 1` | `internal/transport/wire/types.go` |
| Fixed Envelope Prefix | `HeaderSize = 52` bytes | `internal/transport/wire/types.go` |
| Variable Identity Bounds | `cluster_id`, `src`, `dst` each `1..128` B -> `MaxEnvelopeOverhead = 52 + 3 * 128 = 436` B | `EstimateEnvelopeOverhead`, `TestP05RPC06AppendBatchSizingAndMaxCommand` |
| Ordinary Frame Cap (`/peer/v1/rpc`) | `DefaultMaxOrdinaryFrameBytes = 2,097,152` B (`2 MiB`), `DefaultMaxAppendEntries = 64`, `AppendEntriesHeaderSize = 36` B, `AppendEntriesEntryHdrSize = 24` B | `DefaultOrdinaryBounds()`, `PlanAppendBatch` |
| Max Single User Command Frame | `436 + 36 + 24 + 1,048,576 = 1,049,072` B (`<= 2,097,152` B) | Verified end-to-end by `TestP05RPC06AppendBatchSizingAndMaxCommand` (two max commands rejected) |
| Snapshot Frame Cap (`/peer/v1/snapshot-chunk`) | `DefaultMaxSnapshotChunkBytes = 4,194,304` B (`4 MiB`), `InstallSnapshotHeaderSize = 128` B, `DefaultMaxSnapshotFrameBytes = 4,198,400` B, `DefaultMaxDeclaredImageBytes = 16 GiB` | `DefaultSnapshotBounds()`, `TestP05RPC08SnapshotChunkBoundariesAndDigest` |
| Control Reserve Packet Ceiling | `SmallControlMaxFrameBytes = 4096` | `internal/transport/httppeer` (`TestP05LIF07SaturationControlReserveAndIsolation`) |
| 32-Bit Arithmetic Safety | Overflow checks evaluated in `uint64` before `int` conversion; negative/zero bounds fail closed | `PlanAppendBatch`, `EncodeFrame`, [go_build_linux_386.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_build_linux_386.log) (`PASS`) |

### 3.2 Supported CLI Syntax

**Production Binary (`verityd`):**
```text
verityd version [--json]
verityd capabilities [--json]
verityd config check --file <path> [--node <id>] [--json]
verityd transport -config <path> -node <id> [-json] [-stop-on-stdin-eof]
```
- Full-node subcommands (`serve`, `start`, `status`) exit `1` with `ERR_NOT_IMPLEMENTED`.
- `verityd capabilities --json` ([smoke_verityd_capabilities.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/smoke_verityd_capabilities.log)) reports `"component":"verityd"`, `"phase":"phase-05"`, `"version":"0.5.0-transport"`, `"supported_commands":["version","capabilities","config check","transport (transport-only)"]`, and marks `raft-consensus (Phase 06)` through `cluster-launcher (Phase 12)` unsupported.
- `verityd config check --file configs/cluster.local.example.json --node node-1 --json` ([smoke_verityd_config_check.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/smoke_verityd_config_check.log)) outputs `"nonmutating":true`, `"status":"valid_static_config"`.

**Test-Only Fixture Binary (`verityfixd`, isolated under `internal/testkit/transportfix/cmd/verityfixd`):**
```text
verityfixd serve -config <path> -node <id> [-mode fixture|normal] [-control-stdin]
verityfixd probe -config <path> -node <id> -target <peer_id> [-challenge <str>] [-timeout-ms <ms>]
```

---

## 4. Verification Execution Summary (`20261216T121021Z`)

### 4.1 Runner Check Results (`27 PASS`, `1 BLOCKED`, `0 FAIL`)

| Check | Status | Duration | Command | Evidence Path |
| :--- | :---: | ---: | :--- | :--- |
| `go_version` | PASS | 49 ms | `go version` | [go_version.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_version.log) |
| `go_env` | PASS | 54 ms | `go env GOOS GOARCH CGO_ENABLED GOTOOLCHAIN` | [go_env.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_env.log) |
| `go_list_packages` | PASS | 630 ms | `go list ./...` | [go_list_packages.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_list_packages.log) |
| `go_list_modules` | PASS | 55 ms | `go list -m all` | [go_list_modules.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_list_modules.log) |
| `gofmt_check` | PASS | 98 ms | `gofmt -l .` | [gofmt_check.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/gofmt_check.log) |
| `go_vet` | PASS | 678 ms | `go vet ./...` | [go_vet.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_vet.log) |
| `go_vet_linux_amd64` | PASS | 679 ms | `GOOS=linux GOARCH=amd64 go vet ./...` | [go_vet_linux_amd64.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_vet_linux_amd64.log) |
| `go_build_linux_386` | PASS | 1,850 ms | `GOOS=linux GOARCH=386 go build ./...` | [go_build_linux_386.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_build_linux_386.log) |
| `pkg_isolation_audit` | PASS | 467 ms | `go list -f {{.ImportPath}} {{.Deps}} ./cmd/verityd ./internal/server ./internal/transport ./internal/transport/wire ./internal/transport/httppeer` | [pkg_isolation_audit.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/pkg_isolation_audit.log) |
| `build_verityd` | PASS | 1,107 ms | `go build ./cmd/verityd` | [build_verityd.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/build_verityd.log) |
| `build_verityctl` | PASS | 1,132 ms | `go build ./cmd/verityctl` | [build_verityctl.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/build_verityctl.log) |
| `build_veritycluster` | PASS | 1,078 ms | `go build ./cmd/veritycluster` | [build_veritycluster.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/build_veritycluster.log) |
| `build_verityfixd` | PASS | 1,135 ms | `go build ./internal/testkit/transportfix/cmd/verityfixd` | [build_verityfixd.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/build_verityfixd.log) |
| `smoke_verityd_capabilities` | PASS | 87 ms | `verityd capabilities --json` | [smoke_verityd_capabilities.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/smoke_verityd_capabilities.log) |
| `smoke_verityd_config_check` | PASS | 16 ms | `verityd config check --file configs\cluster.local.example.json --node node-1 --json` | [smoke_verityd_config_check.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/smoke_verityd_config_check.log) |
| `go_test_all` | PASS | 126,512 ms | `go test -count=1 ./...` | [go_test_all.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_test_all.log) |
| `go_test_sim` | PASS | 1,269 ms | `go test -v -count=1 ./internal/transport/sim` | [go_test_sim.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_test_sim.log) |
| `go_test_p05_processes` | PASS | 74,674 ms | `go test -v -count=1 ./tests -run TestP05INT` | [go_test_p05_processes.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_test_p05_processes.log) |
| `go_test_repeat_p05` | PASS | 7,248 ms | `go test -count=3 ./internal/config ./internal/transport ./internal/transport/wire ./internal/transport/httppeer ./internal/transport/sim ./internal/server` | [go_test_repeat_p05.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_test_repeat_p05.log) |
| `go_test_race` | **BLOCKED** | 55 ms | `go test -race -count=1 ./...` | [go_test_race.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_test_race.log) |
| `go_test_cover_p05` | PASS | 3,975 ms | `go test -coverprofile=... ./internal/transport ./internal/transport/wire ./internal/transport/httppeer ./internal/transport/sim ./internal/server` | [go_test_cover_p05.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_test_cover_p05.log) |
| `go_tool_cover_func` | PASS | 286 ms | `go tool cover -func=coverage.out` | [go_tool_cover_func.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_tool_cover_func.log) |
| `go_fuzz_decode_envelope` | PASS | 4,736 ms | `go test -run=^$ -fuzz=^FuzzDecodeEnvelope$ -fuzztime=3s ./internal/transport/wire` | [go_fuzz_decode_envelope.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_fuzz_decode_envelope.log) |
| `go_fuzz_decode_method` | PASS | 5,432 ms | `go test -run=^$ -fuzz=^FuzzDecodeMethod$ -fuzztime=3s ./internal/transport/wire` | [go_fuzz_decode_method.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_fuzz_decode_method.log) |
| `go_fuzz_validate_response` | PASS | 4,554 ms | `go test -run=^$ -fuzz=^FuzzValidateResponse$ -fuzztime=3s ./internal/transport/wire` | [go_fuzz_validate_response.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_fuzz_validate_response.log) |
| `go_bench_p05_wire` | PASS | 3,251 ms | `go test -run=^$ -bench=^BenchmarkWireCodec$ -benchmem -benchtime=250ms ./internal/transport/wire` | [go_bench_p05_wire.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_bench_p05_wire.log) |
| `go_bench_p05_sim` | PASS | 1,638 ms | `go test -run=^$ -bench=^BenchmarkSimSixProbes$ -benchmem -benchtime=250ms ./internal/transport/sim` | [go_bench_p05_sim.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_bench_p05_sim.log) |
| `go_bench_p05_httppeer` | PASS | 4,254 ms | `go test -run=^$ -bench=^BenchmarkHTTPPeerTransport$ -benchmem -benchtime=250ms ./internal/transport/httppeer` | [go_bench_p05_httppeer.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_bench_p05_httppeer.log) |

### 4.2 Statement Coverage & Fuzzing Telemetry

| Package | Statement Coverage | Notes |
| :--- | :---: | :--- |
| `veritydb/internal/transport` | `53.6%` | [go_test_cover_p05.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_test_cover_p05.log) |
| `veritydb/internal/transport/wire` | `71.7%` | [go_test_cover_p05.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_test_cover_p05.log) |
| `veritydb/internal/transport/httppeer` | `74.3%` | [go_test_cover_p05.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_test_cover_p05.log) |
| `veritydb/internal/transport/sim` | `78.1%` | [go_test_cover_p05.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_test_cover_p05.log) |
| `veritydb/internal/server` | `77.0%` | [go_test_cover_p05.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_test_cover_p05.log) |
| **Combined Phase 05 Packages (`total`)** | **`73.9%`** | [go_tool_cover_func.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_tool_cover_func.log) |

Fuzz targets (`8` workers, `3s` fuzz time):
- `FuzzDecodeEnvelope`: `284,913` executions (`94,653/sec`), `33` baseline -> `41` interesting inputs (`PASS`, `4.022s`).
- `FuzzDecodeMethod`: `310,551` executions (`103,424/sec`), `24` baseline -> `40` interesting inputs (`PASS`, `4.713s`).
- `FuzzValidateResponse`: `220,274` executions (`73,338/sec`), `8` baseline -> `8` interesting inputs (`PASS`, `3.807s`).

---

## 5. Resource Limits, Saturation & Benchmark Baseline (`P05-INT-09`)

### 5.1 Default Reference Resource Budget (`manifest.json -> resource_observations`)

| Parameter | Default Value |
| :--- | ---: |
| `attempt_timeout_ms` | `250` ms |
| `handler_budget_ms` | `200` ms |
| `snapshot_attempt_budget_ms` | `5000` ms |
| `max_inflight_per_peer` | `4` |
| `max_admitted_peer_requests` | `16` |
| `control_reserve_slots` | `4` |
| `max_admitted_client_requests` | `8` |
| `max_peer_connections` | `32` |
| `max_client_connections` | `32` |
| `max_snapshot_admitted_slots` | `2` |
| `max_peer_admitted_bytes` | `33,554,432` B (`32 MiB`) |
| `max_ordinary_frame_bytes` | `2,097,152` B (`2 MiB`) |
| `max_snapshot_frame_bytes` | `4,198,400` B |
| `max_append_entries` | `64` |
| `max_identity_bytes` | `128` B |

Under `TestP05INT09SaturationAndResourcePeaks` (verified `PASS` in both `go_test_all.log` and standalone `go test -v -count=1 ./internal/transport/httppeer -run TestP05INT09` in `0.01s`), saturating an 8-slot pool (`MaxAdmittedPeerRequests = 8`, `ControlReserveSlots = 2`, `MaxInflightPerPeer = 4`, `MaxPeerConnections = 16`) produced bounded `ErrOverloaded` rejections (`>= 2`), maintained `PeakInflightIn <= 8` and `PeakAdmittedBytes <= MaxPeerAdmittedBytes`, and quiesced cleanly with `InflightIncoming == 0`, `InflightOutgoing == 0`, and `AdmittedBytes == 0`.

### 5.2 Measured Benchmarks (`Intel(R) Core(TM) i5-10300H CPU @ 2.50GHz`, `GOMAXPROCS=8`, `-benchtime=250ms`)

| Suite / Benchmark | Iterations | Latency (`ns/op`) | Allocated (`B/op`) | Allocs/op | Source Log |
| :--- | ---: | ---: | ---: | ---: | :--- |
| `BenchmarkWireCodec/ProbeEncodeDecode-8` | 553,330 | 459.2 | 328 | 9 | [go_bench_p05_wire.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_bench_p05_wire.log) |
| `BenchmarkWireCodec/RequestVoteEncodeDecode-8` | 821,850 | 612.4 | 232 | 8 | [go_bench_p05_wire.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_bench_p05_wire.log) |
| `BenchmarkWireCodec/Append10EntriesEncodeDecode-8` | 29,148 | 12,109 | 22,288 | 119 | [go_bench_p05_wire.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_bench_p05_wire.log) |
| `BenchmarkWireCodec/Snapshot1MiBEncodeDecode-8` | 54 | 6,178,443 | 4,219,188 | 12 | [go_bench_p05_wire.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_bench_p05_wire.log) |
| `BenchmarkSimSixProbes-8` | 3,206 | 83,807 | 76,626 | 568 | [go_bench_p05_sim.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_bench_p05_sim.log) |
| `BenchmarkHTTPPeerTransport/ProbeReused_c1-8` | 2,289 | 115,249 | 11,102 | 145 | [go_bench_p05_httppeer.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_bench_p05_httppeer.log) |
| `BenchmarkHTTPPeerTransport/ProbeReused_c2-8` | 4,366 | 64,944 | 11,241 | 144 | [go_bench_p05_httppeer.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_bench_p05_httppeer.log) |
| `BenchmarkHTTPPeerTransport/ProbeReused_c4-8` | 8,584 | 37,285 | 11,066 | 145 | [go_bench_p05_httppeer.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_bench_p05_httppeer.log) |
| `BenchmarkHTTPPeerTransport/AppendUnsupportedReused_10Entries-8` | 2,608 | 125,524 | 22,429 | 251 | [go_bench_p05_httppeer.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_bench_p05_httppeer.log) |
| `BenchmarkHTTPPeerTransport/SnapshotFixture_1MiBChunk-8` | 36 | 7,028,622 | 8,650,996 | 208 | [go_bench_p05_httppeer.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_bench_p05_httppeer.log) |

---

## 6. Deterministic Simulator & Causal Oracle Summary (`P05-SIM-*`)

All 13 simulator tests plus 12 independent `VerifyTrace` negative rejection subtests passed ([go_test_sim.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_test_sim.log), `0.564s`, and repeated `3x` in `go_test_repeat_p05.log`):
- Covers `P05-SIM-01..12`, cancel-ordering variants (`TestP05LIF06SimulatorCancelOrderingVariants`), and released-packet link inflight accounting (`TestP05SIM13ReleaseHeldLinkInflightAccounting`).
- `VerifyTrace` independently rejects: `decreasing_tick`, `unknown_endpoint`, `duplicate_completion`, `handler_on_dropped_delivery`, `mismatched_attempt_valid_resp`, `missing_parent`, `double_release_held`, `handler_on_malformed_frame`, `fabricated_ok_without_resp_delivery`, `handler_on_stopped_node`, `exceeds_max_pending`, and `exceeds_max_held_bytes`.
- **Canonical Artifact Replay (`seed-1007`):**
  - Trace Artifact: [scenario_seed1007_trace.jsonl](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/scenario_seed1007_trace.jsonl) (`71` JSONL trace events, `step_limit: 10000`)
  - Recorded & Verified SHA-256 Digest: `5a807cc6fc024916bc4fa879ceedd422682f6dc3f58fb09c5c323028844c1902` (`replay_match: true`)

---

## 7. Real Subprocess & Fault-Proxy Integration (`P05-INT-01..08`)

All 7 multi-process integration tests passed in `73.478s` ([go_test_p05_processes.log](file:///d:/projects/pyscript/artifacts/phase-05/20261216T121021Z/go_test_p05_processes.log)):

1. `TestP05INT01And02And03RealProcessLifecycleAndProbes/normal_verityd_3nodes_missing_kill_restart` (`12.51s`) — 3-node normal `verityd transport` startup, missing peer handling, process kill + restart with fresh 128-bit instance token, bidirectional probes.
2. `TestP05INT01And02And03RealProcessLifecycleAndProbes/fixture_verityfixd_3nodes_all_rpc_schemas_and_bidirectional` (`9.08s`) — 3-node `verityfixd serve --mode fixture --control-stdin` exchanging all RPC schemas (`Probe`, `RequestVote`, `AppendEntries`, `InstallSnapshot`).
3. `TestP05INT04RealDirectionalFaultAndStalledResponse` (`4.75s`) — asymmetric directional drop and stalled-response `FaultProxy` behavior marking `DeliveryUncertain=true`.
4. `TestP05INT05CrossClusterAndMismatchedResponseProcess` (`10.63s`) — cross-cluster frame rejection and response mismatch handling across live OS processes.
5. `TestP05INT06GracefulShutdownUnderLoadAndCleanup` (`10.70s`) — shutdown under concurrent inflight traffic cleanly bounds exit latency and releases resources.
6. `TestP05INT07TruthfulClientAPIAndBuildGraphIsolation` (`8.36s`) — `/health/*`, `/v1/status`, `/v1/transactions` (`501`/`400`), `/v1/read` (`501`/`400`), plus build-graph isolation enforcement.
7. `TestP05INT08Phase04LocalStatePreservation` (`11.37s`) — verifies existing Phase 04 `verityctl` / local storage suites and cluster configs remain completely intact.

---

## 8. Traceability Matrix (All `81` IDs)

### 8.1 Parent & Invariant Requirements (`NET-01`, `P05-I01..P05-I20`)

| ID | Status | Primary Tests | Evidence Logs |
| :--- | :---: | :--- | :--- |
| `NET-01` | PASS | `TestP05INT01And02And03RealProcessLifecycleAndProbes`, `TestP05SIM02AndFRM10NoFaultSixProbesAndWireParity`, `TestP05INT07TruthfulClientAPIAndBuildGraphIsolation` | `go_test_all.log` |
| `P05-I01` | PASS | `TestP05CFG05ClusterMismatchAndUnknownSource`, `TestP05INT05CrossClusterAndMismatchedResponseProcess` | `go_test_all.log` |
| `P05-I02` | PASS | `TestP05CFG04UnknownTargetAndSelfCallExclusion`, `TestP05CFG04HTTPDialerZeroOnSelfAndUnknown`, `TestP05CFG07RedirectAndProxyConfinement` | `go_test_all.log` |
| `P05-I03` | PASS | `TestP05FRM01IndependentGoldenFrames`, `TestP05FRM02TruncationAndTrailingBytes`, `TestP05FRM03InvalidMagicDirectionStatusReserved` | `go_test_all.log` |
| `P05-I04` | PASS | `TestP05FRM04LengthArithmeticOverflow`, `TestP05FRM08CanonicalCommandBoundaryAndNoop`, `TestP05RPC08SnapshotChunkBoundariesAndDigest` | `go_test_all.log` |
| `P05-I05` | PASS | `TestP05FRM05WholeFrameBoundaries`, `TestP05FRM05HTTPSStreamingCapsAndAdmittedBytes`, `TestP05CFG06RouteAndSnapshotIsolation` | `go_test_all.log` |
| `P05-I06` | PASS | `TestP05LIF01UniqueAttemptIdentityAndExhaustion`, `TestP05INT01And02And03RealProcessLifecycleAndProbes` | `go_test_all.log` |
| `P05-I07` | PASS | `TestP05LIF02FullResponseCorrelationMatrix`, `TestP05INT05CrossClusterAndMismatchedResponseProcess` | `go_test_all.log` |
| `P05-I08` | PASS | `TestP05LIF06CancellationRaceHTTP`, `TestP05LIF06SimulatorCancelOrderingVariants`, `TestP05SIM06DuplicateRequestDelivery` | `go_test_all.log`, `go_test_repeat_p05.log` |
| `P05-I09` | PASS | `TestP05LIF04And05ParentDeadlineAndLostResponseUncertainty`, `TestP05SIM04ResponseLossAfterHandlerExecution`, `TestP05INT04RealDirectionalFaultAndStalledResponse` | `go_test_all.log` |
| `P05-I10` | PASS | `TestP05FRM07WireByteOwnershipAndAliasing`, `TestP05FRM07HTTPByteOwnershipAndConcurrentIsolation` | `go_test_all.log`, `go_test_repeat_p05.log` |
| `P05-I11` | PASS | `TestP05LIF07SaturationControlReserveAndIsolation`, `TestP05INT09SaturationAndResourcePeaks`, `TestP05SIM11BoundedExhaustionAndOracleNegatives` | `go_test_all.log` |
| `P05-I12` | PASS | `TestP05LIF08ShutdownUnderLoadAndRepeatedClose`, `TestP05LIF09StartupRollbackAndUnexpectedListenerExit`, `TestP05INT06GracefulShutdownUnderLoadAndCleanup` | `go_test_all.log` |
| `P05-I13` | PASS | `TestP05CFG06WrongListenerSeparation`, `TestP05INT07TruthfulClientAPIAndBuildGraphIsolation` | `go_test_all.log` |
| `P05-I14` | PASS | `TestP05LIF10AndRPC10SlowMalformedAndNormalUnsupported`, `TestP05INT07TruthfulClientAPIAndBuildGraphIsolation` | `go_test_all.log`, `pkg_isolation_audit.log` |
| `P05-I15` | PASS | `TestP05INT07TruthfulClientAPIAndBuildGraphIsolation`, `TestP05INT08Phase04LocalStatePreservation` | `go_test_all.log`, `pkg_isolation_audit.log` |
| `P05-I16` | PASS | `TestP05SIM01StableLogicalOrderingAndParallelDeterminism`, `TestP05SIM12GeneratedSeedCorpusAndSerializedReplay` | `go_test_all.log`, `go_test_sim.log`, `go_test_repeat_p05.log` |
| `P05-I17` | PASS | `TestP05SIM03OutboundRequestDrop`, `TestP05SIM08And09PartitionsBidirectionalAndAsymmetric`, `TestP05SIM10StopRestartAndOldMessages` | `go_test_all.log`, `go_test_sim.log` |
| `P05-I18` | PASS | `TestP05LIF02FullResponseCorrelationMatrix`, `TestP05RPC03VoteResponseCorrelation`, `TestP05RPC07AppendResponseAndConflictVariants` | `go_test_all.log` |
| `P05-I19` | PASS | `TestP05INT07TruthfulClientAPIAndUnsupportedRoutes`, `TestP05INT07TruthfulClientAPIAndBuildGraphIsolation`, `TestVeritydCapabilitiesAndTransportStartupFailure` | `go_test_all.log`, `smoke_verityd_capabilities.log` |
| `P05-I20` | PASS | `TestP05INT07TruthfulClientAPIAndBuildGraphIsolation`, `TestPhase05VerifyRunnerFailurePropagation`, `TestRequirementsRegistryConsistency` | `go_test_all.log` |

### 8.2 Verification Catalog (`P05-CFG-01..P05-INT-10`, `60` IDs)

| ID | Status | Tests | Evidence Logs |
| :--- | :---: | :--- | :--- |
| `P05-CFG-01` | PASS | `TestP05CFG01ValidMembershipAndImmutableResolution` | `go_test_all.log`, `smoke_verityd_config_check.log` |
| `P05-CFG-02` | PASS | `TestP05CFG02InvalidMembershipAndCanonicalOrderFingerprint` | `go_test_all.log` |
| `P05-CFG-03` | PASS | `TestP05CFG03EndpointSyntaxAndRouteNormalization` | `go_test_all.log` |
| `P05-CFG-04` | PASS | `TestP05CFG04UnknownTargetAndSelfCallExclusion`, `TestP05CFG04HTTPDialerZeroOnSelfAndUnknown` | `go_test_all.log` |
| `P05-CFG-05` | PASS | `TestP05CFG05ClusterMismatchAndUnknownSource` | `go_test_all.log` |
| `P05-CFG-06` | PASS | `TestP05CFG06RouteAndSnapshotIsolation`, `TestP05CFG06WrongListenerSeparation` | `go_test_all.log` |
| `P05-CFG-07` | PASS | `TestP05CFG07RedirectAndProxyConfinement` | `go_test_all.log` |
| `P05-CFG-08` | PASS | `TestP05CFG08TransportLimitsDefaultsAndOverflow` | `go_test_all.log` |
| `P05-FRM-01` | PASS | `TestP05FRM01IndependentGoldenFrames` | `go_test_all.log` |
| `P05-FRM-02` | PASS | `TestP05FRM02TruncationAndTrailingBytes` | `go_test_all.log` |
| `P05-FRM-03` | PASS | `TestP05FRM03InvalidMagicDirectionStatusReserved` | `go_test_all.log` |
| `P05-FRM-04` | PASS | `TestP05FRM04LengthArithmeticOverflow` | `go_test_all.log`, `go_build_linux_386.log` |
| `P05-FRM-05` | PASS | `TestP05FRM05WholeFrameBoundaries`, `TestP05FRM05HTTPSStreamingCapsAndAdmittedBytes` | `go_test_all.log` |
| `P05-FRM-06` | PASS | `TestP05FRM06HTTPMediaTypeEncodingMethod` | `go_test_all.log` |
| `P05-FRM-07` | **BLOCKED** | `TestP05FRM07WireByteOwnershipAndAliasing`, `TestP05FRM07HTTPByteOwnershipAndConcurrentIsolation` | `go_test_all.log`, `go_test_race.log` |
| `P05-FRM-08` | PASS | `TestP05FRM08CanonicalCommandBoundaryAndNoop` | `go_test_all.log` |
| `P05-FRM-09` | PASS | `FuzzDecodeEnvelope`, `FuzzDecodeMethod`, `FuzzValidateResponse` | `go_test_all.log`, `go_fuzz_decode_envelope.log`, `go_fuzz_decode_method.log`, `go_fuzz_validate_response.log` |
| `P05-FRM-10` | PASS | `TestP05FRM10WireRegistryAndRouteBounds`, `TestP05SIM02AndFRM10NoFaultSixProbesAndWireParity` | `go_test_all.log` |
| `P05-RPC-01` | PASS | `TestP05RPC01ProbeChallengeCodec`, `TestP05SIM02AndFRM10NoFaultSixProbesAndWireParity` | `go_test_all.log` |
| `P05-RPC-02` | PASS | `TestP05RPC02VoteRequestBounds` | `go_test_all.log` |
| `P05-RPC-03` | PASS | `TestP05RPC03VoteResponseCorrelation` | `go_test_all.log` |
| `P05-RPC-04` | PASS | `TestP05RPC04AppendHeartbeatsAndOrdering` | `go_test_all.log` |
| `P05-RPC-05` | PASS | `TestP05RPC05AppendOverflowAndCommitHint` | `go_test_all.log` |
| `P05-RPC-06` | PASS | `TestP05RPC06AppendBatchSizingAndMaxCommand` | `go_test_all.log` |
| `P05-RPC-07` | PASS | `TestP05RPC07AppendResponseAndConflictVariants` | `go_test_all.log` |
| `P05-RPC-08` | PASS | `TestP05RPC08SnapshotChunkBoundariesAndDigest` | `go_test_all.log` |
| `P05-RPC-09` | PASS | `TestP05RPC09SnapshotRouteIsolationAndReceipts`, `TestP05CFG06RouteAndSnapshotIsolation` | `go_test_all.log` |
| `P05-RPC-10` | PASS | `TestP05RPC10ScriptedFixtureAllMethodsAndGates`, `TestP05LIF10AndRPC10SlowMalformedAndNormalUnsupported`, `TestP05INT01And02And03RealProcessLifecycleAndProbes` | `go_test_all.log`, `build_verityfixd.log` |
| `P05-LIF-01` | PASS | `TestP05LIF01UniqueAttemptIdentityAndExhaustion`, `TestP05INT01And02And03RealProcessLifecycleAndProbes` | `go_test_all.log` |
| `P05-LIF-02` | PASS | `TestP05LIF02FullResponseCorrelationMatrix` | `go_test_all.log` |
| `P05-LIF-03` | **BLOCKED** | `TestP05LIF03ConcurrentOutOfOrderCompletion` | `go_test_all.log`, `go_test_race.log` |
| `P05-LIF-04` | PASS | `TestP05LIF04And05ParentDeadlineAndLostResponseUncertainty` | `go_test_all.log` |
| `P05-LIF-05` | PASS | `TestP05LIF04And05ParentDeadlineAndLostResponseUncertainty`, `TestFaultProxyConfinementAndSuppression`, `TestP05INT04RealDirectionalFaultAndStalledResponse` | `go_test_all.log` |
| `P05-LIF-06` | **BLOCKED** | `TestP05LIF06CancellationRaceHTTP`, `TestP05LIF06SimulatorCancelOrderingVariants` | `go_test_all.log`, `go_test_race.log` |
| `P05-LIF-07` | PASS | `TestP05LIF07SaturationControlReserveAndIsolation` | `go_test_all.log` |
| `P05-LIF-08` | **BLOCKED** | `TestP05LIF08ShutdownUnderLoadAndRepeatedClose`, `TestP05INT06GracefulShutdownUnderLoadAndCleanup` | `go_test_all.log`, `go_test_race.log` |
| `P05-LIF-09` | PASS | `TestP05LIF09StartupRollbackAndUnexpectedListenerExit`, `TestVeritydCapabilitiesAndTransportStartupFailure` | `go_test_all.log` |
| `P05-LIF-10` | PASS | `TestP05LIF10AndRPC10SlowMalformedAndNormalUnsupported` | `go_test_all.log` |
| `P05-SIM-01` | PASS | `TestP05SIM01StableLogicalOrderingAndParallelDeterminism` | `go_test_all.log`, `go_test_sim.log` |
| `P05-SIM-02` | PASS | `TestP05SIM02AndFRM10NoFaultSixProbesAndWireParity` | `go_test_all.log` |
| `P05-SIM-03` | PASS | `TestP05SIM03OutboundRequestDrop` | `go_test_all.log` |
| `P05-SIM-04` | PASS | `TestP05SIM04ResponseLossAfterHandlerExecution` | `go_test_all.log` |
| `P05-SIM-05` | PASS | `TestP05SIM05DelayReorderingAndExplicitHoldRelease` | `go_test_all.log` |
| `P05-SIM-06` | PASS | `TestP05SIM06DuplicateRequestDelivery` | `go_test_all.log` |
| `P05-SIM-07` | PASS | `TestP05SIM07DuplicateResponseAndStaleToken` | `go_test_all.log` |
| `P05-SIM-08` | PASS | `TestP05SIM08And09PartitionsBidirectionalAndAsymmetric` | `go_test_all.log` |
| `P05-SIM-09` | PASS | `TestP05SIM08And09PartitionsBidirectionalAndAsymmetric` | `go_test_all.log` |
| `P05-SIM-10` | PASS | `TestP05SIM10StopRestartAndOldMessages` | `go_test_all.log` |
| `P05-SIM-11` | PASS | `TestP05SIM11BoundedExhaustionAndOracleNegatives` | `go_test_all.log` |
| `P05-SIM-12` | PASS | `TestP05SIM12GeneratedSeedCorpusAndSerializedReplay` | `go_test_all.log`, `go_test_sim.log` |
| `P05-INT-01` | PASS | `TestP05INT01And02And03RealProcessLifecycleAndProbes` | `go_test_all.log`, `build_verityd.log`, `build_verityfixd.log`, `go_test_p05_processes.log` |
| `P05-INT-02` | PASS | `TestP05INT01And02And03RealProcessLifecycleAndProbes` | `go_test_all.log`, `go_test_p05_processes.log` |
| `P05-INT-03` | PASS | `TestP05INT01And02And03RealProcessLifecycleAndProbes` | `go_test_all.log`, `go_test_p05_processes.log` |
| `P05-INT-04` | PASS | `TestP05INT04RealDirectionalFaultAndStalledResponse`, `TestFaultProxyConfinementAndSuppression` | `go_test_all.log`, `go_test_p05_processes.log` |
| `P05-INT-05` | PASS | `TestP05INT05CrossClusterAndMismatchedResponseProcess` | `go_test_all.log`, `go_test_p05_processes.log` |
| `P05-INT-06` | PASS | `TestP05INT06GracefulShutdownUnderLoadAndCleanup` | `go_test_all.log`, `go_test_p05_processes.log` |
| `P05-INT-07` | PASS | `TestP05INT07TruthfulClientAPIAndUnsupportedRoutes`, `TestP05INT07TruthfulClientAPIAndBuildGraphIsolation` | `go_test_all.log`, `pkg_isolation_audit.log`, `build_verityd.log`, `smoke_verityd_capabilities.log`, `go_test_p05_processes.log` |
| `P05-INT-08` | PASS | `TestP05INT08Phase04LocalStatePreservation` | `go_test_all.log`, `build_verityctl.log`, `go_test_p05_processes.log` |
| `P05-INT-09` | PASS | `TestP05INT09SaturationAndResourcePeaks` | `go_test_all.log`, `go_bench_p05_wire.log`, `go_bench_p05_sim.log`, `go_bench_p05_httppeer.log` |
| `P05-INT-10` | PASS | `scripts/phase05/main.go`, `TestPhase05VerifyRunnerFailurePropagation`, `TestRequirementsRegistryConsistency` | `go_test_all.log`, `go_version.log`, `go_env.log`, `go_list_packages.log`, `go_list_modules.log`, `gofmt_check.log`, `go_vet.log`, `go_vet_linux_amd64.log`, `build_veritycluster.log`, `go_test_cover_p05.log`, `go_tool_cover_func.log` |

---

## 9. Explicit Limitations & Preserved Non-Goals

1. **Blocked `-race` and Missing Native Linux Signal Sign-Off:** On Windows (`CGO_ENABLED=0`), `go_test_race` is `BLOCKED`. Full sign-off requires running the verification runner on Linux (`CGO_ENABLED=1`) to confirm zero data races under `-race` and POSIX `SIGTERM`/`SIGINT` process termination.
2. **Trusted Loopback / Private Network Assumption:** Phase 05 peer communication runs over cleartext HTTP/1.1 without TLS/mTLS or mutual cryptographic peer authentication beyond static cluster/member envelope matching (`ClusterID`, `Source`, `Destination`).
3. **Phase 05 Boundary Preserved:** No Raft election/replication engine, no durable vote/log/snapshot metadata writes, no read-index linearizability fences, and no client write/read execution exist in `verityd`. `/health/ready` returns `503 CONSENSUS_NOT_IMPLEMENTED`; `/v1/transactions` and `/v1/read` return `501 ERR_NOT_IMPLEMENTED`; normal `verityd transport` rejects `RequestVote`, `AppendEntries`, and `InstallSnapshot` with wire `StatusUnsupportedCapability`.

---

## 10. Phase 06 Handoff Contract & Deferred Obligations

Phase 06 (Raft leader election and log replication) builds directly on the frozen Phase 05 interfaces without altering `VDBRPC01` wire framing:

- **Core Transport Interfaces (`veritydb/internal/transport`):**
  - `PeerCaller`: `Call(ctx context.Context, peerID string, caller CallerContext, method wire.Method, req wire.Payload) (CallResult, error)`, `Identity() *ClusterIdentity`, `Token() [16]byte`, `Diagnostics() DiagnosticsSnapshot`, `Close() error`.
  - `PeerHandler`: `HandlePeerRequest(ctx context.Context, req InboundRequest) (OutboundReply, error)`.
  - `CallerContext`: `{ Generation uint64; Purpose string }` carried locally onto `CallResult` and `TransportError` without crossing the wire.
  - `ValidateCorrelatedResponse(meta AttemptMeta, req wire.Payload, respBytes []byte, bounds wire.DecodeBounds) (wire.Frame, error)`.
  - `ClusterIdentity` (`NewClusterIdentity`, `ResolveRemotePeer`, `OrdinaryBounds`, `SnapshotBounds`, `BoundsForMethod`, `ValidateInboundHeader`) and `AttemptAllocator` (`NewAttemptAllocator`, `NextSequence`).
- **Wire Codec (`veritydb/internal/transport/wire`):**
  - `EncodeFrame`, `DecodeFrame`, `PlanAppendBatch`, `ValidateRequestVoteResponseContext`, `ValidateAppendEntriesResponseContext`, `ValidateInstallSnapshotResponseContext`, `DefaultOrdinaryBounds()`, `DefaultSnapshotBounds()`.
- **HTTP/1.1 Adapter & Supervision (`veritydb/internal/transport/httppeer`, `veritydb/internal/server`):**
  - `httppeer.NewClient` / `httppeer.NewServer` / `httppeer.NormalPeerHandler`.
  - `server.NewTransportRuntime(cfg config.ClusterConfig, localNodeID string, opts RuntimeOptions)` (`RuntimeOptions.PeerHandler` injects the Phase 06 Raft state machine handler while reusing peer/client admission and listener lifecycle).
- **Deterministic Simulation Seam (`veritydb/internal/transport/sim`):**
  - `Simulator` (`NewSimulator`, `SetHandler`, `SubmitCall`, `RunUntilIdle`, `Trace`) paired with `VerifyTrace` causal checking.

**Deferred Obligations for Phase 06+:**
1. Implement durable Raft `currentTerm`, `votedFor`, and log persistence coupled with storage/WAL fencing (`Phase 06–07`).
2. Handle `TransportError.DeliveryUncertain == true`, late cancellations, and at-least-once retry idempotency inside the Raft state machine.
3. Implement `InstallSnapshot` state transfer, durable client session deduplication, linearizable read barriers, and `verityd serve` (`Phases 08–12`).
4. Run full `go test -race` and POSIX process verification on Linux before accepting the milestone `GO` gate.
