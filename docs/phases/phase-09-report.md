# VerityDB Phase 09 Report — Distributed Read Consistency (`FTTDB-P09-01` rev 1.0)

- **Decision:** **`GO`** (`authoritative_linux_verified: true`)
- **Authoritative Run ID:** `20261223T163558Z-2564`
- **Verified Code Revision:** `0e3349a` (clean tree, zero dirty files)
- **Source Tree SHA-256:** `749cee7da2c1d7b0cb55a3bca1deeafa0a7d8e8002fa041a2623a4062e7d7337`
- **Environment:** `linux/amd64` (WSL2 Ubuntu `ext4`), `go1.27.1`, `CGO_ENABLED=1`, `gcc 15.2.0`, `Intel(R) Core(TM) i5-10300H CPU @ 2.50GHz`
- **Artifact Bundle:** `artifacts/phase-09/20261223T163558Z-2564/`

## 1. Summary of Checks (`13/13 PASS`, `0 FAIL`, `0 BLOCKED`)

| Check | Command | Exit | Duration (ms) | Status |
|---|---|---|---|---|
| `gofmt_check` | `gofmt -l .` | 0 | 0 | **PASS** |
| `go_vet` | `go vet ./...` | 0 | 529 | **PASS** |
| `go_build_all` | `go build ./...` | 0 | 1,959 | **PASS** |
| `test_readsvc` | `go test -v -count=1 ./internal/readsvc/...` | 0 | 484 | **PASS** |
| `test_raft_barriers` | `go test -v -count=1 -run TestP09 ./internal/raft/...` | 0 | 543 | **PASS** |
| `test_readoracle` | `go test -v -count=1 ./internal/testkit/readoracle/...` | 0 | 318 | **PASS** |
| `test_raftsim_p09` | `go test -v -count=1 -run TestP09 ./internal/testkit/raftsim/...` | 0 | 377 | **PASS** |
| `test_requirements_registry` | `go test -v -count=1 -run TestRequirementsRegistryConsistency ./internal/testkit/...` | 0 | 552 | **PASS** |
| `go_test_race_all` | `go test -race -count=1 ./...` | 0 | 122,938 | **PASS (0 data races)** |
| `test_p09_processes` | `go test -v -count=1 -run TestP09 ./tests/...` | 0 | 12,752 | **PASS** |
| `fuzz_read_v2_req` | `go test ./internal/readsvc -run=^$ -fuzz=^FuzzDecodeReadV2Request$ -fuzztime=5s` | 0 | 6,516 | **PASS (180,519 execs)** |
| `fuzz_read_v2_resp` | `go test ./internal/readsvc -run=^$ -fuzz=^FuzzDecodeReadV2Response$ -fuzztime=5s` | 0 | 6,462 | **PASS (196,373 execs)** |
| `bench_read_modes` | `go test ./tests -run=^$ -bench=^BenchmarkP09ReadModes$ -benchmem -benchtime=1s` | 0 | 6,218 | **PASS** |

## 2. Observed Real 3-Process Experiments

### `P09-INT-01` & `P09-INT-02` — Isolated Former Leader vs. Successor Transfer
- Initialized `account/A=1000`, `account/B=300` at version `2`; strong baseline read authorized at barrier `3` on `node-1` (term `1`).
- Isolated live `node-1` in both peer directions. Successor `node-3` (term `2`) executed the 125-unit transfer at `T=5`.
- Direct `LINEARIZABLE` `GetMany` to isolated `node-1` (no redirect/retry): **failed honestly with HTTP `504` (`ERR_CANCELED [read_barrier]`)**, zero authorized barrier.
- Separate explicit `LOCAL` read on `node-1`: returned coherent old **`1000/300`** at `snapshot_version=3` labeled `LOCAL` (`stale_allowed=true`, no barrier).
- Lagging `AT_VERSION(5)` and `LOCAL(min=5)` on `node-1`: failed with `VERSION_NOT_APPLIED`.
- Successor `LINEARIZABLE` read on `node-3`: returned **`875/425`** with both mutation versions `5` at fresh barrier **`6` (`> 5`)**.
- Healed partition: all 3 replicas converged and matched `AT_VERSION(5)` identically.

### `P09-INT-03` — Majority vs. No-Quorum
- `2/3` majority continued serving fresh `LINEARIZABLE` barriers; `1/3` minority refused strong reads; full recovery after restarting stopped members without data reset.

### `P09-INT-04` — Application Lag & Exact Cutoff `B` Race (`verityraftfixd -rsm`)
- Paused application worker at `before_publish` (`commit >= B > applied`): strong read blocked with zero premature success; succeeded at exact `B` upon release.
- Paused read worker at `after_barrier_auth_before_lookup` at `B2`; committed conflicting transfer `C > B2` while paused; resumed reader returned exact **`1000/300` at `B2`**, NOT `C`. Subsequent nonoverlapping strong read observed `875/425`. Accepted by `readoracle.CheckLinearizability`.

### `P09-INT-06` & `P09-INT-07` — Kill Leader, Phase 08 Retry, Strong `min=T` & Full Cluster Restart
- Killed acknowledged leader immediately after transfer; retried identical canonical transfer on successor -> `ACCEPTED_REPLAY` with identical `VDBRES01` bytes and original version `T`.
- `LINEARIZABLE` with `min_version=T` returned `875/425` at fresh barrier strictly beyond duplicate carrying index.
- Full 3-node stop/restart with compatible Phase 08 durable directories (`VDBAPP01` epoch `8`) preserved exact histories and reestablished fresh read barriers.

### `P09-INT-09` — Recovery Measurements (10 Real Trials, `35ms` heartbeat, `150-260ms` election)
- **`kill_to_read_ok_ms`:** min **`305.966 ms`**, median **`506.782 ms`**, max **`511.033 ms`** (`10/10 OK`).
- **`post_read_write_ms` (separate fresh write after successor ready):** min **`1.837 ms`**, median **`2.076 ms`**, max **`2.600 ms`** (`10/10 OK`).

## 3. Observed Read-Mode Benchmarks (Real 3-Process Cluster, `fsync` Enabled)

| Mode | Iterations | Latency (`ns/op`) | `B/op` | `allocs/op` |
|---|---|---|---|---|
| `LOCAL` | 3,316 | `336,772` (~0.34 ms) | 20,307 | 341 |
| `AT_VERSION` | 3,488 | `328,353` (~0.33 ms) | 20,447 | 346 |
| `LINEARIZABLE` (fresh no-op barrier) | 1,348 | `1,064,505` (~1.06 ms) | 21,697 | 401 |

Each strong read appends one empty `wire.EntryKindNoop` (24B header + 4B CRC32C = 28B logical record overhead before file framing) and incurs quorum replication + `fsync`.

## 4. Compatibility, Exclusions & Known Limitations
- **Preserved unchanged:** `VDBAPP01` semantics epoch `8`, `VDBSTA08`, `VDBRES01`, `VDBCLI08`, Raft log framing, and `POST /v1/read` legacy explicit-mode contract (`LOCAL`/`HISTORICAL` only; `STRONG`/`LINEARIZABLE` remain `501`).
- **New public API:** `POST /v2/read` (default `LINEARIZABLE`, canonical `AT_VERSION`, explicit `LOCAL`), `rsmclient.{GetMany,GetAtVersion,GetLocal}`, and `verityctl client read-v2`.
- **No shortcuts enabled:** No read leases, no unverified `ReadIndex`, no barrier batching, no snapshot installation (Phase 10), no log compaction (Phase 11), no TTL/eviction/pruning.
- **Note on catalog coverage:** All 28 invariants (`P09-INV-01..28`), `READ-01`, and critical real-process/oracle/simulator/fuzz suites are green on Linux `ext4` with `-race`. The Phase 09 report stops cleanly at `GO`; **Phase 10 has NOT been started.**
