# VerityDB (FTTDB-MASTER-01) — Through Phase 06 (Raft Consensus & Quorum Commitment)

VerityDB is a crash-recoverable, stdlib-only Go fault-tolerant transactional key-value store being built strictly phase-by-phase under `FTTDB-MASTER-01`.

**Active Stage:** Phase 06 (`FTTDB-P06-01`, `phase-06`, `0.6.0-raft`, Go `1.27.1`, zero external module dependencies).

---

## Implemented Capabilities (Phases 01–06)

1. **Phase 01 — Protocol Core, Static Config & Errors (`internal/config`, `internal/model`, `pkg/protocol`):**
   - Static 3-voter cluster configuration validation (`cluster.local.example.json`), canonical `VDBC` command binary encoding/decoding, typed error/reason codes, and `verityctl model inspect`.
2. **Phase 02 — Local Durable WAL Journal (`internal/storage`, `internal/storage/journal`, `internal/fsutil`):**
   - Exclusive directory `LOCK`, crash-safe write/sync/repair WAL storage, OS filesystem durability adapters (`LockFileEx`/`FlushFileBuffers`/`MoveFileExW` on Windows; `flock`/`fsync(dirfd)`/`renameat2` on Linux), and `ModeledFS` crash-cut simulation (`verityctl local init|put|get|delete|status|verify`).
3. **Phase 03 — Immutable Multi-Version MVCC Engine (`internal/storage/mvcc`):**
   - Copy-on-write immutable versioned KV histories, consistent `ReadView` / `--at-version` snapshots, `get-many`, and deterministic `VDB-HISTORY-01` exports (`verityctl local export --history`).
4. **Phase 04 — Atomic Local Transactions & WAL v1->v2 Upgrade (`internal/transaction`):**
   - Atomic multi-key assertions + checked 64-bit arithmetic deltas, `VL02` transaction frames, durable business-rejection journaling, and crash-safe explicit `verityctl local upgrade` (`v1 -> v2`).
5. **Phase 05 — Peer Wire Framing, HTTP Peer Transport & Fault Simulator (`internal/transport/...`, `internal/server`):**
   - Length-prefixed binary `VDBRPC01` envelopes, bounded connection/admission/memory budgets, asymmetric timeout & `DeliveryUncertain` propagation, `verityd transport`, and deterministic `transport/sim` trace replay.
6. **Phase 06 — Raft Consensus Store, Single-Owner Runtime & Deterministic Oracle (`internal/raftstore`, `internal/raft`, `internal/testkit/raftsim`, `internal/testkit/raftfix`):**
   - Isolated generation-manifested consensus storage (`identity.bin`, `hardstate.bin`, `raft-manifest.bin`, `raft-log-<gen>.bin`, `LOCK`) with strict hard-state & suffix-replacement durability ordering and clean separation from Phase 04 `local.wal`.
   - Single-owner deterministic Raft state machine (`raft.Engine`) and concurrent live runtime (`raft.Node` + `server.ConsensusRuntime`) with current-term-only commit advancement (`ComputeMajorityCommit`), decoupled asynchronous commit consumer ordering, and `verityd consensus init|verify|run`.
   - Independent safety/progress `RaftOracle` (`P06-INV-01..24`) verifying 120 fault schedules + Section 9.3 earlier-term commit counterexample + real OS multi-process crash/partition suite (`verityraftfixd` & `verityd`).

---

## Honest Phase 06 Capability Boundaries

The following capabilities are **intentionally unimplemented** until Phases 07–15 and fail closed (`501 ERR_NOT_IMPLEMENTED`, `503 STATE_MACHINE_NOT_IMPLEMENTED`, or exit code `1`):
- `verityd` public `/v1/transactions` & `/v1/read` (`501`), `/health/ready` (`503 STATE_MACHINE_NOT_IMPLEMENTED`) — Phases 07–09.
- `verityctl` distributed client routing/transactions (`put`, `get`, `txn`, `transfer`, `init-session`, `status`, `resume`) — Phases 07–12 (`verityctl local ...` remains local single-node KV only).
- `veritycluster` multi-process cluster launcher/controller (`init`, `up`, `leader`, etc.) — Phase 12 (`config check` supported).
- `MethodInstallSnapshot` (`StatusUnsupportedCapability`) & log compaction (`BaseIndex == 0` required on `Open`) — Phases 10–11.

---

## Common Commands

```sh
# Format check, static vet, and full test suite
gofmt -l .
go vet ./...
go test -count=1 ./...

# Consensus CLI & static config validation
go run ./cmd/verityd config check --file configs/cluster.local.example.json --node node-1 --json
go run ./cmd/verityd consensus init --config configs/cluster.local.example.json --node node-1 --data-dir ./tmp-n1 --json
go run ./cmd/verityd consensus verify --config configs/cluster.local.example.json --node node-1 --data-dir ./tmp-n1 --json

# Phase verification suites (writes evidence manifests under artifacts/phase-0X/)
go run ./scripts/verify_phase_01.go
go run ./scripts/phase02
go run ./scripts/phase03
go run ./scripts/phase04
go run ./scripts/phase05 --mode all
go run ./scripts/phase06 --mode all

# Authoritative Linux race + POSIX gate (on cgo-capable Linux host)
go test -race -count=1 ./...
go run ./scripts/phase06 --mode all
```

*(Note: `Makefile` targets `verify-phase-01` through `verify-phase-06`, `verify-transport-scenarios`, `verify-transport-processes`, `verify-raft-scenarios`, and `verify-raft-processes` wrap these entry points.)*
