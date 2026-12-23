# VerityDB (`FTTDB-MASTER-01`) — Through Phase 07 (Replicated Transactional State Machine)

VerityDB is a crash-recoverable, stdlib-only Go fault-tolerant transactional key-value store being built strictly phase-by-phase under `FTTDB-MASTER-01`.

**Active Stage:** Phase 07 (`FTTDB-P07-01`, `phase-07`, `0.7.0-rsm`, Go `1.27.1`, zero external module dependencies).

---

## Implemented Capabilities (Phases 01–07)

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
   - Generation-manifested consensus storage (`identity.bin`, `hardstate.bin`, `raft-manifest.bin`, `raft-log-<gen>.bin`, `LOCK`), single-owner `raft.Engine` + live `raft.Node`, current-term commit restriction, and `verityd consensus init|verify|run`.
7. **Phase 07 — Replicated Transactional State Machine, HTTP Client API & One-Attempt CLI (`internal/statemachine`, `internal/txncodec`, `internal/rsmclient`, `internal/server`, `internal/testkit/rsmoracle`):**
   - Pure factored MVCC views/exports + memory-only `statemachine.Machine` reconstructing `S(0..i)` strictly from committed Raft logs (zero `local.wal`).
   - Owner-controlled apply waiters (`ResolveWaitersOnApply`), mutex pre-admission cancel arbitration (`NOT_ADMITTED` vs `UNKNOWN`), pinned startup `RecoveryTargetIndex` (`LocalReadReady`), applied leadership no-op (`LeaderAdmissionReady`), and `32 MiB` ingress queue cap.
   - `verityd serve` (`mode: "replicated-rsm"`), `POST /v1/transactions`, `POST /v1/read` (`LOCAL` & `HISTORICAL`), `GET /health/ready`, truthful `GET /v1/status`, and single-attempt `verityctl client <status|txn|transfer|read>`.
   - Independent specification oracle (`rsmoracle`), 30+ generated RSM fault schedules + negative controls, real 3-process leader-kill acceptance (`P07-INT-01`) and 10-trial failover telemetry (`P07-INT-02`).

---

## Honest Phase 07 Capability Boundaries

The following capabilities remain **intentionally unimplemented** until Phases 08–15 and fail closed:
- **Phase 08 (`SESSION-01`):** Durable client session deduplication (`result.not_deduplicated: true`; identical retries execute twice).
- **Phase 09 (`READ-01`):** Strong/linearizable ReadIndex barrier reads (`strong_read_ready: false`, `POST /v1/read` `mode: "STRONG"` fails with `501 ERR_NOT_IMPLEMENTED`).
- **Phases 10–11 (`SNAP-01/02`, `COMPACT-01`):** Snapshot installation (`StatusUnsupportedCapability`) & log compaction (`RetentionFloor = 0`; `cluster_write_ready: false`).
- **Phase 12 (`SDK-01`, `OPS-01`):** Auto-retry client SDK, `verityd start|status`, `verityctl` top-level cluster commands, and `veritycluster up|leader|...`.

---

## Common Commands

```sh
# Format check, static vet, and full test suite
gofmt -l .
go vet ./...
go test -count=1 ./...

# Replicated state-machine node initialization, server, and one-attempt client CLI
go run ./cmd/verityd consensus init --config configs/cluster.local.example.json --node node-1 --data-dir ./tmp-n1 --json
go run ./cmd/verityd serve --config configs/cluster.local.example.json --node node-1 --data-dir ./tmp-n1 --json
go run ./cmd/verityctl client status --config configs/cluster.local.example.json --json

# Phase verification suites (writes evidence manifests under artifacts/phase-0X/)
go run ./scripts/verify_phase_01.go
go run ./scripts/phase02
go run ./scripts/phase03
go run ./scripts/phase04
go run ./scripts/phase05 --mode all
go run ./scripts/phase06 --mode all
go run ./scripts/phase07 --mode all

# Authoritative Linux race + POSIX gate (on cgo-capable Linux host)
CGO_ENABLED=1 go test -race -count=1 ./...
CGO_ENABLED=1 go run ./scripts/phase07 --mode all
```

*(Note: `Makefile` targets `verify-phase-01` through `verify-phase-07`, `verify-transport-scenarios`, `verify-transport-processes`, `verify-raft-scenarios`, `verify-raft-processes`, and `verify-rsm-processes` wrap these entry points.)*
