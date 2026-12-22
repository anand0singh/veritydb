# VerityDB Phase 05 Implementation Plan (`FTTDB-P05-01`)

- **Specification:** `FTTDB-P05-01` (revision 1.0)
- **Parent Specification:** `FTTDB-MASTER-01` (revision 1.0)
- **Baseline Revision:** `b7e3a49e91c1adcbf010d768175e40d33f28fb7c` (clean `main` after Phase 04 commit)
- **Toolchain & Host:** `go1.27.1`, `GOOS=windows`, `GOARCH=amd64`, `CGO_ENABLED=0` (`Microsoft Windows NT 10.0.26300.0`)

---

## 1. Pre-Change Baseline Evidence & Prerequisites

Captured in `artifacts/phase-05/baseline.txt` (`2026-12-16T00:46:35Z`) prior to any Phase 05 edits:

| Check | Result | Notes |
|---|---|---|
| `git status -sb` | Clean `## main...origin/main` | Base `b7e3a49e91c1adcbf010d768175e40d33f28fb7c` |
| `gofmt -l .` | Exit `0` | Clean |
| `go vet ./...` | Exit `0` | Clean |
| `go test -count=1 ./...` | Exit `0` | All 15 Go packages (`veritydb/tests` `49.526s`) pass |
| `go test -race -count=1 ./...` | Exit `2` (`BLOCKED`) | `CGO_ENABLED=0` (`gcc` absent on Windows host) |
| Phase 04 Gate ([phase-04-report.md](phase-04-report.md)) | 37 `PASS`, `go_test_race` `BLOCKED`, `NO-GO` | Local atomic txns, MVCC, `VDBLOC02`, explicit upgrade verified; Linux + `-race` required for authoritative GO |

**Prerequisite Policy:** Phase 05 preserves 100% of Phase 01–04 domain, storage, journal, MVCC, transaction, and `verityctl local` behavior. Because `go test -race` requires `CGO_ENABLED=1` (blocked here), Phase 05 will record `go_test_race` honestly as `BLOCKED` and keep its final gate `NO-GO` until verified with `-race` on Linux.

---

## 2. Package Architecture & Isolation Graph

```text
internal/model (stdlib only)
  ▲
  ├── internal/config (stdlib, model)
  ├── pkg/protocol (stdlib, model)
  └── internal/transport/wire (stdlib, model)
        ▲
        └── internal/transport (stdlib, model, config, wire)
              ▲
              ├── internal/transport/httppeer (net/http, model, config, transport, wire)
              │     ▲
              │     └── internal/server (net/http, model, config, protocol, transport, httppeer)
              │           ▲
              │           └── cmd/verityd (stdlib, config, model, protocol, transport, server)
              │
              ├── internal/transport/sim (stdlib ONLY: zero net/http, zero time.Now/Sleep)
              │
              └── internal/testkit/transportfix (TEST-ONLY: fixture handler, fault proxy, control hooks)
                    └── internal/testkit/transportfix/cmd/verityfixd (standalone fixture executable)
```

**Hard Isolation Rules (Checked in Gate):**
1. Production packages `internal/transport/...`, `internal/server`, `cmd/verityd`, and `cmd/veritycluster` must have **zero** imports of `internal/storage*`, `internal/transaction`, or `internal/testkit*`.
2. Production packages `internal/transport/{wire,.,httppeer}`, `internal/server`, and `cmd/verityd` must have **zero** imports of `internal/transport/sim`.
3. Synthetic consensus responders (`ScriptedHandler`), pause gates, and the bounded local `FaultProxy` live strictly inside `internal/testkit/transportfix` and `verityfixd`, never in `cmd/verityd`.

---

## 3. Configuration Compatibility Matrix (`schema_version: 1`)

Phase 05 preserves `schema_version: 1` by adding an optional top-level `"transport"` object (`*rawTransportConfig` in `internal/config/config.go`). Omitting `"transport"` preserves 100% compatibility with all Phase 01–04 configs (resolving reference defaults). Explicitly supplying invalid, zero, negative, null, unknown, or overflowing values fails with `ErrInvalidConfig`.

| JSON Key / Section | Scope | Default / Rule | Validation |
|---|---|---|---|
| `cluster_id`, `members[]`, `timing`, `limits`, `operational` | Existing (Phase 01) | Unchanged | Unchanged |
| `transport.max_identity_bytes` | Cluster-semantic | `128` | `[64..128]` (fits canonical `64`B `NodeID`) |
| `transport.max_append_entries` | Cluster-semantic | `64` | `[1..1024]` |
| `transport.max_ordinary_frame_bytes` | Cluster-semantic | `max(2097152, minSingleEntryFrame)` | `>= 52 + 3*max_identity_bytes + 36 + 24 + limits.max_command_bytes`, `<= 33554432`; decoupled from `operational.max_http_body_bytes` |
| `transport.max_snapshot_frame_bytes` | Cluster-semantic | `operational.max_snapshot_chunk_bytes + 4096` (`4198400`) | `[52+3*max_id+128+max_chunk .. max_chunk+65536]` |
| `transport.attempt_timeout_ms` | Local operational | `250` | `[1..60000]` |
| `transport.handler_budget_ms` | Local operational | `200` | `[1..attempt_timeout_ms]` |
| `transport.snapshot_attempt_budget_ms` | Local operational | `5000` | `[attempt_timeout_ms..300000]` |
| `transport.dial_timeout_ms` | Local operational | `150` | `[1..attempt_timeout_ms]` |
| `transport.response_header_timeout_ms` | Local operational | `200` | `[1..attempt_timeout_ms]` |
| `transport.header_read_timeout_ms` | Local operational | `2000` | `[1..60000]` |
| `transport.idle_conn_timeout_ms` | Local operational | `30000` | `[1..600000]` |
| `transport.shutdown_timeout_ms` | Local operational | `2000` | `[1..60000]` |
| `transport.max_http_header_bytes` | Local operational | `16384` | `[4096..1048576]` |
| `transport.max_inflight_per_peer` | Local operational | `4` | `[1..256]` |
| `transport.max_admitted_peer_requests` | Local operational | `16` | `[2..1024]` |
| `transport.control_reserve_slots` | Local operational | `4` | `[1..max_admitted_peer_requests-1]` |
| `transport.max_admitted_client_requests` | Local operational | `8` | `[1..1024]` |
| `transport.max_peer_connections` | Local operational | `32` | `[max_admitted_peer_requests..4096]` |
| `transport.max_client_connections` | Local operational | `32` | `[max_admitted_client_requests..4096]` |
| `transport.max_snapshot_admitted_slots` | Local operational | `2` | `[1..16]` |
| `transport.max_peer_admitted_bytes` | Local operational | `max(33554432, max_ordinary_frame_bytes + max_snapshot_frame_bytes)` | `[max_ordinary_frame_bytes + max_snapshot_frame_bytes .. 536870912]` |

`ClusterConfig.SemanticFingerprint() [32]byte` hashes canonical binary tags over `SchemaVersion`, `ClusterID`, `NodeID`-sorted members `(NodeID, PeerAddr, ClientAddr)`, `Limits`, and wire limits, excluding `DataDir`, `Timing`, and local operational tunables.

---

## 4. Resource Ceilings & Wire Budget Worksheet

- **Wire Prefix:** `52` bytes fixed (`VDBRPC01`, v1).
- **VerityDB Runtime Identities:** `ClusterID` = raw `16` bytes (`model.ClusterID`); `NodeID` = canonical ASCII `1..64` bytes (`model.ValidateNodeID`-compatible `[a-z0-9][a-z0-9_-]{0,63}`).
- **Worst-Case Envelope Overhead:**
  - Generic wire bound (`max_identity_bytes = 128`): `52 + 3*128 = 436` bytes.
  - VerityDB runtime max (`16 + 2*64 = 144`): `52 + 144 = 196` bytes.
- **Ordinary Frame Ceiling (`2,097,152` B = `2 MiB`):**
  - Worst-case payload budget: `2,097,152 - 436 = 2,096,716` B.
  - Single max canonical user txn (`1,048,576` B): `436 + 36 + 24 + 1,048,576 = 1,049,072` B (`<= 2,097,152` B -> fits cleanly).
  - Two max user txns: `36 + 2*(24 + 1,048,576) = 2,097,236` B payload (`> 2,097,152` B -> refused).
- **Snapshot Chunk Frame Ceiling (`4,198,400` B = `4 MiB + 4 KiB`):**
  - Worst-case `InstallSnapshot` frame (`4,194,304` B chunk): `436 + 128 + 4,194,304 = 4,194,868` B (`<= 4,198,400` B).
- **Inbound Admission RAM Envelope:**
  - Hard byte pool cap `max_peer_admitted_bytes = 32 MiB` (`33,554,432` B) bounds total in-flight raw request bodies across ordinary slots (`12`), control reserve (`4`), and snapshot slots (`2`).
  - Accepted socket connections capped at `max_peer_connections = 32` (`limitListener`).

---

## 5. Key Risks & Mitigations

1. **Ordinary vs Snapshot Deadlines:** A single `http.Transport` with `ResponseHeaderTimeout: 200ms` would abort `4 MiB` snapshot transfers (`5s` budget). **Mitigation:** two separate pooled clients (`ordinaryClient`, `snapshotClient`) and per-request `http.ResponseController` read/write deadlines.
2. **`ServeMux` Path Normalization:** `http.ServeMux` normalizes `//`, `..`, and emits `301` redirects. **Mitigation:** raw custom `http.Handler` validating `r.URL.EscapedPath() == r.URL.Path`, empty query/fragment/userinfo, exact single `Content-Type`, and fixed `POST` routes.
3. **Stream Poisoning on Oversized/Canceled Responses:** Returning an unread/partial response body to keep-alive corrupts pooled sockets; draining an unbounded body risks OOM/stalls. **Mitigation:** `io.LimitReader(body, cap+1)` with immediate `Close()` without draining on oversize/timeout/cancel (`Connection: close` on server errors).
4. **Windows Host Constraints:** `CGO_ENABLED=0` blocks `-race`, and Windows `os/exec` does not deliver `SIGTERM`. **Mitigation:** report `go_test_race` honestly as `BLOCKED` (`NO-GO`), add explicit `--stop-on-stdin-eof` graceful shutdown support alongside POSIX signals (`SIGINT`/`SIGTERM`), and run authoritative subprocess & proxy tests natively.

---

## 6. Verification Catalog Mapping (60 Cases + 20 Invariants + `NET-01`)

- `internal/config`: `P05-CFG-01`, `P05-CFG-02`, `P05-CFG-03`, `P05-CFG-08`
- `internal/transport/wire`: `P05-FRM-01`..`P05-FRM-04`, `P05-FRM-07`..`P05-FRM-10`, `P05-RPC-01`..`P05-RPC-09`
- `internal/transport`: `P05-CFG-04`, `P05-LIF-01`..`P05-LIF-02`, `P05-RPC-03`, `P05-RPC-07`
- `internal/transport/httppeer` & `internal/server`: `P05-CFG-05`..`P05-CFG-07`, `P05-FRM-05`..`P05-FRM-07`, `P05-LIF-03`..`P05-LIF-10`, `P05-RPC-01`, `P05-RPC-09`, `P05-RPC-10`, `P05-INT-07`
- `internal/transport/sim`: `P05-SIM-01`..`P05-SIM-12`, `P05-FRM-10`
- `tests/` (with `internal/testkit/transportfix`): `P05-INT-01`..`P05-INT-09`
- `scripts/phase05`: `P05-INT-10`, trace/manifest audit, build-graph isolation check.
