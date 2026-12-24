# VerityDB Phase 10 Plan — Recovery Snapshots & Replay Equivalence (`FTTDB-P10-01` rev 1.0)

## 1. Predecessor Baseline (Clean Commit `a14f152`)
- **Verified Phase 09 Gate:** Run `20261223T163558Z-2564` on `0e3349a` (`GO`, `13/13 PASS`, `0` data races, `authoritative_linux_verified: true`).
- **Existing Reused Contracts:**
  - `internal/transport/wire`: `VDBRPC01` `MethodInstallSnapshot` (`RouteSnapshotChunk = "/peer/v1/snapshot-chunk"`, 128B request header, 40B response payload, 4 MiB max chunk, `4 MiB + 4096` frame limit).
  - `internal/session/export.go`: `VDBSTA08` streaming `ExportCombinedStateTo` & `DecodeAndValidateCombinedExport`, `VDBRES01` (90B), epoch **`8`** unchanged.
  - `internal/storage/mvcc`: immutable CoW `*mvcc.Root`, `VDB-HISTORY-01`, `ReadView`.
  - `internal/raftstore`: `VDBRID01`, `VDBRHS01`, `VDBRMF01` (72B), `VDBRLG01` (72B header), base-aware `TermAt`/`LastPosition`/`SliceFromOwned`/`PlanReconciliation`.
  - `internal/statemachine/machine.go`: single `atomic.Pointer[PublishedState]` combined publication.
  - `internal/raft`: single-owner `Engine` + `Node` runtime.

## 2. Explicit Phase 10 Exclusions (MUST Remain Disabled)
- Automatic log prefix compaction or deletion of required donor/recipient log generations.
- MVCC history pruning or client session TTL/eviction.
- Administrative arbitrary-file snapshot import or disaster-recovery voter replacement.
- Rolling mixed-binary upgrades (homogeneous offline upgrade only).

## 3. Binary Formats & Limits
- **`VDBSNP01` (128-byte header + `K` cluster bytes + `L` `VDBSTA08` bytes + 32-byte SHA-256 trailer):**
  - Uncompressed, big-endian, exact EOF, header CRC32C (`0..123`), logical digest (`SHA-256(VDBSTA08)`), trailer (`SHA-256(header+cluster+body)`), wire digest (`SHA-256(all N bytes)`).
  - Genesis: `S=T=0`, `L>=74`, total `234+K` bytes (codec-valid; NOT sent on `InstallSnapshot` wire or locally selected).
- **`VDBRMF02` (136-byte single atomic selection manifest):**
  - Replaces `VDBRMF01` (72B) upon first verified checkpoint selection or snapshot install; legacy `VDBRMF01` opens cleanly with `S=0, B=0`.
  - Selects both `raft-log-%020d.bin` and optional `raft-snapshot-%020d.bin` atomically; `B <= S`, hard state independent.
- **Operational defaults:** `max_image_bytes = 256 MiB`, `staging_quota = 512 MiB`, `chunk_bytes = 1 MiB` (max `4 MiB`), `max_inbound_transfer = 1`, `max_local_capture = 1`, `max_outbound_streams = 2`, `decoded_root_budget = 768 MiB`.

## 4. Architectural Decisions
- **ADR-057:** `VDBSNP01` canonical uncompressed envelope wrapping `VDBSTA08` with 4 distinct integrity domains.
- **ADR-058:** Single 136-byte `VDBRMF02` manifest atomically binding log + snapshot pair (no secondary pointer file; legacy `VDBRMF01` read support).
- **ADR-059:** Local checkpoint (`B` unchanged, `S` advances) vs. remote install (`B = S`, old generations retained physically, zero compaction).
- **ADR-060:** Contiguous per-chunk-synced staging, exact duplicate check, `ReceiptStaged` never updates match, idempotent already-selected `ReceiptInstalled` proof.
- **ADR-061:** Conservative install eligibility (`S > A && S >= C`), apply quiesce/fence token, hard-state term/vote preservation, and base-aware Raft recovery.

## 5. Package Layout
- `internal/storage/mvcc/import.go` (`NewRootFromHistory`)
- `internal/session/import.go` (`NewTableFromSnapshots`)
- `internal/statemachine/machine.go` (`ResetToSnapshot`)
- `internal/snapshot/{format.go,import.go,staging.go,capture.go,snapshot_test.go}`
- `internal/raftstore/{manifest_v2.go,store.go}` (base-aware open/verify/local checkpoint/install pair/suffix protection)
- `internal/raft/{types.go,engine.go,node.go,install.go}` (base-aware engine + `InstallSnapshot` handler/sender + install fence + `CaptureTicket`)
- `internal/server/consensus.go` (wire snapshot runtime, local checkpoint helper, truthful capabilities)
- `internal/testkit/snaporacle/` (3-path replay equivalence oracle + negative controls)
- `tests/{snapshot_process_test.go,snapshot_bench_test.go}` (real 3-process acceptance, kills, recovery trials, benchmarks)
- `scripts/phase10/main.go`, `Makefile` (`verify-phase-10`), `docs/spec/recovery-snapshots.md`, `docs/requirements.{json,md}` (`phase: "10"`), `docs/phases/phase-10-report.md`.
