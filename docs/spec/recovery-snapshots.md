# VerityDB Recovery Snapshots & Installation (`FTTDB-P10-01`)

Normative implementation summary for Phase 10 (Milestone 10 of 15).

## 1. Snapshot Envelope (`VDBSNP01`)
- Uncompressed canonical big-endian envelope (`internal/snapshot/format.go`, `internal/snapshot/import.go`):
  - Bytes `0..127`: 128-byte fixed header (`VDBSNP01`, version `1`, semantics epoch `8`, reserved flags `0`, `last_index`, `last_term`, `history_floor=0`, `cluster_len`, reserved `0`, `body_len`, `voter_set_digest[32]`, `logical_body_sha256[32]`, `total_image_len`, `header_crc32c`).
  - Bytes `128..128+K`: exact `cluster_id` bytes.
  - Bytes `128+K..128+K+L`: exact canonical `VDBSTA08` combined state bytes (MVCC history + durable client session table) exported via two-pass streaming `session.ExportCombinedStateTo`.
  - Bytes `N-32..N`: 32-byte trailer SHA-256 over bytes `0..(N-32)`.
- Four integrity domains verified on decode: header CRC32C, logical `VDBSTA08` SHA-256, trailer SHA-256, and whole-image wire SHA-256.
- Cross-section semantic validation ensures effective MVCC mutation counts per version match accepted OK session records, and independent re-export digest verification confirms canonical round-trip equivalence.
- `VDBAPP01` semantics epoch remains **`8`**.

## 2. Atomic Dual-Selection Manifest (`VDBRMF02`)
- Fixed 136-byte big-endian record at `raft-manifest.bin` (`internal/raftstore/manifest_v2.go`):
  - Selects both `raft-log-%020d.bin` (`selected_generation`, `base_index`, `base_term`) and optional `raft-snapshot-%020d.bin` (`snapshot_generation`, `snapshot_index`, `snapshot_term`, `snapshot_length`, `snapshot_sha256`).
  - Backward read compatibility preserved for legacy 72-byte `VDBRMF01` (`B=S=0`, no snapshot).
- **Local checkpoint** (`SelectLocalCheckpoint`): upgrades `raft-manifest.bin` to `VDBRMF02`, sets snapshot metadata at `(S, T)`, preserves `BaseIndex` and `selected_log_generation`, and retains all log entries.
- **Remote install** (`InstallSnapshotPair`): writes a new compatible `VDBRLG01` generation at base `(S, T)`, retains matching suffix entries when `term(S) == T`, discards only incompatible uncommitted suffixes logically, **retains all old physical log and snapshot files**, preserves `hardstate.bin` untouched, and flips `raft-manifest.bin` atomically last.

## 3. Chunked Transfer & Conservative Install Rules
- Reuses existing `VDBRPC01` `MethodInstallSnapshot` on `/peer/v1/snapshot-chunk` (128-byte header, 40-byte receipt, max 4 MiB chunk).
- Bounded `StagingManager` (`internal/snapshot/staging.go`): at most 1 active inbound stream per receiver, contiguous prefix starting at offset `0`, per-chunk `Sync()`, exact-byte comparison on duplicates, immediate abort on differing duplicate or higher-term preemption.
- Final install eligibility (`internal/raft/install.go`):
  - Exact idempotent proof returns `ReceiptInstalled` if already selected with matching `(S, T, len, wireSHA)`.
  - Requires `S > A` (confirmed applied) and `S >= C` (known commit); fails closed on committed term mismatch at `S == C`.
  - Heavy `DecodeAndBuild` runs outside the owner goroutine; consumer worker is quiesced and `applyGen` is incremented before `InstallSnapshotPair` and `statemachine.ResetToSnapshot`.
  - `ReceiptStaged` never advances leader `matchIndex`. `ReceiptInstalled` is emitted only after durable `VDBRMF02` selection and published root reset succeed.

## 4. Explicit Phase 10 Exclusions (Deferred)
- Automatic log prefix compaction and deleting donor or old recipient log/snapshot generations (Phase 11).
- MVCC history pruning and session TTL/eviction.
- Arbitrary-file administrative restore and dynamic membership.
- Cluster launcher and identity-preserving retry SDK packaging (Phase 12).
