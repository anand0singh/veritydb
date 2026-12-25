# VerityDB Known Limitations & Roadmap

## 1. Supported Operating Contract

- Static 3-voter Raft cluster (quorum 2), crash/recovery fault model, non-Byzantine trusted members, local/private loopback or isolated container networks.
- Tested authoritatively on WSL2 Linux `ext4` (`linux/amd64`, `go1.27.1`, `CGO_ENABLED=1`).
- Windows native compiles and passes non-`-race` functional tests; `-race` requires CGO on Linux/macOS and POSIX file-sync semantics are authoritatively verified on WSL2 Linux.

## 2. Blocked / Unverified Environments & Licensing

- **Docker Engine / Compose v2 (`BLOCKED`):** Unavailable on both the Windows host and WSL2 guest. `Dockerfile` and `docker-compose.yml` are statically authored and reviewed, but container runtime checks (`P12-DKR-*`, `P13-OPS-10`, `P14-ACC-09`, `P15-REL-09`, `P15-OPS-08`, `P15-REC-10`) remain **`BLOCKED`** — keeping the overall complete-distribution gate **`NO-GO`**.
- **Physical device power-loss:** Verified via (a) real OS process kills on WSL2 `ext4` and (b) modeled stable/volatile `ModeledFS` crash cuts. Real hardware power-cut testing was not performed.
- **No license file assigned:** No open-source or proprietary license has been assigned in this repository; redistribution requires explicit authorization from the repository owner.
- **Unsigned artifacts:** Release bundles carry SHA-256 digests for accidental-tamper detection, not cryptographic code-signing or SBOM/supply-chain attestation.

## 3. Intentional Exclusions & Performance Costs

- **Unbounded logical retention:** Full MVCC history (`RetentionFloor = 0`) and all accepted session results are retained indefinitely; physical log compaction reclaims only redundant physical log entries, so snapshot and total storage continue to grow.
- **Logged read-barrier amplification:** Strong `LINEARIZABLE` reads commit and apply a fresh no-op entry per attempt (`~8×` lower TPS than `LOCAL` reads in Phase 14 measurements).
- **Single-owner & full snapshot rewrite:** Simplifies safety reasoning at the cost of single-leader commit serialization and temporary staging headroom during snapshot generation replacement.
- **Security model:** No TLS, client authentication, RBAC, dynamic membership, rolling epoch upgrades, SQL, cross-request transactions, sharding, or external backup/restore service.
- **Client responsibility:** Exactly-once applies only to database logical request identity (`client_id`, `sequence`, canonical `VDBC` fingerprint) — never to external side effects or a client that discards its own pending identity.
- **Bounded verification:** Finite deterministic simulations (`300` seeds), bounded histories (`200` mixed histories), and `41.56M` fuzz executions provide strong empirical evidence, not a universal formal proof over all executions.

## 4. Roadmap (Not Yet Implemented)

| Future Work | Motivation | Safety Invariant Threatened if Naive |
| --- | --- | --- |
| ReadIndex with fresh quorum heartbeats | Remove no-op write amplification on strong reads | Stale leader returning pre-election data (`P15-INV-15`) |
| Segmented Raft logs & group commit | Lower disk sync overhead & staging footprint | Torn prefix / lost uncommitted suffix (`P15-INV-18/19`) |
| Configurable history pruning & session retirement | Bound long-term logical disk growth | Breaking `AT_VERSION` or duplicate replay (`P15-INV-13/16`) |
| Mutual TLS, auth & RBAC | Harden beyond trusted private networks | Unauthorized peer/client admission (`P15-INV-04`) |
| Joint-consensus dynamic membership | Safe voter add/remove/replacement | Split-brain dual majorities (`P15-INV-05/06`) |
| Populate `HistoryRecordCount` in `EncodeCombinedTo` | Symmetry with `DecodeAndBuild.Summary` | Minor diagnostic discrepancy only |
