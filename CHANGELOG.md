# Changelog

All notable milestone revisions of VerityDB (`FTTDB-MASTER-01`). Format identifiers (`VDBLOC02`, `VDBRMF02`, `VDBSNP01`, `VDBRLG01`, `VDBSTA08`, `VDBCLI08`, `VDBC`, `VDBRES01`, `VDBAPP01` epoch `8`) are distinct from packaging versions.

## `0.1.0-rc.1` (Phase 15 Audit — Runtime Baseline `2c89920`)

- **Gate Status:** Native Linux `ext4` (`CGO_ENABLED=1`) **`GO`**; Container runtime **`BLOCKED`** (no Docker Engine on host); Overall complete-distribution gate **`NO-GO`**.
- **Compatibility:** Epoch `8` (`VDBAPP01`), manifest `VDBRMF02`, snapshot `VDBSNP01`, log `VDBRLG01`, local WAL `VDBLOC02`, client session `VDBCLI08`. Nonempty incompatible directories fail closed rather than auto-migrating; binary rollback to pre-compaction or pre-epoch-8 executables is not supported.
- **Added in Phase 15:** Release engineering script (`scripts/phase15/main.go`), deterministic allowlisted release packager + detached SHA-256 verification, isolated `-trimpath` double-build check, Phase 15 audit tests (`tests/p15_release_audit_test.go`), updated root `README.md`, `docs/{protocol,storage,sdk,cli,operator-guide,recovery-report,benchmarks,limitations,interview-guide}.md`, `CHANGELOG.md`, and `docs/phases/phase-15-report.md`.
- **Distribution note:** No license file is currently assigned in this repository; redistribution requires explicit authorization from the repository owner. No remote publication or Git tag push has been performed.

## Earlier Milestones (Summaries)

- **Phase 14 (`0.14.0-rc`, `2c89920` / `a2f32f8`):** Independent `internal/testkit/p14verify` linearizability checker (optional/ambiguous ops, collision-free memoization, brute-force cross-check, exact integer-ns nearest-rank p95, manifest SHA-256 auditor), 300-seed Raft+RSM simulation (`78,699` events), `veritycluster demo --scenario post-ack-retry`, 20-trial target + 20-trial exit-gated cohorts, `3×10k` mixed stress, `18` fuzz targets (`41.56M` execs), uninstrumented durable benchmark matrix (`33/33` native PASS).
- **Phase 13 (`0.13.0-obs`, `9ffabcc` / `c0a1bb0`):** Bounded NDJSON observer (`internal/obs`), pure-stdlib Prometheus metrics registry/exporter (`internal/metrics`), isolated fixture fault controller (`internal/faultctl`), independent trace/evidence analyzer (`internal/evidence`), optional loopback `/metrics` ops listener, runbooks (`13/13` native PASS).
- **Phase 12 (`0.12.0-dist`, `23fa62f` / `506942b`):** Public Go SDK (`pkg/client`), passive `verityd health`, automation-ready `verityctl`, native 3-process launcher (`internal/clusterctl`, `cmd/veritycluster`), `Dockerfile` and `docker-compose.yml` (`9/9` native PASS, container `BLOCKED`).
- **Phase 11 (`COMPACT-01`):** Atomic generation-manifest physical log-prefix compaction with pin protection and automatic lagging-follower snapshot fallback.
- **Phase 10 (`SNAP-01/02`):** Canonical `VDBSNP01` recovery images, `VDBRMF02` dual selection, chunked `InstallSnapshot` transfer, and three-path replay equivalence.
- **Phase 09 (`READ-01`):** Logged quorum-committed read barriers (`LINEARIZABLE`), explicit `LOCAL` and `AT_VERSION` reads, and stale-leader rejection.
- **Phase 08 (`SESSION-01`):** Replicated durable client sessions (`VDBAPP01` epoch `8`), immutable 90-byte `VDBRES01` receipts, `ACCEPTED_REPLAY`, `REQUEST_ID_CONFLICT`, `SEQUENCE_GAP`, and durable `VDBCLI08` client files.
- **Phase 07 (`RSM-01`):** Replicated transactional state machine, committed-only apply stream, atomic publication, and `verityd serve`.
- **Phase 06 (`RAFT-01..03`):** Persistent consensus store (`raftstore`), single-owner `raft.Engine`, current-term commit restriction, and reachable earlier-term counterexample.
- **Phase 05 (`NET-01`):** `VDBRPC01` peer wire framing, bounded HTTP peer transport, directional fault simulator, and `raftfix` / `transportfix` fixtures.
- **Phase 04 (`TXN-01`):** Atomic local transactions, checked signed 64-bit arithmetic, deterministic failure taxonomy, and `VDBLOC01 -> VDBLOC02` upgrade.
- **Phase 03 (`MVCC-01`):** Immutable copy-on-write multi-version key histories, pinned `ReadView`, and `VDB-HISTORY-01` export.
- **Phase 02 (`STOR-01`):** Crash-safe local WAL (`local.wal`), exclusive directory lock, OS durability adapters, and `ModeledFS`.
- **Phase 01 (`MODEL-01`):** Static 3-voter config validation, canonical `VDBC` command encoding, typed error taxonomy, and `verityctl model inspect`.
