# Phase 15 Final Release Audit Report (`FTTDB-P15-01`)

- **Candidate:** `0.1.0-rc.1` (`phase-14` / `0.14.0-rc`, `VDBAPP01` epoch `8`)
- **Audit revision:** `58bf7b5` (`dirty_tree: false`, source tree SHA-256 `6f7de7f62390ff6207356b5e68f6c544f298b43f53ba20adb2186a315fb9de0b`)
- **Runtime baseline (unchanged code equivalence):** `2c89920` (Phase 14 campaign `20261225T003209Z-506`, `33/33` native checks PASS, `0` failures, `0` races, `41,562,135` fuzz execs, `87/87` SHA-256 verified artifacts)
- **Phase 15 audit run ID:** `20261225T010727Z-559` (`linux/amd64`, `go1.27.1`, `CGO_ENABLED=1`, `2026-12-25T01:07:27Z`)
- **Artifacts:** `artifacts/phase-15/58bf7b5/20261225T010727Z-559/` (`decision.json`, `release/manifest.json`, `release/SHA256SUMS`, `release/veritydb-0.1.0-rc.1-linux-amd64.tar.gz`)
- **Native Gate Decision:** **`GO`** (`14/14` native checks PASS, `0` failures)
- **Container Runtime Gate Decision:** **`BLOCKED`** (`docker` / Compose v2 absent on Windows host and WSL2 guest)
- **Final Release Decision:** **`NO_GO`** (per `FTTDB-P15-01` §12.1–12.2, required container runtime checks `P15-REL-09`, `P15-OPS-08`, and `P15-REC-10` remain unexecuted and cannot be waived)
- **Publication / Signing / License:** `published_remotely: false`, `signed: false`, `license_assigned: false` (no remote tags, pushes, or license assignment performed).

## 1. Bit-Identical Reproducible Release Binaries (`-trimpath -buildvcs=false`, `linux/amd64`, `CGO_ENABLED=1`)

| Binary | Size (bytes) | Build A & Build B SHA-256 | Bit-Identical |
| --- | ---: | --- | :---: |
| `verityd` | 13,069,830 | `8028d660e72d5e7a814710b8b96d9c1eb2eace445d85443ff0061e0afd0e2d47` | **YES** |
| `verityctl` | 11,678,534 | `e5c10cf734d31e44c12686c936babc89701ece1c74cee62cc33d75b752d690da` | **YES** |
| `veritycluster` | 11,306,156 | `62dc75c8055a14fd51e95b2cfaec54492727280b81f4ee62e94eb0c37895e9f3` | **YES** |

- **Release archive:** `veritydb-0.1.0-rc.1-linux-amd64.tar.gz` (`20,441,894` bytes, `19` allowlisted files verified on extraction, SHA-256 `e988cfed29fafa455d6b56cd4a4cff7eeae816271b3988ef0e526cecf24a6f2a`, zero symlinks, zero fixture binaries, unsigned).

## 2. Phase 15 Audit Check Results (`20261225T010727Z-559`)

| Check | Stage | Duration | Status |
| --- | --- | ---: | --- |
| `build_a/b_{verityd,verityctl,veritycluster}` | build | 4,143 ms total | PASS (6/6) |
| `reproducible_double_build` | build | — | PASS (all 3 bit-identical) |
| `example_sdk_quickstart_build` | build | 615 ms | PASS (public `pkg/client` only) |
| `release_fault_surface_refusal` | build | — | PASS (`--enable-faults`, `partition` refused) |
| `veritycluster_post_ack_demo` | demo | 1,350 ms | PASS (`ok: true`, `node-1 -> node-3`) |
| `phase14_independent_evidence_audit` | evidence | 404 ms | PASS (`87` files + both `20`-trial cohorts recomputed `GO`) |
| `test_p15_docs_privacy_sdk` | docs | 3,199 ms | PASS (links, privacy, SDK isolation, archive negative controls) |
| `test_requirements_registry` | docs | 836 ms | PASS (`P15-INV-01..30` AST-verified) |
| `release_archive_pack_and_verify` | release | 1,004 ms | PASS (`19/19` extracted digests verified) |
| `docker_container_runtime` | container | 0 ms | **BLOCKED** (no `docker` binary) |

## 3. Live Release-Binary Post-Ack Leader-Kill Demo (`decision.json`)

- **Command:** `veritycluster demo --scenario post-ack-retry --verityd ./build-a/verityd --json`
- **Observed:** `cluster_id: 4aa9a863-4259-4346-88f0-7cfb5d69d88d`, `init_version: 3`, `transfer_version: 4`, `ack_term: 1`, `killed_leader: node-1`, `successor_leader: node-3`, `replay_carry_version: 6`, `orig_result_sha256 == replay_result_sha256` (`639bd98e08543eed0ce8b9052a36484ca8c0c8dec861a887d2d96cd0c75fb6fe`), `final_a: 875`, `final_b: 425`, `final_sum: 1300`, `mut_ver_a: 4`, `mut_ver_b: 4`, `hist_before: 1000/300`, `conflict_rejected: true`, `fresh_probe_version: 7`, `rejoin_converged: true`, `kill_minus_ack_ms: 0.0107`, `exit_minus_kill_ms: 2.6319`, `replay_minus_kill_ms: 380.9683`, `fresh_minus_kill_ms: 381.3338`.

## 4. Prior Gates Intake & Provenance

| Phases | Evidence Reference | Disposition |
| --- | --- | --- |
| Phase 01–11 | `docs/phases/phase-01-report.md` .. `phase-11-report.md` + full `go_test_race_all` inside `20261225T003209Z-506` | PASS (native Linux `ext4`, `-race`) |
| Phase 12 | `docs/phases/phase-12-report.md` (`20261224T193826Z-475`, `9/9` native PASS) | Native `GO`, Container `BLOCKED` |
| Phase 13 | `docs/phases/phase-13-report.md` (`20261225T001203Z-467`, `13/13` native PASS) | Native `GO`, Container `BLOCKED` |
| Phase 14 | `docs/phases/phase-14-report.md` (`20261225T003209Z-506`, `33/33` native PASS, independently re-verified) | Native `GO`, Container `BLOCKED` |
| Phase 15 | `artifacts/phase-15/58bf7b5/20261225T010727Z-559/decision.json` (`14/14` native PASS) | Native `GO`, Container `BLOCKED`, Final **`NO_GO`** |

## 5. Deliverables & Documentation Index

- Root & release notes: `README.md`, `CHANGELOG.md`, `Makefile` (`verify-phase-15*`)
- Architecture & references: `docs/architecture.md`, `docs/protocol.md`, `docs/storage.md`, `docs/sdk.md`, `docs/cli.md`, `docs/operator-guide.md`, `docs/adr/README.md`
- Reports & portfolio: `docs/recovery-report.md`, `docs/benchmarks.md`, `docs/limitations.md`, `docs/interview-guide.md`, `docs/requirements.json`, `docs/requirements.md`
- Audit automation: `scripts/phase15/main.go`, `tests/p15_release_audit_test.go`

## 6. Blockers, Limitations & Minimum Path to Full `GO`

1. **Docker Engine / Compose v2 (`BLOCKED`):** On a Docker-enabled Linux host, execute `make verify-phase-12-container`, `make verify-phase-13-container`, `make verify-phase-14-container`, and `make verify-phase-15-container` plus the Compose quickstart and container recreation/failover scenario in `docs/guides/compose-quickstart.md`.
2. **License & signing:** Assign an authorized license file before public redistribution; add cryptographic signing / SBOM if external binary distribution is desired.
3. **Scope boundaries:** Trusted local/private networks only; crash/recovery among 3 static non-Byzantine voters; full logical history/session retention; no TLS/auth/SQL/dynamic membership/physical power-loss certification.
