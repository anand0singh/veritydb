# VerityDB Recovery Report (Candidate `0.1.0-rc.1` / Baseline `2c89920`)

- **Authoritative Campaign:** `20261225T003209Z-506` (`FTTDB-P14-01`)
- **Source Revision:** `2c89920` (`dirty_tree: false`, source tree SHA-256 `8ad44704eb2a982df8e4917ff5351139738f0ca3bd9015b0d36c2cbe646810b8`)
- **Environment:** `linux/amd64`, `Linux 6.18.33.2-microsoft-standard-WSL2`, `Intel Core i5-10300H` (8 logical CPUs), `7.7Gi` RAM, `/dev/sdd ext4`, `go1.27.1`, `gcc 15.2.0`, `CGO_ENABLED=1`
- **Fault Semantics:** Real OS process termination (`kill-node` via `clusterctl` verified OS handle) for acceptance/recovery cohorts; `internal/testkit/raftfix.LinkRelay` for directional network partitions; `ModeledFS` for modeled stable/volatile disk crash cuts. Physical power-loss testing is **not** performed.
- **Container Status:** `BLOCKED` (no Docker Engine on host or WSL2 guest).

## 1. Named Post-Ack Leader-Kill Experiment (`TestPostAckLeaderFailureRetryExactlyOnce`)

Raw evidence: `artifacts/phase-14/2c89920/20261225T003209Z-506/acceptance/named_post_ack.json`

| Field | Expected | Observed |
| --- | --- | --- |
| Cluster ID | unique UUID | `a8b66dea-8d7f-48fa-b0c6-7fc8a51f2f86` |
| Initial accounts (`acct:A`, `acct:B`) | `1000`, `300` | `init_version: 3` |
| Transfer `X/1` (`125`, `A -> B`) | `OK` at `V` | `transfer_version: 4`, `ack_term: 1`, `orig_result_sha256: 30e95d34ce81ea037815431e83ad31612dca3cf513f9c8fbc6e21ec9a51f4179` |
| Killed serving leader | exact ack node | `node-1` (`kill_minus_ack: 5.4 µs`, `exit_minus_kill: 2.511 ms`) |
| Successor leader & replay | `ACCEPTED_REPLAY`, `carry > V`, byte-identical | `node-3`, `replay_carry_version: 7`, `replay_result_sha256` identical (`30e95d34...`) |
| Post-retry strong `GetMany` (`A`, `B`, sum) | `875`, `425`, `1300` | `875`, `425`, `1300` |
| Key mutation versions (`mut_ver_a`, `mut_ver_b`) | `V`, `V` (`4`, `4`) | `4`, `4` (`accepted_effects_x1: 1`) |
| Altered-payload conflict on `X/1` | `REQUEST_ID_CONFLICT` | `conflict_rejected: true` |
| Restart killed member & converge | common applied cut | `rejoin_converged: true` |
| Concurrent independent fresh probe | new key post-kill | `fresh_probe_effect_ver: 5`, `fresh_minus_kill: 1483.21 ms`, `fresh_minus_exit: 1480.70 ms` |
| Separate no-quorum refusal + heal | `P14-INV-18` PASS | PASS (`invariants_passed` includes `P14-INV-18`) |
| Disposition | `VALID_SUCCESS` | **`VALID_SUCCESS`** (`cleanup_ok: true`) |

Shipped release CLI confirmation (`acceptance/demo_cli_output.json`): `veritycluster demo --scenario post-ack-retry --json` exited `0` (`node-1 -> node-3`, `V=4`, `carry=6`, `A=875`, `B=425`, `sum=1300`, `result_bytes_match=true`, `conflict_rejected=true`, `rejoin_converged=true`, `replay=458.17 ms`, `fresh=458.44 ms`).

## 2. Dual 20-Trial Recovery Cohorts (Not Pooled)

Raw summaries: `acceptance/target_summary.json` and `acceptance/exit_gated_summary.json` (each trial stored individually under `target_trials/` and `exit_gated_trials/`). Percentile method: exact integer-nanosecond sort, midpoint median (`n` even), nearest-rank `p95 = x[ceil(0.95*n)-1]` (rank `19` for `n=20`).

| Cohort | Planned / Attempted / Valid / Success | Timeouts / Fails / Invalid / Preceded Exit | Metric | Min (ms) | Median (ms) | p95 (ms) | Max (ms) |
| --- | :---: | :---: | --- | ---: | ---: | ---: | ---: |
| `post_ack_target` (`P14-ACC-02/03`) | `20 / 20 / 20 / 20` | `0 / 0 / 0 / 0` | `replay_minus_kill` | 376.238 | 405.289 | 535.226 | 538.549 |
| `post_ack_target` (`P14-ACC-02/03`) | `20 / 20 / 20 / 20` | `0 / 0 / 0 / 0` | `fresh_minus_kill` | 376.468 | 405.423 | 535.007 | 538.103 |
| `post_ack_target` (`P14-ACC-02/03`) | `20 / 20 / 20 / 20` | `0 / 0 / 0 / 0` | `fresh_minus_exit` | 374.221 | 403.223 | 532.652 | 535.731 |
| `exit_gated_fresh` (`P14-ACC-04`) | `20 / 20 / 20 / 20` | `0 / 0 / 0 / 0` | `fresh_minus_exit` | 349.109 | 407.223 | 525.659 | 962.204 |

- **Leader distributions:** `post_ack_target` killed `node-1: 16, node-2: 4`, successor `node-1: 3, node-2: 6, node-3: 11`; `exit_gated_fresh` killed `node-1: 19, node-2: 1`, successor `node-2: 9, node-3: 11`.
- **Nonbinding master local targets (`median < 2s`, `p95 < 5s`):** **`PASS`** on both cohorts (`~0.41s` median, `~0.53s` p95). These reflect the reference election timer configuration (`350..650 ms`) on an idle local loopback WSL2 cluster and are not cross-host or WAN guarantees.

## 3. Fault Matrix Coverage Summary

| Fault Class | Primary Evidence Type | Test / Evidence |
| --- | --- | --- |
| Follower crash before / after durable append | Real process + `raftfix` + `ModeledFS` | `TestP06INT02AbruptFollowerCrashBeforeAndAfterAppendSync`, `TestP07REC01Namespaces04FollowerCrash06CommitKill07PublishKill09Corrupt` |
| Leader crash before majority / after quorum before apply | Real process + `raftsim` | `TestP06INT03LeaderFailureBeforeDurableMajority`, `TestP06INT04MajorityStoredReplyLostLeaderCrash`, `TestP14RFT10_TransitionOrderRacesAndCleanup` |
| Response loss after apply + client crash (`PENDING` / `RESULT_READY`) | Real process + `VDBCLI08` | `TestP08INT03And04ResponseLossClientCrashAndRejectedReplay`, `TestP12SES05_ResultPersistFailedSeparatesRemoteAcceptance` |
| Post-ack leader kill + retry + conflict | Real process (`verityd` + `pkg/client`) | `TestPostAckLeaderFailureRetryExactlyOnce`, `TestP14ACC02_TwentyValidTargetTrials` |
| Isolated stale former leader + asymmetric links | Real process + `raftfix.LinkRelay` | `TestP09INT01And02_IsolatedStaleLeaderVsSuccessorWrite`, `TestP13OPS03_And_EVD06_MinorityStaleLeaderAndTelemetryModes` |
| Reachable earlier-term majority counterexample | Deterministic real-engine `raftsim` | `TestP06CMT04ReachableOldTermCounterexample` |
| Split vote, duplicate/delayed/reordered RPCs | `300`-seed `raftsim` (`78,699` events) | `TestP14RFT09_ThreeHundredSeedScheduleCampaign`, `TestP06ELC12GeneratedElectionSafety` |
| Offline follower below compacted base + `InstallSnapshot` | Real process + `VDBRMF02` | `TestP11INT01_AutoOfflineFollowerCompactionAndCatchUp`, `TestP10INT01_MultiChunkSnapshotInstallAndNoCompaction` |
| Interrupted manifest replacement / corrupt selected file | Real kill + `ModeledFS` | `TestP10INT03_KillBeforePublishAndPostInstallRestart`, `TestP11INT04_KillAfterCompactionManifestSyncBeforePublish`, `TestP11DUR05_06_07_08_PinProtectionReclamationOrphansAndCorruptFailClosed` |
| No quorum + restore majority | Real process | `TestPostAckLeaderFailureRetryExactlyOnce`, `TestP09INT03_MajorityAndNoQuorum` |
| Container runtime recovery (`P15-REC-10`) | Docker / Compose | **`BLOCKED`** (no Docker Engine installed) |
