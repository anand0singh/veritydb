# VerityDB Fault Model and Threat Boundary

**Document ID:** FTTDB-SPEC-FAULT-01  
**Revision:** 1.0 (Phase 01 Baseline)  
**Parent Contract:** FTTDB-MASTER-01, rev 1.0  

---

## 1. Scope and Assumptions

VerityDB targets a **crash-stop and crash-recovery** fault model over a static three-voter cluster on an ordinary local filesystem (authoritative durability verified on Linux local FS).

### Explicitly Excluded Threats (Out of Scope for v1)
- **Byzantine / malicious replicas:** No protection against forged Raft votes, altered committed entries, or malicious snapshots. CRC32C and SHA-256 detect accidental corruption/truncation only.
- **Unauthenticated untrusted networks:** Local/loopback or isolated private Docker networks are assumed for v1; internet exposure requires TLS with mutual peer authentication, client authn/authz, and secrets management (not present in v1).
- **Majority permanent storage loss:** Loss of durable storage on `>= 2` of `3` voters cannot be recovered automatically.
- **Hardware / filesystem lying about `fsync`:** Process-kill tests validate crash ordering against OS page/process boundaries, not arbitrary controller/disk firmware failures.

---

## 2. Comprehensive Fault Matrix

| Fault ID | Scenario / Injected Fault | Expected Safety Outcome | Expected Availability / Liveness | Observable Evidence Required | Owning Phase |
|---|---|---|---|---|---|
| **FLT-01** | Crash before journal/log append | Command not committed or applied; state unchanged | Recovers cleanly on restart | State matches prefix prior to crash | Phase 02, 06 |
| **FLT-02** | Crash mid-header or mid-record body (torn tail) | Incomplete uncommitted tail detected and truncated to last valid boundary | Node restarts cleanly | Checksum/length error triggers safe tail truncation only | Phase 02, 06 |
| **FLT-03** | Crash after `write()` before `fsync()` | Entry may survive or be absent; if unacknowledged, client outcome is unknown; if committed on majority, later leader repairs | Majority continues; restarted node reconciles | Modeled disk volatile-drop simulation | Phase 02, 10, 13 |
| **FLT-04** | Crash after `fsync()` before peer/client reply | Entry is durable locally; if leader crashed before majority, uncommitted entry may be replaced or committed; if after majority, preserved | Successor commits current-term entry; retry resolves | Retry returns original or newly committed single effect | Phase 06, 08, 14 |
| **FLT-05** | Crash during Raft `(CurrentTerm, VotedFor)` update | Node never votes twice in same term; old incomplete write fails closed or retains prior valid state | Two healthy peers elect/proceed | Stable-vote persistence test | Phase 06 |
| **FLT-06** | Leader killed (`SIGKILL`) immediately after client ACK (`TEST-01`) | Transfer committed and durable on majority; successor preserves prefix and session result; retry returns exact original `OK` and `OutcomeVersion` | Remaining 2 nodes elect successor and resume writes | Post-ack kill-and-retry report + 20-run campaign | Phase 07, 08, 14 |
| **FLT-07** | Isolated stale leader receives strong read or write | Isolated leader cannot form majority barrier or commit; rejects or times out (`ERR_NO_QUORUM` / timeout) | Surviving majority continues independently | Stale-leader read/write rejection test | Phase 06, 09, 14 |
| **FLT-08** | Split vote or asymmetric link failure | At most one leader per term; no split brain | Randomized election timeouts break tie once links heal | Deterministic network simulator | Phase 05, 06 |
| **FLT-09** | Delayed, duplicated, or reordered RPC messages | Stale-term replies ignored; duplicate AppendEntries idempotent; old heartbeat cannot authorize read fence | Normal progress resumes | Deterministic simulator + linearizability checker | Phase 05, 06, 09 |
| **FLT-10** | Follower offline across log compaction threshold | Leader sends verified recovery snapshot + suffix; follower installs all histories & session records | Majority stayed available; follower catches up | Offline-follower compaction test | Phase 11 |
| **FLT-11** | Crash during snapshot transfer, staging, or manifest rename | Orphan staging files ignored; selected generation remains intact and consistent | Node restarts from prior valid generation | Crash-at-manifest-rename test | Phase 10, 11 |
| **FLT-12** | Corrupted committed prefix or missing manifest file | **Fail closed:** node halts/marks unhealthy; never silently drops committed entries | Remaining majority operates; operator rebuilds node | Corruption-detection negative test | Phase 02, 11 |
| **FLT-13** | Two of three nodes unavailable (no quorum) | Isolated single node refuses new strong writes and strong reads | Unavailable until majority restored (expected) | No-quorum refusal test | Phase 06, 09, 14 |
| **FLT-14** | Client retries after timeout / cancel / SDK crash | Pending `(ClientID, Sequence)` preserved; same payload yields cached outcome; different payload yields `ERR_REQUEST_ID_CONFLICT`; new random ID warned | Idempotent resolution once cluster reachable | SDK durable session & conflict tests | Phase 08, 12 |

---

## 2.1 Phase 02 Single-Node Local Storage Addendum

| Fault ID | Local Scenario / Injected Fault | Expected Safety Outcome | Observable Evidence |
|---|---|---|---|
| **FLT-P02-01** | Process killed before append, mid-header, mid-payload, or mid-trailer | Valid contiguous prefix intact; incomplete tail passing strict prefix feasibility truncated atomically on reopen; contradictory short tail fails closed (`ERR_CORRUPTION`) | `P02-CRASH-01..03`, `P02-REC-02..03` |
| **FLT-P02-02** | Process killed or `Sync` fails after complete frame write | If volatile bytes lost, prior prefix recovers cleanly; if complete valid frame survived on disk or `Sync` stabilized before error return, frame replays deterministically once (never treated as guaranteed absent) | `P02-CRASH-04..05`, `P02-IO-03..04`, `P02-REC-06` |
| **FLT-P02-03** | Process killed after publication or after external ACK | Reopened store recovers complete acknowledged prefix including updates/deletes; `LOCK` released by kernel without deleting file | `P02-CRASH-06..07`, `P02-OWN-04` |
| **FLT-P02-04** | Interrupted `CreateLocal` (`local.wal.init` present, rename/dir-sync failure) | Never returns ready store; unresolved staging file refuses auto-overwrite; if valid installed `local.wal` exists without staging residue, explicit `OpenLocal` validates and stabilizes it | `P02-OWN-06..07` |
| **FLT-P02-05** | Complete corrupt final or middle frame / non-EOF read I/O error | Fail closed (`ERR_CORRUPTION` / `ERR_IO`), zero truncation, no resynchronization on later `VL01` bytes | `P02-REC-04..05`, `P02-IO-06` |
| **FLT-P02-06** | Limitation: artificial loss of previously acknowledged durable prefix | Indistinguishable on disk from an earlier boundary or valid torn suffix because `local.wal` has no external ack sidecar; outside supported crash-only model | Documented limitation in `local-storage.md` |

---

## 2.2 Phase 04 Transaction & `v1 -> v2` Upgrade Addendum

| Fault ID | Local Scenario / Injected Fault | Expected Safety Outcome | Observable Evidence |
|---|---|---|---|
| **FLT-P04-01** | Process killed during `KindTxn` prepare, partial header, partial `VDBC` payload, or partial trailer | Contradictory incomplete `KindTxn` tails fail closed (`ERR_CORRUPTION`); provably valid extendable prefixes repair cleanly to `S(v)` on reopen with zero partial debit/credit | `P04-FMT-05..06`, `P04-REC-07` |
| **FLT-P04-02** | Write/Sync failure or crash after complete `KindTxn` write before `Sync()` / post-sync publication | Write/sync failure poisons `LocalStore` (`ERR_STORAGE_FAILURE`/`ERR_POISONED`) with no false terminal outcome; reopen recovers either complete `S(v)` (lost volatile suffix) or complete `S(v+1)` (if full frame survived or synced), never half a transaction | `P04-REC-06..08`, `P04-CON-02` |
| **FLT-P04-03** | Crash or injected error during `UpgradeLocal` before `RenameReplace` | Old authoritative `VDBLOC01` `local.wal` remains completely intact; leftover `local.wal.upgrade` fails closed until explicit cleanup (`DiscardUpgradeStaging`) | `P04-REC-02..04` |
| **FLT-P04-04** | Crash or `SyncDir` failure immediately after `RenameReplace` before confirmation | Modeled filesystem tests both crash-consistent directory outcomes (complete old `v1` or complete synced new `v2` preserving every history and index); caller receives uncertain `ERR_STORAGE_FAILURE` rather than false `UPGRADED` | `P04-REC-03..04` |
| **FLT-P04-05** | Post-commit stdout delivery error or manual same-`(ClientID, Sequence)` resubmission | Committed boundary remains durable; CLI never rolls back or retries automatically. Manual resubmission of identical `(ClientID, Sequence)` in Phase 04 executes as a fresh boundary (explicit pre-Phase-08 contract) | `P04-ADM-06`, `P04-INT-07` |

---

## 3. Acceptance Scenario Contract (Deferred to Phase 14/15; Defined Now)

The mandatory end-to-end recovery acceptance test (`TEST-01` / `TEST-02`) will execute in Phase 14/15 with:
1. Fresh 3-node cluster with distinct directories/identities and recorded configuration/build metadata.
2. Atomic initialization (`A=1000`, `B=300`, total `1300`) verified by one multi-key `LINEARIZABLE` snapshot read.
3. Client `X` (`Sequence=1`) executes atomic transfer `125` from `A` to `B`; record `OutcomeVersion = V` and serving leader identity.
4. Supervisor executes abrupt process kill (`SIGKILL`-equivalent) against the exact serving leader immediately after client receives `OK`; record monotonic ACK timestamp, kill request timestamp, and process-exit timestamp.
5. Surviving quorum elects a successor; retry using identical `(ClientID=X, Sequence=1, canonical bytes)` verifies original `OK` and `OutcomeVersion == V` (even if duplicate log entry lands at index `> V`).
6. Independent fresh client writes a separate probe key starting post-kill; measure time from confirmed failure (and from kill initiation) to first committed-and-applied fresh write.
7. One strong multi-key read verifies `A == 875`, `B == 425`, total `1300`, both key mutation versions `== V`, and snapshot version `>= V`.
8. Restart killed node, verify convergence/hash equality at matching boundary, and verify conflicting payload with `(X, 1)` returns `REQUEST_ID_CONFLICT` without mutating balances.
