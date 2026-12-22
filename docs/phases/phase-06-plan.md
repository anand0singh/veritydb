# VerityDB Phase 06 Execution Plan

**Specification:** `FTTDB-P06-01`, revision 1.0  
**Parent Baseline:** `FTTDB-MASTER-01` (`main` @ `b7e3a49e91c1adcbf010d768175e40d33f28fb7c` + Phase 05 working tree verified in `artifacts/phase-05/20261216T121021Z/manifest.json`)  
**Host Environment:** `go1.27.1 windows/amd64` (`CGO_ENABLED=0`; Linux `-race` & POSIX `SIGTERM`/`fsync(dirfd)` authoritative sign-off explicitly tracked as `BLOCKED` on Windows)  

---

## 1. Verified Prerequisites Baseline

1. **Phases 01–04 (`b7e3a49`):** `verityd` config/capabilities, `internal/model` (`VDBC` v1 canonical codec), `internal/config` strict JSON loader, `internal/storage/journal` (`VDBLOC01`/`VDBLOC02`, OS `LOCK`/`flock`/`LockFileEx`, symlink checks, `RenameNoReplace`/`RenameReplace`, `SyncDir`), `internal/storage/mvcc` immutable COW roots, and `internal/transaction.Prepare` atomic KV evaluator all pass non-race checks (`NO-GO` on Windows solely due to blocked `-race` and non-Linux FS).
2. **Phase 05 (`20261216T121021Z`):** Bounded HTTP/1.1 peer RPC transport (`VDBRPC01` v1 over `/peer/v1/rpc` & `/peer/v1/snapshot-chunk`, 7-tuple correlation, copy-on-decode slice ownership, control reserve slots, `NormalPeerHandler`, `TransportRuntime`, `Simulator`, `verityfixd`, `FaultProxy`) passes all 27 non-race manifest checks (`77` requirement IDs `PASS`, `4` concurrency IDs `BLOCKED` on `-race`, `NO_GO`).

---

## 2. Package Architecture & Dependency Boundaries

```text
cmd/verityd (version, capabilities, config check, transport, consensus init|verify|run)
          |
          +----> internal/server (TransportRuntime & ConsensusRuntime; truthful /v1/status & /health/*)
          |            |
          |            +----> internal/transport/httppeer (VDBRPC01 HTTP/1.1 client/server)
          |            +----> internal/raft (single-owner Node + deterministic Engine)
          |                         |
          |                         +----> internal/raftstore (VDBRID01, VDBRHS01, VDBRMF01, VDBRLG01)
          |                         |            |
          |                         |            +----> internal/fsutil (OS lock/fsync/rename, no storage deps)
          |                         +----> internal/transport + wire + model + config
          |
internal/storage / journal / transaction / mvcc (Phase 04 local mode, untouched; journal aliases fsutil)
internal/testkit/raftfix + cmd/verityraftfixd (isolated test-only fixture, proposals, transcript & failpoints)
internal/transport/sim (extended deterministic 3-engine Raft + ModeledFS simulator & independent oracle)
```

**Isolation Guarantee:** Production binaries and core libraries (`cmd/verityd`, `internal/server`, `internal/transport/...`, `internal/raft`, `internal/raftstore`, `internal/fsutil`) NEVER import `internal/storage*` (local WAL/MVCC), `internal/transaction`, `internal/testkit*`, or `internal/transport/sim`. Phase 05 `pkg_isolation_audit` remains `PASS`.

---

## 3. Persistence & Crash-Safe Storage Strategy (`internal/raftstore`)

1. **Distinct Consensus Directory Format (never mixes with `local.wal`):**
   - `LOCK`: OS exclusive lock (`internal/fsutil` -> `flock(LOCK_EX|LOCK_NB)` on Linux, `LockFileEx` on Windows), held for store lifetime (`Init`, `Open`, read-only `Verify`).
   - `identity.bin` (`VDBRID01` v1, `52 + C + N` B): cluster UUID, local `NodeID`, and domain-tagged SHA-256 voter-set digest over sorted static voters (excluding timing/addrs/tokens). File SHA-256 (`identityDigest`) is carried in hard state, manifest, and log headers.
   - `hardstate.bin` (`VDBRHS01` v1, `72 + VoteLen` B): monotonic `CurrentTerm` + `VotePresent` + `VotedFor`, replaced atomically via temp file + `Sync` + `Close` + `RenameReplace` + `SyncDir`. Store rejects same-term vote changes/clearing and term regression, poisoning itself on any post-admission I/O error.
   - `raft-manifest.bin` (`VDBRMF01` v1, `72` B): points to one validated `SelectedGeneration >= 1`, `BaseIndex == 0`, `BaseTerm == 0` (nonzero base refused in Phase 06).
   - `raft-log-%020d.bin` (`VDBRLG01` v1, `72` B header + sequential `24+PayloadLen+4` B Castagnoli `CRC32C` records matching `wire.EntryKindNoop=1` / `EntryKindUserTxn=2` canonical `VDBC` v1 bytes).
2. **Write & Replacement Paths:**
   - **Normal append:** append checked contiguous entries at verified offset, `Sync()` before success response; any write/sync error poisons the store (`ErrStorageFailure`/`ErrPoisoned`).
   - **Conflicting suffix replacement:** construct new generation `raft-log-%020d.bin.tmp` with retained prefix + new suffix, `Sync`, `Close`, `RenameNoReplace` to final generation file, `SyncDir`, write/sync `raft-manifest.bin.tmp`, `RenameReplace` onto `raft-manifest.bin`, `SyncDir`, swap handle/index, close previous generation handle. Unmanifested orphans/temps never auto-replay; `Open` truncates only eligible incomplete final append suffixes (`ScanIncompleteTail`) and fails closed on complete corruption, noncanonical commands, or missing/mismatched files.

---

## 4. Consensus Engine, Concurrency Model & Wire Integration (`internal/raft`)

1. **Dual-Layer Design:**
   - **`raft.Engine`:** Synchronous, wall-clock-free, deterministic state machine with zero goroutines or I/O. Every transition returns explicit outbound effects (`OutboundRPC`, timer schedules, waiter completions, feed wakeups) strictly *after* durable `ConsensusStore` synchronization succeeds.
   - **`raft.Node`:** Single owner goroutine reading prioritized/bounded queues (`controlCh` cap 256 for RPCs, correlated responses, timers, consumer acks; `proposalCh` cap 128 so client proposal floods cannot starve heartbeats/elections/higher-term observations), running outbound `PeerCaller.Call` on bounded workers outside owner, and feeding an immutable ordered commit consumer asynchronously.
2. **Key Protocol Rules:**
   - **Elections:** Term-first freshness (`lastTerm`, then `lastIndex`); persist `(CurrentTerm+1, Self)` before emitting `RequestVote`; persist `(Term, VotedFor)` before returning `VoteGranted=true`; unique election/timer generations; distinct voter-set count reaching quorum 2/3.
   - **Leadership:** Unique internal `EntryKindNoop` appended and synced before self-match updates; remote `matchIndex` resets to `0`, `nextIndex` to `preNoopLast + 1`; max one active `AppendEntries` per configured peer at a time.
   - **Reconciliation & Commitment:** Pure `PlanReconciliation` rejects missing/mismatched prefix with durable hints, refuses overwriting locally known commit or same-term/index byte mismatches (fail closed), advances `matchIndex` strictly to verified `prevIndex + len(Entries)`, advances leader `commitIndex` only to `N > commitIndex` where `>= 2` voters match `>= N` AND `TermAt(N) == currentTerm`. Restart resets `commitIndex` and `consumedIndex` to `0` until re-established by valid leader/current-term commits.

---

## 5. Verification Layers & Milestones

| Layer | Scope | Artifacts / Tests |
|---|---|---|
| Formats & Storage | `P06-DUR-01..12` | `internal/raftstore`: independent goldens, `ModeledFS` crash cuts, lock contention across processes, fuzzing |
| Pure & Single-Node Engine | `P06-ELC-01..11`, `P06-APP-01..10`, `P06-CMT-01..03, 05..09, 11..12` | `internal/raft`: exhaustive vote freshness, quorum vectors, hint bounds, stale attempt rejection, consumer feed |
| Deterministic Cluster Sim & Oracle | `P06-ELC-12`, `P06-CMT-04`, `P06-CMT-10`, `P06-INT-09..10` | Real `3 x Engine + raftstore(ModeledFS) + VDBRPC01` codec, independent `RaftOracle`, Section 9.3 counterexample both branches, >= 100 generated seeds |
| Real 3-Process & Crash Suite | `P06-INT-01..08, 11` | `verityd consensus init/verify/run` + isolated `verityraftfixd` + `FaultProxy`, crash checkpoints, leader-kill-to-commit trials, truthful `/v1/status` |
| Gate & Report | `P06-INT-12` | `scripts/phase06` (`make verify-phase-06`), `manifest.json`, benchmarks, `docs/phases/phase-06-report.md` |
