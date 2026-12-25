# VerityDB Engineering Interview Guide

## 1. The Core Problem & Architecture

VerityDB is a zero-dependency Go three-voter Raft transactional key-value store designed for inspectability and verifiable crash safety. Instead of wrapping an existing database or separating consensus from state mutation, a single Raft owner sequences every user command (`VDBC`) and internal barrier no-op, delivering committed-only consecutive entries into an immutable copy-on-write MVCC root combined with a replicated client-session table (`VDBAPP01` epoch `8`).

## 2. Key Design Decisions & Why

- **Why persistent `(CurrentTerm, VotedFor)` before replying to `RequestVote`?** Otherwise a voter can grant a vote, crash, forget it voted, and vote for a competing candidate in the same term — allowing two leaders (`P15-INV-05`).
- **Why the current-term commitment restriction?** Counting replicas of an earlier-term entry is unsafe: a later leader with a higher-term entry can legally win election and overwrite that earlier-term entry. Verified via the reachable 3-voter schedule in `TestP06CMT04ReachableOldTermCounterexample`.
- **Why replicate the session table instead of keeping a local LRU cache?** After leader failover, a follower promoted to leader must return the exact original 90-byte `VDBRES01` result and original `OutcomeVersion` even after later state changes or log compaction (`P15-INV-12/13`).
- **Why distinguish `original_version` from `carrying_entry_index`?** The first execution commits and mutates keys at version `V` (`original_version = carrying_entry_index = V`). A later network retry is ordered at a higher Raft index `C > V` (`carrying_entry_index = C`), produces **zero** state mutations, and returns the immutable `original_version = V`.
- **Why logged no-op read barriers instead of wall-clock leases?** A wall-clock lease requires bounded clock-skew assumptions. Appending, committing, and applying a fresh no-op per `LINEARIZABLE` read guarantees the isolated former leader cannot serve stale data — trading `~8×` throughput (`1,180` vs `9,461 TPS` at `c=4`) for simpler, stronger verification.
- **Why include `LastTerm` in snapshot boundaries (`VDBSNP01`)?** Raft log-matching requires knowing the term of the entry at `BaseIndex` to validate `prevLogIndex`/`prevLogTerm` on subsequent `AppendEntries` after physical prefix compaction.

## 3. Leader Failure Timing Diagram

```text
  Leader crash BEFORE quorum     -> Outcome UNKNOWN; uncommitted suffix never applied
  Leader crash AFTER quorum,
    BEFORE application           -> Successor applies committed entry once; retry replays V
  Leader crash AFTER apply,
    BEFORE HTTP response         -> Client stays PENDING; retry returns ACCEPTED_REPLAY at V
  Leader crash IMMEDIATELY
    AFTER client acknowledgment  -> Exact target scenario (TestPostAckLeaderFailureRetryExactlyOnce)
```

In every cut, the client keeps its durable `PENDING` `(client_id, sequence, VDBC bytes)` unchanged until a verified terminal response arrives, so retries never double-execute even when total balances would still sum to `1300`.

## 4. Honest Tradeoffs & Evidence-Backed Portfolio Bullets

- **Custom Go, stdlib-only:** Clear ownership boundaries and zero supply-chain bloat, not a claim of beating mature production databases like etcd or TiKV.
- **Full history & session retention:** Exact `AT_VERSION` and unambiguous replay at the cost of unbounded logical growth.
- **Portfolio-safe claims (backed by Phase 14 campaign `20261225T003209Z-506` on WSL2 Linux `ext4`):**
  - Built a zero-dependency Go 3-voter Raft transactional KV store with immutable MVCC, replicated session deduplication, logged linearizable read barriers, canonical snapshots, and atomic physical log-prefix compaction.
  - Verified with an independent oracle (`30,000` sequential decisions, `200` mixed linearizability histories cross-checked against brute force, `300` Raft+RSM seeds / `78,699` events, `41.56M` fuzz executions across `18` targets, `0` races under `-race`).
  - Demonstrated post-acknowledgment leader kill + exact-identity successor replay across `20/20` valid trials (`median 405.3 ms`, `p95 535.2 ms`) and a separate `20/20` exit-gated fresh-write cohort (`median 407.2 ms`, `p95 525.7 ms`), with `445–709 TPS` durable replicated writes and `1,180 TPS` linearizable / `9,461 TPS` local reads (`c=4`).
  - Always note clearly: Docker Compose container runtime checks remain `BLOCKED` on the development host, and scope is trusted local networks (no TLS/auth/SQL/dynamic membership).
