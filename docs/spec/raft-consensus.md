# VerityDB Raft Consensus & Durable Log Specification (`FTTDB-P06-01`)

- **Document ID:** `FTTDB-SPEC-RAFT-01`
- **Revision:** 1.0 (Phase 06 Baseline)
- **Parent:** `FTTDB-MASTER-01`, `FTTDB-P05-01`
- **Scope:** Durable Raft hard state, generation-manifested consensus log, single-owner event transitions, three-voter quorum elections, log reconciliation, current-term commitment, volatile commit recovery, and test-only ordered commit transcript. Excludes state-machine KV/MVCC execution (`Phase 07`), client session deduplication (`Phase 08`), linearizable read barriers (`Phase 09`), snapshot installation (`Phase 10`), and log prefix compaction (`Phase 11`).

---

## 1. Durable Store File Grammar (`internal/raftstore`)

All fixed unsigned integers use network byte order (**big-endian**). Checksums use Go's Castagnoli **CRC32C** (`crc32.MakeTable(crc32.Castagnoli)`) stored as a 4-byte big-endian `uint32` over every preceding byte of the object/record. All reserved bytes MUST be `0`. Fixed-size files enforce exact EOF. Unknown versions, trailing bytes, noncanonical commands, mismatched `IdentityDigest`, or CRC mismatches fail closed as corruption (`ERR_CORRUPTION`).

### 1.1 Voter-Set Digest & Directory Files

- **Sorted Voter Ordering:** Canonical ascending lexicographical order over the 3 validated `NodeID` strings (`config.ClusterConfig.SortedMembers()`).
- **`VoterSetDigest` (`[32]byte`):**
  `SHA-256("VDBVOTERS-V1\x00" || ClusterID[16] || uint16(3) || uint16(len(n0)) || n0 || uint16(len(n1)) || n1 || uint16(len(n2)) || n2)`
  Excludes node addresses, `data_dir`, timing knobs, and ephemeral attempt tokens.
- **Directory Files (separate from Phase 02/04 `local.wal`):**
  - `LOCK`: exclusive OS lock (`flock(LOCK_EX|LOCK_NB)` on Linux, `LockFileEx` on Windows).
  - `identity.bin` (`VDBRID01`)
  - `hardstate.bin` (`VDBRHS01`)
  - `raft-manifest.bin` (`VDBRMF01`)
  - `raft-log-%020d.bin` (`VDBRLG01`, e.g., `raft-log-00000000000000000001.bin`)

### 1.2 Identity File (`identity.bin`, `VDBRID01`)

Fixed prefix: `48` bytes (`8+2+2+2+2+32`); total length: `52 + C + N` bytes.

| Offset | Size | Field | Constraint |
|---:|---:|---|---|
| 0 | 8 | `Magic` | Exact `"VDBRID01"` (`0x56 44 42 52 49 44 30 31`) |
| 8 | 2 | `Version` | Exact `1` |
| 10 | 2 | `Reserved` | Must be `0` |
| 12 | 2 | `ClusterLen` (`C`) | `1..128` (`16` for canonical `ClusterID`) |
| 14 | 2 | `NodeLen` (`N`) | `1..128` (`1..64` for canonical `NodeID`) |
| 16 | 32 | `VoterSetDigest` | Exact match against configured `VoterSetDigest` |
| 48 | `C` | `ClusterBytes` | Raw 16-byte non-nil `model.ClusterID` |
| `48+C` | `N` | `LocalNodeBytes` | Exact canonical local `NodeID` |
| `48+C+N` | 4 | `CRC32C` | Castagnoli CRC32C over `[0 .. 48+C+N)` |

- **`IdentityDigest` (`[32]byte`):** `SHA-256` over all `52 + C + N` validated bytes of `identity.bin` (including its CRC). Embedded and checked in `hardstate.bin`, `raft-manifest.bin`, and every `raft-log-*.bin` header.

### 1.3 Hard State File (`hardstate.bin`, `VDBRHS01`)

Fixed prefix: `68` bytes (`8+2+2+32+8+1+7+2+6`); total length: `72 + V` bytes (`V = VoteLen`).

| Offset | Size | Field | Constraint |
|---:|---:|---|---|
| 0 | 8 | `Magic` | Exact `"VDBRHS01"` |
| 8 | 2 | `Version` | Exact `1` |
| 10 | 2 | `Reserved` | Must be `0` |
| 12 | 32 | `IdentityDigest` | Must equal SHA-256 of validated `identity.bin` |
| 44 | 8 | `CurrentTerm` | `uint64` (`>= 1` if `VotePresent == 1`) |
| 52 | 1 | `VotePresent` | `0` (absent) or `1` (present) |
| 53 | 7 | `Reserved0` | Seven `0x00` bytes |
| 60 | 2 | `VoteLen` (`V`) | `0` if `VotePresent == 0`; else `1..64` |
| 62 | 6 | `Reserved1` | Six `0x00` bytes |
| 68 | `V` | `VotedFor` | Canonical configured voter `NodeID` bytes |
| `68+V` | 4 | `CRC32C` | Castagnoli CRC32C over `[0 .. 68+V)` |

### 1.4 Manifest File (`raft-manifest.bin`, `VDBRMF01`, `72` B exact)

| Offset | Size | Field | Constraint |
|---:|---:|---|---|
| 0 | 8 | `Magic` | Exact `"VDBRMF01"` |
| 8 | 2 | `Version` | Exact `1` |
| 10 | 2 | `Reserved` | Must be `0` |
| 12 | 32 | `IdentityDigest` | Must equal validated `IdentityDigest` |
| 44 | 8 | `SelectedGeneration` | `>= 1` |
| 52 | 8 | `BaseIndex` | Exact `0` in Phase 06 (nonzero refused) |
| 60 | 8 | `BaseTerm` | Exact `0` in Phase 06 (nonzero refused) |
| 68 | 4 | `CRC32C` | Castagnoli CRC32C over `[0 .. 68)` |

### 1.5 Generation Log File (`raft-log-%020d.bin`, `VDBRLG01`)

Header (`72` bytes exact):

| Offset | Size | Field | Constraint |
|---:|---:|---|---|
| 0 | 8 | `Magic` | Exact `"VDBRLG01"` |
| 8 | 2 | `Version` | Exact `1` |
| 10 | 2 | `Reserved` | Must be `0` |
| 12 | 32 | `IdentityDigest` | Must equal validated `IdentityDigest` |
| 44 | 8 | `Generation` | Must equal manifest `SelectedGeneration` |
| 52 | 8 | `BaseIndex` | Must equal manifest `BaseIndex` (`0` in Phase 06) |
| 60 | 8 | `BaseTerm` | Must equal manifest `BaseTerm` (`0` in Phase 06) |
| 68 | 4 | `CRC32C` | Castagnoli CRC32C over `[0 .. 68)` |

Sequential Records (starting at offset `72`):
- `[0..8)`: `Index` (`uint64`, strictly contiguous `BaseIndex + 1, ...`, capped `< math.MaxUint64`)
- `[8..16)`: `Term` (`uint64`, `1 <= Term <= HardState.CurrentTerm` and nondecreasing)
- `[16]`: `Kind` (`uint8`: `1 = EntryKindNoop` requires `PayloadLen == 0`; `2 = EntryKindUserTxn` requires `1 <= PayloadLen <= limits.MaxCommandBytes` and canonical `DecodeUserCommand` == `EncodeUserCommand`)
- `[17..20)`: `Reserved` (`3` zero bytes)
- `[20..24)`: `PayloadLen` (`uint32`)
- `[24..24+PayloadLen)`: `Payload` (exact command bytes)
- `[24+PayloadLen..28+PayloadLen)`: `CRC32C` (Castagnoli over `[0 .. 24+PayloadLen)`)
- Record total: `28` B for `Noop`; `28 + PayloadLen` B for `UserTxn` (`1,048,604` B at max `1,048,576`-B `VDBC` command).

---

## 2. Crash Consistency & Atomic Replacement Ordering

| Operation | Step Sequence | Crash Before Sync/Rename | Crash After Manifest/Final Rename (Before DirSync) |
|---|---|---|---|
| **Explicit `Init`** | Create `identity.bin.tmp` -> write+`Sync` -> `RenameNoReplace` -> `hardstate.bin.tmp` -> `RenameNoReplace` -> `raft-log-00...1.bin.tmp` -> `RenameNoReplace` -> `SyncDir` -> `raft-manifest.bin.tmp` -> `RenameNoReplace` -> `SyncDir(dir)` (+ `SyncDir(parent)` if created) | Partial init preserved; `Open` fails closed; `Init` refuses overwrite | Missing/incomplete manifest prevents silent open |
| **Hard-State Replace** | Open unique `hardstate.bin.tmp.<seq>` (`O_EXCL`) -> `WriteAll` -> `Sync` -> `Close` -> `RenameReplace` -> `SyncDir` | Old `hardstate.bin` remains authoritative; no dependent grant sent | Valid old OR valid new selected `hardstate.bin`; no dependent grant sent |
| **Ordinary Append** | Check contiguous & bounds -> `WriteAll` at `appendOffset` -> `Sync` -> advance offset/slice | Incomplete final record (< 24B or valid bounded header with partial body/CRC) truncated on reopen; complete corrupted record fails closed | Unsent response retried safely on later matching `AppendEntries` |
| **Generation Replacement (`ReplaceSuffix`)** | Create `raft-log-<newGen>.bin.tmp` (`O_EXCL`) -> copy retained prefix `[1..conflict-1]` + new suffix -> `Sync` -> `Close` -> `RenameNoReplace` (`raft-log-<newGen>.bin`) -> `SyncDir` -> create `raft-manifest.bin.tmp.<seq>` -> `WriteAll` -> `Sync` -> `Close` -> `RenameReplace` (`raft-manifest.bin`) -> `SyncDir` -> swap active handle/slice -> close old log handle | Manifest still points at `<oldGen>`; `<newGen>` ignored as orphan; no `success=true` returned | Manifest atomically points to `<oldGen>` or `<newGen>` (whose file & dir entry were already synced BEFORE manifest rename) |

**Sticky Failure Rule:** Any write, short-write-with-error, sync, rename, or directory sync error inside `UpdateHardState`, `AppendEntries`, or `ReplaceSuffix` poisons the store (`ErrStorageFailure`/`ErrPoisoned`), preventing any subsequent vote, append, or proposal without clean `Close` + `Open`.

---

## 3. Protocol Transitions, Quorum Rules & Recovery Model (`internal/raft`)

1. **Higher Term Adoption:** Any valid, peer-authenticated inbound `RequestVote` / `AppendEntries` request OR correlated `PeerCaller` response (including from a retired generation/term) carrying `Term > CurrentTerm` MUST durably call `UpdateHardState(newTerm, "")` first, step down to `RoleFollower`, invalidate election/leader generations & peer attempts, clear leader hint (`""`), and reset election timer (or update `VotedFor` if legally granting in the same atomic transaction). Storage error halts consensus fail-closed.
2. **Election Freshness & One-Vote-Per-Term:**
   `candidateFresh := (req.LastLogTerm > localLastTerm) || (req.LastLogTerm == localLastTerm && req.LastLogIndex >= localLastIndex)`.
   Vote grant permitted iff `!unhealthy`, `req.CandidateTerm == CurrentTerm`, `candidateFresh`, and `(VotedFor == "" || VotedFor == req.SourceNodeID)`. Repeat grant for same `(Term, SourceNodeID)` succeeds idempotently without adding a second vote at caller.
3. **Leader Promotion & Unique No-op:**
   Quorum = `2` distinct configured voters (including durable self-vote). Immediately upon reaching `2`: increment `leaderGen`, reset `matchIndex[peer] = 0` and `nextIndex[peer] = preNoopLast + 1`, append & sync exactly one `EntryKindNoop` entry at `preNoopLast + 1` in `CurrentTerm`, set `selfMatch = preNoopLast + 1`, and trigger immediate `AppendEntries` to remote peers. If no-op sync fails, fail-closed without committing or granting ready.
4. **Log Matching & Prefix Protection:**
   - Follower checks `PrevLogIndex`/`PrevLogTerm` at durable log; missing suffix returns `ConflictMissingSuffix(ConflictIndex=lastIndex+1, ConflictTerm=0)`; term mismatch returns `ConflictConflictingTerm(ConflictIndex=firstIndexOfTerm(localTerm), ConflictTerm=localTerm)`.
   - Same `(Index, Term)` with differing `Kind` or `Payload` fails closed (`ERR_CORRUPTION` / `ERR_INVARIANT_VIOLATION`) without overwrite.
   - Any conflict replacement at or below `commitIndex` or `BaseIndex` fails closed (`ERR_INVARIANT_VIOLATION`).
   - Verified `Success=true` sets `MatchIndex = req.PrevLogIndex + uint64(len(req.Entries))` (never local tail beyond batch) and advances `commitIndex = max(commitIndex, min(req.LeaderCommit, MatchIndex))`.
5. **Current-Term Majority Commit Rule:**
   Leader computes largest `N > commitIndex` where `TermAt(N) == CurrentTerm` AND at least 2 distinct voters (`selfMatch` + `matchIndex[peers]`) satisfy `match >= N`. Never commits an earlier-term index directly by counting replicas.
6. **Restart Commit Recovery:**
   On `Open`, `commitIndex = 0` and `consumedIndex = 0` (even when `lastLogIndex > 0`). Committed prefix knowledge is re-established cleanly via matching leader contact (`LeaderCommit`) or a subsequent leader's current-term commitment.
7. **Section 9.3 Reachable Old-Term Counterexample Schedule:**
   Recorded cleanly under `TestP06CMT04ReachableOldTermCounterexample` covering both the safe `term=3` commitment branch (with `term=3` no-op replicated to `C`) and the overwrite branch (`A` isolated, `B` elected at `term=4` with `C`'s vote, overwriting `C`'s uncommitted `term=1` entry `e` at index `2`), plus negative independent `RaftOracle` rejection of a trace claiming `e` committed in `term=3`.
