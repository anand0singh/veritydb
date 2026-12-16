# VerityDB Local Multiversion Storage, Snapshot Views, and Full-History Export Specification

**Document ID:** FTTDB-SPEC-MVCC-01  
**Revision:** 1.0 (Phase 03 Specification)  
**Parent Contracts:** `FTTDB-MASTER-01` (rev 1.0), `FTTDB-SPEC-CORRECTNESS-01`, `FTTDB-SPEC-LOCAL-JOURNAL-01`, `FTTDB-SPEC-LOCAL-STORAGE-01`  

---

## 1. Terminology and Conceptual Distinctions

Every response, log, type, CLI output, and test assertion must keep these terms strictly distinct:

| Term | Exact Meaning in Phase 03 |
|---|---|
| **Applied Index / Latest Boundary (`applied`)** | Greatest consecutively applied `local.wal` frame index currently published as the store's latest root (`0` for an empty store). |
| **Database Boundary / Snapshot Version (`version`)** | Logical boundary `v` (`0 <= v <= applied`) pinned by a read view or explicit query (`--at-version`). `version == 0` is always the empty initial database. |
| **Journal Index** | 1-based contiguous physical frame index stored in `local.wal` (`VL01`). Includes absent deletions (`KindDelete` on an absent key), which advance `applied` without adding a record to any key history. |
| **Mutation Index (`MutationIndex`)** | Positive version `m` (`1 <= m <= version`) when the selected record at `version` was a `PUT` (`KindPut`). Strictly `0` when the key is `NEVER_MUTATED` or `DELETED` at `version`. |
| **Tombstone Version (`TombstoneVersion`)** | Positive version `m` (`1 <= m <= version`) when the selected record at `version` is a `DELETE` tombstone (`KindDelete` of a previously present key). Strictly `0` when `NEVER_MUTATED` or `PRESENT`. |
| **In-Memory Read Snapshot (`*storage.ReadView`)** | Immutable GC-retained capability bound to one captured `Root` and exact `version`. Holds **zero** file descriptors or OS locks; **not** a durable backup or recovery snapshot. |
| **Diagnostic Export (`VDB-DIAG-01`, `VDB-HISTORY-01`)** | Canonical byte-deterministic inspection streams/digests. **Never** accepted as backup/install input (`OpenLocal` ignores any extra/foreign files or fails closed per directory hygiene). |
| **Recovery Snapshot (Phase 10 — Deferred)** | Durable replicated state-machine checkpoint paired with consensus metadata `(SnapshotIndex, SnapshotTerm)`, not implemented in Phase 03. |

---

## 2. Logical State Model `R = (applied, H)`

Define a logical root `R` at boundary `applied` (`uint64`) as `(applied, H)`:
1. **Empty Root (`version = 0`):** `(0, {})`. Every valid key lookup at boundary `0` yields `NEVER_MUTATED`.
2. **Retention Floor (`retentionFloor = 0`):** Every logical boundary `0 <= v <= applied` is retained and readable in Phase 03. No history pruning, compaction, or log truncation of durable records is permitted.
3. **Key Histories:** `H` maps each opaque nonempty key `k` (1 to `MaxKeyBytes`) that has had **at least one effective mutation** to an ordered slice of immutable records `(version, kind, value)`:
   - Record versions within `H[k]` are strictly positive (`>= 1`), strictly increasing, and `<= R.applied`.
   - `kind == KindPut (1)`: carries an owned non-nil byte slice `value` (`[]byte{}` for zero-length empty put).
   - `kind == KindDelete (2)` (tombstone): carries `nil` value and must immediately follow a `KindPut` record (first-ever record of a key is always `KindPut`; consecutive tombstones never occur).
4. **Primitive Transitions (`R_{i-1} -> R_i`, legal iff `i == R_{i-1}.applied + 1` and `R_{i-1}.applied < MaxUint64`):**
   - `PUT(k, v)`: Always appends `(i, KindPut, cloneNonNil(v))` to `H[k]`, even when `v` equals the existing value bytes.
   - `DELETE(k)` on a **present** key (`latest(H[k]).kind == KindPut`): appends `(i, KindDelete, nil)` to `H[k]`.
   - `DELETE(k)` on an **absent** key (`k not in H` or `latest(H[k]).kind == KindDelete`): leaves `H` logically unchanged (shares the immutable `keys` map directly) and advances `applied` to `i`.
5. **Exact Lookup `lookup(R, k, v)` (`0 <= v <= R.applied`):**
   - Find greatest record in `H[k]` with `rec.version <= v` (implemented via binary search finding first index with `rec.version > v` using unsigned comparison — safe even when `v == math.MaxUint64`).
   - None found (`pos == 0` or `k not in H`): `LookupResult{Status: StatusNeverMutated, MutationVersion: 0}`.
   - Found `KindDelete`: `LookupResult{Status: StatusDeleted, Value: nil, MutationVersion: rec.version}` -> `VersionedItem{Status: StatusDeleted, Found: false, Deleted: true, TombstoneVersion: rec.version, MutationIndex: 0}`.
   - Found `KindPut`: `LookupResult{Status: StatusPresent, Value: copy(rec.value), MutationVersion: rec.version}` -> `VersionedItem{Status: StatusPresent, Found: true, Value: copy(rec.value), MutationIndex: rec.version}`.

---

## 3. Section 3.3 Worked Reference Walkthrough (`a`, `b`, `c`)

Starting from empty root `0`:
1. `PUT(a, "red")` -> index `1`
2. `PUT(b, "")` (explicitly empty `[]byte{}`) -> index `2`
3. `PUT(a, "red")` (same value creates a new record version) -> index `3`
4. `DELETE(c)` (absent delete: advances boundary to `4`, no record on `c`) -> index `4`
5. `DELETE(a)` (present delete: creates tombstone at `5`) -> index `5`
6. `DELETE(a)` (absent/already-deleted delete: advances boundary to `6`, no second tombstone) -> index `6`
7. `PUT(a, "blue")` (recreates `a` at `7`) -> index `7`
8. `PUT(c, 0x00ff)` -> index `8`
9. `DELETE(b)` (tombstone at `9`) -> index `9`
10. `PUT(b, 0x00)` -> index `10`

Resulting retained histories (`3` keys, `8` records total across `10` boundaries):
- `a`: `(1, VALUE "red"), (3, VALUE "red"), (5, TOMBSTONE), (7, VALUE "blue")`
- `b`: `(2, VALUE ""), (9, TOMBSTONE), (10, VALUE 0x00)`
- `c`: `(8, VALUE 0x00ff)`

Illustrative CLI session reproducing the worked history (commands use real `verityctl` flags; inspect exact test output in `TestReferenceWorkedHistory3_3` / `TestMVCCCLIWorkflow`):

```sh
verityctl local init --dir ./fixture --json
verityctl local put --dir ./fixture --key a --value red --json
verityctl local put --dir ./fixture --key b --value "" --json
verityctl local put --dir ./fixture --key a --value red --json
verityctl local delete --dir ./fixture --key c --json
verityctl local delete --dir ./fixture --key a --json
verityctl local delete --dir ./fixture --key a --json
verityctl local put --dir ./fixture --key a --value blue --json
verityctl local put --dir ./fixture --key c --value-b64 AP8= --json
verityctl local delete --dir ./fixture --key b --json
verityctl local put --dir ./fixture --key b --value-b64 AA== --json

verityctl local get --dir ./fixture --key a --at-version 0 --json
verityctl local get-many --dir ./fixture --key a --key b --key c --at-version 6 --json
verityctl local get-many --dir ./fixture --key a --key b --key a --at-version 10 --json
verityctl local export --dir ./fixture --history --at-version 5 --json
```

---

## 4. Immutability, Ownership, Publication Gate, and View Lifetime

- **Package Separation (`internal/storage/mvcc` vs `internal/storage`):**
  - `mvcc.Root`, `keyChain`, and `record` have **zero exported fields**; all methods return fresh copies of internal byte slices and never mutate an existing `Root` or slice backing array (`appendIsolated` allocates a fresh `len+1` slice with `len == cap`).
  - `mvcc.Builder` accumulates replay operations privately using a single-goroutine slice builder and executes an **irreversible** `Freeze()`, clipping slice capacities (`[:len:len]`), nilling builder references, and rejecting any subsequent calls with `ERR_INVARIANT_VIOLATION`.
- **Lock Order & Linearization:**
  - `LOCK` (directory lifetime) -> `writeMu` (`Put`, `Delete`, `Close`) -> `stateMu` (single immutable `*mvcc.Root`, `publishedOffset`, `healthy`, `closed`, `poisonErr`).
  - Under `writeMu`: validate inputs, deep-copy inputs, capture `curRoot` under brief `stateMu.RLock()`, build private `nextRoot` before disk I/O, append complete `VL01` frame to `local.wal`, call `walFile.Sync()`, and only after `Sync()` succeeds acquire `stateMu.Lock()` to atomically swap `s.root = nextRoot` and `s.publishedOffset`.
  - Readers (`AcquireLatest`, `AcquireAt`, `Get`, `GetAt`, `GetManyLatest`, `GetManyAt`, `Status`, exports) take **only** `stateMu.RLock()` to capture `*mvcc.Root` + health/close state and release immediately before lookup, copying, hashing, or streaming.
- **View Lifetime:**
  - Acquired `*storage.ReadView` instances hold only `*mvcc.Root` and scalar limits; they hold zero OS file handles or mutexes and remain readable after subsequent writes, `ERR_POISONED` transitions, or `LocalStore.Close()`.
  - Garbage collection reclaims superseded `Root` objects asynchronously once no store pointer or reachable `ReadView` references them. Long-lived `ReadView`s retain old map/chain allocations until dropped; no history pruning or deterministic reclamation timing is promised in Phase 03.

---

## 5. Complexity and Growth Characteristics

- **Mutating `Put` / present `Delete`:** `O(K)` map clone (`K` = distinct historical keys ever mutated) + `O(H)` chain copy (`H` = record count of the target key) + `O(|key| + |val|)` copy. Repeated updates on one hot key accumulate `O(N^2)` record copies across `N` writes.
- **Absent `Delete`:** `O(1)` root struct allocation sharing the immutable map (`0` map/chain copies).
- **Replay (`mvcc.Builder`):** `O(N log_avg H)` / `O(N)` amortized slice growth across `N` frames in a private builder, frozen once prior to store exposure.
- **Read (`Get` / `GetAt` / `GetMany`):** `O(log H + |val|)` per key on immutable root with zero writer blocking.
- **Physical Storage:** `local.wal` remains strictly append-only (`VDBLOC01`/`VL01`); `OpenLocal` reconstructs histories solely from `local.wal` without auxiliary DB files or format migration.

---

## 6. Canonical Full-History Diagnostic Format (`VDB-HISTORY-01`)

Identity-independent, canonical big-endian layout for boundary `V` (`0 <= V <= root.Version()`), distinct from `VDB-DIAG-01` and reserved Phase 10 recovery snapshots:

```text
Header (38 bytes):
  [0..14)   Magic            "VDB-HISTORY-01" (exact 14 ASCII bytes, no NUL)
  [14..22)  BoundaryVersion  uint64 BE (selected boundary V)
  [22..30)  RetentionFloor   uint64 BE (always 0 in Phase 03)
  [30..38)  KeyCount         uint64 BE (count of keys having >= 1 record with Version <= V)

Key Blocks [0 .. KeyCount-1] sorted strictly ascending by bytes.Compare(Key):
  [0..4)     KeyLen          uint32 BE (>= 1)
  [4..4+K)   Key             KeyLen exact key bytes
  [4+K..12+K) RecordCount    uint64 BE (>= 1, records for Key with Version <= V)
  Records [0 .. RecordCount-1] in strictly increasing Version order (1 <= Version <= V):
    [0..8)   MutationVersion uint64 BE
    [8..9)   Kind            uint8 (0x01 = VALUE, 0x02 = TOMBSTONE)
    [9..13)  ValueLen        uint32 BE (mandatory 0 for TOMBSTONE; >= 0 for VALUE)
    [13..)   Value           ValueLen bytes (absent for TOMBSTONE)
```

- **Empty boundary `V = 0`:** Exact 38 bytes (`"VDB-HISTORY-01"` followed by three zero `uint64` fields).
- **Causality & Distinction:** `VDB-HISTORY-01` at `V` omits all keys whose first mutation is `> V` and all records `> V`. Two roots with identical current values (`Get`) but different past mutations or differing applied boundaries (`e.g.` absent deletes) produce distinct `VDB-HISTORY-01` preimages. Conversely, two physical WALs with differing no-effect absent deletes at identical final boundary `V` yield the same logical `VDB-HISTORY-01` preimage because `VDB-HISTORY-01` hashes the logical MVCC state rather than raw `VL01` bytes.
- **Bounded & Streaming Exports:** In-memory exports (`ExportHistory`, `ExportHistoryAt`) enforce `MaxExportBytes` (default 16 MiB) via checked `uint64` arithmetic before allocating. Streaming `ExportHistoryTo` writes sequentially through a multi-writer (`io.Writer` + `sha256.New()`), checks short writes/zero progress, returns `ERR_IO` with exact `BytesWritten` on failure without claiming complete output or poisoning the healthy store.

---

## 7. Induction Proof & Correctness Sketch

1. **Prefix History Induction:**
   - *Base case (`i = 0`):* `NewRoot()` has `applied = 0` and `H = {}`, representing `stateAt(0)` where all keys are `NEVER_MUTATED`.
   - *Inductive step (`i - 1 -> i`):* Assuming `R_{i-1}` holds the exact effective mutation histories of contiguous prefix `1..i-1`, primitive `i` advances `applied` to `i` and appends `(i, KindPut, v)` on `PUT`, appends `(i, KindDelete, nil)` iff `latest(H[k])` is `KindPut` on `DELETE`, and shares `H` unchanged on absent `DELETE`, copying only `k`'s chain and cloning the map into `R_i`. Untouched chains and `R_{i-1}` remain unmodified because every reachable map/slice/value byte is immutable. Lookup `lookup(R_v, k, v)` picks the greatest `rec.version <= v`, matching replay of `1..v`. By induction, `R_i` answers every boundary `0 <= v <= i` accurately, and `mvcc.Builder` produces an equivalent frozen root over `local.wal`.
2. **Publication Linearization & Crash Safety:**
   - Under `writeMu`, candidate `R_i` is prepared privately before writing `VL01` frame `i` and invoking `walFile.Sync()`. Readers holding only `stateMu.RLock()` see `R_{i-1}` until `Sync()` completes and `stateMu.Lock()` atomically swaps `s.root = R_i`. Every write acknowledgment returns strictly after both `Sync()` and `s.root` publication. Unsynchronized/failed-sync writes return `ERR_STORAGE_FAILURE` and poison the instance (`ERR_POISONED`), while pre-acquired `ReadView` handles remain consistent snapshots. Crash recovery replays only the verified contiguous `local.wal` prefix under Phase 02's fail-closed corruption and narrow torn-tail truncation contract (assuming a truthful local filesystem per `FTTDB-SPEC-FAULT-01`).

---

## 8. Non-Goals and Deferred Scope (Phases 04–15)

Local MVCC storage explicitly **does not** provide multi-key atomic write transactions or assertions (`Phase 04`), network transport or leader election (`Phases 05–06`), replicated state-machine deduplication or linearizable cluster read barriers (`Phases 07–09`), durable recovery snapshots or compaction (`Phases 10–11`), or SDK retries (`Phase 12`). Issuing two separate `Put` calls is **not** an atomic transaction even though `GetMany` / `ReadView` observes one atomic read boundary.
