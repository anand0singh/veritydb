# VerityDB Local Storage Lifecycle, Ownership, and Operational Policy

**Document ID:** FTTDB-SPEC-LOCAL-STORAGE-01  
**Revision:** 3.0 (Phase 04 Atomic Transactions & Explicit `v1 -> v2` Upgrade)  
**Parent Contract:** FTTDB-MASTER-01, rev 1.0  

---

## 1. Scope and State Model

Phase 04 extends the synchronous, single-node MVCC engine (`internal/storage.LocalStore`) with deterministic bounded atomic multi-key transactions (`internal/transaction`) backed by the upgraded `VDBLOC02`/`VL02` local journal:
- **Logical state:** Single immutable `*mvcc.Root` encoding `(applied uint64, H map[string]keyChain)`, initially `(0, empty)` with retention floor `0`.
- **History records:** Owned immutable records `(version uint64, kind Value|Tombstone, value []byte)`. `Value` stores owned bytes (`[]byte{}` distinct from absent); `Tombstone` stores `nil` value and follows only a prior `Value`.
- **Journal versions & admission:**
  - `CreateLocal` defaults to `FormatVersion2` (`VDBLOC02`, supporting `PUT`, `DELETE`, and atomic `TXN` frames up to `TransactionLimit = 1 MiB` default). Callers may explicitly select `FormatVersion: 1` for legacy fixtures.
  - Existing `VDBLOC01` stores remain readable and support primitive `Put`/`Delete` emitting `VL01`; submitting `Execute`/`ExecuteBytes` on an un-upgraded `v1` store returns `ERR_UPGRADE_REQUIRED` prior to I/O.
  - `VDBLOC02` stores support `Put`/`Delete` (emitting `VL02`) and `Execute`/`ExecuteBytes` (emitting single `VL02 KindTxn` frames carrying canonical `VDBC` v1 `UserTxn` payloads).
- **Explicit offline upgrade:** `UpgradeLocal(dir, opts)` upgrades a clean `VDBLOC01` directory under exclusive `LOCK` via copy-and-install (`local.wal.upgrade` -> sync -> scan/replay/digest verify -> `RenameReplace` -> `SyncDir` -> reopen verify). Requires `ERR_REPAIR_REQUIRED` cleanup via `OpenLocal` if a torn tail exists; never downgrades.
- **Supported read & export APIs:** Unchanged from Phase 03 (`Get`, `AcquireLatest`, `AcquireAt`, `GetLatest`, `GetAt`, `GetManyLatest`, `GetManyAt`, `*ReadView`, `VDB-DIAG-01`, `VDB-HISTORY-01`).
- **Batch read bounds:** `GetMany*` requires `1 <= len(keys) <= maxReadBatchKeys` (default `256`, hard ceiling `4096`) and enforces optional `MaxReadResponseBytes` (`16 MiB` default).
- **Deferred:** Network transport & Raft (`Phases 05–07`), durable request deduplication / session tables (`Phase 08`), cluster quorum read fences (`Phase 09`), durable recovery snapshots & history/log compaction (`Phases 10–11`).

---

## 2. Directory Ownership, `LOCK`, and Symlink Policy

- **Data directory contents:** `LOCK` (advisory exclusive lock file) and `local.wal` (append-only journal). Transient staging files are `local.wal.init` (`CreateLocal`) and `local.wal.upgrade` (`UpgradeLocal`); leftover staging files fail closed on `OpenLocal`/`VerifyLocal`/`UpgradeLocal` without auto-promotion or silent deletion (explicit evidence-preserving cleanup via `DiscardUpgradeStaging` under `LOCK` after verifying `local.wal`).
- **Exclusive ownership:**
  - **Linux (authoritative target):** `flock(fd, LOCK_EX | LOCK_NB)` on an open file descriptor to `LOCK` (`O_NOFOLLOW` enforced). Locks are per-open-file-description (both cross-process and same-process separate opens exclude each other) and are released automatically by the kernel on process exit (`SIGKILL` included).
  - **Windows (local dev parity):** `CreateFileW` + `LockFileEx(LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY)` on `LOCK`, checking reparse-point symlinks via `Lstat`. Separate handles in the same or different processes exclude each other, and `TerminateProcess` releases handles cleanly.
  - **Other OSes:** Explicitly return `ERR_NOT_IMPLEMENTED` rather than substituting a no-op lock.
- **Lock preservation rule:** Never unlink or replace `LOCK` to "clear a stale lock"; the kernel releases advisory locks on process crash automatically.
- **Symlink policy (Trusted local directory):** `LOCK`, `local.wal`, `local.wal.init`, and the target directory itself must not be symlinks (`os.ModeSymlink` / `O_NOFOLLOW` checked). Concurrent adversarial directory renames outside trusted local permissions are excluded from the fault model.

---

## 3. Explicit Lifecycle Operations

### 3.1 `CreateLocal(dir, opts)`
1. Reject empty/root-like paths and symlinks; ensure final directory exists beneath an existing non-symlink parent (creating only the leaf component if missing and syncing the parent directory).
2. Check that no `local.wal`, `local.wal.init`, `LOCK`, or unexpected directory entries already exist (`ERR_ALREADY_EXISTS`).
3. Acquire `LOCK` exclusively (`CreateFile` / `O_CREAT|O_EXCL` or `O_CREAT`).
4. Generate nonzero 128-bit `StoreID` via `crypto/rand`, encode & validate the 64-byte `VDBLOC02` header (default, or `VDBLOC01` if `opts.FormatVersion == 1`).
5. Create `local.wal.init` (`O_CREATE|O_EXCL|O_WRONLY`, `0600`), write all 64 bytes, `Sync()`, `Close()`.
6. Atomically install `local.wal.init -> local.wal` (no-overwrite check / `renameat2(RENAME_NOREPLACE)` on Linux), `SyncDir(dir)`, and `SyncDir(parentDir)` if directory was newly created.
7. Open `local.wal`, verify header, `Sync()`, and return ready `*LocalStore`. Any failure releases all handles/locks without returning a usable store.

### 3.2 `OpenLocal(dir, opts)`
1. Verify `dir`, `LOCK`, and `local.wal` exist as regular non-symlink entries and no `local.wal.init` staging residue exists (refuse with `ERR_CORRUPTION` / `ERR_ALREADY_EXISTS` diagnostic if `local.wal.init` is present).
2. Acquire exclusive nonblocking `LOCK` (`ERR_LOCKED` if held).
3. Open `local.wal` read-write, run canonical `journal.ScanReader`:
   - Enforce `ExpectedStoreID` and explicit `Limits` compatibility if supplied; fail closed on mismatch (`ERR_INVALID_CONFIG` / `ERR_CORRUPTION`).
   - On `ScanCorrupt`, `ScanUnsupportedFormat`, or `ScanIOError`: close `local.wal`, release `LOCK`, fail closed without truncating or exposing partial state.
   - On `ScanIncompleteTail`: verify file size unchanged under lock, `Truncate(ValidEndOffset)`, `Sync()`, re-seek to `ValidEndOffset`.
   - On `ScanCleanEOF`: call `Sync()` on `local.wal` before admitting new writes so any valid unacknowledged OS page-cache suffix becomes durable before serving as predecessor to new writes.
4. Populate private map from replayed prefix and return `(*LocalStore, RecoveryReport, nil)`.

### 3.3 `VerifyLocal(dir, opts)` (Read-Only Diagnostic)
1. Requires existing `dir`, `LOCK`, and `local.wal`; never creates `LOCK`, `local.wal`, or temp files.
2. Acquires exclusive nonblocking `LOCK` (`ERR_LOCKED` if writer active).
3. Opens `local.wal` read-only and executes `journal.ScanReader`. Never truncates, rewrites headers, or `Sync()`s.
4. Returns `VerificationReport` including discovered `StoreID`, `Header`, `ScanStatus`, `ValidEndOffset`, `FirstInvalidOffset`, `DiscardBytes`, `AppliedIndex`, and `PrefixDigest` (for clean or prefix-valid journals). Returns nonzero error for incomplete tails, corruption, or lock busy.

---

## 4. Synchronous Write, Read, Poisoning, and Lock Order

- **Global lock hierarchy:** `LOCK` (process/instance lifetime) -> `writeMu` (`Put`, `Delete`, `Execute`, `ExecuteBytes`, `Close`) -> `stateMu` (single immutable `*mvcc.Root`, `publishedOffset`, `healthy`, `closed`, `poisonErr`).
- **Transaction write sequence (`Execute` / `ExecuteBytes`):**
  1. Check pre-admission context cancellation (`ERR_CANCELED`); verify open/healthy/`FormatVersion == 2` (`ERR_UPGRADE_REQUIRED` before I/O on `v1` stores); deep-copy, structurally validate, and encode canonical `VDBC` v1 bytes *before* `writeMu`.
  2. Under `writeMu`: re-check `ctx.Err()` (`ERR_CANCELED`), verify healthy/open/`curRoot`, compute checked `next = curRoot.Version()+1` (`ErrLimitExceeded` at `MaxUint64`), run `transaction.Prepare(curRoot, next, normCmd, txnLimits)` privately in memory, and encode one complete `VL02 KindTxn` frame.
  3. **Irreversible durability boundary (cancellation does not interrupt frame write/sync/publication):** Write full frame via `WriteAll` and call `walFile.Sync()`. Any write or sync error poisons the store (`ERR_STORAGE_FAILURE`) leaving `s.root` unchanged.
  4. Only after `Sync()` succeeds: acquire `stateMu.Lock()`, assert `s.root == curRoot`, swap `s.root = prep.NextRoot` (`s.publishedOffset = nextOffset`), release `stateMu.Unlock()`, return `prep.Result.Clone()` (both committed `OK` and committed business rejections return `nil` operational error with `OutcomeVersion == next`). Any unexpected post-sync publication invariant failure poisons the store (`ERR_INVARIANT_VIOLATION`) without truncating the durable WAL.
- Readers (`AcquireLatest`, `AcquireAt`, `Get`, `GetLatest`, `GetAt`, `GetManyLatest`, `GetManyAt`, `Status`, exports) acquire **only** `stateMu.RLock()` long enough to verify health/open/version bounds and capture `*mvcc.Root`, then release immediately before binary search, slice copying, or streaming. Writers acquire `writeMu` first, prepare candidate `nextRoot` privately *before* disk I/O, write + `Sync()` `local.wal`, and only then take `stateMu.Lock()` solely to swap `s.root = nextRoot` and `s.publishedOffset` atomically.
- **`ReadView` lifetime & error precedence:**
  - An acquired `*ReadView` holds only the immutable `*mvcc.Root` and scalar limits (zero file descriptors, zero store locks). It remains valid and readable after subsequent writes, store poisoning (`ERR_POISONED`), or `LocalStore.Close()`, and is reclaimed via normal Go garbage collection.
  - Zero-value / nil `*ReadView` fails closed with `ERR_INVALID_COMMAND` (never silently defaults to `version == 0`).
  - Wrapper read error precedence: validate all caller arguments (`key`, batch count, every key length in `keys`) *before* `stateMu`; check `closed` (`ERR_IO`), `healthy` (`ERR_POISONED`), and boundary bounds (`ERR_VERSION_NOT_APPLIED` for `version > applied`) atomically under `stateMu.RLock()`.
- **Write sequence (`Put` / `Delete`):**
  1. Copy caller key/value slices into owned buffers and validate bounds (`ERR_INVALID_COMMAND` / `ERR_LIMIT_EXCEEDED` before `writeMu` or disk I/O).
  2. Under `writeMu`: read `curRoot` under brief `stateMu.RLock()`, verify open/healthy/not-exhausted (`MaxUint64` index and `MaxInt64` file offset checked), prepare private `nextRoot` (`curRoot.ApplyPut` / `curRoot.ApplyDelete`), and encode `VL01` frame in owned memory.
  3. Write all bytes sequentially at verified end offset and call `file.Sync()`.
  4. On **any** write/short-write-with-error/sync error: acquire `stateMu.Lock()`, set `healthy = false`, store `poisonErr`, release locks, leave `s.root` unchanged at `curRoot`, and return `ERR_STORAGE_FAILURE` (outcome is **uncertain** — the frame may have survived on disk). Subsequent new reads/writes/acquisitions fail with `ERR_POISONED` until `Close()` + fresh `OpenLocal()`.
  5. Only after `Sync()` succeeds: acquire `stateMu.Lock()`, atomically publish `s.root = nextRoot` and `s.publishedOffset = nextOffset`, release `stateMu.Unlock()`, return `WriteResult` while releasing `writeMu`.
- **`Close()`:** Acquires `writeMu` -> `stateMu.Lock()`, marks `closed = true`, closes `local.wal`, unlocks & closes `LOCK`. Repeated `Close()` is idempotent (`nil`). Previously acquired `*ReadView` instances remain readable on their captured root.

---

## 5. Platform Durability Parity

- **Linux (Authoritative):** POSIX `open(O_NOFOLLOW)`, `flock(LOCK_EX|LOCK_NB)`, `fsync(file)`, `fsync(dirfd)`, `renameat2(RENAME_NOREPLACE)` for fresh creation, and same-directory POSIX atomic `rename` (`RenameReplace`) + `fsync(dirfd)` for `UpgradeLocal`.
- **Windows (Verified Local NTFS):** `LockFileEx(LOCKFILE_EXCLUSIVE_LOCK | LOCKFILE_FAIL_IMMEDIATELY)`, `FlushFileBuffers` on file handles, `CreateFileW(GENERIC_WRITE, FILE_FLAG_BACKUP_SEMANTICS) + FlushFileBuffers` on NTFS directory handles, and `MoveFileExW(MOVEFILE_REPLACE_EXISTING)` after closing staging/target handles for `RenameReplace`. While operational primitives execute cleanly on Windows NTFS, Linux local FS remains the authoritative durability acceptance platform per `FTTDB-MASTER-01`.

---

## 6. Operational Recovery Guide

- After an abrupt process crash: wait for OS lock release, optionally run `verityctl local verify --dir <path>` to inspect the file non-destructively, then reopen via `verityctl local get/status/...` (or `OpenLocal`) to truncate any eligible incomplete append tail safely.
- **Never** manually delete `LOCK`, edit `local.wal`, or wipe the directory on a checksum/corruption error; preserve the directory for inspection.
- Copy backups only while the store is cleanly closed.
- Storage footprint grows monotonically with append-only `local.wal` frames and distinct live keys in RAM (compaction and MVCC history belong to Phases 03 and 10–11).
