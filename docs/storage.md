# VerityDB Storage & Recovery Format Reference

VerityDB maintains strict separation between single-node local WAL storage and replicated Raft consensus storage. Normative byte layouts and crash-cut contracts live under `docs/spec/`:

- **Local journal (`VDBLOC01` / `VDBLOC02`):** [docs/spec/local-journal.md](spec/local-journal.md), [docs/spec/local-storage.md](spec/local-storage.md) — framing, CRC domains, torn-tail eligibility vs complete corruption, exclusive `LOCK`, and explicit `v1 -> v2` upgrade.
- **MVCC histories & exports (`VDB-HISTORY-01`):** [docs/spec/mvcc.md](spec/mvcc.md) — ternary `PRESENT` / `DELETED` / `NEVER_MUTATED` semantics, `RetentionFloor = 0`, pinned views, and opaque byte keys.
- **Raft hard state, manifest & log (`VDBRMF02`, `VDBRLG01`):** [docs/spec/raft-consensus.md](spec/raft-consensus.md), [docs/spec/replicated-state.md](spec/replicated-state.md) — atomic hard-state replacement, committed lower bound, and recovery from genesis vs selected boundary.
- **Recovery snapshots (`VDBSNP01`, `VDBSTA08`):** [docs/spec/recovery-snapshots.md](spec/recovery-snapshots.md) — exact boundary `(LastIndex, LastTerm)`, combined MVCC + session image encoding, digest domains, and three-path replay equivalence.
- **Physical log-prefix compaction:** [docs/spec/log-compaction.md](spec/log-compaction.md) — suffix preservation (including uncommitted entries), `mutationRev` revalidation, handle pinning, and restricted orphan reclamation.
- **Durable client session file (`VDBCLI08`):** [docs/spec/client-session-file.md](spec/client-session-file.md) — `IDLE -> PENDING -> RESULT_READY -> IDLE/EXHAUSTED`.

## Fail-Closed Policy

- Missing or corrupt selected files refuse startup and preserve on-disk evidence. Never select an older generation by filename or timestamp, and never delete `identity.bin`, `hardstate.bin`, or `raft-manifest.bin` to force recovery.
- Recovery images are internal Raft catch-up artifacts, not an authenticated general-purpose backup/restore service.
- Process kills on WSL2 `ext4` and modeled `ModeledFS` cuts are distinct evidence types; physical power-loss testing has not been performed.
