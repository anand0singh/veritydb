# veritydb

Crash-safe transactional KV engine in Go. Because *"we'll just `fsync` a map later"* is how postmortems are born.

Currently at **Phase 04** (`FTTDB-P04-01`) — single-node durable MVCC + atomic multi-key transactions. Distributed Raft, peer gossip, and cluster smoke are next in line.

---

## What Actually Works Right Now

- **No-nonsense binary WAL (`VDBLOC02` / `VL02`):** CRC32C-guarded frames, OS file locking (`LOCK`), strict legacy `VL01`-before-`VL02` ordering, and bounded prefix tail classification that refuses to silently swallow corruption. Existing `v1` stores keep working and only upgrade when you explicitly run `local upgrade` — no ambush migrations on boot.
- **Immutable MVCC timelines (`internal/storage/mvcc`):** Copy-on-write per-key version histories from `0..applied`, tombstones, binary keys, and empty values without confusing `"zero bytes"` with `"never existed"`. Pinned `ReadView`s never block writers.
- **Atomic multi-key transactions (`internal/transaction`):** Ordered predicates (`EXISTS`, `ABSENT`, `VALUE_EQUAL`, `MUTATION_VERSION_EQUAL`, `INTEGER_AT_LEAST`, `INTEGER_EQUAL`) + checked `int64` mutations (`PUT`, `DELETE`, `ADD_INT64`) against one frozen root. Either the whole batch commits at one version, or it deterministically rejects (`exit 3`) with zero partial debits.
- **Paranoid CLI & JSON ingress (`verityctl`):** Duplicate keys, uppercase tag hacks (`"CLIENT_ID"`), explicit `null`s, trailing tokens, leading-zero numbers (`"-00"`, `"01"`), and CR/LF base64 get bounced (`exit 2`) before ever touching the store directory.
- **Adversarial & crash verified:** Checked against an independent `math/big` oracle, `ModeledFS` fault injection, fuzzers, and real OS process kills mid-append, mid-sync, post-publish, and across every `UpgradeLocal` stage.

## What It Deliberately Does NOT Do (Yet)

- **No request deduplication until Phase 08:** Re-submitting the same `(client_id, sequence)` executes again (`not_deduplicated_phase04: true`). Handle retry math carefully if `stdout` drops after commit (`exit 1`).
- **No networking or Raft yet:** `verityd serve` and `veritycluster up` honestly return `ERR_NOT_IMPLEMENTED`. Local reads are single-node WAL barriers, not distributed quorum magic.
- **Zero compaction until Phase 11:** Every version stays on disk and in RAM. Storage is cheap; debugging missing history isn't.
- **Honest gate badge (`NO-GO` on Windows):** Builds, vet (including `GOOS=linux` cross-vet), CLI workflows, oracle equivalence, benchmarks, and crash matrices pass on Windows/NTFS, while `-race` is `BLOCKED` without `cgo`/`gcc`. No fake green badges until Linux `cgo` signs off.

---

## Quick Start

```sh
# Format, vet, and run the full test + crash/oracle suite
make fmt-check vet test

# Full Phase 04 verification gate (CLI smokes, fuzzing, benchmarks, coverage, manifest)
make verify-phase-04
```

Run a guarded balance transfer (`acct/A: 1000 -> 875`, `acct/B: 300 -> 425`) locally:

```sh
go build -o verityctl ./cmd/verityctl

./verityctl local init --dir ./txndemo --json
./verityctl local put --dir ./txndemo --key acct/A --value-b64 AAAAAAAAA+g= --json
./verityctl local put --dir ./txndemo --key acct/B --value-b64 AAAAAAAAASw= --json
./verityctl local txn --dir ./txndemo --file configs/transactions/transfer.example.json --json
./verityctl local get-many --dir ./txndemo --key acct/A --key acct/B --json
./verityctl local verify --dir ./txndemo --json
```

JSON txns expect exact lowercase keys (`client_id`, base-10 string `sequence`, `assertions`, `mutations`) and exit `0` on commit, `3` on deterministic business rejection, `2` on invalid input/structure, and `1` on lock/storage/delivery errors. Sample payloads live in [`configs/transactions/`](configs/transactions/transfer.example.json).

---

## Architecture & Evidence

- **Phase 04 Report:** [docs/phases/phase-04-report.md](docs/phases/phase-04-report.md) ([Phase 01](docs/phases/phase-01-report.md), [02](docs/phases/phase-02-report.md), [03](docs/phases/phase-03-report.md))
- **Architecture & Decisions:** [docs/architecture.md](docs/architecture.md) · [ADRs (`ADR-001`..`ADR-032`)](docs/adr/README.md)
- **Specs:** [transactions](docs/spec/transactions.md) · [mvcc](docs/spec/mvcc.md) · [local-journal](docs/spec/local-journal.md) · [local-storage](docs/spec/local-storage.md) · [errors](docs/spec/errors.md) · [fault-model](docs/spec/fault-model.md) · [proof-obligations](docs/spec/proof-obligations.md)
- **Traceability:** [docs/requirements.md](docs/requirements.md) · [docs/requirements.json](docs/requirements.json)
