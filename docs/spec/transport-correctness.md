# VerityDB Phase 05 Transport Correctness & Proof Obligations (`FTTDB-P05-01`)

- **Specification:** `FTTDB-P05-01` (rev 1.0)
- **Trust & Failure Model:** Trusted loopback or isolated private network without TLS/mTLS; asynchronous/unreliable packet timing (drop, delay, duplication, reordering, asymmetric partition, process crash/restart); cooperative context-aware handler scheduling; correct Go runtime and stdlib within stated memory/connection caps.

---

## 1. Phase 05 Safety Invariants (`P05-I01` .. `P05-I20`)

| ID | Statement | Primary Enforcement |
|---|---|---|
| `P05-I01` | Only configured cluster and exact source/destination identities reach a peer handler. | HTTP route + `DecodeFrame` + `ValidateVerityIdentities` + immutable membership check before `HandlePeerRequest` |
| `P05-I02` | A caller addresses only a configured remote peer through fixed endpoint and route. | Target resolution from immutable `PeerMap`, self-call rejection before dial, `Proxy: nil`, `CheckRedirect` refusal |
| `P05-I03` | Every accepted frame has exactly one supported versioned interpretation. | Exact magic `VDBRPC01`, `Version == 1`, strict enum tags, zero reserved bits, full cursor consumption |
| `P05-I04` | Every accepted nested payload satisfies method-specific counts, widths, limits and checked arithmetic. | Method decoders, overflow-safe `PrevLogIndex+EntryCount`, SHA-256 chunk verification, canonical `model.DecodeUserCommand` |
| `P05-I05` | Ordinary and snapshot frames cannot bypass their independent byte ceilings. | Disjoint fixed paths `/peer/v1/rpc` (`2 MiB`) vs `/peer/v1/snapshot-chunk` (`4 MiB + 4 KiB`), checked `ContentLength` + `io.LimitReader(cap+1)` |
| `P05-I06` | Attempts are unique within an initiating process token; sequence zero and wrap are forbidden. | Startup `crypto/rand` token check (fail closed on error/zero) + `atomic.Uint64` CAS allocator failing before wrap |
| `P05-I07` | Only a response matching all expected correlation fields is delivered as a valid response. | 7-tuple envelope verification + method context check (`Challenge`, `VoteGranted` term, `Success` `MatchIndex`, `TransferID`/offset) |
| `P05-I08` | One admitted attempt has at most one local terminal completion. | Single inline completion owner per `Call` + `sync.Once`/atomic state preventing duplicate or reopened completions |
| `P05-I09` | A retry, timeout or cancellation is not evidence of remote non-execution. | Typed `TransportError.DeliveryUncertain`, new `AttemptSeq` per outbound call, documented receiver continuation semantics |
| `P05-I10` | Accepted message bytes and returned results cannot be altered through unrelated mutable buffers. | Owned copy on encode, copy-on-decode slice cloning, immutable `InboundRequest` / `CallResult` payloads |
| `P05-I11` | Queues, bodies, connections and pending calls are bounded and overload has a distinct operational result. | `limitListener`, per-peer `max_inflight_per_peer`, global `normalSlots` + `controlReserveSlots` + `snapshotSlots` + `admittedBytes` budget, `StatusOverloaded`/`ErrOverloaded` |
| `P05-I12` | All admitted cooperative work and owned resources can be canceled or drained under a bounded shutdown policy. | `TransportRuntime` two-listener rollback, unexpected exit watcher, `http.Server.Shutdown(timeout)` + force-close fallback + `WaitGroup` |
| `P05-I13` | Peer and client routes remain separate; no public caller can inject internal consensus commands. | Dedicated `peerSrv` (`PeerAddr`) vs `clientSrv` (`ClientAddr`), unsupported `/v1/transactions` & `/v1/read`, `EntryKindNoop` confined to peer wire |
| `P05-I14` | No normal Phase 05 handler returns a real vote, durable append, installed snapshot or committed transaction success. | `NormalPeerHandler` emits `StatusUnsupportedCapability`; fixture handlers isolated strictly in `internal/testkit/transportfix` |
| `P05-I15` | Transport messages cannot bypass the Phase 04 local durable controller or mutate its journal or root. | Acyclic package graph (zero `internal/storage*` or `internal/transaction` imports in `internal/transport*`, `internal/server`, `cmd/verityd`) + regression verification |
| `P05-I16` | Simulator traces are deterministic for the same concrete schedule and record bounded causal events. | Logical `(Tick, Phase, Seq)` min-heap, SplitMix64 local PRNG, serialized schedule JSON, canonical `VDBSIM-TRACE-V1` JSONL & SHA-256 |
| `P05-I17` | Partition, delay, duplicate, drop, cancel and restart semantics are independent, explicit and observable. | 6 independent directed edge policies `(src, dst)`, explicit `DeliveryID` vs `AttemptSeq`, separate incarnation tokens |
| `P05-I18` | Operational errors never masquerade as Raft domain rejections or terminal business outcomes. | Separate `wire.StatusCode`, `transport.TransportError`, and `model.CodedError` vs `RequestVote.VoteGranted` / `AppendEntries.Success` |
| `P05-I19` | Runtime readiness accurately describes transport-only capability and never asserts quorum write readiness. | `/health/transport-ready` (`200` when dual-bound) vs `/health/ready` (`503 CONSENSUS_NOT_IMPLEMENTED`), truthful `/v1/status` |
| `P05-I20` | Evidence, documentation and test controls do not misrepresent security, durability or functionality. | Isolated `verityfixd` fixture binary, `fixture: true` records, honest `BLOCKED` `-race` & `NO-GO` reporting |

---

## 2. Proof Sketches

### 2.1 Identity & Route Domination (`P05-I01`, `P05-I02`, `P05-I13`, `P05-I14`, `P05-I15`)
1. `httppeer.Server` uses a single non-`ServeMux` handler entry point; there are no secondary route registrations or package-init handlers.
2. Every request executes a strict sequential gate: raw URI check -> exact route & HTTP `POST` check -> media type & identity `Content-Encoding` -> route frame cap check & byte/slot admission -> `wire.DecodeFrame` -> `wire.ValidateVerityIdentities` (`Cluster == local.ClusterID`, `Source != local.NodeID`, configured peer lookup, `Destination == local.NodeID`) -> `model.DecodeUserCommand` (for `EntryKindUserTxn`). Only if all steps pass does execution invoke `PeerHandler.HandlePeerRequest`.
3. `cmd/verityd` constructs `httppeer.NewNormalHandler(identity)`, which handles only `MethodProbe` and rejects all consensus methods with `wire.StatusUnsupportedCapability`. Neither `cmd/verityd`, `internal/server`, nor `internal/transport/...` imports `internal/storage*` or `internal/testkit*`, eliminating any static call path to local storage mutations.

### 2.2 Correlation & Single Local Completion (`P05-I06`, `P05-I07`, `P05-I08`, `P05-I09`)
1. `AttemptAllocator` binds a nonzero `128`-bit process `InstanceToken` (failing startup if `crypto/rand` fails) and allocates strictly monotonic nonzero `AttemptSeq` integers (`1..MaxUint64`, refusing before wrap).
2. Outbound `Call` binds `AttemptMeta` prior to network I/O and waits synchronously within `Call` (single goroutine owning response decoding and context checks), acquiring a peer slot first and releasing via guaranteed `defer`. Because there is one owning result return path and no shared mutable channel keyed by peer ID, duplicate completions and send-on-closed panics are structurally impossible.
3. In `internal/transport/sim`, each `attemptRecord` holds a single boolean `completed`; the first event (`COMPLETE` via `DELIVER_RESP` or deadline/cancel) transitions `pending -> completed` and emits exactly one `COMPLETE` trace record. Subsequent in-flight deliveries log `LATE_DISCARD` and decrement `liveEvents` until the attempt record can be reclaimed cleanly.

### 2.3 Bounded Resource & Admission Accounting (`P05-I05`, `P05-I11`, `P05-I12`)
1. **Sockets:** `limitListener` tracks active `net.Conn` handles atomically; `max_peer_connections` bounds total accepted sockets before HTTP goroutine dispatch.
2. **Header Parsing:** `http.Server.ReadHeaderTimeout` (`2s`) and `MaxHeaderBytes` (`16 KiB` + documented Go `4096`B internal allowance) reject slowloris or oversized headers cleanly.
3. **Admitted Body Bytes & Handler Concurrency:** Before reading body, `/peer/v1/rpc` and `/peer/v1/snapshot-chunk` acquire weighted bytes (`ContentLength` or `routeFrameCap` for chunked) from global `admittedBytes <= max_peer_admitted_bytes` (`32 MiB`), plus slot capacity from `normalSlots` (`12`) / small-control reserve (`4`, only for `<= 4 KiB` frames later verified to be `Probe`/`RequestVote`/heartbeat) or `snapshotSlots` (`2`). Every `defer` releases byte reservation before slot release, ensuring `bytes <= cap` and preventing deadlocks because `PeerHandler` runs with zero admission locks held.
4. **Shutdown Convergence:** Canceling `runtimeCtx` signals cooperative handlers and outbound callers via context propagation; `http.Server.Shutdown(shutdownTimeout)` closes listeners cleanly, and expiry triggers immediate `srv.Close()` force-close fallback before returning.

---

## 3. Future Phase Obligations (Deferred Beyond Phase 05)

- **Phase 06 (Raft Consensus):** Must persist `(CurrentTerm, VotedFor)` and log entries *before* returning granted `RequestVote` or `Success: true` `AppendEntries` replies; must attach term/role/generation to `CallerContext` and validate incoming correlation + stale attempts without blocking the Raft state owner on network I/O; must process valid higher terms monotonically, enforce current-term majority commitment, and drive heartbeat/retry schedules.
- **Phase 07 (Replicated State Machine):** Must apply only committed entries via pure `internal/transaction` over deterministic MVCC roots.
- **Phase 08 (Session Deduplication):** Must persist `(ClientID, Sequence)` outcomes in replicated state; transport `(InstanceToken, AttemptSeq)` provides call correlation only, not transaction idempotence.
- **Phase 09 (Read Barriers):** Must establish quorum-confirmed read index barriers before serving strong `/v1/read`.
- **Phase 10–11 (Snapshot Install & Compaction):** Must verify full-image `ImageSHA256`, atomically install recovery snapshots, handle durable chunk offsets/disk quotas, and prove replay equivalence before log compaction.
- **Phase 12–15 (Cluster Launcher, Client SDK, Observability, Chaos):** Must implement mTLS/auth hardening for non-loopback clusters, client retry SDK, multi-node cluster orchestration, and recovery benchmarks.
