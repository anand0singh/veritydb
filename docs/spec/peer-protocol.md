# VerityDB Peer Transport & Protocol Specification (`FTTDB-P05-01`)

- **Status:** Normative (`VDBRPC01` v1)
- **Milestone:** Phase 05 (rev 1.0)
- **Scope:** Bounded peer wire framing, HTTP/1.1 transport envelopes, client status/readiness boundary, correlation, and error separation. No Raft durability, vote counting, replication, or snapshot installation exists in Phase 05.

---

## 1. HTTP Route & Media Boundary

Two isolated HTTP/1.1 servers bind `member.peer_addr` and `member.client_addr` separately without `http.ServeMux` (to disable path cleaning and automatic redirects).

### 1.1 Peer Listener Routes (`member.peer_addr`)

| Route | HTTP Method | Allowed Wire Methods | Frame Cap | Normal Mode Behavior |
|---|---|---|---|---|
| `/peer/v1/rpc` | `POST` | `Probe (1)`, `RequestVote (2)`, `AppendEntries (3)` | `max_ordinary_frame_bytes` (default `2,097,152` B) | `Probe`: live echo; `RequestVote`/`AppendEntries`: correlated `StatusUnsupportedCapability (1)` |
| `/peer/v1/snapshot-chunk` | `POST` | `InstallSnapshot (4)` ONLY | `max_snapshot_frame_bytes` (default `4,198,400` B) | Correlated `StatusUnsupportedCapability (1)` |

**Mandatory Peer HTTP Rules:**
- Request URI must have no query string (`RawQuery == ""`), no fragment, no userinfo, exact raw path (`EscapedPath() == Path`), no `//` or `.`/`..` segments.
- Request method must be `POST` (non-`POST` returns `405 Method Not Allowed`).
- `Content-Type` header must appear once with exact value `application/vnd.veritydb.peer.v1+binary` (parameters prohibited; invalid/missing returns `415 Unsupported Media Type`).
- `Content-Encoding` must be absent or exact `"identity"` (any compression returns `415 Unsupported Media Type` with `Connection: close`; response client disables automatic decompression).
- Outbound client sets `CheckRedirect` returning error, `Proxy: nil`, `DisableCompression: true`, `Content-Type: application/vnd.veritydb.peer.v1+binary`.
- Malformed prefix, unknown method, wrong cluster/destination/source, invalid length, or route/body overflow return bounded generic HTTP `4xx` (`400`/`403`/`404`/`413`/`415`/`429`) with empty/generic plain text and **never** reach `PeerHandler` or reflect arbitrary input bytes.
- Correlated binary operational errors (after valid prefix + identity + method validation) return HTTP `200 OK` with `Content-Type: application/vnd.veritydb.peer.v1+binary`, inverted `(Source, Destination)`, copied `(Cluster, Method, InstanceToken, AttemptSeq)`, nonzero `Status` (`1..5`), and `PayloadLen == 0`.
- Ordinary non-`200` HTTP status on response is rejected by client (`ErrHTTPRejected`), even if body resembles binary bytes.

### 1.2 Client Listener Routes (`member.client_addr`)

| Route | Method | Behavior in Phase 05 |
|---|---|---|
| `/health/live` | `GET` | `200 OK` while process runtime is alive and not stopping; `503` otherwise. |
| `/health/transport-ready` | `GET` | `200 OK` iff both peer and client listeners bound & running and runtime not stopping; `503` otherwise. |
| `/health/ready` | `GET` | Always `503 Service Unavailable` with JSON `mode: "transport-only"`, `code: "ERR_NOT_IMPLEMENTED"`, `reason: "CONSENSUS_NOT_IMPLEMENTED"`. |
| `/v1/status` | `GET` | `200 OK` truthful JSON status (`protocol_version`, `cluster_id`, `node_id`, `instance_token`, `config_fingerprint`, `mode: "transport-only"`, readiness booleans, configured peer IDs, supported/unsupported capabilities, `diagnostics`). Never emits invented `term`, `role`, `commit_index`, keys, or values. |
| `/v1/transactions` | `POST` | Validates strict bounded JSON (`max_http_body_bytes`) and canonical `VDBC` command (`400`/`413` on malformed/oversize); well-formed requests return `501 Not Implemented` (`ERR_NOT_IMPLEMENTED`, `mode: "transport-only"`). Never opens or writes `LocalStore`. |
| `/v1/read` | `POST` | Validates strict bounded JSON read schema (`max_read_batch_keys <= 256` keys; `400`/`413` on malformed/oversize); well-formed requests return `501 Not Implemented` (`ERR_NOT_IMPLEMENTED`). |

No `/peer/*` path is reachable on the client listener (`404`), and no `/v1/*` or `/health/*` path is reachable on the peer listener (`404`).

---

## 2. Binary Frame Envelope (`VDBRPC01`, Version `1`)

All integers are unsigned **big-endian** fixed-width integers. Prefix size = **52 bytes**.

| Offset | Size | Field | Normative Constraint |
|---:|---:|---|---|
| 0 | 8 | `Magic` | Exact ASCII `"VDBRPC01"` (`0x56 44 42 52 50 43 30 31`) |
| 8 | 2 | `Version` (`uint16`) | Exact `1` (nonzero else `ErrUnsupportedVersion`) |
| 10 | 1 | `Direction` (`uint8`) | `1` = Request, `2` = Response |
| 11 | 1 | `Method` (`uint8`) | `1` = `Probe`, `2` = `RequestVote`, `3` = `AppendEntries`, `4` = `InstallSnapshot` |
| 12 | 2 | `Status` (`uint16`) | Request: MUST be `0`. Response: `0` = normal payload; `1..5` = operational status (`PayloadLen == 0` mandatory) |
| 14 | 2 | `Reserved0` (`uint16`) | MUST be `0` |
| 16 | 16 | `InstanceToken` | 16-byte initiating process token; MUST be nonzero |
| 32 | 8 | `AttemptSeq` (`uint64`) | Initiating attempt sequence; MUST be nonzero (`>= 1`) |
| 40 | 2 | `ClusterLen` (`uint16`) | `1..maxIdentityBytes` (codec bound `<= 128`) |
| 42 | 2 | `SourceLen` (`uint16`) | `1..maxIdentityBytes` (codec bound `<= 128`) |
| 44 | 2 | `DestLen` (`uint16`) | `1..maxIdentityBytes` (codec bound `<= 128`) |
| 46 | 2 | `Reserved1` (`uint16`) | MUST be `0` |
| 48 | 4 | `PayloadLen` (`uint32`) | Total checked `uint64(52) + C + S + D + P == uint64(len(frame)) <= frameCap` |
| 52 | `C` | `Cluster` | Canonical cluster bytes |
| `52+C` | `S` | `Source` | Canonical source node bytes |
| `52+C+S` | `D` | `Destination` | Canonical destination node bytes |
| `52+C+S+D` | `P` | `Payload` | Method payload (or `0` bytes when `Direction==2 && Status!=0`) |

### Canonical Runtime Identities (VerityDB Binding)
- **Wire Codec Boundary (`internal/transport/wire`):** Permits `1 <= len <= MaxIdentityBytes (128)` for generic framing tests (`maxEnvelopeOverhead = 52 + 3*128 = 436` bytes).
- **VerityDB Admission Boundary (`ValidateVerityIdentities` / `httppeer` / `transport`):**
  - `Cluster` MUST be exact 16-byte `model.ClusterID` (`!allZero`), matching local `cfg.ClusterID[:]`.
  - `Source` and `Destination` MUST be `1..64` canonical ASCII matching `[a-z0-9][a-z0-9_-]{0,63}`; `Destination` MUST equal local `NodeID`; `Source` MUST match a distinct configured voter (`Source != localNodeID`).

---

## 3. Registered Transport Status Codes (`Direction = 2`)

| Code | Name | Meaning | Payload Allowed | `DeliveryUncertain` at Caller |
|---:|---|---|---:|---|
| 0 | `StatusOK` | Normal method response body | Method-dependent | `false` |
| 1 | `StatusUnsupportedCapability` | Known method not active in this mode | Empty (`0` B) | `false` |
| 2 | `StatusOverloaded` | Admission/queue/byte budget saturated | Empty (`0` B) | `false` |
| 3 | `StatusReceiverDeadline` | Handler context/budget expired | Empty (`0` B) | `true` |
| 4 | `StatusInternalFailure` | Sanitized internal handler failure | Empty (`0` B) | `true` |
| 5 | `StatusShuttingDown` | Peer runtime stopping/draining | Empty (`0` B) | `true` (conservative) |

Unknown status codes (`> 5`), nonzero `Status` on `Direction = 1`, or nonzero `Status` with `PayloadLen > 0` are rejected at decode.

---

## 4. Method Payload Grammars

### 4.1 `MethodProbe = 1` (`/peer/v1/rpc`)
- **Request & `StatusOK` Response (`2..258` B):**
  - `[0..2)`: `ChallengeLen` (`uint16`, `0..256`)
  - `[2..2+ChallengeLen)`: `Challenge` opaque bytes
- Caller verifies `bytes.Equal(resp.Challenge, req.Challenge)`.

### 4.2 `MethodRequestVote = 2` (`/peer/v1/rpc`)
- **Request (`24` B exact):**
  - `[0..8)`: `CandidateTerm` (`uint64`, `>= 1`)
  - `[8..16)`: `LastLogIndex` (`uint64`)
  - `[16..24)`: `LastLogTerm` (`uint64`; `== 0` if `LastLogIndex == 0`, else `1 <= LastLogTerm <= CandidateTerm`)
- **Response (`16` B exact):**
  - `[0..8)`: `Term` (`uint64`; if `VoteGranted == 1`, `Term >= 1`)
  - `[8]`: `VoteGranted` (`uint8`, `0` or `1`)
  - `[9..16)`: `Reserved` (7 zero bytes)
- **Caller Correlation Policy:** If `VoteGranted == true` and `resp.Term != req.CandidateTerm`, `ValidateRequestVoteResponseContext` rejects the contradictory grant as a protocol anomaly (`ErrMismatchedResponse`). Denials with higher `Term` are preserved unchanged.

### 4.3 `MethodAppendEntries = 3` (`/peer/v1/rpc`)
- **Request (`36` B fixed + `EntryCount` entries):**
  - `[0..8)`: `LeaderTerm` (`uint64`, `>= 1`)
  - `[8..16)`: `PrevLogIndex` (`uint64`)
  - `[16..24)`: `PrevLogTerm` (`uint64`; `== 0` if `PrevLogIndex == 0`, else `1 <= PrevLogTerm <= LeaderTerm`)
  - `[24..32)`: `LeaderCommit` (`uint64`; NOT capped to batch end)
  - `[32..34)`: `EntryCount` (`uint16`, `<= maxAppendEntries (64)`)
  - `[34..36)`: `Reserved` (`uint16 == 0`)
  - If `EntryCount > 0`, `PrevLogIndex <= math.MaxUint64 - uint64(EntryCount)` checked BEFORE looping/allocating. (Heartbeat `EntryCount == 0` permits `PrevLogIndex == math.MaxUint64`.)
- **Each Entry (`24` B header + `PayloadLen` B):**
  - `[0..8)`: `Index` (`uint64`, MUST equal `PrevLogIndex + 1 + i`)
  - `[8..16)`: `Term` (`uint64`, `1 <= Term <= LeaderTerm` and monotone `>= prevEntryOrPrevLogTerm`)
  - `[16]`: `Kind` (`uint8`):
    - `1` (`EntryKindNoop`): internal no-op (`PayloadLen == 0` mandatory; maps semantically to `model.CommandKindSystemNoop` without duplicating `VDBC` bytes)
    - `2` (`EntryKindUserTxn`): canonical user txn (`1 <= PayloadLen <= limits.MaxCommandBytes`, MUST pass `model.DecodeUserCommand(payload, limits)` pre-dispatch; `CommandKindSystemNoop`/`CommandKindSystemReadBarrier` disallowed here)
  - `[17..20)`: `Reserved` (3 zero bytes)
  - `[20..24)`: `PayloadLen` (`uint32`)
  - `[24..24+PayloadLen)`: `Payload` (owned copy)
- **Response (`40` B exact):**
  - `[0..8)`: `Term` (`uint64`; if `Success == 1`, `>= 1`)
  - `[8]`: `Success` (`uint8`, `0` or `1`)
  - `[9]`: `ConflictKind` (`uint8`): `0` `None`, `1` `MissingSuffix`, `2` `ConflictingTerm`, `3` `CompactedBoundary`
  - `[10..16)`: `Reserved` (6 zero bytes)
  - `[16..24)`: `MatchIndex` (`uint64`)
  - `[24..32)`: `ConflictIndex` (`uint64`)
  - `[32..40)`: `ConflictTerm` (`uint64`)
  - Rules: `Success == 1 => ConflictKind == 0 && ConflictIndex == 0 && ConflictTerm == 0` (and caller checks `MatchIndex == req.PrevLogIndex + uint64(len(req.Entries))`); `Success == 0 => MatchIndex == 0`, and `MissingSuffix => ConflictIndex >= 1 && ConflictTerm == 0`, `ConflictingTerm|CompactedBoundary => ConflictIndex >= 1 && ConflictTerm >= 1`, `None => ConflictIndex == 0 && ConflictTerm == 0`.

### 4.4 `MethodInstallSnapshot = 4` (`/peer/v1/snapshot-chunk` ONLY)
- **Request (`128` B fixed + `ChunkLen` B):**
  - `[0..8)`: `LeaderTerm` (`>= 1`)
  - `[8..16)`: `LastIncludedIndex` (`>= 1`)
  - `[16..24)`: `LastIncludedTerm` (`1 <= LastIncludedTerm <= LeaderTerm`)
  - `[24..40)`: `TransferID` (`[16]byte != 0`)
  - `[40..48)`: `TotalBytes` (`uint64`, `1 <= TotalBytes <= 16 GiB`)
  - `[48..56)`: `ChunkOffset` (`uint64`, `< TotalBytes`)
  - `[56..88)`: `ImageSHA256` (`[32]byte`)
  - `[88..120)`: `ChunkSHA256` (`[32]byte`, MUST equal `sha256.Sum256(ChunkData)`)
  - `[120..124)`: `ChunkLen` (`uint32`, `1 <= ChunkLen <= MaxSnapshotChunkBytes`, `<= TotalBytes - ChunkOffset`)
  - `[124]`: `Final` (`uint8`, `0` or `1`; `1` iff `uint64(ChunkLen) == TotalBytes - ChunkOffset`)
  - `[125..128)`: `Reserved` (3 zero bytes)
  - `[128..128+ChunkLen)`: `ChunkData` (no allocation derived from `TotalBytes`!)
- **Response (`40` B exact):**
  - `[0..8)`: `Term` (`uint64`; if `Receipt != Rejected`, `>= 1`)
  - `[8..24)`: `TransferID` (`[16]byte != 0`; caller enforces `== req.TransferID`)
  - `[24..32)`: `NextExpectedOffset` (`uint64`; caller enforces `<= req.TotalBytes`, and if `Installed` then `== req.TotalBytes`)
  - `[32]`: `Receipt` (`uint8`: `0=Rejected`, `1=Staged`, `2=Installed`)
  - `[33..40)`: `Reserved` (7 zero bytes)

---

## 5. Correlation Tuple & Security Boundary

Every response check validates the exact 7-tuple:
`(Version=1, Direction=2, Cluster=req.Cluster, Source=req.Destination, Destination=req.Source, Method=req.Method, InstanceToken=req.InstanceToken, AttemptSeq=req.AttemptSeq)`
before any normal body or higher term is exposed to callers.

**Security Model Note:** Static identity checking prevents accidental cross-cluster/misrouted traffic on a trusted loopback or isolated private network. Plain HTTP/1.1 provides NO cryptographic authentication, confidentiality, or anti-tamper protection; public/untrusted deployments remain out of scope for Phase 05 and require mTLS and peer auth in future hardening.

---

## 6. Independent Golden Fixture Regeneration (`internal/transport/wire/testdata/golden_frames.json`)

The committed fixtures in `internal/transport/wire/testdata/golden_frames.json` were generated independently of `internal/transport/wire` using big-endian byte construction from the offsets in Section 2 and Section 4. To regenerate or audit any fixture frame independently:
1. Build the 52-byte big-endian header: `"VDBRPC01"` (`8`B) + `uint16(1)` (`2`B) + `Direction` (`1`B) + `Method` (`1`B) + `Status` (`2`B) + `0x0000` (`2`B) + `InstanceToken` (`16`B) + `uint64` `AttemptSeq` (`8`B) + `uint16` lengths `(ClusterLen, SourceLen, DestLen)` (`6`B) + `0x0000` (`2`B) + `uint32` `PayloadLen` (`4`B).
2. Append raw canonical identity bytes (`Cluster`, `Source`, `Destination`) verbatim, followed by the method's fixed big-endian payload (for `InstallSnapshot`, compute `SHA-256` independently over the raw chunk bytes).
3. Hex-encode the resulting byte slice in lowercase without whitespace and assert byte-for-byte parity via `TestP05FRM01IndependentGoldenFrames`.
