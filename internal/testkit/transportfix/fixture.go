// Package transportfix provides strictly test-only synthetic peer handlers,
// deterministic pause/drop gates, and a bounded loopback FaultProxy.
// Production packages (cmd/verityd, internal/server, internal/transport/...) MUST NEVER import this package.
package transportfix

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"sync"
	"time"

	"veritydb/internal/transport"
	"veritydb/internal/transport/wire"
)

const MaxRecordedInvocations = 4096

// InvocationRecord records a validated inbound peer dispatch inside the test fixture.
// Fixture=true explicitly distinguishes synthetic fixture events from normal runtime operations.
type InvocationRecord struct {
	Fixture       bool   `json:"fixture"`
	Index         uint64 `json:"index"`
	SourceNodeID  string `json:"source_node_id"`
	Method        string `json:"method"`
	TokenPrefix   string `json:"token_prefix"`
	AttemptSeq    uint64 `json:"attempt_seq"`
	ChallengeHex  string `json:"challenge_hex,omitempty"`
	Term          uint64 `json:"term,omitempty"`
	EntryCount    int    `json:"entry_count,omitempty"`
	ChunkOffset   uint64 `json:"chunk_offset,omitempty"`
	ChunkLen      int    `json:"chunk_len,omitempty"`
	ReceivedAtUTC string `json:"received_at_utc"`
}

// GateAction controls how an armed deterministic gate behaves after recording invocation.
type GateAction string

const (
	GateWaitUntilReleased GateAction = "wait_release"
	GateWaitPastDeadline  GateAction = "wait_deadline"
)

type armedGate struct {
	match   string
	action  GateAction
	entered chan InvocationRecord
	release chan struct{}
}

// GateHandle lets tests synchronize deterministically with inbound handler execution.
type GateHandle struct {
	Entered <-chan InvocationRecord
	release chan struct{}
	once    sync.Once
}

// Release unblocks a paused handler waiting on this gate.
func (g *GateHandle) Release() {
	if g == nil {
		return
	}
	g.once.Do(func() {
		close(g.release)
	})
}

// ScriptedHandler implements transport.PeerHandler with synthetic consensus replies and deterministic test gates.
// It performs zero disk/WAL/MVCC operations and explicitly marks all observations with Fixture=true.
type ScriptedHandler struct {
	mu          sync.Mutex
	invocations []InvocationRecord
	nextIdx     uint64

	voteReply     wire.RequestVoteResponse
	appendReply   wire.AppendEntriesResponse
	snapshotReply wire.InstallSnapshotResponse
	statusByMeth  map[wire.Method]wire.StatusCode
	gate          *armedGate
}

// NewScriptedHandler returns a fixture handler initialized with safe default synthetic replies.
func NewScriptedHandler() *ScriptedHandler {
	return &ScriptedHandler{
		voteReply: wire.RequestVoteResponse{Term: 1, VoteGranted: false},
		appendReply: wire.AppendEntriesResponse{
			Term:    1,
			Success: false,
		},
		snapshotReply: wire.InstallSnapshotResponse{
			Term:    1,
			Receipt: wire.ReceiptRejected,
		},
		statusByMeth: make(map[wire.Method]wire.StatusCode),
	}
}

func (h *ScriptedHandler) SetVoteReply(r wire.RequestVoteResponse) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.voteReply = r
}

func (h *ScriptedHandler) SetAppendReply(r wire.AppendEntriesResponse) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.appendReply = r
}

func (h *ScriptedHandler) SetSnapshotReply(r wire.InstallSnapshotResponse) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.snapshotReply = r
}

// SetMethodStatus overrides a method to reply with a correlated wire StatusCode (or StatusOK to clear).
func (h *ScriptedHandler) SetMethodStatus(m wire.Method, st wire.StatusCode) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if st == wire.StatusOK {
		delete(h.statusByMeth, m)
		return
	}
	h.statusByMeth[m] = st
}

// ArmGate configures a one-shot deterministic pause gate matching either method name or challenge string (empty matches next request).
func (h *ScriptedHandler) ArmGate(match string, action GateAction) *GateHandle {
	h.mu.Lock()
	defer h.mu.Unlock()
	entered := make(chan InvocationRecord, 1)
	rel := make(chan struct{})
	h.gate = &armedGate{
		match:   match,
		action:  action,
		entered: entered,
		release: rel,
	}
	return &GateHandle{Entered: entered, release: rel}
}

// Invocations returns a bounded snapshot copy of all recorded handler dispatches.
func (h *ScriptedHandler) Invocations() []InvocationRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]InvocationRecord, len(h.invocations))
	copy(out, h.invocations)
	return out
}

func (h *ScriptedHandler) HandlePeerRequest(ctx context.Context, req transport.InboundRequest) (transport.OutboundReply, error) {
	rec := InvocationRecord{
		Fixture:       true,
		SourceNodeID:  req.SourceNodeID,
		Method:        req.Method.String(),
		TokenPrefix:   hex.EncodeToString(req.InstanceToken[:4]),
		AttemptSeq:    req.AttemptSeq,
		ReceivedAtUTC: time.Now().UTC().Format(time.RFC3339Nano),
	}
	var chStr string
	switch req.Method {
	case wire.MethodProbe:
		if req.Payload.ProbeReq != nil {
			rec.ChallengeHex = hex.EncodeToString(req.Payload.ProbeReq.Challenge)
			chStr = string(req.Payload.ProbeReq.Challenge)
		}
	case wire.MethodRequestVote:
		if req.Payload.VoteReq != nil {
			rec.Term = req.Payload.VoteReq.CandidateTerm
		}
	case wire.MethodAppendEntries:
		if req.Payload.AppendReq != nil {
			rec.Term = req.Payload.AppendReq.LeaderTerm
			rec.EntryCount = len(req.Payload.AppendReq.Entries)
		}
	case wire.MethodInstallSnapshot:
		if req.Payload.SnapshotReq != nil {
			rec.Term = req.Payload.SnapshotReq.LeaderTerm
			rec.ChunkOffset = req.Payload.SnapshotReq.ChunkOffset
			rec.ChunkLen = len(req.Payload.SnapshotReq.ChunkData)
		}
	}

	h.mu.Lock()
	h.nextIdx++
	rec.Index = h.nextIdx
	if len(h.invocations) >= MaxRecordedInvocations {
		copy(h.invocations, h.invocations[1:])
		h.invocations[len(h.invocations)-1] = rec
	} else {
		h.invocations = append(h.invocations, rec)
	}

	var matchedGate *armedGate
	if h.gate != nil && (h.gate.match == "" || h.gate.match == req.Method.String() || h.gate.match == chStr) {
		matchedGate = h.gate
		h.gate = nil
	}
	voteReply := h.voteReply
	appendReply := h.appendReply
	snapReply := h.snapshotReply
	overrideStatus, hasStatus := h.statusByMeth[req.Method]
	h.mu.Unlock()

	if matchedGate != nil {
		select {
		case matchedGate.entered <- rec:
		default:
		}
		switch matchedGate.action {
		case GateWaitPastDeadline:
			// Intentionally block until release gate closes (simulates stalled responder even if HTTP caller cancels).
			<-matchedGate.release
		default:
			select {
			case <-matchedGate.release:
			case <-ctx.Done():
				return transport.OutboundReply{Status: wire.StatusReceiverDeadline}, nil
			}
		}
	}

	if ctx.Err() != nil {
		return transport.OutboundReply{Status: wire.StatusReceiverDeadline}, nil
	}
	if hasStatus {
		return transport.OutboundReply{Status: overrideStatus}, nil
	}

	switch req.Method {
	case wire.MethodProbe:
		if req.Payload.ProbeReq == nil {
			return transport.OutboundReply{Status: wire.StatusInternalFailure}, nil
		}
		return transport.OutboundReply{
			Status:  wire.StatusOK,
			Payload: wire.Payload{ProbeResp: &wire.ProbeResponse{Challenge: bytes.Clone(req.Payload.ProbeReq.Challenge)}},
		}, nil

	case wire.MethodRequestVote:
		resp := voteReply
		if resp.VoteGranted && req.Payload.VoteReq != nil && resp.Term == 0 {
			resp.Term = req.Payload.VoteReq.CandidateTerm
		}
		return transport.OutboundReply{
			Status:  wire.StatusOK,
			Payload: wire.Payload{VoteResp: &resp},
		}, nil

	case wire.MethodAppendEntries:
		resp := appendReply
		if resp.Success && req.Payload.AppendReq != nil {
			if resp.Term == 0 {
				resp.Term = req.Payload.AppendReq.LeaderTerm
			}
			// If scripted MatchIndex wasn't explicitly set to contradict, match request tail (works for heartbeats too).
			if resp.MatchIndex == 0 {
				resp.MatchIndex = req.Payload.AppendReq.PrevLogIndex + uint64(len(req.Payload.AppendReq.Entries))
			}
		}
		return transport.OutboundReply{
			Status:  wire.StatusOK,
			Payload: wire.Payload{AppendResp: &resp},
		}, nil

	case wire.MethodInstallSnapshot:
		resp := snapReply
		if req.Payload.SnapshotReq != nil {
			if resp.TransferID == ([16]byte{}) {
				resp.TransferID = req.Payload.SnapshotReq.TransferID
			}
			if resp.Term == 0 && resp.Receipt != wire.ReceiptRejected {
				resp.Term = req.Payload.SnapshotReq.LeaderTerm
			}
			if resp.Receipt == wire.ReceiptInstalled && resp.NextExpectedOffset == 0 {
				resp.NextExpectedOffset = req.Payload.SnapshotReq.TotalBytes
			} else if resp.Receipt == wire.ReceiptStaged && resp.NextExpectedOffset == 0 {
				resp.NextExpectedOffset = req.Payload.SnapshotReq.ChunkOffset + uint64(len(req.Payload.SnapshotReq.ChunkData))
			}
		}
		return transport.OutboundReply{
			Status:  wire.StatusOK,
			Payload: wire.Payload{SnapshotResp: &resp},
		}, nil

	default:
		return transport.OutboundReply{Status: wire.StatusUnsupportedCapability}, nil
	}
}

// ComputeTokenDigest8 returns the 16-hex-char SHA-256 prefix matching sim.TokenDigest without importing sim.
func ComputeTokenDigest8(tok [16]byte) string {
	s := sha256.Sum256(tok[:])
	return hex.EncodeToString(s[:8])
}
