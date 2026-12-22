// Package sim implements VerityDB's deterministic logical-clock transport
// simulator, directed fault matrix, canonical JSONL trace recorder, and
// independent causal trace oracle for Phase 05 testing.
package sim

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
)

const TraceSchema = "VDBSIM-TRACE-V1"

// EventKind identifies canonical causal trace records.
type EventKind string

const (
	EventCallSubmit    EventKind = "CALL_SUBMIT"
	EventSendReq       EventKind = "SEND_REQ"
	EventDropReq       EventKind = "DROP_REQ"
	EventHoldReq       EventKind = "HOLD_REQ"
	EventDeliverReq    EventKind = "DELIVER_REQ"
	EventRejectInbound EventKind = "REJECT_INBOUND"
	EventHandlerEnter  EventKind = "HANDLER_ENTER"
	EventSendResp      EventKind = "SEND_RESP"
	EventDropResp      EventKind = "DROP_RESP"
	EventHoldResp      EventKind = "HOLD_RESP"
	EventDeliverResp   EventKind = "DELIVER_RESP"
	EventLateDiscard   EventKind = "LATE_DISCARD"
	EventComplete      EventKind = "COMPLETE"
	EventCancelSubmit  EventKind = "CANCEL_SUBMIT"
	EventPartition     EventKind = "PARTITION"
	EventHeal          EventKind = "HEAL"
	EventStop          EventKind = "STOP"
	EventRestart       EventKind = "RESTART"
	EventReleaseHeld   EventKind = "RELEASE_HELD"
	EventRuleAdded     EventKind = "RULE_ADDED"
	EventInjectFrame   EventKind = "INJECT_FRAME"
)

// TraceRecord is one canonical, wall-clock-free deterministic trace entry.
type TraceRecord struct {
	Schema        string    `json:"schema"`
	ScenarioID    string    `json:"scenario_id"`
	Step          uint64    `json:"step"`
	Tick          uint64    `json:"tick"`
	HeapSeq       uint64    `json:"heap_seq"`
	Kind          EventKind `json:"kind"`
	Src           string    `json:"src,omitempty"`
	Dst           string    `json:"dst,omitempty"`
	Method        string    `json:"method,omitempty"`
	TokenDigest   string    `json:"token_digest,omitempty"`
	AttemptSeq    uint64    `json:"attempt_seq,omitempty"`
	DeliveryID    uint64    `json:"delivery_id,omitempty"`
	ParentStep    uint64    `json:"parent_step,omitempty"`
	Status        string    `json:"status,omitempty"`
	Reason        string    `json:"reason,omitempty"`
	PayloadSHA256 string    `json:"payload_sha256,omitempty"`
	FrameBytes    int       `json:"frame_bytes,omitempty"`
}

// TokenDigest returns an 8-byte (16 hex chars) non-secret digest of an instance token.
func TokenDigest(tok [16]byte) string {
	sum := sha256.Sum256(tok[:])
	return hex.EncodeToString(sum[:8])
}

// PayloadDigest returns canonical SHA-256 hex over frame bytes.
func PayloadDigest(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

// EncodeTraceJSONL serializes trace records deterministically as canonical LF JSON Lines.
func EncodeTraceJSONL(records []TraceRecord) []byte {
	var sb strings.Builder
	enc := json.NewEncoder(&sb)
	enc.SetEscapeHTML(false)
	for _, r := range records {
		_ = enc.Encode(r)
	}
	return []byte(sb.String())
}

// TraceSHA256 hashes the canonical JSONL encoding of records for exact replay comparison.
func TraceSHA256(records []TraceRecord) string {
	sum := sha256.Sum256(EncodeTraceJSONL(records))
	return hex.EncodeToString(sum[:])
}
