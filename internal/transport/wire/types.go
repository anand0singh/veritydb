// Package wire implements the normative VerityDB VDBRPC01 v1 binary framing
// protocol, method schemas, size/overflow arithmetic, and copy-on-decode byte ownership.
package wire

import (
	"bytes"
	"fmt"
	"strings"

	"veritydb/internal/model"
)

const (
	// Magic identifies VerityDB peer binary RPC frames.
	Magic = "VDBRPC01"

	// Version is the only wire framing version supported in Phase 05.
	Version uint16 = 1

	// HeaderSize is the fixed big-endian prefix byte length before variable identities.
	HeaderSize = 52

	// MaxIdentityBytes is the wire-level cap per identity slot (cluster, source, destination).
	MaxIdentityBytes = 128

	// MaxEnvelopeOverhead is 52 + 3*128 = 436 bytes.
	MaxEnvelopeOverhead = HeaderSize + 3*MaxIdentityBytes

	DefaultMaxOrdinaryFrameBytes = 2 * 1024 * 1024
	DefaultMaxAppendEntries      = 64
	MaxProbeDataBytes            = 256
	DefaultMaxSnapshotChunkBytes = 4 * 1024 * 1024
	DefaultMaxSnapshotFrameBytes = 4*1024*1024 + 4096
	DefaultMaxDeclaredImageBytes = uint64(16) << 30 // 16 GiB reference ceiling

	AppendEntriesHeaderSize   = 36
	AppendEntriesEntryHdrSize = 24
	InstallSnapshotHeaderSize = 128

	RoutePeerRPC       = "/peer/v1/rpc"
	RouteSnapshotChunk = "/peer/v1/snapshot-chunk"
	MediaTypePeerV1    = "application/vnd.veritydb.peer.v1+binary"
)

// Direction identifies request vs response frames on the wire.
type Direction uint8

const (
	DirectionRequest  Direction = 1
	DirectionResponse Direction = 2
)

func (d Direction) String() string {
	switch d {
	case DirectionRequest:
		return "request"
	case DirectionResponse:
		return "response"
	default:
		return fmt.Sprintf("unknown_direction(%d)", d)
	}
}

// Method identifies registered peer RPC operations.
type Method uint8

const (
	MethodProbe           Method = 1
	MethodRequestVote     Method = 2
	MethodAppendEntries   Method = 3
	MethodInstallSnapshot Method = 4
)

func (m Method) String() string {
	switch m {
	case MethodProbe:
		return "Probe"
	case MethodRequestVote:
		return "RequestVote"
	case MethodAppendEntries:
		return "AppendEntries"
	case MethodInstallSnapshot:
		return "InstallSnapshot"
	default:
		return fmt.Sprintf("unknown_method(%d)", m)
	}
}

// MethodSpec defines registered fixed-route and capability metadata per method.
type MethodSpec struct {
	Method          Method
	Name            string
	Route           string
	SupportsNormal  bool
	IsSmallControl  bool
	SnapshotChannel bool
}

var methodRegistry = map[Method]MethodSpec{
	MethodProbe: {
		Method:         MethodProbe,
		Name:           "Probe",
		Route:          RoutePeerRPC,
		SupportsNormal: true,
		IsSmallControl: true,
	},
	MethodRequestVote: {
		Method:         MethodRequestVote,
		Name:           "RequestVote",
		Route:          RoutePeerRPC,
		SupportsNormal: false,
		IsSmallControl: true,
	},
	MethodAppendEntries: {
		Method:         MethodAppendEntries,
		Name:           "AppendEntries",
		Route:          RoutePeerRPC,
		SupportsNormal: false,
		IsSmallControl: false, // Heartbeats qualify specifically via len(Entries)==0.
	},
	MethodInstallSnapshot: {
		Method:          MethodInstallSnapshot,
		Name:            "InstallSnapshot",
		Route:           RouteSnapshotChunk,
		SupportsNormal:  false,
		SnapshotChannel: true,
	},
}

// LookupMethod returns the canonical spec for method tag m.
func LookupMethod(m Method) (MethodSpec, bool) {
	spec, ok := methodRegistry[m]
	return spec, ok
}

// RegisteredMethods returns a stable copy of all registered methods in numeric order.
func RegisteredMethods() []MethodSpec {
	return []MethodSpec{
		methodRegistry[MethodProbe],
		methodRegistry[MethodRequestVote],
		methodRegistry[MethodAppendEntries],
		methodRegistry[MethodInstallSnapshot],
	}
}

// StatusCode defines registered VDBRPC01 response status codes.
type StatusCode uint16

const (
	StatusOK                    StatusCode = 0
	StatusUnsupportedCapability StatusCode = 1
	StatusOverloaded            StatusCode = 2
	StatusReceiverDeadline      StatusCode = 3
	StatusInternalFailure       StatusCode = 4
	StatusShuttingDown          StatusCode = 5
)

func (s StatusCode) Valid() bool {
	return s <= StatusShuttingDown
}

func (s StatusCode) String() string {
	switch s {
	case StatusOK:
		return "OK"
	case StatusUnsupportedCapability:
		return "UNSUPPORTED_CAPABILITY"
	case StatusOverloaded:
		return "OVERLOADED"
	case StatusReceiverDeadline:
		return "RECEIVER_DEADLINE"
	case StatusInternalFailure:
		return "INTERNAL_FAILURE"
	case StatusShuttingDown:
		return "SHUTTING_DOWN"
	default:
		return fmt.Sprintf("UNKNOWN_STATUS(%d)", s)
	}
}

// DeliveryUncertain returns true if receiving this status leaves remote action uncertain.
func (s StatusCode) DeliveryUncertain() bool {
	switch s {
	case StatusOK, StatusUnsupportedCapability, StatusOverloaded:
		return false
	default:
		return true
	}
}

// EntryKind distinguishes replicated internal no-ops from canonical user transactions.
// EntryKindNoop (1) maps semantically to model.CommandKindSystemNoop (0x02) with zero wire payload.
// EntryKindUserTxn (2) maps to canonical VDBC UserTxn payload (model.CommandKindUserTxn 0x01).
type EntryKind uint8

const (
	EntryKindNoop    EntryKind = 1
	EntryKindUserTxn EntryKind = 2
)

func (k EntryKind) String() string {
	switch k {
	case EntryKindNoop:
		return "noop"
	case EntryKindUserTxn:
		return "user_txn"
	default:
		return fmt.Sprintf("unknown_entry_kind(%d)", k)
	}
}

// ConflictKind defines structured AppendEntries rejection hints.
type ConflictKind uint8

const (
	ConflictNone              ConflictKind = 0
	ConflictMissingSuffix     ConflictKind = 1
	ConflictConflictingTerm   ConflictKind = 2
	ConflictCompactedBoundary ConflictKind = 3
)

func (c ConflictKind) Valid() bool {
	return c <= ConflictCompactedBoundary
}

func (c ConflictKind) String() string {
	switch c {
	case ConflictNone:
		return "none"
	case ConflictMissingSuffix:
		return "missing_suffix"
	case ConflictConflictingTerm:
		return "conflicting_term"
	case ConflictCompactedBoundary:
		return "compacted_boundary"
	default:
		return fmt.Sprintf("unknown_conflict(%d)", c)
	}
}

// SnapshotReceiptKind defines InstallSnapshot chunk response classifications.
type SnapshotReceiptKind uint8

const (
	ReceiptRejected  SnapshotReceiptKind = 0
	ReceiptStaged    SnapshotReceiptKind = 1
	ReceiptInstalled SnapshotReceiptKind = 2
)

func (r SnapshotReceiptKind) Valid() bool {
	return r <= ReceiptInstalled
}

func (r SnapshotReceiptKind) String() string {
	switch r {
	case ReceiptRejected:
		return "rejected"
	case ReceiptStaged:
		return "staged"
	case ReceiptInstalled:
		return "installed"
	default:
		return fmt.Sprintf("unknown_receipt(%d)", r)
	}
}

// DecodeBounds constrains maximum sizes accepted during framing/method decoding.
type DecodeBounds struct {
	MaxIdentityBytes         int
	MaxFrameBytes            int
	MaxAppendEntries         int
	CommandLimits            model.Limits
	MaxSnapshotChunkBytes    int
	MaxDeclaredImageBytes    uint64
	AllowedRoute             string // Optional: RoutePeerRPC, RouteSnapshotChunk, or empty for route-agnostic decode.
	RejectNonMonotoneEntries bool
}

// DefaultOrdinaryBounds returns reference limits for ordinary /peer/v1/rpc frames.
func DefaultOrdinaryBounds() DecodeBounds {
	return DecodeBounds{
		MaxIdentityBytes:         MaxIdentityBytes,
		MaxFrameBytes:            DefaultMaxOrdinaryFrameBytes,
		MaxAppendEntries:         DefaultMaxAppendEntries,
		CommandLimits:            model.DefaultLimits(),
		MaxSnapshotChunkBytes:    DefaultMaxSnapshotChunkBytes,
		MaxDeclaredImageBytes:    DefaultMaxDeclaredImageBytes,
		AllowedRoute:             RoutePeerRPC,
		RejectNonMonotoneEntries: true,
	}
}

// DefaultSnapshotBounds returns reference limits for /peer/v1/snapshot-chunk frames.
func DefaultSnapshotBounds() DecodeBounds {
	return DecodeBounds{
		MaxIdentityBytes:         MaxIdentityBytes,
		MaxFrameBytes:            DefaultMaxSnapshotFrameBytes,
		MaxAppendEntries:         DefaultMaxAppendEntries,
		CommandLimits:            model.DefaultLimits(),
		MaxSnapshotChunkBytes:    DefaultMaxSnapshotChunkBytes,
		MaxDeclaredImageBytes:    DefaultMaxDeclaredImageBytes,
		AllowedRoute:             RouteSnapshotChunk,
		RejectNonMonotoneEntries: true,
	}
}

// DefaultGenericBounds permits any registered method up to MaxSnapshotFrameBytes when route filtering is off.
func DefaultGenericBounds() DecodeBounds {
	b := DefaultOrdinaryBounds()
	b.AllowedRoute = ""
	b.MaxFrameBytes = DefaultMaxSnapshotFrameBytes
	return b
}

// EnvelopeHeader represents the validated 52-byte prefix + variable identity slices.
type EnvelopeHeader struct {
	Version       uint16
	Direction     Direction
	Method        Method
	Status        StatusCode
	InstanceToken [16]byte
	AttemptSeq    uint64
	Cluster       []byte
	Source        []byte
	Destination   []byte
	PayloadLen    uint32
}

// Clone returns an independent deep copy of the header.
func (h EnvelopeHeader) Clone() EnvelopeHeader {
	out := h
	out.Cluster = bytes.Clone(h.Cluster)
	out.Source = bytes.Clone(h.Source)
	out.Destination = bytes.Clone(h.Destination)
	return out
}

// Frame pairs a validated header with a strongly typed method payload (or empty operational status body).
type Frame struct {
	Header  EnvelopeHeader
	Payload Payload
}

// Clone returns an independent deep copy of Frame.
func (f Frame) Clone() Frame {
	return Frame{
		Header:  f.Header.Clone(),
		Payload: f.Payload.Clone(),
	}
}

// Payload holds the active typed method request or response struct.
// Inactive pointers MUST remain nil; encoders/validators reject non-nil inactive fields.
type Payload struct {
	ProbeReq     *ProbeRequest
	ProbeResp    *ProbeResponse
	VoteReq      *RequestVoteRequest
	VoteResp     *RequestVoteResponse
	AppendReq    *AppendEntriesRequest
	AppendResp   *AppendEntriesResponse
	SnapshotReq  *InstallSnapshotRequest
	SnapshotResp *InstallSnapshotResponse
}

func (p Payload) Clone() Payload {
	var out Payload
	if p.ProbeReq != nil {
		cp := *p.ProbeReq
		cp.Challenge = bytes.Clone(p.ProbeReq.Challenge)
		out.ProbeReq = &cp
	}
	if p.ProbeResp != nil {
		cp := *p.ProbeResp
		cp.Challenge = bytes.Clone(p.ProbeResp.Challenge)
		out.ProbeResp = &cp
	}
	if p.VoteReq != nil {
		cp := *p.VoteReq
		out.VoteReq = &cp
	}
	if p.VoteResp != nil {
		cp := *p.VoteResp
		out.VoteResp = &cp
	}
	if p.AppendReq != nil {
		cp := *p.AppendReq
		if p.AppendReq.Entries != nil {
			cp.Entries = make([]LogEntry, len(p.AppendReq.Entries))
			for i, e := range p.AppendReq.Entries {
				e.Payload = bytes.Clone(e.Payload)
				cp.Entries[i] = e
			}
		}
		out.AppendReq = &cp
	}
	if p.AppendResp != nil {
		cp := *p.AppendResp
		out.AppendResp = &cp
	}
	if p.SnapshotReq != nil {
		cp := *p.SnapshotReq
		cp.ChunkData = bytes.Clone(p.SnapshotReq.ChunkData)
		out.SnapshotReq = &cp
	}
	if p.SnapshotResp != nil {
		cp := *p.SnapshotResp
		out.SnapshotResp = &cp
	}
	return out
}

func (p Payload) activeFields() []string {
	var active []string
	if p.ProbeReq != nil {
		active = append(active, "ProbeReq")
	}
	if p.ProbeResp != nil {
		active = append(active, "ProbeResp")
	}
	if p.VoteReq != nil {
		active = append(active, "VoteReq")
	}
	if p.VoteResp != nil {
		active = append(active, "VoteResp")
	}
	if p.AppendReq != nil {
		active = append(active, "AppendReq")
	}
	if p.AppendResp != nil {
		active = append(active, "AppendResp")
	}
	if p.SnapshotReq != nil {
		active = append(active, "SnapshotReq")
	}
	if p.SnapshotResp != nil {
		active = append(active, "SnapshotResp")
	}
	return active
}

func (p Payload) expectedFieldFor(dir Direction, method Method) string {
	switch {
	case dir == DirectionRequest && method == MethodProbe:
		return "ProbeReq"
	case dir == DirectionResponse && method == MethodProbe:
		return "ProbeResp"
	case dir == DirectionRequest && method == MethodRequestVote:
		return "VoteReq"
	case dir == DirectionResponse && method == MethodRequestVote:
		return "VoteResp"
	case dir == DirectionRequest && method == MethodAppendEntries:
		return "AppendReq"
	case dir == DirectionResponse && method == MethodAppendEntries:
		return "AppendResp"
	case dir == DirectionRequest && method == MethodInstallSnapshot:
		return "SnapshotReq"
	case dir == DirectionResponse && method == MethodInstallSnapshot:
		return "SnapshotResp"
	default:
		return ""
	}
}

func (p Payload) validateVariant(dir Direction, method Method, status StatusCode) error {
	active := p.activeFields()
	if status != StatusOK {
		if len(active) != 0 {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "payload",
				"nonzero status %s must not carry payload fields (%s)", status, strings.Join(active, ","))
		}
		return nil
	}
	want := p.expectedFieldFor(dir, method)
	if want == "" {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "method", "invalid direction/method combination")
	}
	if len(active) != 1 || active[0] != want {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "payload",
			"expected active payload field %q for %s/%s, got [%s]", want, dir, method, strings.Join(active, ","))
	}
	return nil
}

// ProbeRequest encodes a bounded diagnostic challenge.
type ProbeRequest struct {
	Challenge []byte
}

// ProbeResponse echoes the bounded challenge unchanged.
type ProbeResponse struct {
	Challenge []byte
}

// RequestVoteRequest encodes a Raft RequestVote payload (24 bytes).
type RequestVoteRequest struct {
	CandidateTerm uint64
	LastLogIndex  uint64
	LastLogTerm   uint64
}

// RequestVoteResponse encodes a Raft RequestVote reply (16 bytes).
type RequestVoteResponse struct {
	Term        uint64
	VoteGranted bool
}

// LogEntry represents one consensus log entry on the wire.
type LogEntry struct {
	Index   uint64
	Term    uint64
	Kind    EntryKind
	Payload []byte
}

// AppendEntriesRequest encodes heartbeats (Entries len 0) and log entry batches.
type AppendEntriesRequest struct {
	LeaderTerm   uint64
	PrevLogIndex uint64
	PrevLogTerm  uint64
	LeaderCommit uint64
	Entries      []LogEntry
}

// AppendEntriesResponse encodes a Raft AppendEntries reply (40 bytes).
type AppendEntriesResponse struct {
	Term          uint64
	Success       bool
	ConflictKind  ConflictKind
	MatchIndex    uint64
	ConflictIndex uint64
	ConflictTerm  uint64
}

// InstallSnapshotRequest encodes a bounded recovery snapshot chunk (128-byte fixed header + ChunkData).
type InstallSnapshotRequest struct {
	LeaderTerm        uint64
	LastIncludedIndex uint64
	LastIncludedTerm  uint64
	TransferID        [16]byte
	TotalBytes        uint64
	ChunkOffset       uint64
	ImageSHA256       [32]byte
	ChunkSHA256       [32]byte
	Final             bool
	ChunkData         []byte
}

// InstallSnapshotResponse encodes a snapshot chunk receipt (40 bytes).
type InstallSnapshotResponse struct {
	Term               uint64
	TransferID         [16]byte
	NextExpectedOffset uint64
	Receipt            SnapshotReceiptKind
}
