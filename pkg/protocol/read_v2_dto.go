package protocol

// ReadModeATVersion is the canonical Phase 09 exact historical read mode name.
const ReadModeATVersion ReadConsistencyMode = "AT_VERSION"

// Default / hard-limit constants for POST /v2/read.
const (
	MaxReadV2RequestBodyBytes = 512 << 10 // 512 KiB
	MaxReadV2ResponseBytes    = 24 << 20  // 24 MiB (25,165,824 bytes)
	DefaultReadV2TimeoutMS    = 5000      // 5s
	MaxReadV2TimeoutMS        = 30000     // 30s
)

// ReadV2Request defines the strict version-2 client read payload for POST /v2/read.
// Omitted Mode defaults to LINEARIZABLE. Empty string, null, and unknown modes are rejected.
// AT_VERSION requires AtVersion and forbids MinVersion.
// LOCAL and LINEARIZABLE forbid AtVersion and allow MinVersion.
// Wait requires AtVersion or MinVersion.
type ReadV2Request struct {
	ProtocolVersion *int          `json:"protocol_version,omitempty"`
	Mode            *string       `json:"mode,omitempty"`
	Keys            []string      `json:"keys,omitempty"`
	AtVersion       *Uint64String `json:"at_version,omitempty"`
	MinVersion      *Uint64String `json:"min_version,omitempty"`
	Wait            *bool         `json:"wait,omitempty"`
	TimeoutMS       *Uint64String `json:"timeout_ms,omitempty"`
}

// BarrierAuthDTO carries the owner-verified read barrier proof metadata returned ONLY on
// successful LINEARIZABLE responses. BarrierIndex always equals SnapshotVersion.
type BarrierAuthDTO struct {
	BarrierIndex       Uint64String `json:"barrier_index"`
	BarrierTerm        Uint64String `json:"barrier_term"`
	ObservedRoleAtAuth string       `json:"observed_role_at_auth"`
	ObservedTermAtAuth Uint64String `json:"observed_term_at_auth"`
	AttemptID          string       `json:"attempt_id"`
}

// ReadV2ItemDTO describes one key position within a coherent multi-key /v2/read response.
type ReadV2ItemDTO struct {
	Key              string       `json:"key"`
	Status           string       `json:"status"`
	Found            bool         `json:"found"`
	Value            *string      `json:"value,omitempty"`
	MutationVersion  Uint64String `json:"mutation_version"`
	Deleted          bool         `json:"deleted"`
	TombstoneVersion Uint64String `json:"tombstone_version"`
}

// ReadV2Response is the structured response returned by POST /v2/read.
// Weak responses (LOCAL, AT_VERSION) omit Barrier and set StaleAllowed=true.
// Strong responses (LINEARIZABLE) include Barrier with BarrierIndex == SnapshotVersion and StaleAllowed=false.
// Error responses omit Items and Barrier.
type ReadV2Response struct {
	ProtocolVersion        int             `json:"protocol_version"`
	SemanticsEpoch         int             `json:"semantics_epoch"`
	ClusterID              string          `json:"cluster_id"`
	NodeID                 string          `json:"node_id"`
	Incarnation            Uint64String    `json:"incarnation"`
	Mode                   string          `json:"mode"`
	StaleAllowed           bool            `json:"stale_allowed"`
	ConsistencyLabel       string          `json:"consistency_label"`
	SnapshotVersion        Uint64String    `json:"snapshot_version"`
	RetentionFloor         Uint64String    `json:"retention_floor"`
	Barrier                *BarrierAuthDTO `json:"barrier,omitempty"`
	Items                  []ReadV2ItemDTO `json:"items,omitempty"`
	DiagnosticLocalApplied *Uint64String   `json:"diagnostic_local_applied,omitempty"`
	LeaderHint             string          `json:"leader_hint,omitempty"`
	Error                  *ErrorEnvelope  `json:"error,omitempty"`
}
