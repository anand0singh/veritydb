package protocol

import "veritydb/internal/model"

// ClientProtocolVersion1 is the active version-1 client HTTP JSON envelope identifier.
const ClientProtocolVersion1 = 1

// TxnClassification partitions every /v1/transactions response cleanly into exact vs uncertain categories.
type TxnClassification string

const (
	TxnTerminal    TxnClassification = "TERMINAL"
	TxnNotAdmitted TxnClassification = "NOT_ADMITTED"
	TxnUnknown     TxnClassification = "UNKNOWN"
)

// ReadConsistencyMode identifies explicitly supported or refused /v1/read semantics.
type ReadConsistencyMode string

const (
	ReadModeLOCAL        ReadConsistencyMode = "LOCAL"
	ReadModeHISTORICAL   ReadConsistencyMode = "HISTORICAL"
	ReadModeSTRONG       ReadConsistencyMode = "STRONG"
	ReadModeLINEARIZABLE ReadConsistencyMode = "LINEARIZABLE"
)

// StrictTxnAssertionJSON defines the canonical JSON shape of one transaction predicate.
type StrictTxnAssertionJSON struct {
	Kind            *string       `json:"kind,omitempty"`
	Key             *string       `json:"key,omitempty"`
	KeyB64          *string       `json:"key_b64,omitempty"`
	Value           *string       `json:"value,omitempty"`
	ValueB64        *string       `json:"value_b64,omitempty"`
	ExpectedVersion *Uint64String `json:"expected_version,omitempty"`
	IntValue        *Int64String  `json:"int_value,omitempty"`
}

// StrictTxnMutationJSON defines the canonical JSON shape of one transaction mutation.
type StrictTxnMutationJSON struct {
	Kind     *string      `json:"kind,omitempty"`
	Key      *string      `json:"key,omitempty"`
	KeyB64   *string      `json:"key_b64,omitempty"`
	Value    *string      `json:"value,omitempty"`
	ValueB64 *string      `json:"value_b64,omitempty"`
	Delta    *Int64String `json:"delta,omitempty"`
}

// StrictTxnJSON defines the Phase 04 canonical structured command JSON envelope.
type StrictTxnJSON struct {
	ClientID   *string                  `json:"client_id,omitempty"`
	Sequence   *Uint64String            `json:"sequence,omitempty"`
	Assertions []StrictTxnAssertionJSON `json:"assertions,omitempty"`
	Mutations  []StrictTxnMutationJSON  `json:"mutations,omitempty"`
}

// ReplicatedTxnRequest defines the strict version-1 client transaction submission payload
// supporting either canonical VDBC command_b64 or canonical structured fields (never both).
type ReplicatedTxnRequest struct {
	ProtocolVersion *int                     `json:"protocol_version,omitempty"`
	AttemptID       *string                  `json:"attempt_id,omitempty"`
	CommandB64      *string                  `json:"command_b64,omitempty"`
	ClientID        *string                  `json:"client_id,omitempty"`
	Sequence        *Uint64String            `json:"sequence,omitempty"`
	Assertions      []StrictTxnAssertionJSON `json:"assertions,omitempty"`
	Mutations       []StrictTxnMutationJSON  `json:"mutations,omitempty"`
}

// IdentityRefusalDTO describes an ordered, non-accepted deterministic session refusal
// (REQUEST_ID_CONFLICT or SEQUENCE_GAP). It never carries an accepted VDBRES01 result
// or original_version, and never discloses another payload's outcome.
type IdentityRefusalDTO struct {
	Authority          string          `json:"authority"`
	Code               model.ErrorCode `json:"code"`
	CarryingEntryIndex Uint64String    `json:"carrying_entry_index"`
	EntryTerm          Uint64String    `json:"entry_term"`
	ExpectedSequence   *Uint64String   `json:"expected_sequence,omitempty"`
}

// ReplicatedTxnResultDTO exposes deterministic committed+applied business outcomes in Phase 07+.
type ReplicatedTxnResultDTO struct {
	Authority          string                   `json:"authority"`
	Status             string                   `json:"status"` // "ok" or "rejected"
	Code               model.BusinessResultCode `json:"code"`
	OutcomeVersion     Uint64String             `json:"outcome_version"`
	CarryingEntryIndex Uint64String             `json:"carrying_entry_index"`
	EntryTerm          Uint64String             `json:"entry_term"`
	HasFailure         bool                     `json:"has_failure"`
	Failure            *FailureDetailDTO        `json:"failure,omitempty"`
	EffectiveChanges   int                      `json:"effective_changes"`
	NotDeduplicated    bool                     `json:"not_deduplicated"`
	CanonicalResultB64 string                   `json:"canonical_result_b64,omitempty"`
}

// ReplicatedTxnResponse is the structured response returned by POST /v1/transactions.
type ReplicatedTxnResponse struct {
	ProtocolVersion           int                     `json:"protocol_version"`
	SemanticsEpoch            int                     `json:"semantics_epoch,omitempty"`
	Classification            TxnClassification       `json:"classification"`
	Decision                  string                  `json:"decision,omitempty"` // ACCEPTED_NEW | ACCEPTED_REPLAY | IDENTITY_REFUSED
	ClusterID                 string                  `json:"cluster_id"`
	NodeID                    string                  `json:"node_id"`
	Incarnation               Uint64String            `json:"incarnation"`
	AttemptID                 string                  `json:"attempt_id,omitempty"`
	ClientID                  string                  `json:"client_id,omitempty"`
	Sequence                  *Uint64String           `json:"sequence,omitempty"`
	CommandSHA256             string                  `json:"command_sha256,omitempty"`
	LeaderHint                string                  `json:"leader_hint,omitempty"`
	ObservedTerm              *Uint64String           `json:"observed_term,omitempty"`
	AttemptedTerm             *Uint64String           `json:"attempted_term,omitempty"`
	AttemptedIndex            *Uint64String           `json:"attempted_index,omitempty"`
	AttemptedIndexIsNotCommit bool                    `json:"attempted_index_is_not_commit,omitempty"`
	RetryWarning              string                  `json:"retry_warning,omitempty"`
	Result                    *ReplicatedTxnResultDTO `json:"result,omitempty"`
	Refusal                   *IdentityRefusalDTO     `json:"refusal,omitempty"`
	Error                     *ErrorEnvelope          `json:"error,omitempty"`
}

// ReplicatedReadRequest defines the strict version-1 client read subset request (LOCAL | HISTORICAL).
type ReplicatedReadRequest struct {
	ProtocolVersion *int          `json:"protocol_version,omitempty"`
	Mode            *string       `json:"mode,omitempty"`
	Version         *Uint64String `json:"version,omitempty"`
	KeysB64         []string      `json:"keys_b64,omitempty"`
}

// ReplicatedReadItemDTO describes one key within a coherent multi-key snapshot response.
type ReplicatedReadItemDTO struct {
	KeyB64           string       `json:"key_b64"`
	Status           string       `json:"status"`
	Found            bool         `json:"found"`
	ValueB64         *string      `json:"value_b64,omitempty"`
	MutationIndex    Uint64String `json:"mutation_index"`
	Deleted          bool         `json:"deleted"`
	TombstoneVersion Uint64String `json:"tombstone_version"`
}

// ReplicatedReadResponse exposes one exact immutable local/historical snapshot view cleanly.
type ReplicatedReadResponse struct {
	ProtocolVersion        int                     `json:"protocol_version"`
	ClusterID              string                  `json:"cluster_id"`
	NodeID                 string                  `json:"node_id"`
	Incarnation            Uint64String            `json:"incarnation"`
	Mode                   ReadConsistencyMode     `json:"mode"`
	StaleLocalSemantics    bool                    `json:"stale_local_semantics"`
	SnapshotVersion        Uint64String            `json:"snapshot_version"`
	RetentionFloor         Uint64String            `json:"retention_floor"`
	Items                  []ReplicatedReadItemDTO `json:"items,omitempty"`
	DiagnosticLocalApplied *Uint64String           `json:"diagnostic_local_applied,omitempty"`
	Error                  *ErrorEnvelope          `json:"error,omitempty"`
}
