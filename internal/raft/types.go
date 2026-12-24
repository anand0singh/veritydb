// Package raft implements VerityDB's Phase 06 crash-recoverable, three-voter
// Raft consensus engine (Engine state machine, single-owner Node runtime, pure
// quorum/freshness/conflict helpers, and ordered commit-only consumer feed).
package raft

import (
	"bytes"
	"context"
	"io"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raftstore"
	"veritydb/internal/transport"
	"veritydb/internal/transport/wire"
)

// Role identifies the transient protocol role of a Raft node incarnation.
type Role string

const (
	RoleFollower  Role = "FOLLOWER"
	RoleCandidate Role = "CANDIDATE"
	RoleLeader    Role = "LEADER"
)

// ConsensusStore abstracts durable hard state and generation-selected log storage
// implemented by *raftstore.Store (OSFS or ModeledFS).
type ConsensusStore interface {
	HardState() raftstore.HardState
	BasePos() raftstore.LogPos
	LastPos() raftstore.LogPos
	TermAt(index uint64) (uint64, bool)
	FirstIndexOfTerm(term uint64) (uint64, bool)
	LastIndexOfTerm(term uint64) (uint64, bool)
	EntryAt(index uint64) (wire.LogEntry, bool)
	SliceFrom(startIndex uint64, maxCount, maxPayloadBytes int) ([]wire.LogEntry, error)
	PlanAppendReconciliation(commitIndex, leaderTerm, prevIndex, prevTerm uint64, incoming []wire.LogEntry) (raftstore.ReconcilePlan, error)
	UpdateHardState(term uint64, votedFor string) error
	AppendEntries(entries []wire.LogEntry) error
	ReplaceSuffix(conflictIndex uint64, entries []wire.LogEntry) error
	Healthy() error
}

// SnapshotStore is an optional extension implemented by *raftstore.Store for Phase 10
// recovery snapshot selection, reading, and atomic manifest/log pair installation.
type SnapshotStore interface {
	SelectedSnapshot() raftstore.SnapshotMeta
	Dir() string
	OpenSelectedSnapshot() (io.ReadCloser, raftstore.SnapshotMeta, error)
	InstallSnapshotPair(snap raftstore.SnapshotMeta, knownCommit uint64, beforeManifestRename func()) (retainedSuffix int, discardedSuffix int, err error)
}

// SnapshotPinStore is optionally implemented by *raftstore.Store so outbound
// snapshot transfers hold an immutable pin protecting the image from reclamation.
type SnapshotPinStore interface {
	PinSelectedSnapshot() (*raftstore.SnapshotHandle, error)
}

// PreparedSnapshot is an opaque validated snapshot handle produced by SnapshotCoordinator
// and published atomically by the host runtime strictly before ReceiptInstalled.
type PreparedSnapshot interface {
	TotalBytes() uint64
	WireSHA256() [32]byte
	Publish() error
}

// SnapshotCoordinator decouples package raft from MVCC, session, and VDBSNP01 codec packages
// so consensus remains strictly isolated from state-machine internals.
type SnapshotCoordinator interface {
	CaptureCheckpoint(ctx context.Context, boundary, term uint64) (raftstore.SnapshotMeta, error)
	AcceptChunk(clusterID []byte, srcPeer, dstPeer string, incarnation, term uint64, req wire.InstallSnapshotRequest) (nextOffset uint64, complete bool, stagedPath string, rejected bool, err error)
	AbortStagingIfOlderTerm(newTerm uint64)
	AbortAllStaging()
	DecodeAndValidate(stagedPath string, clusterID []byte, voterDigest [32]byte, expectIdx, expectTerm uint64, expectSHA [32]byte) (PreparedSnapshot, error)
	PromoteComplete(transferID [16]byte, finalPath string) error
}

// EngineConfig configures deterministic consensus behavior and resource caps.
type EngineConfig struct {
	Cluster                  config.ClusterConfig
	LocalNodeID              string
	Incarnation              uint64
	RandSeed                 uint64 // Nonzero deterministic/entropy seed isolated to this Engine instance.
	ElectionMinTicks         uint64 // Minimum randomized election timeout in engine clock units.
	ElectionMaxTicks         uint64 // Exclusive maximum election timeout (> ElectionMinTicks).
	HeartbeatTicks           uint64 // Periodic leader heartbeat interval in engine clock units.
	RetryTicks               uint64 // Bounded transport backoff interval before retrying peer RPC.
	MaxEntriesPerBatch       int    // 0 -> cfg.Transport.MaxAppendEntries; 1 permitted for counterexample tests.
	MaxPendingWaiters        int    // Default 128 (or 64 in Phase 07 RSM mode).
	MaxPendingBarriers       int    // Default 64 concurrent strong read barrier waiters.
	ConsumerAttached         bool
	ConsumerMode             string // e.g. "transcript", "ConsensusOnly", or "replicated-rsm"
	AllowNoConsumer          bool   // If true, consensus commits without halting when no consumer is attached.
	ResolveWaitersOnApply    bool   // If true (Phase 07 RSM), resolve waiters in AckCommit after application completes.
	RequireLeaderNoopApplied bool   // If true (Phase 07 RSM), require current-term no-op committed & applied before admitting proposals.
	AutoSnapshotEnabled      bool   // If true (Phase 11), automatically trigger InstallSnapshot when prevIndex < BaseIndex.
}

// AttemptKey uniquely identifies an active outbound peer RPC within one node incarnation.
type AttemptKey struct {
	AttemptID  uint64
	TargetPeer string
	Method     wire.Method
	Generation uint64
}

// OutboundRPC represents an immutable network request emitted cleanly after required persistence.
type OutboundRPC struct {
	AttemptID    uint64
	TargetPeer   string
	Method       wire.Method
	Caller       transport.CallerContext
	Payload      wire.Payload
	Term         uint64
	Generation   uint64
	PrevLogIndex uint64
	EntryCount   int
	CoveredEnd   uint64
}

// TimerSchedule describes a new deadline generation requested by Engine.
type TimerSchedule struct {
	Kind     string // "election" or "heartbeat"
	TimerGen uint64
	Deadline uint64
}

// ProposalToken identifies an admitted log entry by exact incarnation, term, index, and SHA-256 digest.
type ProposalToken struct {
	Incarnation   uint64   `json:"incarnation"`
	Term          uint64   `json:"term"`
	Index         uint64   `json:"index"`
	CommandSHA256 [32]byte `json:"command_sha256"`
}

// ProposalOutcomeKind classifies the resolution of a diagnostic proposal waiter.
type ProposalOutcomeKind string

const (
	ProposalCommitted          ProposalOutcomeKind = "COMMITTED_LOG_ENTRY"
	ProposalApplied            ProposalOutcomeKind = "APPLIED_TRANSACTION"
	ProposalUnknown            ProposalOutcomeKind = "UNKNOWN_OUTCOME"
	ProposalRejected           ProposalOutcomeKind = "REJECTED"
	ProposalPreAdmissionDenied ProposalOutcomeKind = "NOT_ADMITTED"
)

// AppliedFailureDetail records deterministic business rejection coordinates returned to owner waiters.
type AppliedFailureDetail struct {
	Section string
	Index   int
	Reason  string
}

// AppliedTxnOutcome carries deterministic execution metadata from the applied root back to owner waiters.
// Raft treats session decisions and canonical result bytes strictly opaquely without learning user policy.
type AppliedTxnOutcome struct {
	HasResult        bool
	SessionDecision  string // "" (legacy), "ACCEPTED_NEW", "ACCEPTED_REPLAY", or "IDENTITY_REFUSED"
	Code             model.BusinessResultCode
	OutcomeVersion   uint64
	HasFailure       bool
	Failure          *AppliedFailureDetail
	EffectiveChanges int
	CanonicalResult  []byte          // owned copy of canonical accepted outcome bytes (90-byte VDBRES01)
	RefusalCode      model.ErrorCode // ERR_REQUEST_ID_CONFLICT or ERR_SEQUENCE_GAP for IDENTITY_REFUSED
	ExpectedSequence uint64          // populated only for ERR_SEQUENCE_GAP
}

// Clone returns an isolated deep copy of AppliedTxnOutcome.
func (o AppliedTxnOutcome) Clone() AppliedTxnOutcome {
	out := o
	if o.Failure != nil {
		cp := *o.Failure
		out.Failure = &cp
	}
	if o.CanonicalResult != nil {
		out.CanonicalResult = bytes.Clone(o.CanonicalResult)
	}
	return out
}

// CommitAck carries the consumer execution completion envelope verified by the owner before advancing consumedIndex.
type CommitAck struct {
	Incarnation    uint64
	ApplyGen       uint64
	Generation     uint64
	Index          uint64
	Term           uint64
	PayloadSHA256  [32]byte
	AppliedVersion uint64
	Outcome        AppliedTxnOutcome
	Err            error
}

// ProposalResult represents the terminal or non-terminal notification delivered to a proposal waiter.
type ProposalResult struct {
	Token       ProposalToken
	Admitted    bool
	Outcome     ProposalOutcomeKind
	AppliedTerm uint64
	TxnOutcome  AppliedTxnOutcome
	Err         error
}

// WaiterResolution is emitted by Engine when a registered waiter resolves.
type WaiterResolution struct {
	WaiterID uint64
	Result   ProposalResult
}

// ReadBarrierToken uniquely correlates one owner-admitted strong read no-op barrier
// within a single node incarnation and leadership generation.
type ReadBarrierToken struct {
	Incarnation uint64 `json:"incarnation"`
	LeaderGen   uint64 `json:"leader_gen"`
	AttemptID   uint64 `json:"attempt_id"`
	Term        uint64 `json:"term"`
	Index       uint64 `json:"index"`
}

// ReadBarrierResult is the single-assignment terminal outcome for a read barrier waiter.
// Authorized is true strictly when the exact no-op barrier committed and applied under
// the matching incarnation and leadership generation while healthy and still leader.
type ReadBarrierResult struct {
	Token              ReadBarrierToken
	Admitted           bool
	Authorized         bool
	BarrierIndex       uint64
	BarrierTerm        uint64
	ObservedRoleAtAuth Role
	ObservedTermAtAuth uint64
	Err                error
}

// BarrierWaiterResolution is emitted by Engine when a registered read barrier waiter resolves.
type BarrierWaiterResolution struct {
	WaiterID uint64
	Result   ReadBarrierResult
}

// CommitRecord represents one contiguous committed log entry offered to the downstream consumer.
// Payload is an owned deep copy (nil for EntryKindNoop).
type CommitRecord struct {
	Incarnation     uint64
	ApplyGen        uint64
	Index           uint64
	Term            uint64
	Kind            wire.EntryKind
	Payload         []byte
	PayloadSHA256   [32]byte
	CommitWatermark uint64
}

// PeerStatus summarizes read-only per-peer replication cursors owned by Engine.
type PeerStatus struct {
	NodeID          string `json:"node_id"`
	NextIndex       uint64 `json:"next_index"`
	MatchIndex      uint64 `json:"match_index"`
	Inflight        bool   `json:"inflight"`
	ActiveAttemptID uint64 `json:"active_attempt_id,omitempty"`
	RetryDue        uint64 `json:"retry_due,omitempty"`
	Contradicted    bool   `json:"contradicted,omitempty"`
	ConsecutiveErrs uint64 `json:"consecutive_errs,omitempty"`
}

// DiagEventKind names bounded structured consensus trace/log events.
type DiagEventKind string

const (
	DiagProcessStarted        DiagEventKind = "process_started"
	DiagProcessStopped        DiagEventKind = "process_stopped"
	DiagTermPersisted         DiagEventKind = "term_persisted"
	DiagVoteGranted           DiagEventKind = "vote_granted"
	DiagElectionStarted       DiagEventKind = "election_started"
	DiagLeaderElected         DiagEventKind = "leader_elected"
	DiagEntrySynced           DiagEventKind = "entry_synced"
	DiagSuffixSelected        DiagEventKind = "suffix_selected"
	DiagAppendVerified        DiagEventKind = "append_verified"
	DiagMatchAdvanced         DiagEventKind = "match_advanced"
	DiagCommitAdvanced        DiagEventKind = "commit_advanced"
	DiagConsumerCompleted     DiagEventKind = "consumer_completed"
	DiagStepDown              DiagEventKind = "step_down"
	DiagStorageUnhealthy      DiagEventKind = "storage_unhealthy"
	DiagProposalAdmitted      DiagEventKind = "proposal_admitted"
	DiagApplyAuthorized       DiagEventKind = "apply_authorized"
	DiagWaiterTerminal        DiagEventKind = "waiter_terminal_selected"
	DiagWaiterUnknown         DiagEventKind = "waiter_unknown_selected"
	DiagReadBarrierAdmitted   DiagEventKind = "read_barrier_admitted"
	DiagReadBarrierAuthorized DiagEventKind = "read_barrier_authorized"
	DiagReadBarrierCanceled   DiagEventKind = "read_barrier_canceled"
	DiagSnapshotCaptured      DiagEventKind = "snapshot_captured"
	DiagSnapshotInstalled     DiagEventKind = "snapshot_installed"
	DiagSnapshotRejected      DiagEventKind = "snapshot_rejected"
	DiagCompacted             DiagEventKind = "log_compacted"
	DiagAutoSnapshotTriggered DiagEventKind = "auto_snapshot_triggered"
)

// DiagEvent captures bounded structural metadata (never raw command secrets or balances).
type DiagEvent struct {
	Seq         uint64        `json:"seq"`
	Time        uint64        `json:"time"`
	NodeID      string        `json:"node_id"`
	Incarnation uint64        `json:"incarnation"`
	Kind        DiagEventKind `json:"kind"`
	Term        uint64        `json:"term,omitempty"`
	Index       uint64        `json:"index,omitempty"`
	Peer        string        `json:"peer,omitempty"`
	DigestHex   string        `json:"digest_hex,omitempty"`
	Detail      string        `json:"detail,omitempty"`
}

// OutboundSnapshotTrigger requests the Node runtime to launch an async snapshot catch-up transfer.
type OutboundSnapshotTrigger struct {
	AttemptID  uint64
	TargetPeer string
	LeaderGen  uint64
	Term       uint64
}

// Effects holds all side effects produced by a single Engine transition after persistence succeeds.
type Effects struct {
	SendRPCs         []OutboundRPC
	SendSnapshots    []OutboundSnapshotTrigger
	CancelElection   []AttemptKey
	CancelLeader     bool
	NewElectionTimer *TimerSchedule
	NewHeartbeatDue  *uint64
	ResolvedWaiters  []WaiterResolution
	ResolvedBarriers []BarrierWaiterResolution
	WakeConsumer     bool
	Events           []DiagEvent
}

// EngineStatus is an immutable owner-synchronized snapshot of consensus runtime state.
type EngineStatus struct {
	ClusterID                 string       `json:"cluster_id"`
	NodeID                    string       `json:"node_id"`
	Incarnation               uint64       `json:"incarnation"`
	Healthy                   bool         `json:"healthy"`
	UnhealthyReason           string       `json:"unhealthy_reason,omitempty"`
	Role                      Role         `json:"role"`
	CurrentTerm               uint64       `json:"current_term"`
	VotedFor                  string       `json:"voted_for,omitempty"`
	LeaderHint                string       `json:"leader_hint,omitempty"`
	LeaderHintTerm            uint64       `json:"leader_hint_term,omitempty"`
	BaseIndex                 uint64       `json:"base_index"`
	BaseTerm                  uint64       `json:"base_term"`
	LastLogIndex              uint64       `json:"last_log_index"`
	LastLogTerm               uint64       `json:"last_log_term"`
	CommitIndex               uint64       `json:"commit_index"`
	ConsumedIndex             uint64       `json:"consumed_index"`
	CurrentTermEntryCommitted bool         `json:"current_term_entry_committed"`
	CurrentTermNoopIndex      uint64       `json:"current_term_noop_index,omitempty"`
	RecoveryTargetIndex       uint64       `json:"recovery_target_index,omitempty"`
	LocalReadReady            bool         `json:"local_read_ready"`
	LeaderAdmissionReady      bool         `json:"leader_admission_ready"`
	TimerGen                  uint64       `json:"timer_gen"`
	ElectionGen               uint64       `json:"election_gen"`
	LeaderGen                 uint64       `json:"leader_gen"`
	VotesGranted              []string     `json:"votes_granted,omitempty"`
	Peers                     []PeerStatus `json:"peers"`
	PendingWaiters            int          `json:"pending_waiters"`
	PendingBarriers           int          `json:"pending_barriers"`
	ConsumerAttached          bool         `json:"consumer_attached"`
	ConsumerMode              string       `json:"consumer_mode"`
	ConsumerFailed            bool         `json:"consumer_failed,omitempty"`
	EventSeq                  uint64       `json:"event_seq"`
	ObservedAt                uint64       `json:"observed_at"`
	ApplyGen                  uint64       `json:"apply_gen,omitempty"`
	SnapshotGeneration        uint64       `json:"snapshot_generation,omitempty"`
	SnapshotIndex             uint64       `json:"snapshot_index,omitempty"`
	SnapshotTerm              uint64       `json:"snapshot_term,omitempty"`
}
