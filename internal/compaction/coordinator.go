// Package compaction implements VerityDB's Phase 11 single-flight log compaction
// coordinator, conservative automatic scheduling policy, backoff, and reclamation orchestration.
package compaction

import (
	"context"
	"errors"
	"sync"
	"time"

	"veritydb/internal/raftstore"
)

const (
	// Reference Phase 11 policy defaults (FTTDB-P11-01 §7.1–7.2).
	DefaultLogEntryThreshold  uint64 = 10_000
	DefaultLogByteThreshold   int64  = 64 << 20 // 64 MiB
	DefaultMinProgressEntries uint64 = 1_000
	DefaultMinProgressBytes   int64  = 8 << 20 // 8 MiB
	DefaultMinInterval               = 30 * time.Second
	DefaultMaxBackoff                = 5 * time.Minute
	DefaultMaxPrepBytes       int64  = 256 << 20 // 256 MiB
)

// Policy configures conservative automatic compaction and reclamation thresholds.
type Policy struct {
	Enabled            bool
	AutoReclaim        bool
	LogEntryThreshold  uint64
	LogByteThreshold   int64
	MinProgressEntries uint64
	MinProgressBytes   int64
	MinInterval        time.Duration
	MaxBackoff         time.Duration
	MaxPrepBytes       int64
}

// DefaultPolicy returns the reference Phase 11 policy with automatic compaction opt-in enabled.
func DefaultPolicy() Policy {
	return Policy{
		Enabled:            true,
		AutoReclaim:        true,
		LogEntryThreshold:  DefaultLogEntryThreshold,
		LogByteThreshold:   DefaultLogByteThreshold,
		MinProgressEntries: DefaultMinProgressEntries,
		MinProgressBytes:   DefaultMinProgressBytes,
		MinInterval:        DefaultMinInterval,
		MaxBackoff:         DefaultMaxBackoff,
		MaxPrepBytes:       DefaultMaxPrepBytes,
	}
}

func (p Policy) normalized() Policy {
	if p.LogEntryThreshold == 0 {
		p.LogEntryThreshold = DefaultLogEntryThreshold
	}
	if p.LogByteThreshold <= 0 {
		p.LogByteThreshold = DefaultLogByteThreshold
	}
	if p.MinProgressEntries == 0 {
		p.MinProgressEntries = DefaultMinProgressEntries
	}
	if p.MinProgressBytes <= 0 {
		p.MinProgressBytes = DefaultMinProgressBytes
	}
	if p.MinInterval <= 0 {
		p.MinInterval = DefaultMinInterval
	}
	if p.MaxBackoff <= 0 {
		p.MaxBackoff = DefaultMaxBackoff
	}
	if p.MaxPrepBytes <= 0 {
		p.MaxPrepBytes = DefaultMaxPrepBytes
	}
	return p
}

// StatusCode identifies the honest outcome of a compaction maintenance cycle.
type StatusCode string

const (
	StatusConsidered         StatusCode = "CONSIDERED"
	StatusDeferred           StatusCode = "DEFERRED"
	StatusNothingEligible    StatusCode = "NOTHING_ELIGIBLE"
	StatusPrepared           StatusCode = "PREPARED"
	StatusSelected           StatusCode = "SELECTED"
	StatusReclamationPending StatusCode = "RECLAMATION_PENDING"
	StatusReclaimed          StatusCode = "RECLAIMED"
	StatusFailed             StatusCode = "FAILED"
	StatusAmbiguous          StatusCode = "AMBIGUOUS"
)

// Result reports exact outcome, base move, reclamation, and timing for one maintenance cycle.
type Result struct {
	Status             StatusCode `json:"status"`
	OldBase            uint64     `json:"old_base"`
	NewBase            uint64     `json:"new_base"`
	OldGen             uint64     `json:"old_gen"`
	NewGen             uint64     `json:"new_gen"`
	RetainedEntries    int        `json:"retained_entries"`
	ActiveLogBytes     int64      `json:"active_log_bytes"`
	ReclaimedBytes     uint64     `json:"reclaimed_bytes"`
	ReclaimedFiles     int        `json:"reclaimed_files"`
	ReclamationPending bool       `json:"reclamation_pending"`
	DurationMS         int64      `json:"duration_ms"`
	Reason             string     `json:"reason,omitempty"`
	Error              string     `json:"error,omitempty"`
}

// Counters exposes bounded aggregate maintenance counters (no high-cardinality labels).
type Counters struct {
	AttemptsTotal       uint64 `json:"attempts_total"`
	SelectionsTotal     uint64 `json:"selections_total"`
	DeferredTotal       uint64 `json:"deferred_total"`
	FailedTotal         uint64 `json:"failed_total"`
	ReclaimedBytesTotal uint64 `json:"reclaimed_bytes_total"`
	ConsecutiveFailures int    `json:"consecutive_failures"`
	PendingCoalesced    bool   `json:"pending_coalesced"`
	LastAttemptAt       time.Time
	LastSelectionAt     time.Time
	NextEligibleAt      time.Time
}

// Dependencies connects Coordinator cleanly to store, applied boundary, checkpoint capture, and base notify.
type Dependencies struct {
	Store            *raftstore.Store
	ConfirmedApplied func() uint64
	CaptureIfNeeded  func(ctx context.Context) error
	OnBaseAdvanced   func(ctx context.Context, newBase, newLast raftstore.LogPos, oldGen, newGen uint64) error
	Clock            func() time.Time
	Hook             func(stage string)
}

// Coordinator manages single-flight compaction eligibility, backoff, selection, and optional reclamation.
type Coordinator struct {
	mu       sync.Mutex
	policy   Policy
	deps     Dependencies
	running  bool
	pending  bool
	counters Counters
}

// NewCoordinator constructs a Coordinator with an explicit policy and injected clock/dependencies.
func NewCoordinator(policy Policy, deps Dependencies) *Coordinator {
	if deps.Clock == nil {
		deps.Clock = time.Now
	}
	return &Coordinator{
		policy: policy.normalized(),
		deps:   deps,
	}
}

// SetEnabled enables or disables automatic maintenance without rolling back any durable selection.
func (c *Coordinator) SetEnabled(enabled bool) {
	c.mu.Lock()
	c.policy.Enabled = enabled
	c.mu.Unlock()
}

// Counters returns a snapshot of maintenance counters.
func (c *Coordinator) Counters() Counters {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counters
}

// EvaluateAuto checks policy thresholds, cadence, and backoff before running a single eligible maintenance cycle.
func (c *Coordinator) EvaluateAuto(ctx context.Context) Result {
	now := c.deps.Clock()
	c.mu.Lock()
	if !c.policy.Enabled {
		c.mu.Unlock()
		return Result{Status: StatusDeferred, Reason: "automatic compaction disabled"}
	}
	if !c.counters.NextEligibleAt.IsZero() && now.Before(c.counters.NextEligibleAt) {
		c.counters.DeferredTotal++
		c.mu.Unlock()
		return Result{Status: StatusDeferred, Reason: "min interval or backoff active"}
	}
	if c.running {
		c.pending = true
		c.counters.PendingCoalesced = true
		c.mu.Unlock()
		return Result{Status: StatusDeferred, Reason: "maintenance already active (coalesced)"}
	}
	pol := c.policy
	c.running = true
	c.pending = false
	c.counters.PendingCoalesced = false
	c.counters.AttemptsTotal++
	c.counters.LastAttemptAt = now
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		c.running = false
		c.mu.Unlock()
	}()

	sm := c.deps.Store.GetStorageMetrics()
	hitThreshold := sm.RetainedEntries >= pol.LogEntryThreshold || sm.RetainedRecordBytes >= pol.LogByteThreshold
	if !hitThreshold {
		c.scheduleNext(now, false)
		return Result{
			Status:         StatusNothingEligible,
			OldBase:        sm.BaseIndex,
			NewBase:        sm.BaseIndex,
			ActiveLogBytes: sm.ActiveLogBytes,
			Reason:         "below entry and byte thresholds",
		}
	}

	applied := uint64(0)
	if c.deps.ConfirmedApplied != nil {
		applied = c.deps.ConfirmedApplied()
	}
	if applied <= sm.BaseIndex {
		c.scheduleNext(now, false)
		return Result{
			Status:         StatusNothingEligible,
			OldBase:        sm.BaseIndex,
			NewBase:        sm.BaseIndex,
			ActiveLogBytes: sm.ActiveLogBytes,
			Reason:         "no committed/applied progress beyond base",
		}
	}

	// Capture a new checkpoint if selected S == B or insufficient progress beyond B.
	needCapture := sm.SnapshotIndex <= sm.BaseIndex
	if !needCapture && sm.SnapshotIndex-sm.BaseIndex < pol.MinProgressEntries && sm.RetainedRecordBytes < pol.MinProgressBytes {
		if applied > sm.SnapshotIndex && applied-sm.BaseIndex >= pol.MinProgressEntries {
			needCapture = true
		} else {
			c.scheduleNext(now, false)
			return Result{
				Status:         StatusNothingEligible,
				OldBase:        sm.BaseIndex,
				NewBase:        sm.BaseIndex,
				ActiveLogBytes: sm.ActiveLogBytes,
				Reason:         "eligible prefix below min progress threshold",
			}
		}
	}
	if needCapture && c.deps.CaptureIfNeeded != nil {
		if err := c.deps.CaptureIfNeeded(ctx); err != nil {
			c.scheduleNext(now, true)
			return Result{Status: StatusFailed, Error: err.Error(), Reason: "checkpoint capture failed"}
		}
	}

	res := c.runCompactionLockedOut(ctx, pol, now, true)
	return res
}

// CompactNow executes an explicit manual/test compaction to the currently selected snapshot S
// (optionally reclaiming retired files immediately), bypassing policy count/byte thresholds
// while enforcing every safety, eligibility, pinning, and resource invariant.
func (c *Coordinator) CompactNow(ctx context.Context, reclaim bool) Result {
	now := c.deps.Clock()
	c.mu.Lock()
	if c.running {
		c.pending = true
		c.counters.PendingCoalesced = true
		c.mu.Unlock()
		return Result{Status: StatusDeferred, Reason: "maintenance already active"}
	}
	pol := c.policy
	c.running = true
	c.counters.AttemptsTotal++
	c.counters.LastAttemptAt = now
	c.mu.Unlock()

	defer func() {
		c.mu.Lock()
		c.running = false
		c.mu.Unlock()
	}()

	return c.runCompactionLockedOut(ctx, pol, now, reclaim)
}

func (c *Coordinator) runCompactionLockedOut(ctx context.Context, pol Policy, now time.Time, reclaim bool) Result {
	start := time.Now()
	if err := ctx.Err(); err != nil {
		c.scheduleNext(now, true)
		return Result{Status: StatusDeferred, Error: err.Error(), Reason: "canceled"}
	}
	applied := uint64(0)
	if c.deps.ConfirmedApplied != nil {
		applied = c.deps.ConfirmedApplied()
	}
	ticket, eligible, err := c.deps.Store.PrepareCompactionTicket(applied)
	if err != nil {
		c.scheduleNext(now, true)
		status := StatusFailed
		if errors.Is(err, raftstore.ErrNoEligibleSnapshot) {
			status = StatusNothingEligible
		}
		return Result{Status: status, Error: err.Error(), DurationMS: time.Since(start).Milliseconds()}
	}
	if !eligible {
		c.scheduleNext(now, false)
		sm := c.deps.Store.GetStorageMetrics()
		return Result{
			Status:         StatusNothingEligible,
			OldBase:        sm.BaseIndex,
			NewBase:        sm.BaseIndex,
			ActiveLogBytes: sm.ActiveLogBytes,
			DurationMS:     time.Since(start).Milliseconds(),
		}
	}

	cand, err := c.deps.Store.PrepareCompactedLog(ticket, pol.MaxPrepBytes, c.deps.Hook)
	if err != nil {
		ticket.Release()
		c.scheduleNext(now, true)
		st := StatusFailed
		if errors.Is(err, raftstore.ErrResourceLimit) || errors.Is(err, raftstore.ErrStaleGeneration) {
			st = StatusDeferred
		}
		return Result{Status: st, OldBase: ticket.Base.Index, Error: err.Error(), DurationMS: time.Since(start).Milliseconds()}
	}
	defer cand.Release(c.deps.Store)

	// Re-sample applied boundary for final check.
	if c.deps.ConfirmedApplied != nil {
		applied = c.deps.ConfirmedApplied()
	}
	sres, serr := c.deps.Store.SelectCompacted(cand, applied, c.deps.Hook)
	if serr != nil {
		c.scheduleNext(now, true)
		st := StatusFailed
		if sres.Status == "AMBIGUOUS" {
			st = StatusAmbiguous
		} else if errors.Is(serr, raftstore.ErrStaleGeneration) {
			st = StatusDeferred
		}
		return Result{Status: st, OldBase: ticket.Base.Index, Error: serr.Error(), DurationMS: time.Since(start).Milliseconds()}
	}
	if sres.Status == "NOTHING_ELIGIBLE" {
		c.scheduleNext(now, false)
		return Result{Status: StatusNothingEligible, OldBase: sres.OldBase, NewBase: sres.NewBase, DurationMS: time.Since(start).Milliseconds()}
	}

	// Notify owner of new base (does NOT touch commit, apply, term, vote, or matchIndex).
	if c.deps.OnBaseAdvanced != nil {
		_ = c.deps.OnBaseAdvanced(ctx, c.deps.Store.BasePos(), c.deps.Store.LastPos(), sres.OldGen, sres.NewGen)
	}

	// Release ticket pins BEFORE attempting reclamation so the old generation can actually be deleted!
	cand.Release(c.deps.Store)

	c.mu.Lock()
	c.counters.SelectionsTotal++
	c.counters.LastSelectionAt = now
	c.counters.ConsecutiveFailures = 0
	c.counters.NextEligibleAt = now.Add(pol.MinInterval)
	c.mu.Unlock()

	out := Result{
		Status:             StatusSelected,
		OldBase:            sres.OldBase,
		NewBase:            sres.NewBase,
		OldGen:             sres.OldGen,
		NewGen:             sres.NewGen,
		RetainedEntries:    sres.RetainedEntries,
		ReclamationPending: true,
	}

	if reclaim && pol.AutoReclaim {
		rres, rerr := c.deps.Store.ReclaimRetiredGenerations()
		out.ReclaimedBytes = rres.ReclaimedBytes
		out.ReclaimedFiles = len(rres.RemovedLogGens) + len(rres.RemovedSnapGens) + rres.RemovedTemps
		if rerr != nil {
			out.Status = StatusReclamationPending
			out.ReclamationPending = true
			out.Error = rerr.Error()
		} else if rres.SkippedPinned > 0 {
			out.Status = StatusReclamationPending
			out.ReclamationPending = true
		} else {
			out.Status = StatusReclaimed
			out.ReclamationPending = false
		}
		if rres.ReclaimedBytes > 0 {
			c.mu.Lock()
			c.counters.ReclaimedBytesTotal += rres.ReclaimedBytes
			c.mu.Unlock()
		}
	}
	sm := c.deps.Store.GetStorageMetrics()
	out.ActiveLogBytes = sm.ActiveLogBytes
	out.DurationMS = time.Since(start).Milliseconds()
	return out
}

func (c *Coordinator) scheduleNext(now time.Time, failed bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !failed {
		c.counters.ConsecutiveFailures = 0
		c.counters.NextEligibleAt = now.Add(c.policy.MinInterval)
		return
	}
	c.counters.FailedTotal++
	c.counters.ConsecutiveFailures++
	shift := c.counters.ConsecutiveFailures - 1
	if shift > 6 {
		shift = 6
	}
	delay := c.policy.MinInterval * (1 << shift)
	if delay > c.policy.MaxBackoff {
		delay = c.policy.MaxBackoff
	}
	c.counters.NextEligibleAt = now.Add(delay)
}
