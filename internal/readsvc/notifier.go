package readsvc

import (
	"context"
	"sync"

	"veritydb/internal/model"
)

// VersionNotifier broadcasts monotone owner-confirmed application boundary advancements
// within a single node incarnation without lost wakeups, polling, or per-index timers.
// A notification is strictly a hint to re-evaluate readiness and boundary predicates;
// it is never itself authorization for a read result.
type VersionNotifier struct {
	incarnation uint64
	maxWaiters  int

	mu            sync.Mutex
	confirmed     uint64
	ch            chan struct{}
	closed        bool
	fatalErr      error
	activeWaiters int
	registered    uint64
	completed     uint64
	canceled      uint64
}

// NotifierStats exposes bounded, fixed-cardinality diagnostic counters.
type NotifierStats struct {
	Incarnation   uint64 `json:"incarnation"`
	Confirmed     uint64 `json:"confirmed"`
	ActiveWaiters int    `json:"active_waiters"`
	Registered    uint64 `json:"registered"`
	Completed     uint64 `json:"completed"`
	Canceled      uint64 `json:"canceled"`
	Closed        bool   `json:"closed"`
	HasFatal      bool   `json:"has_fatal"`
}

// NewVersionNotifier creates a fresh incarnation-scoped notifier starting at confirmed boundary 0.
func NewVersionNotifier(incarnation uint64, maxWaiters int) *VersionNotifier {
	if maxWaiters <= 0 {
		maxWaiters = DefaultMaxStrongWaiters
	}
	return &VersionNotifier{
		incarnation: incarnation,
		maxWaiters:  maxWaiters,
		ch:          make(chan struct{}),
	}
}

// Incarnation returns the owning process incarnation bound to this notifier.
func (n *VersionNotifier) Incarnation() uint64 {
	return n.incarnation
}

// Advance updates confirmed monotonically for the matching incarnation and wakes all waiters.
// Cross-incarnation calls are ignored safely.
func (n *VersionNotifier) Advance(incarnation, boundary uint64) {
	if incarnation != n.incarnation {
		return
	}
	n.mu.Lock()
	if n.closed || n.fatalErr != nil || boundary <= n.confirmed {
		n.mu.Unlock()
		return
	}
	n.confirmed = boundary
	close(n.ch)
	n.ch = make(chan struct{})
	n.mu.Unlock()
}

// MarkFatal latches a fatal error and wakes all waiters without fabricating boundary progress.
func (n *VersionNotifier) MarkFatal(err error) {
	if err == nil {
		err = model.NewError(model.ErrPoisoned, model.CategoryStorage, "notifier", "fatal node error")
	}
	n.mu.Lock()
	if n.fatalErr == nil {
		n.fatalErr = err
	}
	if !n.closed {
		n.closed = true
		close(n.ch)
	}
	n.mu.Unlock()
}

// Close terminates the notifier permanently and wakes all waiting goroutines. Idempotent.
func (n *VersionNotifier) Close() {
	n.mu.Lock()
	if !n.closed {
		n.closed = true
		close(n.ch)
	}
	n.mu.Unlock()
}

// Confirmed returns the latest monotone confirmed boundary observed by this incarnation.
func (n *VersionNotifier) Confirmed() uint64 {
	n.mu.Lock()
	c := n.confirmed
	n.mu.Unlock()
	return c
}

// WaitUntil blocks passively until confirmed >= target, ctx ends, fatal error latches, or Close is called.
// Returns the observed confirmed boundary on success. Never polls and never allocates timers.
func (n *VersionNotifier) WaitUntil(ctx context.Context, target uint64) (uint64, error) {
	n.mu.Lock()
	if n.fatalErr != nil {
		err := n.fatalErr
		n.mu.Unlock()
		return 0, err
	}
	if n.closed {
		n.mu.Unlock()
		return 0, model.NewError(model.ErrVersionUnavailable, model.CategoryAvailability, "notifier", "node shutting down")
	}
	if n.confirmed >= target {
		c := n.confirmed
		n.mu.Unlock()
		return c, nil
	}
	if n.activeWaiters >= n.maxWaiters {
		n.mu.Unlock()
		return 0, model.FormatCodedError(model.ErrOverload, model.CategoryBackpressure, "version_waiters",
			"pending version waiter cap %d reached", n.maxWaiters)
	}
	n.activeWaiters++
	n.registered++
	n.mu.Unlock()

	outcomeDone := false
	defer func() {
		n.mu.Lock()
		n.activeWaiters--
		if outcomeDone {
			n.completed++
		} else {
			n.canceled++
		}
		n.mu.Unlock()
	}()

	for {
		n.mu.Lock()
		if n.fatalErr != nil {
			err := n.fatalErr
			n.mu.Unlock()
			return 0, err
		}
		if n.closed {
			n.mu.Unlock()
			return 0, model.NewError(model.ErrVersionUnavailable, model.CategoryAvailability, "notifier", "node shutting down")
		}
		if n.confirmed >= target {
			c := n.confirmed
			n.mu.Unlock()
			outcomeDone = true
			return c, nil
		}
		waitCh := n.ch
		n.mu.Unlock()

		select {
		case <-waitCh:
			// Recheck predicate under lock.
		case <-ctx.Done():
			return 0, model.WrapError(model.ErrCanceled, model.CategoryCanceled, "version_wait",
				"deadline expired or caller canceled while waiting for target version", ctx.Err())
		}
	}
}

// WaitNextStep blocks passively until confirmed advances strictly beyond afterBoundary (used by
// leader-readiness waiting or passive recovery waits).
func (n *VersionNotifier) WaitNextStep(ctx context.Context, afterBoundary uint64) (uint64, error) {
	if afterBoundary == ^uint64(0) {
		return 0, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "version_wait", "cannot wait beyond max uint64")
	}
	return n.WaitUntil(ctx, afterBoundary+1)
}

// Stats returns a synchronized copy of notifier accounting counters.
func (n *VersionNotifier) Stats() NotifierStats {
	n.mu.Lock()
	defer n.mu.Unlock()
	return NotifierStats{
		Incarnation:   n.incarnation,
		Confirmed:     n.confirmed,
		ActiveWaiters: n.activeWaiters,
		Registered:    n.registered,
		Completed:     n.completed,
		Canceled:      n.canceled,
		Closed:        n.closed,
		HasFatal:      n.fatalErr != nil,
	}
}
