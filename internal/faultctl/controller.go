// Package faultctl implements VerityDB's strictly isolated, fixture-only fault
// controller and versioned scenario validator (FTTDB-P13-01 §6-7).
//
// Release binaries (verityd, verityctl, veritycluster) MUST NEVER import this
// package or expose fault-control routes. Every action is bound to a run_id,
// target member, process incarnation, finite lifetime, and occurrence cap.
package faultctl

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"
)

const (
	ScenarioSchemaVersion = 1
	MaxScenarioActions    = 256
	MaxActionDuration     = 60 * time.Second
	MaxActionOccurrences  = 1000
)

// ActionKind enumerates all permitted finite fault/scenario actions.
// Zero arbitrary shell commands, paths, signals, or consensus overrides exist.
type ActionKind string

const (
	ActAwaitEvent        ActionKind = "await-event"
	ActIsolateLink       ActionKind = "isolate-link"
	ActHealLink          ActionKind = "heal-link"
	ActDelayNext         ActionKind = "delay-next"
	ActDropNext          ActionKind = "drop-next"
	ActSuppressResponse  ActionKind = "suppress-response"
	ActPauseHook         ActionKind = "pause-hook"
	ActReleaseHook       ActionKind = "release-hook"
	ActInjectIOError     ActionKind = "inject-io-error"
	ActKillOwnedNode     ActionKind = "kill-owned-node"
	ActRestartOwnedNode  ActionKind = "restart-owned-node"
	ActSubmitFixtureCmd  ActionKind = "submit-fixture-command"
	ActReadFixtureSnap   ActionKind = "read-fixture-snapshot"
	ActAssertObservation ActionKind = "assert-observation"
)

var allowedActions = map[ActionKind]bool{
	ActAwaitEvent:        true,
	ActIsolateLink:       true,
	ActHealLink:          true,
	ActDelayNext:         true,
	ActDropNext:          true,
	ActSuppressResponse:  true,
	ActPauseHook:         true,
	ActReleaseHook:       true,
	ActInjectIOError:     true,
	ActKillOwnedNode:     true,
	ActRestartOwnedNode:  true,
	ActSubmitFixtureCmd:  true,
	ActReadFixtureSnap:   true,
	ActAssertObservation: true,
}

// ActionState tracks distinct intent vs observation states.
// Armed is NEVER evidence that a fault actually triggered.
type ActionState string

const (
	StateArmed     ActionState = "armed"
	StateTriggered ActionState = "triggered"
	StateReleased  ActionState = "released"
	StateExpired   ActionState = "expired"
	StateCanceled  ActionState = "canceled"
)

// ActionSpec defines one bounded fixture-owned fault action.
type ActionSpec struct {
	ID             string     `json:"id"`
	RunID          string     `json:"run_id"`
	Kind           ActionKind `json:"kind"`
	Target         string     `json:"target"`
	Peer           string     `json:"peer,omitempty"`
	Incarnation    uint64     `json:"incarnation"`
	Hook           string     `json:"hook,omitempty"`
	DurationMS     int64      `json:"duration_ms"`
	DelayMS        int64      `json:"delay_ms,omitempty"`
	MaxOccurrences int        `json:"max_occurrences"`
	Reason         string     `json:"reason,omitempty"`
}

// ActionRecord captures controller intent and actual observed trigger/release state.
type ActionRecord struct {
	Spec        ActionSpec  `json:"spec"`
	State       ActionState `json:"state"`
	ArmedAt     time.Time   `json:"armed_at"`
	ExpiresAt   time.Time   `json:"expires_at"`
	TriggeredAt *time.Time  `json:"triggered_at,omitempty"`
	EndedAt     *time.Time  `json:"ended_at,omitempty"`
	TriggerHits int         `json:"trigger_hits"`
}

// Scenario defines a validated, bounded, versioned fixture experiment plan.
type Scenario struct {
	SchemaVersion int          `json:"schema_version"`
	RunID         string       `json:"run_id"`
	ClusterID     string       `json:"cluster_id"`
	Members       []string     `json:"members"`
	Seed          int64        `json:"seed"`
	DeadlineMS    int64        `json:"deadline_ms"`
	Actions       []ActionSpec `json:"actions"`
}

// ParseAndValidateScenario strictly parses and validates a scenario JSON document
// before any fixture process or network rule starts.
func ParseAndValidateScenario(raw []byte) (Scenario, error) {
	if len(raw) == 0 || len(raw) > 256<<10 {
		return Scenario{}, errors.New("faultctl: scenario JSON empty or exceeds 256 KiB cap")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var sc Scenario
	if err := dec.Decode(&sc); err != nil {
		return Scenario{}, fmt.Errorf("faultctl: invalid scenario JSON: %w", err)
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return Scenario{}, errors.New("faultctl: trailing token in scenario JSON")
	}
	if err := ValidateScenario(sc); err != nil {
		return Scenario{}, err
	}
	return sc, nil
}

// ValidateScenario enforces finite bounds, fixed 3-member allowlist, and valid actions.
func ValidateScenario(sc Scenario) error {
	if sc.SchemaVersion != ScenarioSchemaVersion {
		return fmt.Errorf("faultctl: unsupported schema_version %d", sc.SchemaVersion)
	}
	if sc.RunID == "" || sc.ClusterID == "" {
		return errors.New("faultctl: run_id and cluster_id are required")
	}
	if len(sc.Members) != 3 {
		return fmt.Errorf("faultctl: scenario requires exactly 3 members, got %d", len(sc.Members))
	}
	allowed := make(map[string]bool, 3)
	for _, m := range sc.Members {
		if m == "" || allowed[m] {
			return fmt.Errorf("faultctl: empty or duplicate member %q", m)
		}
		allowed[m] = true
	}
	if sc.DeadlineMS <= 0 || time.Duration(sc.DeadlineMS)*time.Millisecond > 10*time.Minute {
		return fmt.Errorf("faultctl: invalid scenario deadline_ms %d", sc.DeadlineMS)
	}
	if len(sc.Actions) == 0 || len(sc.Actions) > MaxScenarioActions {
		return fmt.Errorf("faultctl: action count %d out of bounds 1..%d", len(sc.Actions), MaxScenarioActions)
	}
	seenIDs := make(map[string]bool, len(sc.Actions))
	for i, a := range sc.Actions {
		if a.ID == "" || seenIDs[a.ID] {
			return fmt.Errorf("faultctl: actions[%d] empty or duplicate id %q", i, a.ID)
		}
		seenIDs[a.ID] = true
		if a.RunID != sc.RunID {
			return fmt.Errorf("faultctl: actions[%d] run_id %q != scenario %q", i, a.RunID, sc.RunID)
		}
		if !allowedActions[a.Kind] {
			return fmt.Errorf("faultctl: actions[%d] unsupported kind %q", i, a.Kind)
		}
		if !allowed[a.Target] && a.Target != "cluster" {
			return fmt.Errorf("faultctl: actions[%d] unknown target %q", i, a.Target)
		}
		if a.Peer != "" && !allowed[a.Peer] {
			return fmt.Errorf("faultctl: actions[%d] unknown peer %q", i, a.Peer)
		}
		if a.DurationMS <= 0 || time.Duration(a.DurationMS)*time.Millisecond > MaxActionDuration {
			return fmt.Errorf("faultctl: actions[%d] duration_ms %d out of bounds", i, a.DurationMS)
		}
		if a.DelayMS < 0 || time.Duration(a.DelayMS)*time.Millisecond > MaxActionDuration {
			return fmt.Errorf("faultctl: actions[%d] delay_ms %d out of bounds", i, a.DelayMS)
		}
		if a.MaxOccurrences <= 0 || a.MaxOccurrences > MaxActionOccurrences {
			return fmt.Errorf("faultctl: actions[%d] max_occurrences %d out of bounds", i, a.MaxOccurrences)
		}
	}
	return nil
}

// Controller manages incarnation-fenced fault action lifecycles inside a single fixture run.
type Controller struct {
	mu      sync.Mutex
	runID   string
	members map[string]bool
	incarn  map[string]uint64 // member -> active incarnation
	actions map[string]*ActionRecord
	nowFn   func() time.Time
}

// NewController creates a fixture fault controller bound strictly to runID and members.
func NewController(runID string, members []string, nowFn func() time.Time) (*Controller, error) {
	if runID == "" || len(members) != 3 {
		return nil, errors.New("faultctl: runID and exactly 3 members required")
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	mset := make(map[string]bool, 3)
	inc := make(map[string]uint64, 3)
	for _, m := range members {
		if m == "" || mset[m] {
			return nil, fmt.Errorf("faultctl: invalid or duplicate member %q", m)
		}
		mset[m] = true
		inc[m] = 1
	}
	return &Controller{
		runID:   runID,
		members: mset,
		incarn:  inc,
		actions: make(map[string]*ActionRecord),
		nowFn:   nowFn,
	}, nil
}

// SetIncarnation advances the active incarnation for member and cancels any stale
// actions bound to earlier incarnations so restarts are cleanly fenced (P13-INV-21).
func (c *Controller) SetIncarnation(member string, inc uint64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.members[member] {
		return fmt.Errorf("faultctl: unknown member %q", member)
	}
	c.incarn[member] = inc
	now := c.nowFn()
	for _, rec := range c.actions {
		if rec.Spec.Target == member && rec.Spec.Incarnation != inc && (rec.State == StateArmed || rec.State == StateTriggered) {
			rec.State = StateCanceled
			t := now
			rec.EndedAt = &t
		}
	}
	return nil
}

// Arm registers a validated bounded fault action. Identical idempotent repeats return
// the existing record without extending its lifetime; conflicting IDs fail.
func (c *Controller) Arm(spec ActionSpec) (ActionRecord, error) {
	if spec.RunID != c.runID {
		return ActionRecord{}, fmt.Errorf("faultctl: wrong run_id %q (want %q)", spec.RunID, c.runID)
	}
	if !allowedActions[spec.Kind] {
		return ActionRecord{}, fmt.Errorf("faultctl: unsupported action kind %q", spec.Kind)
	}
	if spec.ID == "" {
		return ActionRecord{}, errors.New("faultctl: action id required")
	}
	if spec.DurationMS <= 0 || time.Duration(spec.DurationMS)*time.Millisecond > MaxActionDuration {
		return ActionRecord{}, fmt.Errorf("faultctl: invalid duration_ms %d", spec.DurationMS)
	}
	if spec.MaxOccurrences <= 0 || spec.MaxOccurrences > MaxActionOccurrences {
		return ActionRecord{}, fmt.Errorf("faultctl: invalid max_occurrences %d", spec.MaxOccurrences)
	}
	if spec.DelayMS < 0 || time.Duration(spec.DelayMS)*time.Millisecond > MaxActionDuration {
		return ActionRecord{}, fmt.Errorf("faultctl: invalid delay_ms %d", spec.DelayMS)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.members[spec.Target] {
		return ActionRecord{}, fmt.Errorf("faultctl: unknown target member %q", spec.Target)
	}
	if spec.Peer != "" && !c.members[spec.Peer] {
		return ActionRecord{}, fmt.Errorf("faultctl: unknown peer member %q", spec.Peer)
	}
	if curInc := c.incarn[spec.Target]; spec.Incarnation != curInc {
		return ActionRecord{}, fmt.Errorf("faultctl: stale incarnation %d for %s (active=%d)", spec.Incarnation, spec.Target, curInc)
	}
	if prev, exists := c.actions[spec.ID]; exists {
		if prev.Spec == spec {
			return *prev, nil // idempotent repeat — does NOT extend lifetime
		}
		return ActionRecord{}, fmt.Errorf("faultctl: conflicting duplicate action id %q", spec.ID)
	}
	now := c.nowFn()
	rec := &ActionRecord{
		Spec:      spec,
		State:     StateArmed,
		ArmedAt:   now,
		ExpiresAt: now.Add(time.Duration(spec.DurationMS) * time.Millisecond),
	}
	c.actions[spec.ID] = rec
	return *rec, nil
}

// ObserveTrigger records an actual boundary match against a live action matching
// member and incarnation. Returns true iff the fault should apply on this call.
func (c *Controller) ObserveTrigger(id, member string, inc uint64) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	rec, ok := c.actions[id]
	if !ok {
		return false
	}
	now := c.nowFn()
	if rec.Spec.Target != member || rec.Spec.Incarnation != inc || c.incarn[member] != inc {
		return false
	}
	if rec.State != StateArmed && rec.State != StateTriggered {
		return false
	}
	if !now.Before(rec.ExpiresAt) {
		rec.State = StateExpired
		t := now
		rec.EndedAt = &t
		return false
	}
	if rec.TriggerHits >= rec.Spec.MaxOccurrences {
		return false
	}
	rec.TriggerHits++
	if rec.TriggeredAt == nil {
		t := now
		rec.TriggeredAt = &t
	}
	rec.State = StateTriggered
	return true
}

// Release transitions an active action to StateReleased cleanly.
func (c *Controller) Release(id string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	rec, ok := c.actions[id]
	if !ok {
		return fmt.Errorf("faultctl: unknown action %q", id)
	}
	if rec.State == StateArmed || rec.State == StateTriggered {
		rec.State = StateReleased
		t := c.nowFn()
		rec.EndedAt = &t
	}
	return nil
}

// ExpireAndCancel sweeps expired actions and returns all action records.
func (c *Controller) Snapshot() []ActionRecord {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.nowFn()
	out := make([]ActionRecord, 0, len(c.actions))
	for _, rec := range c.actions {
		if (rec.State == StateArmed || rec.State == StateTriggered) && !now.Before(rec.ExpiresAt) {
			rec.State = StateExpired
			t := now
			rec.EndedAt = &t
		}
		out = append(out, *rec)
	}
	return out
}

// CancelAll cancels every active action cleanly during scenario teardown.
func (c *Controller) CancelAll() {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.nowFn()
	for _, rec := range c.actions {
		if rec.State == StateArmed || rec.State == StateTriggered {
			rec.State = StateCanceled
			t := now
			rec.EndedAt = &t
		}
	}
}
