package testkit

import (
	"veritydb/internal/model"
)

// EventKind identifies a logical fault/schedule step for future Phase 05+ simulations.
type EventKind string

const (
	EventTick      EventKind = "TICK"
	EventSend      EventKind = "SEND"
	EventDeliver   EventKind = "DELIVER"
	EventDrop      EventKind = "DROP"
	EventCrash     EventKind = "CRASH"
	EventRestart   EventKind = "RESTART"
	EventPartition EventKind = "PARTITION"
	EventHeal      EventKind = "HEAL"
)

// TraceEvent records one discrete deterministic simulation step.
type TraceEvent struct {
	Step          uint64    `json:"step"`
	Kind          EventKind `json:"kind"`
	Source        string    `json:"source,omitempty"`
	Destination   string    `json:"destination,omitempty"`
	CorrelationID string    `json:"correlation_id,omitempty"`
	Detail        string    `json:"detail,omitempty"`
}

// Scenario describes a reproducible deterministic schedule for future fault tests.
type Scenario struct {
	Name                 string       `json:"name"`
	Seed                 uint64       `json:"seed"`
	MaxSteps             uint64       `json:"max_steps"`
	InitialState         string       `json:"initial_state"`
	ExpectedObservations []string     `json:"expected_observations"`
	Events               []TraceEvent `json:"events"`
}

// ValidateScenario ensures event steps are strictly monotonic and bounded by MaxSteps.
func ValidateScenario(s Scenario) error {
	if s.Name == "" {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "scenario.name", "scenario name is required")
	}
	if s.MaxSteps == 0 {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "scenario.max_steps", "max_steps must be positive")
	}
	var prevStep uint64
	for i, ev := range s.Events {
		if ev.Step == 0 || ev.Step > s.MaxSteps {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "scenario.events.step",
				"event[%d] step %d out of range [1, %d]", i, ev.Step, s.MaxSteps)
		}
		if ev.Step <= prevStep {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "scenario.events.step",
				"event[%d] step %d is not strictly greater than previous step %d", i, ev.Step, prevStep)
		}
		if !isValidEventKind(ev.Kind) {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "scenario.events.kind",
				"event[%d] has unknown kind %q", i, ev.Kind)
		}
		prevStep = ev.Step
	}
	return nil
}

func isValidEventKind(k EventKind) bool {
	switch k {
	case EventTick, EventSend, EventDeliver, EventDrop, EventCrash, EventRestart, EventPartition, EventHeal:
		return true
	default:
		return false
	}
}
