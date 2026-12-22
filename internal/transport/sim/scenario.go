package sim

import (
	"fmt"

	"veritydb/internal/config"
	"veritydb/internal/transport"
	"veritydb/internal/transport/wire"
)

// ScriptActionType enumerates concrete deterministic scenario operations
// serialized as pure data without executable code or filesystem paths.
type ScriptActionType string

const (
	ActAdvance    ScriptActionType = "advance"
	ActRunIdle    ScriptActionType = "run_idle"
	ActCall       ScriptActionType = "call"
	ActCancelLast ScriptActionType = "cancel_last"
	ActPartition  ScriptActionType = "partition"
	ActHeal       ScriptActionType = "heal"
	ActStop       ScriptActionType = "stop"
	ActRestart    ScriptActionType = "restart"
	ActAddRule    ScriptActionType = "add_rule"
)

// ScriptAction represents one concrete deterministic scenario instruction.
type ScriptAction struct {
	Type         ScriptActionType `json:"type"`
	AdvanceTicks uint64           `json:"advance_ticks,omitempty"`
	Src          string           `json:"src,omitempty"`
	Dst          string           `json:"dst,omitempty"`
	Challenge    string           `json:"challenge,omitempty"`
	TimeoutTicks uint64           `json:"timeout_ticks,omitempty"`
	Rule         *FaultRule       `json:"rule,omitempty"`
}

// ScenarioSpec is a self-contained deterministic scenario reproducible across runs
// without relying on fresh randomness.
type ScenarioSpec struct {
	SchemaVersion int            `json:"schema_version"`
	Name          string         `json:"name"`
	Seed          uint64         `json:"seed"`
	Bounds        SimBounds      `json:"bounds"`
	Actions       []ScriptAction `json:"actions"`
}

// ScenarioOutcome captures canonical trace records, SHA-256 digest, and summary counts.
type ScenarioOutcome struct {
	Spec        ScenarioSpec
	Trace       []TraceRecord
	TraceDigest string
}

// ExecuteScenario compiles and runs a concrete ScenarioSpec deterministically and validates
// its trace with the independent oracle.
func ExecuteScenario(cfg config.ClusterConfig, spec ScenarioSpec, handler SimHandler) (ScenarioOutcome, error) {
	if spec.SchemaVersion != 1 {
		return ScenarioOutcome{}, fmt.Errorf("sim: unsupported ScenarioSpec schema_version %d", spec.SchemaVersion)
	}
	simu, err := NewSimulator(spec.Name, cfg, spec.Seed, spec.Bounds, handler)
	if err != nil {
		return ScenarioOutcome{}, err
	}
	var lastMeta *transport.AttemptMeta
	for i, a := range spec.Actions {
		switch a.Type {
		case ActAdvance:
			if err := simu.AdvanceTick(a.AdvanceTicks); err != nil {
				return ScenarioOutcome{}, fmt.Errorf("action[%d] advance: %w", i, err)
			}
		case ActRunIdle:
			if err := simu.RunUntilIdle(); err != nil {
				return ScenarioOutcome{}, fmt.Errorf("action[%d] run_idle: %w", i, err)
			}
		case ActCall:
			timeout := a.TimeoutTicks
			if timeout == 0 {
				timeout = 10
			}
			meta, err := simu.SubmitCall(a.Src, a.Dst, transport.CallerContext{Generation: uint64(i + 1)}, wire.MethodProbe,
				wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte(a.Challenge)}}, timeout)
			if err != nil {
				// Stopped endpoint or saturated call is recorded cleanly when expected during faults.
				if code, ok := transport.ErrorCodeOf(err); !ok || (code != transport.ErrClosed && code != transport.ErrOverloaded) {
					return ScenarioOutcome{}, fmt.Errorf("action[%d] call: %w", i, err)
				}
			} else {
				cp := meta
				lastMeta = &cp
			}
		case ActCancelLast:
			if lastMeta != nil {
				if err := simu.CancelAttempt(lastMeta.InstanceToken, lastMeta.AttemptSeq); err != nil {
					return ScenarioOutcome{}, fmt.Errorf("action[%d] cancel_last: %w", i, err)
				}
			}
		case ActPartition:
			if err := simu.SetLinkEnabled(a.Src, a.Dst, false); err != nil {
				return ScenarioOutcome{}, fmt.Errorf("action[%d] partition: %w", i, err)
			}
		case ActHeal:
			if err := simu.SetLinkEnabled(a.Src, a.Dst, true); err != nil {
				return ScenarioOutcome{}, fmt.Errorf("action[%d] heal: %w", i, err)
			}
		case ActStop:
			if err := simu.StopEndpoint(a.Src); err != nil {
				return ScenarioOutcome{}, fmt.Errorf("action[%d] stop: %w", i, err)
			}
		case ActRestart:
			if _, err := simu.RestartEndpoint(a.Src); err != nil {
				return ScenarioOutcome{}, fmt.Errorf("action[%d] restart: %w", i, err)
			}
		case ActAddRule:
			if a.Rule == nil {
				return ScenarioOutcome{}, fmt.Errorf("action[%d] add_rule: nil rule", i)
			}
			if err := simu.AddLinkRule(a.Src, a.Dst, *a.Rule); err != nil {
				return ScenarioOutcome{}, fmt.Errorf("action[%d] add_rule: %w", i, err)
			}
		default:
			return ScenarioOutcome{}, fmt.Errorf("action[%d] unknown action type %q", i, a.Type)
		}
	}
	if err := simu.RunUntilIdle(); err != nil {
		return ScenarioOutcome{}, err
	}

	trace := simu.Trace()
	if len(trace) > 0 {
		sorted := cfg.SortedMembers()
		var members [3]string
		for i, m := range sorted {
			members[i] = m.NodeID
		}
		if err := VerifyTrace(VerifyTraceConfig{
			Members:       members,
			MaxSteps:      uint64(spec.Bounds.MaxTraceRecords),
			MaxHeldBytes:  spec.Bounds.MaxHeldBytes,
			MaxPending:    spec.Bounds.MaxPendingCalls,
			RequireParent: true,
		}, trace); err != nil {
			return ScenarioOutcome{Spec: spec, Trace: trace}, err
		}
	}
	return ScenarioOutcome{
		Spec:        spec,
		Trace:       trace,
		TraceDigest: TraceSHA256(trace),
	}, nil
}

// GenerateConcreteScenario expands a PRNG seed into a concrete replayable ScenarioSpec
// covering drops, delays, duplicates, asymmetric partitions, heals, and stops/restarts.
func GenerateConcreteScenario(cfg config.ClusterConfig, seed uint64, steps int) ScenarioSpec {
	rng := newSplitMix64(seed)
	members := cfg.SortedMembers()
	var actions []ScriptAction

	pickPair := func() (string, string) {
		i := int(rng.next() % 3)
		j := int((uint64(i) + 1 + (rng.next() % 2)) % 3)
		return members[i].NodeID, members[j].NodeID
	}

	for step := 0; step < steps; step++ {
		kind := rng.next() % 11
		src, dst := pickPair()
		switch {
		case kind < 5:
			actions = append(actions, ScriptAction{
				Type:         ActCall,
				Src:          src,
				Dst:          dst,
				Challenge:    fmt.Sprintf("s%d-%d", seed, step),
				TimeoutTicks: 4 + (rng.next() % 6),
			})
		case kind == 5:
			actions = append(actions, ScriptAction{
				Type: ActAddRule, Src: src, Dst: dst,
				Rule: &FaultRule{
					ID: fmt.Sprintf("r-%d", step), Direction: "any", Action: FaultDrop, RemainingUses: 1,
				},
			})
		case kind == 6:
			actions = append(actions, ScriptAction{
				Type: ActAddRule, Src: src, Dst: dst,
				Rule: &FaultRule{
					ID: fmt.Sprintf("d-%d", step), Direction: "response", Action: FaultDelay, RemainingUses: 1, DelayTicks: 2 + (rng.next() % 6),
				},
			})
		case kind == 7:
			actions = append(actions, ScriptAction{
				Type: ActAddRule, Src: src, Dst: dst,
				Rule: &FaultRule{
					ID: fmt.Sprintf("dup-%d", step), Direction: "request", Action: FaultDuplicate, RemainingUses: 1, DupCount: 1,
				},
			})
		case kind == 8:
			actions = append(actions, ScriptAction{Type: ActPartition, Src: src, Dst: dst})
			actions = append(actions, ScriptAction{Type: ActAdvance, AdvanceTicks: 3})
			actions = append(actions, ScriptAction{Type: ActHeal, Src: src, Dst: dst})
		case kind == 9:
			node := members[rng.next()%3].NodeID
			actions = append(actions, ScriptAction{Type: ActStop, Src: node})
			actions = append(actions, ScriptAction{Type: ActAdvance, AdvanceTicks: 2})
			actions = append(actions, ScriptAction{Type: ActRestart, Src: node})
		case kind == 10:
			actions = append(actions, ScriptAction{
				Type:         ActCall,
				Src:          src,
				Dst:          dst,
				Challenge:    fmt.Sprintf("s%d-%d-c", seed, step),
				TimeoutTicks: 8,
			})
			actions = append(actions, ScriptAction{Type: ActAdvance, AdvanceTicks: 1})
			actions = append(actions, ScriptAction{Type: ActCancelLast})
		}
		actions = append(actions, ScriptAction{Type: ActAdvance, AdvanceTicks: 1 + (rng.next() % 3)})
	}
	actions = append(actions, ScriptAction{Type: ActRunIdle})

	return ScenarioSpec{
		SchemaVersion: 1,
		Name:          fmt.Sprintf("seed-%d", seed),
		Seed:          seed,
		Bounds:        DefaultSimBounds(),
		Actions:       actions,
	}
}
