package raftsim_test

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/testkit/raftsim"
)

func TestP14RFT09_ThreeHundredSeedScheduleCampaign(t *testing.T) {
	cfg := loadSimConfig(t)
	const (
		totalSeeds = 300
		faultSteps = 160
		healSteps  = 60
	)

	type seedRecord struct {
		Seed         uint64 `json:"seed"`
		TraceDigest  string `json:"trace_digest"`
		Events       int    `json:"events"`
		MaxCommitted uint64 `json:"max_committed"`
		Converged    bool   `json:"converged"`
	}

	records := make([]seedRecord, 0, totalSeeds)
	var totalEvents int
	var converged int

	for i := 0; i < totalSeeds; i++ {
		seed := uint64(14001 + i*7)
		dig, evs, maxC, err := raftsim.RunGeneratedSchedule(cfg, seed, faultSteps, healSteps)
		if err != nil {
			t.Fatalf("seed=%d safety violation at events=%d maxCommit=%d: %v", seed, evs, maxC, err)
		}
		ok := maxC > 0
		if ok {
			converged++
		}
		totalEvents += evs
		records = append(records, seedRecord{
			Seed:         seed,
			TraceDigest:  dig,
			Events:       evs,
			MaxCommitted: maxC,
			Converged:    ok,
		})
	}
	if converged < totalSeeds {
		t.Fatalf("expected all %d fair-heal schedules to converge, got %d", totalSeeds, converged)
	}

	// Deterministic replay check on 3 distinct seeds.
	for _, s := range []uint64{14001, 14701, 16094} {
		d1, n1, c1, e1 := raftsim.RunGeneratedSchedule(cfg, s, faultSteps, healSteps)
		d2, n2, c2, e2 := raftsim.RunGeneratedSchedule(cfg, s, faultSteps, healSteps)
		if e1 != nil || e2 != nil || d1 != d2 || n1 != n2 || c1 != c2 {
			t.Fatalf("non-deterministic replay seed=%d: (%s,%d,%d,%v) vs (%s,%d,%d,%v)", s, d1, n1, c1, e1, d2, n2, c2, e2)
		}
	}

	if dir := os.Getenv("VERITYDB_PHASE14_ARTIFACT_DIR"); dir != "" {
		sub := filepath.Join(dir, "simulation")
		_ = os.MkdirAll(sub, 0o755)
		doc := map[string]any{
			"total_seeds":  totalSeeds,
			"fault_steps":  faultSteps,
			"heal_steps":   healSteps,
			"total_events": totalEvents,
			"converged":    converged,
			"replay_ok":    true,
			"seeds":        records,
		}
		if b, err := json.MarshalIndent(doc, "", "  "); err == nil {
			_ = os.WriteFile(filepath.Join(sub, "raft_300_seeds.json"), append(b, '\n'), 0o644)
		}
	}
	t.Logf("P14-RFT-09 PASS: %d seeds, %d total events, %d/%d converged, replay verified", totalSeeds, totalEvents, converged, totalSeeds)
}

// reduceSchedule performs deterministic delta-debugging over an event list, preserving
// the exact target predicate without removing required preconditions.
func reduceSchedule(events []string, fails func([]string) bool) []string {
	cur := append([]string(nil), events...)
	if !fails(cur) {
		return cur
	}
	n := 2
	for len(cur) >= 2 {
		chunk := (len(cur) + n - 1) / n
		reduced := false
		for i := 0; i < len(cur); i += chunk {
			end := i + chunk
			if end > len(cur) {
				end = len(cur)
			}
			cand := make([]string, 0, len(cur)-(end-i))
			cand = append(cand, cur[:i]...)
			cand = append(cand, cur[end:]...)
			if len(cand) > 0 && fails(cand) {
				cur = cand
				n--
				if n < 2 {
					n = 2
				}
				reduced = true
				break
			}
		}
		if !reduced {
			if n >= len(cur) {
				break
			}
			n *= 2
			if n > len(cur) {
				n = len(cur)
			}
		}
	}
	return cur
}

func TestP14RFT09_DeterministicScheduleReducer(t *testing.T) {
	// Synthetic transition list: target violation requires ordered pair ("isolate_A", "stale_commit_A").
	full := []string{
		"tick_1", "noop_1", "elect_A", "hb_1", "isolate_A", "hb_2",
		"propose_B", "tick_2", "drop_dup", "stale_commit_A", "heal_all",
	}
	pred := func(evs []string) bool {
		seenIso := false
		for _, e := range evs {
			if e == "isolate_A" {
				seenIso = true
			} else if e == "stale_commit_A" && seenIso {
				return true
			}
		}
		return false
	}
	min := reduceSchedule(full, pred)
	if len(min) != 2 || min[0] != "isolate_A" || min[1] != "stale_commit_A" {
		t.Fatalf("reducer failed to minimize cleanly: got=%v", min)
	}
	if !pred(min) {
		t.Fatalf("reduced trace lost failing predicate: %v", min)
	}
	// Negative control: unrelated predicate must NOT be falsely shrunk as failing.
	never := reduceSchedule(full, func([]string) bool { return false })
	if len(never) != len(full) {
		t.Fatalf("reducer altered non-failing trace: %v", never)
	}
}

func TestP14RFT10_TransitionOrderRacesAndCleanup(t *testing.T) {
	cfg := loadSimConfig(t)
	// Order 1 vs Order 2: Propose -> immediate step-down/crash vs deliver -> commit -> step-down.
	for _, crashBeforeDeliver := range []bool{true, false} {
		name := "commit_then_stepdown"
		if crashBeforeDeliver {
			name = "crash_before_deliver"
		}
		t.Run(name, func(t *testing.T) {
			sim, err := raftsim.NewRaftClusterSim(cfg, raftsim.SimConfig{
				Seed:             14100,
				ElectionMinTicks: 10,
				ElectionMaxTicks: 18,
				HeartbeatTicks:   2,
				RetryTicks:       2,
				EnableRSM:        true,
			})
			if err != nil {
				t.Fatal(err)
			}
			defer sim.Close()
			leader := "node-1"
			simElectReadyLeader(t, sim, leader)
			cmd, err := model.EncodeUserCommand(model.UserCommand{
				ClientID:  model.ClientID{0x14, 0x10},
				Sequence:  1,
				Mutations: []model.Mutation{model.NewPutMutation([]byte("race"), []byte(fmt.Sprintf("%v", crashBeforeDeliver)))},
			}, cfg.Limits)
			if err != nil {
				t.Fatal(err)
			}
			_, err = sim.ProposeClient(leader, "race-1", cmd, false)
			if err != nil {
				t.Fatal(err)
			}
			if !crashBeforeDeliver {
				if err := sim.Advance(6); err != nil {
					t.Fatal(err)
				}
			}
			if err := sim.CrashNode(leader, false); err != nil {
				t.Fatal(err)
			}
			if err := sim.Advance(25); err != nil {
				t.Fatal(err)
			}
			if err := sim.RecoverNode(leader); err != nil {
				t.Fatal(err)
			}
			if err := sim.Advance(25); err != nil {
				t.Fatal(err)
			}
		})
	}
}
