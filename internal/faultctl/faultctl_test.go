package faultctl

import (
	"testing"
	"time"
)

func TestP13FLT02_03_07_LifecycleAndIncarnationFencing(t *testing.T) {
	now := time.Unix(1000, 0)
	ctrl, err := NewController("run-1", []string{"node-1", "node-2", "node-3"}, func() time.Time { return now })
	if err != nil {
		t.Fatalf("NewController: %v", err)
	}

	spec := ActionSpec{
		ID:             "a1",
		RunID:          "run-1",
		Kind:           ActSuppressResponse,
		Target:         "node-1",
		Incarnation:    1,
		DurationMS:     1000,
		MaxOccurrences: 1,
	}
	// Wrong run_id, unknown target, stale incarnation must fail.
	badRun := spec
	badRun.RunID = "other"
	if _, err := ctrl.Arm(badRun); err == nil {
		t.Fatalf("expected wrong run_id refusal")
	}
	badTarget := spec
	badTarget.Target = "node-99"
	if _, err := ctrl.Arm(badTarget); err == nil {
		t.Fatalf("expected unknown target refusal")
	}
	rec, err := ctrl.Arm(spec)
	if err != nil || rec.State != StateArmed {
		t.Fatalf("Arm: %+v %v", rec, err)
	}
	// Idempotent repeat does NOT extend expiry.
	origExp := rec.ExpiresAt
	now = now.Add(500 * time.Millisecond)
	rec2, err := ctrl.Arm(spec)
	if err != nil || !rec2.ExpiresAt.Equal(origExp) {
		t.Fatalf("idempotent repeat extended lifetime: %v vs %v", rec2.ExpiresAt, origExp)
	}
	// Conflicting duplicate rejected.
	conf := spec
	conf.MaxOccurrences = 2
	if _, err := ctrl.Arm(conf); err == nil {
		t.Fatalf("expected conflicting duplicate id refusal")
	}
	// Trigger once matches; second trigger exceeds MaxOccurrences.
	if !ctrl.ObserveTrigger("a1", "node-1", 1) {
		t.Fatalf("expected trigger match")
	}
	if ctrl.ObserveTrigger("a1", "node-1", 1) {
		t.Fatalf("expected occurrence cap to block second trigger")
	}
	// Advancing incarnation cancels old action and rejects stale arm.
	if err := ctrl.SetIncarnation("node-1", 2); err != nil {
		t.Fatalf("SetIncarnation: %v", err)
	}
	if _, err := ctrl.Arm(ActionSpec{ID: "stale", RunID: "run-1", Kind: ActDropNext, Target: "node-1", Incarnation: 1, DurationMS: 1000, MaxOccurrences: 1}); err == nil {
		t.Fatalf("expected stale incarnation refusal")
	}
	// Expiry test on never-matched action.
	_, err = ctrl.Arm(ActionSpec{ID: "exp1", RunID: "run-1", Kind: ActDelayNext, Target: "node-2", Incarnation: 1, DurationMS: 200, DelayMS: 50, MaxOccurrences: 1})
	if err != nil {
		t.Fatalf("Arm exp1: %v", err)
	}
	now = now.Add(300 * time.Millisecond)
	if ctrl.ObserveTrigger("exp1", "node-2", 1) {
		t.Fatalf("expected expired action not to trigger")
	}
}

func FuzzParseAndValidateScenario(f *testing.F) {
	f.Add([]byte(`{"schema_version":1,"run_id":"r1","cluster_id":"c1","members":["n1","n2","n3"],"seed":1,"deadline_ms":5000,"actions":[{"id":"a1","run_id":"r1","kind":"drop-next","target":"n1","incarnation":1,"duration_ms":1000,"max_occurrences":1}]}`))
	f.Add([]byte(`{}`))
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _ = ParseAndValidateScenario(data)
	})
}
