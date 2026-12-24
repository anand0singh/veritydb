package clusterctl

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

func TestP12NAT01_PlanValidationAndPortBounds(t *testing.T) {
	ws := t.TempDir()
	p, err := NewNativePlan(ws, PlanOptions{PeerBasePort: 27001, ClientBasePort: 28001})
	if err != nil {
		t.Fatalf("NewNativePlan: %v", err)
	}
	if p.SemanticsEpoch != 8 || len(p.Members) != 3 {
		t.Fatalf("unexpected plan: %+v", p)
	}
	// Pure validation creates no data directories.
	if _, err := os.Stat(filepath.Join(ws, "data")); !os.IsNotExist(err) {
		t.Fatalf("NewNativePlan must be nonmutating")
	}
	// Port overflow rejected.
	if _, err := NewNativePlan(ws, PlanOptions{PeerBasePort: 65534, ClientBasePort: 28001}); err == nil {
		t.Fatalf("expected port overflow rejection")
	}
	// Overlapping peer/client ports rejected.
	if _, err := NewNativePlan(ws, PlanOptions{PeerBasePort: 27001, ClientBasePort: 27002}); err == nil {
		t.Fatalf("expected overlapping port rejection")
	}
	// Wildcard bind host rejected.
	if _, err := NewNativePlan(ws, PlanOptions{BindHost: "0.0.0.0"}); err == nil {
		t.Fatalf("expected wildcard bind host rejection")
	}
	// Tampered plan digest rejected.
	bad := p
	bad.ClusterID = "22222222-2222-4222-8222-222222222222"
	if _, err := ValidatePlan(ws, bad); err == nil {
		t.Fatalf("expected tampered digest rejection")
	}
}

func TestP12NAT02_ExplicitInitAndInterruptedResume(t *testing.T) {
	ws := filepath.Join(t.TempDir(), "cluster ws with spaces")
	injected := errors.New("simulated crash after member 1")

	_, err := InitWorkspace(ws, PlanOptions{
		PeerBasePort:   27101,
		ClientBasePort: 28101,
		OnInitStage: func(stage string) error {
			if stage == "after_member_node-1" {
				return injected
			}
			return nil
		},
	})
	if !errors.Is(err, injected) {
		t.Fatalf("expected simulated crash, got %v", err)
	}
	origPlan, _, err := LoadPlan(ws)
	if err != nil {
		t.Fatalf("LoadPlan after interruption: %v", err)
	}
	// Fresh init without --resume must refuse.
	if _, err := InitWorkspace(ws, PlanOptions{PeerBasePort: 27101, ClientBasePort: 28101}); err == nil {
		t.Fatalf("expected refusal on re-init without --resume")
	}

	// Resume finishes members 2 and 3 while keeping original ClusterID and member-1 untouched.
	res, err := InitWorkspace(ws, PlanOptions{Resume: true})
	if err != nil {
		t.Fatalf("InitWorkspace --resume: %v", err)
	}
	if res.ClusterID != origPlan.ClusterID || res.Phase != "ready" || !res.Resumed || res.AlreadyReady {
		t.Fatalf("unexpected resumed result: %+v", res)
	}
	// Repeated --resume on ready workspace returns AlreadyReady read-only.
	res2, err := InitWorkspace(ws, PlanOptions{Resume: true})
	if err != nil || !res2.AlreadyReady || res2.ClusterID != origPlan.ClusterID {
		t.Fatalf("expected read-only AlreadyReady, got res=%+v err=%v", res2, err)
	}

	// Corrupt/unrelated non-empty directory refuses fresh init.
	dirty := t.TempDir()
	_ = os.WriteFile(filepath.Join(dirty, "sentinel.txt"), []byte("keep"), 0o600)
	if _, err := InitWorkspace(dirty, PlanOptions{PeerBasePort: 27201, ClientBasePort: 28201}); err == nil {
		t.Fatalf("expected refusal on unrelated non-empty directory")
	}
}
