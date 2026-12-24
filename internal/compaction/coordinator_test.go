package compaction_test

import (
	"context"
	"crypto/sha256"
	"io"
	"path/filepath"
	"testing"
	"time"

	"veritydb/internal/compaction"
	"veritydb/internal/config"
	"veritydb/internal/raftstore"
	"veritydb/internal/transport/wire"
)

func loadCfg(t *testing.T) config.ClusterConfig {
	t.Helper()
	cfg, err := config.LoadFile(filepath.Join("..", "..", "configs", "cluster.local.example.json"))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func TestP11POL01_02_03_04_ThresholdsClockBackoffAndDisabled(t *testing.T) {
	cfg := loadCfg(t)
	dir := filepath.Join(t.TempDir(), "raft")
	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	_ = st.UpdateHardState(1, "node-1")
	for i := uint64(1); i <= 6; i++ {
		if err := st.AppendEntries([]wire.LogEntry{{Index: i, Term: 1, Kind: wire.EntryKindNoop}}); err != nil {
			t.Fatal(err)
		}
	}

	now := time.Unix(1_000_000, 0)
	applied := uint64(6)
	captures := 0
	pol := compaction.Policy{
		Enabled:            false,
		AutoReclaim:        true,
		LogEntryThreshold:  5,
		LogByteThreshold:   1 << 20,
		MinProgressEntries: 3,
		MinProgressBytes:   1 << 20,
		MinInterval:        30 * time.Second,
		MaxBackoff:         5 * time.Minute,
		MaxPrepBytes:       1 << 20,
	}
	coord := compaction.NewCoordinator(pol, compaction.Dependencies{
		Store:            st,
		ConfirmedApplied: func() uint64 { return applied },
		CaptureIfNeeded: func(_ context.Context) error {
			captures++
			raw := []byte("coord-snap-at-4")
			meta, err := st.WriteAndPromoteSnapshotFile(func(w io.Writer) error {
				_, e := w.Write(raw)
				return e
			}, uint64(len(raw)), sha256.Sum256(raw))
			if err != nil {
				return err
			}
			meta.Index = 4
			meta.Term = 1
			return st.SelectLocalCheckpoint(meta)
		},
		Clock: func() time.Time { return now },
	})

	// P11-POL-04: Disabled policy refuses automatic compaction.
	rDis := coord.EvaluateAuto(context.Background())
	if rDis.Status != compaction.StatusDeferred || st.BasePos().Index != 0 {
		t.Fatalf("disabled policy should defer: %+v", rDis)
	}

	// Enable policy -> triggers capture + compaction + physical reclamation.
	coord.SetEnabled(true)
	rOk := coord.EvaluateAuto(context.Background())
	if rOk.Status != compaction.StatusReclaimed || rOk.NewBase != 4 || rOk.ReclaimedFiles == 0 || captures != 1 {
		t.Fatalf("expected RECLAIMED at base 4, got %+v captures=%d", rOk, captures)
	}

	// P11-POL-03: Within MinInterval -> deferred cleanly.
	now = now.Add(5 * time.Second)
	rSoon := coord.EvaluateAuto(context.Background())
	if rSoon.Status != compaction.StatusDeferred {
		t.Fatalf("expected deferred within MinInterval, got %+v", rSoon)
	}

	// After MinInterval -> below threshold (only 2 entries left) -> NOTHING_ELIGIBLE.
	now = now.Add(60 * time.Second)
	rBelow := coord.EvaluateAuto(context.Background())
	if rBelow.Status != compaction.StatusNothingEligible {
		t.Fatalf("expected NOTHING_ELIGIBLE below threshold, got %+v", rBelow)
	}

	// Explicit CompactNow when S == B is idempotent no-op.
	rIdemp := coord.CompactNow(context.Background(), true)
	if rIdemp.Status != compaction.StatusNothingEligible {
		t.Fatalf("expected NOTHING_ELIGIBLE when S==B, got %+v", rIdemp)
	}
}
