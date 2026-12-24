package tests

import (
	"bytes"
	"crypto/sha256"
	"io"
	"path/filepath"
	"testing"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raftstore"
	"veritydb/internal/snapshot"
	"veritydb/internal/statemachine"
	"veritydb/internal/transport/wire"
)

func BenchmarkPhase11CompactionAndRecovery(b *testing.B) {
	cfg, err := config.LoadFile(filepath.Join("..", "configs", "cluster.local.example.json"))
	if err != nil {
		b.Fatal(err)
	}
	cmds, snapBytes, snapBoundary, voterDig, clusterID := buildBenchHistory(b, 200)

	b.Run("compact_select_reclaim_200", func(b *testing.B) {
		for n := 0; n < b.N; n++ {
			b.StopTimer()
			dir := filepath.Join(b.TempDir(), "r")
			st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{})
			if err != nil {
				b.Fatal(err)
			}
			_ = st.UpdateHardState(1, "node-1")
			entries := make([]wire.LogEntry, len(cmds))
			for i, raw := range cmds {
				entries[i] = wire.LogEntry{Index: uint64(i + 1), Term: 1, Kind: wire.EntryKindUserTxn, Payload: raw}
			}
			_ = st.AppendEntries(entries)
			meta, err := st.WriteAndPromoteSnapshotFile(func(w io.Writer) error {
				_, e := w.Write(snapBytes)
				return e
			}, uint64(len(snapBytes)), sha256.Sum256(snapBytes))
			if err != nil {
				b.Fatal(err)
			}
			meta.Index = snapBoundary
			meta.Term = 1
			_ = st.SelectLocalCheckpoint(meta)
			b.StartTimer()

			tk, ok, err := st.PrepareCompactionTicket(snapBoundary)
			if err != nil || !ok {
				b.Fatalf("ticket: ok=%v err=%v", ok, err)
			}
			cand, err := st.PrepareCompactedLog(tk, 0, nil)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := st.SelectCompacted(cand, snapBoundary, nil); err != nil {
				b.Fatal(err)
			}
			cand.Release(st)
			if _, err := st.ReclaimRetiredGenerations(); err != nil {
				b.Fatal(err)
			}
			b.StopTimer()
			_ = st.Close()
		}
	})

	b.Run("compacted_recovery_180_plus_20", func(b *testing.B) {
		for n := 0; n < b.N; n++ {
			dec, err := snapshot.DecodeAndBuild(bytes.NewReader(snapBytes), snapshot.DecodeOptions{
				ExpectedClusterID: clusterID, ExpectedVoterSetDigest: voterDig,
			})
			if err != nil {
				b.Fatal(err)
			}
			sm, _ := statemachine.NewMachine(statemachine.Options{Incarnation: 1, Limits: model.DefaultLimits()})
			if err := sm.ResetToSnapshot(dec.Root, dec.Sessions, snapBoundary, 1); err != nil {
				b.Fatal(err)
			}
			for i := int(snapBoundary); i < len(cmds); i++ {
				idx := uint64(i + 1)
				raw := cmds[i]
				if _, err := sm.ApplyCommitted(statemachine.CommitDelivery{
					Incarnation: 1, Index: idx, Term: 1, Kind: wire.EntryKindUserTxn,
					Payload: raw, PayloadSHA256: sha256.Sum256(raw), CommitWatermark: idx,
				}); err != nil {
					b.Fatal(err)
				}
			}
		}
	})
}
