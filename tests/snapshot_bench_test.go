package tests

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/session"
	"veritydb/internal/snapshot"
	"veritydb/internal/statemachine"
	"veritydb/internal/transport/wire"
)

func buildBenchHistory(b *testing.B, totalTxns int) (cmds [][]byte, snapBytes []byte, snapBoundary uint64, voterDig [32]byte, clusterID []byte) {
	b.Helper()
	clusterID = []byte("bench-cluster-p10")
	voterDig = sha256.Sum256([]byte("bench-voters"))
	sm, err := statemachine.NewMachine(statemachine.Options{Incarnation: 1, Limits: model.DefaultLimits()})
	if err != nil {
		b.Fatal(err)
	}
	cmds = make([][]byte, totalTxns)
	snapBoundary = uint64(totalTxns * 9 / 10)
	var captured []byte

	for i := 0; i < totalTxns; i++ {
		idx := uint64(i + 1)
		cid := model.ClientID{byte(i >> 8), byte(i), 0x10}
		cmd := model.UserCommand{
			ClientID:  cid,
			Sequence:  1,
			Mutations: []model.Mutation{model.NewPutMutation([]byte("k"), model.EncodeInt64(int64(idx)))},
		}
		raw, err := model.EncodeUserCommand(cmd, model.DefaultLimits())
		if err != nil {
			b.Fatal(err)
		}
		cmds[i] = raw
		if _, err := sm.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 1, Index: idx, Term: 1, Kind: wire.EntryKindUserTxn,
			Payload: raw, PayloadSHA256: sha256.Sum256(raw), CommitWatermark: idx,
		}); err != nil {
			b.Fatal(err)
		}
		if idx == snapBoundary {
			pub, err := sm.Snapshot()
			if err != nil {
				b.Fatal(err)
			}
			var buf bytes.Buffer
			if _, err := snapshot.EncodeCombinedTo(&buf, pub.Root, pub.Sessions, snapshot.EncodeOptions{
				ClusterID: clusterID, VoterSetDigest: voterDig, Boundary: idx, Term: 1,
			}); err != nil {
				b.Fatal(err)
			}
			captured = buf.Bytes()
		}
	}
	return cmds, captured, snapBoundary, voterDig, clusterID
}

func BenchmarkPhase10GenesisVsSnapshotRecovery(b *testing.B) {
	cmds, snapBytes, snapBoundary, voterDig, clusterID := buildBenchHistory(b, 200)
	var genesisNS, snapNS float64

	b.Run("genesis_replay_200", func(b *testing.B) {
		for n := 0; n < b.N; n++ {
			sm, _ := statemachine.NewMachine(statemachine.Options{Incarnation: 1, Limits: model.DefaultLimits()})
			for i, raw := range cmds {
				idx := uint64(i + 1)
				if _, err := sm.ApplyCommitted(statemachine.CommitDelivery{
					Incarnation: 1, Index: idx, Term: 1, Kind: wire.EntryKindUserTxn,
					Payload: raw, PayloadSHA256: sha256.Sum256(raw), CommitWatermark: idx,
				}); err != nil {
					b.Fatal(err)
				}
			}
		}
		genesisNS = float64(b.Elapsed().Nanoseconds()) / float64(b.N)
	})

	b.Run("snapshot_180_plus_suffix_20", func(b *testing.B) {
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
		snapNS = float64(b.Elapsed().Nanoseconds()) / float64(b.N)
	})

	_ = session.NewTable
	writePhase10Artifact(b, "p10_bench_recovery.json", map[string]any{
		"total_txns":           len(cmds),
		"snapshot_boundary":    snapBoundary,
		"snapshot_bytes":       len(snapBytes),
		"genesis_replay_us_op": genesisNS / 1000.0,
		"snapshot_suffix_us":   snapNS / 1000.0,
	})
}
