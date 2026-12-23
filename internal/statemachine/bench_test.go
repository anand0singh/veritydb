package statemachine_test

import (
	"crypto/sha256"
	"fmt"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/statemachine"
	"veritydb/internal/transport/wire"
)

func BenchmarkP07StateMachineTransitionAndApply(b *testing.B) {
	limits := model.DefaultLimits()
	m, err := statemachine.NewMachine(statemachine.Options{Incarnation: 1, Limits: limits})
	if err != nil {
		b.Fatal(err)
	}
	cid := model.ClientID{1, 2, 3, 4}
	// Seed accounts A and B first.
	seedCmd, _ := model.EncodeUserCommand(model.UserCommand{
		ClientID:  cid,
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("A"), model.EncodeInt64(1000000000)), model.NewPutMutation([]byte("B"), model.EncodeInt64(0))},
	}, limits)
	if _, err := m.ApplyCommitted(statemachine.CommitDelivery{
		Incarnation: 1, Index: 1, Term: 1, Kind: wire.EntryKindUserTxn,
		Payload: seedCmd, PayloadSHA256: sha256.Sum256(seedCmd), CommitWatermark: 1,
	}); err != nil {
		b.Fatal(err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		idx := uint64(i + 2)
		tcmd, _ := model.NewTransferCommand(cid, model.Sequence(idx), []byte("A"), []byte("B"), 1, limits)
		raw, _ := model.EncodeUserCommand(tcmd, limits)
		if _, err := m.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 1, Index: idx, Term: 1, Kind: wire.EntryKindUserTxn,
			Payload: raw, PayloadSHA256: sha256.Sum256(raw), CommitWatermark: idx,
		}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkP07ReadViewAndHistoryExport(b *testing.B) {
	limits := model.DefaultLimits()
	m, err := statemachine.NewMachine(statemachine.Options{Incarnation: 1, Limits: limits})
	if err != nil {
		b.Fatal(err)
	}
	cid := model.ClientID{5, 6, 7}
	const historyLen = 500
	for i := uint64(1); i <= historyLen; i++ {
		cmd, _ := model.EncodeUserCommand(model.UserCommand{
			ClientID:  cid,
			Sequence:  model.Sequence(i),
			Mutations: []model.Mutation{model.NewPutMutation([]byte(fmt.Sprintf("k-%02d", i%32)), model.EncodeInt64(int64(i)))},
		}, limits)
		if _, err := m.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 1, Index: i, Term: 1, Kind: wire.EntryKindUserTxn,
			Payload: cmd, PayloadSHA256: sha256.Sum256(cmd), CommitWatermark: i,
		}); err != nil {
			b.Fatal(err)
		}
	}

	keys := [][]byte{[]byte("k-01"), []byte("k-02"), []byte("k-03"), []byte("k-04")}
	b.Run("latest_batch_4keys", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			rv, err := m.AcquireLatest()
			if err != nil {
				b.Fatal(err)
			}
			if _, err := rv.GetMany(keys); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("historical_cutoff_export_500entries", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := m.ExportHistoryAt(250); err != nil {
				b.Fatal(err)
			}
		}
	})
}
