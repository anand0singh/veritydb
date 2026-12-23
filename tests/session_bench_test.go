package tests

import (
	"crypto/sha256"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/session"
	"veritydb/internal/statemachine"
	"veritydb/internal/transport/wire"
)

func BenchmarkP08SessionNewVsReplay(b *testing.B) {
	lim := model.DefaultLimits()
	cid := model.ClientID{0x08, 0xbe, 0xef}

	sm, err := statemachine.NewMachine(statemachine.Options{Incarnation: 1})
	if err != nil {
		b.Fatal(err)
	}
	seed := model.UserCommand{
		ClientID:  cid,
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("A"), model.EncodeInt64(1000000)), model.NewPutMutation([]byte("B"), model.EncodeInt64(0))},
	}
	seedB, _ := model.EncodeUserCommand(seed, lim)
	_, err = sm.ApplyCommitted(statemachine.CommitDelivery{
		Incarnation: 1, Index: 1, Term: 1, Kind: wire.EntryKindUserTxn,
		Payload: seedB, PayloadSHA256: sha256.Sum256(seedB), CommitWatermark: 1,
	})
	if err != nil {
		b.Fatal(err)
	}
	xfer, _ := model.NewTransferCommand(cid, 2, []byte("A"), []byte("B"), 1, lim)
	xferB, _ := model.EncodeUserCommand(xfer, lim)
	xferSum := sha256.Sum256(xferB)
	_, err = sm.ApplyCommitted(statemachine.CommitDelivery{
		Incarnation: 1, Index: 2, Term: 1, Kind: wire.EntryKindUserTxn,
		Payload: xferB, PayloadSHA256: xferSum, CommitWatermark: 2,
	})
	if err != nil {
		b.Fatal(err)
	}

	b.Run("replay_boundary_only", func(b *testing.B) {
		b.ReportAllocs()
		st, _ := sm.Snapshot()
		idx := st.Boundary + 1
		for i := 0; i < b.N; i++ {
			comp, err := sm.ApplyCommitted(statemachine.CommitDelivery{
				Incarnation: 1, Index: idx, Term: 1, Kind: wire.EntryKindUserTxn,
				Payload: xferB, PayloadSHA256: xferSum, CommitWatermark: idx,
			})
			if err != nil || comp.SessionDecision != session.DecisionAcceptedReplay {
				b.Fatalf("replay failed at %d: %v", idx, err)
			}
			idx++
		}
	})

	b.Run("new_distinct_clients", func(b *testing.B) {
		smNew, _ := statemachine.NewMachine(statemachine.Options{Incarnation: 2})
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			idx := uint64(i + 1)
			var c model.ClientID
			c[0] = 0x55
			c[12] = byte(idx >> 24)
			c[13] = byte(idx >> 16)
			c[14] = byte(idx >> 8)
			c[15] = byte(idx)
			cmd := model.UserCommand{ClientID: c, Sequence: 1, Mutations: []model.Mutation{model.NewPutMutation([]byte("k"), model.EncodeInt64(int64(idx)))}}
			raw, _ := model.EncodeUserCommand(cmd, lim)
			comp, err := smNew.ApplyCommitted(statemachine.CommitDelivery{
				Incarnation: 2, Index: idx, Term: 1, Kind: wire.EntryKindUserTxn,
				Payload: raw, PayloadSHA256: sha256.Sum256(raw), CommitWatermark: idx,
			})
			if err != nil || comp.SessionDecision != session.DecisionAcceptedNew {
				b.Fatalf("new failed at %d: %v", idx, err)
			}
		}
	})
}
