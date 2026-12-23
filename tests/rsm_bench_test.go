package tests

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/pkg/protocol"
)

// BenchmarkP07DurableLocalVsReplicatedWorkload measures comparable single-node local WAL
// vs real 3-process durable replicated RSM throughput and latency distributions (P07-INT-09).
func BenchmarkP07DurableLocalVsReplicatedWorkload(b *testing.B) {
	b.Run("local_durable_wal_sync", func(b *testing.B) {
		dir := b.TempDir()
		s, err := storage.CreateLocal(dir, storage.LocalOptions{})
		if err != nil {
			b.Fatal(err)
		}
		defer func() { _ = s.Close() }()
		cid := model.ClientID{0x99, 0x01}
		_, _ = s.Execute(context.Background(), model.UserCommand{
			ClientID:  cid,
			Sequence:  1,
			Mutations: []model.Mutation{model.NewPutMutation([]byte("A"), model.EncodeInt64(1000000000)), model.NewPutMutation([]byte("B"), model.EncodeInt64(0))},
		})
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tcmd, _ := model.NewTransferCommand(cid, model.Sequence(i+2), []byte("A"), []byte("B"), 1, model.DefaultLimits())
			if _, err := s.Execute(context.Background(), tcmd); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("replicated_3node_verityd_serve", func(b *testing.B) {
		h := newRSMClusterHarness(b, false, 45, 220, 380)
		h.startAllServe()
		leader := h.waitReadyLeader("", 8*time.Second)

		cid := model.ClientID{0x99, 0x02}
		seed := model.UserCommand{
			ClientID:  cid,
			Sequence:  1,
			Mutations: []model.Mutation{model.NewPutMutation([]byte("A"), model.EncodeInt64(1000000000)), model.NewPutMutation([]byte("B"), model.EncodeInt64(0))},
		}
		seedB, _ := model.EncodeUserCommand(seed, h.baseCfg.Limits)
		ctx0, c0 := context.WithTimeout(context.Background(), 5*time.Second)
		_ = h.cl.SubmitCanonicalBytesOnce(ctx0, leader.Endpoint, seed, seedB, "bench-seed", false)
		c0()

		latencies := make([]float64, 0, b.N)
		var okCnt, rejCnt, unkCnt int
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			tcmd, _ := model.NewTransferCommand(cid, model.Sequence(i+2), []byte("A"), []byte("B"), 1, h.baseCfg.Limits)
			raw, _ := model.EncodeUserCommand(tcmd, h.baseCfg.Limits)
			t0 := time.Now()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			out := h.cl.SubmitCanonicalBytesOnce(ctx, leader.Endpoint, tcmd, raw, fmt.Sprintf("b-%d", i), false)
			cancel()
			latencies = append(latencies, float64(time.Since(t0).Microseconds())/1000.0)
			switch out.Classification {
			case protocol.TxnTerminal:
				if out.Result != nil && out.Result.Code == model.ResultOK {
					okCnt++
				} else {
					rejCnt++
				}
			default:
				unkCnt++
			}
		}
		b.StopTimer()
		sort.Float64s(latencies)
		var med float64
		if len(latencies) > 0 {
			med = latencies[len(latencies)/2]
		}
		b.ReportMetric(med, "p50_ms/op")
		b.Logf("BenchmarkP07Replicated: N=%d ok=%d rej=%d unk=%d p50_ms=%.2f", b.N, okCnt, rejCnt, unkCnt, med)
	})
}
