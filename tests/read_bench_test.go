package tests

import (
	"context"
	"net/http"
	"testing"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/readsvc"
	"veritydb/pkg/protocol"
)

// BenchmarkP09ReadModes compares LOCAL vs AT_VERSION vs LINEARIZABLE (fresh logged no-op barrier)
// on a real 3-process durable cluster with fsync enabled (no shortcuts).
func BenchmarkP09ReadModes(b *testing.B) {
	h := newRSMClusterHarness(b, false, 45, 200, 360)
	h.startAllServe()
	defer h.stopAll()
	leader := h.waitReadyLeader("", 8*time.Second)
	leaderURL := h.clientURLs[leader.NodeID]

	cid := model.ClientID{0x09, 0xB0}
	cmd := model.UserCommand{
		ClientID: cid,
		Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("account/A"), model.EncodeInt64(1000)),
			model.NewPutMutation([]byte("account/B"), model.EncodeInt64(300)),
		},
	}
	ctx := context.Background()
	out := h.cl.SubmitTxnOnce(ctx, leaderURL, cmd, "bench-init")
	if out.Classification != protocol.TxnTerminal || out.Result == nil || out.Result.Code != model.ResultOK {
		b.Fatalf("bench init failed: %+v", out)
	}
	exactVer := uint64(out.Result.OutcomeVersion)
	keys := [][]byte{[]byte("account/A"), []byte("account/B")}

	b.Run("LOCAL", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			rCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			_, st, err := h.cl.ReadV2Once(rCtx, leaderURL, readsvc.ModeLocal, nil, nil, false, 2000, keys)
			cancel()
			if err != nil || st != http.StatusOK {
				b.Fatalf("LOCAL read failed: %d %v", st, err)
			}
		}
	})

	b.Run("AT_VERSION", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			rCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			_, st, err := h.cl.ReadV2Once(rCtx, leaderURL, readsvc.ModeAtVersion, &exactVer, nil, false, 2000, keys)
			cancel()
			if err != nil || st != http.StatusOK {
				b.Fatalf("AT_VERSION read failed: %d %v", st, err)
			}
		}
	})

	b.Run("LINEARIZABLE", func(b *testing.B) {
		for i := 0; i < b.N; i++ {
			rCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
			_, st, err := h.cl.ReadV2Once(rCtx, leaderURL, readsvc.ModeLinearizable, nil, nil, false, 2000, keys)
			cancel()
			if err != nil || st != http.StatusOK {
				b.Fatalf("LINEARIZABLE read failed: %d %v", st, err)
			}
		}
	})
}
