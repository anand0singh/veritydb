package storage_test

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/internal/storage/journal"
	"veritydb/internal/transaction"
)

// Pure transaction Prepare microbenchmarks (zero WAL I/O).
func BenchmarkTxnPreparePure(b *testing.B) {
	limits := model.DefaultLimits()
	cid := model.ClientID{0xaa, 0xbb, 1}
	root := buildChainRoot(b, 500, 1)

	for _, batchSize := range []int{1, 2, 8, 32, 128} {
		b.Run(fmt.Sprintf("ok_muts_%d", batchSize), func(b *testing.B) {
			muts := make([]model.Mutation, batchSize)
			for i := 0; i < batchSize; i++ {
				muts[i] = model.NewPutMutation([]byte(fmt.Sprintf("txk-%03d", i)), []byte("bench-val-payload"))
			}
			cmd := model.UserCommand{
				ClientID:   cid,
				Sequence:   1,
				Assertions: []model.Assertion{model.NewAssertExists([]byte("k-000001"))},
				Mutations:  muts,
			}
			next := root.Version() + 1
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				prep, err := transaction.Prepare(root, next, cmd, limits)
				if err != nil || prep.Result.Code != model.ResultOK {
					b.Fatalf("Prepare failed: (%+v, %v)", prep, err)
				}
			}
		})
	}

	b.Run("assertion_failed", func(b *testing.B) {
		cmd := model.UserCommand{
			ClientID:   cid,
			Sequence:   2,
			Assertions: []model.Assertion{model.NewAssertAbsent([]byte("k-000001"))},
			Mutations:  []model.Mutation{model.NewPutMutation([]byte("txk-fail"), []byte("x"))},
		}
		next := root.Version() + 1
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			prep, err := transaction.Prepare(root, next, cmd, limits)
			if err != nil || prep.Result.Code != model.ResultAssertionFailed {
				b.Fatalf("unexpected Prepare result: (%+v, %v)", prep, err)
			}
		}
	})
}

// Synchronous durable transaction execution (real OS WAL WriteAll + Sync() enabled!).
func BenchmarkLocalStoreDurableTxn(b *testing.B) {
	limits := model.DefaultLimits()
	cid := model.ClientID{0x11, 0x22, 1}

	for _, batchSize := range []int{1, 2, 8, 32, 128} {
		b.Run(fmt.Sprintf("durable_sync_muts_%d", batchSize), func(b *testing.B) {
			dir := filepath.Join(b.TempDir(), fmt.Sprintf("tx-%d", batchSize))
			s, err := storage.CreateLocal(dir, storage.LocalOptions{})
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			muts := make([]model.Mutation, batchSize)
			for i := 0; i < batchSize; i++ {
				muts[i] = model.NewPutMutation([]byte(fmt.Sprintf("b-%03d", i)), []byte("payload-64-bytes-benchmarking"))
			}
			cmd := model.UserCommand{ClientID: cid, Sequence: 1, Mutations: muts}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				cmd.Sequence = model.Sequence(i + 1)
				res, exErr := s.Execute(context.Background(), cmd)
				if exErr != nil || res.Code != model.ResultOK {
					b.Fatalf("Execute failed: (%+v, %v)", res, exErr)
				}
			}
			b.StopTimer()
		})
	}

	b.Run("durable_sync_rejected_assertion", func(b *testing.B) {
		dir := filepath.Join(b.TempDir(), "tx-rej")
		s, err := storage.CreateLocal(dir, storage.LocalOptions{})
		if err != nil {
			b.Fatal(err)
		}
		defer s.Close()
		cmd := model.UserCommand{
			ClientID:   cid,
			Sequence:   1,
			Assertions: []model.Assertion{model.NewAssertExists([]byte("missing"))},
			Mutations:  []model.Mutation{model.NewPutMutation([]byte("x"), []byte("1"))},
		}
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			cmd.Sequence = model.Sequence(i + 1)
			res, exErr := s.Execute(context.Background(), cmd)
			if exErr != nil || res.Code != model.ResultAssertionFailed {
				b.Fatalf("Execute failed: (%+v, %v)", res, exErr)
			}
		}
		b.StopTimer()
	})
	_ = limits
}

// Measures concurrent GetManyLatest throughput while durable transactions commit in parallel.
func BenchmarkGetManyUnderTxnLoad(b *testing.B) {
	dir := filepath.Join(b.TempDir(), "read-under-tx")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()
	_, _ = s.Put([]byte("acct/A"), model.EncodeInt64(1000000))
	_, _ = s.Put([]byte("acct/B"), model.EncodeInt64(1000000))

	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		cid := model.ClientID{0x55}
		for seq := uint64(1); ; seq++ {
			select {
			case <-done:
				return
			default:
			}
			cmd, _ := model.NewTransferCommand(cid, model.Sequence(seq), []byte("acct/A"), []byte("acct/B"), 1, model.DefaultLimits())
			_, _ = s.Execute(context.Background(), cmd)
		}
	}()

	keys := [][]byte{[]byte("acct/A"), []byte("acct/B")}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := s.GetManyLatest(keys); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
	close(done)
	wg.Wait()
}

// Measures OpenLocal replay throughput over a mixed primitive + transaction WAL, plus v1 -> v2 upgrade.
func BenchmarkMixedReplayAndUpgrade(b *testing.B) {
	dir := filepath.Join(b.TempDir(), "mixed-open")
	s, _ := storage.CreateLocal(dir, storage.LocalOptions{})
	_, _ = s.Put([]byte("acct/A"), model.EncodeInt64(100000))
	_, _ = s.Put([]byte("acct/B"), model.EncodeInt64(100000))
	cid := model.ClientID{0x77}
	for i := 1; i <= 100; i++ {
		cmd, _ := model.NewTransferCommand(cid, model.Sequence(i), []byte("acct/A"), []byte("acct/B"), 1, model.DefaultLimits())
		if _, err := s.Execute(context.Background(), cmd); err != nil {
			b.Fatal(err)
		}
	}
	_ = s.Close()

	b.Run("mixed_replay_102_records", func(b *testing.B) {
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			rs, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
			if err != nil {
				b.Fatal(err)
			}
			_ = rs.Close()
		}
	})

	// Benchmark explicit v1 -> v2 upgrade of a 100-record v1 store
	srcV1Dir := filepath.Join(b.TempDir(), "v1-src")
	sv1, _ := storage.CreateLocal(srcV1Dir, storage.LocalOptions{FormatVersion: journal.FormatVersion1})
	for i := 0; i < 100; i++ {
		_, _ = sv1.Put([]byte(fmt.Sprintf("k-%03d", i)), []byte("legacy-v1-record-payload"))
	}
	_ = sv1.Close()
	srcV1Bytes, _ := os.ReadFile(filepath.Join(srcV1Dir, "local.wal"))

	b.Run("upgrade_v1_100_records", func(b *testing.B) {
		upDir := filepath.Join(b.TempDir(), "up-reuse")
		_ = os.MkdirAll(upDir, 0o700)
		_ = os.WriteFile(filepath.Join(upDir, "LOCK"), nil, 0o600)
		walPath := filepath.Join(upDir, "local.wal")
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			b.StopTimer()
			if err := os.WriteFile(walPath, srcV1Bytes, 0o600); err != nil {
				b.Fatal(err)
			}
			b.StartTimer()

			if _, err := storage.UpgradeLocal(upDir, storage.UpgradeOptions{}); err != nil {
				b.Fatal(err)
			}
		}
	})
}
