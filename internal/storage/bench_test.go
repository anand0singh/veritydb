package storage_test

import (
	"bytes"
	"fmt"
	"io"
	"path/filepath"
	"testing"

	"veritydb/internal/storage"
	"veritydb/internal/storage/journal"
	"veritydb/internal/storage/mvcc"
)

func buildChainRoot(t testing.TB, distinctKeys, historyPerKey int) *mvcc.Root {
	t.Helper()
	b := mvcc.NewBuilder()
	var idx uint64
	val := bytes.Repeat([]byte("v"), 64)
	for h := 0; h < historyPerKey; h++ {
		for k := 0; k < distinctKeys; k++ {
			idx++
			key := []byte(fmt.Sprintf("k-%06d", k))
			if err := b.ApplyPut(idx, key, val); err != nil {
				t.Fatal(err)
			}
		}
	}
	r, err := b.Freeze()
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// BenchmarkLocalStoreDurablePut measures synchronous per-write Put with real OS
// Sync() enabled on a disposable directory (distinct from pure CPU/memory MVCC benchmarks).
func BenchmarkLocalStoreDurablePut(b *testing.B) {
	dir := filepath.Join(b.TempDir(), "bench-put")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		b.Fatal(err)
	}
	defer s.Close()

	val := make([]byte, 128)
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k := []byte(fmt.Sprintf("k-%06d", i%100))
		if _, err := s.Put(k, val); err != nil {
			b.Fatal(err)
		}
	}
	b.StopTimer()
}

// Pure CPU/memory MVCC lookup benchmarks (no disk Sync).
func BenchmarkMVCCLookupPure(b *testing.B) {
	for _, tc := range []struct {
		name      string
		keys      int
		histLen   int
		queryMode string
	}{
		{"short_hist_1_latest", 100, 1, "latest"},
		{"med_hist_100_mid", 100, 100, "mid"},
		{"long_hist_1000_mid", 10, 1000, "mid"},
		{"absent_gap_1000", 10, 1000, "absent"},
	} {
		b.Run(tc.name, func(b *testing.B) {
			root := buildChainRoot(b, tc.keys, tc.histLen)
			queryVer := root.Version()
			targetKey := []byte("k-000005")
			switch tc.queryMode {
			case "mid":
				queryVer = root.Version() / 2
			case "absent":
				targetKey = []byte("never-mutated")
				queryVer = root.Version() / 2
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := root.LookupAt(queryVer, targetKey); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Pure CPU/memory GetMany across batch sizes on an open store (in-memory ReadView).
func BenchmarkMVCCGetManyPure(b *testing.B) {
	for _, batchSize := range []int{1, 16, 64, 256} {
		b.Run(fmt.Sprintf("batch_%d", batchSize), func(b *testing.B) {
			dir := filepath.Join(b.TempDir(), fmt.Sprintf("gm-%d", batchSize))
			s, err := storage.CreateLocal(dir, storage.LocalOptions{})
			if err != nil {
				b.Fatal(err)
			}
			defer s.Close()
			val := bytes.Repeat([]byte("x"), 64)
			for i := 0; i < 256; i++ {
				if _, err := s.Put([]byte(fmt.Sprintf("k-%03d", i)), val); err != nil {
					b.Fatal(err)
				}
			}
			keys := make([][]byte, batchSize)
			for i := range keys {
				keys[i] = []byte(fmt.Sprintf("k-%03d", i))
			}
			rv, err := s.AcquireLatest()
			if err != nil {
				b.Fatal(err)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := rv.GetMany(keys); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Pure CPU/memory COW transition cost: distinct keys map cloning vs hot-key history cloning.
func BenchmarkMVCCPureTransitions(b *testing.B) {
	b.Run("distinct_keys_100_cow", func(b *testing.B) {
		baseRoot := buildChainRoot(b, 100, 1)
		b.ReportAllocs()
		b.ResetTimer()
		r := baseRoot
		for i := 0; i < b.N; i++ {
			nextV := r.Version() + 1
			var err error
			r, err = r.ApplyPut(nextV, []byte(fmt.Sprintf("k-%06d", i%100)), []byte("payload"))
			if err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("hot_key_1000_cow", func(b *testing.B) {
		baseRoot := buildChainRoot(b, 1, 1000)
		key := []byte("k-000000")
		val := []byte("hot")
		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := baseRoot.ApplyPut(baseRoot.Version()+1, key, val); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("absent_delete_shared_map", func(b *testing.B) {
		baseRoot := buildChainRoot(b, 1000, 1)
		key := []byte("never-mutated")
		b.ReportAllocs()
		b.ResetTimer()
		r := baseRoot
		for i := 0; i < b.N; i++ {
			var err error
			r, err = r.ApplyDelete(r.Version()+1, key)
			if err != nil {
				b.Fatal(err)
			}
		}
	})
}

// Recovery and diagnostic export benchmarks on bounded real-disk journals (500 records over 50 keys).
func BenchmarkMVCCReplayAndExport(b *testing.B) {
	dir := filepath.Join(b.TempDir(), "bench-replay-exp")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		b.Fatal(err)
	}
	val := bytes.Repeat([]byte("r"), 64)
	for i := 0; i < 500; i++ {
		k := []byte(fmt.Sprintf("k-%03d", i%50))
		if i%10 == 9 {
			if _, err := s.Delete(k); err != nil {
				b.Fatal(err)
			}
		} else if _, err := s.Put(k, val); err != nil {
			b.Fatal(err)
		}
	}

	b.Run("export_vdb_diag_01", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := s.ExportCurrent(); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("export_vdb_history_01_mem", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := s.ExportHistory(); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("export_vdb_history_01_stream", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, err := s.ExportHistoryTo(io.Discard); err != nil {
				b.Fatal(err)
			}
		}
	})
	_ = s.Close()

	b.Run("open_local_replay_500", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			sr, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
			if err != nil || rep.AppliedIndex != 500 {
				b.Fatalf("OpenLocal: rep=%+v err=%v", rep, err)
			}
			_ = sr.Close()
		}
	})
	_ = journal.HeaderSize
}
