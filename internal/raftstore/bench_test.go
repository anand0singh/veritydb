package raftstore_test

import (
	"fmt"
	"path/filepath"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/raftstore"
	"veritydb/internal/testkit"
	"veritydb/internal/transport/wire"
)

func BenchmarkRaftStoreAppendSyncOSFS(b *testing.B) {
	cfg := loadTestCluster(b)
	dir := filepath.Join(b.TempDir(), "bench-append")
	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	if err := st.UpdateHardState(1, "node-1"); err != nil {
		b.Fatal(err)
	}
	cmd := makeUserPayload(b, cfg.Limits, 1, []byte("bench-k"), make([]byte, 256))
	b.ResetTimer()
	for i := 1; i <= b.N; i++ {
		if err := st.AppendEntries([]wire.LogEntry{{
			Index:   uint64(i),
			Term:    1,
			Kind:    wire.EntryKindUserTxn,
			Payload: cmd,
		}}); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRaftStoreReplaceSuffixScaling(b *testing.B) {
	cfg := loadTestCluster(b)
	for _, retainedCount := range []int{10, 500} {
		b.Run(fmt.Sprintf("retained=%d", retainedCount), func(b *testing.B) {
			mfs := testkit.NewModeledFS()
			root := filepath.Join(string(filepath.Separator)+"sim", "benchrep")
			mfs.SeedRootDir(filepath.Join(string(filepath.Separator) + "sim"))
			mfs.SeedRootDir(root)
			dir := filepath.Join(root, "node-1")

			st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{FS: mfs})
			if err != nil {
				b.Fatal(err)
			}
			defer func() { _ = st.Close() }()
			_ = st.UpdateHardState(uint64(b.N+10), "node-1")
			seed := make([]wire.LogEntry, 0, retainedCount)
			for i := 1; i <= retainedCount; i++ {
				seed = append(seed, wire.LogEntry{
					Index:   uint64(i),
					Term:    1,
					Kind:    wire.EntryKindUserTxn,
					Payload: makeUserPayload(b, cfg.Limits, uint64(i), []byte("k"), []byte("payload")),
				})
			}
			if err := st.AppendEntries(seed); err != nil {
				b.Fatal(err)
			}
			repEntry := wire.LogEntry{Index: uint64(retainedCount), Term: 2, Kind: wire.EntryKindNoop}
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				repEntry.Term = uint64(i + 2)
				if err := st.ReplaceSuffix(uint64(retainedCount), []wire.LogEntry{repEntry}); err != nil {
					b.Fatal(err)
				}
				if i%16 == 0 {
					_, _ = st.RemoveUnreferencedGenerations()
				}
			}
		})
	}
	_ = model.DefaultLimits
}
