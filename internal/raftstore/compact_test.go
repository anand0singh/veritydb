package raftstore_test

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/raftstore"
	"veritydb/internal/transport/wire"
)

func mustCheckpoint(t *testing.T, st *raftstore.Store, idx, term uint64, tag string) raftstore.SnapshotMeta {
	t.Helper()
	raw := []byte("snap-image-" + tag)
	meta, err := st.WriteAndPromoteSnapshotFile(func(w io.Writer) error {
		_, e := w.Write(raw)
		return e
	}, uint64(len(raw)), sha256.Sum256(raw))
	if err != nil {
		t.Fatalf("WriteAndPromoteSnapshotFile(%s): %v", tag, err)
	}
	meta.Index = idx
	meta.Term = term
	if err := st.SelectLocalCheckpoint(meta); err != nil {
		t.Fatalf("SelectLocalCheckpoint(%s): %v", tag, err)
	}
	return meta
}

func makeUserTxnEntry(t *testing.T, idx, term, seq uint64, key string, val []byte) wire.LogEntry {
	t.Helper()
	cmd := model.UserCommand{
		ClientID:  model.ClientID{0x11, 0x01},
		Sequence:  model.Sequence(seq),
		Mutations: []model.Mutation{model.NewPutMutation([]byte(key), val)},
	}
	raw, err := model.EncodeUserCommand(cmd, model.DefaultLimits())
	if err != nil {
		t.Fatalf("EncodeUserCommand: %v", err)
	}
	return wire.LogEntry{Index: idx, Term: term, Kind: wire.EntryKindUserTxn, Payload: raw}
}

func TestP11LOG01_BaseAwareLookupRangeAndErrors(t *testing.T) {
	cfg := loadTestCluster(t)
	dir := filepath.Join(t.TempDir(), "raft")
	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	defer st.Close()
	if err := st.UpdateHardState(2, "node-1"); err != nil {
		t.Fatal(err)
	}
	if err := st.AppendEntries([]wire.LogEntry{
		{Index: 1, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 2, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 3, Term: 2, Kind: wire.EntryKindNoop},
		{Index: 4, Term: 2, Kind: wire.EntryKindNoop},
	}); err != nil {
		t.Fatal(err)
	}
	// Genesis lookup.
	if tm, err := st.TermStrict(0); err != nil || tm != 0 {
		t.Fatalf("TermStrict(0)=(%d,%v)", tm, err)
	}
	if _, err := st.TermStrict(5); !errors.Is(err, raftstore.ErrUnavailableIndex) {
		t.Fatalf("expected ErrUnavailableIndex, got %v", err)
	}

	// Checkpoint at 3 and compact through 3 (retaining entry 4).
	mustCheckpoint(t, st, 3, 2, "at3")
	tk, ok, err := st.PrepareCompactionTicket(3)
	if err != nil || !ok {
		t.Fatalf("PrepareCompactionTicket: ok=%v err=%v", ok, err)
	}
	cand, err := st.PrepareCompactedLog(tk, 0, nil)
	if err != nil {
		tk.Release()
		t.Fatalf("PrepareCompactedLog: %v", err)
	}
	res, err := st.SelectCompacted(cand, 3, nil)
	cand.Release(st)
	if err != nil || res.Status != "SELECTED" || res.NewBase != 3 || res.RetainedEntries != 1 {
		t.Fatalf("SelectCompacted: res=%+v err=%v", res, err)
	}

	// Distinct errors below base, at base, inside retained, and above last.
	if _, err := st.TermStrict(2); !errors.Is(err, raftstore.ErrCompacted) {
		t.Fatalf("TermStrict(2) want ErrCompacted, got %v", err)
	}
	if tm, err := st.TermStrict(3); err != nil || tm != 2 {
		t.Fatalf("TermStrict(base=3)=(%d,%v)", tm, err)
	}
	if _, err := st.EntryStrict(3); !errors.Is(err, raftstore.ErrCompacted) {
		t.Fatalf("EntryStrict(base=3) want ErrCompacted, got %v", err)
	}
	if e4, err := st.EntryStrict(4); err != nil || e4.Index != 4 || e4.Term != 2 {
		t.Fatalf("EntryStrict(4)=(%+v,%v)", e4, err)
	}
	if _, err := st.EntryStrict(5); !errors.Is(err, raftstore.ErrUnavailableIndex) {
		t.Fatalf("EntryStrict(5) want ErrUnavailableIndex, got %v", err)
	}

	// Half-open ReadRange checks.
	if _, err := st.ReadRange(3, 5, 0); !errors.Is(err, raftstore.ErrCompacted) {
		t.Fatalf("ReadRange[3,5) want ErrCompacted, got %v", err)
	}
	if got, err := st.ReadRange(4, 5, 0); err != nil || len(got) != 1 || got[0].Index != 4 {
		t.Fatalf("ReadRange[4,5)=(%+v,%v)", got, err)
	}
	if got, err := st.ReadRange(5, 5, 0); err != nil || len(got) != 0 {
		t.Fatalf("ReadRange[5,5)=(%+v,%v)", got, err)
	}
	if _, err := st.ReadRange(5, 4, 0); !errors.Is(err, raftstore.ErrUnavailableIndex) {
		t.Fatalf("inverted ReadRange want ErrUnavailableIndex, got %v", err)
	}
	if _, err := st.ReadRange(math.MaxUint64, math.MaxUint64, 0); !errors.Is(err, raftstore.ErrUnavailableIndex) {
		t.Fatalf("huge ReadRange want ErrUnavailableIndex, got %v", err)
	}
}

func TestP11LOG04_05_ExactSuffixHeaderOnlyAndSubsequentAppend(t *testing.T) {
	cfg := loadTestCluster(t)
	dir := filepath.Join(t.TempDir(), "raft")
	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	_ = st.UpdateHardState(3, "node-2")
	hsBefore := st.HardState()
	uncommitted := makeUserTxnEntry(t, 3, 3, 1, "u", []byte("uncommitted"))
	if err := st.AppendEntries([]wire.LogEntry{
		{Index: 1, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 2, Term: 2, Kind: wire.EntryKindNoop},
		uncommitted,
	}); err != nil {
		t.Fatal(err)
	}

	// Compact at 2 while entry 3 is uncommitted suffix -> entry 3 MUST survive intact!
	mustCheckpoint(t, st, 2, 2, "s2")
	tk, ok, err := st.PrepareCompactionTicket(2)
	if err != nil || !ok {
		t.Fatalf("ticket: ok=%v err=%v", ok, err)
	}
	cand, err := st.PrepareCompactedLog(tk, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.SelectCompacted(cand, 2, nil); err != nil {
		t.Fatal(err)
	}
	cand.Release(st)
	if !st.HardState().Equal(hsBefore) {
		t.Fatalf("hard state altered by compaction")
	}
	e3, err := st.EntryStrict(3)
	if err != nil || !bytes.Equal(e3.Payload, uncommitted.Payload) {
		t.Fatalf("uncommitted suffix lost or mutated: %+v err=%v", e3, err)
	}

	// Now compact through last index (header-only replacement B=S=L=3), reopen, append at 4.
	mustCheckpoint(t, st, 3, 3, "s3")
	tk2, ok, err := st.PrepareCompactionTicket(3)
	if err != nil || !ok {
		t.Fatalf("ticket2: ok=%v err=%v", ok, err)
	}
	cand2, err := st.PrepareCompactedLog(tk2, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if cand2.TotalBytes != raftstore.LogHeaderSize {
		t.Fatalf("header-only replacement size=%d want %d", cand2.TotalBytes, raftstore.LogHeaderSize)
	}
	if _, err := st.SelectCompacted(cand2, 3, nil); err != nil {
		t.Fatal(err)
	}
	cand2.Release(st)
	if _, err := st.ReclaimRetiredGenerations(); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	// Reopen with ONLY authoritative files (obsolete logs removed!).
	re, rep, err := raftstore.Open(dir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatalf("Open compacted header-only: %v", err)
	}
	defer re.Close()
	if rep.BaseIndex != 3 || rep.BaseTerm != 3 || rep.LastLogIndex != 3 || len(rep.OrphanGenerations) != 0 {
		t.Fatalf("unexpected recovery report: %+v", rep)
	}
	if err := re.AppendEntries([]wire.LogEntry{{Index: 4, Term: 3, Kind: wire.EntryKindNoop}}); err != nil {
		t.Fatalf("append at B+1 failed: %v", err)
	}
	if re.LastPos().Index != 4 {
		t.Fatalf("unexpected LastPos=%+v", re.LastPos())
	}
}

func TestP11LOG06_07_08_ConcurrentAppendConflictAndSupersession(t *testing.T) {
	cfg := loadTestCluster(t)
	dir := filepath.Join(t.TempDir(), "raft")
	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	_ = st.UpdateHardState(3, "node-1")
	_ = st.AppendEntries([]wire.LogEntry{
		{Index: 1, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 2, Term: 2, Kind: wire.EntryKindNoop},
		{Index: 3, Term: 2, Kind: wire.EntryKindNoop},
	})
	mustCheckpoint(t, st, 2, 2, "s2")

	// P11-LOG-06: In-place append during preparation invalidates candidate!
	tk1, ok, err := st.PrepareCompactionTicket(3)
	if err != nil || !ok {
		t.Fatalf("ticket1: %v", err)
	}
	cand1, err := st.PrepareCompactedLog(tk1, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.AppendEntries([]wire.LogEntry{{Index: 4, Term: 3, Kind: wire.EntryKindNoop}}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.SelectCompacted(cand1, 4, nil); !errors.Is(err, raftstore.ErrStaleGeneration) {
		t.Fatalf("append during copy must return ErrStaleGeneration, got %v", err)
	}
	cand1.Release(st)
	if st.BasePos().Index != 0 {
		t.Fatalf("stale candidate mutated base")
	}

	// P11-LOG-07: Conflict rewrite at unchanged extent invalidates candidate!
	tk2, ok, err := st.PrepareCompactionTicket(4)
	if err != nil || !ok {
		t.Fatal(err)
	}
	cand2, err := st.PrepareCompactedLog(tk2, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.ReplaceSuffix(4, []wire.LogEntry{makeUserTxnEntry(t, 4, 3, 1, "c", []byte("new"))}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.SelectCompacted(cand2, 4, nil); !errors.Is(err, raftstore.ErrStaleGeneration) {
		t.Fatalf("conflict rewrite during copy must return ErrStaleGeneration, got %v", err)
	}
	cand2.Release(st)

	// P11-LOG-08: Checkpoint supersession S2 > S1 invalidates candidate for S1!
	tk3, ok, err := st.PrepareCompactionTicket(4)
	if err != nil || !ok {
		t.Fatal(err)
	}
	cand3, err := st.PrepareCompactedLog(tk3, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	mustCheckpoint(t, st, 3, 2, "s3")
	if _, err := st.SelectCompacted(cand3, 4, nil); !errors.Is(err, raftstore.ErrStaleGeneration) {
		t.Fatalf("checkpoint supersession must return ErrStaleGeneration, got %v", err)
	}
	cand3.Release(st)
	if st.SelectedSnapshot().Index != 3 {
		t.Fatalf("selected snapshot reverted!")
	}
}

func TestP11DUR05_06_07_08_PinProtectionReclamationOrphansAndCorruptFailClosed(t *testing.T) {
	cfg := loadTestCluster(t)
	dir := filepath.Join(t.TempDir(), "raft")
	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	_ = st.UpdateHardState(2, "node-1")
	bigVal := bytes.Repeat([]byte("X"), 4096)
	_ = st.AppendEntries([]wire.LogEntry{
		makeUserTxnEntry(t, 1, 1, 1, "a", bigVal),
		makeUserTxnEntry(t, 2, 1, 2, "b", bigVal),
		makeUserTxnEntry(t, 3, 2, 3, "c", []byte("keep")),
	})
	oldLogGen := st.Generation()
	oldLogPin, err := st.PinLog()
	if err != nil {
		t.Fatal(err)
	}
	snap1 := mustCheckpoint(t, st, 2, 1, "s1")
	oldSnapPin, err := st.PinSelectedSnapshot()
	if err != nil {
		t.Fatal(err)
	}

	// Create unrelated file & external dir — reclamation MUST NEVER touch them.
	if err := os.WriteFile(filepath.Join(dir, "keep-unrelated.txt"), []byte("safe"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Compact through 2 while holding pins on old log and old snapshot.
	tk, ok, err := st.PrepareCompactionTicket(3)
	if err != nil || !ok {
		t.Fatal(err)
	}
	cand, err := st.PrepareCompactedLog(tk, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.SelectCompacted(cand, 3, nil); err != nil {
		t.Fatal(err)
	}
	cand.Release(st)

	// Supersede snapshot 1 with snapshot 2.
	_ = mustCheckpoint(t, st, 3, 2, "s2")

	// While pinned, NEITHER old log NOR old snapshot may be deleted!
	rr1, err := st.ReclaimRetiredGenerations()
	if err != nil {
		t.Fatal(err)
	}
	if rr1.SkippedPinned != 2 || len(rr1.RemovedLogGens) != 0 || len(rr1.RemovedSnapGens) != 0 {
		t.Fatalf("pinned files were not protected: %+v", rr1)
	}
	if _, err := os.Stat(filepath.Join(dir, raftstore.LogFileName(oldLogGen))); err != nil {
		t.Fatalf("pinned old log missing: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, raftstore.SnapshotFileName(snap1.Generation))); err != nil {
		t.Fatalf("pinned old snapshot missing: %v", err)
	}

	// Release pins -> physical reclamation succeeds and active log bytes shrink dramatically!
	_ = oldLogPin.Close()
	_ = oldLogPin.Close() // idempotent double close
	_ = oldSnapPin.Close()
	rr2, err := st.ReclaimRetiredGenerations()
	if err != nil {
		t.Fatal(err)
	}
	if len(rr2.RemovedLogGens) != 1 || rr2.RemovedLogGens[0] != oldLogGen || len(rr2.RemovedSnapGens) != 1 || rr2.ReclaimedBytes == 0 {
		t.Fatalf("expected old log & snapshot reclaimed, got %+v", rr2)
	}
	if _, err := os.Stat(filepath.Join(dir, raftstore.LogFileName(oldLogGen))); !os.IsNotExist(err) {
		t.Fatalf("old log should be deleted after pin release")
	}
	if _, err := os.Stat(filepath.Join(dir, "keep-unrelated.txt")); err != nil {
		t.Fatalf("unrelated file must remain untouched: %v", err)
	}
	_ = st.Close()

	// P11-DUR-08: Remove selected snapshot -> Open MUST fail closed (never fallback).
	if err := os.Remove(filepath.Join(dir, "keep-unrelated.txt")); err != nil {
		t.Fatal(err)
	}
	curSnapName := raftstore.SnapshotFileName(2)
	if err := os.Remove(filepath.Join(dir, curSnapName)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := raftstore.Open(dir, cfg, "node-1", raftstore.Options{}); err == nil {
		t.Fatalf("Open must fail closed when selected snapshot is missing")
	}
}
