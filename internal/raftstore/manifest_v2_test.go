package raftstore_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"io"
	"os"
	"path/filepath"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/raftstore"
	"veritydb/internal/transport/wire"
)

func TestP10DUR_ManifestV2ExactFormatAndValidation(t *testing.T) {
	var idDig [32]byte
	idDig[0] = 0xAB
	idDig[31] = 0xCD
	snapBytes := []byte("synthetic-snapshot-payload-v1")
	snapSum := sha256.Sum256(snapBytes)

	m := raftstore.Manifest{
		Version:            raftstore.ManifestV2Version,
		IdentityDigest:     idDig,
		SelectedGeneration: 7,
		BaseIndex:          10,
		BaseTerm:           3,
		Snapshot: raftstore.SnapshotMeta{
			Generation: 2,
			Index:      10,
			Term:       3,
			Length:     uint64(len(snapBytes)),
			SHA256:     snapSum,
		},
	}
	raw, err := raftstore.EncodeManifestV2(m)
	if err != nil {
		t.Fatalf("EncodeManifestV2: %v", err)
	}
	if len(raw) != raftstore.ManifestV2Size {
		t.Fatalf("len=%d want %d", len(raw), raftstore.ManifestV2Size)
	}
	if string(raw[0:8]) != "VDBRMF02" {
		t.Fatalf("magic=%q", string(raw[0:8]))
	}
	if binary.BigEndian.Uint16(raw[8:10]) != 2 {
		t.Fatalf("version mismatch")
	}
	if binary.BigEndian.Uint64(raw[68:76]) != 2 || binary.BigEndian.Uint64(raw[76:84]) != 10 {
		t.Fatalf("snapshot offset mismatch")
	}
	got, err := raftstore.DecodeManifestAny(raw, idDig)
	if err != nil {
		t.Fatalf("DecodeManifestAny: %v", err)
	}
	if got.Snapshot != m.Snapshot || got.BaseIndex != 10 || got.BaseTerm != 3 || got.SelectedGeneration != 7 {
		t.Fatalf("round-trip mismatch: got=%+v want=%+v", got, m)
	}

	// Corrupt byte fails CRC.
	bad := bytes.Clone(raw)
	bad[100] ^= 0x01
	if _, err := raftstore.DecodeManifestAny(bad, idDig); err == nil {
		t.Fatalf("expected CRC failure")
	}

	// Wrong identity digest rejected.
	var wrongID [32]byte
	wrongID[0] = 0x11
	if _, err := raftstore.DecodeManifestAny(raw, wrongID); err == nil {
		t.Fatalf("expected identity digest mismatch")
	}

	// Nonzero base without snapshot rejected.
	noSnap := m
	noSnap.Snapshot = raftstore.SnapshotMeta{}
	if _, err := raftstore.EncodeManifestV2(noSnap); err == nil {
		t.Fatalf("expected rejection of nonzero base without snapshot")
	}

	// Base exceeding snapshot index rejected.
	badBase := m
	badBase.BaseIndex = 11
	if _, err := raftstore.EncodeManifestV2(badBase); err == nil {
		t.Fatalf("expected rejection of base > snapshot index")
	}

	// Snapshot filename parser checks.
	if g, ok := raftstore.ParseSnapshotFileName(raftstore.SnapshotFileName(42)); !ok || g != 42 {
		t.Fatalf("ParseSnapshotFileName roundtrip failed: (%d,%v)", g, ok)
	}
	for _, invalid := range []string{
		"raft-snapshot-00000000000000000000.bin",
		"raft-snapshot-1.bin",
		"raft-snapshot-0000000000000000000a.bin",
		"raft-snapshot-00000000000000000001.tmp",
	} {
		if _, ok := raftstore.ParseSnapshotFileName(invalid); ok {
			t.Fatalf("accepted invalid snapshot filename %q", invalid)
		}
	}
}

func TestP10DUR_LocalCheckpointPreservesLogAndUpgradesManifest(t *testing.T) {
	cfg := loadTestCluster(t)
	dir := filepath.Join(t.TempDir(), "raft")
	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	if err := st.UpdateHardState(2, "node-1"); err != nil {
		t.Fatalf("UpdateHardState: %v", err)
	}
	entries := []wire.LogEntry{
		{Index: 1, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 2, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 3, Term: 2, Kind: wire.EntryKindNoop},
		{Index: 4, Term: 2, Kind: wire.EntryKindNoop},
	}
	if err := st.AppendEntries(entries); err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	genBefore := st.Generation()

	snapBytes := []byte("checkpoint-at-3-bytes")
	sum := sha256.Sum256(snapBytes)
	meta, err := st.WriteAndPromoteSnapshotFile(func(w io.Writer) error {
		_, err := w.Write(snapBytes)
		return err
	}, uint64(len(snapBytes)), sum)
	if err != nil {
		t.Fatalf("WriteAndPromoteSnapshotFile: %v", err)
	}
	meta.Index = 3
	meta.Term = 2
	if err := st.SelectLocalCheckpoint(meta); err != nil {
		t.Fatalf("SelectLocalCheckpoint: %v", err)
	}
	if st.BasePos().Index != 0 || st.Generation() != genBefore {
		t.Fatalf("local checkpoint must not advance base or log generation: base=%+v gen=%d want=%d", st.BasePos(), st.Generation(), genBefore)
	}
	// ReplaceSuffix must protect selected snapshot boundary.
	if err := st.ReplaceSuffix(3, []wire.LogEntry{{Index: 3, Term: 2, Kind: wire.EntryKindNoop}}); err == nil {
		t.Fatalf("ReplaceSuffix at selected snapshot index must fail")
	}
	// ReplaceSuffix strictly above snapshot succeeds and preserves Snapshot metadata.
	if err := st.ReplaceSuffix(4, []wire.LogEntry{{Index: 4, Term: 2, Kind: wire.EntryKindNoop}}); err != nil {
		t.Fatalf("ReplaceSuffix above snapshot failed: %v", err)
	}
	if st.SelectedSnapshot() != meta {
		t.Fatalf("ReplaceSuffix lost selected snapshot metadata: got=%+v want=%+v", st.SelectedSnapshot(), meta)
	}
	// Backward checkpoint refused.
	badBack := meta
	badBack.Index = 2
	badBack.Term = 1
	if err := st.SelectLocalCheckpoint(badBack); err == nil {
		t.Fatalf("expected backward local checkpoint refusal")
	}
	_ = st.Close()

	// Reopen validates VDBRMF02 + snapshot digest + retained entries 1..4 intact.
	st2, rep, err := raftstore.Open(dir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatalf("Open after local checkpoint: %v", err)
	}
	defer st2.Close()
	if rep.BaseIndex != 0 || rep.SnapshotIndex != 3 || rep.SnapshotTerm != 2 || rep.LastLogIndex != 4 {
		t.Fatalf("unexpected recovery report: %+v", rep)
	}
	for idx := uint64(1); idx <= 4; idx++ {
		if _, ok := st2.EntryAt(idx); !ok {
			t.Fatalf("entry %d missing after local checkpoint (no compaction allowed in Phase 10)", idx)
		}
	}
	if st2.SelectedSnapshot() != meta {
		t.Fatalf("reopened snapshot mismatch")
	}
	// Corrupt selected snapshot file -> Open & Verify must fail closed.
	_ = st2.Close()
	snapPath := filepath.Join(dir, raftstore.SnapshotFileName(meta.Generation))
	corrupt := bytes.Clone(snapBytes)
	corrupt[0] ^= 0xFF
	if err := os.WriteFile(snapPath, corrupt, 0o600); err != nil {
		t.Fatalf("WriteFile corrupt: %v", err)
	}
	if _, _, err := raftstore.Open(dir, cfg, "node-1", raftstore.Options{}); err == nil {
		t.Fatalf("Open must fail closed on corrupt selected snapshot")
	}
	if vr, err := raftstore.Verify(dir, cfg, "node-1", raftstore.Options{}); err == nil || vr.Valid {
		t.Fatalf("Verify must fail closed on corrupt selected snapshot")
	}
}

func TestP10DUR_InstallSnapshotPairSuffixAndRetainedFiles(t *testing.T) {
	cfg := loadTestCluster(t)

	// Subcase A: Matching suffix retained, old log file physically retained, hard state untouched.
	dirA := filepath.Join(t.TempDir(), "match")
	stA, err := raftstore.Init(dirA, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatalf("Init A: %v", err)
	}
	_ = stA.UpdateHardState(3, "node-2")
	_ = stA.AppendEntries([]wire.LogEntry{
		{Index: 1, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 2, Term: 2, Kind: wire.EntryKindNoop},
		{Index: 3, Term: 2, Kind: wire.EntryKindNoop},
		{Index: 4, Term: 3, Kind: wire.EntryKindNoop},
	})
	oldGen := stA.Generation()
	hsBefore := stA.HardState()
	sb := []byte("remote-snap-at-2-term-2")
	meta, err := stA.WriteAndPromoteSnapshotFile(func(w io.Writer) error {
		_, e := w.Write(sb)
		return e
	}, uint64(len(sb)), sha256.Sum256(sb))
	if err != nil {
		t.Fatalf("WriteAndPromote A: %v", err)
	}
	meta.Index = 2
	meta.Term = 2
	ret, disc, err := stA.InstallSnapshotPair(meta, 1, nil)
	if err != nil {
		t.Fatalf("InstallSnapshotPair A: %v", err)
	}
	if ret != 2 || disc != 0 {
		t.Fatalf("expected retained=2 discarded=0, got %d/%d", ret, disc)
	}
	if !stA.HardState().Equal(hsBefore) {
		t.Fatalf("hard state mutated by InstallSnapshotPair")
	}
	if stA.BasePos().Index != 2 || stA.BasePos().Term != 2 || stA.LastPos().Index != 4 {
		t.Fatalf("unexpected positions base=%+v last=%+v", stA.BasePos(), stA.LastPos())
	}
	// Old log file MUST still exist on disk (no deletion in Phase 10).
	if _, err := os.Stat(filepath.Join(dirA, raftstore.LogFileName(oldGen))); err != nil {
		t.Fatalf("old log generation %d must remain on disk: %v", oldGen, err)
	}
	_ = stA.Close()

	reA, repA, err := raftstore.Open(dirA, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatalf("Open A: %v", err)
	}
	if repA.BaseIndex != 2 || repA.BaseTerm != 2 || repA.LastLogIndex != 4 || len(repA.OrphanGenerations) != 1 || repA.OrphanGenerations[0] != oldGen {
		t.Fatalf("unexpected reopen report A: %+v", repA)
	}
	if t2, ok := reA.TermAt(2); !ok || t2 != 2 {
		t.Fatalf("TermAt(base=2) failed: (%d,%v)", t2, ok)
	}
	if _, ok := reA.TermAt(1); ok {
		t.Fatalf("TermAt(1) below base must return false")
	}
	// Base regression refused.
	badReg := meta
	badReg.Index = 1
	badReg.Term = 1
	if _, _, err := reA.InstallSnapshotPair(badReg, 1, nil); err == nil {
		t.Fatalf("expected base regression refusal")
	}
	_ = reA.Close()

	// Subcase B: Divergent uncommitted suffix discarded logically (old physical log retained).
	dirB := filepath.Join(t.TempDir(), "divergent")
	stB, err := raftstore.Init(dirB, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatalf("Init B: %v", err)
	}
	_ = stB.UpdateHardState(4, "node-1")
	_ = stB.AppendEntries([]wire.LogEntry{
		{Index: 1, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 2, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 3, Term: 1, Kind: wire.EntryKindNoop},
	})
	oldGenB := stB.Generation()
	metaB, err := stB.WriteAndPromoteSnapshotFile(func(w io.Writer) error {
		_, e := w.Write(sb)
		return e
	}, uint64(len(sb)), sha256.Sum256(sb))
	if err != nil {
		t.Fatalf("WriteAndPromote B: %v", err)
	}
	metaB.Index = 2
	metaB.Term = 3
	retB, discB, err := stB.InstallSnapshotPair(metaB, 1, nil)
	if err != nil {
		t.Fatalf("InstallSnapshotPair B: %v", err)
	}
	if retB != 0 || discB != 1 {
		t.Fatalf("expected retained=0 discarded=1, got %d/%d", retB, discB)
	}
	if stB.LastPos().Index != 2 || stB.LastPos().Term != 3 {
		t.Fatalf("expected empty suffix ending at base (2,3), got %+v", stB.LastPos())
	}
	if _, err := os.Stat(filepath.Join(dirB, raftstore.LogFileName(oldGenB))); err != nil {
		t.Fatalf("old log B must remain on disk: %v", err)
	}
	_ = stB.Close()

	// Subcase C: Contradiction at snap.Index <= knownCommit fails closed and poisons store.
	dirC := filepath.Join(t.TempDir(), "contradict")
	stC, err := raftstore.Init(dirC, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatalf("Init C: %v", err)
	}
	_ = stC.UpdateHardState(4, "node-1")
	_ = stC.AppendEntries([]wire.LogEntry{
		{Index: 1, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 2, Term: 1, Kind: wire.EntryKindNoop},
	})
	metaC, err := stC.WriteAndPromoteSnapshotFile(func(w io.Writer) error {
		_, e := w.Write(sb)
		return e
	}, uint64(len(sb)), sha256.Sum256(sb))
	if err != nil {
		t.Fatalf("WriteAndPromote C: %v", err)
	}
	metaC.Index = 2
	metaC.Term = 3
	if _, _, err := stC.InstallSnapshotPair(metaC, 2, nil); err == nil {
		t.Fatalf("expected contradiction error when committed term mismatches snapshot term")
	} else {
		assertErrorCode(t, err, model.ErrInvariantViolation)
	}
	if err := stC.Healthy(); err == nil {
		t.Fatalf("store must be poisoned after committed term contradiction")
	}
	_ = stC.Close()
}
