package snapshot_test

import (
	"bytes"
	"crypto/sha256"
	"os"
	"path/filepath"
	"testing"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raftstore"
	"veritydb/internal/snapshot"
	"veritydb/internal/statemachine"
	"veritydb/internal/transport/wire"
)

func loadTestClusterForSnap(t *testing.T) config.ClusterConfig {
	t.Helper()
	cfg, err := config.LoadFile(filepath.Join("..", "..", "configs", "cluster.local.example.json"))
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	return cfg
}

func makeSmallSnapshotBytes(t *testing.T, clusterID []byte, voterDigest [32]byte, boundary, term uint64) ([]byte, snapshot.ImageSummary) {
	t.Helper()
	sm, err := statemachine.NewMachine(statemachine.Options{Incarnation: 1, Limits: model.DefaultLimits()})
	if err != nil {
		t.Fatalf("NewMachine: %v", err)
	}
	for i := uint64(1); i < boundary; i++ {
		if _, err := sm.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 1, Index: i, Term: 1, Kind: wire.EntryKindNoop, PayloadSHA256: sha256.Sum256(nil), CommitWatermark: i,
		}); err != nil {
			t.Fatalf("ApplyCommitted noop %d: %v", i, err)
		}
	}
	cid := model.ClientID{0x01}
	cmd := model.UserCommand{
		ClientID: cid,
		Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("k1"), bytes.Repeat([]byte("V"), 600)),
			model.NewPutMutation([]byte("k2"), []byte("hello")),
		},
	}
	payload, err := model.EncodeUserCommand(cmd, model.DefaultLimits())
	if err != nil {
		t.Fatalf("EncodeUserCommand: %v", err)
	}
	if _, err := sm.ApplyCommitted(statemachine.CommitDelivery{
		Incarnation: 1, Index: boundary, Term: term, Kind: wire.EntryKindUserTxn, Payload: payload, PayloadSHA256: sha256.Sum256(payload), CommitWatermark: boundary,
	}); err != nil {
		t.Fatalf("ApplyCommitted txn: %v", err)
	}
	pub, err := sm.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	var buf bytes.Buffer
	sum, err := snapshot.EncodeCombinedTo(&buf, pub.Root, pub.Sessions, snapshot.EncodeOptions{
		ClusterID:      clusterID,
		VoterSetDigest: voterDigest,
		Boundary:       boundary,
		Term:           term,
	})
	if err != nil {
		t.Fatalf("EncodeCombinedTo: %v", err)
	}
	return buf.Bytes(), sum
}

func TestP10XFR_StagingContiguousDuplicatesAndRejection(t *testing.T) {
	dir := t.TempDir()
	clusterID := []byte("0123456789abcdef")
	var voterDig [32]byte
	voterDig[0] = 0x55
	imgBytes, imgSum := makeSmallSnapshotBytes(t, clusterID, voterDig, 3, 2)

	sm := snapshot.NewStagingManager(dir, snapshot.DefaultMaxImageBytes, snapshot.DefaultStagingQuotaBytes)
	var xid [16]byte
	xid[0] = 1
	key := snapshot.StagingKey{
		ClusterID:   clusterID,
		Sender:      "node-1",
		Destination: "node-2",
		Incarnation: 1,
		Term:        2,
		TransferID:  xid,
		LastIndex:   3,
		LastTerm:    2,
		TotalBytes:  imgSum.TotalImageLength,
		ImageSHA256: imgSum.WireImageSHA256,
	}

	c1 := imgBytes[:200]
	c2 := imgBytes[200:500]
	c3 := imgBytes[500:]

	// Non-zero start rejected.
	res, err := sm.AcceptChunk(key, wire.InstallSnapshotRequest{
		LeaderTerm: 2, LastIncludedIndex: 3, LastIncludedTerm: 2,
		TransferID: xid, TotalBytes: imgSum.TotalImageLength, ChunkOffset: 200,
		ImageSHA256: imgSum.WireImageSHA256, ChunkSHA256: sha256.Sum256(c2), Final: false, ChunkData: c2,
	})
	if err != nil || res.Status != snapshot.ChunkRejected {
		t.Fatalf("expected non-zero start rejected, got %+v err=%v", res, err)
	}

	// Accept chunk 1.
	res, err = sm.AcceptChunk(key, wire.InstallSnapshotRequest{
		LeaderTerm: 2, LastIncludedIndex: 3, LastIncludedTerm: 2,
		TransferID: xid, TotalBytes: imgSum.TotalImageLength, ChunkOffset: 0,
		ImageSHA256: imgSum.WireImageSHA256, ChunkSHA256: sha256.Sum256(c1), Final: false, ChunkData: c1,
	})
	if err != nil || res.Status != snapshot.ChunkStaged || res.NextExpectedOffset != 200 {
		t.Fatalf("chunk 1 failed: %+v err=%v", res, err)
	}

	// Exact duplicate chunk 1 returns ChunkDuplicate.
	res, err = sm.AcceptChunk(key, wire.InstallSnapshotRequest{
		LeaderTerm: 2, LastIncludedIndex: 3, LastIncludedTerm: 2,
		TransferID: xid, TotalBytes: imgSum.TotalImageLength, ChunkOffset: 0,
		ImageSHA256: imgSum.WireImageSHA256, ChunkSHA256: sha256.Sum256(c1), Final: false, ChunkData: c1,
	})
	if err != nil || res.Status != snapshot.ChunkDuplicate || res.NextExpectedOffset != 200 {
		t.Fatalf("duplicate chunk 1 failed: %+v err=%v", res, err)
	}

	// Gap chunk 3 rejected.
	res, err = sm.AcceptChunk(key, wire.InstallSnapshotRequest{
		LeaderTerm: 2, LastIncludedIndex: 3, LastIncludedTerm: 2,
		TransferID: xid, TotalBytes: imgSum.TotalImageLength, ChunkOffset: 500,
		ImageSHA256: imgSum.WireImageSHA256, ChunkSHA256: sha256.Sum256(c3), Final: true, ChunkData: c3,
	})
	if err != nil || res.Status != snapshot.ChunkRejected || res.NextExpectedOffset != 200 {
		t.Fatalf("expected gap rejected, got %+v err=%v", res, err)
	}

	// Partial overlap rejected.
	ov := imgBytes[150:250]
	res, err = sm.AcceptChunk(key, wire.InstallSnapshotRequest{
		LeaderTerm: 2, LastIncludedIndex: 3, LastIncludedTerm: 2,
		TransferID: xid, TotalBytes: imgSum.TotalImageLength, ChunkOffset: 150,
		ImageSHA256: imgSum.WireImageSHA256, ChunkSHA256: sha256.Sum256(ov), Final: false, ChunkData: ov,
	})
	if err != nil || res.Status != snapshot.ChunkRejected || res.NextExpectedOffset != 200 {
		t.Fatalf("expected overlap rejected, got %+v err=%v", res, err)
	}

	// Competing transfer ID rejected while active.
	otherKey := key
	otherKey.TransferID[0] = 2
	res, err = sm.AcceptChunk(otherKey, wire.InstallSnapshotRequest{
		LeaderTerm: 2, LastIncludedIndex: 3, LastIncludedTerm: 2,
		TransferID: otherKey.TransferID, TotalBytes: imgSum.TotalImageLength, ChunkOffset: 0,
		ImageSHA256: imgSum.WireImageSHA256, ChunkSHA256: sha256.Sum256(c1), Final: false, ChunkData: c1,
	})
	if err != nil || res.Status != snapshot.ChunkRejected {
		t.Fatalf("expected competing transfer rejected, got %+v err=%v", res, err)
	}

	// Accept chunks 2 and 3.
	res, err = sm.AcceptChunk(key, wire.InstallSnapshotRequest{
		LeaderTerm: 2, LastIncludedIndex: 3, LastIncludedTerm: 2,
		TransferID: xid, TotalBytes: imgSum.TotalImageLength, ChunkOffset: 200,
		ImageSHA256: imgSum.WireImageSHA256, ChunkSHA256: sha256.Sum256(c2), Final: false, ChunkData: c2,
	})
	if err != nil || res.Status != snapshot.ChunkStaged || res.NextExpectedOffset != 500 {
		t.Fatalf("chunk 2 failed: %+v err=%v", res, err)
	}
	res, err = sm.AcceptChunk(key, wire.InstallSnapshotRequest{
		LeaderTerm: 2, LastIncludedIndex: 3, LastIncludedTerm: 2,
		TransferID: xid, TotalBytes: imgSum.TotalImageLength, ChunkOffset: 500,
		ImageSHA256: imgSum.WireImageSHA256, ChunkSHA256: sha256.Sum256(c3), Final: true, ChunkData: c3,
	})
	if err != nil || res.Status != snapshot.ChunkComplete || !res.Complete {
		t.Fatalf("chunk 3 failed: %+v err=%v", res, err)
	}

	finalPath := filepath.Join(dir, "raft-snapshot-00000000000000000001.bin")
	if err := sm.PromoteComplete(xid, finalPath); err != nil {
		t.Fatalf("PromoteComplete: %v", err)
	}
	got, err := os.ReadFile(finalPath)
	if err != nil || !bytes.Equal(got, imgBytes) {
		t.Fatalf("promoted snapshot mismatch err=%v", err)
	}

	// Differing duplicate chunk aborts stream.
	xid2 := [16]byte{9}
	key.TransferID = xid2
	if _, err := sm.AcceptChunk(key, wire.InstallSnapshotRequest{
		LeaderTerm: 2, LastIncludedIndex: 3, LastIncludedTerm: 2,
		TransferID: xid2, TotalBytes: imgSum.TotalImageLength, ChunkOffset: 0,
		ImageSHA256: imgSum.WireImageSHA256, ChunkSHA256: sha256.Sum256(c1), Final: false, ChunkData: c1,
	}); err != nil {
		t.Fatalf("chunk 1 stream 2: %v", err)
	}
	bad := bytes.Clone(c1)
	bad[10] ^= 0x55
	res, err = sm.AcceptChunk(key, wire.InstallSnapshotRequest{
		LeaderTerm: 2, LastIncludedIndex: 3, LastIncludedTerm: 2,
		TransferID: xid2, TotalBytes: imgSum.TotalImageLength, ChunkOffset: 0,
		ImageSHA256: imgSum.WireImageSHA256, ChunkSHA256: sha256.Sum256(bad), Final: false, ChunkData: bad,
	})
	if err != nil || res.Status != snapshot.ChunkRejected {
		t.Fatalf("expected differing duplicate to reject & abort: %+v err=%v", res, err)
	}
	if _, _, _, active := sm.ActiveTransfer(); active {
		t.Fatalf("expected stream to be aborted after differing duplicate")
	}
}

func TestP10DUR_CaptureLocalCheckpointRoundTrip(t *testing.T) {
	cfg := loadTestClusterForSnap(t)
	dir := filepath.Join(t.TempDir(), "raft")
	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	defer st.Close()
	if err := st.UpdateHardState(1, "node-1"); err != nil {
		t.Fatalf("UpdateHardState: %v", err)
	}
	if err := st.AppendEntries([]wire.LogEntry{
		{Index: 1, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 2, Term: 1, Kind: wire.EntryKindNoop},
	}); err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	sm, err := statemachine.NewMachine(statemachine.Options{Incarnation: 1, Limits: model.DefaultLimits()})
	if err != nil {
		t.Fatalf("NewMachine: %v", err)
	}
	if _, err := sm.ApplyCommitted(statemachine.CommitDelivery{
		Incarnation: 1, Index: 1, Term: 1, Kind: wire.EntryKindNoop, PayloadSHA256: sha256.Sum256(nil), CommitWatermark: 1,
	}); err != nil {
		t.Fatalf("ApplyCommitted noop: %v", err)
	}
	cmd := model.UserCommand{
		ClientID: model.ClientID{0x02},
		Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("acct/a"), model.EncodeInt64(1000)),
		},
	}
	payload, err := model.EncodeUserCommand(cmd, model.DefaultLimits())
	if err != nil {
		t.Fatalf("EncodeUserCommand: %v", err)
	}
	if _, err := sm.ApplyCommitted(statemachine.CommitDelivery{
		Incarnation: 1, Index: 2, Term: 1, Kind: wire.EntryKindUserTxn, Payload: payload, PayloadSHA256: sha256.Sum256(payload), CommitWatermark: 2,
	}); err != nil {
		t.Fatalf("ApplyCommitted txn: %v", err)
	}
	pub, err := sm.Snapshot()
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	meta, sum, err := snapshot.CaptureLocalCheckpoint(st, pub.Root, pub.Sessions, snapshot.CaptureOptions{
		ClusterID:      cfg.ClusterID[:],
		VoterSetDigest: st.VoterSetDigest(),
		Boundary:       2,
		Term:           1,
		VerifyReadback: true,
	})
	if err != nil {
		t.Fatalf("CaptureLocalCheckpoint: %v", err)
	}
	if meta.Index != 2 || meta.Term != 1 || meta.Length != sum.TotalImageLength || st.BasePos().Index != 0 {
		t.Fatalf("unexpected checkpoint meta=%+v base=%+v", meta, st.BasePos())
	}
	if _, ok := st.EntryAt(1); !ok {
		t.Fatalf("entry 1 must remain retained after local checkpoint")
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	re, rep, err := raftstore.Open(dir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer re.Close()
	if rep.SnapshotIndex != 2 || rep.BaseIndex != 0 || rep.LastLogIndex != 2 {
		t.Fatalf("unexpected recovery report: %+v", rep)
	}
}
