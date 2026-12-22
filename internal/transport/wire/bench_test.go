package wire_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/transport/wire"
)

func BenchmarkWireCodec(b *testing.B) {
	cid := testClusterID
	boundsOrd := wire.DefaultOrdinaryBounds()
	boundsSnap := wire.DefaultSnapshotBounds()

	probeFrame := wire.Frame{
		Header: wire.EnvelopeHeader{
			Version: wire.Version, Direction: wire.DirectionRequest, Method: wire.MethodProbe,
			InstanceToken: testToken, AttemptSeq: 1, Cluster: cid[:], Source: []byte("node-1"), Destination: []byte("node-2"),
		},
		Payload: wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("bench-probe-32-bytes-challenge!!")}},
	}
	voteFrame := wire.Frame{
		Header: wire.EnvelopeHeader{
			Version: wire.Version, Direction: wire.DirectionRequest, Method: wire.MethodRequestVote,
			InstanceToken: testToken, AttemptSeq: 2, Cluster: cid[:], Source: []byte("node-1"), Destination: []byte("node-2"),
		},
		Payload: wire.Payload{VoteReq: &wire.RequestVoteRequest{CandidateTerm: 7, LastLogIndex: 100, LastLogTerm: 6}},
	}

	var entries []wire.LogEntry
	for i := 0; i < 10; i++ {
		cmd, _ := model.EncodeUserCommand(model.UserCommand{
			ClientID:  testClientID,
			Sequence:  model.Sequence(i + 1),
			Mutations: []model.Mutation{{Kind: model.MutPut, Key: []byte(fmt.Sprintf("k%02d", i)), Value: bytes.Repeat([]byte("V"), 256)}},
		}, model.DefaultLimits())
		entries = append(entries, wire.LogEntry{Index: uint64(i + 1), Term: 7, Kind: wire.EntryKindUserTxn, Payload: cmd})
	}
	appendFrame := wire.Frame{
		Header: wire.EnvelopeHeader{
			Version: wire.Version, Direction: wire.DirectionRequest, Method: wire.MethodAppendEntries,
			InstanceToken: testToken, AttemptSeq: 3, Cluster: cid[:], Source: []byte("node-1"), Destination: []byte("node-2"),
		},
		Payload: wire.Payload{AppendReq: &wire.AppendEntriesRequest{LeaderTerm: 7, Entries: entries}},
	}

	snapChunk := bytes.Repeat([]byte{0xa5}, 1024*1024)
	snapFrame := wire.Frame{
		Header: wire.EnvelopeHeader{
			Version: wire.Version, Direction: wire.DirectionRequest, Method: wire.MethodInstallSnapshot,
			InstanceToken: testToken, AttemptSeq: 4, Cluster: cid[:], Source: []byte("node-1"), Destination: []byte("node-2"),
		},
		Payload: wire.Payload{SnapshotReq: &wire.InstallSnapshotRequest{
			LeaderTerm: 7, LastIncludedIndex: 100, LastIncludedTerm: 7,
			TransferID: [16]byte{1}, TotalBytes: uint64(len(snapChunk)),
			ChunkSHA256: sha256.Sum256(snapChunk), Final: true, ChunkData: snapChunk,
		}},
	}

	b.Run("ProbeEncodeDecode", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			raw, err := wire.EncodeFrame(probeFrame, boundsOrd)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := wire.DecodeFrame(raw, boundsOrd); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("RequestVoteEncodeDecode", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			raw, err := wire.EncodeFrame(voteFrame, boundsOrd)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := wire.DecodeFrame(raw, boundsOrd); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Append10EntriesEncodeDecode", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			raw, err := wire.EncodeFrame(appendFrame, boundsOrd)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := wire.DecodeFrame(raw, boundsOrd); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("Snapshot1MiBEncodeDecode", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			raw, err := wire.EncodeFrame(snapFrame, boundsSnap)
			if err != nil {
				b.Fatal(err)
			}
			if _, err := wire.DecodeFrame(raw, boundsSnap); err != nil {
				b.Fatal(err)
			}
		}
	})
}
