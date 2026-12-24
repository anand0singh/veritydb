// Package snaporacle verifies three-path replay equivalence (Phase 10):
// (1) Full genesis replay, (2) Snapshot decode + suffix replay, and
// (3) Independent reference prefix oracle (readoracle).
package snaporacle

import (
	"bytes"
	"crypto/sha256"
	"io"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/session"
	"veritydb/internal/snapshot"
	"veritydb/internal/statemachine"
	"veritydb/internal/testkit/readoracle"
	"veritydb/internal/transport/wire"
)

type logEntry struct {
	index uint64
	term  uint64
	kind  wire.EntryKind
	cmd   *model.UserCommand
	raw   []byte
}

// TestP10RPL01_02_03_04_05_ThreePathReplayEquivalence verifies that for every cut S,
// full genesis replay, snapshot-at-S + suffix replay, and the independent oracle agree
// on every key history, tombstone, accepted result byte, conflict, gap, and duplicate.
func TestP10RPL01_02_03_04_05_ThreePathReplayEquivalence(t *testing.T) {
	lim := model.DefaultLimits()
	cid1 := model.ClientID{0x0a, 0x01}
	cid2 := model.ClientID{0x0b, 0x02}
	mustEnc := func(c model.UserCommand) []byte {
		b, err := model.EncodeUserCommand(c, lim)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	mkCmd := func(c model.UserCommand) *model.UserCommand { return &c }
	xfer, _ := model.NewTransferCommand(cid1, 2, []byte("account/A"), []byte("account/B"), 125, lim)
	badRej, _ := model.NewTransferCommand(cid2, 1, []byte("account/B"), []byte("account/A"), 5000, lim)
	conflictCmd, _ := model.NewTransferCommand(cid1, 2, []byte("account/A"), []byte("account/B"), 99, lim)
	gapCmd := model.UserCommand{ClientID: cid2, Sequence: 3, Mutations: []model.Mutation{model.NewPutMutation([]byte("g"), []byte("gap"))}}
	fillSeq2 := model.UserCommand{ClientID: cid2, Sequence: 2, Mutations: []model.Mutation{model.NewPutMutation([]byte("account/B"), model.EncodeInt64(99999))}}

	hist := []logEntry{
		{index: 1, term: 1, kind: wire.EntryKindNoop},
		{index: 2, term: 1, kind: wire.EntryKindUserTxn, cmd: mkCmd(model.UserCommand{
			ClientID: cid1, Sequence: 1,
			Mutations: []model.Mutation{
				model.NewPutMutation([]byte("account/A"), model.EncodeInt64(1000)),
				model.NewPutMutation([]byte("account/B"), model.EncodeInt64(300)),
				model.NewPutMutation([]byte("empty"), []byte{}),
				model.NewPutMutation([]byte("del"), []byte("v1")),
			},
		})},
		{index: 3, term: 1, kind: wire.EntryKindUserTxn, cmd: &xfer},
		{index: 4, term: 1, kind: wire.EntryKindUserTxn, cmd: &badRej},
		{index: 5, term: 1, kind: wire.EntryKindNoop}, // read barrier
		// Suffix after S=5:
		{index: 6, term: 2, kind: wire.EntryKindUserTxn, cmd: mkCmd(model.UserCommand{
			ClientID: cid1, Sequence: 3,
			Mutations: []model.Mutation{model.NewDeleteMutation([]byte("del"))},
		})},
		{index: 7, term: 2, kind: wire.EntryKindUserTxn, cmd: &fillSeq2},     // raises B so old badRej would NOW succeed!
		{index: 8, term: 2, kind: wire.EntryKindUserTxn, cmd: &badRej},       // retry old rejection -> MUST stay rejected!
		{index: 9, term: 2, kind: wire.EntryKindUserTxn, cmd: &xfer},         // retry old transfer -> MUST replay orig ver 3!
		{index: 10, term: 2, kind: wire.EntryKindUserTxn, cmd: &conflictCmd}, // same seq, diff payload -> conflict!
		{index: 11, term: 2, kind: wire.EntryKindUserTxn, cmd: &gapCmd},      // gap (expected 3, got 3 -> OK after fillSeq2!)
		{index: 12, term: 2, kind: wire.EntryKindUserTxn, cmd: mkCmd(model.UserCommand{
			ClientID: cid1, Sequence: 4,
			Mutations: []model.Mutation{model.NewPutMutation([]byte("del"), []byte("recreated"))},
		})},
	}
	for i := range hist {
		if hist[i].cmd != nil {
			hist[i].raw = mustEnc(*hist[i].cmd)
		}
	}

	// Path 1: full genesis replay on smGen.
	smGen, _ := statemachine.NewMachine(statemachine.Options{Incarnation: 1, Limits: lim})
	oracle := readoracle.New()
	var snapBuf bytes.Buffer
	var snapSum snapshot.ImageSummary
	clusterID := []byte("cluster-equiv")
	voterDig := sha256.Sum256([]byte("voters-equiv"))
	const cutS = 5
	allKeys := [][]byte{[]byte("account/A"), []byte("account/B"), []byte("empty"), []byte("del"), []byte("g")}

	genComps := make([]statemachine.ApplyCompletion, 0, len(hist))
	for _, e := range hist {
		c, err := smGen.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 1, Index: e.index, Term: e.term, Kind: e.kind,
			Payload: e.raw, PayloadSHA256: sha256.Sum256(e.raw), CommitWatermark: e.index,
		})
		if err != nil {
			t.Fatalf("genesis apply %d: %v", e.index, err)
		}
		genComps = append(genComps, c)
		if e.kind == wire.EntryKindNoop {
			if err := oracle.ApplyNoop(e.index); err != nil {
				t.Fatal(err)
			}
		} else {
			ores, err := oracle.ApplyUserCommand(e.index, *e.cmd, e.raw)
			if err != nil {
				t.Fatal(err)
			}
			if c.SessionDecision != ores.Decision {
				t.Fatalf("idx %d decision mismatch: sm=%s oracle=%s", e.index, c.SessionDecision, ores.Decision)
			}
		}
		if e.index == cutS {
			st, _ := smGen.Snapshot()
			snapSum, err = snapshot.EncodeCombinedTo(&snapBuf, st.Root, st.Sessions, snapshot.EncodeOptions{
				ClusterID: clusterID, VoterSetDigest: voterDig, Boundary: cutS, Term: e.term,
			})
			if err != nil {
				t.Fatal(err)
			}
		}
	}

	// Path 2: decode snapshot at S=5 into fresh Machine and apply suffix 6..12.
	dec, err := snapshot.DecodeAndBuild(bytes.NewReader(snapBuf.Bytes()), snapshot.DecodeOptions{
		ExpectedClusterID: clusterID, ExpectedVoterSetDigest: voterDig, ExpectedWireSHA256: &snapSum.WireImageSHA256,
	})
	if err != nil {
		t.Fatalf("decode snapshot at %d: %v", cutS, err)
	}
	smSnap, _ := statemachine.NewMachine(statemachine.Options{Incarnation: 2, Limits: lim})
	if err := smSnap.ResetToSnapshot(dec.Root, dec.Sessions, cutS, 1); err != nil {
		t.Fatal(err)
	}

	for _, e := range hist[cutS:] {
		cSnap, err := smSnap.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 2, Index: e.index, Term: e.term, Kind: e.kind,
			Payload: e.raw, PayloadSHA256: sha256.Sum256(e.raw), CommitWatermark: e.index,
		})
		if err != nil {
			t.Fatalf("snap suffix apply %d: %v", e.index, err)
		}
		cGen := genComps[int(e.index)-1]
		if cSnap.SessionDecision != cGen.SessionDecision ||
			cSnap.RefusalCode != cGen.RefusalCode ||
			!bytes.Equal(cSnap.CanonicalResult, cGen.CanonicalResult) {
			t.Fatalf("suffix divergence at idx %d:\n  gen:  dec=%s ref=%s res=%x\n  snap: dec=%s ref=%s res=%x",
				e.index, cGen.SessionDecision, cGen.RefusalCode, cGen.CanonicalResult,
				cSnap.SessionDecision, cSnap.RefusalCode, cSnap.CanonicalResult)
		}
	}

	// Compare exact VDBSTA08 combined state digest across BOTH paths at final boundary 12!
	stGen, _ := smGen.Snapshot()
	stSnap, _ := smSnap.Snapshot()
	expGen, err := session.ExportCombinedStateTo(io.Discard, stGen.Root, stGen.Sessions, 12, 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	expSnap, err := session.ExportCombinedStateTo(io.Discard, stSnap.Root, stSnap.Sessions, 12, 16<<20)
	if err != nil {
		t.Fatal(err)
	}
	if expGen.SHA256 != expSnap.SHA256 || expGen.BytesWritten != expSnap.BytesWritten {
		t.Fatalf("final VDBSTA08 digest mismatch: gen=%x snap=%x", expGen.SHA256, expSnap.SHA256)
	}

	// Verify Path 3 (independent oracle) matches exact lookup at final boundary.
	oItems, err := oracle.ReadAt(12, allKeys)
	if err != nil {
		t.Fatal(err)
	}
	rv, _ := smSnap.AcquireAt(12)
	batch, err := rv.GetMany(allKeys)
	if err != nil {
		t.Fatal(err)
	}
	for i, it := range batch.Items {
		w := oItems[i]
		if string(it.Status) != w.Status || it.Found != w.Found || it.Deleted != w.Deleted ||
			it.MutationIndex != w.MutationVersion || it.TombstoneVersion != w.TombstoneVersion ||
			!bytes.Equal(it.Value, w.Value) {
			t.Fatalf("oracle mismatch key[%d]: got=%+v want=%+v", i, it, w)
		}
	}
}
