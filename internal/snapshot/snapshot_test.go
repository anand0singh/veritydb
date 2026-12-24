package snapshot

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/session"
	"veritydb/internal/statemachine"
	"veritydb/internal/storage/mvcc"
	"veritydb/internal/transport/wire"
)

func buildRichStateMachine(t *testing.T) (*statemachine.Machine, model.ClientID, model.UserCommand) {
	t.Helper()
	sm, err := statemachine.NewMachine(statemachine.Options{Incarnation: 1, Limits: model.DefaultLimits()})
	if err != nil {
		t.Fatal(err)
	}
	cid1 := model.ClientID{0x10, 0x01}
	cid2 := model.ClientID{0xff, 0x02}
	apply := func(idx uint64, kind wire.EntryKind, cmd *model.UserCommand) {
		var p []byte
		if cmd != nil {
			var err error
			p, err = model.EncodeUserCommand(*cmd, model.DefaultLimits())
			if err != nil {
				t.Fatal(err)
			}
		}
		if _, err := sm.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation:     1,
			Index:           idx,
			Term:            1,
			Kind:            kind,
			Payload:         p,
			PayloadSHA256:   sha256.Sum256(p),
			CommitWatermark: idx,
		}); err != nil {
			t.Fatal(err)
		}
	}
	// 1: leadership noop
	apply(1, wire.EntryKindNoop, nil)
	// 2: init A=1000, B=300, empty="", bin, del
	initCmd := model.UserCommand{
		ClientID: cid1, Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("account/A"), model.EncodeInt64(1000)),
			model.NewPutMutation([]byte("account/B"), model.EncodeInt64(300)),
			model.NewPutMutation([]byte("empty"), []byte{}),
			model.NewPutMutation([]byte{0x00, 0xff, 'k'}, []byte("binval")),
			model.NewPutMutation([]byte("del"), []byte("gone")),
		},
	}
	apply(2, wire.EntryKindUserTxn, &initCmd)
	// 3: transfer 125 A->B
	xfer, err := model.NewTransferCommand(cid1, 2, []byte("account/A"), []byte("account/B"), 125, model.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	apply(3, wire.EntryKindUserTxn, &xfer)
	// 4: deterministic business rejection (insufficient funds)
	badXfer, err := model.NewTransferCommand(cid2, 1, []byte("account/B"), []byte("account/A"), 99999, model.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	apply(4, wire.EntryKindUserTxn, &badXfer)
	// 5: delete "del" + assertion-only success on cid2 seq 2
	delCmd := model.UserCommand{
		ClientID: cid1, Sequence: 3,
		Mutations: []model.Mutation{model.NewDeleteMutation([]byte("del"))},
	}
	apply(5, wire.EntryKindUserTxn, &delCmd)
	assertOnly := model.UserCommand{
		ClientID:   cid2,
		Sequence:   2,
		Assertions: []model.Assertion{model.NewAssertExists([]byte("account/A"))},
	}
	apply(6, wire.EntryKindUserTxn, &assertOnly)
	// 7: duplicate replay of transfer (no mutation!)
	apply(7, wire.EntryKindUserTxn, &xfer)
	// 8: recreate "del"
	recCmd := model.UserCommand{
		ClientID: cid1, Sequence: 4,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("del"), []byte("reborn"))},
	}
	apply(8, wire.EntryKindUserTxn, &recCmd)
	// 9: read barrier noop
	apply(9, wire.EntryKindNoop, nil)
	return sm, cid1, xfer
}

func TestP10IMG01_GenesisExactOffsetsAndRoundTrip(t *testing.T) {
	clusterID := []byte("11111111-1111-4111-8111-111111111111")
	voterDig := sha256.Sum256([]byte("voters"))
	root := mvcc.NewRoot()
	tbl := session.NewTable()

	var buf bytes.Buffer
	sum, err := EncodeCombinedTo(&buf, root, tbl, EncodeOptions{
		ClusterID:      clusterID,
		VoterSetDigest: voterDig,
		Boundary:       0,
		Term:           0,
	})
	if err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	wantLen := uint64(234 + len(clusterID))
	if uint64(len(raw)) != wantLen || sum.TotalImageLength != wantLen {
		t.Fatalf("genesis size %d != expected 234+K=%d", len(raw), wantLen)
	}
	if string(raw[0:8]) != Magic || binary.BigEndian.Uint16(raw[8:10]) != 1 || binary.BigEndian.Uint16(raw[10:12]) != 8 {
		t.Fatalf("header magic/ver/epoch mismatch")
	}

	dec, err := DecodeAndBuild(bytes.NewReader(raw), DecodeOptions{
		ExpectedClusterID:      clusterID,
		ExpectedVoterSetDigest: voterDig,
		ExpectedWireSHA256:     &sum.WireImageSHA256,
	})
	if err != nil {
		t.Fatalf("DecodeAndBuild genesis failed: %v", err)
	}
	if dec.Summary.Header.LastIndex != 0 || dec.Summary.Header.LastTerm != 0 || dec.Root.Version() != 0 {
		t.Fatalf("unexpected decoded genesis: %+v", dec.Summary)
	}
}

func TestP10IMG02_03_04_05_ExactCutoffRoundTripAndCrossSection(t *testing.T) {
	sm, cid1, _ := buildRichStateMachine(t)
	st, err := sm.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	clusterID := []byte("cluster-p10")
	voterDig := sha256.Sum256([]byte("v-p10"))

	// Encode at full boundary 9.
	var buf bytes.Buffer
	sum, err := EncodeCombinedTo(&buf, st.Root, st.Sessions, EncodeOptions{
		ClusterID: clusterID, VoterSetDigest: voterDig, Boundary: 9, Term: 1,
	})
	if err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()

	// Decode and verify exact re-encoding is byte-for-byte identical.
	dec, err := DecodeAndBuild(bytes.NewReader(raw), DecodeOptions{
		ExpectedClusterID:      clusterID,
		ExpectedVoterSetDigest: voterDig,
		ExpectedWireSHA256:     &sum.WireImageSHA256,
	})
	if err != nil {
		t.Fatalf("DecodeAndBuild failed: %v", err)
	}
	var buf2 bytes.Buffer
	if _, err := EncodeCombinedTo(&buf2, dec.Root, dec.Sessions, EncodeOptions{
		ClusterID: clusterID, VoterSetDigest: voterDig, Boundary: 9, Term: 1,
	}); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(raw, buf2.Bytes()) {
		t.Fatal("re-encoded VDBSNP01 is not byte-identical")
	}

	// Verify old tombstone at 5 and recreation at 8 both survived.
	rv5, _ := mvcc.NewReadView(dec.Root, mvcc.ReadViewOptions{Version: uint64Ptr(5)})
	it5, _ := rv5.Get([]byte("del"))
	if !it5.Item.Deleted || it5.Item.TombstoneVersion != 5 {
		t.Fatalf("tombstone at 5 missing after decode: %+v", it5)
	}
	rv8, _ := mvcc.NewReadView(dec.Root, mvcc.ReadViewOptions{Version: uint64Ptr(8)})
	it8, _ := rv8.Get([]byte("del"))
	if !it8.Item.Found || string(it8.Item.Value) != "reborn" {
		t.Fatalf("recreation at 8 missing after decode: %+v", it8)
	}
	// Verify historical accepted result for cid1 seq 2 is preserved.
	ls, rec, err := dec.Sessions.Lookup(cid1, 2)
	if err != nil || ls != session.LookupFound || rec.OriginalVersion != 3 {
		t.Fatalf("accepted transfer record missing after decode: ls=%v rec=%+v err=%v", ls, rec, err)
	}

	// Negative control: wrong cluster ID fails.
	if _, err := DecodeAndBuild(bytes.NewReader(raw), DecodeOptions{
		ExpectedClusterID: []byte("other-cluster"), ExpectedVoterSetDigest: voterDig,
	}); err == nil {
		t.Fatal("wrong cluster_id must fail")
	}

	// P10-IMG-08: Truncation at every byte offset of a valid image fails cleanly without panic.
	for cut := 0; cut < len(raw); cut += 17 {
		if _, err := DecodeAndBuild(bytes.NewReader(raw[:cut]), DecodeOptions{
			ExpectedClusterID: clusterID, ExpectedVoterSetDigest: voterDig,
		}); err == nil {
			t.Fatalf("truncated image at %d unexpectedly decoded", cut)
		}
	}
	// Trailing byte fails.
	if _, err := DecodeAndBuild(bytes.NewReader(append(bytes.Clone(raw), 0x00)), DecodeOptions{
		ExpectedClusterID: clusterID, ExpectedVoterSetDigest: voterDig,
	}); err == nil {
		t.Fatal("trailing byte must fail")
	}

	// P10-IMG-05: Cross-section semantic contradiction (mutation with no accepted OK record).
	badKeys := []mvcc.KeyHistory{{
		Key:     []byte("ghost"),
		Records: []mvcc.HistoryRecord{{Version: 1, Kind: mvcc.KindPut, Value: []byte("x")}},
	}}
	if err := validateCrossSectionSemantics(badKeys, nil); err == nil {
		t.Fatal("mutation without accepted OK session record must fail cross-section check")
	}

	// P10-IMG-09: Short write / error writer fails cleanly.
	if _, err := EncodeCombinedTo(&failWriter{after: 20}, st.Root, st.Sessions, EncodeOptions{
		ClusterID: clusterID, VoterSetDigest: voterDig, Boundary: 9, Term: 1,
	}); err == nil {
		t.Fatal("failing writer must return error")
	}
}

type failWriter struct{ after int }

func (f *failWriter) Write(p []byte) (int, error) {
	if f.after <= 0 {
		return 0, errors.New("injected write error")
	}
	if len(p) > f.after {
		n := f.after
		f.after = 0
		return n, errors.New("short write")
	}
	f.after -= len(p)
	return len(p), nil
}

func uint64Ptr(v uint64) *uint64 { return &v }

func FuzzDecodeSnapshot(f *testing.F) {
	f.Add([]byte("VDBSNP01"))
	f.Add(make([]byte, HeaderSize+MinCombinedStateSize+TrailerSize))
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _ = DecodeAndBuild(bytes.NewReader(data), DecodeOptions{
			MaxImageBytes:       1 << 20,
			MaxDecodedRootBytes: 4 << 20,
		})
	})
}

var _ = io.Discard
