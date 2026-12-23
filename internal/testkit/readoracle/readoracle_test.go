package readoracle

import (
	"encoding/base64"
	"testing"

	"veritydb/internal/model"
	"veritydb/pkg/protocol"
)

func TestP09REC05_IndependentPrefixOraclePositiveAndNegative(t *testing.T) {
	o := New()
	lim := model.DefaultLimits()
	cid := model.ClientID{0x01}

	if err := o.ApplyNoop(1); err != nil {
		t.Fatal(err)
	}
	initCmd := model.UserCommand{
		ClientID: cid, Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("A"), model.EncodeInt64(1000)),
			model.NewPutMutation([]byte("B"), model.EncodeInt64(300)),
			model.NewPutMutation([]byte("del"), []byte("temp")),
			model.NewPutMutation([]byte("empty"), []byte{}),
		},
	}
	raw1, err := model.EncodeUserCommand(initCmd, lim)
	if err != nil {
		t.Fatal(err)
	}
	res1, err := o.ApplyUserCommand(2, initCmd, raw1)
	if err != nil || res1.Decision != "ACCEPTED_NEW" || res1.Code != model.ResultOK {
		t.Fatalf("init failed: %+v %v", res1, err)
	}

	xferCmd, err := model.NewTransferCommand(cid, 2, []byte("A"), []byte("B"), 125, lim)
	if err != nil {
		t.Fatal(err)
	}
	raw2, err := model.EncodeUserCommand(xferCmd, lim)
	if err != nil {
		t.Fatal(err)
	}
	res2, err := o.ApplyUserCommand(3, xferCmd, raw2)
	if err != nil || res2.Decision != "ACCEPTED_NEW" || res2.Code != model.ResultOK {
		t.Fatalf("transfer failed: %+v %v", res2, err)
	}

	// Duplicate carrying entry at index 4 preserves original version 3.
	resDup, err := o.ApplyUserCommand(4, xferCmd, raw2)
	if err != nil || resDup.Decision != "ACCEPTED_REPLAY" || resDup.OriginalVersion != 3 {
		t.Fatalf("dup failed: %+v %v", resDup, err)
	}

	// Delete + read barrier noop at 5, 6.
	delCmd := model.UserCommand{
		ClientID: cid, Sequence: 3,
		Mutations: []model.Mutation{model.NewDeleteMutation([]byte("del"))},
	}
	raw3, _ := model.EncodeUserCommand(delCmd, lim)
	if _, err := o.ApplyUserCommand(5, delCmd, raw3); err != nil {
		t.Fatal(err)
	}
	if err := o.ApplyNoop(6); err != nil {
		t.Fatal(err)
	}

	// Valid strong response at barrier 6.
	valA := base64.StdEncoding.EncodeToString(model.EncodeInt64(875))
	valB := base64.StdEncoding.EncodeToString(model.EncodeInt64(425))
	valEmpty := ""
	keys := [][]byte{[]byte("A"), []byte("B"), []byte("del"), []byte("empty"), []byte("never")}
	goodResp := protocol.ReadV2Response{
		ProtocolVersion: 1, SemanticsEpoch: 8, ClusterID: "c1", NodeID: "node-1",
		Mode: "LINEARIZABLE", StaleAllowed: false, SnapshotVersion: 6,
		Barrier: &protocol.BarrierAuthDTO{BarrierIndex: 6, BarrierTerm: 1, ObservedRoleAtAuth: "LEADER", ObservedTermAtAuth: 1, AttemptID: "rb-1-1"},
		Items: []protocol.ReadV2ItemDTO{
			{Key: base64.StdEncoding.EncodeToString([]byte("A")), Status: "PRESENT", Found: true, Value: &valA, MutationVersion: 3},
			{Key: base64.StdEncoding.EncodeToString([]byte("B")), Status: "PRESENT", Found: true, Value: &valB, MutationVersion: 3},
			{Key: base64.StdEncoding.EncodeToString([]byte("del")), Status: "DELETED", Found: false, Deleted: true, TombstoneVersion: 5},
			{Key: base64.StdEncoding.EncodeToString([]byte("empty")), Status: "PRESENT", Found: true, Value: &valEmpty, MutationVersion: 2},
			{Key: base64.StdEncoding.EncodeToString([]byte("never")), Status: "NEVER_MUTATED"},
		},
	}
	if err := o.VerifyReadV2Response(goodResp, keys, 4, 6); err != nil {
		t.Fatalf("valid response rejected by oracle: %v", err)
	}

	// Negative control 1: barrier predating invocation (minAllowedIndex = 7).
	if err := o.VerifyReadV2Response(goodResp, keys, 7, 10); err == nil {
		t.Fatal("oracle accepted barrier predating minAllowedIndex")
	}
	// Negative control 2: wrong value at B (claims 6, returns old 1000).
	badVal := base64.StdEncoding.EncodeToString(model.EncodeInt64(1000))
	badResp := goodResp
	badResp.Items = append([]protocol.ReadV2ItemDTO(nil), goodResp.Items...)
	badResp.Items[0].Value = &badVal
	if err := o.VerifyReadV2Response(badResp, keys, 0, 6); err == nil {
		t.Fatal("oracle accepted false value at barrier 6")
	}
	// Negative control 3: wrong mutation version (claims dup carrying index 4 instead of 3).
	badVer := goodResp
	badVer.Items = append([]protocol.ReadV2ItemDTO(nil), goodResp.Items...)
	badVer.Items[0].MutationVersion = 4
	if err := o.VerifyReadV2Response(badVer, keys, 0, 6); err == nil {
		t.Fatal("oracle accepted carrying index 4 instead of original mutation version 3")
	}
	// Negative control 4: claimed future boundary beyond committed oracle prefix.
	futureResp := goodResp
	futureResp.SnapshotVersion = 99
	futureResp.Barrier = &protocol.BarrierAuthDTO{BarrierIndex: 99, BarrierTerm: 1, AttemptID: "rb"}
	if err := o.VerifyReadV2Response(futureResp, keys, 0, 0); err == nil {
		t.Fatal("oracle accepted future boundary beyond committed prefix")
	}
}

func TestP09REC06_07_LinearizabilityCheckerControlsAndInconclusive(t *testing.T) {
	lim := model.DefaultLimits()
	cid := model.ClientID{0x02}
	initCmd := model.UserCommand{
		ClientID: cid, Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("A"), model.EncodeInt64(1000)),
			model.NewPutMutation([]byte("B"), model.EncodeInt64(300)),
		},
	}
	initRaw, _ := model.EncodeUserCommand(initCmd, lim)
	xferCmd, _ := model.NewTransferCommand(cid, 2, []byte("A"), []byte("B"), 125, lim)
	xferRaw, _ := model.EncodeUserCommand(xferCmd, lim)
	keys := [][]byte{[]byte("A"), []byte("B")}

	// Negative control 1: stale strong read after completed transfer.
	staleHist := []HistoryOp{
		{ID: 1, Kind: OpTxn, InvokeAt: 1, ReturnAt: 2, Cmd: initCmd, RawCanon: initRaw, GotDecision: "ACCEPTED_NEW", GotCode: model.ResultOK},
		{ID: 2, Kind: OpTxn, InvokeAt: 3, ReturnAt: 4, Cmd: xferCmd, RawCanon: xferRaw, GotDecision: "ACCEPTED_NEW", GotCode: model.ResultOK},
		{ID: 3, Kind: OpReadStrong, InvokeAt: 5, ReturnAt: 6, Keys: keys, Observed: []ObservedKeyValue{
			{Found: true, Value: model.EncodeInt64(1000)},
			{Found: true, Value: model.EncodeInt64(300)},
		}},
	}
	if r := CheckLinearizability(staleHist, 1000); r.Status != StatusFail {
		t.Fatalf("expected FAIL for stale strong read, got %+v", r)
	}

	// Negative control 2: split atomic batch read (A after, B before).
	splitHist := []HistoryOp{
		{ID: 1, Kind: OpTxn, InvokeAt: 1, ReturnAt: 2, Cmd: initCmd, RawCanon: initRaw, GotDecision: "ACCEPTED_NEW", GotCode: model.ResultOK},
		{ID: 2, Kind: OpTxn, InvokeAt: 3, ReturnAt: 6, Cmd: xferCmd, RawCanon: xferRaw, GotDecision: "ACCEPTED_NEW", GotCode: model.ResultOK},
		{ID: 3, Kind: OpReadStrong, InvokeAt: 4, ReturnAt: 5, Keys: keys, Observed: []ObservedKeyValue{
			{Found: true, Value: model.EncodeInt64(875)},
			{Found: true, Value: model.EncodeInt64(300)},
		}},
	}
	if r := CheckLinearizability(splitHist, 1000); r.Status != StatusFail {
		t.Fatalf("expected FAIL for split atomic batch read, got %+v", r)
	}

	// Positive control 1: legitimate overlapping write completing before read response, read sees earlier cut.
	overlapOK := []HistoryOp{
		{ID: 1, Kind: OpTxn, InvokeAt: 1, ReturnAt: 2, Cmd: initCmd, RawCanon: initRaw, GotDecision: "ACCEPTED_NEW", GotCode: model.ResultOK},
		{ID: 2, Kind: OpTxn, InvokeAt: 3, ReturnAt: 5, Cmd: xferCmd, RawCanon: xferRaw, GotDecision: "ACCEPTED_NEW", GotCode: model.ResultOK},
		{ID: 3, Kind: OpReadStrong, InvokeAt: 4, ReturnAt: 6, Keys: keys, Observed: []ObservedKeyValue{
			{Found: true, Value: model.EncodeInt64(1000)},
			{Found: true, Value: model.EncodeInt64(300)},
		}},
	}
	if r := CheckLinearizability(overlapOK, 1000); r.Status != StatusPass {
		t.Fatalf("expected PASS for overlapping read before write, got %+v", r)
	}

	// Positive control 2: duplicate cached txn replay after a later mutation.
	laterCmd := model.UserCommand{
		ClientID: cid, Sequence: 3,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("A"), model.EncodeInt64(500))},
	}
	laterRaw, _ := model.EncodeUserCommand(laterCmd, lim)
	dupOK := []HistoryOp{
		{ID: 1, Kind: OpTxn, InvokeAt: 1, ReturnAt: 2, Cmd: initCmd, RawCanon: initRaw, GotDecision: "ACCEPTED_NEW", GotCode: model.ResultOK},
		{ID: 2, Kind: OpTxn, InvokeAt: 3, ReturnAt: 4, Cmd: xferCmd, RawCanon: xferRaw, GotDecision: "ACCEPTED_NEW", GotCode: model.ResultOK},
		{ID: 3, Kind: OpTxn, InvokeAt: 5, ReturnAt: 6, Cmd: laterCmd, RawCanon: laterRaw, GotDecision: "ACCEPTED_NEW", GotCode: model.ResultOK},
		{ID: 4, Kind: OpTxn, InvokeAt: 7, ReturnAt: 8, Cmd: xferCmd, RawCanon: xferRaw, GotDecision: "ACCEPTED_REPLAY", GotCode: model.ResultOK},
		{ID: 5, Kind: OpReadStrong, InvokeAt: 9, ReturnAt: 10, Keys: keys, Observed: []ObservedKeyValue{
			{Found: true, Value: model.EncodeInt64(500)},
			{Found: true, Value: model.EncodeInt64(425)},
		}},
	}
	if r := CheckLinearizability(dupOK, 1000); r.Status != StatusPass {
		t.Fatalf("expected PASS for duplicate replay after later mutation, got %+v", r)
	}

	// Budget exhaustion returns INCONCLUSIVE, never PASS.
	if r := CheckLinearizability(dupOK, 1); r.Status != StatusInconclusive {
		t.Fatalf("expected INCONCLUSIVE on exhausted budget, got %+v", r)
	}
}
