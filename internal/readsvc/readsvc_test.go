package readsvc

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/raft"
	"veritydb/internal/statemachine"
	"veritydb/internal/storage/mvcc"
	"veritydb/internal/transport/wire"
	"veritydb/pkg/protocol"
)

type fakeBarrierProposer struct {
	mu          sync.Mutex
	status      raft.EngineStatus
	statusErr   error
	proposeFn   func(ctx context.Context, minVersion uint64) (raft.ReadBarrierResult, error)
	proposeCall atomic.Int64
}

func (f *fakeBarrierProposer) Status(_ context.Context) (raft.EngineStatus, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.statusErr != nil {
		return raft.EngineStatus{}, f.statusErr
	}
	return f.status, nil
}

func (f *fakeBarrierProposer) ProposeReadBarrier(ctx context.Context, minVersion uint64) (raft.ReadBarrierResult, error) {
	f.proposeCall.Add(1)
	f.mu.Lock()
	fn := f.proposeFn
	f.mu.Unlock()
	if fn != nil {
		return fn(ctx, minVersion)
	}
	return raft.ReadBarrierResult{}, model.NewError(model.ErrNotLeader, model.CategoryLeadership, "role", "not leader")
}

func newTestMachineWithData(t *testing.T) *statemachine.Machine {
	t.Helper()
	sm, err := statemachine.NewMachine(statemachine.Options{
		Incarnation: 100,
		Limits:      model.DefaultLimits(),
	})
	if err != nil {
		t.Fatal(err)
	}
	cid := model.ClientID{0x11}
	apply := func(idx uint64, cmd model.UserCommand) {
		b, err := model.EncodeUserCommand(cmd, model.DefaultLimits())
		if err != nil {
			t.Fatal(err)
		}
		_, err = sm.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation:     100,
			Index:           idx,
			Term:            1,
			Kind:            wire.EntryKindUserTxn,
			Payload:         b,
			PayloadSHA256:   sha256.Sum256(b),
			CommitWatermark: idx,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	// idx 1: noop
	if _, err := sm.ApplyCommitted(statemachine.CommitDelivery{
		Incarnation: 100, Index: 1, Term: 1, Kind: wire.EntryKindNoop, PayloadSHA256: sha256.Sum256(nil), CommitWatermark: 1,
	}); err != nil {
		t.Fatal(err)
	}
	// idx 2: put A="1000", B="300", empty="", bin("\x00k")="v1", del="gone"
	apply(2, model.UserCommand{
		ClientID: cid,
		Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("A"), []byte("1000")),
			model.NewPutMutation([]byte("B"), []byte("300")),
			model.NewPutMutation([]byte("empty"), []byte{}),
			model.NewPutMutation([]byte{0x00, 'k'}, []byte("v1")),
			model.NewPutMutation([]byte("del"), []byte("gone")),
		},
	})
	// idx 3: transfer A=875, B=425, delete "del"
	apply(3, model.UserCommand{
		ClientID: cid,
		Sequence: 2,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("A"), []byte("875")),
			model.NewPutMutation([]byte("B"), []byte("425")),
			model.NewDeleteMutation([]byte("del")),
		},
	})
	// idx 4: noop (read barrier cut)
	if _, err := sm.ApplyCommitted(statemachine.CommitDelivery{
		Incarnation: 100, Index: 4, Term: 1, Kind: wire.EntryKindNoop, PayloadSHA256: sha256.Sum256(nil), CommitWatermark: 4,
	}); err != nil {
		t.Fatal(err)
	}
	return sm
}

func TestP09API01_02_03_04_StrictReadV2ParsingAndLimits(t *testing.T) {
	lim := model.DefaultLimits()
	kA := base64.StdEncoding.EncodeToString([]byte("A"))
	kBin := base64.StdEncoding.EncodeToString([]byte{0x00, 0xff, 'k'})

	// Default omitted mode resolves strictly to LINEARIZABLE (P09-API-01).
	spec, mode, err := ParseReadV2Request([]byte(`{"keys":["`+kA+`","`+kBin+`","`+kA+`"]}`), lim, "c1", 5*time.Second, 30*time.Second)
	if err != nil {
		t.Fatalf("default mode parse failed: %v", err)
	}
	if mode != ModeLinearizable || spec.Mode != ModeLinearizable {
		t.Fatalf("expected default LINEARIZABLE, got %q", mode)
	}
	if len(spec.OrderedKeys) != 3 {
		t.Fatalf("repeated key was deduplicated: got %d", len(spec.OrderedKeys))
	}

	// Valid combinations with exact zero and explicit min zero.
	valids := []string{
		`{"mode":"AT_VERSION","at_version":"0","keys":["` + kA + `"]}`,
		`{"mode":"AT_VERSION","at_version":"9007199254740992","keys":["` + kA + `"]}`,
		`{"mode":"AT_VERSION","at_version":"9007199254740993","keys":["` + kA + `"]}`,
		`{"mode":"AT_VERSION","at_version":"18446744073709551615","keys":["` + kA + `"],"wait":true,"timeout_ms":"1500"}`,
		`{"mode":"LOCAL","min_version":"0","keys":["` + kA + `"]}`,
		`{"mode":"LOCAL","min_version":"5","wait":true,"keys":["` + kA + `"]}`,
		`{"mode":"LINEARIZABLE","min_version":"0","keys":["` + kA + `"]}`,
		`{"protocol_version":1,"mode":"LINEARIZABLE","keys":["` + kA + `"]}`,
	}
	for _, raw := range valids {
		if _, _, err := ParseReadV2Request([]byte(raw), lim, "c1", 5*time.Second, 30*time.Second); err != nil {
			t.Errorf("expected valid request %s, got err: %v", raw, err)
		}
	}

	// Invalid requests (P09-API-02, P09-API-03, P09-API-04).
	maxKey := base64.StdEncoding.EncodeToString(make([]byte, lim.MaxKeyBytes))
	overKey := base64.StdEncoding.EncodeToString(make([]byte, lim.MaxKeyBytes+1))
	keys256 := make([]string, lim.MaxReadBatchKeys)
	for i := range keys256 {
		keys256[i] = `"` + maxKey + `"`
	}
	if _, _, err := ParseReadV2Request([]byte(`{"keys":[`+strings.Join(keys256, ",")+`]}`), lim, "c1", 5*time.Second, 30*time.Second); err != nil {
		t.Fatalf("256 max-sized keys must succeed: %v", err)
	}
	keys257 := append(keys256, `"`+kA+`"`)

	invalids := []struct {
		name string
		body string
	}{
		{"empty_mode", `{"mode":"","keys":["` + kA + `"]}`},
		{"null_mode", `{"mode":null,"keys":["` + kA + `"]}`},
		{"unknown_mode", `{"mode":"STRONG","keys":["` + kA + `"]}`},
		{"historical_alias_rejected", `{"mode":"HISTORICAL","at_version":"1","keys":["` + kA + `"]}`},
		{"at_missing_version", `{"mode":"AT_VERSION","keys":["` + kA + `"]}`},
		{"at_with_min", `{"mode":"AT_VERSION","at_version":"1","min_version":"1","keys":["` + kA + `"]}`},
		{"local_with_at", `{"mode":"LOCAL","at_version":"1","keys":["` + kA + `"]}`},
		{"lin_with_at", `{"mode":"LINEARIZABLE","at_version":"1","keys":["` + kA + `"]}`},
		{"wait_without_bound", `{"mode":"LINEARIZABLE","wait":true,"keys":["` + kA + `"]}`},
		{"local_wait_without_bound", `{"mode":"LOCAL","wait":true,"keys":["` + kA + `"]}`},
		{"leading_zero_version", `{"mode":"AT_VERSION","at_version":"01","keys":["` + kA + `"]}`},
		{"negative_version", `{"mode":"AT_VERSION","at_version":"-1","keys":["` + kA + `"]}`},
		{"numeric_version", `{"mode":"AT_VERSION","at_version":1,"keys":["` + kA + `"]}`},
		{"overflow_version", `{"mode":"AT_VERSION","at_version":"18446744073709551616","keys":["` + kA + `"]}`},
		{"zero_timeout", `{"timeout_ms":"0","keys":["` + kA + `"]}`},
		{"excess_timeout", `{"timeout_ms":"30001","keys":["` + kA + `"]}`},
		{"bad_proto_ver", `{"protocol_version":2,"keys":["` + kA + `"]}`},
		{"unknown_barrier_field", `{"barrier_index":"1","keys":["` + kA + `"]}`},
		{"unknown_proof_field", `{"proof":"abc","keys":["` + kA + `"]}`},
		{"duplicate_field", `{"mode":"LOCAL","mode":"LINEARIZABLE","keys":["` + kA + `"]}`},
		{"trailing_json", `{"keys":["` + kA + `"]} {"extra":1}`},
		{"empty_keys", `{"keys":[]}`},
		{"missing_keys", `{"mode":"LOCAL"}`},
		{"empty_key_bytes", `{"keys":[""]}`},
		{"bad_base64", `{"keys":["!!!"]}`},
		{"key_too_long", `{"keys":["` + overKey + `"]}`},
		{"too_many_keys", `{"keys":[` + strings.Join(keys257, ",") + `]}`},
		{"wrong_wait_type", `{"mode":"AT_VERSION","at_version":"0","wait":"true","keys":["` + kA + `"]}`},
	}
	for _, tc := range invalids {
		if _, _, err := ParseReadV2Request([]byte(tc.body), lim, "c1", 5*time.Second, 30*time.Second); err == nil {
			t.Errorf("case %s unexpectedly succeeded for %s", tc.name, tc.body)
		}
	}

	// Body > 512 KiB rejected before decode.
	huge := make([]byte, DefaultMaxReqBodyBytes+1)
	if _, _, err := ParseReadV2Request(huge, lim, "c1", 5*time.Second, 30*time.Second); err == nil {
		t.Fatal("oversized request body must fail")
	}
}

func TestP09API05_06_07_09_ExactMetadataPositionalAndMemoryReservation(t *testing.T) {
	sm := newTestMachineWithData(t)
	bp := &fakeBarrierProposer{
		status: raft.EngineStatus{
			Healthy:              true,
			Role:                 raft.RoleLeader,
			CurrentTerm:          1,
			ConsumedIndex:        4,
			LocalReadReady:       true,
			LeaderAdmissionReady: true,
		},
		proposeFn: func(_ context.Context, _ uint64) (raft.ReadBarrierResult, error) {
			return raft.ReadBarrierResult{
				Token:              raft.ReadBarrierToken{Incarnation: 100, LeaderGen: 1, AttemptID: 1, Term: 1, Index: 4},
				Admitted:           true,
				Authorized:         true,
				BarrierIndex:       4,
				BarrierTerm:        1,
				ObservedRoleAtAuth: raft.RoleLeader,
				ObservedTermAtAuth: 1,
			}, nil
		},
	}
	svc, err := NewService(ServiceOptions{
		ClusterID:              "c1",
		NodeID:                 "node-1",
		Incarnation:            100,
		Barriers:               bp,
		Roots:                  sm,
		MaxRespBytes:           DefaultMaxRespBodyBytes,
		MaxAggregateRespBudget: 4096, // tight test cap
	})
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()

	keys := [][]byte{
		[]byte("A"),
		[]byte("never"),
		[]byte("empty"),
		[]byte("del"),
		{0x00, 'k'},
		[]byte("A"),
	}
	resp, raw, code, err := svc.Execute(context.Background(), ReadSpec{Mode: ModeLinearizable, OrderedKeys: keys, Timeout: 2 * time.Second})
	if err != nil || code != http.StatusOK {
		t.Fatalf("Execute strong failed: code=%d err=%v raw=%s", code, err, raw)
	}
	if err := ValidateReadV2Success(resp, ModeLinearizable, keys, nil, nil, "c1", "node-1"); err != nil {
		t.Fatalf("ValidateReadV2Success failed: %v", err)
	}
	if uint64(resp.SnapshotVersion) != 4 || uint64(resp.Barrier.BarrierIndex) != 4 {
		t.Fatalf("expected snapshot=barrier=4, got %d/%d", resp.SnapshotVersion, resp.Barrier.BarrierIndex)
	}
	// Check exact presence, empty value vs absent, tombstone metadata, and duplicate position equality.
	if resp.Items[0].Status != "PRESENT" || uint64(resp.Items[0].MutationVersion) != 3 || *resp.Items[0].Value != base64.StdEncoding.EncodeToString([]byte("875")) {
		t.Fatalf("unexpected A item: %+v", resp.Items[0])
	}
	if resp.Items[1].Status != "NEVER_MUTATED" || resp.Items[1].Found || resp.Items[1].Deleted || resp.Items[1].Value != nil {
		t.Fatalf("unexpected never item: %+v", resp.Items[1])
	}
	if resp.Items[2].Status != "PRESENT" || !resp.Items[2].Found || resp.Items[2].Value == nil || *resp.Items[2].Value != "" {
		t.Fatalf("empty present value must have Value=\"\", got %+v", resp.Items[2])
	}
	if resp.Items[3].Status != "DELETED" || !resp.Items[3].Deleted || uint64(resp.Items[3].TombstoneVersion) != 3 || uint64(resp.Items[3].MutationVersion) != 0 {
		t.Fatalf("unexpected deleted item: %+v", resp.Items[3])
	}
	if resp.Items[0] != resp.Items[5] {
		// Compare value string contents.
		if resp.Items[0].Status != resp.Items[5].Status || *resp.Items[0].Value != *resp.Items[5].Value || resp.Items[0].MutationVersion != resp.Items[5].MutationVersion {
			t.Fatalf("repeated A mismatch: %+v vs %+v", resp.Items[0], resp.Items[5])
		}
	}

	// Reordered response rejected by validator (P09-API-06).
	badOrder := resp
	badOrder.Items = append([]protocol.ReadV2ItemDTO(nil), resp.Items...)
	badOrder.Items[0], badOrder.Items[1] = badOrder.Items[1], badOrder.Items[0]
	if err := ValidateReadV2Success(badOrder, ModeLinearizable, keys, nil, nil, "c1", "node-1"); err == nil {
		t.Fatal("reordered response must be rejected")
	}

	// AT_VERSION zero returns empty genesis (P09-VIEW-05).
	at0 := uint64(0)
	resp0, _, code0, err0 := svc.Execute(context.Background(), ReadSpec{Mode: ModeAtVersion, HasAtVersion: true, AtVersion: 0, OrderedKeys: keys[:1], Timeout: time.Second})
	if err0 != nil || code0 != http.StatusOK {
		t.Fatalf("AT_VERSION 0 failed: code=%d err=%v", code0, err0)
	}
	if err := ValidateReadV2Success(resp0, ModeAtVersion, keys[:1], &at0, nil, "c1", "node-1"); err != nil {
		t.Fatalf("AT_VERSION 0 validate failed: %v", err)
	}
	if resp0.Items[0].Status != "NEVER_MUTATED" || resp0.Barrier != nil || !resp0.StaleAllowed {
		t.Fatalf("AT_VERSION 0 unexpected item/label: %+v", resp0)
	}

	// LOCAL on leader still labeled LOCAL with no barrier proof (P09-API-07).
	respLoc, _, codeLoc, errLoc := svc.Execute(context.Background(), ReadSpec{Mode: ModeLocal, OrderedKeys: keys[:1], Timeout: time.Second})
	if errLoc != nil || codeLoc != http.StatusOK || !respLoc.StaleAllowed || respLoc.Barrier != nil || respLoc.Mode != "LOCAL" {
		t.Fatalf("LOCAL on leader mislabeled: code=%d err=%v resp=%+v", codeLoc, errLoc, respLoc)
	}

	// Memory reservation overflow rejects cleanly without leaking reservations.
	_, _, ovCode, ovErr := svc.Execute(context.Background(), ReadSpec{Mode: ModeLocal, OrderedKeys: keys, Timeout: time.Second})
	if ovErr != nil && ovCode != http.StatusServiceUnavailable {
		t.Fatalf("unexpected error code: %d %v", ovCode, ovErr)
	}
	if m := svc.Metrics(); m.ReservedResponseBytes != 0 || m.ActiveWorkers != 0 || m.ActiveStrongWaiters != 0 {
		t.Fatalf("leaked resources after completion: %+v", m)
	}

	// Checked estimate overflow protection.
	if _, err := CheckedEstimateReadV2ResponseBytes([][]byte{[]byte("a")}, [][]byte{make([]byte, 200)}, 100); err == nil {
		t.Fatal("expected limit exceeded for tiny maxCap")
	}
	var _ uint64 = math.MaxUint64
}

func TestP09VIEW03_LaterRootEarlierExactCut(t *testing.T) {
	sm := newTestMachineWithData(t) // boundary 4, A=875, del=DELETED
	bp := &fakeBarrierProposer{
		status: raft.EngineStatus{
			Healthy: true, Role: raft.RoleLeader, CurrentTerm: 1,
			ConsumedIndex: 3, LocalReadReady: true, LeaderAdmissionReady: true,
		},
		proposeFn: func(_ context.Context, _ uint64) (raft.ReadBarrierResult, error) {
			return raft.ReadBarrierResult{
				Token:              raft.ReadBarrierToken{Incarnation: 100, LeaderGen: 1, AttemptID: 1, Term: 1, Index: 2},
				Admitted:           true,
				Authorized:         true,
				BarrierIndex:       2, // A=1000, del=PRESENT("gone")
				BarrierTerm:        1,
				ObservedRoleAtAuth: raft.RoleLeader,
				ObservedTermAtAuth: 1,
			}, nil
		},
	}

	entered := make(chan struct{})
	release := make(chan struct{})
	svc, err := NewService(ServiceOptions{
		ClusterID: "c1", NodeID: "node-1", Incarnation: 100,
		Barriers: bp, Roots: sm,
		Hooks: &ServiceHooks{
			OnAfterBarrierAuthBeforeLookup: func(idx, _ uint64) {
				if idx == 2 {
					close(entered)
					<-release
				}
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer svc.Close()

	keys := [][]byte{[]byte("A"), []byte("del")}
	done := make(chan protocol.ReadV2Response, 1)
	errCh := make(chan error, 1)
	go func() {
		r, _, _, e := svc.Execute(context.Background(), ReadSpec{Mode: ModeLinearizable, OrderedKeys: keys, Timeout: 5 * time.Second})
		if e != nil {
			errCh <- e
			return
		}
		done <- r
	}()

	<-entered
	// Advance root further to boundary 5 recreating "del" and changing A="9999"
	b, _ := model.EncodeUserCommand(model.UserCommand{
		ClientID: model.ClientID{0x11},
		Sequence: 3,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("A"), []byte("9999")),
			model.NewPutMutation([]byte("del"), []byte("recreated")),
		},
	}, model.DefaultLimits())
	if _, err := sm.ApplyCommitted(statemachine.CommitDelivery{
		Incarnation: 100, Index: 5, Term: 1, Kind: wire.EntryKindUserTxn, Payload: b, PayloadSHA256: sha256.Sum256(b), CommitWatermark: 5,
	}); err != nil {
		t.Fatal(err)
	}
	close(release)

	select {
	case e := <-errCh:
		t.Fatalf("read failed: %v", e)
	case r := <-done:
		if uint64(r.SnapshotVersion) != 2 {
			t.Fatalf("expected cutoff 2 even on root 5, got %d", r.SnapshotVersion)
		}
		if *r.Items[0].Value != base64.StdEncoding.EncodeToString([]byte("1000")) || uint64(r.Items[0].MutationVersion) != 2 {
			t.Fatalf("expected A=1000@2, got %+v", r.Items[0])
		}
		if !r.Items[1].Found || *r.Items[1].Value != base64.StdEncoding.EncodeToString([]byte("gone")) {
			t.Fatalf("expected del=gone@2, got %+v", r.Items[1])
		}
	}
}

func TestP09VIEW09_VersionNotifierNoLostWakeupsAndBounds(t *testing.T) {
	n := NewVersionNotifier(7, 8)
	// Cross-incarnation advance must be ignored.
	n.Advance(99, 50)
	if n.Confirmed() != 0 {
		t.Fatal("cross-incarnation advance mutated confirmed boundary")
	}

	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		target := uint64(i + 1)
		wg.Add(1)
		go func(tgt uint64) {
			defer wg.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			got, err := n.WaitUntil(ctx, tgt)
			if err != nil {
				errs <- err
				return
			}
			if got < tgt {
				errs <- errors.New("woke before target")
			}
		}(target)
	}

	// Wait until all 8 waiters registered.
	deadline := time.Now().Add(time.Second)
	for n.Stats().ActiveWaiters < 8 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if n.Stats().ActiveWaiters != 8 {
		t.Fatalf("expected 8 active waiters, got %d", n.Stats().ActiveWaiters)
	}

	// 9th waiter rejected with overload.
	if _, err := n.WaitUntil(context.Background(), 10); err == nil {
		t.Fatal("expected waiter cap overload")
	}

	for b := uint64(1); b <= 8; b++ {
		n.Advance(7, b)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Fatalf("waiter error: %v", e)
	}
	st := n.Stats()
	if st.ActiveWaiters != 0 || st.Completed != 8 {
		t.Fatalf("unexpected notifier stats after drain: %+v", st)
	}

	// MarkFatal wakes passive waiters cleanly.
	fatalDone := make(chan error, 1)
	go func() {
		_, err := n.WaitUntil(context.Background(), 999)
		fatalDone <- err
	}()
	time.Sleep(5 * time.Millisecond)
	n.MarkFatal(model.NewError(model.ErrPoisoned, model.CategoryStorage, "test", "boom"))
	select {
	case err := <-fatalDone:
		if code, _ := model.ErrorCodeOf(err); code != model.ErrPoisoned {
			t.Fatalf("expected ErrPoisoned on fatal wake, got %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("fatal did not wake waiter")
	}
	// Close idempotent.
	n.Close()
	n.Close()
}

func FuzzDecodeReadV2Request(f *testing.F) {
	f.Add([]byte(`{"keys":["QQ=="]}`))
	f.Add([]byte(`{"mode":"AT_VERSION","at_version":"0","keys":["QQ=="]}`))
	f.Add([]byte(`{"mode":"LOCAL","min_version":"1","wait":true,"keys":["QQ=="]}`))
	f.Add([]byte(`{"mode":null,"keys":["QQ=="]}`))
	f.Add([]byte(`{}`))
	lim := model.DefaultLimits()
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _, _ = ParseReadV2Request(data, lim, "c1", 5*time.Second, 30*time.Second)
	})
}

func FuzzDecodeReadV2Response(f *testing.F) {
	sample := protocol.ReadV2Response{
		ProtocolVersion:  1,
		SemanticsEpoch:   protocol.SemanticsEpoch8,
		ClusterID:        "c1",
		NodeID:           "node-1",
		Incarnation:      1,
		Mode:             "LINEARIZABLE",
		StaleAllowed:     false,
		ConsistencyLabel: ModeLinearizable.ConsistencyLabel(),
		SnapshotVersion:  2,
		RetentionFloor:   0,
		Barrier: &protocol.BarrierAuthDTO{
			BarrierIndex: 2, BarrierTerm: 1, ObservedRoleAtAuth: "LEADER", ObservedTermAtAuth: 1, AttemptID: "rb-1-1",
		},
		Items: []protocol.ReadV2ItemDTO{{Key: "QQ==", Status: "NEVER_MUTATED"}},
	}
	b, _ := json.Marshal(sample)
	f.Add(b)
	f.Add([]byte(`{}`))
	f.Fuzz(func(_ *testing.T, data []byte) {
		var r protocol.ReadV2Response
		if err := decodeStrictNoNullJSON(data, &r); err == nil {
			_ = ValidateReadV2Success(r, Mode(r.Mode), [][]byte{[]byte("A")}, nil, nil, "c1", "node-1")
		}
	})
}

var _ = mvcc.StatusPresent
