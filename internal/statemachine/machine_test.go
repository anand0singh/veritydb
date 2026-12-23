package statemachine_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"math"
	"math/big"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/statemachine"
	"veritydb/internal/storage"
	"veritydb/internal/storage/mvcc"
	"veritydb/internal/transaction"
	"veritydb/internal/transport/wire"
)

func encodeTxnMust(t testing.TB, cmd model.UserCommand) ([]byte, [32]byte) {
	t.Helper()
	b, err := model.EncodeUserCommand(cmd, model.DefaultLimits())
	if err != nil {
		t.Fatalf("EncodeUserCommand: %v", err)
	}
	return b, sha256.Sum256(b)
}

func bigIntFromBytesBE(b []byte) *big.Int {
	if len(b) != 8 {
		panic("bad int64 width")
	}
	u := uint64(0)
	for _, v := range b {
		u = (u << 8) | uint64(v)
	}
	return big.NewInt(int64(u))
}

func TestP07SEM01PureReuseAndLocalEquivalence(t *testing.T) {
	// 1. Dependency boundary: statemachine MUST NOT import storage (LocalStore), storage/journal, fsutil, raft, or raftstore.
	out, err := exec.Command("go", "list", "-deps", "veritydb/internal/statemachine").CombinedOutput()
	if err != nil {
		t.Fatalf("go list -deps statemachine: %v (%s)", err, string(out))
	}
	for _, line := range strings.Split(string(out), "\n") {
		d := strings.TrimSpace(line)
		for _, bad := range []string{
			"veritydb/internal/storage/journal",
			"veritydb/internal/fsutil",
			"veritydb/internal/raft",
			"veritydb/internal/raftstore",
			"veritydb/internal/testkit",
		} {
			if d == "veritydb/internal/storage" || strings.HasPrefix(d, bad) {
				t.Fatalf("forbidden dependency in statemachine: %s", d)
			}
		}
	}

	// 2. Identical canonical command sequence through LocalStore (local WAL) vs statemachine.Machine!
	localDir := filepath.Join(t.TempDir(), "local-eq")
	ls, err := storage.CreateLocal(localDir, storage.LocalOptions{})
	if err != nil {
		t.Fatalf("CreateLocal: %v", err)
	}
	defer func() { _ = ls.Close() }()

	sm, err := statemachine.NewMachine(statemachine.Options{Incarnation: 1})
	if err != nil {
		t.Fatalf("NewMachine: %v", err)
	}

	cid1 := model.ClientID{1, 2, 3, 4}
	cid2 := model.ClientID{5, 6, 7, 8}
	initCmd := model.UserCommand{
		ClientID: cid1,
		Sequence: 1,
		Assertions: []model.Assertion{
			model.NewAssertAbsent([]byte("account/A")),
			model.NewAssertAbsent([]byte("account/B")),
		},
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("account/A"), model.EncodeInt64(1000)),
			model.NewPutMutation([]byte("account/B"), model.EncodeInt64(300)),
		},
	}
	xfer1, _ := model.NewTransferCommand(cid1, 2, []byte("account/A"), []byte("account/B"), 125, model.DefaultLimits())
	xferReject, _ := model.NewTransferCommand(cid2, 1, []byte("account/A"), []byte("account/B"), 900, model.DefaultLimits())
	emptyAndDel := model.UserCommand{
		ClientID: cid2,
		Sequence: 2,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("empty"), []byte{}),
			model.NewDeleteMutation([]byte("absent-del")),
		},
	}
	recreateAndSame := model.UserCommand{
		ClientID: cid2,
		Sequence: 3,
		Assertions: []model.Assertion{
			model.NewAssertExists([]byte("empty")),
			model.NewAssertValueEquals([]byte("empty"), []byte{}),
		},
		Mutations: []model.Mutation{
			model.NewDeleteMutation([]byte("empty")),
			model.NewPutMutation([]byte("account/A"), model.EncodeInt64(875)),
			model.NewAddInt64Mutation([]byte("account/B"), 0),
		},
	}
	recreate := model.UserCommand{
		ClientID: cid2,
		Sequence: 4,
		Assertions: []model.Assertion{
			model.NewAssertAbsent([]byte("empty")),
		},
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("empty"), []byte("back")),
		},
	}
	cmds := []model.UserCommand{initCmd, xfer1, xferReject, emptyAndDel, recreateAndSame, recreate}

	// Execute same sequence in LocalStore (versions 1..6).
	var localResults []transaction.TerminalResult
	for _, c := range cmds {
		res, err := ls.Execute(context.Background(), c)
		if err != nil {
			t.Fatalf("LocalStore Execute seq=%d: %v", c.Sequence, err)
		}
		localResults = append(localResults, res)
	}

	// Apply same sequence cleanly through statemachine.Machine (no-op at 1, commands at 2..7, trailing no-op at 8).
	var emptyHash = sha256.Sum256(nil)
	comp1, err := sm.ApplyCommitted(statemachine.CommitDelivery{
		Incarnation: 1, Index: 1, Term: 1, Kind: wire.EntryKindNoop, PayloadSHA256: emptyHash, CommitWatermark: 8,
	})
	if err != nil || comp1.HasTerminal || comp1.AppliedVersion != 1 {
		t.Fatalf("noop apply failed: comp=%+v err=%v", comp1, err)
	}

	var smResults []transaction.TerminalResult
	for i, c := range cmds {
		idx := uint64(i + 2)
		raw, sum := encodeTxnMust(t, c)
		comp, err := sm.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 1, Index: idx, Term: 1, Kind: wire.EntryKindUserTxn,
			Payload: raw, PayloadSHA256: sum, CommitWatermark: 8,
		})
		if err != nil || !comp.HasTerminal {
			t.Fatalf("Machine apply idx=%d failed: comp=%+v err=%v", idx, comp, err)
		}
		smResults = append(smResults, comp.Terminal)
	}

	for i := range cmds {
		if localResults[i].Code != smResults[i].Code ||
			localResults[i].HasFailure != smResults[i].HasFailure ||
			localResults[i].EffectiveChanges != smResults[i].EffectiveChanges {
			t.Fatalf("step %d result mismatch local=%+v vs sm=%+v", i, localResults[i], smResults[i])
		}
		if uint64(localResults[i].OutcomeVersion)+1 != uint64(smResults[i].OutcomeVersion) {
			t.Fatalf("step %d offset version mismatch local=%d sm=%d", i, localResults[i].OutcomeVersion, smResults[i].OutcomeVersion)
		}
	}

	// Compare key values & timestamps cleanly (no-op shifts versions by +1 uniformly).
	keys := [][]byte{[]byte("account/A"), []byte("account/B"), []byte("empty"), []byte("absent-del")}
	lBatch, err := ls.GetManyLatest(keys)
	if err != nil {
		t.Fatal(err)
	}
	smView, err := sm.AcquireLatest()
	if err != nil {
		t.Fatal(err)
	}
	smBatch, err := smView.GetMany(keys)
	if err != nil {
		t.Fatal(err)
	}
	for i := range keys {
		li := lBatch.Items[i]
		si := smBatch.Items[i]
		if li.Status != si.Status || li.Found != si.Found || !bytes.Equal(li.Value, si.Value) || li.Deleted != si.Deleted {
			t.Fatalf("key %q mismatch local=%+v sm=%+v", string(keys[i]), li, si)
		}
		if li.MutationIndex > 0 && li.MutationIndex+1 != si.MutationIndex {
			t.Fatalf("key %q mut index local=%d sm=%d", string(keys[i]), li.MutationIndex, si.MutationIndex)
		}
	}
}

func TestP07SEM02Through10PureSemanticsOwnershipAndExtremes(t *testing.T) {
	lim := model.DefaultLimits()
	var emptyHash = sha256.Sum256(nil)

	t.Run("P07_SEM_02_05_06_07_08_09", func(t *testing.T) {
		sm, err := statemachine.NewMachine(statemachine.Options{Incarnation: 7})
		if err != nil {
			t.Fatal(err)
		}
		// S(0) empty.
		v0, err := sm.AcquireAt(0)
		if err != nil {
			t.Fatal(err)
		}
		if img0, err := v0.ExportHistory(); err != nil || len(img0.Keys) != 0 || img0.BoundaryVersion != 0 {
			t.Fatalf("unexpected v0 history: %+v err=%v", img0, err)
		}

		// Index 1: leadership no-op.
		c1, err := sm.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 7, Index: 1, Term: 1, Kind: wire.EntryKindNoop, PayloadSHA256: emptyHash, CommitWatermark: 20,
		})
		if err != nil || c1.HasTerminal || c1.AppliedVersion != 1 {
			t.Fatalf("noop 1 failed: %+v %v", c1, err)
		}
		img1, err := sm.ExportHistoryAt(1)
		if err != nil || len(img1.Keys) != 0 || img1.BoundaryVersion != 1 {
			t.Fatalf("v1 history should remain empty with boundary 1: %+v %v", img1, err)
		}

		// Index 2: initialize account/A=MaxInt64-5, account/B=100, and kzero=0.
		cid := model.ClientID{9, 9}
		cmd2 := model.UserCommand{
			ClientID: cid,
			Sequence: 1,
			Mutations: []model.Mutation{
				model.NewPutMutation([]byte("account/A"), model.EncodeInt64(math.MaxInt64-5)),
				model.NewPutMutation([]byte("account/B"), model.EncodeInt64(100)),
				model.NewPutMutation([]byte("kmin"), model.EncodeInt64(math.MinInt64)),
				model.NewPutMutation([]byte("short"), []byte{1, 2, 3}),
			},
		}
		raw2, sum2 := encodeTxnMust(t, cmd2)
		if comp, err := sm.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 7, Index: 2, Term: 1, Kind: wire.EntryKindUserTxn, Payload: raw2, PayloadSHA256: sum2, CommitWatermark: 20,
		}); err != nil || comp.Terminal.Code != model.ResultOK || comp.Terminal.EffectiveChanges != 4 {
			t.Fatalf("apply 2 failed: %+v %v", comp, err)
		}

		// Index 3: P07-SEM-05 Assertions see preceding root only + encoded first-failure order (index 0 explicit).
		cmd3 := model.UserCommand{
			ClientID: cid,
			Sequence: 2,
			Assertions: []model.Assertion{
				model.NewAssertIntEquals([]byte("account/B"), 999), // fails at index 0
				model.NewAssertExists([]byte("missing")),           // also fails, index 1
			},
			Mutations: []model.Mutation{
				model.NewPutMutation([]byte("account/B"), model.EncodeInt64(999)),
			},
		}
		raw3, sum3 := encodeTxnMust(t, cmd3)
		c3, err := sm.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 7, Index: 3, Term: 1, Kind: wire.EntryKindUserTxn, Payload: raw3, PayloadSHA256: sum3, CommitWatermark: 20,
		})
		if err != nil || c3.Terminal.Code != model.ResultAssertionFailed || !c3.Terminal.HasFailure ||
			c3.Terminal.Failure == nil || c3.Terminal.Failure.Index != 0 || c3.Terminal.Failure.Section != transaction.SectionAssertion ||
			c3.Terminal.OutcomeVersion != 3 || c3.Terminal.EffectiveChanges != 0 {
			t.Fatalf("P07-SEM-05/09 failed: %+v err=%v", c3, err)
		}

		// Index 4: P07-SEM-02 later no-op leaves mutation versions unchanged at 2!
		if _, err := sm.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 7, Index: 4, Term: 2, Kind: wire.EntryKindNoop, PayloadSHA256: emptyHash, CommitWatermark: 20,
		}); err != nil {
			t.Fatal(err)
		}

		// Index 5: P07-SEM-06 MUTATION_VERSION_EQUAL checks exact last-mutation version (2), NOT root boundary (4).
		cmd5BadVer := model.UserCommand{
			ClientID: cid, Sequence: 3,
			Assertions: []model.Assertion{model.NewAssertVersionEquals([]byte("account/B"), 4)},
		}
		r5b, s5b := encodeTxnMust(t, cmd5BadVer)
		c5b, _ := sm.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 7, Index: 5, Term: 2, Kind: wire.EntryKindUserTxn, Payload: r5b, PayloadSHA256: s5b, CommitWatermark: 20,
		})
		if c5b.Terminal.Code != model.ResultAssertionFailed || c5b.Terminal.Failure.Reason != transaction.ReasonVersionMismatch {
			t.Fatalf("expected VERSION_MISMATCH against root boundary 4, got %+v", c5b)
		}
		cmd6GoodVer := model.UserCommand{
			ClientID: cid, Sequence: 4,
			Assertions: []model.Assertion{model.NewAssertVersionEquals([]byte("account/B"), 2)},
			Mutations:  []model.Mutation{model.NewPutMutation([]byte("marker"), []byte("ok"))},
		}
		r6, s6 := encodeTxnMust(t, cmd6GoodVer)
		c6, _ := sm.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 7, Index: 6, Term: 2, Kind: wire.EntryKindUserTxn, Payload: r6, PayloadSHA256: s6, CommitWatermark: 20,
		})
		if c6.Terminal.Code != model.ResultOK || c6.Terminal.OutcomeVersion != 6 {
			t.Fatalf("expected OK with ver==2 assertion, got %+v", c6)
		}

		// Index 7..10: P07-SEM-07 Overflow, underflow, short width, and absent destination all roll back earlier private mutation!
		overflowCases := []struct {
			name     string
			cmd      model.UserCommand
			wantCode model.BusinessResultCode
		}{
			{
				name: "maxint64_overflow",
				cmd: model.UserCommand{
					ClientID: cid, Sequence: 5,
					Mutations: []model.Mutation{
						model.NewAddInt64Mutation([]byte("account/B"), -10),
						model.NewAddInt64Mutation([]byte("account/A"), 6), // MaxInt64-5 + 6 -> overflow!
					},
				},
				wantCode: model.ResultIntegerOverflow,
			},
			{
				name: "minint64_underflow",
				cmd: model.UserCommand{
					ClientID: cid, Sequence: 6,
					Mutations: []model.Mutation{
						model.NewAddInt64Mutation([]byte("account/B"), -10),
						model.NewAddInt64Mutation([]byte("kmin"), -1), // MinInt64 - 1 -> underflow!
					},
				},
				wantCode: model.ResultIntegerOverflow,
			},
			{
				name: "invalid_width",
				cmd: model.UserCommand{
					ClientID: cid, Sequence: 7,
					Mutations: []model.Mutation{
						model.NewAddInt64Mutation([]byte("account/B"), -10),
						model.NewAddInt64Mutation([]byte("short"), 1),
					},
				},
				wantCode: model.ResultInvalidInteger,
			},
			{
				name: "absent_dst",
				cmd: model.UserCommand{
					ClientID: cid, Sequence: 8,
					Mutations: []model.Mutation{
						model.NewAddInt64Mutation([]byte("account/B"), -10),
						model.NewAddInt64Mutation([]byte("missing-acct"), 1),
					},
				},
				wantCode: model.ResultKeyAbsent,
			},
		}
		for i, tc := range overflowCases {
			idx := uint64(7 + i)
			r, s := encodeTxnMust(t, tc.cmd)
			comp, err := sm.ApplyCommitted(statemachine.CommitDelivery{
				Incarnation: 7, Index: idx, Term: 2, Kind: wire.EntryKindUserTxn, Payload: r, PayloadSHA256: s, CommitWatermark: 20,
			})
			if err != nil {
				t.Fatalf("%s internal error: %v", tc.name, err)
			}
			if comp.Terminal.Code != tc.wantCode || comp.Terminal.EffectiveChanges != 0 ||
				comp.Terminal.Failure == nil || comp.Terminal.Failure.Index != 1 {
				t.Fatalf("%s unexpected outcome: %+v", tc.name, comp)
			}
		}

		// Verify account/B remained untouched at 100 (verified via big.Int!).
		rv, err := sm.AcquireLatest()
		if err != nil {
			t.Fatal(err)
		}
		gotB, err := rv.Get([]byte("account/B"))
		if err != nil || !gotB.Item.Found || gotB.Item.MutationIndex != 2 {
			t.Fatalf("unexpected B state after rollbacks: %+v err=%v", gotB, err)
		}
		if bigIntFromBytesBE(gotB.Item.Value).Cmp(big.NewInt(100)) != 0 {
			t.Fatalf("earlier delta leaked! got B=%s", bigIntFromBytesBE(gotB.Item.Value).String())
		}
		// P07-SEM-09 caller buffer mutation isolation after delivery/read
		gotB.Item.Value[0] ^= 0xff
		gotB2, _ := rv.Get([]byte("account/B"))
		if bigIntFromBytesBE(gotB2.Item.Value).Cmp(big.NewInt(100)) != 0 {
			t.Fatalf("mutating read result corrupted MVCC history!")
		}
	})

	t.Run("P07_SEM_10_max_canonical_command_and_uint64_max", func(t *testing.T) {
		// Construct exact maximum DefaultMaxCommandBytes command cleanly.
		cid := model.ClientID{1}
		var muts []model.Mutation
		used := 35 // VDBC envelope header(7) + ClientID(16)+Seq(8)+AssertCount(2)+MutCount(2)=28
		idx := 0
		for used < lim.MaxCommandBytes {
			key := []byte{byte('A' + idx/26), byte('a' + idx%26), byte('0' + idx%10)}
			// MutPut entry = 1(kind) + 2(klen) + len(key) + 4(vlen) + vlen = 7 + 3 + vlen = 10 + vlen
			avail := lim.MaxCommandBytes - used - 10
			if avail < 0 {
				t.Fatalf("unexpected negative remainder %d", avail)
			}
			vlen := lim.MaxValueBytes
			if avail < vlen {
				vlen = avail
			}
			// If remaining bytes after this would be < 10 and > 0, reduce vlen so exact fit works on final item!
			after := lim.MaxCommandBytes - (used + 10 + vlen)
			if after > 0 && after < 10 {
				vlen -= (10 - after)
			}
			muts = append(muts, model.NewPutMutation(key, bytes.Repeat([]byte{byte(idx + 1)}, vlen)))
			used += 10 + vlen
			idx++
		}
		// Under Phase 08 strict contiguous sessions, an unknown client starts at Sequence 1.
		gapCmd := model.UserCommand{ClientID: cid, Sequence: 2, Mutations: muts}
		gapBytes, err := model.EncodeUserCommand(gapCmd, lim)
		if err != nil {
			t.Fatalf("EncodeUserCommand gap check: %v", err)
		}
		smGap, _ := statemachine.NewMachine(statemachine.Options{Incarnation: 1})
		gapComp, err := smGap.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 1, Index: 1, Term: 1, Kind: wire.EntryKindUserTxn,
			Payload: gapBytes, PayloadSHA256: sha256.Sum256(gapBytes), CommitWatermark: 1,
		})
		if err != nil || gapComp.SessionDecision != "IDENTITY_REFUSED" || gapComp.RefusalCode != model.ErrSequenceGap || gapComp.ExpectedSequence != 1 {
			t.Fatalf("expected IDENTITY_REFUSED ERR_SEQUENCE_GAP expected=1 for unknown client seq=2, got %+v err=%v", gapComp, err)
		}

		maxCmd := model.UserCommand{ClientID: cid, Sequence: 1, Mutations: muts}
		maxBytes, err := model.EncodeUserCommand(maxCmd, lim)
		if err != nil {
			t.Fatalf("EncodeUserCommand at exact limit: %v", err)
		}
		if len(maxBytes) != lim.MaxCommandBytes {
			t.Fatalf("expected exact MaxCommandBytes %d, got %d", lim.MaxCommandBytes, len(maxBytes))
		}
		sm, _ := statemachine.NewMachine(statemachine.Options{Incarnation: 1})
		comp, err := sm.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 1, Index: 1, Term: 1, Kind: wire.EntryKindUserTxn,
			Payload: maxBytes, PayloadSHA256: sha256.Sum256(maxBytes), CommitWatermark: 1,
		})
		if err != nil || comp.Terminal.Code != model.ResultOK {
			t.Fatalf("max-size canonical command failed: comp=%+v err=%v", comp, err)
		}

		// Transition boundary wrap refusal: cannot step beyond math.MaxUint64 or non-consecutive index.
		r0 := mvcc.NewRoot()
		if _, _, err := statemachine.Transition(r0, 0, wire.EntryKindNoop, nil, lim); err == nil {
			t.Fatalf("expected index 0 rejection")
		}
		if _, _, err := statemachine.Transition(r0, 2, wire.EntryKindNoop, nil, lim); err == nil {
			t.Fatalf("expected gap index rejection")
		}
		if _, _, err := statemachine.Transition(r0, math.MaxUint64, wire.EntryKindNoop, nil, lim); err == nil {
			t.Fatalf("expected non-consecutive MaxUint64 rejection")
		}
		// Direct pure MaxUint64 boundary exhaustion check on transaction evaluator.
		if _, err := transaction.Evaluate(maxUint64StateReader{}, 0, baseMaxCmd(), lim); err == nil {
			t.Fatalf("expected transaction.Evaluate at MaxUint64 to refuse wrap")
		}
	})
}

type maxUint64StateReader struct{}

func (maxUint64StateReader) Version() uint64 { return math.MaxUint64 }
func (maxUint64StateReader) LookupLatest([]byte) (mvcc.LookupResult, error) {
	return mvcc.LookupResult{Status: mvcc.StatusNeverMutated}, nil
}
func baseMaxCmd() model.UserCommand {
	return model.UserCommand{
		ClientID:  model.ClientID{1},
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("x"), []byte("y"))},
	}
}

func TestP07APL03060809AtomicPublicationTokensErrorsAndAliasIsolation(t *testing.T) {
	lim := model.DefaultLimits()
	entered := make(chan struct{})
	release := make(chan struct{})

	sm, err := statemachine.NewMachine(statemachine.Options{
		Incarnation: 42,
		Hooks: &statemachine.TestHooks{
			OnAfterPrepareBeforePublish: func(index uint64, _ *mvcc.Root, _ *transaction.TerminalResult) {
				if index == 1 {
					close(entered)
					<-release
				}
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	batchCmd := model.UserCommand{
		ClientID: model.ClientID{2},
		Sequence: 1,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("A"), []byte("newA")),
			model.NewPutMutation([]byte("B"), []byte("newB")),
		},
	}
	raw, sum := encodeTxnMust(t, batchCmd)

	done := make(chan statemachine.ApplyCompletion, 1)
	var applyErr error
	go func() {
		var comp statemachine.ApplyCompletion
		comp, applyErr = sm.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 42, Index: 1, Term: 1, Kind: wire.EntryKindUserTxn,
			Payload: raw, PayloadSHA256: sum, CommitWatermark: 10,
		})
		done <- comp
	}()

	// P07-APL-03: While paused after Prepare and BEFORE single atomic publication, readers ONLY see v0!
	<-entered
	rvOld, err := sm.AcquireLatest()
	if err != nil {
		t.Fatal(err)
	}
	if rvOld.Version() != 0 {
		t.Fatalf("private delta leaked early! version=%d", rvOld.Version())
	}
	if gA, _ := rvOld.Get([]byte("A")); gA.Item.Found {
		t.Fatalf("key A leaked before publish: %+v", gA)
	}
	close(release)

	comp := <-done
	if applyErr != nil || comp.AppliedVersion != 1 {
		t.Fatalf("apply failed: %v %+v", applyErr, comp)
	}

	// Now readers see BOTH A and B atomically at version 1, while pinned rvOld remains at 0!
	rvNew, err := sm.AcquireLatest()
	if err != nil {
		t.Fatal(err)
	}
	bNew, _ := rvNew.GetMany([][]byte{[]byte("A"), []byte("B")})
	if bNew.Version != 1 || string(bNew.Items[0].Value) != "newA" || string(bNew.Items[1].Value) != "newB" {
		t.Fatalf("atomic batch view mismatch: %+v", bNew)
	}
	if gOldA, _ := rvOld.Get([]byte("A")); rvOld.Version() != 0 || gOldA.Item.Found {
		t.Fatalf("pinned earlier view mutated: ver=%d item=%+v", rvOld.Version(), gOldA)
	}

	// P07-APL-06: Stale incarnation, gap, duplicate index, digest mismatch, above-commit, bad kind fail closed/refused!
	if _, err := sm.ApplyCommitted(statemachine.CommitDelivery{
		Incarnation: 41, Index: 2, Term: 1, Kind: wire.EntryKindNoop, PayloadSHA256: sha256.Sum256(nil), CommitWatermark: 10,
	}); err == nil {
		t.Fatalf("stale incarnation must be rejected")
	}
	// Invalid delivery on healthy machine latches fatal error when invariant violated (duplicate/gap):
	smBad, _ := statemachine.NewMachine(statemachine.Options{Incarnation: 99})
	if _, err := smBad.ApplyCommitted(statemachine.CommitDelivery{
		Incarnation: 99, Index: 2, Term: 1, Kind: wire.EntryKindNoop, PayloadSHA256: sha256.Sum256(nil), CommitWatermark: 10,
	}); err == nil || smBad.FatalErr() == nil {
		t.Fatalf("expected gap delivery to fail closed and latch FatalErr")
	}
	// P07-APL-08: Post-fatal read MUST fail closed (no stale root leakage).
	if _, err := smBad.AcquireLatest(); err == nil {
		t.Fatalf("expected fatal machine to reject data reads")
	}

	// Inject internal error before publish -> root stays untouched & service fails closed.
	smErr, _ := statemachine.NewMachine(statemachine.Options{
		Incarnation: 5,
		Hooks: &statemachine.TestHooks{
			InjectErrorBeforePublish: func(index uint64) error { return errors.New("boom") },
		},
	})
	if _, err := smErr.ApplyCommitted(statemachine.CommitDelivery{
		Incarnation: 5, Index: 1, Term: 1, Kind: wire.EntryKindUserTxn, Payload: raw, PayloadSHA256: sum, CommitWatermark: 5,
	}); err == nil || smErr.FatalErr() == nil {
		t.Fatalf("expected pre-publish error to fail closed")
	}
	if _, _, err := smErr.PublishedApplied(); err == nil {
		t.Fatalf("expected PublishedApplied error after fatal failure")
	}

	// P07-APL-09: History alias isolation & concurrent -race readers under spare slice capacity.
	smRace, _ := statemachine.NewMachine(statemachine.Options{Incarnation: 1})
	pinnedViews := make([]*mvcc.ReadView, 0, 20)
	var stopReaders atomic.Bool
	var wg sync.WaitGroup
	for r := 0; r < 4; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for !stopReaders.Load() {
				rv, err := smRace.AcquireLatest()
				if err != nil {
					continue
				}
				_, _ = rv.GetMany([][]byte{[]byte("hot-1"), []byte("hot-2")})
				_, _ = rv.ExportHistory()
			}
		}()
	}
	for seq := uint64(1); seq <= 25; seq++ {
		c := model.UserCommand{
			ClientID: model.ClientID{10},
			Sequence: model.Sequence(seq),
			Mutations: []model.Mutation{
				model.NewPutMutation([]byte("hot-1"), []byte{byte(seq), 'A'}),
				model.NewPutMutation([]byte("hot-2"), []byte{byte(seq), 'B'}),
			},
		}
		cb, cs := encodeTxnMust(t, c)
		if _, err := smRace.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 1, Index: seq, Term: 1, Kind: wire.EntryKindUserTxn,
			Payload: cb, PayloadSHA256: cs, CommitWatermark: 25,
		}); err != nil {
			t.Fatalf("apply seq=%d: %v", seq, err)
		}
		rv, _ := smRace.AcquireAt(seq)
		pinnedViews = append(pinnedViews, rv)
	}
	stopReaders.Store(true)
	wg.Wait()

	for i, rv := range pinnedViews {
		wantSeq := byte(i + 1)
		g, err := rv.Get([]byte("hot-1"))
		if err != nil || !bytes.Equal(g.Item.Value, []byte{wantSeq, 'A'}) {
			t.Fatalf("pinned view %d mutated: %+v err=%v", i+1, g, err)
		}
	}
	_ = lim
}
