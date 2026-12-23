package statemachine_test

import (
	"bytes"
	"crypto/sha256"
	"sync"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/session"
	"veritydb/internal/statemachine"
	"veritydb/internal/storage/mvcc"
	"veritydb/internal/transaction"
	"veritydb/internal/transport/wire"
)

func TestP08STA03_04AtomicCombinedPublicationAndPinnedImmutability(t *testing.T) {
	var (
		mu             sync.Mutex
		sawBeforePrep  bool
		sawAfterDelta  bool
		sawAfterSess   bool
		sawAfterPub    bool
		pinnedPreState statemachine.PublishedState
	)

	var m *statemachine.Machine
	var err error
	m, err = statemachine.NewMachine(statemachine.Options{
		Incarnation: 7,
		Hooks: &statemachine.TestHooks{
			OnBeforeClassify: func(index uint64, cid model.ClientID, seq model.Sequence) {
				if index == 2 {
					st, serr := m.Snapshot()
					if serr != nil {
						t.Errorf("Snapshot before classify: %v", serr)
					}
					mu.Lock()
					pinnedPreState = st
					sawBeforePrep = st.Boundary == 1 && st.Sessions.LastSequence(cid) == 0
					mu.Unlock()
				}
			},
			OnAfterUserDelta: func(index uint64, _ *mvcc.Root, _ *transaction.TerminalResult) {
				if index == 2 {
					// Even after user delta is prepared privately, published state must still show Boundary=1 and no mutation/session!
					st, _ := m.Snapshot()
					lrA, _ := st.Root.LookupLatest([]byte("A"))
					mu.Lock()
					sawAfterDelta = st.Boundary == 1 && bytes.Equal(lrA.Value, model.EncodeInt64(1000)) && st.Sessions.Stats().AcceptedRecordCount == 1
					mu.Unlock()
				}
			},
			OnAfterSessionPrep: func(index uint64, _ *mvcc.Root, _ *session.Table, decision string) {
				if index == 2 {
					// Even after session table is prepared privately, published state must remain atomically at Boundary=1!
					st, _ := m.Snapshot()
					lrA, _ := st.Root.LookupLatest([]byte("A"))
					mu.Lock()
					sawAfterSess = decision == session.DecisionAcceptedNew && st.Boundary == 1 && bytes.Equal(lrA.Value, model.EncodeInt64(1000)) && st.Sessions.Stats().AcceptedRecordCount == 1
					mu.Unlock()
				}
			},
			OnAfterPublishBeforeReturn: func(index uint64, _ *mvcc.Root, _ *transaction.TerminalResult) {
				if index == 2 {
					// Immediately after single atomic pointer swap, BOTH user mutations and session record are visible together.
					st, _ := m.Snapshot()
					lrA, _ := st.Root.LookupLatest([]byte("A"))
					lrB, _ := st.Root.LookupLatest([]byte("B"))
					mu.Lock()
					sawAfterPub = st.Boundary == 2 &&
						bytes.Equal(lrA.Value, model.EncodeInt64(875)) &&
						bytes.Equal(lrB.Value, model.EncodeInt64(425)) &&
						st.Sessions.Stats().AcceptedRecordCount == 2
					mu.Unlock()
				}
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	cidInit := model.ClientID{1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1}
	cidUser := model.ClientID{2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2}

	initCmd := model.UserCommand{
		ClientID:  cidInit,
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("A"), model.EncodeInt64(1000)), model.NewPutMutation([]byte("B"), model.EncodeInt64(300))},
	}
	initBytes, initSum := encodeTxnMust(t, initCmd)
	if _, err := m.ApplyCommitted(statemachine.CommitDelivery{Incarnation: 7, Index: 1, Term: 1, Kind: wire.EntryKindUserTxn, Payload: initBytes, PayloadSHA256: initSum, CommitWatermark: 1}); err != nil {
		t.Fatal(err)
	}

	xfer, _ := model.NewTransferCommand(cidUser, 1, []byte("A"), []byte("B"), 125, model.DefaultLimits())
	xferBytes, xferSum := encodeTxnMust(t, xfer)
	comp2, err := m.ApplyCommitted(statemachine.CommitDelivery{Incarnation: 7, Index: 2, Term: 1, Kind: wire.EntryKindUserTxn, Payload: xferBytes, PayloadSHA256: xferSum, CommitWatermark: 2})
	if err != nil {
		t.Fatal(err)
	}
	if comp2.SessionDecision != session.DecisionAcceptedNew || !comp2.EvalInvoked || uint64(comp2.Terminal.OutcomeVersion) != 2 {
		t.Fatalf("unexpected comp2: %+v", comp2)
	}

	if !sawBeforePrep || !sawAfterDelta || !sawAfterSess || !sawAfterPub {
		t.Fatalf("atomic seam flags failed: before=%v delta=%v sess=%v pub=%v", sawBeforePrep, sawAfterDelta, sawAfterSess, sawAfterPub)
	}

	// Mutate caller's returned CanonicalResult slice; internal retained record must stay untouched (P08-STA-04).
	savedCopy := bytes.Clone(comp2.CanonicalResult)
	comp2.CanonicalResult[0] = 'Z'

	// Replay exact transfer at index 3 -> must NOT invoke evaluator, must return untouched original 90-byte VDBRES01 with OutcomeVersion=2!
	comp3, err := m.ApplyCommitted(statemachine.CommitDelivery{Incarnation: 7, Index: 3, Term: 1, Kind: wire.EntryKindUserTxn, Payload: xferBytes, PayloadSHA256: xferSum, CommitWatermark: 3})
	if err != nil {
		t.Fatal(err)
	}
	if comp3.SessionDecision != session.DecisionAcceptedReplay || comp3.EvalInvoked || uint64(comp3.Terminal.OutcomeVersion) != 2 || comp3.AppliedVersion != 3 {
		t.Fatalf("unexpected replay comp3: %+v", comp3)
	}
	if !bytes.Equal(comp3.CanonicalResult, savedCopy) {
		t.Fatalf("mutating caller CanonicalResult corrupted retained session table")
	}

	// Verify pinned pre-transfer root & session table never changed.
	if pinnedPreState.Boundary != 1 || pinnedPreState.Sessions.LastSequence(cidUser) != 0 {
		t.Fatalf("pinned pre-state corrupted")
	}
	lrPreA, _ := pinnedPreState.Root.LookupLatest([]byte("A"))
	if !bytes.Equal(lrPreA.Value, model.EncodeInt64(1000)) {
		t.Fatalf("pinned pre-state A balance corrupted")
	}

	// Verify EvaluatorInvocations metric == 2 (init + transfer; replay did NOT invoke evaluator).
	mm, err := m.Metrics()
	if err != nil {
		t.Fatal(err)
	}
	if mm.EvaluatorInvocations != 2 || mm.AcceptedNewCount != 2 || mm.AcceptedReplayCount != 1 {
		t.Fatalf("unexpected metrics: %+v", mm)
	}

	// Verify VDBSTA08 combined export at boundary 3 vs historical cutoff 2.
	img3, err := m.ExportCombinedAt(3)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := session.DecodeAndValidateCombinedExport(img3.RawBytes, 0); err != nil {
		t.Fatalf("DecodeAndValidateCombinedExport(3): %v", err)
	}

	// P08-SEM-10: Inject corrupt session table -> affected replay must latch FatalErr without publishing boundary 4.
	stNow, _ := m.Snapshot()
	m.ReplaceSessionTableForTest(stNow.Sessions.CorruptForTest(cidUser, "drop_last_record"))
	if _, err := m.ApplyCommitted(statemachine.CommitDelivery{
		Incarnation: 7, Index: 4, Term: 1, Kind: wire.EntryKindUserTxn,
		Payload: xferBytes, PayloadSHA256: sha256.Sum256(xferBytes), CommitWatermark: 4,
	}); err == nil {
		t.Fatalf("corrupted session record must fail closed")
	}
	if m.FatalErr() == nil {
		t.Fatalf("expected latched FatalErr after corrupt session replay")
	}
	if b, _, err := m.PublishedApplied(); err == nil || b != 0 {
		t.Fatalf("halted machine must not report healthy PublishedApplied: b=%d err=%v", b, err)
	}
}
