package rsmoracle_test

import (
	"crypto/sha256"
	"math"
	"strings"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/statemachine"
	"veritydb/internal/testkit/rsmoracle"
	"veritydb/internal/transaction"
	"veritydb/internal/transport/wire"
)

func encodeCmd(t *testing.T, cmd model.UserCommand) []byte {
	t.Helper()
	b, err := model.EncodeUserCommand(cmd, model.DefaultLimits())
	if err != nil {
		t.Fatalf("EncodeUserCommand: %v", err)
	}
	return b
}

func TestRefEvaluatorMatchesStateMachineAcrossEdgeCases(t *testing.T) {
	limits := model.DefaultLimits()
	m, err := statemachine.NewMachine(statemachine.Options{Incarnation: 1, Limits: limits})
	if err != nil {
		t.Fatal(err)
	}
	eval := rsmoracle.NewRefEvaluator(limits)

	cID := model.ClientID{1, 2, 3}
	binKey := []byte{0x00, 0xff, 'k', 0x01}

	entries := []struct {
		idx     uint64
		term    uint64
		kind    wire.EntryKind
		payload []byte
	}{
		{1, 1, wire.EntryKindNoop, nil},
		{2, 1, wire.EntryKindUserTxn, encodeCmd(t, model.UserCommand{
			ClientID:  cID,
			Sequence:  1,
			Mutations: []model.Mutation{model.NewPutMutation([]byte("A"), model.EncodeInt64(1000)), model.NewPutMutation([]byte("B"), model.EncodeInt64(300))},
		})},
		{3, 1, wire.EntryKindUserTxn, encodeCmd(t, mustTransfer(t, cID, 2, []byte("A"), []byte("B"), 125))},
		// Business rejection: A=875 < 900 -> occupies index 4, history unchanged.
		{4, 1, wire.EntryKindUserTxn, encodeCmd(t, mustTransfer(t, cID, 3, []byte("A"), []byte("B"), 900))},
		// Overflow rollback near MaxInt64: set max, add +1 -> INTEGER_OVERFLOW rollback.
		{5, 1, wire.EntryKindUserTxn, encodeCmd(t, model.UserCommand{
			ClientID:  cID,
			Sequence:  4,
			Mutations: []model.Mutation{model.NewPutMutation([]byte("M"), model.EncodeInt64(math.MaxInt64)), model.NewPutMutation(binKey, []byte{})},
		})},
		{6, 1, wire.EntryKindUserTxn, encodeCmd(t, model.UserCommand{
			ClientID:  cID,
			Sequence:  5,
			Mutations: []model.Mutation{model.NewAddInt64Mutation([]byte("M"), 1)},
		})},
		// Absent delete (no new record) + present delete + recreate.
		{7, 1, wire.EntryKindUserTxn, encodeCmd(t, model.UserCommand{
			ClientID:  cID,
			Sequence:  6,
			Mutations: []model.Mutation{model.NewDeleteMutation([]byte("never")), model.NewDeleteMutation(binKey)},
		})},
		{8, 1, wire.EntryKindUserTxn, encodeCmd(t, model.UserCommand{
			ClientID:  cID,
			Sequence:  7,
			Mutations: []model.Mutation{model.NewPutMutation(binKey, []byte("reborn"))},
		})},
	}

	for _, e := range entries {
		sum := sha256.Sum256(e.payload)
		comp, err := m.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation:     1,
			Index:           e.idx,
			Term:            e.term,
			Kind:            e.kind,
			Payload:         e.payload,
			PayloadSHA256:   sum,
			CommitWatermark: e.idx,
		})
		if err != nil {
			t.Fatalf("machine apply %d: %v", e.idx, err)
		}
		refOut, err := eval.ApplyEntry(e.idx, e.term, e.kind, e.payload)
		if err != nil {
			t.Fatalf("eval apply %d: %v", e.idx, err)
		}
		if comp.HasTerminal != refOut.HasUserResult {
			t.Fatalf("idx %d HasTerminal=%v != oracle %v", e.idx, comp.HasTerminal, refOut.HasUserResult)
		}
		if comp.HasTerminal {
			got := toObservedOutcome(comp.Terminal)
			if !got.Equal(refOut.Outcome) {
				t.Fatalf("idx %d outcome mismatch: got=%+v want=%+v", e.idx, got, refOut.Outcome)
			}
		}

		// Compare canonical VDB-DIAG-01 & VDB-HISTORY-01 digests at every boundary!
		diagImg, err := m.ExportCurrentAt(e.idx)
		if err != nil {
			t.Fatal(err)
		}
		refDiag, err := eval.DiagDigestAt(e.idx)
		if err != nil {
			t.Fatal(err)
		}
		if diagImg.SHA256 != refDiag {
			t.Fatalf("idx %d diag digest mismatch", e.idx)
		}

		histImg, err := m.ExportHistoryAt(e.idx)
		if err != nil {
			t.Fatal(err)
		}
		refHist, err := eval.HistoryDigestAt(e.idx)
		if err != nil {
			t.Fatal(err)
		}
		if histImg.SHA256 != refHist {
			t.Fatalf("idx %d history digest mismatch", e.idx)
		}

		// Compare sampled keys directly (A, B, M, binKey, never).
		rv, err := m.AcquireAt(e.idx)
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range [][]byte{[]byte("A"), []byte("B"), []byte("M"), binKey, []byte("never")} {
			gotLR, err := rv.Get(k)
			if err != nil {
				t.Fatal(err)
			}
			wantKV, err := eval.LookupAt(e.idx, k)
			if err != nil {
				t.Fatal(err)
			}
			if string(gotLR.Item.Status) != string(wantKV.Status) || gotLR.Item.Found != wantKV.Found ||
				gotLR.Item.MutationIndex != wantKV.MutationIndex || gotLR.Item.TombstoneVersion != wantKV.TombstoneVersion {
				t.Fatalf("idx %d key %x lookup mismatch: mvcc=%+v oracle=%+v", e.idx, k, gotLR.Item, wantKV)
			}
		}
	}
}

func TestP07INT07CheckerNegativeControlsAndPositiveValidTraces(t *testing.T) {
	limits := model.DefaultLimits()
	voters := []string{"node-1", "node-2", "node-3"}
	cID := model.ClientID{9, 9}

	initPayload := encodeCmd(t, model.UserCommand{
		ClientID:  cID,
		Sequence:  1,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("A"), model.EncodeInt64(1000)), model.NewPutMutation([]byte("B"), model.EncodeInt64(300))},
	})
	xferPayload := encodeCmd(t, mustTransfer(t, cID, 2, []byte("A"), []byte("B"), 125))
	noopPayload := []byte(nil)

	e1 := rsmoracle.MakeCommittedEntry(1, 1, wire.EntryKindNoop, noopPayload)
	e2 := rsmoracle.MakeCommittedEntry(2, 1, wire.EntryKindUserTxn, initPayload)
	e3 := rsmoracle.MakeCommittedEntry(3, 1, wire.EntryKindUserTxn, xferPayload)

	buildNodes := func(logs []rsmoracle.CommittedEntry, commit1, pub1, con1 uint64) map[string]rsmoracle.NodeRSMState {
		return map[string]rsmoracle.NodeRSMState{
			"node-1": {NodeID: "node-1", Incarnation: 1, Healthy: true, Role: "LEADER", CurrentTerm: 1, LastLogIndex: uint64(len(logs)), CommitIndex: commit1, PublishedApplied: pub1, ConsumedIndex: con1, Entries: logs},
			"node-2": {NodeID: "node-2", Incarnation: 1, Healthy: true, Role: "FOLLOWER", CurrentTerm: 1, LastLogIndex: uint64(len(logs)), CommitIndex: commit1, PublishedApplied: con1, ConsumedIndex: con1, Entries: logs},
			"node-3": {NodeID: "node-3", Incarnation: 1, Healthy: true, Role: "FOLLOWER", CurrentTerm: 1, LastLogIndex: uint64(len(logs)), CommitIndex: 0, PublishedApplied: 0, ConsumedIndex: 0, Entries: logs},
		}
	}

	// Negative Control 1: terminal selection before root publication.
	t.Run("reject_terminal_before_publication", func(t *testing.T) {
		chk := rsmoracle.NewClusterChecker(voters, limits)
		nodes := buildNodes([]rsmoracle.CommittedEntry{e1, e2}, 2, 1, 1)
		err := chk.Check(nodes, []rsmoracle.RSMTraceEvent{
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventLeaderElected, Term: 1, Index: 1},
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventCommitAdvanced, Term: 1, Index: 2},
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventRootPublished, Term: 1, Index: 1, EntryKind: wire.EntryKindNoop, PayloadSHA256: e1.PayloadSHA256},
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventConsumerAck, Term: 1, Index: 1},
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventClientInvoke, AttemptID: "att-2", PayloadSHA256: e2.PayloadSHA256},
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventProposalAdmitted, Term: 1, Index: 2, AttemptID: "att-2", PayloadSHA256: e2.PayloadSHA256},
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventWaiterTerminal, Term: 1, Index: 2, AttemptID: "att-2", HasOutcome: true, Outcome: rsmoracle.ObservedOutcome{Status: "ok", Code: model.ResultOK, OutcomeVersion: 2, EffectiveChanges: 2}},
		})
		if err == nil || !strings.Contains(err.Error(), "BEFORE root publication") {
			t.Fatalf("expected rejection for terminal before publication, got %v", err)
		}
	})

	// Negative Control 2: mismatched waiter entry (waiter proposed cmdA at (term=1,idx=2) but receives replaced cmdB!).
	t.Run("reject_mismatched_waiter_entry", func(t *testing.T) {
		chk := rsmoracle.NewClusterChecker(voters, limits)
		nodes := buildNodes([]rsmoracle.CommittedEntry{e1, e2}, 2, 2, 2)
		err := chk.Check(nodes, []rsmoracle.RSMTraceEvent{
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventLeaderElected, Term: 1, Index: 1},
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventCommitAdvanced, Term: 1, Index: 2},
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventRootPublished, Term: 1, Index: 1, EntryKind: wire.EntryKindNoop, PayloadSHA256: e1.PayloadSHA256},
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventConsumerAck, Term: 1, Index: 1},
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventRootPublished, Term: 1, Index: 2, EntryKind: wire.EntryKindUserTxn, PayloadSHA256: e2.PayloadSHA256},
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventConsumerAck, Term: 1, Index: 2},
			// Proposal invoked/admitted with e3 digest (different!) but receives waiter completion at index 2!
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventClientInvoke, AttemptID: "att-bad", PayloadSHA256: e3.PayloadSHA256},
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventProposalAdmitted, Term: 1, Index: 2, AttemptID: "att-bad", PayloadSHA256: e3.PayloadSHA256},
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventWaiterTerminal, Term: 1, Index: 2, AttemptID: "att-bad"},
		})
		if err == nil || !strings.Contains(err.Error(), "mismatched waiter entry") {
			t.Fatalf("expected mismatched waiter entry rejection, got %v", err)
		}
	})

	// Negative Control 3: partial transfer / wrong mutation version published in state.
	t.Run("reject_partial_transfer_or_wrong_version", func(t *testing.T) {
		chk := rsmoracle.NewClusterChecker(voters, limits)
		nodes := buildNodes([]rsmoracle.CommittedEntry{e1, e2, e3}, 3, 3, 3)
		// Corrupt node-1 observed view so A updated to 875 at version 3, while B stayed 300 at version 2!
		nodes["node-1"] = func(s rsmoracle.NodeRSMState) rsmoracle.NodeRSMState {
			s.Observed = &rsmoracle.NodeObservedView{
				Lookups: map[string]rsmoracle.RefKeyView{
					"A": {Status: rsmoracle.KeyPresent, Found: true, Value: model.EncodeInt64(875), MutationIndex: 3},
					"B": {Status: rsmoracle.KeyPresent, Found: true, Value: model.EncodeInt64(300), MutationIndex: 2},
				},
			}
			return s
		}(nodes["node-1"])
		err := chk.Check(nodes, []rsmoracle.RSMTraceEvent{
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventLeaderElected, Term: 1, Index: 1},
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventCommitAdvanced, Term: 1, Index: 3},
		})
		if err == nil || !strings.Contains(err.Error(), "state mismatch") {
			t.Fatalf("expected partial transfer rejection, got %v", err)
		}
	})

	// Negative Control 4: conflicting historical commitment across restart.
	t.Run("reject_conflicting_commitment_across_restart", func(t *testing.T) {
		chk := rsmoracle.NewClusterChecker(voters, limits)
		nodes1 := buildNodes([]rsmoracle.CommittedEntry{e1, e2}, 2, 2, 2)
		if err := chk.Check(nodes1, []rsmoracle.RSMTraceEvent{
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventLeaderElected, Term: 1, Index: 1},
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventCommitAdvanced, Term: 1, Index: 2},
		}); err != nil {
			t.Fatalf("initial clean check failed: %v", err)
		}
		// Restart in term 2 with overwritten committed entry e2 -> e3 at index 2!
		alt2 := rsmoracle.MakeCommittedEntry(2, 2, wire.EntryKindUserTxn, xferPayload)
		nodes2 := map[string]rsmoracle.NodeRSMState{
			"node-1": {NodeID: "node-1", Incarnation: 2, Healthy: true, Role: "LEADER", CurrentTerm: 2, LastLogIndex: 2, CommitIndex: 2, PublishedApplied: 2, ConsumedIndex: 2, Entries: []rsmoracle.CommittedEntry{e1, alt2}},
			"node-2": {NodeID: "node-2", Incarnation: 2, Healthy: true, Role: "FOLLOWER", CurrentTerm: 2, LastLogIndex: 2, CommitIndex: 2, PublishedApplied: 2, ConsumedIndex: 2, Entries: []rsmoracle.CommittedEntry{e1, alt2}},
			"node-3": {NodeID: "node-3", Incarnation: 2, Healthy: true, Role: "FOLLOWER", CurrentTerm: 2, LastLogIndex: 2, CommitIndex: 0, PublishedApplied: 0, ConsumedIndex: 0, Entries: []rsmoracle.CommittedEntry{e1, alt2}},
		}
		err := chk.Check(nodes2, []rsmoracle.RSMTraceEvent{
			{NodeID: "node-1", Incarnation: 2, Kind: rsmoracle.EventLeaderElected, Term: 2, Index: 2},
			{NodeID: "node-1", Incarnation: 2, Kind: rsmoracle.EventCommitAdvanced, Term: 2, Index: 2},
		})
		if err == nil || !strings.Contains(err.Error(), "modified or lost") && !strings.Contains(err.Error(), "conflicting commitment") {
			t.Fatalf("expected conflicting commitment rejection across restart, got %v", err)
		}
	})

	// Negative Control 5: replay / publication of uncommitted suffix & earlier-term direct commit.
	t.Run("reject_uncommitted_suffix_and_earlier_term_commit", func(t *testing.T) {
		chk := rsmoracle.NewClusterChecker(voters, limits)
		e1t1 := rsmoracle.MakeCommittedEntry(1, 1, wire.EntryKindNoop, nil)
		e2t1 := rsmoracle.MakeCommittedEntry(2, 1, wire.EntryKindUserTxn, initPayload)
		nodes := map[string]rsmoracle.NodeRSMState{
			"node-1": {NodeID: "node-1", Incarnation: 1, Healthy: true, Role: "LEADER", CurrentTerm: 2, LastLogIndex: 2, CommitIndex: 2, PublishedApplied: 2, ConsumedIndex: 2, Entries: []rsmoracle.CommittedEntry{e1t1, e2t1}},
			"node-2": {NodeID: "node-2", Incarnation: 1, Healthy: true, Role: "FOLLOWER", CurrentTerm: 2, LastLogIndex: 2, CommitIndex: 0, PublishedApplied: 0, ConsumedIndex: 0, Entries: []rsmoracle.CommittedEntry{e1t1, e2t1}},
			"node-3": {NodeID: "node-3", Incarnation: 1, Healthy: true, Role: "FOLLOWER", CurrentTerm: 2, LastLogIndex: 1, CommitIndex: 0, PublishedApplied: 0, ConsumedIndex: 0, Entries: []rsmoracle.CommittedEntry{e1t1}},
		}
		err := chk.Check(nodes, []rsmoracle.RSMTraceEvent{
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventLeaderElected, Term: 2, Index: 2},
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventCommitAdvanced, Term: 2, Index: 2},
		})
		if err == nil || !strings.Contains(err.Error(), "earlier-term direct commit") {
			t.Fatalf("expected earlier-term direct commit rejection, got %v", err)
		}

		// Also uncommitted suffix replay on follower (PublishedApplied > maxCommitted).
		chk2 := rsmoracle.NewClusterChecker(voters, limits)
		nodesUncomm := map[string]rsmoracle.NodeRSMState{
			"node-1": {NodeID: "node-1", Incarnation: 1, Healthy: true, Role: "LEADER", CurrentTerm: 1, LastLogIndex: 2, CommitIndex: 1, PublishedApplied: 1, ConsumedIndex: 1, Entries: []rsmoracle.CommittedEntry{e1t1, e2t1}},
			"node-2": {NodeID: "node-2", Incarnation: 1, Healthy: true, Role: "FOLLOWER", CurrentTerm: 1, LastLogIndex: 2, CommitIndex: 1, PublishedApplied: 2, ConsumedIndex: 1, Entries: []rsmoracle.CommittedEntry{e1t1, e2t1}},
			"node-3": {NodeID: "node-3", Incarnation: 1, Healthy: true, Role: "FOLLOWER", CurrentTerm: 1, LastLogIndex: 1, CommitIndex: 0, PublishedApplied: 0, ConsumedIndex: 0, Entries: []rsmoracle.CommittedEntry{e1t1}},
		}
		err2 := chk2.Check(nodesUncomm, []rsmoracle.RSMTraceEvent{
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventLeaderElected, Term: 1, Index: 1},
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventCommitAdvanced, Term: 1, Index: 1},
		})
		if err2 == nil {
			t.Fatalf("expected uncommitted suffix publication rejection")
		}
	})

	// Negative Control 6: stale incarnation event targeting restarted node.
	t.Run("reject_stale_incarnation_event", func(t *testing.T) {
		chk := rsmoracle.NewClusterChecker(voters, limits)
		nodes := map[string]rsmoracle.NodeRSMState{
			"node-1": {NodeID: "node-1", Incarnation: 2, Healthy: true, Role: "LEADER", CurrentTerm: 1, LastLogIndex: 1, CommitIndex: 1, PublishedApplied: 1, ConsumedIndex: 1, Entries: []rsmoracle.CommittedEntry{e1}},
			"node-2": {NodeID: "node-2", Incarnation: 1, Healthy: true, Role: "FOLLOWER", CurrentTerm: 1, LastLogIndex: 1, CommitIndex: 1, PublishedApplied: 1, ConsumedIndex: 1, Entries: []rsmoracle.CommittedEntry{e1}},
			"node-3": {NodeID: "node-3", Incarnation: 1, Healthy: true, Role: "FOLLOWER", CurrentTerm: 1, LastLogIndex: 1, CommitIndex: 0, PublishedApplied: 0, ConsumedIndex: 0, Entries: []rsmoracle.CommittedEntry{e1}},
		}
		err := chk.Check(nodes, []rsmoracle.RSMTraceEvent{
			{NodeID: "node-1", Incarnation: 2, Kind: rsmoracle.EventNodeRecover},
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventConsumerAck, Term: 1, Index: 1},
		})
		if err == nil || !strings.Contains(err.Error(), "stale incarnation") {
			t.Fatalf("expected stale incarnation rejection, got %v", err)
		}
	})

	// Positive Control: lagging replica + no-op + rejected boundary + restart replay must pass cleanly.
	t.Run("accept_valid_lag_noop_rejection_and_restart_replay", func(t *testing.T) {
		m, err := statemachine.NewMachine(statemachine.Options{Incarnation: 1, Limits: limits})
		if err != nil {
			t.Fatal(err)
		}
		rejPayload := encodeCmd(t, mustTransfer(t, cID, 3, []byte("A"), []byte("B"), 9999))
		eRej := rsmoracle.MakeCommittedEntry(4, 1, wire.EntryKindUserTxn, rejPayload)

		// Apply 1..4 on node-1 machine directly to compute real digests.
		for _, ent := range []rsmoracle.CommittedEntry{e1, e2, e3, eRej} {
			if _, err := m.ApplyCommitted(statemachine.CommitDelivery{
				Incarnation: 1, Index: ent.Index, Term: ent.Term, Kind: ent.Kind,
				Payload: ent.Payload, PayloadSHA256: ent.PayloadSHA256, CommitWatermark: 4,
			}); err != nil {
				t.Fatal(err)
			}
		}
		diag4, _ := m.ExportCurrentAt(4)
		hist4, _ := m.ExportHistoryAt(4)
		rv4, _ := m.AcquireAt(4)
		a4, _ := rv4.Get([]byte("A"))
		b4, _ := rv4.Get([]byte("B"))

		chk := rsmoracle.NewClusterChecker(voters, limits)
		allLogs := []rsmoracle.CommittedEntry{e1, e2, e3, eRej}
		nodes := map[string]rsmoracle.NodeRSMState{
			"node-1": {
				NodeID: "node-1", Incarnation: 1, Healthy: true, Role: "LEADER", CurrentTerm: 1,
				LastLogIndex: 4, CommitIndex: 4, PublishedApplied: 4, ConsumedIndex: 4, Entries: allLogs,
				Observed: &rsmoracle.NodeObservedView{
					HasDiagDigest: true, DiagDigest: diag4.SHA256,
					HasHistoryDigest: true, HistoryDigest: hist4.SHA256,
					Lookups: map[string]rsmoracle.RefKeyView{
						"A": {Status: rsmoracle.KeyStatus(a4.Item.Status), Found: a4.Item.Found, Value: a4.Item.Value, MutationIndex: a4.Item.MutationIndex},
						"B": {Status: rsmoracle.KeyStatus(b4.Item.Status), Found: b4.Item.Found, Value: b4.Item.Value, MutationIndex: b4.Item.MutationIndex},
					},
				},
			},
			// node-2 lags behind at boundary 2, node-3 crashes and recovers from scratch cleanly.
			"node-2": {NodeID: "node-2", Incarnation: 1, Healthy: true, Role: "FOLLOWER", CurrentTerm: 1, LastLogIndex: 4, CommitIndex: 4, PublishedApplied: 2, ConsumedIndex: 2, Entries: allLogs},
			"node-3": {NodeID: "node-3", Incarnation: 2, Healthy: true, Role: "FOLLOWER", CurrentTerm: 1, LastLogIndex: 4, CommitIndex: 4, PublishedApplied: 0, ConsumedIndex: 0, Entries: allLogs},
		}
		if err := chk.Check(nodes, []rsmoracle.RSMTraceEvent{
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventLeaderElected, Term: 1, Index: 1},
			{NodeID: "node-1", Incarnation: 1, Kind: rsmoracle.EventCommitAdvanced, Term: 1, Index: 4},
		}); err != nil {
			t.Fatalf("positive valid lagging/noop/rejection/restart check failed: %v", err)
		}
	})
}

func mustTransfer(t *testing.T, cid model.ClientID, seq model.Sequence, src, dst []byte, amt int64) model.UserCommand {
	t.Helper()
	cmd, err := model.NewTransferCommand(cid, seq, src, dst, amt, model.DefaultLimits())
	if err != nil {
		t.Fatalf("NewTransferCommand: %v", err)
	}
	return cmd
}

func toObservedOutcome(r transaction.TerminalResult) rsmoracle.ObservedOutcome {
	status := "ok"
	if r.HasFailure || r.Code != model.ResultOK {
		status = "rejected"
	}
	var sec, reason string
	var fidx int
	if r.Failure != nil {
		sec = string(r.Failure.Section)
		fidx = r.Failure.Index
		reason = string(r.Failure.Reason)
	}
	return rsmoracle.ObservedOutcome{
		Status:           status,
		Code:             r.Code,
		OutcomeVersion:   uint64(r.OutcomeVersion),
		HasFailure:       r.HasFailure,
		FailureSection:   sec,
		FailureIndex:     fidx,
		FailureReason:    reason,
		EffectiveChanges: r.EffectiveChanges,
	}
}
