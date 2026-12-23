package sessionoracle_test

import (
	"bytes"
	"crypto/sha256"
	"strings"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/statemachine"
	"veritydb/internal/testkit/sessionoracle"
	"veritydb/internal/transport/wire"
)

func TestP08INT08OracleAgreementAndAll8NegativeControls(t *testing.T) {
	// 1. Differential agreement between independent oracle and production TransitionCombined.
	lim := model.DefaultLimits()
	cidA := model.ClientID{0x01, 0x02, 0x03}
	cidB := model.ClientID{0x09, 0x08, 0x07}

	cmds := []struct {
		noop bool
		cmd  model.UserCommand
	}{
		{noop: true},
		{cmd: model.UserCommand{ClientID: cidA, Sequence: 1, Mutations: []model.Mutation{model.NewPutMutation([]byte("A"), model.EncodeInt64(1000)), model.NewPutMutation([]byte("B"), model.EncodeInt64(300))}}},
		{cmd: func() model.UserCommand {
			c, _ := model.NewTransferCommand(cidA, 2, []byte("A"), []byte("B"), 125, lim)
			return c
		}()},
		{cmd: func() model.UserCommand {
			c, _ := model.NewTransferCommand(cidA, 2, []byte("A"), []byte("B"), 125, lim)
			return c
		}()}, // exact replay
		{cmd: func() model.UserCommand {
			c, _ := model.NewTransferCommand(cidA, 2, []byte("A"), []byte("B"), 100, lim)
			return c
		}()}, // conflict
		{cmd: func() model.UserCommand {
			c, _ := model.NewTransferCommand(cidA, 4, []byte("A"), []byte("B"), 5, lim)
			return c
		}()}, // gap
		{cmd: func() model.UserCommand {
			c, _ := model.NewTransferCommand(cidA, 3, []byte("A"), []byte("B"), 999, lim)
			return c
		}()}, // business rejection
		{cmd: model.UserCommand{ClientID: cidB, Sequence: 1, Mutations: []model.Mutation{model.NewAddInt64Mutation([]byte("A"), 1000)}}},
		{cmd: func() model.UserCommand {
			c, _ := model.NewTransferCommand(cidA, 3, []byte("A"), []byte("B"), 999, lim)
			return c
		}()}, // replay rejection after funds raised!
	}

	or := sessionoracle.New()
	sm, err := statemachine.NewMachine(statemachine.Options{Incarnation: 1})
	if err != nil {
		t.Fatal(err)
	}
	for i, step := range cmds {
		idx := uint64(i + 1)
		if step.noop {
			sr, err := or.Apply(idx, true, nil)
			if err != nil || sr.Decision != "NOOP" {
				t.Fatalf("step %d oracle noop failed: %v", idx, err)
			}
			_, err = sm.ApplyCommitted(statemachine.CommitDelivery{
				Incarnation: 1, Index: idx, Term: 1, Kind: wire.EntryKindNoop,
				PayloadSHA256: sha256.Sum256(nil), CommitWatermark: idx,
			})
			if err != nil {
				t.Fatalf("step %d sm noop failed: %v", idx, err)
			}
			continue
		}
		raw, err := model.EncodeUserCommand(step.cmd, lim)
		if err != nil {
			t.Fatal(err)
		}
		sr, err := or.Apply(idx, false, raw)
		if err != nil {
			t.Fatalf("step %d oracle apply failed: %v", idx, err)
		}
		comp, err := sm.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 1, Index: idx, Term: 1, Kind: wire.EntryKindUserTxn,
			Payload: raw, PayloadSHA256: sha256.Sum256(raw), CommitWatermark: idx,
		})
		if err != nil {
			t.Fatalf("step %d sm apply failed: %v", idx, err)
		}
		if comp.SessionDecision != sr.Decision {
			t.Fatalf("step %d decision mismatch: sm=%s oracle=%s", idx, comp.SessionDecision, sr.Decision)
		}
		if sr.Decision == "IDENTITY_REFUSED" {
			if comp.RefusalCode != sr.RefusalCode || comp.ExpectedSequence != sr.ExpectedSequence {
				t.Fatalf("step %d refusal mismatch: sm=(%s,%d) oracle=(%s,%d)", idx, comp.RefusalCode, comp.ExpectedSequence, sr.RefusalCode, sr.ExpectedSequence)
			}
			continue
		}
		if !bytes.Equal(comp.CanonicalResult, sr.Accepted.ResultBytes) {
			t.Fatalf("step %d VDBRES01 byte mismatch:\nsm:     %x\noracle: %x", idx, comp.CanonicalResult, sr.Accepted.ResultBytes)
		}
	}

	// 2. All 8 §8.3 negative controls must be caught for their exact violation reason.
	fp1 := sha256.Sum256([]byte("cmd1"))
	fp2 := sha256.Sum256([]byte("cmd2"))
	base := []sessionoracle.TraceEvent{
		{ClientID: cidA, Sequence: 1, PayloadFP: fp1, ClientHasPending: true, CarryingIndex: 2, Committed: true, Decision: "ACCEPTED_NEW", OriginalVersion: 2, HasSessionRecord: true, ClientNextSeq: 2},
		{ClientID: cidA, Sequence: 1, PayloadFP: fp1, IsRetry: true, ClientHasPending: true, CarryingIndex: 4, Committed: true, Decision: "ACCEPTED_REPLAY", OriginalVersion: 2, HasSessionRecord: true, ClientNextSeq: 2},
	}
	if err := sessionoracle.CheckTrace(base); err != nil {
		t.Fatalf("valid baseline trace rejected: %v", err)
	}

	negControls := []struct {
		name string
		want string
		mut  func() []sessionoracle.TraceEvent
	}{
		{"duplicate_mutation", "duplicate_mutation", func() []sessionoracle.TraceEvent {
			cp := append([]sessionoracle.TraceEvent(nil), base...)
			cp[1].MutationsAtIndex = 2
			return cp
		}},
		{"mismatched_original_version", "mismatched_original_version", func() []sessionoracle.TraceEvent {
			cp := append([]sessionoracle.TraceEvent(nil), base...)
			cp[1].OriginalVersion = 4
			return cp
		}},
		{"uncommitted_carrying_result", "uncommitted_carrying_result", func() []sessionoracle.TraceEvent {
			cp := append([]sessionoracle.TraceEvent(nil), base...)
			cp[1].Committed = false
			return cp
		}},
		{"missing_session_record", "missing_session_record", func() []sessionoracle.TraceEvent {
			cp := append([]sessionoracle.TraceEvent(nil), base...)
			cp[0].HasSessionRecord = false
			return cp
		}},
		{"unauthorized_local_cache_hit", "unauthorized_local_cache_hit", func() []sessionoracle.TraceEvent {
			cp := append([]sessionoracle.TraceEvent(nil), base...)
			cp[1].LocalCacheHit = true
			return cp
		}},
		{"new_client_id_after_retry", "new_client_id_after_retry", func() []sessionoracle.TraceEvent {
			cp := append([]sessionoracle.TraceEvent(nil), base...)
			cp[1].ClientID = cidB
			return cp
		}},
		{"sequence_advance_after_gap", "sequence_advance_after_gap", func() []sessionoracle.TraceEvent {
			cp := append([]sessionoracle.TraceEvent(nil), base...)
			cp = append(cp, sessionoracle.TraceEvent{
				ClientID: cidA, Sequence: 3, PayloadFP: fp2, ClientHasPending: true,
				CarryingIndex: 5, Committed: true, Decision: "IDENTITY_REFUSED",
				RefusalCode: model.ErrSequenceGap, ClientNextSeq: 4,
			})
			return cp
		}},
		{"client_send_before_durable_pending", "client_send_before_durable_pending", func() []sessionoracle.TraceEvent {
			cp := append([]sessionoracle.TraceEvent(nil), base...)
			cp[0].ClientHasPending = false
			return cp
		}},
	}
	for _, nc := range negControls {
		err := sessionoracle.CheckTrace(nc.mut())
		if err == nil || !strings.Contains(err.Error(), nc.want) {
			t.Errorf("negative control %s: got err=%v want substring %q", nc.name, err, nc.want)
		}
	}
}
