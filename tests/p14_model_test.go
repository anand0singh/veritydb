package tests

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"math/rand"
	"testing"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/statemachine"
	"veritydb/internal/testkit/p14verify"
	"veritydb/internal/testkit/sessionoracle"
	"veritydb/internal/transport/wire"
)

func applyBoth(t *testing.T, m *statemachine.Machine, or *sessionoracle.Oracle, idx uint64, gc p14verify.GeneratedCommand) statemachine.ApplyCompletion {
	t.Helper()
	kind := wire.EntryKindUserTxn
	var payload []byte
	if gc.IsNoop {
		kind = wire.EntryKindNoop
	} else {
		payload = gc.RawCanon
	}
	comp, err := m.ApplyCommitted(statemachine.CommitDelivery{
		Incarnation:     1,
		Generation:      1,
		Index:           idx,
		Term:            1,
		Kind:            kind,
		Payload:         payload,
		PayloadSHA256:   sha256.Sum256(payload),
		CommitWatermark: idx,
	})
	if err != nil {
		t.Fatalf("statemachine ApplyCommitted idx=%d class=%s: %v", idx, gc.Class, err)
	}
	sr, oerr := or.Apply(idx, gc.IsNoop, payload)
	if oerr != nil {
		t.Fatalf("sessionoracle Apply idx=%d class=%s: %v", idx, gc.Class, oerr)
	}
	if gc.IsNoop {
		if comp.SessionDecision != "" || sr.Decision != "NOOP" {
			t.Fatalf("noop mismatch idx=%d: sm=%q or=%q", idx, comp.SessionDecision, sr.Decision)
		}
		return comp
	}
	if comp.SessionDecision != sr.Decision {
		t.Fatalf("decision mismatch idx=%d class=%s: sm=%s or=%s", idx, gc.Class, comp.SessionDecision, sr.Decision)
	}
	switch sr.Decision {
	case "ACCEPTED_NEW", "ACCEPTED_REPLAY":
		if comp.Terminal.Code != sr.Accepted.Code {
			t.Fatalf("biz code mismatch idx=%d: sm=%s or=%s", idx, comp.Terminal.Code, sr.Accepted.Code)
		}
		if uint64(comp.Terminal.OutcomeVersion) != sr.Accepted.OriginalVersion {
			t.Fatalf("orig version mismatch idx=%d: sm=%d or=%d", idx, comp.Terminal.OutcomeVersion, sr.Accepted.OriginalVersion)
		}
		if !bytes.Equal(comp.CanonicalResult, sr.Accepted.ResultBytes) {
			t.Fatalf("VDBRES01 bytes mismatch idx=%d class=%s", idx, gc.Class)
		}
	case "IDENTITY_REFUSED":
		if comp.RefusalCode != sr.RefusalCode {
			t.Fatalf("refusal mismatch idx=%d: sm=%s or=%s", idx, comp.RefusalCode, sr.RefusalCode)
		}
	}
	return comp
}

func compareFullStateAt(t *testing.T, m *statemachine.Machine, or *sessionoracle.Oracle, boundary uint64, keys [][]byte) {
	t.Helper()
	rv, err := m.AcquireAt(boundary)
	if err != nil {
		t.Fatalf("AcquireAt(%d): %v", boundary, err)
	}
	for _, k := range keys {
		got, gerr := rv.Get(k)
		if gerr != nil {
			t.Fatalf("rv.Get(%q)@%d: %v", string(k), boundary, gerr)
		}
		kv, exists := or.KV[string(k)]
		if !exists {
			if got.Item.Found || got.Item.Deleted {
				t.Fatalf("key %q@%d want NEVER_MUTATED, got %+v", string(k), boundary, got)
			}
			continue
		}
		if kv.Present {
			if !got.Item.Found || !bytes.Equal(got.Item.Value, kv.Value) || got.Item.MutationIndex != kv.Version {
				t.Fatalf("key %q@%d PRESENT mismatch: sm=(found=%v ver=%d val=%x) or=(ver=%d val=%x)",
					string(k), boundary, got.Item.Found, got.Item.MutationIndex, got.Item.Value, kv.Version, kv.Value)
			}
		} else {
			if got.Item.Found || !got.Item.Deleted || got.Item.TombstoneVersion != kv.Version {
				t.Fatalf("key %q@%d DELETED mismatch: sm=(found=%v del=%v ver=%d) or=(ver=%d)",
					string(k), boundary, got.Item.Found, got.Item.Deleted, got.Item.TombstoneVersion, kv.Version)
			}
		}
	}
}

func TestP14MDL04_SequentialModelCampaign(t *testing.T) {
	keys := [][]byte{[]byte("k0"), []byte("k1"), []byte("bin\x00\xff"), []byte("empty"), []byte("acct/0"), []byte("acct/1"), []byte("extrema"), []byte("gap"), []byte("conflict")}
	classCounts := make(map[string]int)

	// 1. Short exhaustive cohort: 100 seeds × 100 legal ordered decisions, checking EVERY boundary!
	const shortSeeds = 100
	const shortLen = 100
	for s := 1; s <= shortSeeds; s++ {
		cmds, err := p14verify.GenerateSequentialTrace(int64(140000+s), shortLen)
		if err != nil {
			t.Fatalf("gen short seed %d: %v", s, err)
		}
		m, err := statemachine.NewMachine(statemachine.Options{Incarnation: 1, Limits: model.DefaultLimits()})
		if err != nil {
			t.Fatal(err)
		}
		or := sessionoracle.New()
		for i, gc := range cmds {
			classCounts[gc.Class]++
			applyBoth(t, m, or, uint64(i+1), gc)
			compareFullStateAt(t, m, or, uint64(i+1), keys)
		}
	}

	// 2. Long replay cohort: 20 seeds × 1,000 decisions, checking checkpoints at 250/500/750/1000!
	const longSeeds = 20
	const longLen = 1000
	for s := 1; s <= longSeeds; s++ {
		cmds, err := p14verify.GenerateSequentialTrace(int64(150000+s), longLen)
		if err != nil {
			t.Fatalf("gen long seed %d: %v", s, err)
		}
		m, err := statemachine.NewMachine(statemachine.Options{Incarnation: 1, Limits: model.DefaultLimits()})
		if err != nil {
			t.Fatal(err)
		}
		or := sessionoracle.New()
		for i, gc := range cmds {
			classCounts[gc.Class]++
			idx := uint64(i + 1)
			applyBoth(t, m, or, idx, gc)
			if idx%250 == 0 || idx == longLen {
				compareFullStateAt(t, m, or, idx, keys)
			}
		}
	}

	writePhase14JSON(t, "histories/sequential_campaign.json", map[string]any{
		"short_seeds":     shortSeeds,
		"short_decisions": shortLen,
		"long_seeds":      longSeeds,
		"long_decisions":  longLen,
		"total_decisions": shortSeeds*shortLen + longSeeds*longLen,
		"class_counts":    classCounts,
		"status":          "PASS",
	})
	t.Logf("P14-MDL-04 PASS: %d total decisions matched independent sessionoracle exactly", shortSeeds*shortLen+longSeeds*longLen)
}

func TestP14MDL10_TwoHundredMixedHistoriesCampaign(t *testing.T) {
	const totalSeeds = 200
	passed := 0
	inconclusive := 0
	bruteChecked := 0
	maxStates := 0

	for s := 1; s <= totalSeeds; s++ {
		rng := rand.New(rand.NewSource(int64(143000 + s)))
		m, err := statemachine.NewMachine(statemachine.Options{Incarnation: 1, Limits: model.DefaultLimits()})
		if err != nil {
			t.Fatal(err)
		}
		lim := model.DefaultLimits()
		var entries []p14verify.PrefixEntry
		var pObs []p14verify.PrefixObservation
		var hOps []p14verify.HistoryOp

		// Seed A=1000, B=300 at index 1 (term 1).
		var bootCID model.ClientID
		bootCID[0] = 0xbb
		bootRaw, _ := model.EncodeUserCommand(model.UserCommand{
			ClientID: bootCID,
			Sequence: 1,
			Mutations: []model.Mutation{
				model.NewPutMutation([]byte("A"), model.EncodeInt64(1000)),
				model.NewPutMutation([]byte("B"), model.EncodeInt64(300)),
			},
		}, lim)
		_, err = m.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 1, Generation: 1, Index: 1, Term: 1,
			Kind: wire.EntryKindUserTxn, Payload: bootRaw, PayloadSHA256: sha256.Sum256(bootRaw), CommitWatermark: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		entries = append(entries, p14verify.PrefixEntry{Index: 1, Term: 1, Payload: bootRaw})
		initSt := &p14verify.InitState{
			Keys: map[string]p14verify.KeyView{
				"A": {Status: p14verify.KeyPresent, Value: model.EncodeInt64(1000), Version: 1},
				"B": {Status: p14verify.KeyPresent, Value: model.EncodeInt64(300), Version: 1},
			},
		}

		nOps := 4 + rng.Intn(4) // 4..7 logical ops per small history
		cSeq := [2]uint64{0, 0}
		var prevRaw [2][]byte
		var ts int64 = 1
		idx := uint64(1)
		for oi := 0; oi < nOps; oi++ {
			idx++
			kindRoll := rng.Intn(5)
			if kindRoll == 0 {
				// Strong read barrier noop.
				_, err = m.ApplyCommitted(statemachine.CommitDelivery{
					Incarnation: 1, Generation: 1, Index: idx, Term: 1,
					Kind: wire.EntryKindNoop, PayloadSHA256: sha256.Sum256(nil), CommitWatermark: idx,
				})
				if err != nil {
					t.Fatal(err)
				}
				rv, _ := m.AcquireAt(idx)
				ga, _ := rv.Get([]byte("A"))
				gb, _ := rv.Get([]byte("B"))
				obs := []p14verify.KeyView{
					{Status: p14verify.KeyPresent, Value: ga.Item.Value, HasVersion: true, Version: ga.Item.MutationIndex},
					{Status: p14verify.KeyPresent, Value: gb.Item.Value, HasVersion: true, Version: gb.Item.MutationIndex},
				}
				entries = append(entries, p14verify.PrefixEntry{Index: idx, Term: 1, IsNoop: true})
				pObs = append(pObs, p14verify.PrefixObservation{
					ID: fmt.Sprintf("r-%d", oi), Kind: "READ_STRONG", QuorumAuthorized: true,
					InvokeFloorIdx: idx, BarrierIndex: idx, BarrierTerm: 1, SelectedCut: idx,
					Keys: [][]byte{[]byte("A"), []byte("B")}, Observed: obs,
				})
				inv := ts
				ret := ts + 2
				ts++
				if rng.Intn(2) == 0 {
					ts++ // nonoverlapping
				}
				hOps = append(hOps, p14verify.HistoryOp{
					ID: oi + 1, Kind: p14verify.OpReadStrong, InvokeAt: inv, ReturnAt: ret,
					Keys: [][]byte{[]byte("A"), []byte("B")}, Observed: obs,
				})
				continue
			}

			ci := rng.Intn(2)
			var cID model.ClientID
			cID[0] = 0x14
			cID[15] = byte(ci + 1)
			var raw []byte
			if kindRoll == 1 && len(prevRaw[ci]) > 0 {
				raw = prevRaw[ci]
			} else {
				cSeq[ci]++
				amt := int64(50 + rng.Intn(200))
				raw, _ = model.EncodeUserCommand(model.UserCommand{
					ClientID:   cID,
					Sequence:   model.Sequence(cSeq[ci]),
					Assertions: []model.Assertion{model.NewAssertIntAtLeast([]byte("A"), amt)},
					Mutations: []model.Mutation{
						model.NewAddInt64Mutation([]byte("A"), -amt),
						model.NewAddInt64Mutation([]byte("B"), amt),
					},
				}, lim)
				prevRaw[ci] = raw
			}
			comp, err := m.ApplyCommitted(statemachine.CommitDelivery{
				Incarnation: 1, Generation: 1, Index: idx, Term: 1,
				Kind: wire.EntryKindUserTxn, Payload: raw, PayloadSHA256: sha256.Sum256(raw), CommitWatermark: idx,
			})
			if err != nil {
				t.Fatal(err)
			}
			entries = append(entries, p14verify.PrefixEntry{Index: idx, Term: 1, Payload: raw})
			pObs = append(pObs, p14verify.PrefixObservation{
				ID: fmt.Sprintf("t-%d", oi), Kind: "TXN", QuorumAuthorized: true,
				CarryingIndex: idx, CarryingTerm: 1, OriginalVersion: uint64(comp.Terminal.OutcomeVersion),
				Decision: comp.SessionDecision, Code: comp.Terminal.Code, Refusal: comp.RefusalCode,
				ResultBytes: comp.CanonicalResult,
			})
			inv := ts
			ret := ts + 1
			ts++
			if kindRoll == 2 && len(hOps) > 0 && oi < nOps-1 {
				// Record as ambiguous (committed, no definite client return).
				hOps = append(hOps, p14verify.HistoryOp{
					ID: oi + 1, Kind: p14verify.OpTxnAmbiguous, InvokeAt: inv, ReturnAt: ret, RawCanon: raw,
				})
			} else {
				hOps = append(hOps, p14verify.HistoryOp{
					ID: oi + 1, Kind: p14verify.OpTxn, InvokeAt: inv, ReturnAt: ret, RawCanon: raw,
					GotDecision: comp.SessionDecision, GotCode: comp.Terminal.Code, GotRefusal: comp.RefusalCode,
				})
			}
		}

		// 1. White-box prefix witness must ALWAYS pass.
		if err := p14verify.CheckPrefixWitness(entries, pObs); err != nil {
			t.Fatalf("seed %d prefix witness failed: %v", s, err)
		}
		// 2. Bounded black-box linearizability checker.
		res := p14verify.CheckLinearizable(initSt, hOps, p14verify.CheckBudget{MaxStates: 250_000, MaxDuration: 5 * time.Second})
		if res.StatesWalked > maxStates {
			maxStates = res.StatesWalked
		}
		if res.Verdict == p14verify.VerdictInconclusive {
			inconclusive++
			continue
		}
		if res.Verdict != p14verify.VerdictPass {
			t.Fatalf("seed %d black-box checker FAILED: %+v", s, res)
		}
		if len(hOps) <= 6 {
			bf := p14verify.CheckBruteForce(initSt, hOps, false)
			if bf.Verdict != p14verify.VerdictPass {
				t.Fatalf("seed %d brute-force cross-check disagreed with optimized PASS: %+v", s, bf)
			}
			bruteChecked++
		}
		passed++
	}

	if inconclusive > 0 {
		t.Fatalf("expected 0 inconclusive small histories, got %d", inconclusive)
	}
	writePhase14JSON(t, "histories/mixed_200_histories.json", map[string]any{
		"total_seeds":   totalSeeds,
		"passed":        passed,
		"inconclusive":  inconclusive,
		"brute_checked": bruteChecked,
		"max_states":    maxStates,
		"status":        "PASS",
	})
	t.Logf("P14-MDL-10 PASS: %d/%d histories passed both prefix+black-box (%d brute-force cross-checked, max_states=%d)", passed, totalSeeds, bruteChecked, maxStates)
}
