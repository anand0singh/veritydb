package sim_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"veritydb/internal/config"
	"veritydb/internal/transport"
	"veritydb/internal/transport/sim"
	"veritydb/internal/transport/wire"
)

func simTestConfig(t *testing.T) config.ClusterConfig {
	t.Helper()
	cfg, err := config.LoadFile(filepath.Join("..", "..", "..", "configs", "cluster.local.example.json"))
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	return cfg
}

func checkOracle(t *testing.T, cfg config.ClusterConfig, trace []sim.TraceRecord) {
	t.Helper()
	sorted := cfg.SortedMembers()
	var m [3]string
	for i := range sorted {
		m[i] = sorted[i].NodeID
	}
	if err := sim.VerifyTrace(sim.VerifyTraceConfig{
		Members:       m,
		MaxSteps:      100000,
		RequireParent: true,
	}, trace); err != nil {
		t.Fatalf("independent oracle failed: %v", err)
	}
}

func TestP05SIM01StableLogicalOrderingAndParallelDeterminism(t *testing.T) {
	cfg := simTestConfig(t)
	runOnce := func(seed uint64) string {
		s, err := sim.NewSimulator("order-test", cfg, seed, sim.DefaultSimBounds(), nil)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("a")}}, 5); err != nil {
			t.Fatal(err)
		}
		if _, err := s.SubmitCall("node-1", "node-3", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("b")}}, 5); err != nil {
			t.Fatal(err)
		}
		if err := s.RunUntilIdle(); err != nil {
			t.Fatal(err)
		}
		checkOracle(t, cfg, s.Trace())
		return sim.TraceSHA256(s.Trace())
	}

	baseline := runOnce(42)
	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if got := runOnce(42); got != baseline {
				t.Errorf("parallel trace digest %s != %s", got, baseline)
			}
		}()
	}
	wg.Wait()

	// Reject overflow tick arithmetic.
	s, _ := sim.NewSimulator("overflow", cfg, 1, sim.DefaultSimBounds(), nil)
	if err := s.AdvanceTick(10); err != nil {
		t.Fatal(err)
	}
	if err := s.AdvanceTick(math.MaxUint64 - 5); err == nil {
		t.Fatalf("expected tick overflow failure")
	}
}

func TestP05SIM02AndFRM10NoFaultSixProbesAndWireParity(t *testing.T) {
	cfg := simTestConfig(t)
	pairs := [][2]string{
		{"node-1", "node-2"}, {"node-1", "node-3"},
		{"node-2", "node-1"}, {"node-2", "node-3"},
		{"node-3", "node-1"}, {"node-3", "node-2"},
	}

	runSix := func() ([]sim.TraceRecord, string) {
		s, err := sim.NewSimulator("six-probes", cfg, 100, sim.DefaultSimBounds(), nil)
		if err != nil {
			t.Fatal(err)
		}
		var metas []transport.AttemptMeta
		for i, p := range pairs {
			ch := []byte(fmt.Sprintf("dir-%d-%s-%s", i, p[0], p[1]))
			m, err := s.SubmitCall(p[0], p[1], transport.CallerContext{Generation: uint64(i + 1)}, wire.MethodProbe,
				wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: ch}}, 10)
			if err != nil {
				t.Fatalf("SubmitCall %v: %v", p, err)
			}
			metas = append(metas, m)
		}
		if err := s.RunUntilIdle(); err != nil {
			t.Fatal(err)
		}
		for i, m := range metas {
			comp, ok := s.Completion(m.InstanceToken, m.AttemptSeq)
			if !ok || comp.Err != nil || comp.Result == nil {
				t.Fatalf("probe %d did not complete OK: ok=%v comp=%+v", i, ok, comp)
			}
			want := fmt.Sprintf("dir-%d-%s-%s", i, pairs[i][0], pairs[i][1])
			if string(comp.Result.Payload.ProbeResp.Challenge) != want {
				t.Fatalf("probe %d echo = %q, want %q", i, string(comp.Result.Payload.ProbeResp.Challenge), want)
			}
		}
		if s.LiveHeapEvents() != 0 {
			t.Fatalf("pending heap events remaining: %d", s.LiveHeapEvents())
		}
		tr := s.Trace()
		checkOracle(t, cfg, tr)
		return tr, sim.TraceSHA256(tr)
	}

	tr1, h1 := runSix()
	tr2, h2 := runSix()
	if h1 != h2 || !bytes.Equal(sim.EncodeTraceJSONL(tr1), sim.EncodeTraceJSONL(tr2)) {
		t.Fatalf("deterministic replay hashes differ: %s != %s", h1, h2)
	}

	// P05-FRM-10: Inject malformed frame and wrong-cluster frame into simulator -> must reject inbound before handler.
	sAdv, _ := sim.NewSimulator("wire-parity", cfg, 7, sim.DefaultSimBounds(), nil)
	if err := sAdv.InjectRawFrame("node-1", "node-2", "request", []byte("VDBRPC01\x00\x02garbage")); err != nil {
		t.Fatal(err)
	}
	if err := sAdv.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}
	if len(sAdv.EndpointInvocations("node-2")) != 0 {
		t.Fatalf("malformed raw frame invoked handler in simulator")
	}
	foundReject := false
	for _, r := range sAdv.Trace() {
		if r.Kind == sim.EventRejectInbound {
			foundReject = true
		}
	}
	if !foundReject {
		t.Fatalf("expected EventRejectInbound trace event for malformed frame")
	}
	checkOracle(t, cfg, sAdv.Trace())
}

func TestP05SIM03OutboundRequestDrop(t *testing.T) {
	cfg := simTestConfig(t)
	s, _ := sim.NewSimulator("req-drop", cfg, 2, sim.DefaultSimBounds(), nil)
	if err := s.AddLinkRule("node-1", "node-2", sim.FaultRule{
		ID: "drop-req-1", Direction: "request", Method: "Probe", Action: sim.FaultDrop, RemainingUses: 1,
	}); err != nil {
		t.Fatal(err)
	}

	m1, err := s.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("one")}}, 5)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}
	if len(s.EndpointInvocations("node-2")) != 0 {
		t.Fatalf("dropped request invoked node-2 handler")
	}
	c1, ok := s.Completion(m1.InstanceToken, m1.AttemptSeq)
	if !ok || !errors.Is(c1.Err, transport.SentinelError(transport.ErrTimeout)) {
		t.Fatalf("expected timeout completion for dropped request, got %+v", c1)
	}

	// Rule had RemainingUses: 1, so second request MUST succeed.
	m2, _ := s.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("two")}}, 5)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}
	c2, ok := s.Completion(m2.InstanceToken, m2.AttemptSeq)
	if !ok || c2.Err != nil || string(c2.Result.Payload.ProbeResp.Challenge) != "two" {
		t.Fatalf("post-rule request failed: %+v", c2)
	}
	checkOracle(t, cfg, s.Trace())
}

func TestP05SIM04ResponseLossAfterHandlerExecution(t *testing.T) {
	cfg := simTestConfig(t)
	s, _ := sim.NewSimulator("resp-loss", cfg, 3, sim.DefaultSimBounds(), nil)
	if err := s.AddLinkRule("node-2", "node-1", sim.FaultRule{
		ID: "drop-resp-1", Direction: "response", Method: "Probe", Action: sim.FaultDrop, RemainingUses: 1,
	}); err != nil {
		t.Fatal(err)
	}
	m, _ := s.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("exec")}}, 5)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}

	if len(s.EndpointInvocations("node-2")) != 1 {
		t.Fatalf("expected handler invocation on response loss, got %v", s.EndpointInvocations("node-2"))
	}
	c, ok := s.Completion(m.InstanceToken, m.AttemptSeq)
	var te *transport.TransportError
	if !ok || !errors.As(c.Err, &te) || te.Code != transport.ErrTimeout || !te.DeliveryUncertain {
		t.Fatalf("expected DeliveryUncertain timeout, got %+v", c)
	}
	checkOracle(t, cfg, s.Trace())
}

func TestP05SIM05DelayReorderingAndExplicitHoldRelease(t *testing.T) {
	cfg := simTestConfig(t)
	s, _ := sim.NewSimulator("delay-reorder", cfg, 4, sim.DefaultSimBounds(), nil)

	// Hold attempt #1's response; attempt #2 completes first!
	if err := s.AddLinkRule("node-2", "node-1", sim.FaultRule{
		ID: "hold-first-resp", Direction: "response", AttemptSeq: 1, Action: sim.FaultHold, RemainingUses: 1,
	}); err != nil {
		t.Fatal(err)
	}
	m1, _ := s.SubmitCall("node-1", "node-2", transport.CallerContext{Generation: 1}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("old-1")}}, 4)
	m2, _ := s.SubmitCall("node-1", "node-2", transport.CallerContext{Generation: 2}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("new-2")}}, 4)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}

	c2, ok := s.Completion(m2.InstanceToken, m2.AttemptSeq)
	if !ok || c2.Err != nil || string(c2.Result.Payload.ProbeResp.Challenge) != "new-2" {
		t.Fatalf("newer attempt failed: %+v", c2)
	}
	c1, ok := s.Completion(m1.InstanceToken, m1.AttemptSeq)
	if !ok || !errors.Is(c1.Err, transport.SentinelError(transport.ErrTimeout)) {
		t.Fatalf("held attempt expected timeout first, got %+v", c1)
	}

	// Explicitly release held packet of attempt #1 AFTER #2 succeeded and #1 timed out -> MUST emit EventLateDiscard!
	var heldDeliveryID uint64
	for _, r := range s.Trace() {
		if r.Kind == sim.EventHoldResp && r.AttemptSeq == m1.AttemptSeq {
			heldDeliveryID = r.DeliveryID
		}
	}
	if heldDeliveryID == 0 {
		t.Fatalf("missing EventHoldResp delivery ID")
	}
	if err := s.ReleaseHeld(heldDeliveryID, 1); err != nil {
		t.Fatalf("ReleaseHeld: %v", err)
	}
	if err := s.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}
	if s.HeldBytes() != 0 {
		t.Fatalf("heldBytes leaked after release: %d", s.HeldBytes())
	}
	lateCount := 0
	for _, r := range s.Trace() {
		if r.Kind == sim.EventLateDiscard && r.AttemptSeq == m1.AttemptSeq {
			lateCount++
		}
	}
	if lateCount != 1 {
		t.Fatalf("expected 1 EventLateDiscard for released stale response, got %d", lateCount)
	}
	checkOracle(t, cfg, s.Trace())
}

func TestP05SIM06DuplicateRequestDelivery(t *testing.T) {
	cfg := simTestConfig(t)
	s, _ := sim.NewSimulator("dup-req", cfg, 5, sim.DefaultSimBounds(), nil)
	if err := s.AddLinkRule("node-1", "node-2", sim.FaultRule{
		ID: "dup-once", Direction: "request", Action: sim.FaultDuplicate, RemainingUses: 1, DupCount: 1,
	}); err != nil {
		t.Fatal(err)
	}
	m, _ := s.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("dup")}}, 10)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}

	invs := s.EndpointInvocations("node-2")
	if len(invs) != 2 || invs[0] == invs[1] {
		t.Fatalf("expected 2 distinct DeliveryID handler invocations, got %v", invs)
	}
	completeCount := 0
	lateDiscardCount := 0
	for _, r := range s.Trace() {
		if r.AttemptSeq == m.AttemptSeq && r.Kind == sim.EventComplete {
			completeCount++
		}
		if r.AttemptSeq == m.AttemptSeq && r.Kind == sim.EventLateDiscard {
			lateDiscardCount++
		}
	}
	if completeCount != 1 || lateDiscardCount != 1 {
		t.Fatalf("complete=%d lateDiscard=%d, want 1 and 1", completeCount, lateDiscardCount)
	}
	checkOracle(t, cfg, s.Trace())
}

func TestP05SIM07DuplicateResponseAndStaleToken(t *testing.T) {
	cfg := simTestConfig(t)
	s, _ := sim.NewSimulator("dup-resp-stale", cfg, 6, sim.DefaultSimBounds(), nil)
	if err := s.AddLinkRule("node-2", "node-1", sim.FaultRule{
		ID: "dup-resp", Direction: "response", Action: sim.FaultDuplicate, RemainingUses: 1, DupCount: 1,
	}); err != nil {
		t.Fatal(err)
	}
	m, _ := s.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("ok")}}, 10)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}

	// Now inject a stale response using an old foreign token with sequence 1!
	cid := cfg.ClusterID
	staleBytes, _ := wire.EncodeFrame(wire.Frame{
		Header: wire.EnvelopeHeader{
			Version: wire.Version, Direction: wire.DirectionResponse, Method: wire.MethodProbe,
			InstanceToken: [16]byte{0xde, 0xad, 0xbe, 0xef}, AttemptSeq: m.AttemptSeq,
			Cluster: cid[:], Source: []byte("node-2"), Destination: []byte("node-1"),
		},
		Payload: wire.Payload{ProbeResp: &wire.ProbeResponse{Challenge: []byte("ok")}},
	}, wire.DefaultOrdinaryBounds())
	if err := s.InjectRawFrame("node-2", "node-1", "response", staleBytes); err != nil {
		t.Fatal(err)
	}
	if err := s.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}

	staleDiscards := 0
	for _, r := range s.Trace() {
		if r.Kind == sim.EventLateDiscard && r.Reason == "UNKNOWN_OR_STALE_TOKEN" {
			staleDiscards++
		}
	}
	if staleDiscards != 1 {
		t.Fatalf("expected 1 stale token discard, got %d", staleDiscards)
	}
	checkOracle(t, cfg, s.Trace())
}

func TestP05SIM08And09PartitionsBidirectionalAndAsymmetric(t *testing.T) {
	cfg := simTestConfig(t)
	s, _ := sim.NewSimulator("partitions", cfg, 8, sim.DefaultSimBounds(), nil)

	// Isolate node-1 bidirectionally while keeping node-2 <-> node-3 open.
	for _, peer := range []string{"node-2", "node-3"} {
		_ = s.SetLinkEnabled("node-1", peer, false)
		_ = s.SetLinkEnabled(peer, "node-1", false)
	}
	mBlocked, _ := s.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("iso")}}, 4)
	mBC, _ := s.SubmitCall("node-2", "node-3", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("bc-ok")}}, 4)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}
	if c, _ := s.Completion(mBlocked.InstanceToken, mBlocked.AttemptSeq); !errors.Is(c.Err, transport.SentinelError(transport.ErrTimeout)) {
		t.Fatalf("isolated node-1->node-2 unexpectedly succeeded: %+v", c)
	}
	if c, _ := s.Completion(mBC.InstanceToken, mBC.AttemptSeq); c.Err != nil {
		t.Fatalf("unpartitioned node-2->node-3 failed: %+v", c)
	}

	// Asymmetric partition: enable node-1->node-2 ONLY, leave node-2->node-1 disabled!
	_ = s.SetLinkEnabled("node-1", "node-2", true)
	invBefore := len(s.EndpointInvocations("node-2"))
	mAsym12, _ := s.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("asym12")}}, 4)
	mAsym21, _ := s.SubmitCall("node-2", "node-1", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("asym21")}}, 4)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}
	// Request reached node-2 cleanly (invocation incremented), return dropped -> timeout!
	if len(s.EndpointInvocations("node-2")) != invBefore+1 {
		t.Fatalf("node-1->node-2 asymmetric request did not execute on node-2")
	}
	if c, _ := s.Completion(mAsym12.InstanceToken, mAsym12.AttemptSeq); !errors.Is(c.Err, transport.SentinelError(transport.ErrTimeout)) {
		t.Fatalf("asymmetric response-blocked call mismatch: %+v", c)
	}
	if c, _ := s.Completion(mAsym21.InstanceToken, mAsym21.AttemptSeq); !errors.Is(c.Err, transport.SentinelError(transport.ErrTimeout)) {
		t.Fatalf("asymmetric outbound-blocked call mismatch: %+v", c)
	}

	// Heal node-2->node-1 (does not resurrect prior dropped packets, fresh calls succeed!).
	_ = s.SetLinkEnabled("node-2", "node-1", true)
	mHeal, _ := s.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("healed")}}, 5)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}
	if c, _ := s.Completion(mHeal.InstanceToken, mHeal.AttemptSeq); c.Err != nil || string(c.Result.Payload.ProbeResp.Challenge) != "healed" {
		t.Fatalf("post-heal call failed: %+v", c)
	}
	checkOracle(t, cfg, s.Trace())
}

func TestP05SIM10StopRestartAndOldMessages(t *testing.T) {
	cfg := simTestConfig(t)
	s, _ := sim.NewSimulator("stop-restart", cfg, 9, sim.DefaultSimBounds(), nil)
	tokBefore, _ := s.EndpointToken("node-2")

	// Send frame while B is up, then stop B before delivery arrives.
	mBefore, _ := s.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("pre-stop")}}, 5)
	if err := s.StopEndpoint("node-2"); err != nil {
		t.Fatal(err)
	}
	if err := s.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}
	if c, _ := s.Completion(mBefore.InstanceToken, mBefore.AttemptSeq); !errors.Is(c.Err, transport.SentinelError(transport.ErrTimeout)) {
		t.Fatalf("expected timeout against stopped B, got %+v", c)
	}

	tokAfter, err := s.RestartEndpoint("node-2")
	if err != nil {
		t.Fatal(err)
	}
	if tokAfter == tokBefore {
		t.Fatalf("restarted node-2 reused prior instance token %x", tokAfter)
	}

	// Fresh call after restart succeeds.
	mAfter, _ := s.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("post-restart")}}, 5)
	if err := s.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}
	if c, _ := s.Completion(mAfter.InstanceToken, mAfter.AttemptSeq); c.Err != nil || string(c.Result.Payload.ProbeResp.Challenge) != "post-restart" {
		t.Fatalf("post-restart call failed: %+v", c)
	}

	// Adversarially inject a delayed pre-stop old request bytes into restarted node-2 (correlation checks wire structure).
	cid := cfg.ClusterID
	oldReqBytes, _ := wire.EncodeFrame(wire.Frame{
		Header: wire.EnvelopeHeader{
			Version: wire.Version, Direction: wire.DirectionRequest, Method: wire.MethodProbe,
			InstanceToken: [16]byte{1, 1, 1}, AttemptSeq: 1, Cluster: cid[:], Source: []byte("node-1"), Destination: []byte("node-2"),
		},
		Payload: wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("late-old")}},
	}, wire.DefaultOrdinaryBounds())
	if err := s.InjectRawFrame("node-1", "node-2", "request", oldReqBytes); err != nil {
		t.Fatal(err)
	}
	if err := s.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}
	checkOracle(t, cfg, s.Trace())
}

func TestP05SIM11BoundedExhaustionAndOracleNegatives(t *testing.T) {
	cfg := simTestConfig(t)
	sorted := cfg.SortedMembers()
	var m [3]string
	for i := range sorted {
		m[i] = sorted[i].NodeID
	}
	oCfg := sim.VerifyTraceConfig{Members: m, MaxSteps: 1000, RequireParent: true}

	// 1. Bounded step & queue exhaustion.
	tightBounds := sim.DefaultSimBounds()
	tightBounds.MaxPendingCalls = 1
	s, _ := sim.NewSimulator("tight-pending", cfg, 11, tightBounds, nil)
	if _, err := s.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("1")}}, 5); err != nil {
		t.Fatal(err)
	}
	if _, err := s.SubmitCall("node-1", "node-3", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("2")}}, 5); !errors.Is(err, transport.SentinelError(transport.ErrOverloaded)) {
		t.Fatalf("expected MaxPendingCalls ErrOverloaded, got %v", err)
	}

	tightSteps := sim.DefaultSimBounds()
	tightSteps.MaxSteps = 1
	s2, _ := sim.NewSimulator("tight-steps", cfg, 11, tightSteps, nil)
	_, _ = s2.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("1")}}, 5)
	if err := s2.RunUntilIdle(); err == nil || !strings.Contains(err.Error(), "step budget") {
		t.Fatalf("expected step budget exhaustion error, got %v", err)
	}

	tightEvents := sim.DefaultSimBounds()
	tightEvents.MaxEvents = 1
	sEvents, _ := sim.NewSimulator("tight-events", cfg, 11, tightEvents, nil)
	if _, err := sEvents.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("1")}}, 5); err == nil || !strings.Contains(err.Error(), "event queue cap") {
		t.Fatalf("expected event queue cap error, got %v", err)
	}

	tightHeld := sim.DefaultSimBounds()
	tightHeld.MaxHeldBytes = 10
	sHeld, _ := sim.NewSimulator("tight-held", cfg, 11, tightHeld, nil)
	_ = sHeld.AddLinkRule("node-1", "node-2", sim.FaultRule{ID: "hold-big", Direction: "request", Action: sim.FaultHold, RemainingUses: 1})
	if _, err := sHeld.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("0123456789")}}, 5); err == nil || !strings.Contains(err.Error(), "MaxHeldBytes") {
		t.Fatalf("expected MaxHeldBytes error, got %v", err)
	}

	tightDup := sim.DefaultSimBounds()
	tightDup.MaxDupFanout = 2
	sDup, _ := sim.NewSimulator("tight-dup", cfg, 11, tightDup, nil)
	if err := sDup.AddLinkRule("node-1", "node-2", sim.FaultRule{ID: "bad-dup", Direction: "request", Action: sim.FaultDuplicate, RemainingUses: 1, DupCount: 3}); err == nil || !strings.Contains(err.Error(), "duplicate fanout") {
		t.Fatalf("expected duplicate fanout error, got %v", err)
	}

	tightTrace := sim.DefaultSimBounds()
	tightTrace.MaxTraceRecords = 2
	sTrace, _ := sim.NewSimulator("tight-trace", cfg, 11, tightTrace, nil)
	if _, err := sTrace.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe, wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("1")}}, 5); err != nil {
		_ = err // may already fail during SubmitCall emit
	} else if err := sTrace.RunUntilIdle(); err == nil || !strings.Contains(err.Error(), "trace record cap") {
		t.Fatalf("expected trace record cap error, got %v", err)
	}

	// 2. Feed impossible fabricated traces to independent VerifyTrace oracle.
	negTraces := map[string][]sim.TraceRecord{
		"decreasing_tick": {
			{Schema: sim.TraceSchema, Step: 1, Tick: 5, Kind: sim.EventStop, Src: "node-1"},
			{Schema: sim.TraceSchema, Step: 2, Tick: 4, Kind: sim.EventRestart, Src: "node-1"},
		},
		"unknown_endpoint": {
			{Schema: sim.TraceSchema, Step: 1, Tick: 1, Kind: sim.EventStop, Src: "ghost-node"},
		},
		"duplicate_completion": {
			{Schema: sim.TraceSchema, Step: 1, Tick: 0, Kind: sim.EventCallSubmit, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1},
			{Schema: sim.TraceSchema, Step: 2, Tick: 1, Kind: sim.EventComplete, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, ParentStep: 1, Status: "TRANSPORT_TIMEOUT"},
			{Schema: sim.TraceSchema, Step: 3, Tick: 2, Kind: sim.EventComplete, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, ParentStep: 1, Status: "TRANSPORT_TIMEOUT"},
		},
		"handler_on_dropped_delivery": {
			{Schema: sim.TraceSchema, Step: 1, Tick: 0, Kind: sim.EventCallSubmit, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1},
			{Schema: sim.TraceSchema, Step: 2, Tick: 0, Kind: sim.EventSendReq, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, DeliveryID: 7, ParentStep: 1},
			{Schema: sim.TraceSchema, Step: 3, Tick: 0, Kind: sim.EventDropReq, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, DeliveryID: 7, ParentStep: 2},
			{Schema: sim.TraceSchema, Step: 4, Tick: 1, Kind: sim.EventHandlerEnter, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, DeliveryID: 7, ParentStep: 2},
		},
		"handler_on_malformed_frame": {
			{Schema: sim.TraceSchema, Step: 1, Tick: 0, Kind: sim.EventInjectFrame, Src: "node-1", Dst: "node-2", DeliveryID: 8},
			{Schema: sim.TraceSchema, Step: 2, Tick: 0, Kind: sim.EventDeliverReq, Src: "node-1", Dst: "node-2", DeliveryID: 8, ParentStep: 1},
			{Schema: sim.TraceSchema, Step: 3, Tick: 0, Kind: sim.EventRejectInbound, Src: "node-1", Dst: "node-2", DeliveryID: 8, ParentStep: 2, Reason: "MALFORMED_FRAME"},
			{Schema: sim.TraceSchema, Step: 4, Tick: 0, Kind: sim.EventHandlerEnter, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, DeliveryID: 8, ParentStep: 2},
		},
		"mismatched_attempt_valid_resp": {
			{Schema: sim.TraceSchema, Step: 1, Tick: 0, Kind: sim.EventCallSubmit, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1},
			{Schema: sim.TraceSchema, Step: 2, Tick: 0, Kind: sim.EventSendReq, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, DeliveryID: 1, ParentStep: 1},
			{Schema: sim.TraceSchema, Step: 3, Tick: 1, Kind: sim.EventDeliverReq, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, DeliveryID: 1, ParentStep: 2},
			{Schema: sim.TraceSchema, Step: 4, Tick: 1, Kind: sim.EventHandlerEnter, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, DeliveryID: 1, ParentStep: 3},
			{Schema: sim.TraceSchema, Step: 5, Tick: 1, Kind: sim.EventSendResp, Src: "node-2", Dst: "node-1", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, DeliveryID: 2, ParentStep: 4},
			{Schema: sim.TraceSchema, Step: 6, Tick: 2, Kind: sim.EventDeliverResp, Src: "node-3", Dst: "node-1", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, DeliveryID: 2, ParentStep: 5, Reason: "VALID"},
		},
		"fabricated_ok_without_resp_delivery": {
			{Schema: sim.TraceSchema, Step: 1, Tick: 0, Kind: sim.EventCallSubmit, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1},
			{Schema: sim.TraceSchema, Step: 2, Tick: 1, Kind: sim.EventComplete, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, ParentStep: 1, Status: "OK"},
		},
		"missing_parent": {
			{Schema: sim.TraceSchema, Step: 1, Tick: 0, Kind: sim.EventDeliverReq, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, DeliveryID: 99, ParentStep: 999},
		},
		"handler_on_stopped_node": {
			{Schema: sim.TraceSchema, Step: 1, Tick: 0, Kind: sim.EventCallSubmit, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1},
			{Schema: sim.TraceSchema, Step: 2, Tick: 0, Kind: sim.EventSendReq, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, DeliveryID: 10, ParentStep: 1},
			{Schema: sim.TraceSchema, Step: 3, Tick: 0, Kind: sim.EventStop, Src: "node-2"},
			{Schema: sim.TraceSchema, Step: 4, Tick: 1, Kind: sim.EventDeliverReq, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, DeliveryID: 10, ParentStep: 2},
			{Schema: sim.TraceSchema, Step: 5, Tick: 1, Kind: sim.EventHandlerEnter, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, DeliveryID: 10, ParentStep: 4},
		},
		"double_release_held": {
			{Schema: sim.TraceSchema, Step: 1, Tick: 0, Kind: sim.EventCallSubmit, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1},
			{Schema: sim.TraceSchema, Step: 2, Tick: 0, Kind: sim.EventSendReq, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, DeliveryID: 11, ParentStep: 1, FrameBytes: 80},
			{Schema: sim.TraceSchema, Step: 3, Tick: 0, Kind: sim.EventHoldReq, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, DeliveryID: 11, ParentStep: 2},
			{Schema: sim.TraceSchema, Step: 4, Tick: 1, Kind: sim.EventReleaseHeld, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, DeliveryID: 11, ParentStep: 3},
			{Schema: sim.TraceSchema, Step: 5, Tick: 2, Kind: sim.EventReleaseHeld, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, DeliveryID: 11, ParentStep: 4},
		},
	}

	for name, tr := range negTraces {
		t.Run("oracle_rejects_"+name, func(t *testing.T) {
			if err := sim.VerifyTrace(oCfg, tr); err == nil {
				t.Fatalf("VerifyTrace failed to reject impossible trace %q", name)
			}
		})
	}

	t.Run("oracle_rejects_exceeds_max_pending", func(t *testing.T) {
		pendingCfg := oCfg
		pendingCfg.MaxPending = 1
		tr := []sim.TraceRecord{
			{Schema: sim.TraceSchema, Step: 1, Tick: 0, Kind: sim.EventCallSubmit, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1},
			{Schema: sim.TraceSchema, Step: 2, Tick: 0, Kind: sim.EventCallSubmit, Src: "node-1", Dst: "node-3", Method: "Probe", TokenDigest: "t1", AttemptSeq: 2},
		}
		if err := sim.VerifyTrace(pendingCfg, tr); err == nil {
			t.Fatalf("VerifyTrace failed to reject trace exceeding MaxPending=1")
		}
	})

	t.Run("oracle_rejects_exceeds_max_held_bytes", func(t *testing.T) {
		heldCfg := oCfg
		heldCfg.MaxHeldBytes = 64
		tr := []sim.TraceRecord{
			{Schema: sim.TraceSchema, Step: 1, Tick: 0, Kind: sim.EventCallSubmit, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1},
			{Schema: sim.TraceSchema, Step: 2, Tick: 0, Kind: sim.EventSendReq, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, DeliveryID: 12, ParentStep: 1, FrameBytes: 100},
			{Schema: sim.TraceSchema, Step: 3, Tick: 0, Kind: sim.EventHoldReq, Src: "node-1", Dst: "node-2", Method: "Probe", TokenDigest: "t1", AttemptSeq: 1, DeliveryID: 12, ParentStep: 2},
		}
		if err := sim.VerifyTrace(heldCfg, tr); err == nil {
			t.Fatalf("VerifyTrace failed to reject trace exceeding MaxHeldBytes=64")
		}
	})
}

func TestP05SIM12GeneratedSeedCorpusAndSerializedReplay(t *testing.T) {
	cfg := simTestConfig(t)

	// Finite documented seed corpus: seeds 1001..1020 (20 scenarios, 16 actions each).
	var chosen sim.ScenarioSpec
	var chosenDigest string
	for seed := uint64(1001); seed <= 1020; seed++ {
		spec := sim.GenerateConcreteScenario(cfg, seed, 16)
		out, err := sim.ExecuteScenario(cfg, spec, nil)
		if err != nil {
			rawSpec, _ := json.Marshal(spec)
			t.Fatalf("corpus seed %d failed: %v\nspec=%s", seed, err, string(rawSpec))
		}
		if len(out.Trace) == 0 {
			t.Fatalf("corpus seed %d emitted empty trace", seed)
		}
		if seed == 1007 {
			chosen = spec
			chosenDigest = out.TraceDigest
		}
	}

	// Serialize seed 1007 scenario spec as JSON, unmarshal cleanly, and replay with zero randomness.
	specJSON, err := json.Marshal(chosen)
	if err != nil {
		t.Fatal(err)
	}
	var replayedSpec sim.ScenarioSpec
	if err := json.Unmarshal(specJSON, &replayedSpec); err != nil {
		t.Fatal(err)
	}
	replayOut, err := sim.ExecuteScenario(cfg, replayedSpec, nil)
	if err != nil {
		t.Fatalf("serialized replay failed: %v", err)
	}
	if replayOut.TraceDigest != chosenDigest {
		t.Fatalf("serialized replay digest %s != original %s", replayOut.TraceDigest, chosenDigest)
	}
}

func TestP05LIF06SimulatorCancelOrderingVariants(t *testing.T) {
	cfg := simTestConfig(t)

	// 1. Cancel-first (on-the-wire): receiver still executes handler, reply arrives later and emits LATE_DISCARD.
	sCancelFirst, _ := sim.NewSimulator("cancel-first", cfg, 71, sim.DefaultSimBounds(), nil)
	_ = sCancelFirst.SetLinkDelay("node-1", "node-2", 3, 0)
	_ = sCancelFirst.SetLinkDelay("node-2", "node-1", 3, 0)
	m1, _ := sCancelFirst.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("cf")}}, 20)
	_ = sCancelFirst.AdvanceTick(1)
	if err := sCancelFirst.CancelAttempt(m1.InstanceToken, m1.AttemptSeq); err != nil {
		t.Fatal(err)
	}
	if err := sCancelFirst.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}
	c1, ok := sCancelFirst.Completion(m1.InstanceToken, m1.AttemptSeq)
	if !ok || !errors.Is(c1.Err, transport.SentinelError(transport.ErrCanceled)) {
		t.Fatalf("expected ErrCanceled completion, got %+v", c1)
	}
	if len(sCancelFirst.EndpointInvocations("node-2")) != 1 {
		t.Fatalf("cancel-first should still record remote invocation when packet already on wire")
	}
	checkOracle(t, cfg, sCancelFirst.Trace())

	// 2. Response-first before late cancel: cancel records EventCancelSubmit without second completion.
	sRespFirst, _ := sim.NewSimulator("resp-first", cfg, 72, sim.DefaultSimBounds(), nil)
	m2, _ := sRespFirst.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("rf")}}, 20)
	if err := sRespFirst.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}
	if err := sRespFirst.CancelAttempt(m2.InstanceToken, m2.AttemptSeq); err != nil {
		t.Fatal(err)
	}
	c2, ok := sRespFirst.Completion(m2.InstanceToken, m2.AttemptSeq)
	if !ok || c2.Err != nil || string(c2.Result.Payload.ProbeResp.Challenge) != "rf" {
		t.Fatalf("response-first expected OK completion preserved, got %+v", c2)
	}
	checkOracle(t, cfg, sRespFirst.Trace())

	// 3. CancelDropsQueue=true: local pre-send queue removal prevents remote handler invocation.
	bDrop := sim.DefaultSimBounds()
	bDrop.CancelDropsQueue = true
	sDropQ, _ := sim.NewSimulator("cancel-drop-queue", cfg, 73, bDrop, nil)
	_ = sDropQ.SetLinkDelay("node-1", "node-2", 5, 0)
	m3, _ := sDropQ.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("dq")}}, 20)
	_ = sDropQ.AdvanceTick(1)
	if err := sDropQ.CancelAttempt(m3.InstanceToken, m3.AttemptSeq); err != nil {
		t.Fatal(err)
	}
	if err := sDropQ.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}
	if len(sDropQ.EndpointInvocations("node-2")) != 0 {
		t.Fatalf("CancelDropsQueue=true should prevent remote handler invocation")
	}
	checkOracle(t, cfg, sDropQ.Trace())
}

func TestP05SIM13ReleaseHeldLinkInflightAccounting(t *testing.T) {
	cfg := simTestConfig(t)
	s, err := sim.NewSimulator("release-held-inflight", cfg, 91, sim.DefaultSimBounds(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.SetLinkDelay("node-1", "node-2", 10, 0); err != nil {
		t.Fatal(err)
	}
	if err := s.AddLinkRule("node-1", "node-2", sim.FaultRule{
		ID: "hold-first", Direction: "request", Action: sim.FaultHold, RemainingUses: 1,
	}); err != nil {
		t.Fatal(err)
	}

	heldMeta, err := s.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("held")}}, 50)
	if err != nil {
		t.Fatal(err)
	}

	// Fill 63 active wire slots (MaxInflight = 64).
	wireMetas := make([]transport.AttemptMeta, 63)
	for i := 0; i < 63; i++ {
		wireMetas[i], err = s.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe,
			wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte(fmt.Sprintf("w-%d", i))}}, 50)
		if err != nil {
			t.Fatalf("submit wire %d: %v", i, err)
		}
	}

	var heldID uint64
	for _, r := range s.Trace() {
		if r.Kind == sim.EventHoldReq && r.AttemptSeq == heldMeta.AttemptSeq {
			heldID = r.DeliveryID
		}
	}
	if heldID == 0 {
		t.Fatalf("missing EventHoldReq delivery id")
	}

	// Releasing held packet MUST occupy slot #64 on the link so the 65th packet overflows MaxInflight and drops.
	if err := s.ReleaseHeld(heldID, 5); err != nil {
		t.Fatalf("ReleaseHeld: %v", err)
	}
	overflowMeta, err := s.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("overflow")}}, 50)
	if err != nil {
		t.Fatalf("submit overflow: %v", err)
	}
	if err := s.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}

	if c, ok := s.Completion(heldMeta.InstanceToken, heldMeta.AttemptSeq); !ok || c.Err != nil {
		t.Fatalf("released held attempt failed: %+v", c)
	}
	for i, wm := range wireMetas {
		if c, ok := s.Completion(wm.InstanceToken, wm.AttemptSeq); !ok || c.Err != nil {
			t.Fatalf("inflight wire attempt %d failed: %+v", i, c)
		}
	}
	if c, ok := s.Completion(overflowMeta.InstanceToken, overflowMeta.AttemptSeq); !ok || !errors.Is(c.Err, transport.SentinelError(transport.ErrTimeout)) {
		t.Fatalf("65th overflow attempt expected ErrTimeout from link MaxInflight drop, got %+v", c)
	}

	// Post-drain call confirms link inflight counter returned cleanly to zero.
	freshMeta, err := s.SubmitCall("node-1", "node-2", transport.CallerContext{}, wire.MethodProbe,
		wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("fresh")}}, 50)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.RunUntilIdle(); err != nil {
		t.Fatal(err)
	}
	if c, ok := s.Completion(freshMeta.InstanceToken, freshMeta.AttemptSeq); !ok || c.Err != nil {
		t.Fatalf("post-drain call failed: %+v", c)
	}
	checkOracle(t, cfg, s.Trace())
}
