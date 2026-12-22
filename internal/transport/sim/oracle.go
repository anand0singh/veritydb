package sim

import (
	"fmt"
	"math"
)

// VerifyTraceConfig supplies cluster membership and resource bounds to the independent oracle.
type VerifyTraceConfig struct {
	Members       [3]string
	MaxSteps      uint64
	MaxHeldBytes  int
	MaxPending    int
	RequireParent bool
}

type attemptTuple struct {
	token string
	seq   uint64
}

type attemptOracleState struct {
	submitted    bool
	src          string
	dst          string
	method       string
	deliveredOK  bool
	completed    bool
	completeStep uint64
}

// VerifyTrace independently inspects a trace history without importing or querying
// Scheduler state. Rejects non-monotone ticks, bad causal parent links, handler execution on
// dropped/rejected deliveries, duplicate terminal completions, mismatched tuples, and leaked limits.
func VerifyTrace(cfg VerifyTraceConfig, records []TraceRecord) error {
	if len(records) == 0 {
		return fmt.Errorf("oracle: empty trace")
	}
	validMember := make(map[string]bool, 3)
	for _, m := range cfg.Members {
		validMember[m] = true
	}

	var prevTick uint64
	seenSteps := make(map[uint64]TraceRecord, len(records))
	attempts := make(map[attemptTuple]*attemptOracleState)
	deliveredReq := make(map[uint64]TraceRecord)
	deliveredResp := make(map[uint64]TraceRecord)
	droppedOrRejectedDeliv := make(map[uint64]bool)
	enteredHandler := make(map[uint64]TraceRecord)
	enteredHandlerByStep := make(map[uint64]TraceRecord)
	sentResp := make(map[uint64]TraceRecord)
	injectedDeliv := make(map[uint64]TraceRecord)
	heldPackets := make(map[uint64]int)
	nodeAlive := make(map[string]bool, 3)
	for _, m := range cfg.Members {
		nodeAlive[m] = true
	}
	activePending := 0
	heldBytes := 0

	for i, r := range records {
		wantStep := uint64(i + 1)
		if r.Schema != TraceSchema {
			return fmt.Errorf("oracle step %d: invalid schema %q", r.Step, r.Schema)
		}
		if r.Step != wantStep {
			return fmt.Errorf("oracle step index mismatch: got %d, want consecutive %d", r.Step, wantStep)
		}
		if cfg.MaxSteps > 0 && r.Step > cfg.MaxSteps {
			return fmt.Errorf("oracle step %d exceeds MaxSteps %d", r.Step, cfg.MaxSteps)
		}
		if i > 0 && r.Tick < prevTick {
			return fmt.Errorf("oracle step %d: decreasing logical tick %d < %d", r.Step, r.Tick, prevTick)
		}
		prevTick = r.Tick

		if r.FrameBytes < 0 || r.FrameBytes > math.MaxInt32 {
			return fmt.Errorf("oracle step %d: invalid frame_bytes %d", r.Step, r.FrameBytes)
		}

		// Endpoint membership checks
		switch r.Kind {
		case EventStop, EventRestart, EventCancelSubmit:
			if !validMember[r.Src] {
				return fmt.Errorf("oracle step %d: unknown member %q on %s", r.Step, r.Src, r.Kind)
			}
		case EventRuleAdded:
			if r.Src != "" && !validMember[r.Src] {
				return fmt.Errorf("oracle step %d: unknown rule src %q", r.Step, r.Src)
			}
		default:
			if !validMember[r.Src] || !validMember[r.Dst] || r.Src == r.Dst {
				return fmt.Errorf("oracle step %d (%s): invalid directed endpoints %q -> %q", r.Step, r.Kind, r.Src, r.Dst)
			}
		}

		// Causal ParentStep check
		if r.ParentStep > 0 {
			parent, ok := seenSteps[r.ParentStep]
			if !ok || parent.Step >= r.Step {
				return fmt.Errorf("oracle step %d: missing or future parent_step %d", r.Step, r.ParentStep)
			}
		}

		key := attemptTuple{token: r.TokenDigest, seq: r.AttemptSeq}

		switch r.Kind {
		case EventCallSubmit:
			if r.TokenDigest == "" || r.AttemptSeq == 0 {
				return fmt.Errorf("oracle step %d: CALL_SUBMIT requires nonzero token_digest and attempt_seq", r.Step)
			}
			if _, exists := attempts[key]; exists {
				return fmt.Errorf("oracle step %d: duplicate attempt identity (%s, %d)", r.Step, r.TokenDigest, r.AttemptSeq)
			}
			activePending++
			if cfg.MaxPending > 0 && activePending > cfg.MaxPending {
				return fmt.Errorf("oracle step %d: active pending calls %d exceeds MaxPending %d", r.Step, activePending, cfg.MaxPending)
			}
			attempts[key] = &attemptOracleState{
				submitted: true,
				src:       r.Src,
				dst:       r.Dst,
				method:    r.Method,
			}

		case EventStop:
			nodeAlive[r.Src] = false

		case EventRestart:
			nodeAlive[r.Src] = true

		case EventHoldReq:
			if r.DeliveryID == 0 {
				return fmt.Errorf("oracle step %d: HOLD_REQ missing delivery_id", r.Step)
			}
			if _, dup := heldPackets[r.DeliveryID]; dup {
				return fmt.Errorf("oracle step %d: duplicate HOLD_REQ delivery_id %d", r.Step, r.DeliveryID)
			}
			p, ok := seenSteps[r.ParentStep]
			if !ok || p.Kind != EventSendReq || p.DeliveryID != r.DeliveryID {
				return fmt.Errorf("oracle step %d: HOLD_REQ missing causal SEND_REQ parent", r.Step)
			}
			heldPackets[r.DeliveryID] = p.FrameBytes
			heldBytes += p.FrameBytes
			if cfg.MaxHeldBytes > 0 && heldBytes > cfg.MaxHeldBytes {
				return fmt.Errorf("oracle step %d: held_bytes %d exceeds MaxHeldBytes %d", r.Step, heldBytes, cfg.MaxHeldBytes)
			}

		case EventHoldResp:
			if r.DeliveryID == 0 {
				return fmt.Errorf("oracle step %d: HOLD_RESP missing delivery_id", r.Step)
			}
			if _, dup := heldPackets[r.DeliveryID]; dup {
				return fmt.Errorf("oracle step %d: duplicate HOLD_RESP delivery_id %d", r.Step, r.DeliveryID)
			}
			p, ok := seenSteps[r.ParentStep]
			if !ok || p.Kind != EventSendResp || p.DeliveryID != r.DeliveryID {
				return fmt.Errorf("oracle step %d: HOLD_RESP missing causal SEND_RESP parent", r.Step)
			}
			heldPackets[r.DeliveryID] = p.FrameBytes
			heldBytes += p.FrameBytes
			if cfg.MaxHeldBytes > 0 && heldBytes > cfg.MaxHeldBytes {
				return fmt.Errorf("oracle step %d: held_bytes %d exceeds MaxHeldBytes %d", r.Step, heldBytes, cfg.MaxHeldBytes)
			}

		case EventReleaseHeld:
			if r.DeliveryID == 0 {
				return fmt.Errorf("oracle step %d: RELEASE_HELD missing delivery_id", r.Step)
			}
			hb, ok := heldPackets[r.DeliveryID]
			if !ok {
				return fmt.Errorf("oracle step %d: RELEASE_HELD for non-held or already-released delivery %d", r.Step, r.DeliveryID)
			}
			delete(heldPackets, r.DeliveryID)
			heldBytes -= hb

		case EventSendReq:
			st, ok := attempts[key]
			if !ok || !st.submitted {
				return fmt.Errorf("oracle step %d: SEND_REQ without CALL_SUBMIT for (%s,%d)", r.Step, r.TokenDigest, r.AttemptSeq)
			}
			if r.Src != st.src || r.Dst != st.dst || r.Method != st.method {
				return fmt.Errorf("oracle step %d: SEND_REQ tuple mismatch", r.Step)
			}

		case EventInjectFrame:
			if r.DeliveryID == 0 {
				return fmt.Errorf("oracle step %d: INJECT_FRAME missing delivery_id", r.Step)
			}
			if _, dup := injectedDeliv[r.DeliveryID]; dup {
				return fmt.Errorf("oracle step %d: duplicate injected delivery_id %d", r.Step, r.DeliveryID)
			}
			injectedDeliv[r.DeliveryID] = r

		case EventDropReq:
			if r.DeliveryID == 0 {
				return fmt.Errorf("oracle step %d: DROP_REQ missing delivery_id", r.Step)
			}
			if _, alreadyDeliv := deliveredReq[r.DeliveryID]; alreadyDeliv {
				return fmt.Errorf("oracle step %d: DROP_REQ after DELIVER_REQ for delivery %d", r.Step, r.DeliveryID)
			}
			droppedOrRejectedDeliv[r.DeliveryID] = true

		case EventRejectInbound:
			if r.DeliveryID != 0 {
				if _, entered := enteredHandler[r.DeliveryID]; entered {
					return fmt.Errorf("oracle step %d: REJECT_INBOUND after HANDLER_ENTER for delivery %d", r.Step, r.DeliveryID)
				}
				droppedOrRejectedDeliv[r.DeliveryID] = true
			}

		case EventDeliverReq:
			if r.DeliveryID == 0 {
				return fmt.Errorf("oracle step %d: DELIVER_REQ missing delivery_id", r.Step)
			}
			if droppedOrRejectedDeliv[r.DeliveryID] {
				return fmt.Errorf("oracle step %d: DELIVER_REQ for already dropped delivery %d", r.Step, r.DeliveryID)
			}
			if prevD, dup := deliveredReq[r.DeliveryID]; dup {
				return fmt.Errorf("oracle step %d: duplicate delivery_id %d (first at step %d)", r.Step, r.DeliveryID, prevD.Step)
			}
			if cfg.RequireParent && r.ParentStep == 0 {
				return fmt.Errorf("oracle step %d: DELIVER_REQ missing causal parent_step", r.Step)
			}
			if r.ParentStep > 0 {
				p := seenSteps[r.ParentStep]
				if p.Kind != EventSendReq && p.Kind != EventReleaseHeld && p.Kind != EventInjectFrame {
					return fmt.Errorf("oracle step %d: DELIVER_REQ unexpected parent kind %s", r.Step, p.Kind)
				}
				if p.DeliveryID != r.DeliveryID || p.Src != r.Src || p.Dst != r.Dst {
					return fmt.Errorf("oracle step %d: DELIVER_REQ mismatch vs parent %d", r.Step, r.ParentStep)
				}
			}
			deliveredReq[r.DeliveryID] = r

		case EventHandlerEnter:
			if !nodeAlive[r.Dst] {
				return fmt.Errorf("oracle step %d: HANDLER_ENTER on stopped endpoint %q", r.Step, r.Dst)
			}
			if droppedOrRejectedDeliv[r.DeliveryID] {
				return fmt.Errorf("oracle step %d: HANDLER_ENTER invoked for dropped/rejected delivery %d", r.Step, r.DeliveryID)
			}
			dRec, ok := deliveredReq[r.DeliveryID]
			if !ok {
				return fmt.Errorf("oracle step %d: HANDLER_ENTER without DELIVER_REQ for delivery %d", r.Step, r.DeliveryID)
			}
			if dRec.Src != r.Src || dRec.Dst != r.Dst || (dRec.Method != "" && dRec.Method != r.Method) {
				return fmt.Errorf("oracle step %d: HANDLER_ENTER endpoint/method mismatches DELIVER_REQ", r.Step)
			}
			if dRec.TokenDigest != "" && (dRec.TokenDigest != r.TokenDigest || dRec.AttemptSeq != r.AttemptSeq) {
				return fmt.Errorf("oracle step %d: HANDLER_ENTER attempt tuple mismatches DELIVER_REQ", r.Step)
			}
			enteredHandler[r.DeliveryID] = r
			enteredHandlerByStep[r.Step] = r

		case EventSendResp:
			if r.DeliveryID == 0 {
				return fmt.Errorf("oracle step %d: SEND_RESP missing delivery_id", r.Step)
			}
			if _, dup := sentResp[r.DeliveryID]; dup {
				return fmt.Errorf("oracle step %d: duplicate SEND_RESP delivery_id %d", r.Step, r.DeliveryID)
			}
			hRec, ok := enteredHandlerByStep[r.ParentStep]
			if !ok {
				return fmt.Errorf("oracle step %d: SEND_RESP before/without causal HANDLER_ENTER parent %d for delivery %d", r.Step, r.ParentStep, r.DeliveryID)
			}
			// Reverse endpoints on response leg!
			if r.Src != hRec.Dst || r.Dst != hRec.Src || r.Method != hRec.Method || r.TokenDigest != hRec.TokenDigest || r.AttemptSeq != hRec.AttemptSeq {
				return fmt.Errorf("oracle step %d: SEND_RESP failed endpoint/correlation check against handler", r.Step)
			}
			sentResp[r.DeliveryID] = r

		case EventDropResp:
			if _, alreadyDeliv := deliveredResp[r.DeliveryID]; alreadyDeliv {
				return fmt.Errorf("oracle step %d: DROP_RESP after DELIVER_RESP for delivery %d", r.Step, r.DeliveryID)
			}
			if _, ok := sentResp[r.DeliveryID]; !ok {
				if _, inj := injectedDeliv[r.DeliveryID]; !inj {
					return fmt.Errorf("oracle step %d: DROP_RESP without SEND_RESP for delivery %d", r.Step, r.DeliveryID)
				}
			}
			droppedOrRejectedDeliv[r.DeliveryID] = true

		case EventDeliverResp:
			if r.DeliveryID == 0 {
				return fmt.Errorf("oracle step %d: DELIVER_RESP missing delivery_id", r.Step)
			}
			if droppedOrRejectedDeliv[r.DeliveryID] {
				return fmt.Errorf("oracle step %d: DELIVER_RESP for dropped delivery %d", r.Step, r.DeliveryID)
			}
			if prevR, dup := deliveredResp[r.DeliveryID]; dup {
				return fmt.Errorf("oracle step %d: duplicate DELIVER_RESP delivery_id %d (first at step %d)", r.Step, r.DeliveryID, prevR.Step)
			}
			_, hasSent := sentResp[r.DeliveryID]
			inj, hasInj := injectedDeliv[r.DeliveryID]
			if !hasSent && !hasInj {
				return fmt.Errorf("oracle step %d: DELIVER_RESP without SEND_RESP or INJECT_FRAME for delivery %d", r.Step, r.DeliveryID)
			}
			if hasInj && !hasSent && (inj.Src != r.Src || inj.Dst != r.Dst) {
				return fmt.Errorf("oracle step %d: DELIVER_RESP mismatch vs INJECT_FRAME", r.Step)
			}
			deliveredResp[r.DeliveryID] = r
			if r.Reason == "VALID" || r.Reason == "STATUS_OK" {
				if sRec, ok := sentResp[r.DeliveryID]; ok {
					if r.Src != sRec.Src || r.Dst != sRec.Dst || r.Method != sRec.Method || r.TokenDigest != sRec.TokenDigest || r.AttemptSeq != sRec.AttemptSeq {
						return fmt.Errorf("oracle step %d: DELIVER_RESP mismatch vs SEND_RESP", r.Step)
					}
				}
				st, ok := attempts[key]
				if !ok {
					return fmt.Errorf("oracle step %d: DELIVER_RESP marked %s for unknown attempt (%s,%d)", r.Step, r.Reason, r.TokenDigest, r.AttemptSeq)
				}
				if r.Src != st.dst || r.Dst != st.src || r.Method != st.method {
					return fmt.Errorf("oracle step %d: DELIVER_RESP tuple mismatch vs CALL_SUBMIT", r.Step)
				}
				st.deliveredOK = true
			}

		case EventComplete:
			st, ok := attempts[key]
			if !ok {
				return fmt.Errorf("oracle step %d: COMPLETE for unknown/fabricated attempt (%s,%d)", r.Step, r.TokenDigest, r.AttemptSeq)
			}
			if r.Src != st.src || r.Dst != st.dst || r.Method != st.method {
				return fmt.Errorf("oracle step %d: COMPLETE endpoint/method mismatch vs CALL_SUBMIT", r.Step)
			}
			if st.completed {
				return fmt.Errorf("oracle step %d: duplicate COMPLETE for attempt (%s,%d) (first at step %d)", r.Step, r.TokenDigest, r.AttemptSeq, st.completeStep)
			}
			if r.Status == "OK" && !st.deliveredOK {
				return fmt.Errorf("oracle step %d: fabricated COMPLETE OK without valid correlated DELIVER_RESP for (%s,%d)", r.Step, r.TokenDigest, r.AttemptSeq)
			}
			st.completed = true
			st.completeStep = r.Step
			if activePending > 0 {
				activePending--
			}

		case EventLateDiscard:
			if st, ok := attempts[key]; ok && !st.completed {
				return fmt.Errorf("oracle step %d: LATE_DISCARD observed before attempt (%s,%d) completed", r.Step, r.TokenDigest, r.AttemptSeq)
			}
		}

		seenSteps[r.Step] = r
	}
	return nil
}
