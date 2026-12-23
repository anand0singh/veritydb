package server

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/raft"
	"veritydb/internal/session"
	"veritydb/internal/storage/mvcc"
	"veritydb/internal/txncodec"
	"veritydb/pkg/protocol"
)

const (
	phase08RetryWarning        = "Outcome unknown for this attempt; retry strictly with the exact same client_id, sequence, and canonical command bytes."
	maxEncodedReadHTTPResponse = 25 << 20 // covers 256 x 65536 base64 values + 256 keys + JSON metadata (< 23.5 MiB)
)

func (c *ConsensusRuntime) emitRespAttempt(ev ResponseWriteEvent) {
	if c.opts.OnResponseWriteAttempt != nil {
		c.opts.OnResponseWriteAttempt(ev)
	}
}

func (c *ConsensusRuntime) baseTxnResponse(attemptID string) protocol.ReplicatedTxnResponse {
	return protocol.ReplicatedTxnResponse{
		ProtocolVersion: protocol.ClientProtocolVersion1,
		SemanticsEpoch:  protocol.SemanticsEpoch8,
		ClusterID:       c.cfg.ClusterID.String(),
		NodeID:          c.nodeID,
		Incarnation:     protocol.Uint64String(c.opts.Incarnation),
		AttemptID:       attemptID,
	}
}

func (c *ConsensusRuntime) handleReplicatedTxn(w http.ResponseWriter, r *http.Request) {
	if c.sm == nil {
		c.rt.clientHdlr.handleUnsupportedTxn(w, r)
		return
	}

	resp := c.baseTxnResponse("")
	body, status, err := c.rt.clientHdlr.readStrictBody(r)
	if err != nil {
		env := protocol.ErrorEnvelopeFrom(err)
		resp.Classification = protocol.TxnNotAdmitted
		resp.Error = &env
		c.emitRespAttempt(ResponseWriteEvent{NodeID: c.nodeID, Incarnation: c.opts.Incarnation, Classification: string(resp.Classification), StatusCode: status})
		writeJSONReject(w, status, resp)
		return
	}

	limits := c.cfg.Limits
	cmd, canonBytes, attemptID, err := txncodec.DecodeClientTxnEnvelope(body, limits)
	resp.AttemptID = attemptID
	if err != nil {
		code, _ := model.ErrorCodeOf(err)
		httpCode := http.StatusBadRequest
		if code == model.ErrLimitExceeded {
			httpCode = http.StatusRequestEntityTooLarge
		}
		env := protocol.ErrorEnvelopeFrom(err)
		resp.Classification = protocol.TxnNotAdmitted
		resp.Error = &env
		c.emitRespAttempt(ResponseWriteEvent{NodeID: c.nodeID, Incarnation: c.opts.Incarnation, AttemptID: attemptID, Classification: string(resp.Classification), StatusCode: httpCode})
		writeJSON(w, httpCode, resp)
		return
	}

	cmdSum := sha256.Sum256(canonBytes)
	seqDTO := protocol.Uint64String(cmd.Sequence)
	resp.ClientID = cmd.ClientID.String()
	resp.Sequence = &seqDTO
	resp.CommandSHA256 = hex.EncodeToString(cmdSum[:])

	if ferr := c.FatalErr(); ferr != nil || c.stopping.Load() {
		uErr := ferr
		if uErr == nil {
			uErr = model.NewError(model.ErrNotLeader, model.CategoryLeadership, "runtime", "node shutting down before transaction admission")
		}
		env := protocol.ErrorEnvelopeFrom(uErr)
		resp.Classification = protocol.TxnNotAdmitted
		resp.Error = &env
		c.emitRespAttempt(ResponseWriteEvent{NodeID: c.nodeID, Incarnation: c.opts.Incarnation, AttemptID: attemptID, Classification: string(resp.Classification), StatusCode: http.StatusServiceUnavailable})
		writeJSON(w, http.StatusServiceUnavailable, resp)
		return
	}

	c.mu.Lock()
	node := c.node
	c.mu.Unlock()
	if node == nil {
		env := protocol.ErrorEnvelopeFrom(model.NewError(model.ErrNotLeader, model.CategoryLeadership, "runtime", "consensus node unstarted"))
		resp.Classification = protocol.TxnNotAdmitted
		resp.Error = &env
		writeJSON(w, http.StatusServiceUnavailable, resp)
		return
	}

	waitCtx, cancelWait := context.WithTimeout(r.Context(), c.waitTimeout)
	defer cancelWait()
	// Coordinate drain cancellation cleanly while keeping r.Context() deadline active.
	combinedCtx, cancelCombined := context.WithCancel(waitCtx)
	defer cancelCombined()
	stopWatch := context.AfterFunc(c.drainCtx, cancelCombined)
	defer stopWatch()

	propRes, propErr := node.Propose(combinedCtx, canonBytes, true)
	if !propRes.Admitted {
		errOut := propErr
		if errOut == nil && propRes.Err != nil {
			errOut = propRes.Err
		}
		code, _ := model.ErrorCodeOf(errOut)
		httpCode := http.StatusServiceUnavailable
		switch code {
		case model.ErrNotLeader:
			httpCode = http.StatusConflict
			stCtx, stCancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
			if engSt, stErr := node.Status(stCtx); stErr == nil {
				resp.LeaderHint = engSt.LeaderHint
				obsT := protocol.Uint64String(engSt.CurrentTerm)
				resp.ObservedTerm = &obsT
			}
			stCancel()
		case model.ErrVersionNotApplied:
			httpCode = http.StatusServiceUnavailable
		case model.ErrOverload:
			httpCode = http.StatusTooManyRequests
		case model.ErrLimitExceeded:
			httpCode = http.StatusRequestEntityTooLarge
		case model.ErrInvalidCommand:
			httpCode = http.StatusBadRequest
		case model.ErrCanceled:
			httpCode = http.StatusRequestTimeout
		case model.ErrPoisoned, model.ErrStorageFailure:
			httpCode = http.StatusServiceUnavailable
		}
		env := protocol.ErrorEnvelopeFrom(errOut)
		resp.Classification = protocol.TxnNotAdmitted
		resp.Error = &env
		c.emitRespAttempt(ResponseWriteEvent{NodeID: c.nodeID, Incarnation: c.opts.Incarnation, AttemptID: attemptID, Classification: string(resp.Classification), StatusCode: httpCode})
		writeJSON(w, httpCode, resp)
		return
	}

	if propErr == nil && propRes.Outcome == raft.ProposalApplied && propRes.TxnOutcome.HasResult {
		if c.opts.ResponseHooks != nil && c.opts.ResponseHooks.OnBeforeTxnResponseWrite != nil {
			c.opts.ResponseHooks.OnBeforeTxnResponseWrite(propRes.Token, propRes.TxnOutcome.OutcomeVersion)
		}

		decision := propRes.TxnOutcome.SessionDecision
		if decision == session.DecisionIdentityRefused {
			var expPtr *protocol.Uint64String
			if propRes.TxnOutcome.RefusalCode == model.ErrSequenceGap && propRes.TxnOutcome.ExpectedSequence > 0 {
				v := protocol.Uint64String(propRes.TxnOutcome.ExpectedSequence)
				expPtr = &v
			}
			resp.Classification = protocol.TxnTerminal
			resp.Decision = session.DecisionIdentityRefused
			resp.Refusal = &protocol.IdentityRefusalDTO{
				Authority:          "replicated_raft_rsm",
				Code:               propRes.TxnOutcome.RefusalCode,
				CarryingEntryIndex: protocol.Uint64String(propRes.Token.Index),
				EntryTerm:          protocol.Uint64String(propRes.AppliedTerm),
				ExpectedSequence:   expPtr,
			}
			c.emitRespAttempt(ResponseWriteEvent{
				NodeID:         c.nodeID,
				Incarnation:    c.opts.Incarnation,
				AttemptID:      attemptID,
				Classification: string(resp.Classification) + ":" + decision,
				Term:           propRes.AppliedTerm,
				Index:          propRes.Token.Index,
				StatusCode:     http.StatusOK,
			})
			writeJSON(w, http.StatusOK, resp)
			return
		}

		statusStr := "ok"
		if propRes.TxnOutcome.Code != model.ResultOK {
			statusStr = "rejected"
		}
		var failDTO *protocol.FailureDetailDTO
		if propRes.TxnOutcome.HasFailure && propRes.TxnOutcome.Failure != nil {
			failDTO = &protocol.FailureDetailDTO{
				Section: propRes.TxnOutcome.Failure.Section,
				Index:   propRes.TxnOutcome.Failure.Index,
				Reason:  propRes.TxnOutcome.Failure.Reason,
			}
		}
		canonB64 := ""
		if len(propRes.TxnOutcome.CanonicalResult) > 0 {
			canonB64 = base64.StdEncoding.EncodeToString(propRes.TxnOutcome.CanonicalResult)
		}
		resp.Classification = protocol.TxnTerminal
		resp.Decision = decision
		resp.Result = &protocol.ReplicatedTxnResultDTO{
			Authority:          "replicated_raft_rsm",
			Status:             statusStr,
			Code:               propRes.TxnOutcome.Code,
			OutcomeVersion:     protocol.Uint64String(propRes.TxnOutcome.OutcomeVersion),
			CarryingEntryIndex: protocol.Uint64String(propRes.Token.Index),
			EntryTerm:          protocol.Uint64String(propRes.AppliedTerm),
			HasFailure:         propRes.TxnOutcome.HasFailure,
			Failure:            failDTO,
			EffectiveChanges:   propRes.TxnOutcome.EffectiveChanges,
			NotDeduplicated:    false,
			CanonicalResultB64: canonB64,
		}
		c.emitRespAttempt(ResponseWriteEvent{
			NodeID:         c.nodeID,
			Incarnation:    c.opts.Incarnation,
			AttemptID:      attemptID,
			Classification: string(resp.Classification) + ":" + decision,
			Term:           propRes.AppliedTerm,
			Index:          propRes.Token.Index,
			StatusCode:     http.StatusOK,
		})
		writeJSON(w, http.StatusOK, resp)
		return
	}

	errUnknown := propErr
	if errUnknown == nil {
		errUnknown = propRes.Err
	}
	if errUnknown == nil {
		errUnknown = model.NewError(model.ErrUnknownOutcome, model.CategoryAmbiguous, "proposal", "transaction outcome unknown after admission")
	}
	env := protocol.ErrorEnvelopeFrom(errUnknown)
	resp.Classification = protocol.TxnUnknown
	resp.RetryWarning = phase08RetryWarning
	resp.Error = &env
	if propRes.Token.Index > 0 {
		atTerm := protocol.Uint64String(propRes.Token.Term)
		atIdx := protocol.Uint64String(propRes.Token.Index)
		resp.AttemptedTerm = &atTerm
		resp.AttemptedIndex = &atIdx
		resp.AttemptedIndexIsNotCommit = true
	}
	httpCode := http.StatusGatewayTimeout
	if code, ok := model.ErrorCodeOf(errUnknown); ok && code != model.ErrCanceled && r.Context().Err() == nil && waitCtx.Err() == nil {
		httpCode = http.StatusServiceUnavailable
	}
	c.emitRespAttempt(ResponseWriteEvent{
		NodeID:         c.nodeID,
		Incarnation:    c.opts.Incarnation,
		AttemptID:      attemptID,
		Classification: string(resp.Classification),
		Term:           propRes.Token.Term,
		Index:          propRes.Token.Index,
		StatusCode:     httpCode,
	})
	writeJSON(w, httpCode, resp)
}

func (c *ConsensusRuntime) writeReadError(w http.ResponseWriter, statusCode int, mode protocol.ReadConsistencyMode, diagApplied *protocol.Uint64String, err error) {
	env := protocol.ErrorEnvelopeFrom(err)
	writeJSON(w, statusCode, protocol.ReplicatedReadResponse{
		ProtocolVersion:        protocol.ClientProtocolVersion1,
		ClusterID:              c.cfg.ClusterID.String(),
		NodeID:                 c.nodeID,
		Incarnation:            protocol.Uint64String(c.opts.Incarnation),
		Mode:                   mode,
		StaleLocalSemantics:    true,
		DiagnosticLocalApplied: diagApplied,
		Error:                  &env,
	})
}

func (c *ConsensusRuntime) handleReplicatedRead(w http.ResponseWriter, r *http.Request) {
	if c.sm == nil {
		c.rt.clientHdlr.handleUnsupportedRead(w, r)
		return
	}
	if !c.rt.clientHdlr.tryAcquireReadSlot() {
		c.writeReadError(w, http.StatusServiceUnavailable, "", nil,
			model.NewError(model.ErrOverload, model.CategoryBackpressure, "read", "read concurrency limit reached"))
		return
	}
	defer c.rt.clientHdlr.releaseReadSlot()

	body, status, err := c.rt.clientHdlr.readStrictBody(r)
	if err != nil {
		c.writeReadError(w, status, "", nil, err)
		return
	}

	var req protocol.ReplicatedReadRequest
	if err := config.DecodeStrictJSONObject(body, &req, model.ErrInvalidCommand, model.CategoryValidation); err != nil {
		c.writeReadError(w, http.StatusBadRequest, "", nil, err)
		return
	}
	if req.ProtocolVersion != nil && *req.ProtocolVersion != protocol.ClientProtocolVersion1 {
		c.writeReadError(w, http.StatusBadRequest, "", nil, model.FormatCodedError(
			model.ErrUnsupportedVersion, model.CategoryCompatibility, "protocol_version",
			"unsupported client protocol_version %d (want %d)", *req.ProtocolVersion, protocol.ClientProtocolVersion1))
		return
	}
	if req.Mode == nil || strings.TrimSpace(*req.Mode) == "" {
		c.writeReadError(w, http.StatusBadRequest, "", nil, model.NewError(
			model.ErrInvalidCommand, model.CategoryValidation, "mode", "explicit consistency mode (LOCAL or HISTORICAL) is required"))
		return
	}

	mode := protocol.ReadConsistencyMode(*req.Mode)
	switch mode {
	case protocol.ReadModeLOCAL:
		if req.Version != nil {
			c.writeReadError(w, http.StatusBadRequest, mode, nil, model.NewError(
				model.ErrInvalidCommand, model.CategoryValidation, "version", "LOCAL read must not specify exact version"))
			return
		}
	case protocol.ReadModeHISTORICAL:
		if req.Version == nil {
			c.writeReadError(w, http.StatusBadRequest, mode, nil, model.NewError(
				model.ErrInvalidCommand, model.CategoryValidation, "version", "HISTORICAL read requires exact version"))
			return
		}
	case protocol.ReadModeSTRONG, protocol.ReadModeLINEARIZABLE:
		c.writeReadError(w, http.StatusNotImplemented, mode, nil, model.FormatCodedError(
			model.ErrNotImplemented, model.CategoryUnsupported, "mode",
			"consistency mode %q requires read barriers implemented in Phase 09", *req.Mode))
		return
	default:
		c.writeReadError(w, http.StatusBadRequest, "", nil, model.FormatCodedError(
			model.ErrInvalidCommand, model.CategoryValidation, "mode",
			"unsupported or unknown consistency mode %q (want LOCAL or HISTORICAL)", *req.Mode))
		return
	}

	limits := c.cfg.Limits
	if len(req.KeysB64) == 0 || len(req.KeysB64) > limits.MaxReadBatchKeys {
		c.writeReadError(w, http.StatusBadRequest, mode, nil, model.FormatCodedError(
			model.ErrInvalidCommand, model.CategoryValidation, "keys_b64",
			"keys_b64 count %d must be in 1..%d", len(req.KeysB64), limits.MaxReadBatchKeys))
		return
	}
	keys := make([][]byte, len(req.KeysB64))
	for i, kb64 := range req.KeysB64 {
		kBytes, derr := txncodec.DecodeCanonicalBase64(fmt.Sprintf("keys_b64[%d]", i), kb64, limits.MaxKeyBytes, "key")
		if derr != nil {
			code, _ := model.ErrorCodeOf(derr)
			httpCode := http.StatusBadRequest
			if code == model.ErrLimitExceeded {
				httpCode = http.StatusRequestEntityTooLarge
			}
			c.writeReadError(w, httpCode, mode, nil, derr)
			return
		}
		if len(kBytes) == 0 {
			c.writeReadError(w, http.StatusBadRequest, mode, nil, model.FormatCodedError(
				model.ErrInvalidCommand, model.CategoryValidation, fmt.Sprintf("keys_b64[%d]", i), "read key must be non-empty"))
			return
		}
		keys[i] = kBytes
	}

	if ferr := c.FatalErr(); ferr != nil || c.stopping.Load() {
		uErr := ferr
		if uErr == nil {
			uErr = model.NewError(model.ErrPoisoned, model.CategoryStorage, "runtime", "node unhealthy or shutting down")
		}
		c.writeReadError(w, http.StatusServiceUnavailable, mode, nil, uErr)
		return
	}

	c.mu.Lock()
	node := c.node
	c.mu.Unlock()
	if node == nil {
		c.writeReadError(w, http.StatusServiceUnavailable, mode, nil,
			model.NewError(model.ErrVersionUnavailable, model.CategoryAvailability, "read", "consensus node unstarted"))
		return
	}

	// Refuse all normal public reads cleanly while recovering commit knowledge or unhealthy.
	stCtx, stCancel := context.WithTimeout(r.Context(), 500*time.Millisecond)
	engSt, stErr := node.Status(stCtx)
	stCancel()
	if stErr != nil || !engSt.Healthy || engSt.ConsumerFailed {
		c.writeReadError(w, http.StatusServiceUnavailable, mode, nil,
			model.NewError(model.ErrPoisoned, model.CategoryStorage, "read", "node state machine unhealthy or stopping"))
		return
	}
	if !engSt.LocalReadReady {
		c.writeReadError(w, http.StatusServiceUnavailable, mode, nil,
			model.NewError(model.ErrVersionUnavailable, model.CategoryAvailability, "readiness",
				"node is still recovering committed state; public reads unavailable until local readiness target is applied"))
		return
	}

	var rv *mvcc.ReadView
	if mode == protocol.ReadModeLOCAL {
		rv, err = c.sm.AcquireLatest()
	} else {
		rv, err = c.sm.AcquireAt(uint64(*req.Version))
	}
	if err != nil {
		code, _ := model.ErrorCodeOf(err)
		httpCode := http.StatusServiceUnavailable
		var diagApplied *protocol.Uint64String
		if code == model.ErrVersionNotApplied || code == model.ErrVersionCompacted {
			httpCode = http.StatusConflict
			if b, _, perr := c.sm.PublishedApplied(); perr == nil {
				v := protocol.Uint64String(b)
				diagApplied = &v
			}
		}
		c.writeReadError(w, httpCode, mode, diagApplied, err)
		return
	}

	batch, err := rv.GetMany(keys)
	if err != nil {
		code, _ := model.ErrorCodeOf(err)
		httpCode := http.StatusInternalServerError
		if code == model.ErrLimitExceeded {
			httpCode = http.StatusRequestEntityTooLarge
		}
		c.writeReadError(w, httpCode, mode, nil, err)
		return
	}

	estBytes := int64(512)
	for i, item := range batch.Items {
		estBytes += int64(len(keys[i])*2 + len(item.Value)*2 + 192)
	}
	if !c.rt.clientHdlr.reserveReadBytes(estBytes) {
		c.writeReadError(w, http.StatusServiceUnavailable, mode, nil,
			model.NewError(model.ErrOverload, model.CategoryBackpressure, "read.memory", "concurrent read response memory budget exhausted"))
		return
	}
	defer c.rt.clientHdlr.releaseReadBytes(estBytes)

	itemsDTO := make([]protocol.ReplicatedReadItemDTO, len(batch.Items))
	for i, item := range batch.Items {
		var valPtr *string
		if item.Found {
			enc := base64.StdEncoding.EncodeToString(item.Value)
			valPtr = &enc
		}
		itemsDTO[i] = protocol.ReplicatedReadItemDTO{
			KeyB64:           base64.StdEncoding.EncodeToString(keys[i]),
			Status:           string(item.Status),
			Found:            item.Found,
			ValueB64:         valPtr,
			MutationIndex:    protocol.Uint64String(item.MutationIndex),
			Deleted:          item.Deleted,
			TombstoneVersion: protocol.Uint64String(item.TombstoneVersion),
		}
	}

	outResp := protocol.ReplicatedReadResponse{
		ProtocolVersion:     protocol.ClientProtocolVersion1,
		ClusterID:           c.cfg.ClusterID.String(),
		NodeID:              c.nodeID,
		Incarnation:         protocol.Uint64String(c.opts.Incarnation),
		Mode:                mode,
		StaleLocalSemantics: true,
		SnapshotVersion:     protocol.Uint64String(batch.Version),
		RetentionFloor:      protocol.Uint64String(rv.RetentionFloor()),
		Items:               itemsDTO,
	}
	encoded, merr := json.Marshal(outResp)
	if merr != nil {
		c.writeReadError(w, http.StatusInternalServerError, mode, nil,
			model.WrapError(model.ErrInvariantViolation, model.CategoryInternal, "read.marshal", "failed encoding read response", merr))
		return
	}
	encoded = append(encoded, '\n')
	maxRespCap := int64(c.maxReadResponseBytes)
	if maxRespCap > maxEncodedReadHTTPResponse {
		maxRespCap = maxEncodedReadHTTPResponse
	}
	if int64(len(encoded)) > maxRespCap {
		c.writeReadError(w, http.StatusRequestEntityTooLarge, mode, nil, model.FormatCodedError(
			model.ErrLimitExceeded, model.CategoryValidation, "read.response_bytes",
			"encoded multi-key read response %d exceeds limit %d", len(encoded), maxRespCap))
		return
	}

	if r.Context().Err() != nil {
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(encoded)))
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(encoded)
}
