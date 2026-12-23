package server

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"strings"

	"veritydb/internal/model"
	"veritydb/internal/readsvc"
	"veritydb/pkg/protocol"
)

func (c *ConsensusRuntime) readStrictV2Body(r *http.Request) ([]byte, int, error) {
	if !isJSONContentType(r) {
		return nil, http.StatusUnsupportedMediaType, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "content_type",
			"Content-Type application/json required")
	}
	if ceVals := r.Header.Values("Content-Encoding"); len(ceVals) > 0 && !(len(ceVals) == 1 && strings.ToLower(ceVals[0]) == "identity") {
		return nil, http.StatusUnsupportedMediaType, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "content_encoding",
			"compressed client request bodies are prohibited")
	}
	maxBody := readsvc.DefaultMaxReqBodyBytes
	if r.ContentLength > int64(maxBody) {
		return nil, http.StatusRequestEntityTooLarge, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "body",
			"read v2 request body %d exceeds limit %d", r.ContentLength, maxBody)
	}
	body, err := io.ReadAll(io.LimitReader(r.Body, int64(maxBody)+1))
	if err != nil {
		return nil, http.StatusBadRequest, model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "body",
			"failed reading read v2 request body", err)
	}
	if len(body) > maxBody {
		return nil, http.StatusRequestEntityTooLarge, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "body",
			"read v2 request body exceeds limit %d", maxBody)
	}
	return body, 0, nil
}

func (c *ConsensusRuntime) writeReadV2Error(w http.ResponseWriter, statusCode int, mode readsvc.Mode, err error) {
	if mode == "" {
		mode = readsvc.ModeLinearizable
	}
	env := protocol.ErrorEnvelopeFrom(err)
	writeJSON(w, statusCode, protocol.ReadV2Response{
		ProtocolVersion:  protocol.ClientProtocolVersion1,
		SemanticsEpoch:   protocol.SemanticsEpoch8,
		ClusterID:        c.cfg.ClusterID.String(),
		NodeID:           c.nodeID,
		Incarnation:      protocol.Uint64String(c.opts.Incarnation),
		Mode:             string(mode),
		StaleAllowed:     mode != readsvc.ModeLinearizable,
		ConsistencyLabel: mode.ConsistencyLabel(),
		Error:            &env,
	})
}

// handleReadV2 serves POST /v2/read with default LINEARIZABLE, canonical AT_VERSION, and LOCAL modes.
func (c *ConsensusRuntime) handleReadV2(w http.ResponseWriter, r *http.Request) {
	if c.readSvc == nil {
		c.writeReadV2Error(w, http.StatusNotImplemented, readsvc.ModeLinearizable,
			model.NewError(model.ErrNotImplemented, model.CategoryUnsupported, "read_v2",
				"version-2 distributed read service not enabled on this node"))
		return
	}

	body, status, err := c.readStrictV2Body(r)
	if err != nil {
		c.writeReadV2Error(w, status, "", err)
		return
	}

	spec, parsedMode, err := readsvc.ParseReadV2Request(body, c.cfg.Limits, c.cfg.ClusterID.String(),
		c.readSvc.DefaultTimeout(), c.readSvc.MaxTimeout())
	if err != nil {
		httpCode := http.StatusBadRequest
		if code, _ := model.ErrorCodeOf(err); code == model.ErrLimitExceeded {
			httpCode = http.StatusRequestEntityTooLarge
		}
		c.writeReadV2Error(w, httpCode, parsedMode, err)
		return
	}

	// Coordinate shutdown drain cleanly while preserving r.Context() deadline.
	combinedCtx, cancelCombined := context.WithCancel(r.Context())
	defer cancelCombined()
	stopWatch := context.AfterFunc(c.drainCtx, cancelCombined)
	defer stopWatch()

	_, encoded, httpCode, execErr := c.readSvc.Execute(combinedCtx, spec)
	if r.Context().Err() != nil && execErr != nil {
		// Client already disconnected; avoid writing partial/spurious error.
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Content-Length", strconv.Itoa(len(encoded)))
	w.WriteHeader(httpCode)
	_, _ = w.Write(encoded)
}
