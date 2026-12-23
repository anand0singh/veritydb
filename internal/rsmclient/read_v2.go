package rsmclient

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/readsvc"
	"veritydb/pkg/protocol"
)

// ReadV2Options controls optional minimum-version, waiting, and single-deadline retry behavior.
type ReadV2Options struct {
	MinVersion *uint64
	Wait       bool
	Timeout    time.Duration
}

// ReadV2Once executes strictly ONE POST /v2/read request against endpoint with full response validation.
func (c *Client) ReadV2Once(ctx context.Context, endpoint string, mode readsvc.Mode, atVersion, minVersion *uint64, wait bool, timeoutMS uint64, keys [][]byte) (protocol.ReadV2Response, int, error) {
	base, expectedNode, err := c.checkEndpointAllowed(endpoint)
	if err != nil {
		return protocol.ReadV2Response{}, 0, err
	}
	bodyReq, err := readsvc.EncodeReadV2Request(mode, keys, atVersion, minVersion, wait, timeoutMS)
	if err != nil {
		return protocol.ReadV2Response{}, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v2/read", bytes.NewReader(bodyReq))
	if err != nil {
		return protocol.ReadV2Response{}, 0, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := c.httpCl.Do(req)
	if err != nil {
		return protocol.ReadV2Response{}, 0, err
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode >= 300 && resp.StatusCode <= maxAllowedRedirectCode {
		return protocol.ReadV2Response{}, resp.StatusCode, model.FormatCodedError(
			model.ErrInvalidCommand, model.CategoryValidation, "http.redirect",
			"refused HTTP redirect %d on /v2/read", resp.StatusCode)
	}
	ct := resp.Header.Get("Content-Type")
	if ct != "" && ct != "application/json" && ct != "application/json; charset=utf-8" {
		return protocol.ReadV2Response{}, resp.StatusCode, model.FormatCodedError(
			model.ErrInvalidCommand, model.CategoryValidation, "content_type",
			"unexpected /v2/read Content-Type %q", ct)
	}

	raw, err := readBoundedBody(resp.Body, defaultMaxReadBodyBytes)
	if err != nil {
		return protocol.ReadV2Response{}, resp.StatusCode, err
	}
	var out protocol.ReadV2Response
	if err := config.DecodeStrictJSONObject(raw, &out, model.ErrInvalidCommand, model.CategoryValidation); err != nil {
		return protocol.ReadV2Response{}, resp.StatusCode, err
	}
	if resp.StatusCode == http.StatusOK {
		if verr := readsvc.ValidateReadV2Success(out, mode, keys, atVersion, minVersion, c.expectedCluster, expectedNode); verr != nil {
			return protocol.ReadV2Response{}, resp.StatusCode, verr
		}
		return out, resp.StatusCode, nil
	}
	if c.expectedCluster != "" && out.ClusterID != "" && out.ClusterID != c.expectedCluster {
		return protocol.ReadV2Response{}, resp.StatusCode, model.FormatCodedError(
			model.ErrInvalidCommand, model.CategoryValidation, "cluster_id",
			"read v2 error cluster_id mismatch %q != %q", out.ClusterID, c.expectedCluster)
	}
	if out.Error != nil {
		return out, resp.StatusCode, model.NewError(out.Error.Code, out.Error.Category, out.Error.Field, out.Error.Message)
	}
	return out, resp.StatusCode, fmt.Errorf("read v2 HTTP status %d", resp.StatusCode)
}

// GetMany issues a LINEARIZABLE read across configured endpoints under one shared operation deadline.
// It never downgrades consistency mode, never drops min_version, and rejects unconfigured redirect hints.
func (c *Client) GetMany(ctx context.Context, endpoints []string, keys [][]byte, opts ReadV2Options) (protocol.ReadV2Response, error) {
	return c.readV2WithRetry(ctx, endpoints, readsvc.ModeLinearizable, nil, opts, keys)
}

// GetAtVersion issues an exact AT_VERSION historical read across configured endpoints under one shared deadline.
func (c *Client) GetAtVersion(ctx context.Context, endpoints []string, version uint64, keys [][]byte, opts ReadV2Options) (protocol.ReadV2Response, error) {
	v := version
	return c.readV2WithRetry(ctx, endpoints, readsvc.ModeAtVersion, &v, opts, keys)
}

// GetLocal issues an explicitly stale-permitted LOCAL read across configured endpoints under one shared deadline.
func (c *Client) GetLocal(ctx context.Context, endpoints []string, keys [][]byte, opts ReadV2Options) (protocol.ReadV2Response, error) {
	return c.readV2WithRetry(ctx, endpoints, readsvc.ModeLocal, nil, opts, keys)
}

func isRetryableReadV2Error(status int, err error) bool {
	if err == nil {
		return false
	}
	if status == 0 {
		return true // transport error (connection refused/reset)
	}
	code, ok := model.ErrorCodeOf(err)
	if !ok {
		return status == http.StatusServiceUnavailable || status == http.StatusGatewayTimeout
	}
	switch code {
	case model.ErrNotLeader, model.ErrVersionUnavailable, model.ErrOverload, model.ErrNoQuorum, model.ErrCanceled:
		return true
	case model.ErrVersionNotApplied:
		return status == http.StatusServiceUnavailable // leader readiness lag
	default:
		return false
	}
}

func (c *Client) readV2WithRetry(ctx context.Context, endpoints []string, mode readsvc.Mode, atVersion *uint64, opts ReadV2Options, keys [][]byte) (protocol.ReadV2Response, error) {
	if len(endpoints) == 0 {
		return protocol.ReadV2Response{}, model.NewError(model.ErrInvalidConfig, model.CategoryValidation, "endpoints", "at least one endpoint is required")
	}
	totalTimeout := opts.Timeout
	if totalTimeout <= 0 {
		totalTimeout = readsvc.DefaultReadTimeout
	}
	opCtx, cancel := context.WithTimeout(ctx, totalTimeout)
	defer cancel()

	// Pre-index configured endpoints for hint routing without ever following external hosts.
	hintToURL := make(map[string]string, len(endpoints))
	for _, ep := range endpoints {
		norm, expNode, err := c.checkEndpointAllowed(ep)
		if err != nil {
			return protocol.ReadV2Response{}, err
		}
		if expNode != "" {
			hintToURL[expNode] = norm
		}
	}

	var lastErr error
	backoff := 20 * time.Millisecond
	nextEP := 0
	for {
		if opCtx.Err() != nil {
			if lastErr != nil {
				return protocol.ReadV2Response{}, model.WrapError(model.ErrCanceled, model.CategoryCanceled, "read_v2",
					"operation deadline exhausted before succeeding", lastErr)
			}
			return protocol.ReadV2Response{}, model.WrapError(model.ErrCanceled, model.CategoryCanceled, "read_v2",
				"operation deadline exhausted", opCtx.Err())
		}

		ep := endpoints[nextEP%len(endpoints)]
		nextEP++

		var remMS uint64
		if dl, ok := opCtx.Deadline(); ok {
			rem := time.Until(dl)
			if rem <= 0 {
				continue
			}
			remMS = uint64(rem.Milliseconds())
			if remMS == 0 {
				remMS = 1
			}
			if remMS > protocol.MaxReadV2TimeoutMS {
				remMS = protocol.MaxReadV2TimeoutMS
			}
		}

		resp, status, err := c.ReadV2Once(opCtx, ep, mode, atVersion, opts.MinVersion, opts.Wait, remMS, keys)
		if err == nil {
			return resp, nil
		}
		lastErr = err
		if !isRetryableReadV2Error(status, err) {
			return resp, err
		}
		if resp.LeaderHint != "" {
			if hintedURL, ok := hintToURL[resp.LeaderHint]; ok {
				for idx, cand := range endpoints {
					if normalizeBaseURL(cand) == hintedURL {
						nextEP = idx
						break
					}
				}
			}
		}

		timer := time.NewTimer(backoff)
		select {
		case <-timer.C:
		case <-opCtx.Done():
			timer.Stop()
		}
		if backoff < 200*time.Millisecond {
			backoff *= 2
			if backoff > 200*time.Millisecond {
				backoff = 200 * time.Millisecond
			}
		}
	}
}
