// Package readsvc implements VerityDB's Phase 09 distributed read consistency
// coordinator, request specification/validation, bounded resource accounting,
// and lost-wakeup-free minimum-version notifications.
package readsvc

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"strings"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/txncodec"
	"veritydb/pkg/protocol"
)

const (
	// DefaultMaxStrongWaiters caps concurrent admitted strong read coordinators per node.
	DefaultMaxStrongWaiters = 64
	// DefaultMaxReadWorkers caps concurrent lookup/encoding workers per node.
	DefaultMaxReadWorkers = 16
	// DefaultMaxReqBodyBytes caps raw POST /v2/read HTTP request size (512 KiB).
	DefaultMaxReqBodyBytes = protocol.MaxReadV2RequestBodyBytes
	// DefaultMaxRespBodyBytes caps encoded POST /v2/read HTTP response size (24 MiB).
	DefaultMaxRespBodyBytes = protocol.MaxReadV2ResponseBytes
	// DefaultMaxAggregateRespBudget caps total concurrent reserved encoded response bytes (64 MiB).
	DefaultMaxAggregateRespBudget int64 = 64 << 20
	// DefaultReadTimeout is applied when caller omits timeout_ms.
	DefaultReadTimeout = 5 * time.Second
	// MaxReadTimeout caps caller-supplied timeout_ms.
	MaxReadTimeout = 30 * time.Second
)

// Mode enumerates the three normative Phase 09 public read consistency modes.
type Mode string

const (
	ModeLinearizable Mode = "LINEARIZABLE"
	ModeAtVersion    Mode = "AT_VERSION"
	ModeLocal        Mode = "LOCAL"
)

// IsValid reports whether m is one of the canonical Phase 09 modes.
func (m Mode) IsValid() bool {
	switch m {
	case ModeLinearizable, ModeAtVersion, ModeLocal:
		return true
	default:
		return false
	}
}

// ConsistencyLabel returns the stable human/machine consistency label for m.
func (m Mode) ConsistencyLabel() string {
	switch m {
	case ModeLinearizable:
		return "linearizable-logged-barrier"
	case ModeAtVersion:
		return "exact-historical-snapshot"
	case ModeLocal:
		return "local-potentially-stale"
	default:
		return "unknown"
	}
}

// ReadSpec is the validated, immutable, owned specification for one read attempt.
type ReadSpec struct {
	Mode          Mode
	OrderedKeys   [][]byte // owned deep copies in exact request order, duplicates preserved
	HasAtVersion  bool
	AtVersion     uint64
	HasMinVersion bool
	MinVersion    uint64
	Wait          bool
	Timeout       time.Duration
	ClusterID     string
}

// ParseReadV2Request decodes and strictly validates a raw POST /v2/read JSON body.
// Rejects malformed JSON, duplicate/unknown fields, trailing tokens, explicit nulls,
// invalid mode combinations, empty/oversized keys, and non-canonical base64/integers.
func ParseReadV2Request(body []byte, limits model.Limits, clusterID string, defaultTimeout, maxTimeout time.Duration) (ReadSpec, Mode, error) {
	if len(body) > DefaultMaxReqBodyBytes {
		return ReadSpec{}, "", model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "body",
			"read v2 request body %d exceeds limit %d", len(body), DefaultMaxReqBodyBytes)
	}
	if defaultTimeout <= 0 {
		defaultTimeout = DefaultReadTimeout
	}
	if maxTimeout <= 0 {
		maxTimeout = MaxReadTimeout
	}
	if limits == (model.Limits{}) {
		limits = model.DefaultLimits()
	}

	var req protocol.ReadV2Request
	if err := decodeStrictNoNullJSON(body, &req); err != nil {
		return ReadSpec{}, "", err
	}

	if req.ProtocolVersion != nil && *req.ProtocolVersion != protocol.ClientProtocolVersion1 {
		return ReadSpec{}, "", model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "protocol_version",
			"unsupported client protocol_version %d (want %d)", *req.ProtocolVersion, protocol.ClientProtocolVersion1)
	}

	// Omitted mode defaults strictly to LINEARIZABLE. Empty string or unknown mode is rejected.
	mode := ModeLinearizable
	if req.Mode != nil {
		if *req.Mode == "" || strings.TrimSpace(*req.Mode) != *req.Mode {
			return ReadSpec{}, "", model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "mode",
				"mode must be LINEARIZABLE, AT_VERSION, or LOCAL")
		}
		mode = Mode(*req.Mode)
		if !mode.IsValid() {
			return ReadSpec{}, "", model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "mode",
				"unsupported mode %q (want LINEARIZABLE, AT_VERSION, or LOCAL)", *req.Mode)
		}
	}

	// Validate mode-specific version field combinations.
	switch mode {
	case ModeAtVersion:
		if req.AtVersion == nil {
			return ReadSpec{}, mode, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "at_version",
				"AT_VERSION requires explicit at_version")
		}
		if req.MinVersion != nil {
			return ReadSpec{}, mode, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "min_version",
				"AT_VERSION forbids min_version")
		}
	case ModeLocal, ModeLinearizable:
		if req.AtVersion != nil {
			return ReadSpec{}, mode, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "at_version",
				"%s forbids at_version", mode)
		}
	}

	waitFlag := false
	if req.Wait != nil {
		waitFlag = *req.Wait
	}
	if waitFlag && req.AtVersion == nil && req.MinVersion == nil {
		return ReadSpec{}, mode, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "wait",
			"wait=true requires at_version or min_version")
	}

	timeout := defaultTimeout
	if req.TimeoutMS != nil {
		ms := uint64(*req.TimeoutMS)
		if ms == 0 {
			return ReadSpec{}, mode, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "timeout_ms",
				"timeout_ms must be positive (unbounded wait prohibited)")
		}
		maxMS := uint64(maxTimeout / time.Millisecond)
		if maxMS == 0 {
			maxMS = 1
		}
		if ms > maxMS || ms > uint64(math.MaxInt64/int64(time.Millisecond)) {
			return ReadSpec{}, mode, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "timeout_ms",
				"timeout_ms %d exceeds maximum %d", ms, maxMS)
		}
		timeout = time.Duration(ms) * time.Millisecond
	}

	if len(req.Keys) == 0 || len(req.Keys) > limits.MaxReadBatchKeys {
		return ReadSpec{}, mode, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "keys",
			"keys count %d must be in 1..%d", len(req.Keys), limits.MaxReadBatchKeys)
	}

	ownedKeys := make([][]byte, len(req.Keys))
	for i, kb64 := range req.Keys {
		kBytes, err := txncodec.DecodeCanonicalBase64(fmt.Sprintf("keys[%d]", i), kb64, limits.MaxKeyBytes, "key")
		if err != nil {
			return ReadSpec{}, mode, err
		}
		if len(kBytes) == 0 {
			return ReadSpec{}, mode, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation,
				fmt.Sprintf("keys[%d]", i), "read key must be non-empty")
		}
		ownedKeys[i] = kBytes
	}

	spec := ReadSpec{
		Mode:        mode,
		OrderedKeys: ownedKeys,
		Wait:        waitFlag,
		Timeout:     timeout,
		ClusterID:   clusterID,
	}
	if req.AtVersion != nil {
		spec.HasAtVersion = true
		spec.AtVersion = uint64(*req.AtVersion)
	}
	if req.MinVersion != nil {
		spec.HasMinVersion = true
		spec.MinVersion = uint64(*req.MinVersion)
	}
	return spec, mode, nil
}

// decodeStrictNoNullJSON rejects duplicate keys, unknown fields, trailing junk,
// non-object roots, and explicit null at any depth using streaming json.Decoder.
func decodeStrictNoNullJSON(body []byte, dst any) error {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "json", "expected JSON object")
	}
	if err := checkStrictJSONTokens(trimmed); err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	dec.UseNumber()
	if err := dec.Decode(dst); err != nil {
		return model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "json", "strict JSON decode failed", err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "json", "trailing JSON data prohibited")
	}
	return nil
}

func checkStrictJSONTokens(raw []byte) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var walk func(depth int) error
	walk = func(depth int) error {
		if depth > 16 {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "json", "JSON nesting depth exceeded")
		}
		tok, err := dec.Token()
		if err != nil {
			return model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "json", "malformed JSON token", err)
		}
		switch v := tok.(type) {
		case nil:
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "json", "explicit null is prohibited")
		case json.Delim:
			if v == '{' {
				seen := make(map[string]bool)
				for dec.More() {
					kt, kerr := dec.Token()
					if kerr != nil {
						return model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "json", "malformed JSON object key", kerr)
					}
					ks, ok := kt.(string)
					if !ok {
						return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "json", "non-string JSON object key")
					}
					if seen[ks] {
						return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "json", "duplicate JSON field %q", ks)
					}
					seen[ks] = true
					if err := walk(depth + 1); err != nil {
						return err
					}
				}
				if _, err := dec.Token(); err != nil {
					return model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "json", "unterminated JSON object", err)
				}
			} else if v == '[' {
				for dec.More() {
					if err := walk(depth + 1); err != nil {
						return err
					}
				}
				if _, err := dec.Token(); err != nil {
					return model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "json", "unterminated JSON array", err)
				}
			}
		}
		return nil
	}
	if err := walk(0); err != nil {
		return err
	}
	if _, err := dec.Token(); err != io.EOF {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "json", "trailing JSON value prohibited")
	}
	return nil
}

// EncodeReadV2Request serializes a validated request parameters set into canonical POST /v2/read JSON.
func EncodeReadV2Request(mode Mode, keys [][]byte, atVersion, minVersion *uint64, wait bool, timeoutMS uint64) ([]byte, error) {
	pv := protocol.ClientProtocolVersion1
	mStr := string(mode)
	ks := make([]string, len(keys))
	for i, k := range keys {
		ks[i] = base64.StdEncoding.EncodeToString(k)
	}
	req := protocol.ReadV2Request{
		ProtocolVersion: &pv,
		Mode:            &mStr,
		Keys:            ks,
	}
	if atVersion != nil {
		v := protocol.Uint64String(*atVersion)
		req.AtVersion = &v
	}
	if minVersion != nil {
		v := protocol.Uint64String(*minVersion)
		req.MinVersion = &v
	}
	if wait {
		w := true
		req.Wait = &w
	}
	if timeoutMS > 0 {
		t := protocol.Uint64String(timeoutMS)
		req.TimeoutMS = &t
	}
	return json.Marshal(req)
}

// ValidateReadV2Success checks complete response invariants on the client side before accepting data.
func ValidateReadV2Success(resp protocol.ReadV2Response, wantMode Mode, wantKeys [][]byte, wantAt, wantMin *uint64, expectedCluster, expectedNode string) error {
	if resp.ProtocolVersion != protocol.ClientProtocolVersion1 {
		return model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "protocol_version",
			"unexpected protocol_version %d", resp.ProtocolVersion)
	}
	if resp.SemanticsEpoch != protocol.SemanticsEpoch8 {
		return model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "semantics_epoch",
			"unexpected semantics_epoch %d (want %d)", resp.SemanticsEpoch, protocol.SemanticsEpoch8)
	}
	if expectedCluster != "" && resp.ClusterID != expectedCluster {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "cluster_id",
			"cluster_id mismatch %q != %q", resp.ClusterID, expectedCluster)
	}
	if expectedNode != "" && resp.NodeID != expectedNode {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "node_id",
			"node_id mismatch %q != %q", resp.NodeID, expectedNode)
	}
	if resp.Error != nil {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "error", "success response must not carry error")
	}
	if resp.Mode != string(wantMode) {
		return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryConsistency, "mode",
			"response mode %q != requested %q", resp.Mode, wantMode)
	}
	snapVer := uint64(resp.SnapshotVersion)
	floor := uint64(resp.RetentionFloor)
	if snapVer < floor {
		return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryConsistency, "snapshot_version",
			"snapshot_version %d < retention_floor %d", snapVer, floor)
	}
	switch wantMode {
	case ModeLinearizable:
		if resp.StaleAllowed {
			return model.NewError(model.ErrInvariantViolation, model.CategoryConsistency, "stale_allowed",
				"LINEARIZABLE response must set stale_allowed=false")
		}
		if resp.Barrier == nil {
			return model.NewError(model.ErrInvariantViolation, model.CategoryConsistency, "barrier",
				"LINEARIZABLE response missing barrier proof")
		}
		if uint64(resp.Barrier.BarrierIndex) != snapVer {
			return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryConsistency, "barrier.barrier_index",
				"barrier_index %d != snapshot_version %d", resp.Barrier.BarrierIndex, snapVer)
		}
		if uint64(resp.Barrier.BarrierTerm) == 0 || uint64(resp.Barrier.ObservedTermAtAuth) == 0 || resp.Barrier.AttemptID == "" {
			return model.NewError(model.ErrInvariantViolation, model.CategoryConsistency, "barrier",
				"LINEARIZABLE barrier metadata incomplete")
		}
		if wantMin != nil && snapVer < *wantMin {
			return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryConsistency, "snapshot_version",
				"LINEARIZABLE snapshot_version %d < requested min_version %d", snapVer, *wantMin)
		}
	case ModeAtVersion:
		if !resp.StaleAllowed || resp.Barrier != nil {
			return model.NewError(model.ErrInvariantViolation, model.CategoryConsistency, "barrier",
				"AT_VERSION response must set stale_allowed=true and omit barrier proof")
		}
		if wantAt != nil && snapVer != *wantAt {
			return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryConsistency, "snapshot_version",
				"AT_VERSION snapshot_version %d != requested %d", snapVer, *wantAt)
		}
	case ModeLocal:
		if !resp.StaleAllowed || resp.Barrier != nil {
			return model.NewError(model.ErrInvariantViolation, model.CategoryConsistency, "barrier",
				"LOCAL response must set stale_allowed=true and omit barrier proof")
		}
		if wantMin != nil && snapVer < *wantMin {
			return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryConsistency, "snapshot_version",
				"LOCAL snapshot_version %d < requested min_version %d", snapVer, *wantMin)
		}
	}

	if len(resp.Items) != len(wantKeys) {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "items",
			"item count %d != requested key count %d", len(resp.Items), len(wantKeys))
	}
	for i, it := range resp.Items {
		gotKey, err := txncodec.DecodeCanonicalBase64(fmt.Sprintf("items[%d].key", i), it.Key, model.DefaultMaxKeyBytes, "key")
		if err != nil {
			return err
		}
		if !bytes.Equal(gotKey, wantKeys[i]) {
			return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryConsistency,
				fmt.Sprintf("items[%d].key", i), "response key order or bytes mismatch request")
		}
		switch it.Status {
		case "PRESENT":
			if !it.Found || it.Deleted || it.Value == nil || uint64(it.MutationVersion) == 0 || uint64(it.MutationVersion) > snapVer || uint64(it.TombstoneVersion) != 0 {
				return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryConsistency,
					fmt.Sprintf("items[%d]", i), "inconsistent PRESENT item metadata")
			}
			if _, err := txncodec.DecodeCanonicalBase64(fmt.Sprintf("items[%d].value", i), *it.Value, model.DefaultMaxValueBytes, "value"); err != nil {
				return err
			}
		case "DELETED":
			if it.Found || !it.Deleted || it.Value != nil || uint64(it.MutationVersion) != 0 || uint64(it.TombstoneVersion) == 0 || uint64(it.TombstoneVersion) > snapVer {
				return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryConsistency,
					fmt.Sprintf("items[%d]", i), "inconsistent DELETED item metadata")
			}
		case "NEVER_MUTATED":
			if it.Found || it.Deleted || it.Value != nil || uint64(it.MutationVersion) != 0 || uint64(it.TombstoneVersion) != 0 {
				return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryConsistency,
					fmt.Sprintf("items[%d]", i), "inconsistent NEVER_MUTATED item metadata")
			}
		default:
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation,
				fmt.Sprintf("items[%d].status", i), "unknown item status %q", it.Status)
		}
	}
	return nil
}

// CheckedEstimateReadV2ResponseBytes conservatively estimates the maximum encoded JSON size
// for a batch response using checked uint64 arithmetic to prevent overflow before allocation.
func CheckedEstimateReadV2ResponseBytes(keys [][]byte, vals [][]byte, maxCap int64) (int64, error) {
	total := uint64(1024) // envelope overhead + barrier metadata
	for i := range keys {
		kB64 := uint64(base64.StdEncoding.EncodedLen(len(keys[i])))
		var vB64 uint64
		if i < len(vals) {
			vB64 = uint64(base64.StdEncoding.EncodedLen(len(vals[i])))
		}
		perItem := uint64(256)
		if kB64 > math.MaxUint64-perItem {
			return 0, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "read.estimate", "response size overflow")
		}
		perItem += kB64
		if vB64 > math.MaxUint64-perItem {
			return 0, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "read.estimate", "response size overflow")
		}
		perItem += vB64
		if perItem > math.MaxUint64-total {
			return 0, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "read.estimate", "response size overflow")
		}
		total += perItem
	}
	if total > math.MaxInt64 {
		return 0, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "read.estimate", "response size exceeds int64")
	}
	est := int64(total)
	if maxCap > 0 && est > maxCap {
		return 0, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "read.response_bytes",
			"estimated response size %d exceeds limit %d", est, maxCap)
	}
	return est, nil
}
