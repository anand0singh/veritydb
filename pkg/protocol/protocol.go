// Package protocol defines externally visible VerityDB DTOs for error responses,
// capability disclosure, lossless 64-bit integer serialization, and static summaries.
package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"strconv"

	"veritydb/internal/model"
)

const (
	// PhaseIdentifier records the current implemented milestone boundary.
	PhaseIdentifier = "phase-08"
	// BuildVersion records the current VerityDB pre-release specification tag.
	BuildVersion = "0.8.0-sessions"
	// SemanticsEpoch8 identifies Phase 08 deduplicating client session semantics.
	SemanticsEpoch8 = 8
)

// Uint64String serializes an unsigned 64-bit integer losslessly as a base-10 JSON string
// so JavaScript/jq/generic JSON consumers do not truncate values > 2^53-1.
type Uint64String uint64

// MarshalJSON formats u strictly as a canonical base-10 quoted string.
func (u Uint64String) MarshalJSON() ([]byte, error) {
	return json.Marshal(strconv.FormatUint(uint64(u), 10))
}

// UnmarshalJSON parses a quoted strict base-10 uint64 string, rejecting numbers, negatives, and nulls.
func (u *Uint64String) UnmarshalJSON(data []byte) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "uint64", "null is not a valid uint64 string")
	}
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "uint64", "expected base-10 string for uint64", err)
	}
	if len(raw) == 0 {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "uint64", "empty uint64 string")
	}
	if len(raw) > 1 && raw[0] == '0' {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "uint64", "leading zeros are not canonical in uint64 string")
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "uint64", "uint64 string must contain only ASCII digits")
		}
	}
	parsed, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "uint64", "uint64 string out of range", err)
	}
	*u = Uint64String(parsed)
	return nil
}

// Int64String serializes a signed 64-bit integer losslessly as a base-10 JSON string
// so all 64 bits including MinInt64 and MaxInt64 survive arbitrary JSON parsers.
type Int64String int64

// MarshalJSON formats v strictly as a canonical base-10 quoted string.
func (v Int64String) MarshalJSON() ([]byte, error) {
	return json.Marshal(strconv.FormatInt(int64(v), 10))
}

// UnmarshalJSON parses a quoted strict signed base-10 int64 string, rejecting numbers, floats, "+N", "-0", and nulls.
func (v *Int64String) UnmarshalJSON(data []byte) error {
	if bytes.Equal(bytes.TrimSpace(data), []byte("null")) {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "int64", "null is not a valid int64 string")
	}
	var raw string
	if err := json.Unmarshal(data, &raw); err != nil {
		return model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "int64", "expected base-10 string for int64", err)
	}
	if len(raw) == 0 {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "int64", "empty int64 string")
	}
	if raw[0] == '-' {
		if len(raw) == 1 {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "int64", "bare minus is not a valid int64")
		}
		if raw[1] == '0' {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "int64", "negative zero or leading zero after '-' is not canonical")
		}
	} else if len(raw) > 1 && raw[0] == '0' {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "int64", "leading zeros are not canonical in int64 string")
	}
	start := 0
	if raw[0] == '-' {
		start = 1
	}
	for i := start; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "int64", "int64 string must contain optional leading '-' and ASCII digits only")
		}
	}
	parsed, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "int64", "int64 string out of range", err)
	}
	*v = Int64String(parsed)
	return nil
}

// FailureDetailDTO is the machine-readable JSON representation of a transaction rejection detail.
type FailureDetailDTO struct {
	Section string `json:"section"`
	Index   int    `json:"index"`
	Reason  string `json:"reason"`
}

// TxnResultDTO exposes deterministic transaction outcomes cleanly over JSON.
type TxnResultDTO struct {
	Authority             string                   `json:"authority"`
	Status                string                   `json:"status"`
	Code                  model.BusinessResultCode `json:"code"`
	OutcomeVersion        Uint64String             `json:"outcome_version"`
	HasFailure            bool                     `json:"has_failure"`
	Failure               *FailureDetailDTO        `json:"failure,omitempty"`
	EffectiveChanges      int                      `json:"effective_changes"`
	NotDeduplicatedPhase4 bool                     `json:"not_deduplicated_phase04"`
}

// ErrorEnvelope is the sanitized machine-readable representation of a CodedError.
type ErrorEnvelope struct {
	Code     model.ErrorCode     `json:"code"`
	Category model.ErrorCategory `json:"category"`
	Field    string              `json:"field,omitempty"`
	Message  string              `json:"message"`
}

// ErrorEnvelopeFrom converts an error into a sanitized ErrorEnvelope.
func ErrorEnvelopeFrom(err error) ErrorEnvelope {
	if err == nil {
		return ErrorEnvelope{}
	}
	if code, ok := model.ErrorCodeOf(err); ok {
		cat, _ := model.ErrorCategoryOf(err)
		var ce *model.CodedError
		field := ""
		msg := err.Error()
		if errors.As(err, &ce) && ce != nil {
			field = ce.Field
			msg = ce.Message
		}
		return ErrorEnvelope{
			Code:     code,
			Category: cat,
			Field:    field,
			Message:  msg,
		}
	}
	return ErrorEnvelope{
		Code:     model.ErrInvariantViolation,
		Category: model.CategoryInternal,
		Message:  err.Error(),
	}
}

// Capabilities describes honestly what the current binary can and cannot execute.
type Capabilities struct {
	Component               string   `json:"component"`
	Phase                   string   `json:"phase"`
	Version                 string   `json:"version"`
	SupportedCommands       []string `json:"supported_commands"`
	UnsupportedCapabilities []string `json:"unsupported_capabilities"`
}
