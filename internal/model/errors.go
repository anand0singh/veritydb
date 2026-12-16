// Package model defines VerityDB's canonical domain primitives, error taxonomy,
// structural command validation, and VDBC v1 binary encoding/decoding.
package model

import (
	"errors"
	"fmt"
)

// ErrorCategory groups typed errors by semantic handling responsibility.
type ErrorCategory string

const (
	CategoryValidation    ErrorCategory = "VALIDATION"
	CategoryCompatibility ErrorCategory = "COMPATIBILITY"
	CategoryConfig        ErrorCategory = "CONFIG"
	CategoryUnsupported   ErrorCategory = "UNSUPPORTED"
	CategoryStorage       ErrorCategory = "STORAGE"
	CategorySession       ErrorCategory = "SESSION"
	CategoryLeadership    ErrorCategory = "LEADERSHIP"
	CategoryAvailability  ErrorCategory = "AVAILABILITY"
	CategoryConsistency   ErrorCategory = "CONSISTENCY"
	CategoryBackpressure  ErrorCategory = "BACKPRESSURE"
	CategoryCanceled      ErrorCategory = "CANCELED"
	CategoryAmbiguous     ErrorCategory = "AMBIGUOUS"
	CategoryCorruption    ErrorCategory = "CORRUPTION"
	CategoryInternal      ErrorCategory = "INTERNAL"
)

// ErrorCode identifies a stable machine-readable error condition.
type ErrorCode string

const (
	ErrInvalidCommand     ErrorCode = "ERR_INVALID_COMMAND"
	ErrUnsupportedVersion ErrorCode = "ERR_UNSUPPORTED_VERSION"
	ErrLimitExceeded      ErrorCode = "ERR_LIMIT_EXCEEDED"
	ErrInvalidConfig      ErrorCode = "ERR_INVALID_CONFIG"
	ErrNotImplemented     ErrorCode = "ERR_NOT_IMPLEMENTED"
	ErrIO                 ErrorCode = "ERR_IO"

	// Future milestone vocabulary registered for cross-layer consistency.
	ErrSequenceGap        ErrorCode = "ERR_SEQUENCE_GAP"
	ErrRequestIDConflict  ErrorCode = "ERR_REQUEST_ID_CONFLICT"
	ErrNotLeader          ErrorCode = "ERR_NOT_LEADER"
	ErrNoQuorum           ErrorCode = "ERR_NO_QUORUM"
	ErrVersionUnavailable ErrorCode = "ERR_VERSION_UNAVAILABLE"
	ErrVersionCompacted   ErrorCode = "ERR_VERSION_COMPACTED"
	ErrVersionNotApplied  ErrorCode = "ERR_VERSION_NOT_APPLIED"
	ErrOverload           ErrorCode = "ERR_OVERLOAD"
	ErrCanceled           ErrorCode = "ERR_CANCELED"
	ErrUnknownOutcome     ErrorCode = "ERR_UNKNOWN_OUTCOME"
	ErrStorageFailure     ErrorCode = "ERR_STORAGE_FAILURE"
	ErrCorruption         ErrorCode = "ERR_CORRUPTION"
	ErrInvariantViolation ErrorCode = "ERR_INVARIANT_VIOLATION"

	// Phase 02 local durable storage codes.
	ErrAlreadyExists ErrorCode = "ERR_ALREADY_EXISTS"
	ErrNotFound      ErrorCode = "ERR_NOT_FOUND"
	ErrLocked        ErrorCode = "ERR_LOCKED"
	ErrPoisoned      ErrorCode = "ERR_POISONED"

	// Phase 04 format upgrade and tail-repair precondition codes.
	ErrUpgradeRequired ErrorCode = "ERR_UPGRADE_REQUIRED"
	ErrRepairRequired  ErrorCode = "ERR_REPAIR_REQUIRED"
)

// AllKnownErrorCodes returns the complete set of defined error codes.
func AllKnownErrorCodes() []ErrorCode {
	return []ErrorCode{
		ErrInvalidCommand,
		ErrUnsupportedVersion,
		ErrLimitExceeded,
		ErrInvalidConfig,
		ErrNotImplemented,
		ErrIO,
		ErrSequenceGap,
		ErrRequestIDConflict,
		ErrNotLeader,
		ErrNoQuorum,
		ErrVersionUnavailable,
		ErrVersionCompacted,
		ErrVersionNotApplied,
		ErrOverload,
		ErrCanceled,
		ErrUnknownOutcome,
		ErrStorageFailure,
		ErrCorruption,
		ErrInvariantViolation,
		ErrAlreadyExists,
		ErrNotFound,
		ErrLocked,
		ErrPoisoned,
		ErrUpgradeRequired,
		ErrRepairRequired,
	}
}

// BusinessResultCode identifies deterministic state-machine transaction outcomes
// (evaluated in Phase 04+).
type BusinessResultCode string

const (
	ResultOK              BusinessResultCode = "OK"
	ResultAssertionFailed BusinessResultCode = "ASSERTION_FAILED"
	ResultKeyAbsent       BusinessResultCode = "KEY_ABSENT"
	ResultInvalidInteger  BusinessResultCode = "INVALID_INTEGER"
	ResultIntegerOverflow BusinessResultCode = "INTEGER_OVERFLOW"
)

// AllKnownBusinessResultCodes returns all defined deterministic transaction result codes.
func AllKnownBusinessResultCodes() []BusinessResultCode {
	return []BusinessResultCode{
		ResultOK,
		ResultAssertionFailed,
		ResultKeyAbsent,
		ResultInvalidInteger,
		ResultIntegerOverflow,
	}
}

// IsValid reports whether c is a defined BusinessResultCode.
func (c BusinessResultCode) IsValid() bool {
	switch c {
	case ResultOK, ResultAssertionFailed, ResultKeyAbsent, ResultInvalidInteger, ResultIntegerOverflow:
		return true
	default:
		return false
	}
}

// CodedError carries a stable ErrorCode, ErrorCategory, optional field name,
// sanitized diagnostic message, and optional underlying cause.
type CodedError struct {
	Code     ErrorCode
	Category ErrorCategory
	Field    string
	Message  string
	Cause    error
}

// Error implements the standard error interface.
func (e *CodedError) Error() string {
	if e == nil {
		return "<nil>"
	}
	base := string(e.Code)
	if e.Field != "" {
		base += " [" + e.Field + "]"
	}
	if e.Message != "" {
		base += ": " + e.Message
	}
	if e.Cause != nil {
		base += ": " + e.Cause.Error()
	}
	return base
}

// Unwrap returns the wrapped underlying error for errors.Is / errors.As.
func (e *CodedError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Cause
}

// Is allows errors.Is matching against another *CodedError sharing the same Code
// (and same Category if specified on target).
func (e *CodedError) Is(target error) bool {
	if e == nil {
		return false
	}
	t, ok := target.(*CodedError)
	if !ok || t == nil {
		return false
	}
	if e.Code != t.Code {
		return false
	}
	if t.Category != "" && e.Category != t.Category {
		return false
	}
	return true
}

// NewError constructs a CodedError without an underlying cause.
func NewError(code ErrorCode, category ErrorCategory, field, message string) *CodedError {
	return &CodedError{
		Code:     code,
		Category: category,
		Field:    field,
		Message:  message,
	}
}

// WrapError constructs a CodedError wrapping an underlying cause.
func WrapError(code ErrorCode, category ErrorCategory, field, message string, cause error) *CodedError {
	return &CodedError{
		Code:     code,
		Category: category,
		Field:    field,
		Message:  message,
		Cause:    cause,
	}
}

// ErrorCodeOf extracts the outermost CodedError.Code if present.
func ErrorCodeOf(err error) (ErrorCode, bool) {
	var ce *CodedError
	if errors.As(err, &ce) && ce != nil {
		return ce.Code, true
	}
	return "", false
}

// ErrorCategoryOf extracts the outermost CodedError.Category if present.
func ErrorCategoryOf(err error) (ErrorCategory, bool) {
	var ce *CodedError
	if errors.As(err, &ce) && ce != nil {
		return ce.Category, true
	}
	return "", false
}

// SentinelError returns a lightweight sentinel *CodedError matching by Code.
func SentinelError(code ErrorCode) error {
	return &CodedError{Code: code}
}

// FormatCodedError builds a formatted CodedError while keeping field context explicit.
func FormatCodedError(code ErrorCode, category ErrorCategory, field, format string, args ...any) *CodedError {
	return &CodedError{
		Code:     code,
		Category: category,
		Field:    field,
		Message:  fmt.Sprintf(format, args...),
	}
}
