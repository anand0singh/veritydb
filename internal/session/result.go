// Package session implements VerityDB's pure, zero-I/O Phase 08 replicated
// client session domain: the canonical 90-byte VDBRES01 accepted result codec,
// immutable copy-on-write session table, deterministic sequence classification,
// and streaming VDBSTA08 combined logical state export and validator.
package session

import (
	"bytes"
	"encoding/binary"
	"fmt"

	"veritydb/internal/model"
	"veritydb/internal/transaction"
)

const (
	// SemanticsEpoch8 identifies Phase 08 deduplicating client session semantics.
	SemanticsEpoch8 uint16 = 8

	// AcceptedResultMagic identifies canonical 90-byte accepted business result records.
	AcceptedResultMagic = "VDBRES01"
	// AcceptedResultVersion1 is the initial VDBRES01 binary format version.
	AcceptedResultVersion1 uint16 = 1
	// AcceptedResultSize is the exact fixed width of a canonical VDBRES01 record.
	AcceptedResultSize = 90
	// MaxClientFileResultBytes is the VDBCLI08 envelope ceiling reserved for canonical result bytes.
	MaxClientFileResultBytes = 4096

	// FailureStageNone indicates no business rejection failure coordinate.
	FailureStageNone uint8 = 0
	// FailureStageAssertion indicates rejection occurred while evaluating Assertions.
	FailureStageAssertion uint8 = 1
	// FailureStageMutation indicates rejection occurred while planning Mutations.
	FailureStageMutation uint8 = 2

	// AbsentFailurePosition is the canonical sentinel written when FailureStage == FailureStageNone.
	AbsentFailurePosition uint16 = 0xffff
)

// Numeric business code mapping for VDBRES01 bytes 10..11.
const (
	resCodeOK              uint16 = 0
	resCodeAssertionFailed uint16 = 1
	resCodeKeyAbsent       uint16 = 2
	resCodeInvalidInteger  uint16 = 3
	resCodeIntegerOverflow uint16 = 4
)

// Numeric stable failure reason mapping for VDBRES01 bytes 80..81.
const (
	resReasonNone                uint16 = 0
	resReasonKeyMissing          uint16 = 1
	resReasonKeyPresent          uint16 = 2
	resReasonValueMismatch       uint16 = 3
	resReasonVersionMismatch     uint16 = 4
	resReasonInvalidIntegerWidth uint16 = 5
	resReasonIntComparisonFalse  uint16 = 6
	resReasonIntegerOverflow     uint16 = 7
)

// AcceptedResult represents the immutable, carrying-index-independent canonical
// outcome of a logical command first accepted at OriginalVersion.
type AcceptedResult struct {
	ClientID         model.ClientID
	Sequence         model.Sequence
	Fingerprint      model.Fingerprint
	OriginalVersion  uint64
	Code             model.BusinessResultCode
	HasFailure       bool
	FailureSection   transaction.FailureSection
	FailureIndex     int
	FailureReason    transaction.FailureReason
	EffectiveChanges int
}

// AcceptedResultFromTerminal constructs a validated AcceptedResult from a command,
// its canonical SHA-256 fingerprint, and its deterministic evaluator TerminalResult.
func AcceptedResultFromTerminal(cmd model.UserCommand, fp model.Fingerprint, term transaction.TerminalResult) (AcceptedResult, error) {
	ar := AcceptedResult{
		ClientID:         cmd.ClientID,
		Sequence:         cmd.Sequence,
		Fingerprint:      fp,
		OriginalVersion:  uint64(term.OutcomeVersion),
		Code:             term.Code,
		HasFailure:       term.HasFailure,
		EffectiveChanges: term.EffectiveChanges,
	}
	if term.HasFailure && term.Failure != nil {
		ar.FailureSection = term.Failure.Section
		ar.FailureIndex = term.Failure.Index
		ar.FailureReason = term.Failure.Reason
	} else if term.HasFailure != (term.Failure != nil) {
		return AcceptedResult{}, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "result.failure",
			"inconsistent HasFailure flag and Failure pointer")
	}
	if err := ar.ValidateAgainstCommand(cmd, fp); err != nil {
		return AcceptedResult{}, err
	}
	return ar, nil
}

// ToTerminalResult converts an AcceptedResult into a freshly owned transaction.TerminalResult.
func (r AcceptedResult) ToTerminalResult() transaction.TerminalResult {
	out := transaction.TerminalResult{
		Code:             r.Code,
		OutcomeVersion:   model.Version(r.OriginalVersion),
		HasFailure:       r.HasFailure,
		EffectiveChanges: r.EffectiveChanges,
	}
	if r.HasFailure {
		out.Failure = &transaction.FailureDetail{
			Section: r.FailureSection,
			Index:   r.FailureIndex,
			Reason:  r.FailureReason,
		}
	}
	return out
}

func businessCodeToUint16(code model.BusinessResultCode) (uint16, bool) {
	switch code {
	case model.ResultOK:
		return resCodeOK, true
	case model.ResultAssertionFailed:
		return resCodeAssertionFailed, true
	case model.ResultKeyAbsent:
		return resCodeKeyAbsent, true
	case model.ResultInvalidInteger:
		return resCodeInvalidInteger, true
	case model.ResultIntegerOverflow:
		return resCodeIntegerOverflow, true
	default:
		return 0, false
	}
}

func uint16ToBusinessCode(v uint16) (model.BusinessResultCode, bool) {
	switch v {
	case resCodeOK:
		return model.ResultOK, true
	case resCodeAssertionFailed:
		return model.ResultAssertionFailed, true
	case resCodeKeyAbsent:
		return model.ResultKeyAbsent, true
	case resCodeInvalidInteger:
		return model.ResultInvalidInteger, true
	case resCodeIntegerOverflow:
		return model.ResultIntegerOverflow, true
	default:
		return "", false
	}
}

func reasonToUint16(r transaction.FailureReason) (uint16, bool) {
	switch r {
	case "":
		return resReasonNone, true
	case transaction.ReasonKeyMissing:
		return resReasonKeyMissing, true
	case transaction.ReasonKeyPresent:
		return resReasonKeyPresent, true
	case transaction.ReasonValueMismatch:
		return resReasonValueMismatch, true
	case transaction.ReasonVersionMismatch:
		return resReasonVersionMismatch, true
	case transaction.ReasonInvalidIntegerWidth:
		return resReasonInvalidIntegerWidth, true
	case transaction.ReasonIntComparisonFalse:
		return resReasonIntComparisonFalse, true
	case transaction.ReasonIntegerOverflow:
		return resReasonIntegerOverflow, true
	default:
		return 0, false
	}
}

func uint16ToReason(v uint16) (transaction.FailureReason, bool) {
	switch v {
	case resReasonNone:
		return "", true
	case resReasonKeyMissing:
		return transaction.ReasonKeyMissing, true
	case resReasonKeyPresent:
		return transaction.ReasonKeyPresent, true
	case resReasonValueMismatch:
		return transaction.ReasonValueMismatch, true
	case resReasonVersionMismatch:
		return transaction.ReasonVersionMismatch, true
	case resReasonInvalidIntegerWidth:
		return transaction.ReasonInvalidIntegerWidth, true
	case resReasonIntComparisonFalse:
		return transaction.ReasonIntComparisonFalse, true
	case resReasonIntegerOverflow:
		return transaction.ReasonIntegerOverflow, true
	default:
		return "", false
	}
}

// Validate checks cross-field invariants independent of the originating command bytes.
func (r AcceptedResult) Validate() error {
	if r.ClientID.IsZero() {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "result.client_id", "accepted result client_id must be non-zero")
	}
	if err := r.Sequence.Validate(); err != nil {
		return model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "result.sequence", "invalid accepted result sequence", err)
	}
	if r.OriginalVersion == 0 {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "result.original_version", "original_version must be >= 1")
	}
	if _, ok := businessCodeToUint16(r.Code); !ok {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "result.code", "unknown business result code %q", r.Code)
	}
	if r.EffectiveChanges < 0 || r.EffectiveChanges > model.HardMaxMutations {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "result.effective_changes",
			"effective_changes %d out of bounds 0..%d", r.EffectiveChanges, model.HardMaxMutations)
	}

	switch r.Code {
	case model.ResultOK:
		if r.HasFailure || r.FailureSection != "" || r.FailureIndex != 0 || r.FailureReason != "" {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "result.failure",
				"OK result must not carry failure stage, position, or reason")
		}
		return nil

	case model.ResultAssertionFailed:
		if !r.HasFailure || r.FailureSection != transaction.SectionAssertion || r.EffectiveChanges != 0 {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "result.failure",
				"ASSERTION_FAILED requires assertion stage and zero effective_changes")
		}
		if r.FailureIndex < 0 || r.FailureIndex >= model.HardMaxAssertions || r.FailureIndex >= int(AbsentFailurePosition) {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "result.failure_index",
				"ASSERTION_FAILED failure index %d out of bounds", r.FailureIndex)
		}
		switch r.FailureReason {
		case transaction.ReasonKeyMissing,
			transaction.ReasonKeyPresent,
			transaction.ReasonValueMismatch,
			transaction.ReasonVersionMismatch,
			transaction.ReasonInvalidIntegerWidth,
			transaction.ReasonIntComparisonFalse:
			return nil
		default:
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "result.failure_reason",
				"invalid failure reason %q for ASSERTION_FAILED", r.FailureReason)
		}

	case model.ResultKeyAbsent:
		if !r.HasFailure || r.FailureSection != transaction.SectionMutation || r.EffectiveChanges != 0 {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "result.failure",
				"KEY_ABSENT requires mutation stage and zero effective_changes")
		}
		if r.FailureIndex < 0 || r.FailureIndex >= model.HardMaxMutations || r.FailureIndex >= int(AbsentFailurePosition) {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "result.failure_index",
				"KEY_ABSENT failure index %d out of bounds", r.FailureIndex)
		}
		if r.FailureReason != transaction.ReasonKeyMissing {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "result.failure_reason",
				"KEY_ABSENT requires reason KEY_MISSING, got %q", r.FailureReason)
		}
		return nil

	case model.ResultInvalidInteger:
		if !r.HasFailure || r.FailureSection != transaction.SectionMutation || r.EffectiveChanges != 0 {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "result.failure",
				"INVALID_INTEGER requires mutation stage and zero effective_changes")
		}
		if r.FailureIndex < 0 || r.FailureIndex >= model.HardMaxMutations || r.FailureIndex >= int(AbsentFailurePosition) {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "result.failure_index",
				"INVALID_INTEGER failure index %d out of bounds", r.FailureIndex)
		}
		if r.FailureReason != transaction.ReasonInvalidIntegerWidth {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "result.failure_reason",
				"INVALID_INTEGER requires reason INVALID_INTEGER_WIDTH, got %q", r.FailureReason)
		}
		return nil

	case model.ResultIntegerOverflow:
		if !r.HasFailure || r.FailureSection != transaction.SectionMutation || r.EffectiveChanges != 0 {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "result.failure",
				"INTEGER_OVERFLOW requires mutation stage and zero effective_changes")
		}
		if r.FailureIndex < 0 || r.FailureIndex >= model.HardMaxMutations || r.FailureIndex >= int(AbsentFailurePosition) {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "result.failure_index",
				"INTEGER_OVERFLOW failure index %d out of bounds", r.FailureIndex)
		}
		if r.FailureReason != transaction.ReasonIntegerOverflow {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "result.failure_reason",
				"INTEGER_OVERFLOW requires reason INTEGER_OVERFLOW, got %q", r.FailureReason)
		}
		return nil
	default:
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "result.code", "unsupported business code %q", r.Code)
	}
}

// ValidateAgainstCommand verifies exact identity, fingerprint, and coordinate bounds
// relative to the originating canonical UserCommand.
func (r AcceptedResult) ValidateAgainstCommand(cmd model.UserCommand, fp model.Fingerprint) error {
	if err := r.Validate(); err != nil {
		return err
	}
	if r.ClientID != cmd.ClientID || r.Sequence != cmd.Sequence || r.Fingerprint != fp {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "result.binding",
			"accepted result identity or fingerprint mismatches command")
	}
	if r.Code == model.ResultOK {
		if r.EffectiveChanges > len(cmd.Mutations) {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "result.effective_changes",
				"effective_changes %d exceeds command mutation count %d", r.EffectiveChanges, len(cmd.Mutations))
		}
		return nil
	}
	if r.FailureSection == transaction.SectionAssertion && r.FailureIndex >= len(cmd.Assertions) {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "result.failure_index",
			"assertion failure index %d out of range for command with %d assertions", r.FailureIndex, len(cmd.Assertions))
	}
	if r.FailureSection == transaction.SectionMutation && r.FailureIndex >= len(cmd.Mutations) {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "result.failure_index",
			"mutation failure index %d out of range for command with %d mutations", r.FailureIndex, len(cmd.Mutations))
	}
	return nil
}

// EncodeAcceptedResult encodes r into a freshly allocated exact 90-byte VDBRES01 record.
func EncodeAcceptedResult(r AcceptedResult) ([]byte, error) {
	if err := r.Validate(); err != nil {
		return nil, err
	}
	codeNum, _ := businessCodeToUint16(r.Code)
	var stage uint8
	var pos uint16
	var reasonNum uint16
	if !r.HasFailure {
		stage = FailureStageNone
		pos = AbsentFailurePosition
		reasonNum = resReasonNone
	} else {
		if r.FailureSection == transaction.SectionAssertion {
			stage = FailureStageAssertion
		} else {
			stage = FailureStageMutation
		}
		pos = uint16(r.FailureIndex)
		reasonNum, _ = reasonToUint16(r.FailureReason)
	}

	buf := make([]byte, AcceptedResultSize)
	copy(buf[0:8], AcceptedResultMagic)
	binary.BigEndian.PutUint16(buf[8:10], AcceptedResultVersion1)
	binary.BigEndian.PutUint16(buf[10:12], codeNum)
	copy(buf[12:28], r.ClientID[:])
	binary.BigEndian.PutUint64(buf[28:36], uint64(r.Sequence))
	copy(buf[36:68], r.Fingerprint[:])
	binary.BigEndian.PutUint64(buf[68:76], r.OriginalVersion)
	buf[76] = stage
	buf[77] = 0
	binary.BigEndian.PutUint16(buf[78:80], pos)
	binary.BigEndian.PutUint16(buf[80:82], reasonNum)
	binary.BigEndian.PutUint16(buf[82:84], uint16(r.EffectiveChanges))
	// buf[84:90] remain zero.
	return buf, nil
}

// DecodeAcceptedResult strictly validates and decodes a canonical 90-byte VDBRES01 record.
func DecodeAcceptedResult(raw []byte) (AcceptedResult, error) {
	if len(raw) != AcceptedResultSize {
		return AcceptedResult{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "result.len",
			"VDBRES01 length %d != %d", len(raw), AcceptedResultSize)
	}
	if !bytes.Equal(raw[0:8], []byte(AcceptedResultMagic)) {
		return AcceptedResult{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "result.magic",
			"invalid VDBRES01 magic")
	}
	ver := binary.BigEndian.Uint16(raw[8:10])
	if ver != AcceptedResultVersion1 {
		return AcceptedResult{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "result.version",
			"unsupported VDBRES01 version %d", ver)
	}
	codeNum := binary.BigEndian.Uint16(raw[10:12])
	code, ok := uint16ToBusinessCode(codeNum)
	if !ok {
		return AcceptedResult{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "result.code",
			"unknown VDBRES01 business code %d", codeNum)
	}
	if raw[77] != 0 {
		return AcceptedResult{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "result.reserved",
			"non-zero reserved byte 77 in VDBRES01")
	}
	for i := 84; i < 90; i++ {
		if raw[i] != 0 {
			return AcceptedResult{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "result.reserved",
				"non-zero reserved trailer byte in VDBRES01")
		}
	}

	var ar AcceptedResult
	copy(ar.ClientID[:], raw[12:28])
	ar.Sequence = model.Sequence(binary.BigEndian.Uint64(raw[28:36]))
	copy(ar.Fingerprint[:], raw[36:68])
	ar.OriginalVersion = binary.BigEndian.Uint64(raw[68:76])
	ar.Code = code

	stage := raw[76]
	pos := binary.BigEndian.Uint16(raw[78:80])
	reasonNum := binary.BigEndian.Uint16(raw[80:82])
	reason, ok := uint16ToReason(reasonNum)
	if !ok {
		return AcceptedResult{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "result.reason",
			"unknown VDBRES01 failure reason %d", reasonNum)
	}
	ar.EffectiveChanges = int(binary.BigEndian.Uint16(raw[82:84]))

	switch stage {
	case FailureStageNone:
		if pos != AbsentFailurePosition || reasonNum != resReasonNone {
			return AcceptedResult{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "result.failure",
				"FailureStageNone requires sentinel position 0xffff and reason 0")
		}
		ar.HasFailure = false
	case FailureStageAssertion:
		if pos == AbsentFailurePosition || reasonNum == resReasonNone {
			return AcceptedResult{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "result.failure",
				"FailureStageAssertion requires valid position and nonzero reason")
		}
		ar.HasFailure = true
		ar.FailureSection = transaction.SectionAssertion
		ar.FailureIndex = int(pos)
		ar.FailureReason = reason
	case FailureStageMutation:
		if pos == AbsentFailurePosition || reasonNum == resReasonNone {
			return AcceptedResult{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "result.failure",
				"FailureStageMutation requires valid position and nonzero reason")
		}
		ar.HasFailure = true
		ar.FailureSection = transaction.SectionMutation
		ar.FailureIndex = int(pos)
		ar.FailureReason = reason
	default:
		return AcceptedResult{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "result.stage",
			"unknown VDBRES01 failure stage %d", stage)
	}

	if err := ar.Validate(); err != nil {
		return AcceptedResult{}, model.WrapError(model.ErrCorruption, model.CategoryCorruption, "result",
			fmt.Sprintf("invalid VDBRES01 cross-field semantics: %v", err), err)
	}
	return ar, nil
}
