// Package txncodec provides shared strict JSON and canonical base64 client
// transaction/read decoding & encoding built atop internal/config and internal/model.
package txncodec

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/pkg/protocol"
)

// MaxAttemptIDBytes caps optional client correlation tokens cleanly.
const MaxAttemptIDBytes = 128

// DecodeCanonicalBase64 decodes strict standard padded base64 (prohibiting CR/LF and exceeding limits before alloc).
func DecodeCanonicalBase64(field, raw string, maxDecoded int, noun string) ([]byte, error) {
	if strings.ContainsAny(raw, "\r\n") {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, field,
			"canonical base64 "+noun+" must not contain CR/LF newlines")
	}
	maxB64 := base64.StdEncoding.Strict().EncodedLen(maxDecoded)
	if len(raw) > maxB64 {
		return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, field,
			"base64 "+noun+" length %d exceeds limit %d", len(raw), maxB64)
	}
	b, err := base64.StdEncoding.Strict().DecodeString(raw)
	if err != nil {
		return nil, model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, field,
			"invalid canonical base64 "+noun, err)
	}
	if len(b) > maxDecoded {
		return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, field,
			"decoded "+noun+" length %d exceeds limit %d", len(b), maxDecoded)
	}
	return b, nil
}

// ValidateAttemptID ensures optional correlation IDs contain only safe printable non-whitespace ASCII in 1..128 bytes.
func ValidateAttemptID(attemptID string) error {
	if len(attemptID) == 0 || len(attemptID) > MaxAttemptIDBytes {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "attempt_id",
			"attempt_id length %d must be in 1..%d", len(attemptID), MaxAttemptIDBytes)
	}
	for i := 0; i < len(attemptID); i++ {
		c := attemptID[i]
		if c < 0x21 || c > 0x7e {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "attempt_id",
				"attempt_id must contain visible non-whitespace ASCII characters")
		}
	}
	return nil
}

// ParseStrictTxnJSON validates a canonical Phase 04 JSON transaction file/payload strictly under hard or custom limits.
func ParseStrictTxnJSON(data []byte, limits model.Limits) (model.UserCommand, error) {
	var raw protocol.StrictTxnJSON
	if err := config.DecodeStrictJSONObject(data, &raw, model.ErrInvalidCommand, model.CategoryValidation); err != nil {
		return model.UserCommand{}, err
	}
	return parseStrictFields(raw.ClientID, raw.Sequence, raw.Assertions, raw.Mutations, limits)
}

// DecodeClientTxnEnvelope strictly validates an HTTP /v1/transactions JSON body (accepting either
// canonical command_b64 OR structured command fields, never both) and returns validated UserCommand,
// owned canonical VDBC bytes, exact round-trip verification, and optional attempt_id.
func DecodeClientTxnEnvelope(body []byte, limits model.Limits) (cmd model.UserCommand, canon []byte, attemptID string, err error) {
	var req protocol.ReplicatedTxnRequest
	if err := config.DecodeStrictJSONObject(body, &req, model.ErrInvalidCommand, model.CategoryValidation); err != nil {
		return model.UserCommand{}, nil, "", err
	}
	if req.AttemptID != nil {
		if err := ValidateAttemptID(*req.AttemptID); err != nil {
			return model.UserCommand{}, nil, "", err
		}
		attemptID = *req.AttemptID
	}

	hasB64 := req.CommandB64 != nil
	hasStructured := req.ClientID != nil || req.Sequence != nil || req.Assertions != nil || req.Mutations != nil
	if hasB64 == hasStructured {
		return model.UserCommand{}, nil, attemptID, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "command",
			"specify either command_b64 or structured command fields (client_id, sequence, assertions, mutations), never both")
	}

	if hasB64 {
		if req.ProtocolVersion != nil && *req.ProtocolVersion != protocol.ClientProtocolVersion1 {
			return model.UserCommand{}, nil, attemptID, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "protocol_version",
				"unsupported client protocol_version %d (want %d)", *req.ProtocolVersion, protocol.ClientProtocolVersion1)
		}
		if *req.CommandB64 == "" {
			return model.UserCommand{}, nil, attemptID, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "command_b64", "command_b64 must not be empty")
		}
		rawBytes, derr := DecodeCanonicalBase64("command_b64", *req.CommandB64, limits.MaxCommandBytes, "command")
		if derr != nil {
			return model.UserCommand{}, nil, attemptID, derr
		}
		decoded, decErr := model.DecodeUserCommand(rawBytes, limits)
		if decErr != nil {
			return model.UserCommand{}, nil, attemptID, decErr
		}
		reenc, encErr := model.EncodeUserCommand(decoded, limits)
		if encErr != nil {
			return model.UserCommand{}, nil, attemptID, encErr
		}
		if !bytes.Equal(rawBytes, reenc) {
			return model.UserCommand{}, nil, attemptID, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "command_b64",
				"command bytes are not canonical VDBC v1")
		}
		return decoded, reenc, attemptID, nil
	}

	// Structured JSON envelope path requires explicit protocol_version == 1.
	if req.ProtocolVersion == nil {
		return model.UserCommand{}, nil, attemptID, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "protocol_version",
			"protocol_version is required for structured JSON transaction requests")
	}
	if *req.ProtocolVersion != protocol.ClientProtocolVersion1 {
		return model.UserCommand{}, nil, attemptID, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "protocol_version",
			"unsupported client protocol_version %d (want %d)", *req.ProtocolVersion, protocol.ClientProtocolVersion1)
	}

	parsed, perr := parseStrictFields(req.ClientID, req.Sequence, req.Assertions, req.Mutations, limits)
	if perr != nil {
		return model.UserCommand{}, nil, attemptID, perr
	}
	reenc, err := model.EncodeUserCommand(parsed, limits)
	if err != nil {
		return model.UserCommand{}, nil, attemptID, err
	}
	roundTrip, err := model.DecodeUserCommand(reenc, limits)
	if err != nil || !parsed.Equal(roundTrip) {
		return model.UserCommand{}, nil, attemptID, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "command",
			"canonical structured command failed VDBC round-trip validation")
	}
	return parsed, reenc, attemptID, nil
}

// EncodeStructuredClientTxn serializes cmd as an explicit protocol_version=1 structured JSON request body
// matching DecodeClientTxnEnvelope bit-for-bit using base64 keys/values for full binary fidelity.
func EncodeStructuredClientTxn(cmd model.UserCommand, attemptID string, limits model.Limits) ([]byte, error) {
	norm, err := model.ValidateUserCommand(cmd, limits)
	if err != nil {
		return nil, err
	}
	ver := protocol.ClientProtocolVersion1
	cid := norm.ClientID.String()
	seq := protocol.Uint64String(norm.Sequence)
	var attPtr *string
	if attemptID != "" {
		if err := ValidateAttemptID(attemptID); err != nil {
			return nil, err
		}
		attPtr = &attemptID
	}

	asserts := make([]protocol.StrictTxnAssertionJSON, len(norm.Assertions))
	for i, a := range norm.Assertions {
		kb := base64.StdEncoding.EncodeToString(a.Key)
		item := protocol.StrictTxnAssertionJSON{KeyB64: &kb}
		var kStr string
		switch a.Kind {
		case model.AssertExists:
			kStr = "EXISTS"
		case model.AssertAbsent:
			kStr = "ABSENT"
		case model.AssertValueEquals:
			kStr = "VALUE_EQUAL"
			vb := base64.StdEncoding.EncodeToString(a.Value)
			item.ValueB64 = &vb
		case model.AssertVersionEquals:
			kStr = "MUTATION_VERSION_EQUAL"
			ev := protocol.Uint64String(*a.ExpectedVersion)
			item.ExpectedVersion = &ev
		case model.AssertIntAtLeast:
			kStr = "INTEGER_AT_LEAST"
			iv := protocol.Int64String(*a.IntValue)
			item.IntValue = &iv
		case model.AssertIntEquals:
			kStr = "INTEGER_EQUAL"
			iv := protocol.Int64String(*a.IntValue)
			item.IntValue = &iv
		}
		item.Kind = &kStr
		asserts[i] = item
	}

	muts := make([]protocol.StrictTxnMutationJSON, len(norm.Mutations))
	for i, m := range norm.Mutations {
		kb := base64.StdEncoding.EncodeToString(m.Key)
		item := protocol.StrictTxnMutationJSON{KeyB64: &kb}
		var kStr string
		switch m.Kind {
		case model.MutPut:
			kStr = "PUT"
			vb := base64.StdEncoding.EncodeToString(m.Value)
			item.ValueB64 = &vb
		case model.MutDelete:
			kStr = "DELETE"
		case model.MutAddInt64:
			kStr = "ADD_INT64"
			dv := protocol.Int64String(*m.Delta)
			item.Delta = &dv
		}
		item.Kind = &kStr
		muts[i] = item
	}

	req := protocol.ReplicatedTxnRequest{
		ProtocolVersion: &ver,
		AttemptID:       attPtr,
		ClientID:        &cid,
		Sequence:        &seq,
		Assertions:      asserts,
		Mutations:       muts,
	}
	return json.Marshal(req)
}

func parseStrictFields(
	clientID *string,
	seqPtr *protocol.Uint64String,
	rawAsserts []protocol.StrictTxnAssertionJSON,
	rawMuts []protocol.StrictTxnMutationJSON,
	limits model.Limits,
) (model.UserCommand, error) {
	if clientID == nil {
		return model.UserCommand{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "client_id", "client_id is required")
	}
	cid, err := model.ParseClientID(*clientID)
	if err != nil {
		return model.UserCommand{}, model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "client_id", "invalid client_id", err)
	}
	if seqPtr == nil {
		return model.UserCommand{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "sequence", "sequence is required")
	}
	seq := model.Sequence(*seqPtr)
	if err := seq.Validate(); err != nil {
		return model.UserCommand{}, err
	}
	if len(rawAsserts) > limits.MaxAssertions {
		return model.UserCommand{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "assertions",
			"assertion count %d exceeds limit %d", len(rawAsserts), limits.MaxAssertions)
	}
	if len(rawMuts) > limits.MaxMutations {
		return model.UserCommand{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "mutations",
			"mutation count %d exceeds limit %d", len(rawMuts), limits.MaxMutations)
	}

	asserts := make([]model.Assertion, len(rawAsserts))
	for i, a := range rawAsserts {
		parsedA, aerr := parseRawAssertionJSON(i, a, limits)
		if aerr != nil {
			return model.UserCommand{}, aerr
		}
		asserts[i] = parsedA
	}

	muts := make([]model.Mutation, len(rawMuts))
	for i, m := range rawMuts {
		parsedM, merr := parseRawMutationJSON(i, m, limits)
		if merr != nil {
			return model.UserCommand{}, merr
		}
		muts[i] = parsedM
	}

	cmd := model.UserCommand{
		ClientID:   cid,
		Sequence:   seq,
		Assertions: asserts,
		Mutations:  muts,
	}
	return model.ValidateUserCommand(cmd, limits)
}

func decodeExclusiveKeyJSON(prefix string, keyText, keyB64 *string, limits model.Limits) ([]byte, error) {
	if (keyText == nil && keyB64 == nil) || (keyText != nil && keyB64 != nil) {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, prefix+".key",
			"specify exactly one of \"key\" or \"key_b64\"")
	}
	if keyText != nil {
		if len(*keyText) == 0 {
			return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, prefix+".key", "key must not be empty")
		}
		if len(*keyText) > limits.MaxKeyBytes {
			return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, prefix+".key",
				"key length %d exceeds limit %d", len(*keyText), limits.MaxKeyBytes)
		}
		return []byte(*keyText), nil
	}
	b, err := DecodeCanonicalBase64(prefix+".key_b64", *keyB64, limits.MaxKeyBytes, "key")
	if err != nil {
		return nil, err
	}
	if len(b) == 0 {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, prefix+".key_b64", "decoded key must not be empty")
	}
	return b, nil
}

func decodeExclusiveValueJSON(prefix string, valText, valB64 *string, limits model.Limits) ([]byte, error) {
	if (valText == nil && valB64 == nil) || (valText != nil && valB64 != nil) {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, prefix+".value",
			"specify exactly one of \"value\" or \"value_b64\"")
	}
	if valText != nil {
		if len(*valText) > limits.MaxValueBytes {
			return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, prefix+".value",
				"value length %d exceeds limit %d", len(*valText), limits.MaxValueBytes)
		}
		return []byte(*valText), nil
	}
	return DecodeCanonicalBase64(prefix+".value_b64", *valB64, limits.MaxValueBytes, "value")
}

func parseRawAssertionJSON(idx int, a protocol.StrictTxnAssertionJSON, limits model.Limits) (model.Assertion, error) {
	field := fmt.Sprintf("assertions[%d]", idx)
	if a.Kind == nil {
		return model.Assertion{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, field+".kind", "assertion kind is required")
	}
	key, err := decodeExclusiveKeyJSON(field, a.Key, a.KeyB64, limits)
	if err != nil {
		return model.Assertion{}, err
	}

	switch *a.Kind {
	case "EXISTS":
		if a.Value != nil || a.ValueB64 != nil || a.ExpectedVersion != nil || a.IntValue != nil {
			return model.Assertion{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, field, "EXISTS prohibits value, expected_version, and int_value")
		}
		return model.NewAssertExists(key), nil
	case "ABSENT":
		if a.Value != nil || a.ValueB64 != nil || a.ExpectedVersion != nil || a.IntValue != nil {
			return model.Assertion{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, field, "ABSENT prohibits value, expected_version, and int_value")
		}
		return model.NewAssertAbsent(key), nil
	case "VALUE_EQUAL":
		if a.ExpectedVersion != nil || a.IntValue != nil {
			return model.Assertion{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, field, "VALUE_EQUAL prohibits expected_version and int_value")
		}
		val, err := decodeExclusiveValueJSON(field, a.Value, a.ValueB64, limits)
		if err != nil {
			return model.Assertion{}, err
		}
		return model.NewAssertValueEquals(key, val), nil
	case "MUTATION_VERSION_EQUAL":
		if a.Value != nil || a.ValueB64 != nil || a.IntValue != nil || a.ExpectedVersion == nil {
			return model.Assertion{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, field, "MUTATION_VERSION_EQUAL requires expected_version and prohibits other operands")
		}
		return model.NewAssertVersionEquals(key, model.Version(*a.ExpectedVersion)), nil
	case "INTEGER_AT_LEAST":
		if a.Value != nil || a.ValueB64 != nil || a.ExpectedVersion != nil || a.IntValue == nil {
			return model.Assertion{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, field, "INTEGER_AT_LEAST requires int_value and prohibits other operands")
		}
		return model.NewAssertIntAtLeast(key, int64(*a.IntValue)), nil
	case "INTEGER_EQUAL":
		if a.Value != nil || a.ValueB64 != nil || a.ExpectedVersion != nil || a.IntValue == nil {
			return model.Assertion{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, field, "INTEGER_EQUAL requires int_value and prohibits other operands")
		}
		return model.NewAssertIntEquals(key, int64(*a.IntValue)), nil
	default:
		return model.Assertion{}, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, field+".kind",
			"unknown assertion kind %q", *a.Kind)
	}
}

func parseRawMutationJSON(idx int, m protocol.StrictTxnMutationJSON, limits model.Limits) (model.Mutation, error) {
	field := fmt.Sprintf("mutations[%d]", idx)
	if m.Kind == nil {
		return model.Mutation{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, field+".kind", "mutation kind is required")
	}
	key, err := decodeExclusiveKeyJSON(field, m.Key, m.KeyB64, limits)
	if err != nil {
		return model.Mutation{}, err
	}

	switch *m.Kind {
	case "PUT":
		if m.Delta != nil {
			return model.Mutation{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, field, "PUT prohibits delta")
		}
		val, err := decodeExclusiveValueJSON(field, m.Value, m.ValueB64, limits)
		if err != nil {
			return model.Mutation{}, err
		}
		return model.NewPutMutation(key, val), nil
	case "DELETE":
		if m.Value != nil || m.ValueB64 != nil || m.Delta != nil {
			return model.Mutation{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, field, "DELETE prohibits value and delta")
		}
		return model.NewDeleteMutation(key), nil
	case "ADD_INT64":
		if m.Value != nil || m.ValueB64 != nil || m.Delta == nil {
			return model.Mutation{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, field, "ADD_INT64 requires delta and prohibits value")
		}
		return model.NewAddInt64Mutation(key, int64(*m.Delta)), nil
	default:
		return model.Mutation{}, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, field+".kind",
			"unknown mutation kind %q", *m.Kind)
	}
}
