package model

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
)

const (
	// EnvelopeMagic identifies canonical VerityDB command payloads.
	EnvelopeMagic = "VDBC"
	// ProtocolVersion1 is the initial VDBC canonical wire version.
	ProtocolVersion1 uint16 = 1

	envelopeHeaderBytes     = 4 + 2 + 1 // Magic(4) + Version(2) + Kind(1) = 7
	userTxnFixedHeaderBytes = 7 + 16 + 8 + 2 + 2
)

// EncodeUserCommand validates cmd and encodes it as a VDBC v1 UserTxn envelope.
func EncodeUserCommand(cmd UserCommand, limits Limits) ([]byte, error) {
	return EncodeEnvelope(CommandEnvelope{
		ProtocolVersion: ProtocolVersion1,
		Kind:            CommandKindUserTxn,
		User:            &cmd,
	}, limits)
}

// EncodeEnvelope validates env and produces its deterministic canonical VDBC v1 bytes.
func EncodeEnvelope(env CommandEnvelope, limits Limits) ([]byte, error) {
	norm, err := ValidateEnvelope(env, limits)
	if err != nil {
		return nil, err
	}

	if norm.Kind == CommandKindSystemNoop || norm.Kind == CommandKindSystemReadBarrier {
		out := make([]byte, envelopeHeaderBytes)
		copy(out[0:4], EnvelopeMagic)
		binary.BigEndian.PutUint16(out[4:6], norm.ProtocolVersion)
		out[6] = uint8(norm.Kind)
		if len(out) > limits.MaxCommandBytes {
			return nil, FormatCodedError(ErrLimitExceeded, CategoryValidation, "command_bytes",
				"encoded length %d exceeds limit %d", len(out), limits.MaxCommandBytes)
		}
		return out, nil
	}

	u := norm.User
	totalSize, err := encodedUserTxnSize(*u, limits.MaxCommandBytes)
	if err != nil {
		return nil, err
	}

	out := make([]byte, 0, totalSize)
	out = append(out, EnvelopeMagic...)
	out = binary.BigEndian.AppendUint16(out, norm.ProtocolVersion)
	out = append(out, uint8(norm.Kind))
	out = append(out, u.ClientID[:]...)
	out = binary.BigEndian.AppendUint64(out, uint64(u.Sequence))
	out = binary.BigEndian.AppendUint16(out, uint16(len(u.Assertions)))

	for _, a := range u.Assertions {
		out = append(out, uint8(a.Kind))
		out = binary.BigEndian.AppendUint16(out, uint16(len(a.Key)))
		out = append(out, a.Key...)
		switch a.Kind {
		case AssertExists, AssertAbsent:
			// no extra fields
		case AssertValueEquals:
			out = binary.BigEndian.AppendUint32(out, uint32(len(a.Value)))
			out = append(out, a.Value...)
		case AssertVersionEquals:
			out = binary.BigEndian.AppendUint64(out, uint64(*a.ExpectedVersion))
		case AssertIntAtLeast, AssertIntEquals:
			out = binary.BigEndian.AppendUint64(out, uint64(*a.IntValue))
		}
	}

	out = binary.BigEndian.AppendUint16(out, uint16(len(u.Mutations)))
	for _, m := range u.Mutations {
		out = append(out, uint8(m.Kind))
		out = binary.BigEndian.AppendUint16(out, uint16(len(m.Key)))
		out = append(out, m.Key...)
		switch m.Kind {
		case MutPut:
			out = binary.BigEndian.AppendUint32(out, uint32(len(m.Value)))
			out = append(out, m.Value...)
		case MutDelete:
			// no extra fields
		case MutAddInt64:
			out = binary.BigEndian.AppendUint64(out, uint64(*m.Delta))
		}
	}

	if len(out) > limits.MaxCommandBytes {
		return nil, FormatCodedError(ErrLimitExceeded, CategoryValidation, "command_bytes",
			"encoded length %d exceeds limit %d", len(out), limits.MaxCommandBytes)
	}
	return out, nil
}

// EncodedUserTxnSize computes the deterministic VDBC v1 byte length of cmd
// without allocating a buffer, enforcing maxBytes on checked unsigned arithmetic.
func EncodedUserTxnSize(cmd UserCommand, maxBytes int) (int, error) {
	if maxBytes < 0 {
		return 0, FormatCodedError(ErrInvalidConfig, CategoryConfig, "command_bytes", "negative maxBytes %d", maxBytes)
	}
	return encodedUserTxnSize(cmd, maxBytes)
}

func encodedUserTxnSize(u UserCommand, maxBytes int) (int, error) {
	total := uint64(envelopeHeaderBytes) + 16 + 8 + 2 + 2
	for _, a := range u.Assertions {
		total += 1 + 2 + uint64(len(a.Key))
		switch a.Kind {
		case AssertValueEquals:
			total += 4 + uint64(len(a.Value))
		case AssertVersionEquals, AssertIntAtLeast, AssertIntEquals:
			total += 8
		}
		if total > uint64(maxBytes) {
			return 0, FormatCodedError(ErrLimitExceeded, CategoryValidation, "command_bytes",
				"encoded command size exceeds limit %d", maxBytes)
		}
	}
	for _, m := range u.Mutations {
		total += 1 + 2 + uint64(len(m.Key))
		switch m.Kind {
		case MutPut:
			total += 4 + uint64(len(m.Value))
		case MutAddInt64:
			total += 8
		}
		if total > uint64(maxBytes) {
			return 0, FormatCodedError(ErrLimitExceeded, CategoryValidation, "command_bytes",
				"encoded command size exceeds limit %d", maxBytes)
		}
	}
	return int(total), nil
}

// DecodeUserCommand decodes canonical VDBC v1 bytes and rejects system command
// kinds so internal consensus records cannot masquerade as user transactions.
func DecodeUserCommand(data []byte, limits Limits) (UserCommand, error) {
	env, err := DecodeEnvelope(data, limits)
	if err != nil {
		return UserCommand{}, err
	}
	if env.Kind != CommandKindUserTxn || env.User == nil {
		return UserCommand{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "kind",
			"expected user transaction kind (0x01), got 0x%02x", uint8(env.Kind))
	}
	return *env.User, nil
}

// DecodeEnvelope parses canonical VDBC v1 bytes with strict bounds checks before
// allocating slices, and copies all byte slices so the decoded result never aliases data.
func DecodeEnvelope(data []byte, limits Limits) (CommandEnvelope, error) {
	if err := limits.Validate(); err != nil {
		return CommandEnvelope{}, err
	}
	if len(data) > limits.MaxCommandBytes {
		return CommandEnvelope{}, FormatCodedError(ErrLimitExceeded, CategoryValidation, "command_bytes",
			"input length %d exceeds limit %d", len(data), limits.MaxCommandBytes)
	}
	if len(data) < envelopeHeaderBytes {
		return CommandEnvelope{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "header",
			"truncated envelope header: need %d bytes, got %d", envelopeHeaderBytes, len(data))
	}
	if !bytes.Equal(data[0:4], []byte(EnvelopeMagic)) {
		return CommandEnvelope{}, NewError(ErrInvalidCommand, CategoryValidation, "magic", "invalid command magic header")
	}
	ver := binary.BigEndian.Uint16(data[4:6])
	if ver != ProtocolVersion1 {
		return CommandEnvelope{}, FormatCodedError(ErrUnsupportedVersion, CategoryCompatibility, "protocol_version",
			"unsupported protocol version %d (supported: %d)", ver, ProtocolVersion1)
	}

	kind := CommandKind(data[6])
	rest := data[envelopeHeaderBytes:]

	switch kind {
	case CommandKindSystemNoop, CommandKindSystemReadBarrier:
		if len(rest) != 0 {
			return CommandEnvelope{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "trailing_bytes",
				"system command kind 0x%02x forbids payload bytes (found %d trailing bytes)", uint8(kind), len(rest))
		}
		return CommandEnvelope{
			ProtocolVersion: ver,
			Kind:            kind,
			User:            nil,
		}, nil
	case CommandKindUserTxn:
		user, rem, err := decodeUserTxn(rest, limits)
		if err != nil {
			return CommandEnvelope{}, err
		}
		if len(rem) != 0 {
			return CommandEnvelope{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "trailing_bytes",
				"unexpected %d trailing bytes after command", len(rem))
		}
		return CommandEnvelope{
			ProtocolVersion: ver,
			Kind:            CommandKindUserTxn,
			User:            &user,
		}, nil
	default:
		return CommandEnvelope{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "kind",
			"unknown command kind 0x%02x", uint8(kind))
	}
}

func decodeUserTxn(rest []byte, limits Limits) (UserCommand, []byte, error) {
	// Need ClientID(16) + Sequence(8) + AssertionCount(2) = 26 bytes minimum before assertions.
	if len(rest) < 16+8+2 {
		return UserCommand{}, nil, NewError(ErrInvalidCommand, CategoryValidation, "user_txn", "truncated user transaction header")
	}
	var clientID ClientID
	copy(clientID[:], rest[0:16])
	if clientID.IsZero() {
		return UserCommand{}, nil, NewError(ErrInvalidCommand, CategoryValidation, "client_id", "all-zero client_id is prohibited")
	}
	seq := Sequence(binary.BigEndian.Uint64(rest[16:24]))
	if err := seq.Validate(); err != nil {
		return UserCommand{}, nil, err
	}
	assertCount := int(binary.BigEndian.Uint16(rest[24:26]))
	if assertCount > limits.MaxAssertions {
		return UserCommand{}, nil, FormatCodedError(ErrLimitExceeded, CategoryValidation, "assertions",
			"assertion count %d exceeds limit %d", assertCount, limits.MaxAssertions)
	}
	rest = rest[26:]

	// Guard allocation against remaining bytes (each assertion is at least 1+2+1 = 4 bytes).
	if len(rest) < assertCount*4 {
		return UserCommand{}, nil, NewError(ErrInvalidCommand, CategoryValidation, "assertions", "truncated assertion list")
	}
	assertions := make([]Assertion, assertCount)
	for i := 0; i < assertCount; i++ {
		a, next, err := decodeAssertion(rest, limits)
		if err != nil {
			return UserCommand{}, nil, err
		}
		assertions[i] = a
		rest = next
	}

	if len(rest) < 2 {
		return UserCommand{}, nil, NewError(ErrInvalidCommand, CategoryValidation, "mutations", "missing mutation count")
	}
	mutCount := int(binary.BigEndian.Uint16(rest[0:2]))
	if mutCount > limits.MaxMutations {
		return UserCommand{}, nil, FormatCodedError(ErrLimitExceeded, CategoryValidation, "mutations",
			"mutation count %d exceeds limit %d", mutCount, limits.MaxMutations)
	}
	if assertCount+mutCount == 0 {
		return UserCommand{}, nil, NewError(ErrInvalidCommand, CategoryValidation, "command",
			"user transaction must contain at least one assertion or mutation")
	}
	rest = rest[2:]

	// Guard allocation against remaining bytes (each mutation is at least 1+2+1 = 4 bytes).
	if len(rest) < mutCount*4 {
		return UserCommand{}, nil, NewError(ErrInvalidCommand, CategoryValidation, "mutations", "truncated mutation list")
	}
	mutations := make([]Mutation, mutCount)
	seenKeys := make(map[string]int, mutCount)
	for i := 0; i < mutCount; i++ {
		m, next, err := decodeMutation(rest, limits)
		if err != nil {
			return UserCommand{}, nil, err
		}
		kStr := string(m.Key)
		if prevIdx, exists := seenKeys[kStr]; exists {
			return UserCommand{}, nil, FormatCodedError(ErrInvalidCommand, CategoryValidation, "mutations",
				"repeated mutation key at index %d (already mutated at index %d)", i, prevIdx)
		}
		seenKeys[kStr] = i
		mutations[i] = m
		rest = next
	}

	return UserCommand{
		ClientID:   clientID,
		Sequence:   seq,
		Assertions: assertions,
		Mutations:  mutations,
	}, rest, nil
}

func decodeBytesUint16(rest []byte, field string, minLen, maxLen int) ([]byte, []byte, error) {
	if len(rest) < 2 {
		return nil, nil, NewError(ErrInvalidCommand, CategoryValidation, field, "truncated length prefix")
	}
	n := int(binary.BigEndian.Uint16(rest[0:2]))
	if n < minLen {
		return nil, nil, FormatCodedError(ErrInvalidCommand, CategoryValidation, field,
			"length %d below minimum %d", n, minLen)
	}
	if n > maxLen {
		return nil, nil, FormatCodedError(ErrLimitExceeded, CategoryValidation, field,
			"length %d exceeds limit %d", n, maxLen)
	}
	rest = rest[2:]
	if len(rest) < n {
		return nil, nil, FormatCodedError(ErrInvalidCommand, CategoryValidation, field,
			"truncated bytes: declared %d, remaining %d", n, len(rest))
	}
	out := make([]byte, n)
	copy(out, rest[:n])
	return out, rest[n:], nil
}

func decodeBytesUint32(rest []byte, field string, maxLen int) ([]byte, []byte, error) {
	if len(rest) < 4 {
		return nil, nil, NewError(ErrInvalidCommand, CategoryValidation, field, "truncated value length prefix")
	}
	n := binary.BigEndian.Uint32(rest[0:4])
	if uint64(n) > uint64(maxLen) {
		return nil, nil, FormatCodedError(ErrLimitExceeded, CategoryValidation, field,
			"value length %d exceeds limit %d", n, maxLen)
	}
	rest = rest[4:]
	if len(rest) < int(n) {
		return nil, nil, FormatCodedError(ErrInvalidCommand, CategoryValidation, field,
			"truncated value bytes: declared %d, remaining %d", n, len(rest))
	}
	out := make([]byte, int(n))
	copy(out, rest[:int(n)])
	return out, rest[int(n):], nil
}

func decodeAssertion(rest []byte, limits Limits) (Assertion, []byte, error) {
	if len(rest) < 1 {
		return Assertion{}, nil, NewError(ErrInvalidCommand, CategoryValidation, "assertions.kind", "truncated assertion tag")
	}
	kind := AssertionKind(rest[0])
	rest = rest[1:]

	key, rest, err := decodeBytesUint16(rest, "assertions.key", 1, limits.MaxKeyBytes)
	if err != nil {
		return Assertion{}, nil, err
	}

	a := Assertion{Kind: kind, Key: key}
	switch kind {
	case AssertExists, AssertAbsent:
		return a, rest, nil
	case AssertValueEquals:
		val, next, err := decodeBytesUint32(rest, "assertions.value", limits.MaxValueBytes)
		if err != nil {
			return Assertion{}, nil, err
		}
		a.Value = val
		return a, next, nil
	case AssertVersionEquals:
		if len(rest) < 8 {
			return Assertion{}, nil, NewError(ErrInvalidCommand, CategoryValidation, "assertions.expected_version", "truncated expected_version")
		}
		v := Version(binary.BigEndian.Uint64(rest[0:8]))
		a.ExpectedVersion = &v
		return a, rest[8:], nil
	case AssertIntAtLeast, AssertIntEquals:
		if len(rest) < 8 {
			return Assertion{}, nil, NewError(ErrInvalidCommand, CategoryValidation, "assertions.int_value", "truncated int_value")
		}
		v := int64(binary.BigEndian.Uint64(rest[0:8]))
		a.IntValue = &v
		return a, rest[8:], nil
	default:
		return Assertion{}, nil, FormatCodedError(ErrInvalidCommand, CategoryValidation, "assertions.kind",
			"unknown assertion kind 0x%02x", uint8(kind))
	}
}

func decodeMutation(rest []byte, limits Limits) (Mutation, []byte, error) {
	if len(rest) < 1 {
		return Mutation{}, nil, NewError(ErrInvalidCommand, CategoryValidation, "mutations.kind", "truncated mutation tag")
	}
	kind := MutationKind(rest[0])
	rest = rest[1:]

	key, rest, err := decodeBytesUint16(rest, "mutations.key", 1, limits.MaxKeyBytes)
	if err != nil {
		return Mutation{}, nil, err
	}

	m := Mutation{Kind: kind, Key: key}
	switch kind {
	case MutPut:
		val, next, err := decodeBytesUint32(rest, "mutations.value", limits.MaxValueBytes)
		if err != nil {
			return Mutation{}, nil, err
		}
		m.Value = val
		return m, next, nil
	case MutDelete:
		return m, rest, nil
	case MutAddInt64:
		if len(rest) < 8 {
			return Mutation{}, nil, NewError(ErrInvalidCommand, CategoryValidation, "mutations.delta", "truncated delta")
		}
		d := int64(binary.BigEndian.Uint64(rest[0:8]))
		m.Delta = &d
		return m, rest[8:], nil
	default:
		return Mutation{}, nil, FormatCodedError(ErrInvalidCommand, CategoryValidation, "mutations.kind",
			"unknown mutation kind 0x%02x", uint8(kind))
	}
}

// CommandFingerprint computes the canonical SHA-256 fingerprint of a UserCommand
// over its exact VDBC v1 wire representation.
func CommandFingerprint(cmd UserCommand, limits Limits) (Fingerprint, error) {
	encoded, err := EncodeUserCommand(cmd, limits)
	if err != nil {
		return Fingerprint{}, err
	}
	return sha256.Sum256(encoded), nil
}
