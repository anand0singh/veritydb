package model

import (
	"bytes"
)

// CommandKind identifies the envelope payload kind.
type CommandKind uint8

const (
	CommandKindUserTxn           CommandKind = 0x01
	CommandKindSystemNoop        CommandKind = 0x02
	CommandKindSystemReadBarrier CommandKind = 0x03
)

// AssertionKind identifies a pre-transaction predicate evaluated against stateAt(v-1).
type AssertionKind uint8

const (
	AssertExists        AssertionKind = 0x01
	AssertAbsent        AssertionKind = 0x02
	AssertValueEquals   AssertionKind = 0x03
	AssertVersionEquals AssertionKind = 0x04
	AssertIntAtLeast    AssertionKind = 0x05
	AssertIntEquals     AssertionKind = 0x06
)

// MutationKind identifies an atomic mutation operation in a transaction batch.
type MutationKind uint8

const (
	MutPut      MutationKind = 0x01
	MutDelete   MutationKind = 0x02
	MutAddInt64 MutationKind = 0x03
)

// Assertion represents one pre-transaction predicate. Each Kind defines exact
// active and prohibited fields; inactive non-nil fields are rejected by validation.
type Assertion struct {
	Kind            AssertionKind
	Key             []byte
	Value           []byte   // Active only for AssertValueEquals (nil normalizes to []byte{})
	ExpectedVersion *Version // Active only for AssertVersionEquals
	IntValue        *int64   // Active only for AssertIntAtLeast, AssertIntEquals
}

// Mutation represents one atomic state mutation. Each Kind defines exact active
// and prohibited fields; inactive non-nil fields are rejected by validation.
type Mutation struct {
	Kind  MutationKind
	Key   []byte
	Value []byte // Active only for MutPut (nil normalizes to []byte{})
	Delta *int64 // Active only for MutAddInt64
}

// UserCommand represents a bounded deterministic user transaction.
type UserCommand struct {
	ClientID   ClientID
	Sequence   Sequence
	Assertions []Assertion
	Mutations  []Mutation
}

// CommandEnvelope represents any versioned VDBC record (user or system).
type CommandEnvelope struct {
	ProtocolVersion uint16
	Kind            CommandKind
	User            *UserCommand // Non-nil iff Kind == CommandKindUserTxn
}

// Constructor helpers copy caller slices immediately to prevent mutable aliasing.

func NewAssertExists(key []byte) Assertion {
	return Assertion{Kind: AssertExists, Key: cloneBytes(key)}
}

func NewAssertAbsent(key []byte) Assertion {
	return Assertion{Kind: AssertAbsent, Key: cloneBytes(key)}
}

func NewAssertValueEquals(key, val []byte) Assertion {
	return Assertion{Kind: AssertValueEquals, Key: cloneBytes(key), Value: cloneNonNilBytes(val)}
}

func NewAssertVersionEquals(key []byte, ver Version) Assertion {
	v := ver
	return Assertion{Kind: AssertVersionEquals, Key: cloneBytes(key), ExpectedVersion: &v}
}

func NewAssertIntAtLeast(key []byte, min int64) Assertion {
	v := min
	return Assertion{Kind: AssertIntAtLeast, Key: cloneBytes(key), IntValue: &v}
}

func NewAssertIntEquals(key []byte, expected int64) Assertion {
	v := expected
	return Assertion{Kind: AssertIntEquals, Key: cloneBytes(key), IntValue: &v}
}

func NewPutMutation(key, val []byte) Mutation {
	return Mutation{Kind: MutPut, Key: cloneBytes(key), Value: cloneNonNilBytes(val)}
}

func NewDeleteMutation(key []byte) Mutation {
	return Mutation{Kind: MutDelete, Key: cloneBytes(key)}
}

func NewAddInt64Mutation(key []byte, delta int64) Mutation {
	d := delta
	return Mutation{Kind: MutAddInt64, Key: cloneBytes(key), Delta: &d}
}

// NewTransferCommand constructs the canonical atomic transfer command moving
// amount from srcKey to dstKey when srcKey >= amount. Rejects non-positive
// amounts or identical keys before encoding.
func NewTransferCommand(clientID ClientID, seq Sequence, srcKey, dstKey []byte, amount int64, limits Limits) (UserCommand, error) {
	if amount <= 0 {
		return UserCommand{}, NewError(ErrInvalidCommand, CategoryValidation, "transfer.amount", "transfer amount must be positive")
	}
	if bytes.Equal(srcKey, dstKey) {
		return UserCommand{}, NewError(ErrInvalidCommand, CategoryValidation, "transfer.keys", "source and destination keys must differ")
	}
	// Negating positive int64 (> 0) is always safe and cannot hit MinInt64.
	cmd := UserCommand{
		ClientID:   clientID,
		Sequence:   seq,
		Assertions: []Assertion{NewAssertIntAtLeast(srcKey, amount)},
		Mutations: []Mutation{
			NewAddInt64Mutation(srcKey, -amount),
			NewAddInt64Mutation(dstKey, amount),
		},
	}
	return ValidateUserCommand(cmd, limits)
}

// NewTransferCommandWithMinDst constructs an atomic transfer command identical to
// NewTransferCommand plus an explicit Assertion that the destination already holds
// an 8-byte integer >= minDst (for example 0 for nonnegative accounts).
func NewTransferCommandWithMinDst(clientID ClientID, seq Sequence, srcKey, dstKey []byte, amount, minDst int64, limits Limits) (UserCommand, error) {
	cmd, err := NewTransferCommand(clientID, seq, srcKey, dstKey, amount, limits)
	if err != nil {
		return UserCommand{}, err
	}
	cmd.Assertions = append(cmd.Assertions, NewAssertIntAtLeast(dstKey, minDst))
	return ValidateUserCommand(cmd, limits)
}

// ValidateUserCommand checks structural rules, bounds, tag-specific active fields,
// and mutation-key uniqueness, returning a normalized deep copy that does not
// alias any caller-owned slice or pointer.
func ValidateUserCommand(cmd UserCommand, limits Limits) (UserCommand, error) {
	if err := limits.Validate(); err != nil {
		return UserCommand{}, err
	}
	if cmd.ClientID.IsZero() {
		return UserCommand{}, NewError(ErrInvalidCommand, CategoryValidation, "client_id", "all-zero client_id is prohibited")
	}
	if err := cmd.Sequence.Validate(); err != nil {
		return UserCommand{}, err
	}
	if len(cmd.Assertions) > limits.MaxAssertions {
		return UserCommand{}, FormatCodedError(ErrLimitExceeded, CategoryValidation, "assertions",
			"assertion count %d exceeds limit %d", len(cmd.Assertions), limits.MaxAssertions)
	}
	if len(cmd.Mutations) > limits.MaxMutations {
		return UserCommand{}, FormatCodedError(ErrLimitExceeded, CategoryValidation, "mutations",
			"mutation count %d exceeds limit %d", len(cmd.Mutations), limits.MaxMutations)
	}
	if len(cmd.Assertions)+len(cmd.Mutations) == 0 {
		return UserCommand{}, NewError(ErrInvalidCommand, CategoryValidation, "command",
			"user transaction must contain at least one assertion or mutation")
	}

	out := UserCommand{
		ClientID:   cmd.ClientID,
		Sequence:   cmd.Sequence,
		Assertions: make([]Assertion, len(cmd.Assertions)),
		Mutations:  make([]Mutation, len(cmd.Mutations)),
	}

	for i, a := range cmd.Assertions {
		normA, err := validateAssertion(i, a, limits)
		if err != nil {
			return UserCommand{}, err
		}
		out.Assertions[i] = normA
	}

	seenMutKeys := make(map[string]int, len(cmd.Mutations))
	for i, m := range cmd.Mutations {
		normM, err := validateMutation(i, m, limits)
		if err != nil {
			return UserCommand{}, err
		}
		keyStr := string(normM.Key)
		if prevIdx, exists := seenMutKeys[keyStr]; exists {
			return UserCommand{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "mutations",
				"repeated mutation key at index %d (already mutated at index %d)", i, prevIdx)
		}
		seenMutKeys[keyStr] = i
		out.Mutations[i] = normM
	}

	if _, err := encodedUserTxnSize(out, limits.MaxCommandBytes); err != nil {
		return UserCommand{}, err
	}

	return out, nil
}

func validateKey(field string, key []byte, limits Limits) error {
	if len(key) == 0 {
		return NewError(ErrInvalidCommand, CategoryValidation, field, "key must not be empty")
	}
	if len(key) > limits.MaxKeyBytes {
		return FormatCodedError(ErrLimitExceeded, CategoryValidation, field,
			"key length %d exceeds limit %d", len(key), limits.MaxKeyBytes)
	}
	return nil
}

func validateAssertion(idx int, a Assertion, limits Limits) (Assertion, error) {
	if err := validateKey("assertions.key", a.Key, limits); err != nil {
		return Assertion{}, err
	}
	out := Assertion{
		Kind: a.Kind,
		Key:  cloneNonNilBytes(a.Key),
	}
	switch a.Kind {
	case AssertExists, AssertAbsent:
		if a.Value != nil {
			return Assertion{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "assertions.value",
				"assertion[%d] kind %d prohibits non-nil value", idx, a.Kind)
		}
		if a.ExpectedVersion != nil {
			return Assertion{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "assertions.expected_version",
				"assertion[%d] kind %d prohibits expected_version", idx, a.Kind)
		}
		if a.IntValue != nil {
			return Assertion{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "assertions.int_value",
				"assertion[%d] kind %d prohibits int_value", idx, a.Kind)
		}
	case AssertValueEquals:
		if len(a.Value) > limits.MaxValueBytes {
			return Assertion{}, FormatCodedError(ErrLimitExceeded, CategoryValidation, "assertions.value",
				"assertion[%d] value length %d exceeds limit %d", idx, len(a.Value), limits.MaxValueBytes)
		}
		if a.ExpectedVersion != nil {
			return Assertion{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "assertions.expected_version",
				"assertion[%d] AssertValueEquals prohibits expected_version", idx)
		}
		if a.IntValue != nil {
			return Assertion{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "assertions.int_value",
				"assertion[%d] AssertValueEquals prohibits int_value", idx)
		}
		out.Value = cloneNonNilBytes(a.Value)
	case AssertVersionEquals:
		if a.Value != nil {
			return Assertion{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "assertions.value",
				"assertion[%d] AssertVersionEquals prohibits non-nil value", idx)
		}
		if a.ExpectedVersion == nil {
			return Assertion{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "assertions.expected_version",
				"assertion[%d] AssertVersionEquals requires expected_version", idx)
		}
		if a.IntValue != nil {
			return Assertion{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "assertions.int_value",
				"assertion[%d] AssertVersionEquals prohibits int_value", idx)
		}
		v := *a.ExpectedVersion
		out.ExpectedVersion = &v
	case AssertIntAtLeast, AssertIntEquals:
		if a.Value != nil {
			return Assertion{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "assertions.value",
				"assertion[%d] integer predicate prohibits non-nil value", idx)
		}
		if a.ExpectedVersion != nil {
			return Assertion{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "assertions.expected_version",
				"assertion[%d] integer predicate prohibits expected_version", idx)
		}
		if a.IntValue == nil {
			return Assertion{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "assertions.int_value",
				"assertion[%d] integer predicate requires int_value", idx)
		}
		v := *a.IntValue
		out.IntValue = &v
	default:
		return Assertion{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "assertions.kind",
			"unknown assertion kind 0x%02x at index %d", uint8(a.Kind), idx)
	}
	return out, nil
}

func validateMutation(idx int, m Mutation, limits Limits) (Mutation, error) {
	if err := validateKey("mutations.key", m.Key, limits); err != nil {
		return Mutation{}, err
	}
	out := Mutation{
		Kind: m.Kind,
		Key:  cloneNonNilBytes(m.Key),
	}
	switch m.Kind {
	case MutPut:
		if len(m.Value) > limits.MaxValueBytes {
			return Mutation{}, FormatCodedError(ErrLimitExceeded, CategoryValidation, "mutations.value",
				"mutation[%d] value length %d exceeds limit %d", idx, len(m.Value), limits.MaxValueBytes)
		}
		if m.Delta != nil {
			return Mutation{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "mutations.delta",
				"mutation[%d] MutPut prohibits delta", idx)
		}
		out.Value = cloneNonNilBytes(m.Value)
	case MutDelete:
		if m.Value != nil {
			return Mutation{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "mutations.value",
				"mutation[%d] MutDelete prohibits non-nil value", idx)
		}
		if m.Delta != nil {
			return Mutation{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "mutations.delta",
				"mutation[%d] MutDelete prohibits delta", idx)
		}
	case MutAddInt64:
		if m.Value != nil {
			return Mutation{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "mutations.value",
				"mutation[%d] MutAddInt64 prohibits non-nil value", idx)
		}
		if m.Delta == nil {
			return Mutation{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "mutations.delta",
				"mutation[%d] MutAddInt64 requires delta", idx)
		}
		d := *m.Delta
		out.Delta = &d
	default:
		return Mutation{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "mutations.kind",
			"unknown mutation kind 0x%02x at index %d", uint8(m.Kind), idx)
	}
	return out, nil
}

// ValidateEnvelope checks envelope protocol version, kind consistency, and
// delegates user payload validation when Kind == CommandKindUserTxn.
func ValidateEnvelope(env CommandEnvelope, limits Limits) (CommandEnvelope, error) {
	if err := limits.Validate(); err != nil {
		return CommandEnvelope{}, err
	}
	if env.ProtocolVersion != ProtocolVersion1 {
		return CommandEnvelope{}, FormatCodedError(ErrUnsupportedVersion, CategoryCompatibility, "protocol_version",
			"unsupported protocol version %d (supported: %d)", env.ProtocolVersion, ProtocolVersion1)
	}
	switch env.Kind {
	case CommandKindUserTxn:
		if env.User == nil {
			return CommandEnvelope{}, NewError(ErrInvalidCommand, CategoryValidation, "user",
				"CommandKindUserTxn requires non-nil User payload")
		}
		normUser, err := ValidateUserCommand(*env.User, limits)
		if err != nil {
			return CommandEnvelope{}, err
		}
		return CommandEnvelope{
			ProtocolVersion: ProtocolVersion1,
			Kind:            CommandKindUserTxn,
			User:            &normUser,
		}, nil
	case CommandKindSystemNoop, CommandKindSystemReadBarrier:
		if env.User != nil {
			return CommandEnvelope{}, NewError(ErrInvalidCommand, CategoryValidation, "user",
				"system command kind prohibits user transaction payload or client identity")
		}
		return CommandEnvelope{
			ProtocolVersion: ProtocolVersion1,
			Kind:            env.Kind,
			User:            nil,
		}, nil
	default:
		return CommandEnvelope{}, FormatCodedError(ErrInvalidCommand, CategoryValidation, "kind",
			"unknown command kind 0x%02x", uint8(env.Kind))
	}
}

// Equal checks semantic equality between two normalized Assertions.
func (a Assertion) Equal(b Assertion) bool {
	if a.Kind != b.Kind || !bytes.Equal(a.Key, b.Key) {
		return false
	}
	switch a.Kind {
	case AssertValueEquals:
		return bytes.Equal(a.Value, b.Value)
	case AssertVersionEquals:
		if (a.ExpectedVersion == nil) != (b.ExpectedVersion == nil) {
			return false
		}
		return a.ExpectedVersion == nil || *a.ExpectedVersion == *b.ExpectedVersion
	case AssertIntAtLeast, AssertIntEquals:
		if (a.IntValue == nil) != (b.IntValue == nil) {
			return false
		}
		return a.IntValue == nil || *a.IntValue == *b.IntValue
	default:
		return (a.Value == nil) == (b.Value == nil) &&
			(a.ExpectedVersion == nil) == (b.ExpectedVersion == nil) &&
			(a.IntValue == nil) == (b.IntValue == nil)
	}
}

// Equal checks semantic equality between two normalized Mutations.
func (m Mutation) Equal(b Mutation) bool {
	if m.Kind != b.Kind || !bytes.Equal(m.Key, b.Key) {
		return false
	}
	switch m.Kind {
	case MutPut:
		return bytes.Equal(m.Value, b.Value)
	case MutAddInt64:
		if (m.Delta == nil) != (b.Delta == nil) {
			return false
		}
		return m.Delta == nil || *m.Delta == *b.Delta
	default:
		return (m.Value == nil) == (b.Value == nil) && (m.Delta == nil) == (b.Delta == nil)
	}
}

// Equal checks canonical semantic equality between two UserCommands.
func (c UserCommand) Equal(other UserCommand) bool {
	if c.ClientID != other.ClientID || c.Sequence != other.Sequence {
		return false
	}
	if len(c.Assertions) != len(other.Assertions) || len(c.Mutations) != len(other.Mutations) {
		return false
	}
	for i := range c.Assertions {
		if !c.Assertions[i].Equal(other.Assertions[i]) {
			return false
		}
	}
	for i := range c.Mutations {
		if !c.Mutations[i].Equal(other.Mutations[i]) {
			return false
		}
	}
	return true
}

// Equal checks canonical semantic equality between two CommandEnvelopes.
func (e CommandEnvelope) Equal(other CommandEnvelope) bool {
	if e.ProtocolVersion != other.ProtocolVersion || e.Kind != other.Kind {
		return false
	}
	if (e.User == nil) != (other.User == nil) {
		return false
	}
	if e.User == nil {
		return true
	}
	return e.User.Equal(*other.User)
}
