package client

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"io"
	"os"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/txncodec"
)

const maxTxnJSONFileBytes = int64(model.HardMaxCommandBytes)*2 + 65536

// Command is an immutable, canonically encoded VerityDB user transaction.
// It is safe for concurrent read access across goroutines; accessors return
// defensive copies so callers cannot mutate canonical bytes or aliases.
type Command struct {
	cmd   model.UserCommand
	canon []byte
	fp    Fingerprint
}

// ClientID returns the logical client identity bound to this command.
func (c Command) ClientID() ClientID { return ClientID(c.cmd.ClientID) }

// Sequence returns the logical monotonic sequence bound to this command.
func (c Command) Sequence() uint64 { return uint64(c.cmd.Sequence) }

// Fingerprint returns the canonical SHA-256 command digest.
func (c Command) Fingerprint() Fingerprint { return c.fp }

// CanonicalBytes returns a defensive copy of the canonical VDBC v1 wire bytes.
func (c Command) CanonicalBytes() []byte { return bytes.Clone(c.canon) }

// AssertionCount returns the number of pre-transaction assertions.
func (c Command) AssertionCount() int { return len(c.cmd.Assertions) }

// MutationCount returns the number of atomic mutations.
func (c Command) MutationCount() int { return len(c.cmd.Mutations) }

// Valid reports whether c holds a built canonical command.
func (c Command) Valid() bool { return len(c.canon) > 0 }

func (c Command) toModel() model.UserCommand { return c.cmd }

func wrapModelCommand(cmd model.UserCommand, lim model.Limits) (Command, error) {
	norm, err := model.ValidateUserCommand(cmd, lim)
	if err != nil {
		return Command{}, wrapModelErr(ErrValidation, err)
	}
	canon, err := model.EncodeUserCommand(norm, lim)
	if err != nil {
		return Command{}, wrapModelErr(ErrValidation, err)
	}
	sum := sha256.Sum256(canon)
	return Command{
		cmd:   norm,
		canon: canon,
		fp:    Fingerprint(sum),
	}, nil
}

// CommandBuilder constructs immutable canonical user transactions.
// Byte slices are deep-copied immediately when added so later caller mutation
// cannot alter built commands or retries.
// CommandBuilder itself is not safe for concurrent mutation.
type CommandBuilder struct {
	clientID   ClientID
	sequence   uint64
	assertions []model.Assertion
	mutations  []model.Mutation
	limits     LimitsConfig
	err        error
}

// NewCommandBuilder starts a command builder. For durable sessions, clientID may
// be zero and sequence may be zero; Session.Begin fills them from the durable slot.
// For stateless submission, both must be set to valid non-zero values before Build.
func NewCommandBuilder(clientID ClientID, sequence uint64) *CommandBuilder {
	return &CommandBuilder{
		clientID: clientID,
		sequence: sequence,
		limits:   DefaultLimits(),
	}
}

// WithLimits sets custom structural limits (validated on Build).
func (b *CommandBuilder) WithLimits(lim LimitsConfig) *CommandBuilder {
	if b.err == nil {
		b.limits = lim
	}
	return b
}

func (b *CommandBuilder) fail(err error) *CommandBuilder {
	if b.err == nil {
		b.err = err
	}
	return b
}

// AssertExists requires key to exist before mutations execute.
func (b *CommandBuilder) AssertExists(key []byte) *CommandBuilder {
	if b.err != nil {
		return b
	}
	b.assertions = append(b.assertions, model.NewAssertExists(key))
	return b
}

// AssertAbsent requires key to be absent (never mutated or deleted) before mutations execute.
func (b *CommandBuilder) AssertAbsent(key []byte) *CommandBuilder {
	if b.err != nil {
		return b
	}
	b.assertions = append(b.assertions, model.NewAssertAbsent(key))
	return b
}

// AssertValueEquals requires key to exist with exact raw byte value.
func (b *CommandBuilder) AssertValueEquals(key, val []byte) *CommandBuilder {
	if b.err != nil {
		return b
	}
	b.assertions = append(b.assertions, model.NewAssertValueEquals(key, val))
	return b
}

// AssertVersionEquals requires key's latest mutation version to equal ver.
func (b *CommandBuilder) AssertVersionEquals(key []byte, ver uint64) *CommandBuilder {
	if b.err != nil {
		return b
	}
	b.assertions = append(b.assertions, model.NewAssertVersionEquals(key, model.Version(ver)))
	return b
}

// AssertIntAtLeast requires key to hold an 8-byte big-endian int64 >= min.
func (b *CommandBuilder) AssertIntAtLeast(key []byte, min int64) *CommandBuilder {
	if b.err != nil {
		return b
	}
	b.assertions = append(b.assertions, model.NewAssertIntAtLeast(key, min))
	return b
}

// AssertIntEquals requires key to hold an 8-byte big-endian int64 == expected.
func (b *CommandBuilder) AssertIntEquals(key []byte, expected int64) *CommandBuilder {
	if b.err != nil {
		return b
	}
	b.assertions = append(b.assertions, model.NewAssertIntEquals(key, expected))
	return b
}

// Put sets key to value (empty non-nil value is distinct from absence/deletion).
func (b *CommandBuilder) Put(key, val []byte) *CommandBuilder {
	if b.err != nil {
		return b
	}
	b.mutations = append(b.mutations, model.NewPutMutation(key, val))
	return b
}

// Delete removes key via a tombstone if present.
func (b *CommandBuilder) Delete(key []byte) *CommandBuilder {
	if b.err != nil {
		return b
	}
	b.mutations = append(b.mutations, model.NewDeleteMutation(key))
	return b
}

// AddInt64 atomically adds signed delta to key's 8-byte integer value with checked overflow.
func (b *CommandBuilder) AddInt64(key []byte, delta int64) *CommandBuilder {
	if b.err != nil {
		return b
	}
	b.mutations = append(b.mutations, model.NewAddInt64Mutation(key, delta))
	return b
}

// Build validates structural legality and produces an immutable canonical Command.
// Building never performs remote evaluation or network I/O.
func (b *CommandBuilder) Build() (Command, error) {
	if b.err != nil {
		return Command{}, b.err
	}
	cmd := model.UserCommand{
		ClientID:   model.ClientID(b.clientID),
		Sequence:   model.Sequence(b.sequence),
		Assertions: b.assertions,
		Mutations:  b.mutations,
	}
	return wrapModelCommand(cmd, b.limits.toModel())
}

// NewDraftCommand validates assertions/mutations for a durable session whose final
// (ClientID, Sequence) will be bound by Session.Begin. It performs deep copies and
// structural validation without encoding a zero identity onto the wire.
type DraftCommand struct {
	assertions []model.Assertion
	mutations  []model.Mutation
	limits     LimitsConfig
}

// BuildDraft validates structural operation legality (duplicate mutation keys,
// lengths, non-empty ops) and returns a DraftCommand ready for Session.Begin.
func (b *CommandBuilder) BuildDraft() (DraftCommand, error) {
	if b.err != nil {
		return DraftCommand{}, b.err
	}
	lim := b.limits.toModel()
	probeCID := model.ClientID{1}
	probe := model.UserCommand{
		ClientID:   probeCID,
		Sequence:   1,
		Assertions: b.assertions,
		Mutations:  b.mutations,
	}
	norm, err := model.ValidateUserCommand(probe, lim)
	if err != nil {
		return DraftCommand{}, wrapModelErr(ErrValidation, err)
	}
	return DraftCommand{
		assertions: norm.Assertions,
		mutations:  norm.Mutations,
		limits:     b.limits,
	}, nil
}

// EncodeInt64 returns the canonical 8-byte big-endian signed integer value representation.
func EncodeInt64(v int64) []byte {
	return model.EncodeInt64(v)
}

// DecodeInt64 decodes an 8-byte big-endian signed integer value representation.
func DecodeInt64(b []byte) (int64, error) {
	v, err := model.DecodeInt64(b)
	if err != nil {
		return 0, wrapModelErr(ErrValidation, err)
	}
	return v, nil
}

// NewTransferCommand constructs one atomic canonical batch transferring amount (>0)
// from srcKey to dstKey with checked integer typing and source balance assertion.
// Rejects non-positive amounts before negation and rejects identical src/dst keys.
func NewTransferCommand(clientID ClientID, seq uint64, srcKey, dstKey []byte, amount int64, limits ...LimitsConfig) (Command, error) {
	lim := DefaultLimits()
	if len(limits) > 0 {
		lim = limits[0]
	}
	cmd, err := model.NewTransferCommand(model.ClientID(clientID), model.Sequence(seq), srcKey, dstKey, amount, lim.toModel())
	if err != nil {
		return Command{}, wrapModelErr(ErrValidation, err)
	}
	return wrapModelCommand(cmd, lim.toModel())
}

// NewTransferCommandWithMinDst is identical to NewTransferCommand plus an assertion
// that dstKey already holds an 8-byte integer >= minDst (e.g. 0 for non-negative accounts).
func NewTransferCommandWithMinDst(clientID ClientID, seq uint64, srcKey, dstKey []byte, amount, minDst int64, limits ...LimitsConfig) (Command, error) {
	lim := DefaultLimits()
	if len(limits) > 0 {
		lim = limits[0]
	}
	cmd, err := model.NewTransferCommandWithMinDst(model.ClientID(clientID), model.Sequence(seq), srcKey, dstKey, amount, minDst, lim.toModel())
	if err != nil {
		return Command{}, wrapModelErr(ErrValidation, err)
	}
	return wrapModelCommand(cmd, lim.toModel())
}

// DecodeCanonicalCommand validates and wraps raw canonical VDBC v1 wire bytes.
func DecodeCanonicalCommand(raw []byte, limits ...LimitsConfig) (Command, error) {
	lim := DefaultLimits().toModel()
	if len(limits) > 0 {
		lim = limits[0].toModel()
	}
	cmd, err := model.DecodeUserCommand(raw, lim)
	if err != nil {
		return Command{}, wrapModelErr(ErrValidation, err)
	}
	return wrapModelCommand(cmd, lim)
}

// DecodeStrictTxnJSON strictly parses public transaction JSON (rejecting duplicate keys,
// unknown fields, nulls, non-canonical integers, and over-limit payloads).
func DecodeStrictTxnJSON(data []byte, limits ...LimitsConfig) (Command, error) {
	lim := model.Limits{
		MaxKeyBytes:      model.HardMaxKeyBytes,
		MaxValueBytes:    model.HardMaxValueBytes,
		MaxAssertions:    model.HardMaxAssertions,
		MaxMutations:     model.HardMaxMutations,
		MaxCommandBytes:  model.HardMaxCommandBytes,
		MaxReadBatchKeys: model.HardMaxReadBatchKeys,
		MaxScanKeys:      model.HardMaxScanKeys,
	}
	if len(limits) > 0 {
		lim = limits[0].toModel()
	}
	cmd, err := txncodec.ParseStrictTxnJSON(data, lim)
	if err != nil {
		return Command{}, wrapModelErr(ErrValidation, err)
	}
	return wrapModelCommand(cmd, lim)
}

// DecodeStrictTxnJSONFile loads a bounded regular non-symlink transaction JSON file
// and validates it strictly without creating or modifying any store state.
func DecodeStrictTxnJSONFile(path string, limits ...LimitsConfig) (Command, error) {
	st, err := os.Lstat(path)
	if err != nil {
		sent := ErrStorageIO
		if os.IsNotExist(err) {
			sent = ErrStorageIO
		}
		return Command{}, &SDKError{Sentinel: sent, Code: string(model.ErrNotFound), Field: "file", Message: "failed inspecting transaction JSON file", Cause: err}
	}
	if st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() {
		return Command{}, &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidCommand), Field: "file", Message: "transaction JSON path must be a regular non-symlink file"}
	}
	f, err := os.Open(path)
	if err != nil {
		return Command{}, &SDKError{Sentinel: ErrStorageIO, Code: string(model.ErrIO), Field: "file", Message: "failed opening transaction JSON file", Cause: err}
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, maxTxnJSONFileBytes+1))
	if err != nil {
		return Command{}, &SDKError{Sentinel: ErrStorageIO, Code: string(model.ErrIO), Field: "file", Message: "failed reading transaction JSON file", Cause: err}
	}
	if int64(len(data)) > maxTxnJSONFileBytes {
		return Command{}, &SDKError{Sentinel: ErrValidation, Code: string(model.ErrLimitExceeded), Field: "file", Message: "transaction JSON file exceeds maximum allowed size"}
	}
	return DecodeStrictTxnJSON(data, limits...)
}

// DecodeStrictTxnOrDraftFile parses a bounded non-symlink transaction JSON file.
// When allowOmittedIdentity is true (durable --session mode), a JSON file that omits
// BOTH client_id and sequence returns a DraftCommand so Session.BeginDraft assigns the
// durable session identity. If either field is present, both must be valid and Session.Begin
// rejects any conflict with the durable session identity/sequence.
func DecodeStrictTxnOrDraftFile(path string, allowOmittedIdentity bool, limits ...LimitsConfig) (DraftCommand, Command, bool, error) {
	st, err := os.Lstat(path)
	if err != nil {
		return DraftCommand{}, Command{}, false, &SDKError{Sentinel: ErrStorageIO, Code: string(model.ErrNotFound), Field: "file", Message: "failed inspecting transaction JSON file", Cause: err}
	}
	if st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() {
		return DraftCommand{}, Command{}, false, &SDKError{Sentinel: ErrValidation, Code: string(model.ErrInvalidCommand), Field: "file", Message: "transaction JSON path must be a regular non-symlink file"}
	}
	f, err := os.Open(path)
	if err != nil {
		return DraftCommand{}, Command{}, false, &SDKError{Sentinel: ErrStorageIO, Code: string(model.ErrIO), Field: "file", Message: "failed opening transaction JSON file", Cause: err}
	}
	defer func() { _ = f.Close() }()
	data, err := io.ReadAll(io.LimitReader(f, maxTxnJSONFileBytes+1))
	if err != nil {
		return DraftCommand{}, Command{}, false, &SDKError{Sentinel: ErrStorageIO, Code: string(model.ErrIO), Field: "file", Message: "failed reading transaction JSON file", Cause: err}
	}
	if int64(len(data)) > maxTxnJSONFileBytes {
		return DraftCommand{}, Command{}, false, &SDKError{Sentinel: ErrValidation, Code: string(model.ErrLimitExceeded), Field: "file", Message: "transaction JSON file exceeds maximum allowed size"}
	}
	if allowOmittedIdentity {
		if err := config.ValidateStrictJSONObject(data, model.ErrInvalidCommand, model.CategoryValidation); err != nil {
			return DraftCommand{}, Command{}, false, wrapModelErr(ErrValidation, err)
		}
		var top map[string]json.RawMessage
		if err := json.Unmarshal(data, &top); err != nil {
			return DraftCommand{}, Command{}, false, wrapModelErr(ErrValidation, err)
		}
		_, hasCID := top["client_id"]
		_, hasSeq := top["sequence"]
		if !hasCID && !hasSeq {
			top["client_id"] = json.RawMessage(`"01000000000000000000000000000000"`)
			top["sequence"] = json.RawMessage(`"1"`)
			patched, merr := json.Marshal(top)
			if merr != nil {
				return DraftCommand{}, Command{}, false, wrapModelErr(ErrValidation, merr)
			}
			probeCmd, perr := DecodeStrictTxnJSON(patched, limits...)
			if perr != nil {
				return DraftCommand{}, Command{}, false, perr
			}
			limCfg := DefaultLimits()
			if len(limits) > 0 {
				limCfg = limits[0]
			}
			return DraftCommand{
				assertions: probeCmd.cmd.Assertions,
				mutations:  probeCmd.cmd.Mutations,
				limits:     limCfg,
			}, Command{}, false, nil
		}
	}
	cmd, err := DecodeStrictTxnJSON(data, limits...)
	if err != nil {
		return DraftCommand{}, Command{}, false, err
	}
	return DraftCommand{}, cmd, true, nil
}
