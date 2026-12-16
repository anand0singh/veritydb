package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/internal/storage/journal"
	"veritydb/pkg/protocol"
)

const maxTxnJSONFileBytes = int64(model.HardMaxCommandBytes)*2 + 65536

type rawTxnJSON struct {
	ClientID   *string                `json:"client_id"`
	Sequence   *protocol.Uint64String `json:"sequence"`
	Assertions []rawAssertionJSON     `json:"assertions"`
	Mutations  []rawMutationJSON      `json:"mutations"`
}

type rawAssertionJSON struct {
	Kind            *string                `json:"kind"`
	Key             *string                `json:"key"`
	KeyB64          *string                `json:"key_b64"`
	Value           *string                `json:"value"`
	ValueB64        *string                `json:"value_b64"`
	ExpectedVersion *protocol.Uint64String `json:"expected_version"`
	IntValue        *protocol.Int64String  `json:"int_value"`
}

type rawMutationJSON struct {
	Kind     *string               `json:"kind"`
	Key      *string               `json:"key"`
	KeyB64   *string               `json:"key_b64"`
	Value    *string               `json:"value"`
	ValueB64 *string               `json:"value_b64"`
	Delta    *protocol.Int64String `json:"delta"`
}

func runLocalTxn(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("local txn", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", "", "store directory")
	filePath := fs.String("file", "", "path to canonical JSON transaction specification")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *dir == "" || *filePath == "" {
		fmt.Fprintln(stderr, "usage: verityctl local txn --dir <path> --file <json-path> [--json]")
		return 2
	}

	// Strictly parse JSON command BEFORE touching store directory so malformed inputs
	// never create, open, or modify a store directory.
	cmd, err := parseStrictTxnJSONFile(*filePath)
	if err != nil {
		return writeError(stderr, *jsonOut, exitCodeForError(err), err)
	}

	s, _, err := storage.OpenLocal(*dir, storage.LocalOptions{})
	if err != nil {
		return writeError(stderr, *jsonOut, exitCodeForError(err), err)
	}
	res, exErr := s.Execute(context.Background(), cmd)
	if exErr != nil {
		_ = s.Close()
		return writeError(stderr, *jsonOut, exitCodeForError(exErr), exErr)
	}
	if cerr := s.Close(); cerr != nil {
		return writeError(stderr, *jsonOut, 1, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "close",
			fmt.Sprintf("close failed after committed transaction result=%s outcome_version=%d (NOT rolled back)", res.Code, res.OutcomeVersion), cerr))
	}

	exitCode := 0
	statusStr := "ok"
	if res.Code != model.ResultOK {
		exitCode = 3
		statusStr = "rejected"
	}

	if *jsonOut {
		dto := protocol.TxnResultDTO{
			Authority:             "local_single_node_wal",
			Status:                statusStr,
			Code:                  res.Code,
			OutcomeVersion:        protocol.Uint64String(res.OutcomeVersion),
			HasFailure:            res.HasFailure,
			EffectiveChanges:      res.EffectiveChanges,
			NotDeduplicatedPhase4: true,
		}
		if res.HasFailure && res.Failure != nil {
			dto.Failure = &protocol.FailureDetailDTO{
				Section: string(res.Failure.Section),
				Index:   res.Failure.Index,
				Reason:  string(res.Failure.Reason),
			}
		}
		if err := json.NewEncoder(stdout).Encode(dto); err != nil {
			return writeError(stderr, *jsonOut, 1, model.WrapError(model.ErrIO, model.CategoryStorage, "stdout",
				fmt.Sprintf("output write failed after committed transaction code=%s outcome_version=%d (NOT rolled back)", res.Code, res.OutcomeVersion), err))
		}
		return exitCode
	}

	if res.HasFailure && res.Failure != nil {
		if _, err := fmt.Fprintf(stdout, "%s code=%s outcome_version=%d failed=%s[%d] reason=%s effective_changes=%d\n",
			statusStr, res.Code, res.OutcomeVersion, res.Failure.Section, res.Failure.Index, res.Failure.Reason, res.EffectiveChanges); err != nil {
			return writeError(stderr, false, 1, model.WrapError(model.ErrIO, model.CategoryStorage, "stdout",
				fmt.Sprintf("output write failed after committed transaction code=%s outcome_version=%d (NOT rolled back)", res.Code, res.OutcomeVersion), err))
		}
		return exitCode
	}
	if _, err := fmt.Fprintf(stdout, "OK outcome_version=%d effective_changes=%d\n", res.OutcomeVersion, res.EffectiveChanges); err != nil {
		return writeError(stderr, false, 1, model.WrapError(model.ErrIO, model.CategoryStorage, "stdout",
			fmt.Sprintf("output write failed after committed transaction code=%s outcome_version=%d (NOT rolled back)", res.Code, res.OutcomeVersion), err))
	}
	return exitCode
}

func runLocalUpgrade(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("local upgrade", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", "", "store directory")
	expectedIDStr := fs.String("expected-id", "", "optional expected 32-hex store_id")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *dir == "" {
		fmt.Fprintln(stderr, "usage: verityctl local upgrade --dir <path> [--expected-id HEX] [--json]")
		return 2
	}

	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { setFlags[f.Name] = true })

	var opts storage.UpgradeOptions
	if setFlags["expected-id"] {
		sid, err := journal.ParseStoreID(*expectedIDStr)
		if err != nil {
			return writeError(stderr, *jsonOut, 2, err)
		}
		opts.ExpectedStoreID = &sid
	}

	rep, err := storage.UpgradeLocal(*dir, opts)
	if err != nil {
		if *jsonOut {
			_ = json.NewEncoder(stderr).Encode(map[string]any{
				"error":                   protocol.ErrorEnvelopeFrom(err),
				"outcome":                 string(rep.Outcome),
				"outcome_uncertain":       rep.OutcomeUncertain,
				"previous_format_version": rep.PreviousFormatVersion,
				"applied_index":           strconv.FormatUint(rep.AppliedIndex, 10),
			})
		} else {
			fmt.Fprintf(stderr, "upgrade failed (outcome=%s uncertain=%v): %v\n", rep.Outcome, rep.OutcomeUncertain, err)
		}
		return exitCodeForError(err)
	}

	if *jsonOut {
		if err := json.NewEncoder(stdout).Encode(map[string]any{
			"authority":               "local_single_node_wal",
			"outcome":                 string(rep.Outcome),
			"already_upgraded":        rep.AlreadyUpgraded,
			"store_id":                rep.StoreID.String(),
			"previous_format_version": rep.PreviousFormatVersion,
			"new_format_version":      rep.NewFormatVersion,
			"applied_index":           strconv.FormatUint(rep.AppliedIndex, 10),
			"valid_records":           strconv.FormatUint(rep.ValidRecords, 10),
			"original_size":           strconv.FormatInt(rep.OriginalSize, 10),
			"new_size":                strconv.FormatInt(rep.NewSize, 10),
			"transaction_limit":       rep.TransactionLimit,
			"max_assertions":          rep.MaxAssertions,
			"max_mutations":           rep.MaxMutations,
			"diag_digest_sha256":      hex.EncodeToString(rep.DiagDigestSHA256[:]),
			"history_digest_sha256":   hex.EncodeToString(rep.HistoryDigestSHA256[:]),
		}); err != nil {
			return writeError(stderr, *jsonOut, 1, err)
		}
		return 0
	}

	if _, err := fmt.Fprintf(stdout, "upgrade %s: store_id=%s format=%d->%d applied_index=%d records=%d diag_sha256=%s\n",
		rep.Outcome, rep.StoreID.String(), rep.PreviousFormatVersion, rep.NewFormatVersion, rep.AppliedIndex, rep.ValidRecords, hex.EncodeToString(rep.DiagDigestSHA256[:])); err != nil {
		return writeError(stderr, false, 1, err)
	}
	return 0
}

func parseStrictTxnJSONFile(filePath string) (model.UserCommand, error) {
	st, err := os.Lstat(filePath)
	if err != nil {
		if os.IsNotExist(err) {
			return model.UserCommand{}, model.WrapError(model.ErrNotFound, model.CategoryStorage, "file", "transaction JSON file not found", err)
		}
		return model.UserCommand{}, model.WrapError(model.ErrIO, model.CategoryStorage, "file", "failed inspecting transaction JSON file", err)
	}
	if st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() {
		return model.UserCommand{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "file", "transaction JSON path must be a regular non-symlink file")
	}
	f, err := os.Open(filePath)
	if err != nil {
		return model.UserCommand{}, model.WrapError(model.ErrIO, model.CategoryStorage, "file", "failed opening transaction JSON file", err)
	}
	defer f.Close()

	data, err := io.ReadAll(io.LimitReader(f, maxTxnJSONFileBytes+1))
	if err != nil {
		return model.UserCommand{}, model.WrapError(model.ErrIO, model.CategoryStorage, "file", "failed reading transaction JSON file", err)
	}
	if int64(len(data)) > maxTxnJSONFileBytes {
		return model.UserCommand{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "file",
			"transaction JSON file exceeds maximum %d bytes", maxTxnJSONFileBytes)
	}
	return parseStrictTxnJSON(data)
}

func parseStrictTxnJSON(data []byte) (model.UserCommand, error) {
	var raw rawTxnJSON
	if err := config.DecodeStrictJSONObject(data, &raw, model.ErrInvalidCommand, model.CategoryValidation); err != nil {
		return model.UserCommand{}, err
	}

	if raw.ClientID == nil {
		return model.UserCommand{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "client_id", "client_id is required")
	}
	cid, err := model.ParseClientID(*raw.ClientID)
	if err != nil {
		return model.UserCommand{}, model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "client_id", "invalid client_id", err)
	}
	if raw.Sequence == nil {
		return model.UserCommand{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "sequence", "sequence is required")
	}
	seq := model.Sequence(*raw.Sequence)
	if err := seq.Validate(); err != nil {
		return model.UserCommand{}, err
	}
	if len(raw.Assertions) > model.HardMaxAssertions {
		return model.UserCommand{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "assertions",
			"assertion count %d exceeds hard limit %d", len(raw.Assertions), model.HardMaxAssertions)
	}
	if len(raw.Mutations) > model.HardMaxMutations {
		return model.UserCommand{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "mutations",
			"mutation count %d exceeds hard limit %d", len(raw.Mutations), model.HardMaxMutations)
	}

	asserts := make([]model.Assertion, len(raw.Assertions))
	for i, a := range raw.Assertions {
		parsedA, aerr := parseRawAssertionJSON(i, a)
		if aerr != nil {
			return model.UserCommand{}, aerr
		}
		asserts[i] = parsedA
	}

	muts := make([]model.Mutation, len(raw.Mutations))
	for i, m := range raw.Mutations {
		parsedM, merr := parseRawMutationJSON(i, m)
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
	hardLimits := model.Limits{
		MaxKeyBytes:      model.HardMaxKeyBytes,
		MaxValueBytes:    model.HardMaxValueBytes,
		MaxAssertions:    model.HardMaxAssertions,
		MaxMutations:     model.HardMaxMutations,
		MaxCommandBytes:  model.HardMaxCommandBytes,
		MaxReadBatchKeys: model.HardMaxReadBatchKeys,
		MaxScanKeys:      model.HardMaxScanKeys,
	}
	return model.ValidateUserCommand(cmd, hardLimits)
}

func decodeExclusiveKeyJSON(prefix string, keyText, keyB64 *string) ([]byte, error) {
	if (keyText == nil && keyB64 == nil) || (keyText != nil && keyB64 != nil) {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, prefix+".key",
			"specify exactly one of \"key\" or \"key_b64\"")
	}
	if keyText != nil {
		return parseKeyText(*keyText)
	}
	return parseKeyBase64(*keyB64)
}

func decodeExclusiveValueJSON(prefix string, valText, valB64 *string) ([]byte, error) {
	if (valText == nil && valB64 == nil) || (valText != nil && valB64 != nil) {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, prefix+".value",
			"specify exactly one of \"value\" or \"value_b64\"")
	}
	if valText != nil {
		if len(*valText) > model.HardMaxValueBytes {
			return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, prefix+".value",
				"value length %d exceeds hard limit %d", len(*valText), model.HardMaxValueBytes)
		}
		return []byte(*valText), nil
	}
	return decodeCanonicalBase64(prefix+".value_b64", *valB64, model.HardMaxValueBytes, "value")
}

func parseRawAssertionJSON(idx int, a rawAssertionJSON) (model.Assertion, error) {
	field := fmt.Sprintf("assertions[%d]", idx)
	if a.Kind == nil {
		return model.Assertion{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, field+".kind", "assertion kind is required")
	}
	key, err := decodeExclusiveKeyJSON(field, a.Key, a.KeyB64)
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
		val, err := decodeExclusiveValueJSON(field, a.Value, a.ValueB64)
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

func parseRawMutationJSON(idx int, m rawMutationJSON) (model.Mutation, error) {
	field := fmt.Sprintf("mutations[%d]", idx)
	if m.Kind == nil {
		return model.Mutation{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, field+".kind", "mutation kind is required")
	}
	key, err := decodeExclusiveKeyJSON(field, m.Key, m.KeyB64)
	if err != nil {
		return model.Mutation{}, err
	}

	switch *m.Kind {
	case "PUT":
		if m.Delta != nil {
			return model.Mutation{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, field, "PUT prohibits delta")
		}
		val, err := decodeExclusiveValueJSON(field, m.Value, m.ValueB64)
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
