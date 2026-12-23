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

	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/internal/storage/journal"
	"veritydb/internal/txncodec"
	"veritydb/pkg/protocol"
)

const maxTxnJSONFileBytes = int64(model.HardMaxCommandBytes)*2 + 65536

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
	hardLimits := model.Limits{
		MaxKeyBytes:      model.HardMaxKeyBytes,
		MaxValueBytes:    model.HardMaxValueBytes,
		MaxAssertions:    model.HardMaxAssertions,
		MaxMutations:     model.HardMaxMutations,
		MaxCommandBytes:  model.HardMaxCommandBytes,
		MaxReadBatchKeys: model.HardMaxReadBatchKeys,
		MaxScanKeys:      model.HardMaxScanKeys,
	}
	return txncodec.ParseStrictTxnJSON(data, hardLimits)
}
