package main

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"veritydb/internal/clientsession"
	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/rsmclient"
	"veritydb/internal/session"
	"veritydb/pkg/protocol"
)

// Documented CLI exit codes for durable session commands (Phase 12 FTTDB-P12-01 §5.1):
//
//	0: success (ACCEPTED_NEW/ACCEPTED_REPLAY OK, init, status, result, ack-result)
//	2: invalid usage / structural validation
//	3: accepted business rejection (durable! ASSERTION_FAILED, KEY_ABSENT, INVALID_INTEGER, INTEGER_OVERFLOW)
//	4: ordered identity refusal (NOT accepted! REQUEST_ID_CONFLICT, SEQUENCE_GAP)
//	5: definitive nonadmission
//	6: UNKNOWN / retry budget exhausted / unresolved PENDING (resume required)
//	7: local durable I/O / lock / receipt persistence failure
//	8: incompatible protocol / config
//	9: other operational error
const (
	exitSessionOK          = 0
	exitSessionOpError     = 7
	exitSessionUsage       = 2
	exitSessionBizRejected = 3
	exitSessionRefused     = 4
	exitSessionUnknown     = 6
)

func runSession(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "usage: verityctl session <init|status|begin|resume|result|ack-result> [flags]")
		return exitSessionUsage
	}
	switch args[0] {
	case "init":
		return runSessionInit(args[1:], stdout, stderr)
	case "status":
		return runSessionStatus(args[1:], stdout, stderr)
	case "begin":
		return runSessionBegin(args[1:], stdout, stderr)
	case "resume":
		return runSessionResume(args[1:], stdout, stderr)
	case "result":
		return runSessionResult(args[1:], stdout, stderr)
	case "ack-result":
		return runSessionAckResult(args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "unknown session subcommand %q (want init|status|begin|resume|result|ack-result)\n", args[0])
		return exitSessionUsage
	}
}

func runSessionInit(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("session init", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", "", "new durable client session directory")
	cfgPath := fs.String("config", "", "cluster config JSON path")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return exitSessionUsage
	}
	if fs.NArg() != 0 || *dir == "" || *cfgPath == "" {
		fmt.Fprintln(stderr, "usage: verityctl session init --dir <path> --config <path> [--json]")
		return exitSessionUsage
	}
	cfg, err := config.LoadFile(*cfgPath)
	if err != nil {
		return writeError(stderr, *jsonOut, exitSessionOpError, err)
	}
	st, err := clientsession.Init(*dir, cfg, clientsession.Options{})
	if err != nil {
		return writeError(stderr, *jsonOut, exitSessionOpError, err)
	}
	sv, serr := st.Status()
	cerr := st.Close()
	if serr != nil {
		return writeError(stderr, *jsonOut, exitSessionOpError, serr)
	}
	if cerr != nil {
		return writeError(stderr, *jsonOut, exitSessionOpError, cerr)
	}
	if *jsonOut {
		_ = json.NewEncoder(stdout).Encode(sv)
		return exitSessionOK
	}
	fmt.Fprintf(stdout, "initialized client session dir=%s client_id=%s state=%s next_sequence=%d cluster=%s epoch=%d\n",
		*dir, sv.ClientID, sv.State, sv.NextSequence, sv.ClusterID, sv.SemanticsEpoch)
	return exitSessionOK
}

func runSessionStatus(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("session status", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", "", "durable client session directory")
	cfgPath := fs.String("config", "", "cluster config JSON path")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return exitSessionUsage
	}
	if fs.NArg() != 0 || *dir == "" || *cfgPath == "" {
		fmt.Fprintln(stderr, "usage: verityctl session status --dir <path> --config <path> [--json]")
		return exitSessionUsage
	}
	cfg, err := config.LoadFile(*cfgPath)
	if err != nil {
		return writeError(stderr, *jsonOut, exitSessionOpError, err)
	}
	st, err := clientsession.Open(*dir, cfg, clientsession.Options{})
	if err != nil {
		return writeError(stderr, *jsonOut, exitSessionOpError, err)
	}
	sv, serr := st.Status()
	_ = st.Close()
	if serr != nil {
		return writeError(stderr, *jsonOut, exitSessionOpError, serr)
	}
	if *jsonOut {
		_ = json.NewEncoder(stdout).Encode(sv)
		return exitSessionOK
	}
	fmt.Fprintf(stdout, "client_id=%s state=%s next_sequence=%d slot_sequence=%d has_result=%v gen=%d\n",
		sv.ClientID, sv.State, sv.NextSequence, sv.SlotSequence, sv.HasResult, sv.Generation)
	return exitSessionOK
}

func runSessionBegin(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("session begin", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", "", "durable client session directory")
	cfgPath := fs.String("config", "", "cluster config JSON path")
	filePath := fs.String("file", "", "strict transaction JSON file (optional if --src/--dst/--amount given)")
	cmdAlias := fs.String("command", "", "alias for --file")
	src := fs.String("src", "", "transfer source key")
	dst := fs.String("dst", "", "transfer destination key")
	amount := fs.Int64("amount", 0, "positive transfer amount")
	andResume := fs.Bool("resume", false, "immediately transmit & retry after durable PENDING sync")
	totalTimeoutMS := fs.Int("total-timeout-ms", 10000, "retry total deadline ms (with --resume)")
	attemptTimeoutMS := fs.Int("attempt-timeout-ms", 750, "per-attempt deadline ms (with --resume)")
	maxAttempts := fs.Int("max-attempts", 16, "maximum attempts (with --resume)")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return exitSessionUsage
	}
	if fs.NArg() != 0 || *dir == "" || *cfgPath == "" {
		fmt.Fprintln(stderr, "usage: verityctl session begin --dir <path> --config <path> (--file|--command <json> | --src K --dst K --amount N) [--resume] [--json]")
		return exitSessionUsage
	}
	if *filePath != "" && *cmdAlias != "" {
		fmt.Fprintln(stderr, "specify either --file or --command, not both")
		return exitSessionUsage
	}
	if *filePath == "" {
		*filePath = *cmdAlias
	}
	hasTransfer := *src != "" || *dst != "" || *amount != 0
	if (*filePath == "" && !hasTransfer) || (*filePath != "" && hasTransfer) {
		fmt.Fprintln(stderr, "specify either --file or --src/--dst/--amount, not both")
		return exitSessionUsage
	}
	cfg, err := config.LoadFile(*cfgPath)
	if err != nil {
		return writeError(stderr, *jsonOut, exitSessionOpError, err)
	}
	st, err := clientsession.Open(*dir, cfg, clientsession.Options{})
	if err != nil {
		return writeError(stderr, *jsonOut, exitSessionOpError, err)
	}
	defer func() { _ = st.Close() }()

	var cmd model.UserCommand
	if *filePath != "" {
		cmd, err = parseStrictTxnJSONFile(*filePath)
		if err != nil {
			return writeError(stderr, *jsonOut, exitSessionUsage, err)
		}
	} else {
		if *src == "" || *dst == "" || *amount <= 0 {
			return writeError(stderr, *jsonOut, exitSessionUsage, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "transfer", "valid --src, --dst, and positive --amount required"))
		}
		if st.NextSequence() == 0 {
			return writeError(stderr, *jsonOut, exitSessionOpError, model.NewError(model.ErrLimitExceeded, model.CategorySession, "sequence", "session exhausted at MaxUint64"))
		}
		cmd, err = model.NewTransferCommand(st.ClientID(), model.Sequence(st.NextSequence()), []byte(*src), []byte(*dst), *amount, cfg.Limits)
		if err != nil {
			return writeError(stderr, *jsonOut, exitSessionUsage, err)
		}
	}

	pend, err := st.Begin(cmd)
	if err != nil {
		return writeError(stderr, *jsonOut, exitSessionOpError, err)
	}

	if !*andResume {
		if *jsonOut {
			_ = json.NewEncoder(stdout).Encode(map[string]any{
				"state":          "PENDING",
				"client_id":      pend.ClientID.String(),
				"sequence":       protocol.Uint64String(pend.Sequence),
				"command_sha256": pend.CommandSHA256.String(),
			})
			return exitSessionOK
		}
		fmt.Fprintf(stdout, "PENDING client_id=%s sequence=%d command_sha256=%s\n", pend.ClientID, pend.Sequence, pend.CommandSHA256)
		return exitSessionOK
	}
	return execSessionResumeLocked(st, cfg, *totalTimeoutMS, *attemptTimeoutMS, *maxAttempts, *jsonOut, stdout, stderr)
}

func runSessionResume(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("session resume", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", "", "durable client session directory")
	cfgPath := fs.String("config", "", "cluster config JSON path")
	endpointsFlag := fs.String("endpoints", "", "optional comma-separated configured client URL override")
	totalTimeoutMS := fs.Int("total-timeout-ms", 10000, "retry total deadline ms")
	attemptTimeoutMS := fs.Int("attempt-timeout-ms", 750, "per-attempt deadline ms")
	maxAttempts := fs.Int("max-attempts", 16, "maximum attempts")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return exitSessionUsage
	}
	if fs.NArg() != 0 || *dir == "" || *cfgPath == "" {
		fmt.Fprintln(stderr, "usage: verityctl session resume --dir <path> --config <path> [--endpoints u1,u2,...] [--total-timeout-ms N] [--attempt-timeout-ms N] [--max-attempts N] [--json]")
		return exitSessionUsage
	}
	cfg, err := config.LoadFile(*cfgPath)
	if err != nil {
		return writeError(stderr, *jsonOut, exitSessionOpError, err)
	}
	if *endpointsFlag != "" {
		eps := strings.Split(*endpointsFlag, ",")
		if len(eps) != len(cfg.Members) {
			return writeError(stderr, *jsonOut, exitSessionUsage, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "endpoints", "endpoint override must list all configured member URLs"))
		}
		for i, ep := range eps {
			cfg.Members[i].ClientAddr = strings.TrimPrefix(strings.TrimPrefix(strings.TrimSpace(ep), "http://"), "https://")
		}
	}
	st, err := clientsession.Open(*dir, cfg, clientsession.Options{})
	if err != nil {
		return writeError(stderr, *jsonOut, exitSessionOpError, err)
	}
	defer func() { _ = st.Close() }()
	return execSessionResumeLocked(st, cfg, *totalTimeoutMS, *attemptTimeoutMS, *maxAttempts, *jsonOut, stdout, stderr)
}

func execSessionResumeLocked(st *clientsession.Store, cfg config.ClusterConfig, totalMS, attMS, maxAtt int, jsonOut bool, stdout, stderr io.Writer) int {
	eps := make([]string, len(cfg.Members))
	epMap := make(map[string]string, len(cfg.Members))
	for i, m := range cfg.Members {
		u := "http://" + m.ClientAddr
		eps[i] = u
		epMap[u] = m.NodeID
	}
	cl := rsmclient.New(rsmclient.Options{
		ExpectedClusterID: cfg.ClusterID.String(),
		EndpointNodeIDs:   epMap,
		Limits:            cfg.Limits,
		RequestTimeout:    time.Duration(attMS) * time.Millisecond,
	})
	defer cl.Close()

	rr, err := clientsession.ResumePending(context.Background(), st, cl, eps, clientsession.RetryPolicy{
		TotalTimeout:   time.Duration(totalMS) * time.Millisecond,
		AttemptTimeout: time.Duration(attMS) * time.Millisecond,
		MaxAttempts:    maxAtt,
	})

	if rr.Saved != nil && err == nil {
		out := formatSavedResultMap(*rr.Saved, rr.FinalOutcome.Decision, rr.FinalOutcome.Result, rr.Attempts)
		if jsonOut {
			_ = json.NewEncoder(stdout).Encode(out)
		} else {
			fmt.Fprintf(stdout, "%s client_id=%s seq=%d code=%s original_version=%d carrying_index=%v next_seq=%d result_sha256=%s\n",
				rr.FinalOutcome.Decision, rr.Saved.ClientID, rr.Saved.Sequence, rr.Saved.Result.Code,
				rr.Saved.Result.OriginalVersion, out["carrying_entry_index"], rr.Saved.NextSequence, hex.EncodeToString(rr.Saved.ResultSHA256[:]))
		}
		if rr.Saved.Result.Code != model.ResultOK {
			return exitSessionBizRejected
		}
		return exitSessionOK
	}

	if rr.StoppedReason == "identity_refused" {
		if jsonOut {
			_ = json.NewEncoder(stdout).Encode(map[string]any{
				"classification": "TERMINAL",
				"decision":       session.DecisionIdentityRefused,
				"refusal":        rr.FinalOutcome.Refusal,
				"attempts":       rr.Attempts,
				"error":          protocol.ErrorEnvelopeFrom(err),
			})
		} else {
			fmt.Fprintf(stderr, "IDENTITY_REFUSED: %v\n", err)
		}
		return exitSessionRefused
	}

	if rr.LocalPersistErr != nil {
		if jsonOut {
			_ = json.NewEncoder(stdout).Encode(map[string]any{
				"state":              "LOCAL_PERSIST_FAILED",
				"remote_decision":    rr.FinalOutcome.Decision,
				"remote_result":      rr.FinalOutcome.Result,
				"local_persist_err":  rr.LocalPersistErr.Error(),
				"attempts":           rr.Attempts,
				"reopen_recommended": true,
			})
		} else {
			fmt.Fprintf(stderr, "local persistence failed after verified remote outcome: %v\n", rr.LocalPersistErr)
		}
		return exitSessionOpError
	}

	if jsonOut {
		_ = json.NewEncoder(stdout).Encode(map[string]any{
			"classification":    "UNKNOWN",
			"stopped_reason":    rr.StoppedReason,
			"never_transmitted": rr.NeverTransmitted,
			"attempts":          rr.Attempts,
			"client_id":         rr.Pending.ClientID.String(),
			"sequence":          protocol.Uint64String(rr.Pending.Sequence),
			"command_sha256":    rr.Pending.CommandSHA256.String(),
			"error":             protocol.ErrorEnvelopeFrom(err),
		})
	} else {
		fmt.Fprintf(stderr, "UNKNOWN (%s): %v\n", rr.StoppedReason, err)
	}
	return exitSessionUnknown
}

func formatSavedResultMap(s clientsession.SavedResult, decision string, remoteRes *protocol.ReplicatedTxnResultDTO, attempts []clientsession.AttemptLog) map[string]any {
	m := map[string]any{
		"state":                "RESULT_READY",
		"client_id":            s.ClientID.String(),
		"sequence":             protocol.Uint64String(s.Sequence),
		"next_sequence":        protocol.Uint64String(s.NextSequence),
		"command_sha256":       s.CommandSHA256.String(),
		"result_sha256":        hex.EncodeToString(s.ResultSHA256[:]),
		"canonical_result_b64": base64.StdEncoding.EncodeToString(s.ResultBytes),
		"code":                 s.Result.Code,
		"original_version":     protocol.Uint64String(s.Result.OriginalVersion),
		"has_failure":          s.Result.HasFailure,
		"effective_changes":    s.Result.EffectiveChanges,
	}
	if s.Result.HasFailure {
		m["failure"] = map[string]any{
			"section": s.Result.FailureSection,
			"index":   s.Result.FailureIndex,
			"reason":  s.Result.FailureReason,
		}
	}
	if decision != "" {
		m["decision"] = decision
	}
	if remoteRes != nil {
		m["carrying_entry_index"] = remoteRes.CarryingEntryIndex
		m["entry_term"] = remoteRes.EntryTerm
	}
	if attempts != nil {
		m["attempts"] = attempts
	}
	return m
}

func runSessionResult(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("session result", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", "", "durable client session directory")
	cfgPath := fs.String("config", "", "cluster config JSON path")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return exitSessionUsage
	}
	if fs.NArg() != 0 || *dir == "" || *cfgPath == "" {
		fmt.Fprintln(stderr, "usage: verityctl session result --dir <path> --config <path> [--json]")
		return exitSessionUsage
	}
	cfg, err := config.LoadFile(*cfgPath)
	if err != nil {
		return writeError(stderr, *jsonOut, exitSessionOpError, err)
	}
	st, err := clientsession.Open(*dir, cfg, clientsession.Options{})
	if err != nil {
		return writeError(stderr, *jsonOut, exitSessionOpError, err)
	}
	saved, rerr := st.ReadResult()
	_ = st.Close()
	if rerr != nil {
		return writeError(stderr, *jsonOut, exitSessionOpError, rerr)
	}
	out := formatSavedResultMap(saved, "", nil, nil)
	if *jsonOut {
		if err := json.NewEncoder(stdout).Encode(out); err != nil {
			return exitSessionOpError
		}
	} else {
		if _, err := fmt.Fprintf(stdout, "RESULT_READY client_id=%s seq=%d code=%s original_version=%d next_seq=%d result_sha256=%s\n",
			saved.ClientID, saved.Sequence, saved.Result.Code, saved.Result.OriginalVersion, saved.NextSequence, hex.EncodeToString(saved.ResultSHA256[:])); err != nil {
			return exitSessionOpError
		}
	}
	if saved.Result.Code != model.ResultOK {
		return exitSessionBizRejected
	}
	return exitSessionOK
}

func runSessionAckResult(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("session ack-result", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", "", "durable client session directory")
	cfgPath := fs.String("config", "", "cluster config JSON path")
	seq := fs.Uint64("seq", 0, "optional expected slot sequence")
	resSHA := fs.String("result-sha256", "", "optional expected VDBRES01 SHA-256 hex digest")
	receiptAlias := fs.String("receipt", "", "alias for --result-sha256")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return exitSessionUsage
	}
	if fs.NArg() != 0 || *dir == "" || *cfgPath == "" {
		fmt.Fprintln(stderr, "usage: verityctl session ack-result --dir <path> --config <path> [--seq N] [--result-sha256|--receipt HEX] [--json]")
		return exitSessionUsage
	}
	if *resSHA != "" && *receiptAlias != "" {
		fmt.Fprintln(stderr, "specify either --result-sha256 or --receipt, not both")
		return exitSessionUsage
	}
	if *resSHA == "" {
		*resSHA = *receiptAlias
	}
	var wantSum *[32]byte
	if *resSHA != "" {
		raw, derr := hex.DecodeString(*resSHA)
		if derr != nil || len(raw) != sha256.Size {
			return writeError(stderr, *jsonOut, exitSessionUsage, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "result_sha256", "expected 64-char hex SHA-256"))
		}
		var arr [32]byte
		copy(arr[:], raw)
		wantSum = &arr
	}
	cfg, err := config.LoadFile(*cfgPath)
	if err != nil {
		return writeError(stderr, *jsonOut, exitSessionOpError, err)
	}
	st, err := clientsession.Open(*dir, cfg, clientsession.Options{})
	if err != nil {
		return writeError(stderr, *jsonOut, exitSessionOpError, err)
	}
	sv, aerr := st.AcknowledgeReceipt(*seq, wantSum)
	_ = st.Close()
	if aerr != nil {
		return writeError(stderr, *jsonOut, exitSessionOpError, aerr)
	}
	if *jsonOut {
		_ = json.NewEncoder(stdout).Encode(sv)
		return exitSessionOK
	}
	fmt.Fprintf(stdout, "acknowledged receipt: client_id=%s state=%s next_sequence=%d gen=%d\n",
		sv.ClientID, sv.State, sv.NextSequence, sv.Generation)
	return exitSessionOK
}

var _ = os.Stdout
