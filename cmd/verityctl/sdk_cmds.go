package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"time"

	"veritydb/pkg/client"
)

// Stable Phase 12 CLI exit status categories (FTTDB-P12-01 §5.1).
const (
	exitOK               = 0
	exitUsageValidation  = 2
	exitBusinessRejected = 3
	exitIdentityRefused  = 4
	exitNotAdmitted      = 5
	exitUnknownResume    = 6
	exitLocalDurableIO   = 7
	exitProtocolConfig   = 8
	exitOperational      = 9
)

type cliEnvelope struct {
	EnvelopeVersion int    `json:"envelope_version"`
	Command         string `json:"command"`
	Category        string `json:"category"`
	Code            string `json:"code"`
	Message         string `json:"message,omitempty"`
	Data            any    `json:"data,omitempty"`
}

func emitCLIJSON(stdout io.Writer, env cliEnvelope, intendedExit int) int {
	env.EnvelopeVersion = 1
	raw, err := json.Marshal(env)
	if err != nil {
		return exitOperational
	}
	raw = append(raw, '\n')
	if _, werr := stdout.Write(raw); werr != nil {
		// Output failure must never retry a mutation or clear any saved receipt.
		return exitOperational
	}
	return intendedExit
}

func classifySDKError(err error) (exitCode int, category, code, msg string) {
	if err == nil {
		return exitOK, "OK", "OK", ""
	}
	var se *client.SDKError
	if errors.As(err, &se) {
		code = se.Code
		msg = se.Message
	} else {
		code = "ERR_OPERATIONAL"
		msg = err.Error()
	}
	switch {
	case errors.Is(err, client.ErrBusinessRejected):
		return exitBusinessRejected, "ACCEPTED_REJECTION", code, msg
	case errors.Is(err, client.ErrIdentityRefused):
		return exitIdentityRefused, "IDENTITY_REFUSED", code, msg
	case errors.Is(err, client.ErrResultPersistFailed):
		return exitLocalDurableIO, "LOCAL_PERSIST_FAILED", code, msg
	case errors.Is(err, client.ErrUnknownOutcome):
		return exitUnknownResume, "UNKNOWN_RESUME_REQUIRED", code, msg
	case errors.Is(err, client.ErrSessionLocked):
		return exitLocalDurableIO, "SESSION_LOCKED", code, msg
	case errors.Is(err, client.ErrSessionExhausted):
		return exitLocalDurableIO, "SESSION_EXHAUSTED", code, msg
	case errors.Is(err, client.ErrSessionConflict):
		return exitUsageValidation, "SESSION_CONFLICT", code, msg
	case errors.Is(err, client.ErrProtocolMismatch):
		return exitProtocolConfig, "PROTOCOL_INCOMPATIBLE", code, msg
	case errors.Is(err, client.ErrValidation):
		return exitUsageValidation, "VALIDATION_ERROR", code, msg
	case errors.Is(err, client.ErrVersionUnavailable):
		return exitNotAdmitted, "READ_UNAVAILABLE", code, msg
	case errors.Is(err, client.ErrNotAdmitted):
		return exitNotAdmitted, "NOT_ADMITTED", code, msg
	case errors.Is(err, client.ErrStorageIO):
		return exitLocalDurableIO, "LOCAL_IO_ERROR", code, msg
	case errors.Is(err, client.ErrCanceled):
		return exitNotAdmitted, "CANCELED_OR_DEADLINE", code, msg
	default:
		return exitOperational, "OPERATIONAL_ERROR", code, msg
	}
}

func emitCLIError(stdout, stderr io.Writer, jsonOut bool, cmdName string, err error) int {
	code, cat, errCode, msg := classifySDKError(err)
	if jsonOut {
		var se *client.SDKError
		var data any
		if errors.As(err, &se) {
			m := map[string]any{}
			if se.ClientID != "" {
				m["client_id"] = se.ClientID
			}
			if se.Sequence != 0 {
				m["sequence"] = strconv.FormatUint(se.Sequence, 10)
			}
			if se.CommandSHA256 != "" {
				m["command_sha256"] = se.CommandSHA256
			}
			if se.Field != "" {
				m["field"] = se.Field
			}
			if se.Outcome != nil {
				m["remote_outcome"] = se.Outcome
			}
			if len(m) > 0 {
				data = m
			}
		}
		return emitCLIJSON(stdout, cliEnvelope{
			Command:  cmdName,
			Category: cat,
			Code:     errCode,
			Message:  msg,
			Data:     data,
		}, code)
	}
	fmt.Fprintf(stderr, "%s (%s): %s\n", cat, errCode, msg)
	return code
}

func loadClusterAndClient(cfgPath, endpointsCSV string, attemptMS, totalMS int) (client.ClusterConfig, *client.Client, error) {
	if strings.TrimSpace(cfgPath) == "" {
		if env := os.Getenv("VERITYDB_CONFIG"); env != "" {
			cfgPath = env
		}
	}
	if strings.TrimSpace(cfgPath) == "" {
		return client.ClusterConfig{}, nil, &client.SDKError{
			Sentinel: client.ErrValidation, Code: "ERR_INVALID_CONFIG", Field: "config",
			Message: "cluster config path required via --config or VERITYDB_CONFIG",
		}
	}
	cfg, err := client.LoadClusterConfig(cfgPath)
	if err != nil {
		return client.ClusterConfig{}, nil, err
	}
	opts := client.Options{
		Cluster:        cfg,
		AttemptTimeout: time.Duration(attemptMS) * time.Millisecond,
		TotalTimeout:   time.Duration(totalMS) * time.Millisecond,
	}
	if strings.TrimSpace(endpointsCSV) != "" {
		parts := strings.Split(endpointsCSV, ",")
		eps := make([]string, 0, len(parts))
		for _, p := range parts {
			if t := strings.TrimSpace(p); t != "" {
				eps = append(eps, t)
			}
		}
		opts.Endpoints = eps
	}
	cl, err := client.NewClient(opts)
	if err != nil {
		return client.ClusterConfig{}, nil, err
	}
	return cfg, cl, nil
}

func runValidateConfig(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("validate-config", flag.ContinueOnError)
	fs.SetOutput(stderr)
	filePath := fs.String("file", "", "cluster config JSON path")
	jsonOut := fs.Bool("json", false, "output single JSON document to stdout")
	if err := fs.Parse(args); err != nil {
		return exitUsageValidation
	}
	if fs.NArg() != 0 || *filePath == "" {
		fmt.Fprintln(stderr, "usage: verityctl validate-config --file <path> [--json]")
		return exitUsageValidation
	}
	cfg, err := client.LoadClusterConfig(*filePath)
	if err != nil {
		return emitCLIError(stdout, stderr, *jsonOut, "validate-config", err)
	}
	if *jsonOut {
		return emitCLIJSON(stdout, cliEnvelope{
			Command:  "validate-config",
			Category: "OK",
			Code:     "OK",
			Data: map[string]any{
				"cluster_id":     cfg.ClusterID.String(),
				"schema_version": cfg.SchemaVersion,
				"member_count":   len(cfg.Members),
				"nonmutating":    true,
			},
		}, exitOK)
	}
	fmt.Fprintf(stdout, "config valid (nonmutating): cluster=%s voters=%d\n", cfg.ClusterID.String(), len(cfg.Members))
	return exitOK
}

func runTopStatus(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("status", flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", "", "cluster config JSON path")
	endpointsCSV := fs.String("endpoints", "", "optional comma-separated configured client URLs")
	endpoint := fs.String("endpoint", "", "optional single configured endpoint URL")
	timeoutMS := fs.Int("timeout-ms", 3000, "status probe timeout ms")
	jsonOut := fs.Bool("json", false, "output single JSON document to stdout")
	if err := fs.Parse(args); err != nil {
		return exitUsageValidation
	}
	if fs.NArg() != 0 || *timeoutMS <= 0 {
		fmt.Fprintln(stderr, "usage: verityctl status --config <path> [--endpoint <url> | --endpoints u1,u2,u3] [--timeout-ms N] [--json]")
		return exitUsageValidation
	}
	_, cl, err := loadClusterAndClient(*cfgPath, *endpointsCSV, *timeoutMS, *timeoutMS)
	if err != nil {
		return emitCLIError(stdout, stderr, *jsonOut, "status", err)
	}
	defer func() { _ = cl.Close() }()
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(*timeoutMS)*time.Millisecond)
	defer cancel()

	if *endpoint != "" {
		st, serr := cl.Status(ctx, *endpoint)
		if serr != nil {
			return emitCLIError(stdout, stderr, *jsonOut, "status", serr)
		}
		if *jsonOut {
			return emitCLIJSON(stdout, cliEnvelope{Command: "status", Category: "OK", Code: "OK", Data: st}, exitOK)
		}
		fmt.Fprintf(stdout, "node=%s reachable=%v role=%s term=%d base=%d commit=%d applied=%d local_ready=%v leader_admission=%v\n",
			st.NodeID, st.Reachable, st.Role, st.CurrentTerm, st.BaseIndex, st.CommitIndex, st.PublishedAppliedIndex, st.LocalReadReady, st.LeaderAdmissionReady)
		return exitOK
	}

	obs := cl.StatusAll(ctx)
	cat := "OK"
	code := "OK"
	if obs.ObservedCount < len(obs.Nodes) {
		cat = "PARTIAL_OBSERVATION"
		code = "PARTIAL_CLUSTER_STATUS"
	}
	if *jsonOut {
		return emitCLIJSON(stdout, cliEnvelope{Command: "status", Category: cat, Code: code, Data: obs}, exitOK)
	}
	fmt.Fprintf(stdout, "cluster=%s observed=%d/%d healthy=%d leader=%s term=%d ambiguous=%v\n",
		obs.ClusterID, obs.ObservedCount, len(obs.Nodes), obs.HealthyCount, obs.LeaderNodeID, obs.LeaderTerm, obs.Ambiguous)
	for _, n := range obs.Nodes {
		if !n.Reachable {
			fmt.Fprintf(stdout, "  %s UNREACHABLE err=%s\n", n.NodeID, n.Error)
			continue
		}
		fmt.Fprintf(stdout, "  %s role=%s term=%d base=%d commit=%d applied=%d local_ready=%v\n",
			n.NodeID, n.Role, n.CurrentTerm, n.BaseIndex, n.CommitIndex, n.PublishedAppliedIndex, n.LocalReadReady)
	}
	return exitOK
}

func runTopRead(cmdName string, multi bool, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet(cmdName, flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", "", "cluster config JSON path")
	endpointsCSV := fs.String("endpoints", "", "optional comma-separated configured client URLs")
	modeStr := fs.String("mode", string(client.ModeLinearizable), "read mode: LINEARIZABLE (default), AT_VERSION, or LOCAL")
	atVerStr := fs.String("at-version", "", "exact snapshot version uint64 (required for AT_VERSION; allows 0)")
	minVerStr := fs.String("min-version", "", "minimum snapshot version uint64 (for LINEARIZABLE or LOCAL)")
	waitFlag := fs.Bool("wait", false, "wait passively for at-version or min-version within timeout-ms")
	member := fs.String("member", "", "optional configured node_id to target")
	endpoint := fs.String("endpoint", "", "optional configured endpoint URL to target")
	anyReplica := fs.Bool("any-replica", false, "allow switching away from --member/--endpoint for LOCAL/AT_VERSION")
	timeoutMS := fs.Int("timeout-ms", 5000, "overall read deadline ms")
	jsonOut := fs.Bool("json", false, "output single JSON document to stdout")

	var orderedKeys []orderedKeyArg
	fs.Var(orderedKeyFlag{isB64: false, dst: &orderedKeys}, "key", "UTF-8 key (repeatable)")
	fs.Var(orderedKeyFlag{isB64: true, dst: &orderedKeys}, "key-b64", "canonical padded base64 key (repeatable)")
	keysJSON := fs.String("keys-json", "", "JSON array of keys (strings or {\"key\"|\"key_b64\"})")

	if err := fs.Parse(args); err != nil {
		return exitUsageValidation
	}
	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { setFlags[f.Name] = true })

	var keys [][]byte
	if *keysJSON != "" {
		if !multi || len(orderedKeys) > 0 {
			return emitCLIError(stdout, stderr, *jsonOut, cmdName, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: "--keys-json only allowed on get-many without --key/--key-b64"})
		}
		ks, err := parseBatchKeysJSON(*keysJSON)
		if err != nil {
			return emitCLIError(stdout, stderr, *jsonOut, cmdName, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: err.Error()})
		}
		keys = ks
	} else {
		for _, ka := range orderedKeys {
			var (
				kb  []byte
				err error
			)
			if ka.isB64 {
				kb, err = parseKeyBase64(ka.raw)
			} else {
				kb, err = parseKeyText(ka.raw)
			}
			if err != nil {
				return emitCLIError(stdout, stderr, *jsonOut, cmdName, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: err.Error()})
			}
			keys = append(keys, kb)
		}
		// Allow positional key(s) cleanly when no --key/--key-b64 flags supplied.
		if len(keys) == 0 && fs.NArg() > 0 {
			for _, pos := range fs.Args() {
				kb, err := parseKeyText(pos)
				if err != nil {
					return emitCLIError(stdout, stderr, *jsonOut, cmdName, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: err.Error()})
				}
				keys = append(keys, kb)
			}
		} else if fs.NArg() > 0 {
			return emitCLIError(stdout, stderr, *jsonOut, cmdName, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: "unexpected positional arguments alongside --key flags"})
		}
	}
	if len(keys) == 0 {
		return emitCLIError(stdout, stderr, *jsonOut, cmdName, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: "at least one key is required"})
	}
	if !multi && len(keys) != 1 {
		return emitCLIError(stdout, stderr, *jsonOut, cmdName, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: "get accepts exactly one key; use get-many for multiple keys"})
	}
	if *timeoutMS <= 0 {
		return emitCLIError(stdout, stderr, *jsonOut, cmdName, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_CONFIG", Message: "--timeout-ms must be positive"})
	}

	mode := client.ReadMode(strings.TrimSpace(*modeStr))
	if *modeStr == "" {
		return emitCLIError(stdout, stderr, *jsonOut, cmdName, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: "--mode cannot be empty"})
	}
	var atPtr, minPtr *uint64
	if setFlags["at-version"] {
		v, err := parseStrictUint64Flag("at_version", *atVerStr)
		if err != nil {
			return emitCLIError(stdout, stderr, *jsonOut, cmdName, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: err.Error()})
		}
		atPtr = &v
	}
	if setFlags["min-version"] {
		v, err := parseStrictUint64Flag("min_version", *minVerStr)
		if err != nil {
			return emitCLIError(stdout, stderr, *jsonOut, cmdName, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: err.Error()})
		}
		minPtr = &v
	}

	_, cl, err := loadClusterAndClient(*cfgPath, *endpointsCSV, *timeoutMS, *timeoutMS)
	if err != nil {
		return emitCLIError(stdout, stderr, *jsonOut, cmdName, err)
	}
	defer func() { _ = cl.Close() }()

	ropts := client.ReadOptions{
		Mode:            mode,
		AtVersion:       atPtr,
		MinVersion:      minPtr,
		Wait:            *waitFlag,
		TargetMember:    *member,
		TargetEndpoint:  *endpoint,
		AllowAnyReplica: *anyReplica,
		Timeout:         time.Duration(*timeoutMS) * time.Millisecond,
	}
	ctx, cancel := context.WithTimeout(context.Background(), ropts.Timeout)
	defer cancel()

	var rr client.ReadResult
	if multi {
		rr, err = cl.GetMany(ctx, keys, ropts)
	} else {
		rr, err = cl.Get(ctx, keys[0], ropts)
	}
	if err != nil {
		return emitCLIError(stdout, stderr, *jsonOut, cmdName, err)
	}

	if *jsonOut {
		items := make([]map[string]any, len(rr.Items))
		for i, it := range rr.Items {
			m := map[string]any{
				"key_b64":           base64.StdEncoding.EncodeToString(it.KeyBytes()),
				"status":            it.Status,
				"found":             it.Found,
				"deleted":           it.Deleted,
				"mutation_version":  strconv.FormatUint(it.MutationVersion, 10),
				"tombstone_version": strconv.FormatUint(it.TombstoneVersion, 10),
			}
			if vb, ok := it.ValueBytes(); ok {
				m["value_b64"] = base64.StdEncoding.EncodeToString(vb)
			}
			items[i] = m
		}
		data := map[string]any{
			"cluster_id":        rr.ClusterID,
			"node_id":           rr.NodeID,
			"endpoint":          rr.Endpoint,
			"requested_mode":    string(rr.RequestedMode),
			"served_mode":       string(rr.ServedMode),
			"stale_allowed":     rr.StaleAllowed,
			"consistency_label": rr.ConsistencyLabel,
			"snapshot_version":  strconv.FormatUint(rr.SnapshotVersion, 10),
			"retention_floor":   strconv.FormatUint(rr.RetentionFloor, 10),
			"items":             items,
		}
		if rr.Barrier != nil {
			data["barrier"] = map[string]any{
				"barrier_index":         strconv.FormatUint(rr.Barrier.BarrierIndex, 10),
				"barrier_term":          strconv.FormatUint(rr.Barrier.BarrierTerm, 10),
				"observed_role_at_auth": rr.Barrier.ObservedRoleAtAuth,
				"observed_term_at_auth": strconv.FormatUint(rr.Barrier.ObservedTermAtAuth, 10),
				"attempt_id":            rr.Barrier.AttemptID,
			}
		}
		return emitCLIJSON(stdout, cliEnvelope{Command: cmdName, Category: "OK", Code: "OK", Data: data}, exitOK)
	}
	fmt.Fprintf(stdout, "mode=%s stale_allowed=%v snapshot_version=%d node=%s items=%d\n",
		rr.ServedMode, rr.StaleAllowed, rr.SnapshotVersion, rr.NodeID, len(rr.Items))
	for i, it := range rr.Items {
		if vb, ok := it.ValueBytes(); ok {
			fmt.Fprintf(stdout, "  [%d] status=%s mut_ver=%d value_b64=%s\n", i, it.Status, it.MutationVersion, base64.StdEncoding.EncodeToString(vb))
		} else {
			fmt.Fprintf(stdout, "  [%d] status=%s tomb_ver=%d\n", i, it.Status, it.TombstoneVersion)
		}
	}
	return exitOK
}

func runTopWrite(cmdName string, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet(cmdName, flag.ContinueOnError)
	fs.SetOutput(stderr)
	cfgPath := fs.String("config", "", "cluster config JSON path")
	endpointsCSV := fs.String("endpoints", "", "optional comma-separated configured client URLs")
	sessionDir := fs.String("session", "", "durable VDBCLI08 client session directory")
	stateless := fs.Bool("stateless", false, "explicit stateless mode (caller owns identity/retry tracking)")
	cidHex := fs.String("client-id", "", "32-hex client_id (stateless mode only)")
	seqStr := fs.String("sequence", "", "positive uint64 sequence (stateless mode only)")
	endpoint := fs.String("endpoint", "", "optional target endpoint URL (stateless mode)")
	cmdFile := fs.String("command", "", "strict transaction JSON file (txn)")
	fileAlias := fs.String("file", "", "alias for --command (txn)")
	keyText := fs.String("key", "", "UTF-8 key (put/delete/add)")
	keyB64 := fs.String("key-b64", "", "canonical base64 key (put/delete/add)")
	valText := fs.String("value", "", "UTF-8 value (put)")
	valB64 := fs.String("value-b64", "", "canonical base64 value (put)")
	deltaStr := fs.String("delta", "", "signed int64 delta (add)")
	src := fs.String("src", "", "source key (transfer)")
	dst := fs.String("dst", "", "destination key (transfer)")
	amountStr := fs.String("amount", "", "positive int64 amount (transfer)")
	totalMS := fs.Int("timeout-ms", 10000, "overall retry deadline ms")
	attemptMS := fs.Int("attempt-timeout-ms", 750, "per-attempt timeout ms")
	maxAttempts := fs.Int("max-attempts", 16, "maximum retry attempts")
	jsonOut := fs.Bool("json", false, "output single JSON document to stdout")
	if err := fs.Parse(args); err != nil {
		return exitUsageValidation
	}
	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { setFlags[f.Name] = true })

	if fs.NArg() != 0 {
		return emitCLIError(stdout, stderr, *jsonOut, cmdName, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: "unexpected positional arguments"})
	}
	if (*sessionDir == "" && !*stateless) || (*sessionDir != "" && *stateless) {
		return emitCLIError(stdout, stderr, *jsonOut, cmdName, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: "specify exactly one of --session <dir> (durable) or --stateless --client-id HEX --sequence N"})
	}
	if *totalMS <= 0 || *attemptMS <= 0 || *maxAttempts <= 0 {
		return emitCLIError(stdout, stderr, *jsonOut, cmdName, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_CONFIG", Message: "timeouts and max-attempts must be positive"})
	}

	// Parse command spec strictly before opening any session directory or network connection.
	buildDraft := func() (client.DraftCommand, client.Command, bool, error) {
		switch cmdName {
		case "txn":
			path := *cmdFile
			if path == "" {
				path = *fileAlias
			} else if *fileAlias != "" {
				return client.DraftCommand{}, client.Command{}, false, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: "specify either --command or --file, not both"}
			}
			if path == "" {
				return client.DraftCommand{}, client.Command{}, false, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: "--command <file> is required"}
			}
			draft, cmd, hasEmbeddedID, err := client.DecodeStrictTxnOrDraftFile(path, !*stateless)
			if err != nil {
				return client.DraftCommand{}, client.Command{}, false, err
			}
			if !hasEmbeddedID {
				return draft, client.Command{}, false, nil
			}
			return client.DraftCommand{}, cmd, true, nil
		case "put":
			kb, err := parseKeyFlags(fs, setFlags, *keyText, *keyB64)
			if err != nil {
				return client.DraftCommand{}, client.Command{}, false, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: err.Error()}
			}
			vb, err := parseValueFlags(setFlags, *valText, *valB64)
			if err != nil {
				return client.DraftCommand{}, client.Command{}, false, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: err.Error()}
			}
			d, err := client.NewCommandBuilder(client.ClientID{}, 0).Put(kb, vb).BuildDraft()
			return d, client.Command{}, false, err
		case "delete":
			kb, err := parseKeyFlags(fs, setFlags, *keyText, *keyB64)
			if err != nil {
				return client.DraftCommand{}, client.Command{}, false, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: err.Error()}
			}
			d, err := client.NewCommandBuilder(client.ClientID{}, 0).Delete(kb).BuildDraft()
			return d, client.Command{}, false, err
		case "add":
			kb, err := parseKeyFlags(fs, setFlags, *keyText, *keyB64)
			if err != nil {
				return client.DraftCommand{}, client.Command{}, false, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: err.Error()}
			}
			if !setFlags["delta"] {
				return client.DraftCommand{}, client.Command{}, false, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: "--delta is required"}
			}
			dv, err := strconv.ParseInt(*deltaStr, 10, 64)
			if err != nil {
				return client.DraftCommand{}, client.Command{}, false, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: "invalid signed int64 --delta"}
			}
			d, err := client.NewCommandBuilder(client.ClientID{}, 0).AddInt64(kb, dv).BuildDraft()
			return d, client.Command{}, false, err
		case "transfer":
			if *src == "" || *dst == "" || !setFlags["amount"] {
				return client.DraftCommand{}, client.Command{}, false, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: "--src, --dst, and positive --amount are required"}
			}
			amt, err := strconv.ParseInt(*amountStr, 10, 64)
			if err != nil || amt <= 0 {
				return client.DraftCommand{}, client.Command{}, false, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: "--amount must be a positive int64"}
			}
			if *src == *dst {
				return client.DraftCommand{}, client.Command{}, false, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: "source and destination keys must differ"}
			}
			d, err := client.NewCommandBuilder(client.ClientID{}, 0).
				AssertIntAtLeast([]byte(*src), amt).
				AddInt64([]byte(*src), -amt).
				AddInt64([]byte(*dst), amt).
				BuildDraft()
			return d, client.Command{}, false, err
		default:
			return client.DraftCommand{}, client.Command{}, false, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: "unknown write command"}
		}
	}

	draft, fileCmd, isFileCmd, berr := buildDraft()
	if berr != nil {
		return emitCLIError(stdout, stderr, *jsonOut, cmdName, berr)
	}

	cfg, cl, err := loadClusterAndClient(*cfgPath, *endpointsCSV, *attemptMS, *totalMS)
	if err != nil {
		return emitCLIError(stdout, stderr, *jsonOut, cmdName, err)
	}
	defer func() { _ = cl.Close() }()

	if *stateless {
		var cmd client.Command
		if isFileCmd {
			if setFlags["client-id"] || setFlags["sequence"] {
				return emitCLIError(stdout, stderr, *jsonOut, cmdName, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: "stateless --command file already embeds client_id and sequence; do not also pass --client-id/--sequence"})
			}
			cmd = fileCmd
		} else {
			if !setFlags["client-id"] || !setFlags["sequence"] {
				return emitCLIError(stdout, stderr, *jsonOut, cmdName, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: "stateless mode requires explicit --client-id HEX and --sequence N (caller owns identity tracking)"})
			}
			cid, cerr := client.ParseClientID(*cidHex)
			if cerr != nil {
				return emitCLIError(stdout, stderr, *jsonOut, cmdName, cerr)
			}
			seq, serr := parseStrictUint64Flag("sequence", *seqStr)
			if serr != nil || seq == 0 {
				return emitCLIError(stdout, stderr, *jsonOut, cmdName, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: "--sequence must be a positive canonical uint64"})
			}
			var buildErr error
			switch cmdName {
			case "put":
				kb, _ := parseKeyFlags(fs, setFlags, *keyText, *keyB64)
				vb, _ := parseValueFlags(setFlags, *valText, *valB64)
				cmd, buildErr = client.NewCommandBuilder(cid, seq).Put(kb, vb).Build()
			case "delete":
				kb, _ := parseKeyFlags(fs, setFlags, *keyText, *keyB64)
				cmd, buildErr = client.NewCommandBuilder(cid, seq).Delete(kb).Build()
			case "add":
				kb, _ := parseKeyFlags(fs, setFlags, *keyText, *keyB64)
				dv, _ := strconv.ParseInt(*deltaStr, 10, 64)
				cmd, buildErr = client.NewCommandBuilder(cid, seq).AddInt64(kb, dv).Build()
			case "transfer":
				amt, _ := strconv.ParseInt(*amountStr, 10, 64)
				cmd, buildErr = client.NewTransferCommand(cid, seq, []byte(*src), []byte(*dst), amt, cfg.Limits)
			}
			if buildErr != nil {
				return emitCLIError(stdout, stderr, *jsonOut, cmdName, buildErr)
			}
		}

		ctx, cancel := context.WithTimeout(context.Background(), time.Duration(*totalMS)*time.Millisecond)
		defer cancel()
		target := *endpoint
		if target == "" {
			if l, ok := cl.DiscoverLeader(ctx); ok {
				target = l.Endpoint
			} else {
				target = cl.Endpoints()[0]
			}
		}
		out := cl.SubmitAttempt(ctx, target, cmd, "")
		return emitStatelessOutcome(stdout, stderr, *jsonOut, cmdName, out)
	}

	// Durable VDBCLI08 session mode.
	if setFlags["client-id"] || setFlags["sequence"] {
		return emitCLIError(stdout, stderr, *jsonOut, cmdName, &client.SDKError{Sentinel: client.ErrValidation, Code: "ERR_INVALID_COMMAND", Message: "do not pass --client-id/--sequence in durable --session mode"})
	}
	sess, err := client.OpenSession(*sessionDir, cfg)
	if err != nil {
		return emitCLIError(stdout, stderr, *jsonOut, cmdName, err)
	}
	defer func() { _ = sess.Close() }()

	pol := client.RetryPolicy{
		TotalTimeout:   time.Duration(*totalMS) * time.Millisecond,
		AttemptTimeout: time.Duration(*attemptMS) * time.Millisecond,
		MaxAttempts:    *maxAttempts,
	}
	ctx, cancel := context.WithTimeout(context.Background(), pol.TotalTimeout)
	defer cancel()

	var rr client.ResumeResult
	if isFileCmd {
		rr, err = sess.Execute(ctx, cl, fileCmd, pol)
	} else if cmdName == "transfer" {
		amt, _ := strconv.ParseInt(*amountStr, 10, 64)
		rr, err = sess.ExecuteTransfer(ctx, cl, []byte(*src), []byte(*dst), amt, pol)
	} else {
		rr, err = sess.ExecuteDraft(ctx, cl, draft, pol)
	}
	if rr.Saved != nil {
		exitCode := exitOK
		cat := "ACCEPTED_OK"
		code := rr.Saved.Code
		if rr.Saved.Status != "ok" {
			exitCode = exitBusinessRejected
			cat = "ACCEPTED_REJECTION"
		}
		data := map[string]any{
			"mode":                 "durable",
			"state":                "RESULT_READY",
			"receipt_durable":      true,
			"decision":             string(rr.FinalOutcome.Decision),
			"node_id":              rr.FinalOutcome.NodeID,
			"client_id":            rr.Saved.ClientID.String(),
			"sequence":             strconv.FormatUint(rr.Saved.Sequence, 10),
			"next_sequence":        strconv.FormatUint(rr.Saved.NextSequence, 10),
			"command_sha256":       rr.Saved.CommandSHA256.String(),
			"result_sha256":        rr.Saved.ResultSHA256,
			"canonical_result_b64": rr.Saved.CanonicalResultB64,
			"code":                 rr.Saved.Code,
			"original_version":     strconv.FormatUint(rr.Saved.OriginalVersion, 10),
			"has_failure":          rr.Saved.HasFailure,
			"failure":              rr.Saved.Failure,
			"effective_changes":    rr.Saved.EffectiveChanges,
			"attempts":             rr.Attempts,
		}
		if rr.FinalOutcome.Result != nil {
			data["carrying_entry_index"] = strconv.FormatUint(rr.FinalOutcome.Result.CarryingEntryIndex, 10)
			data["entry_term"] = strconv.FormatUint(rr.FinalOutcome.Result.EntryTerm, 10)
		}
		if *jsonOut {
			return emitCLIJSON(stdout, cliEnvelope{Command: cmdName, Category: cat, Code: code, Data: data}, exitCode)
		}
		fmt.Fprintf(stdout, "%s decision=%s node=%s client_id=%s seq=%d original_version=%d carrying_index=%v receipt_sha256=%s (RESULT_READY; run session ack-result)\n",
			cat, rr.FinalOutcome.Decision, rr.FinalOutcome.NodeID, rr.Saved.ClientID, rr.Saved.Sequence, rr.Saved.OriginalVersion, data["carrying_entry_index"], rr.Saved.ResultSHA256)
		return exitCode
	}
	return emitCLIError(stdout, stderr, *jsonOut, cmdName, err)
}

func emitStatelessOutcome(stdout, stderr io.Writer, jsonOut bool, cmdName string, out client.TxnOutcome) int {
	exitCode := exitOK
	cat := "ACCEPTED_OK"
	code := "OK"
	switch out.Classification {
	case client.TxnTerminal:
		if out.Decision == client.DecisionIdentityRefused {
			exitCode = exitIdentityRefused
			cat = "IDENTITY_REFUSED"
			if out.Refusal != nil {
				code = out.Refusal.Code
			}
		} else if out.Result != nil {
			code = out.Result.Code
			if out.Result.Status != "ok" {
				exitCode = exitBusinessRejected
				cat = "ACCEPTED_REJECTION"
			}
		}
	case client.TxnNotAdmitted:
		exitCode = exitNotAdmitted
		cat = "NOT_ADMITTED"
		if out.Error != nil {
			code = out.Error.Code
		}
	default:
		exitCode = exitUnknownResume
		cat = "UNKNOWN_RESUME_REQUIRED"
		if out.Error != nil {
			code = out.Error.Code
		}
	}
	if jsonOut {
		return emitCLIJSON(stdout, cliEnvelope{Command: cmdName, Category: cat, Code: code, Data: map[string]any{
			"mode":    "stateless",
			"outcome": out,
		}}, exitCode)
	}
	fmt.Fprintf(stdout, "stateless %s classification=%s decision=%s node=%s client_id=%s seq=%d\n",
		cat, out.Classification, out.Decision, out.NodeID, out.ClientID, out.Sequence)
	return exitCode
}
