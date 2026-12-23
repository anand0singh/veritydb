package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"strings"
	"time"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/readsvc"
	"veritydb/internal/rsmclient"
	"veritydb/pkg/protocol"
)

func runClient(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "usage: verityctl client <status|txn|transfer|read|read-v2> ...")
		return 2
	}
	switch args[0] {
	case "status":
		return runClientStatus(args[1:], stdout, stderr)
	case "txn":
		return runClientTxn(args[1:], stdout, stderr)
	case "transfer":
		return runClientTransfer(args[1:], stdout, stderr)
	case "read":
		return runClientRead(args[1:], stdout, stderr)
	case "read-v2":
		return runClientReadV2(args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "unknown client subcommand %q (want status|txn|transfer|read|read-v2)\n", args[0])
		return 2
	}
}

func runClientStatus(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("client status", flag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "client HTTP URL (e.g. http://127.0.0.1:8101)")
	cfgPath := fs.String("config", "", "optional cluster JSON path to discover leader across configured endpoints")
	timeoutMS := fs.Int("timeout-ms", 3000, "HTTP request timeout ms")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || (*endpoint == "" && *cfgPath == "") {
		fmt.Fprintln(stderr, "usage: verityctl client status (--endpoint <url> | --config <path>) [--timeout-ms N] [--json]")
		return 2
	}

	cl := rsmclient.New(rsmclient.Options{RequestTimeout: time.Duration(*timeoutMS) * time.Millisecond})
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(*timeoutMS)*time.Millisecond)
	defer cancel()

	if *endpoint != "" {
		st, err := cl.Status(ctx, *endpoint)
		if err != nil {
			return writeError(stderr, *jsonOut, 1, err)
		}
		if *jsonOut {
			_ = json.NewEncoder(stdout).Encode(st)
			return 0
		}
		fmt.Fprintf(stdout, "node=%s mode=%s role=%s term=%d commit=%d applied=%d local_read_ready=%v leader_admission_ready=%v\n",
			st.NodeID, st.Mode, st.Role, st.CurrentTerm, st.CommitIndex, st.PublishedAppliedIndex, st.LocalReadReady, st.LeaderAdmissionReady)
		return 0
	}

	cfg, err := config.LoadFile(*cfgPath)
	if err != nil {
		return writeError(stderr, *jsonOut, exitCodeForError(err), err)
	}
	eps := make([]string, len(cfg.Members))
	for i, m := range cfg.Members {
		eps[i] = "http://" + m.ClientAddr
	}
	leader, found := cl.DiscoverAdmissionReadyLeader(ctx, eps)
	if !found {
		return writeError(stderr, *jsonOut, 1, model.NewError(model.ErrNotLeader, model.CategoryLeadership, "cluster",
			"no admission-ready leader observed across configured endpoints"))
	}
	if *jsonOut {
		_ = json.NewEncoder(stdout).Encode(leader)
		return 0
	}
	fmt.Fprintf(stdout, "leader=%s endpoint=%s term=%d commit=%d applied=%d\n",
		leader.NodeID, leader.Endpoint, leader.CurrentTerm, leader.CommitIndex, leader.PublishedAppliedIndex)
	return 0
}

func runClientTxn(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("client txn", flag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "leader HTTP client URL")
	filePath := fs.String("file", "", "path to canonical strict transaction JSON")
	attemptID := fs.String("attempt-id", "", "optional client correlation attempt_id")
	structured := fs.Bool("structured", false, "submit structured protocol_version=1 JSON instead of command_b64")
	timeoutMS := fs.Int("timeout-ms", 10000, "single-attempt deadline ms")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *endpoint == "" || *filePath == "" {
		fmt.Fprintln(stderr, "usage: verityctl client txn --endpoint <url> --file <json-path> [--attempt-id ID] [--structured] [--timeout-ms N] [--json]")
		return 2
	}

	cmd, err := parseStrictTxnJSONFile(*filePath)
	if err != nil {
		return writeError(stderr, *jsonOut, exitCodeForError(err), err)
	}
	return execOneClientTxn(*endpoint, cmd, *attemptID, *structured, *timeoutMS, *jsonOut, stdout, stderr)
}

func runClientTransfer(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("client transfer", flag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "leader HTTP client URL")
	cidHex := fs.String("client-id", "", "non-zero 32-hex client_id")
	seq := fs.Uint64("seq", 0, "positive client sequence")
	src := fs.String("src", "", "source account key")
	dst := fs.String("dst", "", "destination account key")
	amount := fs.Int64("amount", 0, "positive int64 transfer amount")
	attemptID := fs.String("attempt-id", "", "optional attempt correlation ID")
	structured := fs.Bool("structured", false, "submit structured JSON envelope")
	timeoutMS := fs.Int("timeout-ms", 10000, "single-attempt deadline ms")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *endpoint == "" || *cidHex == "" || *seq == 0 || *src == "" || *dst == "" || *amount <= 0 {
		fmt.Fprintln(stderr, "usage: verityctl client transfer --endpoint <url> --client-id HEX --seq N --src KEY --dst KEY --amount N [--attempt-id ID] [--structured] [--timeout-ms N] [--json]")
		return 2
	}
	cid, err := model.ParseClientID(*cidHex)
	if err != nil {
		return writeError(stderr, *jsonOut, 2, err)
	}
	cmd, err := model.NewTransferCommand(cid, model.Sequence(*seq), []byte(*src), []byte(*dst), *amount, model.DefaultLimits())
	if err != nil {
		return writeError(stderr, *jsonOut, 2, err)
	}
	return execOneClientTxn(*endpoint, cmd, *attemptID, *structured, *timeoutMS, *jsonOut, stdout, stderr)
}

func execOneClientTxn(endpoint string, cmd model.UserCommand, attemptID string, structured bool, timeoutMS int, jsonOut bool, stdout, stderr io.Writer) int {
	if timeoutMS <= 0 {
		timeoutMS = 10000
	}
	cl := rsmclient.New(rsmclient.Options{RequestTimeout: time.Duration(timeoutMS) * time.Millisecond})
	defer cl.Close()

	canon, err := model.EncodeUserCommand(cmd, model.DefaultLimits())
	if err != nil {
		return writeError(stderr, jsonOut, 2, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(timeoutMS)*time.Millisecond)
	defer cancel()

	out := cl.SubmitCanonicalBytesOnce(ctx, endpoint, cmd, canon, attemptID, structured)
	if jsonOut {
		if out.Classification == protocol.TxnTerminal {
			_ = json.NewEncoder(stdout).Encode(out)
		} else {
			_ = json.NewEncoder(stderr).Encode(out)
		}
	} else {
		switch out.Classification {
		case protocol.TxnTerminal:
			if out.Decision == "IDENTITY_REFUSED" && out.Refusal != nil {
				fmt.Fprintf(stdout, "TERMINAL decision=IDENTITY_REFUSED code=%s carrying_index=%d term=%d\n",
					out.Refusal.Code, uint64(out.Refusal.CarryingEntryIndex), uint64(out.Refusal.EntryTerm))
			} else if out.Result != nil {
				fmt.Fprintf(stdout, "TERMINAL decision=%s code=%s outcome_version=%d carrying_index=%d term=%d changes=%d\n",
					out.Decision, out.Result.Code, uint64(out.Result.OutcomeVersion), uint64(out.Result.CarryingEntryIndex), uint64(out.Result.EntryTerm),
					out.Result.EffectiveChanges)
			}
		case protocol.TxnNotAdmitted:
			fmt.Fprintf(stderr, "NOT_ADMITTED (%s): %s\n", out.Error.Code, out.Error.Message)
		default:
			fmt.Fprintf(stderr, "UNKNOWN (%s) client_id=%s seq=%d sha256=%s warning=%s\n",
				out.Error.Code, out.ClientID, out.Sequence, out.CommandSHA256, out.RetryWarning)
		}
	}

	if out.Classification == protocol.TxnTerminal {
		if out.Decision == "IDENTITY_REFUSED" {
			return 4
		}
		if out.Result != nil && out.Result.Code == model.ResultOK {
			return 0
		}
		return 3
	}
	if out.Classification == protocol.TxnUnknown {
		return 5
	}
	return 1
}

func runClientRead(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("client read", flag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "HTTP client URL")
	modeStr := fs.String("mode", "", "explicit consistency mode: LOCAL or HISTORICAL")
	version := fs.Uint64("version", 0, "exact snapshot version (required strictly for HISTORICAL)")
	timeoutMS := fs.Int("timeout-ms", 5000, "HTTP read deadline ms")
	jsonOut := fs.Bool("json", false, "output JSON")

	var keysText, keysB64 []string
	fs.Func("key", "UTF-8 key (repeatable)", func(s string) error {
		keysText = append(keysText, s)
		return nil
	})
	fs.Func("key-b64", "canonical base64 key (repeatable)", func(s string) error {
		keysB64 = append(keysB64, s)
		return nil
	})
	if err := fs.Parse(args); err != nil {
		return 2
	}
	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { setFlags[f.Name] = true })

	if fs.NArg() != 0 || *endpoint == "" || *modeStr == "" {
		fmt.Fprintln(stderr, "usage: verityctl client read --endpoint <url> --mode <LOCAL|HISTORICAL> [--version N] (--key S | --key-b64 B)... [--timeout-ms N] [--json]")
		return 2
	}
	var keys [][]byte
	for _, k := range keysText {
		b, err := parseKeyText(k)
		if err != nil {
			return writeError(stderr, *jsonOut, 2, err)
		}
		keys = append(keys, b)
	}
	for _, kb := range keysB64 {
		b, err := parseKeyBase64(kb)
		if err != nil {
			return writeError(stderr, *jsonOut, 2, err)
		}
		keys = append(keys, b)
	}
	if len(keys) == 0 {
		fmt.Fprintln(stderr, "at least one --key or --key-b64 is required")
		return 2
	}

	var verPtr *uint64
	if setFlags["version"] {
		v := *version
		verPtr = &v
	}

	mode := protocol.ReadConsistencyMode(strings.TrimSpace(*modeStr))
	cl := rsmclient.New(rsmclient.Options{RequestTimeout: time.Duration(*timeoutMS) * time.Millisecond})
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(*timeoutMS)*time.Millisecond)
	defer cancel()

	resp, httpCode, err := cl.ReadOnce(ctx, *endpoint, mode, verPtr, keys)
	if err != nil {
		if *jsonOut && resp.Error != nil {
			_ = json.NewEncoder(stderr).Encode(resp)
			return 1
		}
		return writeError(stderr, *jsonOut, 1, err)
	}
	_ = httpCode

	if *jsonOut {
		_ = json.NewEncoder(stdout).Encode(resp)
		return 0
	}
	fmt.Fprintf(stdout, "mode=%s stale_local=%v snapshot_version=%d node=%s items=%d\n",
		resp.Mode, resp.StaleLocalSemantics, uint64(resp.SnapshotVersion), resp.NodeID, len(resp.Items))
	for i, it := range resp.Items {
		val := ""
		if it.ValueB64 != nil {
			raw, _ := base64.StdEncoding.DecodeString(*it.ValueB64)
			val = fmt.Sprintf("%q", string(raw))
		}
		fmt.Fprintf(stdout, "  [%d] status=%s found=%v mut_ver=%d val=%s\n",
			i, it.Status, it.Found, uint64(it.MutationIndex), val)
	}
	return 0
}

func runClientReadV2(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("client read-v2", flag.ContinueOnError)
	fs.SetOutput(stderr)
	endpoint := fs.String("endpoint", "", "single HTTP client URL")
	cfgPath := fs.String("config", "", "optional cluster JSON path for bounded retry across configured endpoints")
	modeStr := fs.String("mode", string(readsvc.ModeLinearizable), "consistency mode: LINEARIZABLE (default), AT_VERSION, or LOCAL")
	atVersion := fs.Uint64("at-version", 0, "exact snapshot version (required for AT_VERSION)")
	minVersion := fs.Uint64("min-version", 0, "minimum version bound (for LINEARIZABLE or LOCAL)")
	waitFlag := fs.Bool("wait", false, "passively wait for at-version or min-version within timeout-ms")
	timeoutMS := fs.Uint64("timeout-ms", protocol.DefaultReadV2TimeoutMS, "total operation deadline ms")
	jsonOut := fs.Bool("json", false, "output JSON")

	var keysText, keysB64 []string
	fs.Func("key", "UTF-8 key (repeatable)", func(s string) error {
		keysText = append(keysText, s)
		return nil
	})
	fs.Func("key-b64", "canonical base64 key (repeatable)", func(s string) error {
		keysB64 = append(keysB64, s)
		return nil
	})
	if err := fs.Parse(args); err != nil {
		return 2
	}
	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { setFlags[f.Name] = true })

	if fs.NArg() != 0 || (*endpoint == "" && *cfgPath == "") {
		fmt.Fprintln(stderr, "usage: verityctl client read-v2 (--endpoint <url> | --config <path>) [--mode LINEARIZABLE|AT_VERSION|LOCAL] [--at-version N | --min-version N] [--wait] (--key S | --key-b64 B)... [--timeout-ms N] [--json]")
		return 2
	}
	var keys [][]byte
	for _, k := range keysText {
		b, err := parseKeyText(k)
		if err != nil {
			return writeError(stderr, *jsonOut, 2, err)
		}
		keys = append(keys, b)
	}
	for _, kb := range keysB64 {
		b, err := parseKeyBase64(kb)
		if err != nil {
			return writeError(stderr, *jsonOut, 2, err)
		}
		keys = append(keys, b)
	}
	if len(keys) == 0 {
		fmt.Fprintln(stderr, "at least one --key or --key-b64 is required")
		return 2
	}

	mode := readsvc.Mode(strings.TrimSpace(*modeStr))
	if !mode.IsValid() {
		return writeError(stderr, *jsonOut, 2, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "mode",
			"unsupported mode %q (want LINEARIZABLE, AT_VERSION, or LOCAL)", *modeStr))
	}
	var atPtr, minPtr *uint64
	if setFlags["at-version"] {
		v := *atVersion
		atPtr = &v
	}
	if setFlags["min-version"] {
		v := *minVersion
		minPtr = &v
	}

	var eps []string
	var clOpts rsmclient.Options
	clOpts.RequestTimeout = time.Duration(*timeoutMS) * time.Millisecond
	if *cfgPath != "" {
		cfg, err := config.LoadFile(*cfgPath)
		if err != nil {
			return writeError(stderr, *jsonOut, exitCodeForError(err), err)
		}
		clOpts.ExpectedClusterID = cfg.ClusterID.String()
		clOpts.EndpointNodeIDs = make(map[string]string, len(cfg.Members))
		for _, m := range cfg.Members {
			u := "http://" + m.ClientAddr
			eps = append(eps, u)
			clOpts.EndpointNodeIDs[u] = m.NodeID
		}
	} else {
		eps = []string{*endpoint}
	}

	cl := rsmclient.New(clOpts)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Duration(*timeoutMS)*time.Millisecond)
	defer cancel()

	var resp protocol.ReadV2Response
	var err error
	if *cfgPath != "" {
		opts := rsmclient.ReadV2Options{
			MinVersion: minPtr,
			Wait:       *waitFlag,
			Timeout:    time.Duration(*timeoutMS) * time.Millisecond,
		}
		switch mode {
		case readsvc.ModeLinearizable:
			resp, err = cl.GetMany(ctx, eps, keys, opts)
		case readsvc.ModeAtVersion:
			if atPtr == nil {
				return writeError(stderr, *jsonOut, 2, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "at-version", "--at-version is required for AT_VERSION"))
			}
			resp, err = cl.GetAtVersion(ctx, eps, *atPtr, keys, opts)
		case readsvc.ModeLocal:
			resp, err = cl.GetLocal(ctx, eps, keys, opts)
		}
	} else {
		resp, _, err = cl.ReadV2Once(ctx, *endpoint, mode, atPtr, minPtr, *waitFlag, *timeoutMS, keys)
	}
	if err != nil {
		if *jsonOut && resp.Error != nil {
			_ = json.NewEncoder(stderr).Encode(resp)
			return 1
		}
		return writeError(stderr, *jsonOut, 1, err)
	}
	if *jsonOut {
		_ = json.NewEncoder(stdout).Encode(resp)
		return 0
	}
	fmt.Fprintf(stdout, "mode=%s stale_allowed=%v snapshot_version=%d node=%s items=%d",
		resp.Mode, resp.StaleAllowed, uint64(resp.SnapshotVersion), resp.NodeID, len(resp.Items))
	if resp.Barrier != nil {
		fmt.Fprintf(stdout, " barrier=%d@term%d", uint64(resp.Barrier.BarrierIndex), uint64(resp.Barrier.BarrierTerm))
	}
	fmt.Fprintln(stdout)
	for i, it := range resp.Items {
		val := ""
		if it.Value != nil {
			raw, _ := base64.StdEncoding.DecodeString(*it.Value)
			val = fmt.Sprintf("%q", string(raw))
		}
		fmt.Fprintf(stdout, "  [%d] status=%s found=%v mut_ver=%d tomb_ver=%d val=%s\n",
			i, it.Status, it.Found, uint64(it.MutationVersion), uint64(it.TombstoneVersion), val)
	}
	return 0
}
