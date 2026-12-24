// Command verityctl is the VerityDB human and automation CLI client.
// Wraps the public pkg/client SDK for durable session transactions, explicit stateless
// submissions, consistent reads (LINEARIZABLE default, AT_VERSION, LOCAL), cluster status,
// and config validation, alongside legacy local single-node WAL and model inspection commands.
package main

import (
	"bytes"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/internal/storage/journal"
	"veritydb/internal/storage/mvcc"
	"veritydb/pkg/protocol"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printUsage(stderr)
		return 2
	}
	switch args[0] {
	case "-h", "--help", "help":
		printUsage(stdout)
		return 0
	case "version":
		return runVersion(args[1:], stdout, stderr)
	case "capabilities":
		return runCapabilities(args[1:], stdout, stderr)
	case "model":
		return runModel(args[1:], stdout, stderr)
	case "local":
		return runLocal(args[1:], stdout, stderr)
	case "client":
		return runClient(args[1:], stdout, stderr)
	case "session":
		return runSession(args[1:], stdout, stderr)
	case "validate-config":
		return runValidateConfig(args[1:], stdout, stderr)
	case "status":
		return runTopStatus(args[1:], stdout, stderr)
	case "get":
		return runTopRead("get", false, args[1:], stdout, stderr)
	case "get-many":
		return runTopRead("get-many", true, args[1:], stdout, stderr)
	case "txn", "put", "delete", "add", "transfer":
		return runTopWrite(args[0], args[1:], stdout, stderr)
	case "init-session":
		return runSession(append([]string{"init"}, args[1:]...), stdout, stderr)
	case "resume":
		return runSession(append([]string{"resume"}, args[1:]...), stdout, stderr)
	default:
		fmt.Fprintf(stderr, "unknown command %q\n", args[0])
		printUsage(stderr)
		return 2
	}
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, `verityctl (VerityDB Single-Node Local Transactional KV Store & Diagnostic CLI)

Note: Local "snapshots" / read views are in-memory immutable boundaries over local.wal
only; they are NOT durable recovery snapshots, compaction checkpoints, or distributed
linearizable cluster reads. Local mode validates/persists (client_id, sequence) in WAL
frames but does NOT deduplicate repeated submissions (Phase 08).

Supported commands:
  version [--json]
  capabilities [--json]
  model inspect (--hex <h> | --hex-file <f>) [--json]
  local init --dir <path> [--format-version 1|2] [--max-key-bytes N] [--max-value-bytes N] [--json]
  local put --dir <path> (--key S | --key-b64 B) (--value S | --value-b64 B) [--json]
  local get --dir <path> (--key S | --key-b64 B) [--at-version N] [--json]
  local get-many --dir <path> (((--key S | --key-b64 B)...) | --keys-json JSON) [--at-version N] [--json]
  local delete --dir <path> (--key S | --key-b64 B) [--json]
  local txn --dir <path> --file <json-path> [--json]
  local upgrade --dir <path> [--expected-id HEX] [--json]
  local status --dir <path> [--json]
  local verify --dir <path> [--expected-id HEX] [--json]
  local export --dir <path> [--history] [--at-version N] [--max-export-bytes N] [--out FILE] [--json]
  client status (--endpoint <url> | --config <path>) [--json]
  client txn --endpoint <url> --file <json-path> [--attempt-id ID] [--structured] [--json]
  client transfer --endpoint <url> --client-id HEX --seq N --src KEY --dst KEY --amount N [--json]
  client read --endpoint <url> --mode <LOCAL|HISTORICAL> [--version N] (--key S | --key-b64 B)... [--json]
  session init --dir <path> --config <path> [--json]
  session status --dir <path> --config <path> [--json]
  session begin --dir <path> --config <path> (--file|--command <json> | --src K --dst K --amount N) [--resume] [--json]
  session resume --dir <path> --config <path> [--endpoints u1,u2,...] [--total-timeout-ms N] [--attempt-timeout-ms N] [--max-attempts N] [--json]
  session result --dir <path> --config <path> [--json]
  session ack-result --dir <path> --config <path> [--seq N] [--result-sha256|--receipt HEX] [--json]
  validate-config --file <path> [--json]
  status --config <path> [--endpoint <url> | --endpoints u1,u2,u3] [--json]
  get --config <path> (--key S | --key-b64 B | KEY) [--mode LINEARIZABLE|AT_VERSION|LOCAL] [--at-version N | --min-version N] [--wait] [--json]
  get-many --config <path> (--key S | --key-b64 B)... [--mode ...] [--json]
  txn|put|delete|add|transfer --config <path> (--session <dir> | --stateless --client-id HEX --sequence N) [flags] [--json]

Exit codes (distributed SDK / durable session commands):
  0 OK   2 usage/validation   3 accepted rejection   4 identity refusal
  5 nonadmission/read unavailable   6 UNKNOWN (resume required)
  7 local durable I/O / lock / receipt persist failed   8 protocol/config incompatible   9 other`)
}

func hasJSONFlag(args []string) bool {
	for _, a := range args {
		if a == "--json" || a == "-json" {
			return true
		}
	}
	return false
}

func runVersion(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("version", flag.ContinueOnError)
	fs.SetOutput(stderr)
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintln(stderr, "unexpected positional arguments")
		return 2
	}
	if *jsonOut {
		if err := json.NewEncoder(stdout).Encode(map[string]string{
			"component": "verityctl",
			"version":   protocol.BuildVersion,
			"phase":     protocol.PhaseIdentifier,
		}); err != nil {
			return writeError(stderr, *jsonOut, 1, err)
		}
		return 0
	}
	if _, err := fmt.Fprintf(stdout, "verityctl %s (%s)\n", protocol.BuildVersion, protocol.PhaseIdentifier); err != nil {
		return writeError(stderr, false, 1, err)
	}
	return 0
}

func runCapabilities(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("capabilities", flag.ContinueOnError)
	fs.SetOutput(stderr)
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 {
		fmt.Fprintln(stderr, "unexpected positional arguments")
		return 2
	}
	caps := protocol.Capabilities{
		Component: "verityctl",
		Phase:     protocol.PhaseIdentifier,
		Version:   protocol.BuildVersion,
		SupportedCommands: []string{
			"version",
			"capabilities",
			"validate-config",
			"status",
			"get (LINEARIZABLE default | AT_VERSION | LOCAL)",
			"get-many (LINEARIZABLE default | AT_VERSION | LOCAL)",
			"txn (durable --session or explicit --stateless)",
			"put (durable --session or explicit --stateless)",
			"delete (durable --session or explicit --stateless)",
			"add (durable --session or explicit --stateless)",
			"transfer (durable --session or explicit --stateless)",
			"model inspect",
			"local init",
			"local put",
			"local get",
			"local get --at-version",
			"local get-many",
			"local delete",
			"local txn (single-node atomic multi-key)",
			"local upgrade (v1 to v2)",
			"local status",
			"local verify",
			"local export",
			"local export --history",
			"client status (one-attempt)",
			"client txn (one-attempt, non-retrying)",
			"client transfer (one-attempt, non-retrying)",
			"client read (LOCAL | HISTORICAL)",
			"client read-v2 (LINEARIZABLE default | AT_VERSION | LOCAL)",
			"session init",
			"session status",
			"session begin",
			"session resume (bounded retry-safe)",
			"session result (local saved outcome)",
			"session ack-result (explicit receipt)",
		},
		UnsupportedCapabilities: []string{
			"expanded-observability-and-fault-controls (Phase 13)",
			"stress-campaign-and-release-freeze (Phase 14-15)",
		},
	}
	if *jsonOut {
		if err := json.NewEncoder(stdout).Encode(caps); err != nil {
			return writeError(stderr, *jsonOut, 1, err)
		}
		return 0
	}
	if _, err := fmt.Fprintf(stdout, "component: %s\nphase: %s\nversion: %s\nsupported: %v\nunsupported: %v\n",
		caps.Component, caps.Phase, caps.Version, caps.SupportedCommands, caps.UnsupportedCapabilities); err != nil {
		return writeError(stderr, false, 1, err)
	}
	return 0
}

func runModel(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 || args[0] != "inspect" {
		fmt.Fprintln(stderr, "usage: verityctl model inspect (--hex <h> | --hex-file <f>) [--json]")
		return 2
	}
	fs := flag.NewFlagSet("model inspect", flag.ContinueOnError)
	fs.SetOutput(stderr)
	hexStr := fs.String("hex", "", "hex-encoded VDBC command bytes")
	hexFile := fs.String("hex-file", "", "path to file containing hex-encoded VDBC command bytes")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	if fs.NArg() != 0 || (*hexStr == "" && *hexFile == "") || (*hexStr != "" && *hexFile != "") {
		fmt.Fprintln(stderr, "usage: verityctl model inspect (--hex <h> | --hex-file <f>) [--json]")
		return 2
	}

	rawHex := *hexStr
	limits := model.DefaultLimits()
	if *hexFile != "" {
		f, err := os.Open(*hexFile)
		if err != nil {
			return writeError(stderr, *jsonOut, 1, model.WrapError(model.ErrIO, model.CategoryStorage, "hex_file", "failed opening hex fixture", err))
		}
		defer f.Close()
		maxHexBytes := int64(limits.MaxCommandBytes)*2 + 4096
		b, err := io.ReadAll(io.LimitReader(f, maxHexBytes+1))
		if err != nil {
			return writeError(stderr, *jsonOut, 1, model.WrapError(model.ErrIO, model.CategoryStorage, "hex_file", "failed reading hex fixture", err))
		}
		if int64(len(b)) > maxHexBytes {
			return writeError(stderr, *jsonOut, 2, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "hex_file", "hex fixture file exceeds maximum command length"))
		}
		rawHex = string(b)
	}
	rawHex = strings.TrimSpace(rawHex)
	if len(rawHex) > limits.MaxCommandBytes*2 {
		return writeError(stderr, *jsonOut, 2, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "hex", "hex payload exceeds maximum command length"))
	}
	rawBytes, err := hex.DecodeString(rawHex)
	if err != nil {
		return writeError(stderr, *jsonOut, 2, model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "hex", "invalid hex encoding", err))
	}

	cmd, err := model.DecodeUserCommand(rawBytes, limits)
	if err != nil {
		return writeError(stderr, *jsonOut, 2, err)
	}
	fp, err := model.CommandFingerprint(cmd, limits)
	if err != nil {
		return writeError(stderr, *jsonOut, 2, err)
	}

	if *jsonOut {
		if err := json.NewEncoder(stdout).Encode(map[string]any{
			"status":           "valid_structural_command",
			"protocol_version": model.ProtocolVersion1,
			"client_id":        cmd.ClientID.String(),
			"sequence":         strconv.FormatUint(uint64(cmd.Sequence), 10),
			"assertion_count":  len(cmd.Assertions),
			"mutation_count":   len(cmd.Mutations),
			"byte_length":      len(rawBytes),
			"sha256":           fp.String(),
		}); err != nil {
			return writeError(stderr, *jsonOut, 1, err)
		}
		return 0
	}
	if _, err := fmt.Fprintf(stdout, "valid VDBC v1 user command: client=%s seq=%d assertions=%d mutations=%d bytes=%d sha256=%s\n",
		cmd.ClientID.String(), cmd.Sequence, len(cmd.Assertions), len(cmd.Mutations), len(rawBytes), fp.String()); err != nil {
		return writeError(stderr, false, 1, err)
	}
	return 0
}

func runLocal(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		printLocalUsage(stderr)
		return 2
	}
	switch args[0] {
	case "init":
		return runLocalInit(args[1:], stdout, stderr)
	case "put":
		return runLocalPut(args[1:], stdout, stderr)
	case "get":
		return runLocalGet(args[1:], stdout, stderr)
	case "get-many":
		return runLocalGetMany(args[1:], stdout, stderr)
	case "delete":
		return runLocalDelete(args[1:], stdout, stderr)
	case "txn":
		return runLocalTxn(args[1:], stdout, stderr)
	case "upgrade":
		return runLocalUpgrade(args[1:], stdout, stderr)
	case "status":
		return runLocalStatus(args[1:], stdout, stderr)
	case "verify":
		return runLocalVerify(args[1:], stdout, stderr)
	case "export":
		return runLocalExport(args[1:], stdout, stderr)
	default:
		fmt.Fprintf(stderr, "unknown local subcommand %q\n", args[0])
		printLocalUsage(stderr)
		return 2
	}
}

func printLocalUsage(w io.Writer) {
	fmt.Fprintln(w, `usage: verityctl local <init|put|get|get-many|delete|txn|upgrade|status|verify|export> [flags]`)
}

func exitCodeForError(err error) int {
	code, ok := model.ErrorCodeOf(err)
	if !ok {
		return 1
	}
	switch code {
	case model.ErrInvalidCommand, model.ErrInvalidConfig, model.ErrLimitExceeded, model.ErrUnsupportedVersion:
		return 2
	default:
		return 1
	}
}

func parseStrictUint64Flag(field, raw string) (uint64, error) {
	if len(raw) == 0 {
		return 0, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, field, "version must not be empty")
	}
	if len(raw) > 1 && raw[0] == '0' {
		return 0, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, field,
			"leading zeros are not canonical in unsigned integer %q", raw)
	}
	for i := 0; i < len(raw); i++ {
		if raw[i] < '0' || raw[i] > '9' {
			return 0, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, field,
				"invalid unsigned 64-bit integer %q", raw)
		}
	}
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, field, "version exceeds uint64 range", err)
	}
	return v, nil
}

func parseKeyText(keyText string) ([]byte, error) {
	if len(keyText) == 0 {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "key", "key must not be empty")
	}
	if len(keyText) > model.HardMaxKeyBytes {
		return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "key",
			"key length %d exceeds hard limit %d", len(keyText), model.HardMaxKeyBytes)
	}
	return []byte(keyText), nil
}

func decodeCanonicalBase64(field, raw string, maxDecoded int, noun string) ([]byte, error) {
	if strings.ContainsAny(raw, "\r\n") {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, field,
			"canonical base64 "+noun+" must not contain CR/LF newlines")
	}
	maxB64 := base64.StdEncoding.Strict().EncodedLen(maxDecoded)
	if len(raw) > maxB64 {
		return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, field,
			"base64 "+noun+" length %d exceeds hard limit %d", len(raw), maxB64)
	}
	b, err := base64.StdEncoding.Strict().DecodeString(raw)
	if err != nil {
		return nil, model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, field,
			"invalid canonical base64 "+noun, err)
	}
	if len(b) > maxDecoded {
		return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, field,
			"decoded "+noun+" length %d exceeds hard limit %d", len(b), maxDecoded)
	}
	return b, nil
}

func parseKeyBase64(keyB64 string) ([]byte, error) {
	b, err := decodeCanonicalBase64("key_b64", keyB64, model.HardMaxKeyBytes, "key")
	if err != nil {
		return nil, err
	}
	if len(b) == 0 {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "key", "decoded key must not be empty")
	}
	return b, nil
}

func parseKeyFlags(fs *flag.FlagSet, setFlags map[string]bool, keyText, keyB64 string) ([]byte, error) {
	hasText := setFlags["key"]
	hasB64 := setFlags["key-b64"]
	if hasText && hasB64 {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "key", "specify either --key or --key-b64, not both")
	}
	if !hasText && !hasB64 {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "key", "missing required --key or --key-b64")
	}
	if hasText {
		return parseKeyText(keyText)
	}
	return parseKeyBase64(keyB64)
}

func parseValueFlags(setFlags map[string]bool, valText, valB64 string) ([]byte, error) {
	hasText := setFlags["value"]
	hasB64 := setFlags["value-b64"]
	if hasText && hasB64 {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "value", "specify either --value or --value-b64, not both")
	}
	if !hasText && !hasB64 {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "value", "missing required --value or --value-b64")
	}
	if hasText {
		if len(valText) > model.HardMaxValueBytes {
			return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "value",
				"value length %d exceeds hard limit %d", len(valText), model.HardMaxValueBytes)
		}
		return []byte(valText), nil
	}
	return decodeCanonicalBase64("value_b64", valB64, model.HardMaxValueBytes, "value")
}

type orderedKeyArg struct {
	isB64 bool
	raw   string
}

type orderedKeyFlag struct {
	isB64 bool
	dst   *[]orderedKeyArg
}

func (f orderedKeyFlag) String() string { return "" }

func (f orderedKeyFlag) Set(val string) error {
	*f.dst = append(*f.dst, orderedKeyArg{isB64: f.isB64, raw: val})
	return nil
}

func parseBatchKeysJSON(raw string) ([][]byte, error) {
	maxB64 := base64.StdEncoding.Strict().EncodedLen(model.HardMaxKeyBytes)
	maxJSONBytes := model.HardMaxReadBatchKeys*(maxB64+32) + 1024
	if len(raw) > maxJSONBytes {
		return nil, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "keys_json",
			"keys-json input exceeds maximum bounded length")
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	var elems []json.RawMessage
	if err := dec.Decode(&elems); err != nil {
		return nil, model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "keys_json",
			"invalid --keys-json array", err)
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "keys_json",
			"unexpected trailing JSON after keys array")
	}
	if len(elems) == 0 {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "keys_json",
			"keys array must not be empty or null")
	}
	if len(elems) > model.HardMaxReadBatchKeys {
		return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "keys_json",
			"batch key count %d exceeds hard limit %d", len(elems), model.HardMaxReadBatchKeys)
	}

	out := make([][]byte, len(elems))
	for i, elem := range elems {
		trimmed := bytes.TrimSpace(elem)
		if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
			return nil, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "keys_json",
				"element %d must not be null", i)
		}
		if trimmed[0] == '"' {
			var s string
			if err := json.Unmarshal(trimmed, &s); err != nil {
				return nil, model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "keys_json", "invalid key string element", err)
			}
			k, err := parseKeyText(s)
			if err != nil {
				return nil, err
			}
			out[i] = k
			continue
		}
		if trimmed[0] == '{' {
			var obj struct {
				Key    *string `json:"key"`
				KeyB64 *string `json:"key_b64"`
			}
			if err := config.DecodeStrictJSONObject(trimmed, &obj, model.ErrInvalidCommand, model.CategoryValidation); err != nil {
				return nil, model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "keys_json",
					"invalid strict object in keys array (expected {\"key\":...} or {\"key_b64\":...})", err)
			}
			if (obj.Key == nil && obj.KeyB64 == nil) || (obj.Key != nil && obj.KeyB64 != nil) {
				return nil, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "keys_json",
					"element %d must specify exactly one of \"key\" or \"key_b64\"", i)
			}
			if obj.Key != nil {
				k, err := parseKeyText(*obj.Key)
				if err != nil {
					return nil, err
				}
				out[i] = k
			} else {
				k, err := parseKeyBase64(*obj.KeyB64)
				if err != nil {
					return nil, err
				}
				out[i] = k
			}
			continue
		}
		return nil, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "keys_json",
			"element %d must be a string or {\"key\"|\"key_b64\"} object", i)
	}
	return out, nil
}

func runLocalInit(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("local init", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", "", "target store directory")
	fmtVer := fs.Uint("format-version", uint(journal.FormatVersion2), "journal format version (1 or 2)")
	maxKey := fs.Int("max-key-bytes", model.DefaultMaxKeyBytes, "persisted max key bytes")
	maxVal := fs.Int("max-value-bytes", model.DefaultMaxValueBytes, "persisted max value bytes")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *dir == "" {
		fmt.Fprintln(stderr, "usage: verityctl local init --dir <path> [--format-version 1|2] [--max-key-bytes N] [--max-value-bytes N] [--json]")
		return 2
	}
	if *fmtVer != uint(journal.FormatVersion1) && *fmtVer != uint(journal.FormatVersion2) {
		return writeError(stderr, *jsonOut, 2, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "format_version",
			"unsupported journal format version %d (must be 1 or 2)", *fmtVer))
	}

	limits := model.DefaultLimits()
	limits.MaxKeyBytes = *maxKey
	limits.MaxValueBytes = *maxVal
	if err := limits.Validate(); err != nil {
		return writeError(stderr, *jsonOut, 2, err)
	}

	s, err := storage.CreateLocal(*dir, storage.LocalOptions{
		FormatVersion: uint16(*fmtVer),
		Limits:        &limits,
	})
	if err != nil {
		return writeError(stderr, *jsonOut, exitCodeForError(err), err)
	}
	st := s.Status()
	if cerr := s.Close(); cerr != nil {
		return writeError(stderr, *jsonOut, 1, cerr)
	}

	if *jsonOut {
		payload := map[string]any{
			"status":                "initialized",
			"authority":             "local_single_node_wal",
			"format_version":        st.FormatVersion,
			"supports_transactions": st.SupportsTransactions,
			"store_id":              st.StoreID.String(),
			"applied_index":         strconv.FormatUint(st.AppliedIndex, 10),
			"retention_floor":       strconv.FormatUint(st.RetentionFloor, 10),
			"max_key_bytes":         st.MaxKeyBytes,
			"max_value_bytes":       st.MaxValueBytes,
		}
		if st.SupportsTransactions {
			payload["transaction_limit"] = st.TransactionLimit
			payload["max_assertions"] = st.MaxAssertions
			payload["max_mutations"] = st.MaxMutations
		}
		if err := json.NewEncoder(stdout).Encode(payload); err != nil {
			return writeError(stderr, *jsonOut, 1, err)
		}
		return 0
	}
	if _, err := fmt.Fprintf(stdout, "initialized local store: store_id=%s format_version=%d supports_transactions=%v applied_index=%d\n",
		st.StoreID.String(), st.FormatVersion, st.SupportsTransactions, st.AppliedIndex); err != nil {
		return writeError(stderr, false, 1, err)
	}
	return 0
}

func runLocalPut(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("local put", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", "", "store directory")
	keyText := fs.String("key", "", "UTF-8 key")
	keyB64 := fs.String("key-b64", "", "base64 key")
	valText := fs.String("value", "", "UTF-8 value")
	valB64 := fs.String("value-b64", "", "base64 value")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *dir == "" {
		fmt.Fprintln(stderr, "usage: verityctl local put --dir <path> (--key S | --key-b64 B) (--value S | --value-b64 B) [--json]")
		return 2
	}
	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { setFlags[f.Name] = true })

	keyBytes, err := parseKeyFlags(fs, setFlags, *keyText, *keyB64)
	if err != nil {
		return writeError(stderr, *jsonOut, exitCodeForError(err), err)
	}
	valBytes, err := parseValueFlags(setFlags, *valText, *valB64)
	if err != nil {
		return writeError(stderr, *jsonOut, exitCodeForError(err), err)
	}

	s, _, err := storage.OpenLocal(*dir, storage.LocalOptions{})
	if err != nil {
		return writeError(stderr, *jsonOut, exitCodeForError(err), err)
	}
	res, werr := s.Put(keyBytes, valBytes)
	if werr != nil {
		_ = s.Close()
		return writeError(stderr, *jsonOut, exitCodeForError(werr), werr)
	}
	if cerr := s.Close(); cerr != nil {
		return writeError(stderr, *jsonOut, 1, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "close",
			fmt.Sprintf("close failed after write index %d (mutation may have persisted)", res.Index), cerr))
	}

	if *jsonOut {
		if err := json.NewEncoder(stdout).Encode(map[string]any{
			"status":    "ok",
			"authority": "local_single_node_wal",
			"kind":      res.Kind.String(),
			"index":     strconv.FormatUint(res.Index, 10),
		}); err != nil {
			return writeError(stderr, *jsonOut, 1, err)
		}
		return 0
	}
	if _, err := fmt.Fprintf(stdout, "OK kind=%s index=%d\n", res.Kind.String(), res.Index); err != nil {
		return writeError(stderr, false, 1, err)
	}
	return 0
}

func runLocalDelete(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("local delete", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", "", "store directory")
	keyText := fs.String("key", "", "UTF-8 key")
	keyB64 := fs.String("key-b64", "", "base64 key")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *dir == "" {
		fmt.Fprintln(stderr, "usage: verityctl local delete --dir <path> (--key S | --key-b64 B) [--json]")
		return 2
	}
	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { setFlags[f.Name] = true })

	keyBytes, err := parseKeyFlags(fs, setFlags, *keyText, *keyB64)
	if err != nil {
		return writeError(stderr, *jsonOut, exitCodeForError(err), err)
	}

	s, _, err := storage.OpenLocal(*dir, storage.LocalOptions{})
	if err != nil {
		return writeError(stderr, *jsonOut, exitCodeForError(err), err)
	}
	res, werr := s.Delete(keyBytes)
	if werr != nil {
		_ = s.Close()
		return writeError(stderr, *jsonOut, exitCodeForError(werr), werr)
	}
	if cerr := s.Close(); cerr != nil {
		return writeError(stderr, *jsonOut, 1, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "close",
			fmt.Sprintf("close failed after delete index %d (mutation may have persisted)", res.Index), cerr))
	}

	if *jsonOut {
		if err := json.NewEncoder(stdout).Encode(map[string]any{
			"status":    "ok",
			"authority": "local_single_node_wal",
			"kind":      res.Kind.String(),
			"index":     strconv.FormatUint(res.Index, 10),
		}); err != nil {
			return writeError(stderr, *jsonOut, 1, err)
		}
		return 0
	}
	if _, err := fmt.Fprintf(stdout, "OK kind=%s index=%d\n", res.Kind.String(), res.Index); err != nil {
		return writeError(stderr, false, 1, err)
	}
	return 0
}

func formatVersionedItemJSON(it storage.VersionedItem, boundary uint64, keyBytes []byte) map[string]any {
	m := map[string]any{
		"snapshot_version": strconv.FormatUint(boundary, 10),
		"status":           string(it.Status),
		"found":            it.Found,
		"deleted":          it.Deleted,
	}
	if keyBytes != nil {
		m["key_b64"] = base64.StdEncoding.EncodeToString(keyBytes)
	}
	if it.Found {
		m["value_b64"] = base64.StdEncoding.EncodeToString(it.Value)
		m["mutation_index"] = strconv.FormatUint(it.MutationIndex, 10)
	}
	if it.Deleted {
		m["tombstone_version"] = strconv.FormatUint(it.TombstoneVersion, 10)
	}
	return m
}

func runLocalGet(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("local get", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", "", "store directory")
	keyText := fs.String("key", "", "UTF-8 key")
	keyB64 := fs.String("key-b64", "", "base64 key")
	atVerStr := fs.String("at-version", "", "optional exact historical boundary uint64 (default latest)")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *dir == "" {
		fmt.Fprintln(stderr, "usage: verityctl local get --dir <path> (--key S | --key-b64 B) [--at-version N] [--json]")
		return 2
	}
	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { setFlags[f.Name] = true })

	keyBytes, err := parseKeyFlags(fs, setFlags, *keyText, *keyB64)
	if err != nil {
		return writeError(stderr, *jsonOut, exitCodeForError(err), err)
	}
	hasAtVer := setFlags["at-version"]
	var atVer uint64
	if hasAtVer {
		atVer, err = parseStrictUint64Flag("at_version", *atVerStr)
		if err != nil {
			return writeError(stderr, *jsonOut, 2, err)
		}
	}

	s, _, err := storage.OpenLocal(*dir, storage.LocalOptions{})
	if err != nil {
		return writeError(stderr, *jsonOut, exitCodeForError(err), err)
	}
	var vr storage.VersionedRead
	var gerr error
	if hasAtVer {
		vr, gerr = s.GetAt(keyBytes, atVer)
	} else {
		vr, gerr = s.GetLatest(keyBytes)
	}
	cerr := s.Close()
	if gerr != nil {
		return writeError(stderr, *jsonOut, exitCodeForError(gerr), gerr)
	}
	if cerr != nil {
		return writeError(stderr, *jsonOut, 1, cerr)
	}

	if *jsonOut {
		payload := formatVersionedItemJSON(vr.Item, vr.Version, nil)
		payload["authority"] = "local_single_node_wal"
		payload["index"] = strconv.FormatUint(vr.Version, 10)
		if err := json.NewEncoder(stdout).Encode(payload); err != nil {
			return writeError(stderr, *jsonOut, 1, err)
		}
		return 0
	}
	if vr.Item.Found {
		if _, err := fmt.Fprintf(stdout, "FOUND snapshot_version=%d mutation_index=%d value_b64=%s\n",
			vr.Version, vr.Item.MutationIndex, base64.StdEncoding.EncodeToString(vr.Item.Value)); err != nil {
			return writeError(stderr, false, 1, err)
		}
		return 0
	}
	if vr.Item.Deleted {
		if _, err := fmt.Fprintf(stdout, "DELETED snapshot_version=%d tombstone_version=%d\n",
			vr.Version, vr.Item.TombstoneVersion); err != nil {
			return writeError(stderr, false, 1, err)
		}
		return 0
	}
	if _, err := fmt.Fprintf(stdout, "NOT_FOUND snapshot_version=%d status=NEVER_MUTATED\n", vr.Version); err != nil {
		return writeError(stderr, false, 1, err)
	}
	return 0
}

func runLocalGetMany(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("local get-many", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", "", "store directory")
	var orderedArgs []orderedKeyArg
	fs.Var(orderedKeyFlag{isB64: false, dst: &orderedArgs}, "key", "UTF-8 key (repeatable, preserves order)")
	fs.Var(orderedKeyFlag{isB64: true, dst: &orderedArgs}, "key-b64", "base64 key (repeatable, preserves order)")
	keysJSON := fs.String("keys-json", "", "JSON array of UTF-8 strings or {\"key\"} / {\"key_b64\"} objects")
	atVerStr := fs.String("at-version", "", "optional exact historical boundary uint64 (default latest)")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *dir == "" {
		fmt.Fprintln(stderr, "usage: verityctl local get-many --dir <path> (((--key S | --key-b64 B)...) | --keys-json JSON) [--at-version N] [--json]")
		return 2
	}
	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { setFlags[f.Name] = true })

	hasRepeatable := len(orderedArgs) > 0
	hasKeysJSON := setFlags["keys-json"]
	if hasRepeatable && hasKeysJSON {
		return writeError(stderr, *jsonOut, 2, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "keys",
			"specify either repeatable --key/--key-b64 or --keys-json, not both"))
	}
	if !hasRepeatable && !hasKeysJSON {
		return writeError(stderr, *jsonOut, 2, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "keys",
			"missing required --key, --key-b64, or --keys-json"))
	}

	var keys [][]byte
	if hasKeysJSON {
		var perr error
		keys, perr = parseBatchKeysJSON(*keysJSON)
		if perr != nil {
			return writeError(stderr, *jsonOut, exitCodeForError(perr), perr)
		}
	} else {
		if len(orderedArgs) > model.HardMaxReadBatchKeys {
			return writeError(stderr, *jsonOut, 2, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "keys",
				"batch key count %d exceeds hard limit %d", len(orderedArgs), model.HardMaxReadBatchKeys))
		}
		keys = make([][]byte, len(orderedArgs))
		for i, a := range orderedArgs {
			var kb []byte
			var kerr error
			if a.isB64 {
				kb, kerr = parseKeyBase64(a.raw)
			} else {
				kb, kerr = parseKeyText(a.raw)
			}
			if kerr != nil {
				return writeError(stderr, *jsonOut, exitCodeForError(kerr), kerr)
			}
			keys[i] = kb
		}
	}

	hasAtVer := setFlags["at-version"]
	var atVer uint64
	if hasAtVer {
		var verr error
		atVer, verr = parseStrictUint64Flag("at_version", *atVerStr)
		if verr != nil {
			return writeError(stderr, *jsonOut, 2, verr)
		}
	}

	s, _, err := storage.OpenLocal(*dir, storage.LocalOptions{})
	if err != nil {
		return writeError(stderr, *jsonOut, exitCodeForError(err), err)
	}
	var br storage.BatchRead
	var gerr error
	if hasAtVer {
		br, gerr = s.GetManyAt(keys, atVer)
	} else {
		br, gerr = s.GetManyLatest(keys)
	}
	cerr := s.Close()
	if gerr != nil {
		return writeError(stderr, *jsonOut, exitCodeForError(gerr), gerr)
	}
	if cerr != nil {
		return writeError(stderr, *jsonOut, 1, cerr)
	}

	if *jsonOut {
		itemsJSON := make([]map[string]any, len(br.Items))
		for i, it := range br.Items {
			itemsJSON[i] = formatVersionedItemJSON(it, br.Version, keys[i])
		}
		if err := json.NewEncoder(stdout).Encode(map[string]any{
			"authority":             "local_single_node_wal",
			"snapshot_version":      strconv.FormatUint(br.Version, 10),
			"index":                 strconv.FormatUint(br.Version, 10),
			"not_recovery_snapshot": true,
			"count":                 len(br.Items),
			"items":                 itemsJSON,
		}); err != nil {
			return writeError(stderr, *jsonOut, 1, err)
		}
		return 0
	}

	if _, err := fmt.Fprintf(stdout, "GET_MANY snapshot_version=%d count=%d\n", br.Version, len(br.Items)); err != nil {
		return writeError(stderr, false, 1, err)
	}
	for i, it := range br.Items {
		kB64 := base64.StdEncoding.EncodeToString(keys[i])
		if it.Found {
			if _, err := fmt.Fprintf(stdout, "  [%d] key_b64=%s FOUND mutation_index=%d value_b64=%s\n",
				i, kB64, it.MutationIndex, base64.StdEncoding.EncodeToString(it.Value)); err != nil {
				return writeError(stderr, false, 1, err)
			}
		} else if it.Deleted {
			if _, err := fmt.Fprintf(stdout, "  [%d] key_b64=%s DELETED tombstone_version=%d\n",
				i, kB64, it.TombstoneVersion); err != nil {
				return writeError(stderr, false, 1, err)
			}
		} else {
			if _, err := fmt.Fprintf(stdout, "  [%d] key_b64=%s NEVER_MUTATED\n", i, kB64); err != nil {
				return writeError(stderr, false, 1, err)
			}
		}
	}
	return 0
}

func runLocalStatus(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("local status", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", "", "store directory")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *dir == "" {
		fmt.Fprintln(stderr, "usage: verityctl local status --dir <path> [--json]")
		return 2
	}

	s, rep, err := storage.OpenLocal(*dir, storage.LocalOptions{})
	if err != nil {
		return writeError(stderr, *jsonOut, exitCodeForError(err), err)
	}
	st := s.Status()
	if cerr := s.Close(); cerr != nil {
		return writeError(stderr, *jsonOut, 1, cerr)
	}

	if *jsonOut {
		payload := map[string]any{
			"authority":               "local_single_node_wal",
			"open_mode":               "open_local_recover",
			"read_only":               false,
			"read_only_verify_cmd":    "verityctl local verify",
			"not_recovery_snapshot":   true,
			"snapshot_policy":         st.SnapshotPolicy,
			"store_id":                st.StoreID.String(),
			"format_version":          st.FormatVersion,
			"supports_transactions":   st.SupportsTransactions,
			"healthy":                 st.Healthy,
			"applied_index":           strconv.FormatUint(st.AppliedIndex, 10),
			"retention_floor":         strconv.FormatUint(st.RetentionFloor, 10),
			"entry_count":             st.EntryCount,
			"distinct_keys":           st.DistinctKeys,
			"total_records":           strconv.FormatUint(st.TotalRecords, 10),
			"journal_offset":          strconv.FormatInt(st.JournalOffset, 10),
			"max_key_bytes":           st.MaxKeyBytes,
			"max_value_bytes":         st.MaxValueBytes,
			"max_read_batch_keys":     st.MaxReadBatchKeys,
			"max_read_response_bytes": st.MaxReadResponseBytes,
			"repaired_tail":           rep.RepairedTail,
			"discarded_bytes":         strconv.FormatInt(rep.DiscardedBytes, 10),
		}
		if st.SupportsTransactions {
			payload["transaction_limit"] = st.TransactionLimit
			payload["max_assertions"] = st.MaxAssertions
			payload["max_mutations"] = st.MaxMutations
		}
		if err := json.NewEncoder(stdout).Encode(payload); err != nil {
			return writeError(stderr, *jsonOut, 1, err)
		}
		return 0
	}
	if _, err := fmt.Fprintf(stdout,
		"local store: store_id=%s format_version=%d supports_transactions=%v healthy=%v applied_index=%d retention_floor=%d entries=%d distinct_keys=%d total_records=%d journal_offset=%d repaired_tail=%v discarded=%d snapshot_policy=%s\n",
		st.StoreID.String(), st.FormatVersion, st.SupportsTransactions, st.Healthy, st.AppliedIndex, st.RetentionFloor, st.EntryCount, st.DistinctKeys, st.TotalRecords, st.JournalOffset, rep.RepairedTail, rep.DiscardedBytes, st.SnapshotPolicy); err != nil {
		return writeError(stderr, false, 1, err)
	}
	return 0
}

func runLocalVerify(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("local verify", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", "", "store directory")
	expectedIDStr := fs.String("expected-id", "", "optional expected 32-hex store_id")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *dir == "" {
		fmt.Fprintln(stderr, "usage: verityctl local verify --dir <path> [--expected-id HEX] [--json]")
		return 2
	}

	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { setFlags[f.Name] = true })

	var opts storage.VerifyOptions
	if setFlags["expected-id"] {
		sid, err := journal.ParseStoreID(*expectedIDStr)
		if err != nil {
			return writeError(stderr, *jsonOut, 2, err)
		}
		opts.ExpectedStoreID = &sid
	}

	rep, err := storage.VerifyLocal(*dir, opts)
	repMap := map[string]any{
		"read_only":            true,
		"scan_status":          string(rep.Status),
		"has_valid_header":     rep.HasValidHeader,
		"file_size":            strconv.FormatInt(rep.FileSize, 10),
		"valid_end_offset":     strconv.FormatInt(rep.ValidEndOffset, 10),
		"first_invalid_offset": strconv.FormatInt(rep.FirstInvalidOffset, 10),
		"valid_records":        strconv.FormatUint(rep.ValidRecords, 10),
		"last_valid_index":     strconv.FormatUint(rep.LastValidIndex, 10),
		"discard_bytes":        strconv.FormatInt(rep.DiscardBytes, 10),
	}
	if rep.HasValidHeader {
		repMap["store_id"] = rep.StoreID.String()
		repMap["format_version"] = rep.Header.Version
		repMap["supports_transactions"] = rep.Header.SupportsTransactions()
		repMap["max_key_bytes"] = rep.Header.MaxKeyBytes
		repMap["max_value_bytes"] = rep.Header.MaxValueBytes
		if rep.Header.SupportsTransactions() {
			repMap["transaction_limit"] = rep.Header.TransactionLimit
			repMap["max_assertions"] = rep.Header.MaxAssertions
			repMap["max_mutations"] = rep.Header.MaxMutations
		}
	}
	if rep.HasPrefixDigest {
		repMap["prefix_digest_sha256"] = hex.EncodeToString(rep.PrefixDigest[:])
	}
	if rep.HasPrefixHistoryDigest {
		repMap["prefix_history_digest_sha256"] = hex.EncodeToString(rep.PrefixHistoryDigest[:])
	}
	if err != nil {
		if *jsonOut {
			_ = json.NewEncoder(stderr).Encode(map[string]any{
				"error":  protocol.ErrorEnvelopeFrom(err),
				"report": repMap,
			})
		} else {
			fmt.Fprintf(stderr, "verify failed (status=%s valid_end=%d first_invalid=%d discard=%d): %v\n",
				rep.Status, rep.ValidEndOffset, rep.FirstInvalidOffset, rep.DiscardBytes, err)
		}
		return exitCodeForError(err)
	}

	if *jsonOut {
		if err := json.NewEncoder(stdout).Encode(repMap); err != nil {
			return writeError(stderr, *jsonOut, 1, err)
		}
		return 0
	}
	digestStr := "unavailable"
	if rep.HasPrefixDigest {
		digestStr = hex.EncodeToString(rep.PrefixDigest[:])
	}
	if _, err := fmt.Fprintf(stdout, "verify CLEAN: store_id=%s format_version=%d supports_transactions=%v valid_records=%d last_index=%d file_size=%d digest=%s\n",
		rep.StoreID.String(), rep.Header.Version, rep.Header.SupportsTransactions(), rep.ValidRecords, rep.LastValidIndex, rep.FileSize, digestStr); err != nil {
		return writeError(stderr, false, 1, err)
	}
	return 0
}

func validateSafeExportOutPath(storeDir, outPath string) (string, error) {
	if strings.TrimSpace(outPath) == "" || strings.ContainsRune(outPath, '\x00') {
		return "", model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "out", "invalid --out file path")
	}
	absOut, err := filepath.Abs(outPath)
	if err != nil {
		return "", model.WrapError(model.ErrIO, model.CategoryStorage, "out", "failed resolving output path", err)
	}
	cleanOut := filepath.Clean(absOut)
	outParent := filepath.Dir(cleanOut)

	// Reject symlinks, directories, devices/FIFOs/junctions if target already exists.
	outStat, outStatErr := os.Lstat(cleanOut)
	if outStatErr == nil {
		if outStat.Mode()&os.ModeSymlink != 0 || outStat.IsDir() || !outStat.Mode().IsRegular() {
			return "", model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "out",
				"output path must be a regular non-symlink file")
		}
	}

	absStore, storeAbsErr := filepath.Abs(storeDir)
	if storeAbsErr == nil {
		cleanStore := filepath.Clean(absStore)

		// Compare resolved paths case-insensitively and check os.SameFile across parent/store dirs
		// so Windows/macOS casing differences and symlinked parent aliases cannot write into storeDir.
		resolvedStore := cleanStore
		if evalStore, serr := filepath.EvalSymlinks(cleanStore); serr == nil {
			resolvedStore = filepath.Clean(evalStore)
		}
		resolvedOutParent := outParent
		if evalParent, perr := filepath.EvalSymlinks(outParent); perr == nil {
			resolvedOutParent = filepath.Clean(evalParent)
		}
		if resolvedOutParent == resolvedStore || strings.EqualFold(resolvedOutParent, resolvedStore) {
			return "", model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "out",
				"refusing to write diagnostic export inside store directory")
		}
		if storeInfo, serr := os.Stat(cleanStore); serr == nil {
			if outParentInfo, perr := os.Stat(outParent); perr == nil && os.SameFile(storeInfo, outParentInfo) {
				return "", model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "out",
					"refusing to write diagnostic export inside store directory")
			}
			// Guard hardlinks pointing at storeDir's reserved files from outside storeDir.
			if outStatErr == nil {
				for _, reserved := range []string{"local.wal", "local.wal.init", "local.wal.upgrade", "LOCK"} {
					if rInfo, rerr := os.Lstat(filepath.Join(cleanStore, reserved)); rerr == nil && os.SameFile(outStat, rInfo) {
						return "", model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "out",
							"refusing to overwrite store journal or lock file")
					}
				}
			}
		}
	}
	return cleanOut, nil
}

func writeStreamFileAtomically(targetPath string, streamFn func(io.Writer) error) error {
	parentDir := filepath.Dir(targetPath)
	tmpFile, err := os.CreateTemp(parentDir, ".verity-export-*.tmp")
	if err != nil {
		return model.WrapError(model.ErrIO, model.CategoryStorage, "out", "failed creating temp export file", err)
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
		}
	}()

	if err := streamFn(tmpFile); err != nil {
		return err
	}
	if err := tmpFile.Sync(); err != nil {
		return model.WrapError(model.ErrIO, model.CategoryStorage, "out.sync", "failed syncing temp export file", err)
	}
	if err := tmpFile.Close(); err != nil {
		return model.WrapError(model.ErrIO, model.CategoryStorage, "out.close", "failed closing temp export file", err)
	}
	cleanupTmp = false
	if err := os.Rename(tmpPath, targetPath); err != nil {
		_ = os.Remove(tmpPath)
		return model.WrapError(model.ErrIO, model.CategoryStorage, "out.rename", "failed installing diagnostic export file", err)
	}
	if err := (journal.OSFS{}).SyncDir(parentDir); err != nil {
		return err
	}
	return nil
}

func runLocalExport(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("local export", flag.ContinueOnError)
	fs.SetOutput(stderr)
	dir := fs.String("dir", "", "store directory")
	history := fs.Bool("history", false, "export canonical VDB-HISTORY-01 full history instead of VDB-DIAG-01 present entries")
	atVerStr := fs.String("at-version", "", "optional exact historical boundary uint64 (default latest)")
	maxExport := fs.Int("max-export-bytes", 0, "optional in-memory diagnostic export byte ceiling (default 16 MiB)")
	outFile := fs.String("out", "", "optional file path to write canonical raw binary diagnostic stream")
	jsonOut := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() != 0 || *dir == "" {
		fmt.Fprintln(stderr, "usage: verityctl local export --dir <path> [--history] [--at-version N] [--max-export-bytes N] [--out FILE] [--json]")
		return 2
	}
	setFlags := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) { setFlags[f.Name] = true })

	if setFlags["max-export-bytes"] && *maxExport <= 0 {
		return writeError(stderr, *jsonOut, 2, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "max_export_bytes",
			"max-export-bytes must be positive"))
	}

	hasAtVer := setFlags["at-version"]
	var atVer uint64
	if hasAtVer {
		var verr error
		atVer, verr = parseStrictUint64Flag("at_version", *atVerStr)
		if verr != nil {
			return writeError(stderr, *jsonOut, 2, verr)
		}
	}

	var safeOutPath string
	if setFlags["out"] {
		var perr error
		safeOutPath, perr = validateSafeExportOutPath(*dir, *outFile)
		if perr != nil {
			return writeError(stderr, *jsonOut, exitCodeForError(perr), perr)
		}
	}

	s, _, err := storage.OpenLocal(*dir, storage.LocalOptions{MaxExportBytes: *maxExport})
	if err != nil {
		return writeError(stderr, *jsonOut, exitCodeForError(err), err)
	}

	// File streaming output (--out) avoids emitting binary bytes onto stdout.
	// Acquire the exact boundary view before staging temp output files, and keep store LOCK held until file write completes.
	if safeOutPath != "" {
		var view *storage.ReadView
		var verr error
		if hasAtVer {
			view, verr = s.AcquireAt(atVer)
		} else {
			view, verr = s.AcquireLatest()
		}
		if verr != nil {
			_ = s.Close()
			return writeError(stderr, *jsonOut, exitCodeForError(verr), verr)
		}

		if *history {
			var summary storage.HistoryExportSummary
			var eerr error
			werr := writeStreamFileAtomically(safeOutPath, func(w io.Writer) error {
				summary, eerr = view.ExportHistoryTo(w)
				return eerr
			})
			cerr := s.Close()
			if werr != nil {
				return writeError(stderr, *jsonOut, exitCodeForError(werr), werr)
			}
			if cerr != nil {
				return writeError(stderr, *jsonOut, 1, cerr)
			}
			if *jsonOut {
				if err := json.NewEncoder(stdout).Encode(map[string]any{
					"domain":                storage.HistoryMagic,
					"not_recovery_snapshot": true,
					"boundary_version":      strconv.FormatUint(summary.BoundaryVersion, 10),
					"retention_floor":       strconv.FormatUint(summary.RetentionFloor, 10),
					"key_count":             strconv.FormatUint(summary.KeyCount, 10),
					"total_records":         strconv.FormatUint(summary.TotalRecords, 10),
					"bytes_written":         strconv.FormatUint(summary.BytesWritten, 10),
					"sha256":                hex.EncodeToString(summary.SHA256[:]),
					"out_file":              safeOutPath,
				}); err != nil {
					return writeError(stderr, *jsonOut, 1, err)
				}
				return 0
			}
			if _, err := fmt.Fprintf(stdout, "export %s boundary_version=%d keys=%d records=%d bytes=%d sha256=%s out=%s\n",
				storage.HistoryMagic, summary.BoundaryVersion, summary.KeyCount, summary.TotalRecords, summary.BytesWritten, hex.EncodeToString(summary.SHA256[:]), safeOutPath); err != nil {
				return writeError(stderr, false, 1, err)
			}
			return 0
		}

		img, eerr := view.ExportCurrent()
		if eerr != nil {
			_ = s.Close()
			return writeError(stderr, *jsonOut, exitCodeForError(eerr), eerr)
		}
		werr := writeStreamFileAtomically(safeOutPath, func(w io.Writer) error {
			written := 0
			for written < len(img.RawBytes) {
				n, err := w.Write(img.RawBytes[written:])
				if n > 0 {
					written += n
				}
				if err != nil {
					return model.WrapError(model.ErrIO, model.CategoryStorage, "out.write", "failed writing export image", err)
				}
				if n == 0 {
					return model.NewError(model.ErrIO, model.CategoryStorage, "out.write", "zero-progress write writing export image")
				}
			}
			return nil
		})
		cerr := s.Close()
		if werr != nil {
			return writeError(stderr, *jsonOut, exitCodeForError(werr), werr)
		}
		if cerr != nil {
			return writeError(stderr, *jsonOut, 1, cerr)
		}
		if *jsonOut {
			if err := json.NewEncoder(stdout).Encode(map[string]any{
				"domain":                storage.DiagnosticMagic,
				"not_recovery_snapshot": true,
				"applied_index":         strconv.FormatUint(img.AppliedIndex, 10),
				"boundary_version":      strconv.FormatUint(img.AppliedIndex, 10),
				"entry_count":           len(img.Entries),
				"bytes_written":         len(img.RawBytes),
				"sha256":                hex.EncodeToString(img.SHA256[:]),
				"out_file":              safeOutPath,
			}); err != nil {
				return writeError(stderr, *jsonOut, 1, err)
			}
			return 0
		}
		if _, err := fmt.Fprintf(stdout, "export %s boundary_version=%d entries=%d bytes=%d sha256=%s out=%s\n",
			storage.DiagnosticMagic, img.AppliedIndex, len(img.Entries), len(img.RawBytes), hex.EncodeToString(img.SHA256[:]), safeOutPath); err != nil {
			return writeError(stderr, false, 1, err)
		}
		return 0
	}

	if *history {
		var img storage.HistoryImage
		var eerr error
		if hasAtVer {
			img, eerr = s.ExportHistoryAt(atVer)
		} else {
			img, eerr = s.ExportHistory()
		}
		cerr := s.Close()
		if eerr != nil {
			return writeError(stderr, *jsonOut, exitCodeForError(eerr), eerr)
		}
		if cerr != nil {
			return writeError(stderr, *jsonOut, 1, cerr)
		}

		keysOut := make([]map[string]any, len(img.Keys))
		for i, kh := range img.Keys {
			recsOut := make([]map[string]any, len(kh.Records))
			for j, rec := range kh.Records {
				r := map[string]any{
					"version": strconv.FormatUint(rec.Version, 10),
					"kind":    rec.Kind.String(),
				}
				if rec.Kind == mvcc.KindPut {
					r["value_b64"] = base64.StdEncoding.EncodeToString(rec.Value)
				}
				recsOut[j] = r
			}
			keysOut[i] = map[string]any{
				"key_b64": base64.StdEncoding.EncodeToString(kh.Key),
				"records": recsOut,
			}
		}

		if *jsonOut {
			if err := json.NewEncoder(stdout).Encode(map[string]any{
				"domain":                storage.HistoryMagic,
				"not_recovery_snapshot": true,
				"boundary_version":      strconv.FormatUint(img.BoundaryVersion, 10),
				"retention_floor":       strconv.FormatUint(img.RetentionFloor, 10),
				"key_count":             len(img.Keys),
				"total_records":         strconv.FormatUint(img.TotalRecords, 10),
				"byte_length":           len(img.RawBytes),
				"sha256":                hex.EncodeToString(img.SHA256[:]),
				"keys":                  keysOut,
			}); err != nil {
				return writeError(stderr, *jsonOut, 1, err)
			}
			return 0
		}
		if _, err := fmt.Fprintf(stdout, "export %s boundary_version=%d retention_floor=%d keys=%d records=%d bytes=%d sha256=%s\n",
			storage.HistoryMagic, img.BoundaryVersion, img.RetentionFloor, len(img.Keys), img.TotalRecords, len(img.RawBytes), hex.EncodeToString(img.SHA256[:])); err != nil {
			return writeError(stderr, false, 1, err)
		}
		return 0
	}

	var img storage.DiagnosticImage
	var eerr error
	if hasAtVer {
		img, eerr = s.ExportAt(atVer)
	} else {
		img, eerr = s.ExportCurrent()
	}
	cerr := s.Close()
	if eerr != nil {
		return writeError(stderr, *jsonOut, exitCodeForError(eerr), eerr)
	}
	if cerr != nil {
		return writeError(stderr, *jsonOut, 1, cerr)
	}

	entries := make([]map[string]any, 0, len(img.Entries))
	for _, e := range img.Entries {
		entries = append(entries, map[string]any{
			"key_b64":        base64.StdEncoding.EncodeToString(e.Key),
			"value_b64":      base64.StdEncoding.EncodeToString(e.Value),
			"mutation_index": strconv.FormatUint(e.MutationIndex, 10),
		})
	}
	if *jsonOut {
		if err := json.NewEncoder(stdout).Encode(map[string]any{
			"domain":                storage.DiagnosticMagic,
			"not_recovery_snapshot": true,
			"applied_index":         strconv.FormatUint(img.AppliedIndex, 10),
			"boundary_version":      strconv.FormatUint(img.AppliedIndex, 10),
			"entry_count":           len(entries),
			"sha256":                hex.EncodeToString(img.SHA256[:]),
			"entries":               entries,
		}); err != nil {
			return writeError(stderr, *jsonOut, 1, err)
		}
		return 0
	}
	if _, err := fmt.Fprintf(stdout, "export %s applied_index=%d entries=%d sha256=%s\n",
		storage.DiagnosticMagic, img.AppliedIndex, len(entries), hex.EncodeToString(img.SHA256[:])); err != nil {
		return writeError(stderr, false, 1, err)
	}
	return 0
}

func writeError(stderr io.Writer, jsonOut bool, exitCode int, err error) int {
	if jsonOut {
		_ = json.NewEncoder(stderr).Encode(protocol.ErrorEnvelopeFrom(err))
	} else {
		fmt.Fprintln(stderr, err.Error())
	}
	return exitCode
}
