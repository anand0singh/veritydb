package testkit_test

import (
	"bytes"
	"encoding/json"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/testkit"
)

func TestDeterministicGeneratorIsolation(t *testing.T) {
	t.Parallel()
	limits := model.DefaultLimits()

	g1 := testkit.NewGenerator(424242)
	g2 := testkit.NewGenerator(424242)
	gOther := testkit.NewGenerator(999999)

	// Interleave gOther between g1 and g2; g1 and g2 must remain byte-identical.
	for i := 1; i <= 10; i++ {
		_ = gOther.ClientID()
		_ = gOther.Bytes(8, 32)

		id1 := g1.ClientID()
		id2 := g2.ClientID()
		if id1 != id2 {
			t.Fatalf("step %d: ClientID mismatch for same seed: %s != %s", i, id1, id2)
		}

		b1 := g1.Bytes(0, 64)
		b2 := g2.Bytes(0, 64)
		if !bytes.Equal(b1, b2) {
			t.Fatalf("step %d: Bytes mismatch for same seed", i)
		}

		cmd1 := g1.ValidUserCommand(id1, model.Sequence(i), limits)
		cmd2 := g2.ValidUserCommand(id2, model.Sequence(i), limits)
		if !cmd1.Equal(cmd2) {
			t.Fatalf("step %d: ValidUserCommand mismatch for same seed", i)
		}
		if _, err := model.EncodeUserCommand(cmd1, limits); err != nil {
			t.Fatalf("step %d: generated ValidUserCommand failed encoding: %v", i, err)
		}
	}

	// Small MaxKeyBytes=1 must not loop infinitely
	tinyLimits := model.Limits{
		MaxKeyBytes: 1, MaxValueBytes: 8, MaxAssertions: 4, MaxMutations: 4,
		MaxCommandBytes: 256, MaxReadBatchKeys: 1, MaxScanKeys: 1,
	}
	for s := 1; s <= 5; s++ {
		cmd := g1.ValidUserCommand(g1.ClientID(), model.Sequence(s), tinyLimits)
		if _, err := model.EncodeUserCommand(cmd, tinyLimits); err != nil {
			t.Fatalf("tinyLimits ValidUserCommand failed: %v", err)
		}
	}
}

func TestTransferSpecOracle(t *testing.T) {
	if !testkit.MajorityQuorumsIntersect() {
		t.Fatalf("3-voter majority quorum intersection failed")
	}

	limits := model.DefaultLimits()
	oracle := testkit.NewTransferSpecOracle()

	// Version 0 is empty
	snap0, err := oracle.ReadAt(0, []byte("A"), []byte("B"))
	if err != nil {
		t.Fatalf("ReadAt(0): %v", err)
	}
	if snap0.Version != 0 || snap0.Items[0].Present || snap0.Items[1].Present {
		t.Fatalf("expected empty version 0, got %+v", snap0)
	}

	// Future version rejected rather than falling back to latest
	if _, err := oracle.ReadAt(1, []byte("A")); err == nil {
		t.Fatalf("ReadAt(future version 1) should fail")
	}

	bootID, _ := model.ParseClientID("aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
	clientX, _ := model.ParseClientID("00112233445566778899aabbccddeeff")

	// Version 1: atomic bootstrap A=1000, B=300
	initCmd := model.UserCommand{
		ClientID: bootID,
		Sequence: 1,
		Assertions: []model.Assertion{
			model.NewAssertAbsent([]byte("A")),
			model.NewAssertAbsent([]byte("B")),
		},
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("A"), model.EncodeInt64(1000)),
			model.NewPutMutation([]byte("B"), model.EncodeInt64(300)),
		},
	}
	res, ver, err := oracle.ApplyUserCommand(initCmd, limits)
	if err != nil || res != model.ResultOK || ver != 1 {
		t.Fatalf("init failed: res=%s ver=%d err=%v", res, ver, err)
	}

	// Version 2: atomic transfer 125 from A -> B
	xferCmd, err := model.NewTransferCommand(clientX, 1, []byte("A"), []byte("B"), 125, limits)
	if err != nil {
		t.Fatalf("NewTransferCommand: %v", err)
	}
	res, ver, err = oracle.ApplyUserCommand(xferCmd, limits)
	if err != nil || res != model.ResultOK || ver != 2 {
		t.Fatalf("transfer failed: res=%s ver=%d err=%v", res, ver, err)
	}

	// Version 3: retry same (clientX, 1) -> boundary advances to 3, OutcomeVersion remains 2!
	resDup, verDup, err := oracle.ApplyUserCommand(xferCmd, limits)
	if err != nil || resDup != model.ResultOK || verDup != 2 || oracle.CurrentVersion() != 3 {
		t.Fatalf("duplicate transfer: res=%s outVer=%d curVer=%d err=%v", resDup, verDup, oracle.CurrentVersion(), err)
	}

	// Version 4: assertion-only command advances boundary to 4 without mutating keys
	assertOnly := model.UserCommand{
		ClientID:   clientX,
		Sequence:   2,
		Assertions: []model.Assertion{model.NewAssertIntEquals([]byte("A"), 875)},
	}
	res, ver, err = oracle.ApplyUserCommand(assertOnly, limits)
	if err != nil || res != model.ResultOK || ver != 4 {
		t.Fatalf("assertion-only failed: res=%s ver=%d err=%v", res, ver, err)
	}

	// Version 5: deterministic assertion failure (900 > 875) consumes Sequence 3 without mutating keys
	badXfer, err := model.NewTransferCommand(clientX, 3, []byte("A"), []byte("B"), 900, limits)
	if err != nil {
		t.Fatalf("NewTransferCommand(900): %v", err)
	}
	res, ver, err = oracle.ApplyUserCommand(badXfer, limits)
	if err != nil || res != model.ResultAssertionFailed || ver != 5 {
		t.Fatalf("expected ResultAssertionFailed at ver 5, got res=%s ver=%d err=%v", res, ver, err)
	}

	// Version 6: consensus no-op
	if v6 := oracle.ApplySystemNoop(); v6 != 6 {
		t.Fatalf("ApplySystemNoop = %d, want 6", v6)
	}

	// Conflicting payload under (clientX, 1) must return ErrRequestIDConflict
	conflictCmd, _ := model.NewTransferCommand(clientX, 1, []byte("A"), []byte("B"), 10, limits)
	_, _, err = oracle.ApplyUserCommand(conflictCmd, limits)
	if code, ok := model.ErrorCodeOf(err); !ok || code != model.ErrRequestIDConflict {
		t.Fatalf("expected ErrRequestIDConflict, got %v", err)
	}

	// Verify historical read at version 1 (1000 / 300) and version 6 (875 / 425, mutVer=2)
	snap1, err := oracle.ReadAt(1, []byte("A"), []byte("B"))
	if err != nil {
		t.Fatalf("ReadAt(1): %v", err)
	}
	a1, _ := model.DecodeInt64(snap1.Items[0].Value)
	b1, _ := model.DecodeInt64(snap1.Items[1].Value)
	if a1 != 1000 || b1 != 300 || a1+b1 != 1300 {
		t.Fatalf("version 1 balances = (%d, %d), want (1000, 300)", a1, b1)
	}

	snap6, err := oracle.ReadAt(6, []byte("A"), []byte("B"))
	if err != nil {
		t.Fatalf("ReadAt(6): %v", err)
	}
	a6, _ := model.DecodeInt64(snap6.Items[0].Value)
	b6, _ := model.DecodeInt64(snap6.Items[1].Value)
	if a6 != 875 || b6 != 425 || a6+b6 != 1300 {
		t.Fatalf("version 6 balances = (%d, %d), want (875, 425)", a6, b6)
	}
	if snap6.Items[0].MutationVersion.Value != 2 || snap6.Items[1].MutationVersion.Value != 2 {
		t.Fatalf("expected key mutation versions == 2, got A=%+v B=%+v", snap6.Items[0].MutationVersion, snap6.Items[1].MutationVersion)
	}

	// Explicit mixed-snapshot demonstration: reading A at v1 and B at v2 via two separate snapshots
	// yields 1000 and 425 (sum 1425), illustrating why atomicity tests must use one pinned snapshot.
	snapA1, _ := oracle.ReadAt(1, []byte("A"))
	snapB2, _ := oracle.ReadAt(2, []byte("B"))
	mixA, _ := model.DecodeInt64(snapA1.Items[0].Value)
	mixB, _ := model.DecodeInt64(snapB2.Items[0].Value)
	if mixA != 1000 || mixB != 425 {
		t.Fatalf("mixed snapshot unexpected values (%d, %d)", mixA, mixB)
	}
}

func TestTraceScenarioValidation(t *testing.T) {
	sc := testkit.Scenario{
		Name:                 "post-ack-leader-kill",
		Seed:                 101,
		MaxSteps:             10,
		InitialState:         "A=1000,B=300",
		ExpectedObservations: []string{"A=875", "B=425"},
		Events: []testkit.TraceEvent{
			{Step: 1, Kind: testkit.EventSend, Source: "client", Destination: "node-1", CorrelationID: "tx-1"},
			{Step: 4, Kind: testkit.EventCrash, Source: "supervisor", Destination: "node-1", CorrelationID: "kill-1"},
		},
	}
	if err := testkit.ValidateScenario(sc); err != nil {
		t.Fatalf("ValidateScenario valid failed: %v", err)
	}
	raw, err := json.Marshal(sc)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	var decoded testkit.Scenario
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if err := testkit.ValidateScenario(decoded); err != nil {
		t.Fatalf("ValidateScenario round-trip failed: %v", err)
	}

	// Non-monotonic step must fail
	bad := sc
	bad.Events = []testkit.TraceEvent{
		{Step: 3, Kind: testkit.EventSend},
		{Step: 3, Kind: testkit.EventCrash},
	}
	if err := testkit.ValidateScenario(bad); err == nil {
		t.Fatalf("non-monotonic trace step must fail")
	}

	// Unknown event kind must fail
	badKind := sc
	badKind.Events = []testkit.TraceEvent{
		{Step: 1, Kind: testkit.EventKind("BOGUS")},
	}
	if err := testkit.ValidateScenario(badKind); err == nil {
		t.Fatalf("unknown event kind must fail")
	}
}

func TestRequirementsRegistryConsistency(t *testing.T) {
	repoRoot := filepath.Join("..", "..")
	reqData, err := os.ReadFile(filepath.Join(repoRoot, "docs", "requirements.json"))
	if err != nil {
		t.Fatalf("read docs/requirements.json: %v", err)
	}
	var reg struct {
		SchemaVersion int    `json:"schema_version"`
		Phase         string `json:"phase"`
		Requirements  []struct {
			ID             string   `json:"id"`
			Title          string   `json:"title"`
			OwningPhase    int      `json:"owning_phase"`
			SafetyCritical bool     `json:"safety_critical"`
			Tests          []string `json:"tests"`
		} `json:"requirements"`
	}
	if err := json.Unmarshal(reqData, &reg); err != nil {
		t.Fatalf("unmarshal requirements.json: %v", err)
	}

	// Collect all Go test/fuzz function names across the repository
	discoveredTests := make(map[string]bool)
	fset := token.NewFileSet()
	err = filepath.WalkDir(repoRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			if d.Name() == ".git" || d.Name() == "artifacts" || d.Name() == "bin" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(d.Name(), "_test.go") {
			return nil
		}
		fileAST, parseErr := parser.ParseFile(fset, path, nil, 0)
		if parseErr != nil {
			return parseErr
		}
		for _, decl := range fileAST.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Recv != nil {
				continue
			}
			if strings.HasPrefix(fn.Name.Name, "Test") || strings.HasPrefix(fn.Name.Name, "Fuzz") {
				discoveredTests[fn.Name.Name] = true
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk repo tests: %v", err)
	}

	currentPhase, err := strconv.Atoi(reg.Phase)
	if err != nil || currentPhase < 1 {
		t.Fatalf("invalid registry phase %q: %v", reg.Phase, err)
	}

	seenIDs := make(map[string]bool)
	reqMD, err := os.ReadFile(filepath.Join(repoRoot, "docs", "requirements.md"))
	if err != nil {
		t.Fatalf("read docs/requirements.md: %v", err)
	}
	reqMDStr := string(reqMD)

	for _, r := range reg.Requirements {
		if seenIDs[r.ID] {
			t.Fatalf("duplicate requirement ID %q in requirements.json", r.ID)
		}
		seenIDs[r.ID] = true
		if !strings.Contains(reqMDStr, r.ID) {
			t.Fatalf("requirement ID %q missing from docs/requirements.md", r.ID)
		}
		if r.OwningPhase <= currentPhase {
			if len(r.Tests) == 0 {
				t.Fatalf("active Phase %02d requirement %q has no verification tests", r.OwningPhase, r.ID)
			}
			for _, ref := range r.Tests {
				if strings.HasPrefix(ref, "Test") || strings.HasPrefix(ref, "Fuzz") {
					if !discoveredTests[ref] {
						t.Fatalf("requirement %q references missing Go test/fuzz function %q", r.ID, ref)
					}
				}
			}
		} else {
			if len(r.Tests) != 0 {
				t.Fatalf("deferred requirement %q (Phase %d) must not declare tests before its phase", r.ID, r.OwningPhase)
			}
		}
	}
}
