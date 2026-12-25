package evidence

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestP13LOG09_EVD03_04_05_AnalyzerAndNegativeControls(t *testing.T) {
	// Valid trace with out-of-order arrival and sampling gap.
	valid := strings.Join([]string{
		`{"schema_version":1,"event":"raft.commit.advanced","level":"info","time_utc":"2026-01-01T00:00:01Z","seq":4,"subsystem":"raft","node_id":"node-1","incarnation":"1","index":"10"}`,
		`{"schema_version":1,"event":"raft.append.durable","level":"info","time_utc":"2026-01-01T00:00:00Z","seq":1,"subsystem":"raft","node_id":"node-1","incarnation":"1","index":"10"}`,
	}, "\n")
	rep := AnalyzeTrace([]byte(valid), true)
	if !rep.Valid || rep.SeqGaps != 1 {
		t.Fatalf("expected valid out-of-order trace with 1 seq gap, got %+v", rep)
	}

	// Missing durable append before commit MUST fail.
	missingSync := `{"schema_version":1,"event":"raft.commit.advanced","level":"info","time_utc":"2026-01-01T00:00:01Z","seq":1,"subsystem":"raft","node_id":"node-1","incarnation":"1","index":"10"}`
	if r := AnalyzeTrace([]byte(missingSync), true); r.Valid || r.Issues[0].Code != "MISSING_DURABLE_APPEND" {
		t.Fatalf("expected MISSING_DURABLE_APPEND, got %+v", r)
	}

	// Duplicate sequence MUST fail.
	dup := missingSync + "\n" + missingSync
	if r := AnalyzeTrace([]byte(dup), false); r.Valid || r.DuplicateSeqs != 1 {
		t.Fatalf("expected duplicate sequence rejection, got %+v", r)
	}

	// Cross-node wall-clock subtraction MUST be refused.
	if err := CheckCrossNodeWallClockRefused("node-1", "node-2"); err == nil {
		t.Fatalf("expected cross-node wall-clock refusal")
	}

	// Read linearizability checker accepts legal cut and rejects stale strong read.
	okOps := []HistoryOp{
		{ID: "w1", Kind: "write", InvokeNS: 10, CompleteNS: 20, AcceptedVersion: 5},
		{ID: "r1", Kind: "strong_read", InvokeNS: 25, CompleteNS: 30, ReadSnapshotVer: 5},
	}
	if err := CheckReadLinearizability(okOps); err != nil {
		t.Fatalf("unexpected linearizability error: %v", err)
	}
	staleOps := []HistoryOp{
		{ID: "w1", Kind: "write", InvokeNS: 10, CompleteNS: 20, AcceptedVersion: 5},
		{ID: "r1", Kind: "strong_read", InvokeNS: 25, CompleteNS: 30, ReadSnapshotVer: 4},
	}
	if err := CheckReadLinearizability(staleOps); err == nil {
		t.Fatalf("expected stale strong read rejection")
	}
	dupEff := []HistoryOp{
		{ID: "w1", Kind: "write", InvokeNS: 10, CompleteNS: 20, AcceptedVersion: 5},
		{ID: "w2", Kind: "write", InvokeNS: 21, CompleteNS: 30, AcceptedVersion: 5},
	}
	if err := CheckReadLinearizability(dupEff); err == nil {
		t.Fatalf("expected duplicate accepted effect rejection")
	}

	// Manifest hash validation + tamper rejection.
	dir := t.TempDir()
	f := filepath.Join(dir, "sample.log")
	_ = os.WriteFile(f, []byte("hello"), 0o600)
	h, _ := HashFile(f)
	m := BundleManifest{SchemaVersion: 1, RunID: "r1", Revision: "abc", FileSHA256: map[string]string{"sample.log": h}}
	if err := ValidateManifest(dir, m); err != nil {
		t.Fatalf("ValidateManifest: %v", err)
	}
	_ = os.WriteFile(f, []byte("tampered"), 0o600)
	if err := ValidateManifest(dir, m); err == nil {
		t.Fatalf("expected tampered artifact rejection")
	}

	// Redaction scanner.
	if leaks := ScanForSecrets(map[string][]byte{"a.log": []byte("ok")}, []string{"SECRET-123"}); len(leaks) != 0 {
		t.Fatalf("unexpected leak: %v", leaks)
	}
	if leaks := ScanForSecrets(map[string][]byte{"a.log": []byte("oops SECRET-123")}, []string{"SECRET-123"}); len(leaks) != 1 {
		t.Fatalf("expected detected leak")
	}
}
