// Package evidence provides VerityDB's independent NDJSON trace analyzer,
// bundle manifest SHA-256 verifier, clock-domain guard, redaction scanner,
// and real-time read-history linearizability checker (FTTDB-P13-01 §3.3, §7, §8.5).
package evidence

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"veritydb/internal/obs"
)

// BundleManifest is the SHA-256-indexed evidence manifest stored under artifacts/phase-13/<run-id>/manifest.json.
type BundleManifest struct {
	SchemaVersion int               `json:"schema_version"`
	SpecID        string            `json:"spec_id"`
	RunID         string            `json:"run_id"`
	Revision      string            `json:"revision"`
	Environment   string            `json:"environment"`
	EvidenceKind  string            `json:"evidence_kind"` // real_process | network_wrapper | modeled_disk | combined
	FileSHA256    map[string]string `json:"file_sha256"`
	ObserverDrops uint64            `json:"observer_drops"`
	CleanupOK     bool              `json:"cleanup_ok"`
}

// ValidateManifest independently verifies every file listed in m exists inside dir
// and matches its recorded SHA-256 digest without following symlinks or escaping dir.
func ValidateManifest(dir string, m BundleManifest) error {
	if m.SchemaVersion != 1 {
		return fmt.Errorf("evidence: unsupported manifest schema_version %d", m.SchemaVersion)
	}
	if m.RunID == "" || m.Revision == "" {
		return errors.New("evidence: manifest missing run_id or revision")
	}
	if len(m.FileSHA256) == 0 {
		return errors.New("evidence: manifest lists zero files")
	}
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	for rel, wantHex := range m.FileSHA256 {
		clean := filepath.Clean(rel)
		if filepath.IsAbs(clean) || strings.HasPrefix(clean, "..") {
			return fmt.Errorf("evidence: unsafe manifest path %q", rel)
		}
		full := filepath.Join(absDir, clean)
		info, serr := os.Lstat(full)
		if serr != nil {
			return fmt.Errorf("evidence: missing artifact %q: %w", rel, serr)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return fmt.Errorf("evidence: artifact %q must be a regular non-symlink file", rel)
		}
		b, rerr := os.ReadFile(full)
		if rerr != nil {
			return fmt.Errorf("evidence: read artifact %q: %w", rel, rerr)
		}
		sum := sha256.Sum256(b)
		if gotHex := hex.EncodeToString(sum[:]); gotHex != wantHex {
			return fmt.Errorf("evidence: sha256 mismatch for %q: got %s want %s", rel, gotHex, wantHex)
		}
	}
	return nil
}

// TraceIssue describes one structural, causal, or completeness violation found by AnalyzeTrace.
type TraceIssue struct {
	Code   string `json:"code"`
	Detail string `json:"detail"`
}

// TraceReport summarizes independent validation of one or more NDJSON event streams.
type TraceReport struct {
	Valid         bool         `json:"valid"`
	EventsParsed  int          `json:"events_parsed"`
	SeqGaps       int          `json:"seq_gaps"`
	DuplicateSeqs int          `json:"duplicate_seqs"`
	Issues        []TraceIssue `json:"issues,omitempty"`
}

// AnalyzeTrace parses NDJSON observer output, tolerates out-of-order arrival,
// detects duplicate (node, incarnation, seq) identities, reports sequence gaps
// (from sampling or drops), and checks optional causal preconditions (e.g.
// durable append before commit advancement for the same index on the same node).
func AnalyzeTrace(ndjson []byte, requireSyncBeforeCommit bool) TraceReport {
	var rep TraceReport
	type key struct {
		node string
		inc  string
		seq  uint64
	}
	seen := make(map[key]bool)
	seqsByNodeInc := make(map[string][]uint64)
	durableByNodeIdx := make(map[string]map[uint64]bool)
	var events []obs.Event

	sc := bufio.NewScanner(bytes.NewReader(ndjson))
	sc.Buffer(make([]byte, 0, 16<<10), 64<<10)
	lineNo := 0
	for sc.Scan() {
		lineNo++
		line := bytes.TrimSpace(sc.Bytes())
		if len(line) == 0 {
			continue
		}
		ev, err := obs.ParseNDJSONLine(line)
		if err != nil {
			rep.Issues = append(rep.Issues, TraceIssue{Code: "MALFORMED_EVENT", Detail: fmt.Sprintf("line %d: %v", lineNo, err)})
			continue
		}
		rep.EventsParsed++
		k := key{node: ev.NodeID, inc: ev.Incarnation, seq: ev.Seq}
		if seen[k] {
			rep.DuplicateSeqs++
			rep.Issues = append(rep.Issues, TraceIssue{Code: "DUPLICATE_EVENT_SEQ", Detail: fmt.Sprintf("%s/%s seq=%d", ev.NodeID, ev.Incarnation, ev.Seq)})
			continue
		}
		seen[k] = true
		ni := ev.NodeID + "/" + ev.Incarnation
		seqsByNodeInc[ni] = append(seqsByNodeInc[ni], ev.Seq)
		events = append(events, ev)
		if ev.Event == "raft.append.durable" && ev.Index != "" {
			if idx, err := strconv.ParseUint(ev.Index, 10, 64); err == nil {
				if durableByNodeIdx[ni] == nil {
					durableByNodeIdx[ni] = make(map[uint64]bool)
				}
				durableByNodeIdx[ni][idx] = true
			}
		}
	}
	if err := sc.Err(); err != nil {
		rep.Issues = append(rep.Issues, TraceIssue{Code: "SCAN_ERROR", Detail: err.Error()})
	}

	for _, seqs := range seqsByNodeInc {
		sort.Slice(seqs, func(i, j int) bool { return seqs[i] < seqs[j] })
		for i := 1; i < len(seqs); i++ {
			if seqs[i] > seqs[i-1]+1 {
				rep.SeqGaps++
			}
		}
	}

	if requireSyncBeforeCommit {
		for _, ev := range events {
			if ev.Event == "raft.commit.advanced" && ev.Index != "" {
				ni := ev.NodeID + "/" + ev.Incarnation
				if idx, err := strconv.ParseUint(ev.Index, 10, 64); err == nil && idx > 0 {
					if !durableByNodeIdx[ni][idx] {
						rep.Issues = append(rep.Issues, TraceIssue{
							Code:   "MISSING_DURABLE_APPEND",
							Detail: fmt.Sprintf("%s commit advanced to %d without observed durable append", ni, idx),
						})
					}
				}
			}
		}
	}

	rep.Valid = len(rep.Issues) == 0
	return rep
}

// CheckCrossNodeWallClockRefused rejects computing causal durations by subtracting
// wall-clock timestamps from two different nodes (P13-INV-04).
func CheckCrossNodeWallClockRefused(nodeA, nodeB string) error {
	if nodeA != nodeB {
		return fmt.Errorf("evidence: cross-node wall-clock duration prohibited (%s vs %s); use single-controller monotonic clock", nodeA, nodeB)
	}
	return nil
}

// HistoryOp represents one client operation recorded on a single controller monotonic clock.
type HistoryOp struct {
	ID              string `json:"id"`
	Kind            string `json:"kind"` // "write" | "strong_read"
	InvokeNS        int64  `json:"invoke_ns"`
	CompleteNS      int64  `json:"complete_ns"`
	Ambiguous       bool   `json:"ambiguous,omitempty"`
	AcceptedVersion uint64 `json:"accepted_version,omitempty"`
	ReadSnapshotVer uint64 `json:"read_snapshot_ver,omitempty"`
}

// CheckReadLinearizability verifies strong reads against completed prior writes on
// a single monotonic clock domain. Ambiguous writes remain eligible without dropping.
// Rejects stale strong reads that return a snapshot version strictly below any
// write that completed BEFORE the read was invoked.
func CheckReadLinearizability(ops []HistoryOp) error {
	for _, op := range ops {
		if op.CompleteNS < op.InvokeNS {
			return fmt.Errorf("evidence: negative duration on op %s", op.ID)
		}
	}
	// Check duplicate accepted version for distinct write IDs.
	seenWriteVer := make(map[uint64]string)
	for _, w := range ops {
		if w.Kind != "write" || w.AcceptedVersion == 0 {
			continue
		}
		if prev, dup := seenWriteVer[w.AcceptedVersion]; dup && prev != w.ID {
			return fmt.Errorf("evidence: duplicate accepted effect at version %d (%s vs %s)", w.AcceptedVersion, prev, w.ID)
		}
		seenWriteVer[w.AcceptedVersion] = w.ID
	}
	// Check every strong read observes >= max version of all writes completing strictly before read invocation.
	for _, rd := range ops {
		if rd.Kind != "strong_read" {
			continue
		}
		var maxPrior uint64
		var priorID string
		for _, w := range ops {
			if w.Kind == "write" && w.AcceptedVersion > 0 && w.CompleteNS <= rd.InvokeNS {
				if w.AcceptedVersion > maxPrior {
					maxPrior = w.AcceptedVersion
					priorID = w.ID
				}
			}
		}
		if rd.ReadSnapshotVer < maxPrior {
			return fmt.Errorf("evidence: stale strong read %s saw snapshot %d < prior completed write %s at version %d",
				rd.ID, rd.ReadSnapshotVer, priorID, maxPrior)
		}
	}
	return nil
}

// ScanForSecrets checks text blobs for forbidden synthetic sentinel secret markers.
func ScanForSecrets(blobs map[string][]byte, markers []string) []string {
	var leaks []string
	for name, b := range blobs {
		for _, m := range markers {
			if m != "" && bytes.Contains(b, []byte(m)) {
				leaks = append(leaks, fmt.Sprintf("%s contains marker %q", name, m))
			}
		}
	}
	sort.Strings(leaks)
	return leaks
}

// HashFile returns the lowercase SHA-256 hex digest of a regular file.
func HashFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
