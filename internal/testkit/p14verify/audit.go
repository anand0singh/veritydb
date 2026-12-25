package p14verify

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// TrialClass classifies a single acceptance-campaign attempt unambiguously.
type TrialClass string

const (
	TrialValidSuccess TrialClass = "VALID_SUCCESS"
	TrialValidTimeout TrialClass = "VALID_TIMEOUT"
	TrialValidFail    TrialClass = "VALID_FAIL"
	TrialInvalidCut   TrialClass = "INVALID_CUT"
	TrialBlocked      TrialClass = "BLOCKED"
	TrialSetupFail    TrialClass = "SETUP_FAIL"
)

// TrialRecord captures one immutable run of the post-ack leader-kill or exit-gated cohort.
type TrialRecord struct {
	RunID                  string     `json:"run_id"`
	Cohort                 string     `json:"cohort"` // "post_ack_target" | "exit_gated_fresh"
	TrialIndex             int        `json:"trial_index"`
	Seed                   int64      `json:"seed"`
	Revision               string     `json:"revision"`
	Environment            string     `json:"environment"`
	Classification         TrialClass `json:"classification"`
	InvalidReason          string     `json:"invalid_reason,omitempty"`
	Error                  string     `json:"error,omitempty"`
	ClusterID              string     `json:"cluster_id,omitempty"`
	InitVersion            uint64     `json:"init_version,omitempty"`
	TransferVersion        uint64     `json:"transfer_version,omitempty"`
	ReplayCarryVersion     uint64     `json:"replay_carry_version,omitempty"`
	OrigResultSHA256       string     `json:"orig_result_sha256,omitempty"`
	ReplayResultSHA256     string     `json:"replay_result_sha256,omitempty"`
	KilledLeader           string     `json:"killed_leader,omitempty"`
	SuccessorLeader        string     `json:"successor_leader,omitempty"`
	AckTerm                uint64     `json:"ack_term,omitempty"`
	FinalA                 int64      `json:"final_a,omitempty"`
	FinalB                 int64      `json:"final_b,omitempty"`
	FinalSum               string     `json:"final_sum,omitempty"`
	MutVerA                uint64     `json:"mut_ver_a,omitempty"`
	MutVerB                uint64     `json:"mut_ver_b,omitempty"`
	AcceptedEffectsForX1   int        `json:"accepted_effects_x1,omitempty"`
	ConflictRejected       bool       `json:"conflict_rejected,omitempty"`
	RejoinConverged        bool       `json:"rejoin_converged,omitempty"`
	FreshProbeFirstWasNew  bool       `json:"fresh_probe_first_was_new,omitempty"`
	FreshProbeEffectVer    uint64     `json:"fresh_probe_effect_ver,omitempty"`
	KillToAckDeltaNS       int64      `json:"kill_minus_ack_ns,omitempty"`
	ExitMinusKillNS        int64      `json:"exit_minus_kill_ns,omitempty"`
	LeaderMinusKillNS      *int64     `json:"leader_minus_kill_ns,omitempty"`
	ReplayMinusKillNS      *int64     `json:"replay_minus_kill_ns,omitempty"`
	FreshMinusKillNS       *int64     `json:"fresh_minus_kill_ns,omitempty"`
	FreshMinusExitNS       *int64     `json:"fresh_minus_exit_ns,omitempty"`
	FreshPrecededExitObs   bool       `json:"fresh_preceded_exit_obs,omitempty"`
	RoleChangedBeforeKill  bool       `json:"role_changed_before_kill,omitempty"`
	WrongMemberKilled      bool       `json:"wrong_member_killed,omitempty"`
	ProbeDispatchedPreKill bool       `json:"probe_dispatched_pre_kill,omitempty"`
	FaultHookMissed        bool       `json:"fault_hook_missed,omitempty"`
	CleanupOK              bool       `json:"cleanup_ok"`
	InvariantsPassed       []string   `json:"invariants_passed,omitempty"`
	InvariantsFailed       []string   `json:"invariants_failed,omitempty"`
}

// ClassifyTrial applies FTTDB-P14-01 §2.3 & §6.3 classification rules deterministically.
func ClassifyTrial(t TrialRecord, timedOut, correctnessFail, setupFail, blocked bool) (TrialClass, string) {
	if blocked {
		return TrialBlocked, t.InvalidReason
	}
	if setupFail {
		return TrialSetupFail, t.Error
	}
	if t.FaultHookMissed {
		return TrialInvalidCut, "fault_hook_missed"
	}
	if t.WrongMemberKilled {
		return TrialInvalidCut, "wrong_member_killed"
	}
	if t.RoleChangedBeforeKill {
		return TrialInvalidCut, "role_changed_before_kill"
	}
	if t.ProbeDispatchedPreKill {
		return TrialInvalidCut, "probe_dispatched_before_kill"
	}
	if correctnessFail || len(t.InvariantsFailed) > 0 {
		return TrialValidFail, "correctness_violation"
	}
	if timedOut {
		return TrialValidTimeout, "availability_timeout"
	}
	return TrialValidSuccess, ""
}

// CohortSummary aggregates non-overlapping counts and separate monotonic distributions.
type CohortSummary struct {
	Cohort                    string          `json:"cohort"`
	TargetValidRequired       int             `json:"target_valid_required"`
	Planned                   int             `json:"planned"`
	Attempted                 int             `json:"attempted"`
	ValidCount                int             `json:"valid_count"`
	SuccessCount              int             `json:"success_count"`
	TimeoutCount              int             `json:"timeout_count"`
	FailCount                 int             `json:"fail_count"`
	InvalidCutCount           int             `json:"invalid_cut_count"`
	BlockedCount              int             `json:"blocked_count"`
	SetupFailCount            int             `json:"setup_fail_count"`
	FreshPrecededExitCount    int             `json:"fresh_preceded_exit_count"`
	KilledLeaderDist          map[string]int  `json:"killed_leader_dist"`
	SuccessorLeaderDist       map[string]int  `json:"successor_leader_dist"`
	ReplayMinusKillStats      DurationSummary `json:"replay_minus_kill"`
	FreshMinusKillStats       DurationSummary `json:"fresh_minus_kill"`
	FreshMinusExitAfterExit   DurationSummary `json:"fresh_minus_exit_after_exit_only"`
	MeetsMasterMedianTarget2s *bool           `json:"meets_master_median_lt_2s"`
	MeetsMasterP95Target5s    *bool           `json:"meets_master_p95_lt_5s"`
	GateDecision              string          `json:"gate_decision"` // GO | NO-GO
	GateReasons               []string        `json:"gate_reasons,omitempty"`
}

// RecomputeAcceptanceSummary independently audits raw TrialRecords, refusing
// duplicates, mixed cohorts, or missing outcomes.
func RecomputeAcceptanceSummary(cohort string, planned, targetValid int, trials []TrialRecord) (CohortSummary, error) {
	sum := CohortSummary{
		Cohort:              cohort,
		TargetValidRequired: targetValid,
		Planned:             planned,
		Attempted:           len(trials),
		KilledLeaderDist:    make(map[string]int),
		SuccessorLeaderDist: make(map[string]int),
	}
	seenIDs := make(map[string]bool, len(trials))
	var replayVals, freshKillVals, freshExitVals []int64
	var timeouts, fails, invalids int

	for _, tr := range trials {
		if tr.RunID == "" {
			return CohortSummary{}, errors.New("p14verify: trial record missing run_id")
		}
		if seenIDs[tr.RunID] {
			return CohortSummary{}, fmt.Errorf("p14verify: duplicate trial run_id %q", tr.RunID)
		}
		seenIDs[tr.RunID] = true
		if tr.Cohort != cohort {
			return CohortSummary{}, fmt.Errorf("p14verify: trial %s cohort mismatch %q != %q", tr.RunID, tr.Cohort, cohort)
		}
		switch tr.Classification {
		case TrialValidSuccess:
			sum.ValidCount++
			sum.SuccessCount++
			if tr.KilledLeader != "" {
				sum.KilledLeaderDist[tr.KilledLeader]++
			}
			if tr.SuccessorLeader != "" {
				sum.SuccessorLeaderDist[tr.SuccessorLeader]++
			}
			if tr.ReplayMinusKillNS != nil {
				replayVals = append(replayVals, *tr.ReplayMinusKillNS)
			}
			if tr.FreshMinusKillNS != nil {
				freshKillVals = append(freshKillVals, *tr.FreshMinusKillNS)
			}
			if tr.FreshMinusExitNS != nil {
				if *tr.FreshMinusExitNS < 0 {
					sum.FreshPrecededExitCount++
				} else {
					freshExitVals = append(freshExitVals, *tr.FreshMinusExitNS)
				}
			}
			if tr.Cohort == "post_ack_target" {
				if tr.FinalA != 875 || tr.FinalB != 425 || tr.FinalSum != "1300" || tr.MutVerA != tr.TransferVersion || tr.MutVerB != tr.TransferVersion || tr.ReplayCarryVersion <= tr.TransferVersion {
					return CohortSummary{}, fmt.Errorf("p14verify: trial %s marked VALID_SUCCESS with inconsistent post-ack fields", tr.RunID)
				}
				if tr.OrigResultSHA256 == "" || tr.OrigResultSHA256 != tr.ReplayResultSHA256 {
					return CohortSummary{}, fmt.Errorf("p14verify: trial %s result digest mismatch", tr.RunID)
				}
			}
		case TrialValidTimeout:
			sum.ValidCount++
			sum.TimeoutCount++
			timeouts++
		case TrialValidFail:
			sum.ValidCount++
			sum.FailCount++
			fails++
		case TrialInvalidCut:
			sum.InvalidCutCount++
			invalids++
		case TrialBlocked:
			sum.BlockedCount++
		case TrialSetupFail:
			sum.SetupFailCount++
		default:
			return CohortSummary{}, fmt.Errorf("p14verify: unknown classification %q on trial %s", tr.Classification, tr.RunID)
		}
	}

	var err error
	sum.ReplayMinusKillStats, err = SummarizeInt64Durations(cohort+"/replay_minus_kill", replayVals, timeouts, fails, invalids)
	if err != nil {
		return CohortSummary{}, err
	}
	sum.FreshMinusKillStats, err = SummarizeInt64Durations(cohort+"/fresh_minus_kill", freshKillVals, timeouts, fails, invalids)
	if err != nil {
		return CohortSummary{}, err
	}
	sum.FreshMinusExitAfterExit, err = SummarizeInt64Durations(cohort+"/fresh_minus_exit_after_exit_only", freshExitVals, timeouts, fails, invalids)
	if err != nil {
		return CohortSummary{}, err
	}
	if sum.FreshMinusExitAfterExit.MedianNS != nil && sum.FreshMinusExitAfterExit.P95NS != nil {
		mOK := *sum.FreshMinusExitAfterExit.MedianNS < float64(2_000_000_000)
		pOK := *sum.FreshMinusExitAfterExit.P95NS < int64(5_000_000_000)
		sum.MeetsMasterMedianTarget2s = &mOK
		sum.MeetsMasterP95Target5s = &pOK
	}

	if sum.FailCount > 0 {
		sum.GateReasons = append(sum.GateReasons, fmt.Sprintf("%d correctness failures", sum.FailCount))
	}
	if sum.TimeoutCount > 0 {
		sum.GateReasons = append(sum.GateReasons, fmt.Sprintf("%d availability timeouts", sum.TimeoutCount))
	}
	if sum.BlockedCount > 0 {
		sum.GateReasons = append(sum.GateReasons, fmt.Sprintf("%d blocked trials", sum.BlockedCount))
	}
	if sum.ValidCount < targetValid {
		sum.GateReasons = append(sum.GateReasons, fmt.Sprintf("valid trials %d < required %d", sum.ValidCount, targetValid))
	}
	if len(sum.GateReasons) == 0 {
		sum.GateDecision = "GO"
	} else {
		sum.GateDecision = "NO-GO"
	}
	return sum, nil
}

// CampaignManifest binds every Phase 14 artifact file under one immutable directory by SHA-256.
type CampaignManifest struct {
	SchemaVersion int               `json:"schema_version"`
	SpecID        string            `json:"spec_id"`
	CampaignID    string            `json:"campaign_id"`
	Revision      string            `json:"revision"`
	DirtyTree     bool              `json:"dirty_tree"`
	Environment   string            `json:"environment"`
	RequiredFiles []string          `json:"required_files"`
	FileSHA256    map[string]string `json:"file_sha256"`
	FileBytes     map[string]int64  `json:"file_bytes"`
	CleanupOK     bool              `json:"cleanup_ok"`
	NativeGate    string            `json:"native_gate"`
	OverallGate   string            `json:"overall_gate"`
}

// VerifyCampaignManifest verifies schema, required file presence, symlink exclusion,
// path confinement, exact byte length, and SHA-256 integrity for every listed file.
func VerifyCampaignManifest(dir string, m CampaignManifest) error {
	if m.SchemaVersion != 1 {
		return fmt.Errorf("p14verify: unsupported manifest schema_version %d", m.SchemaVersion)
	}
	if m.CampaignID == "" || m.Revision == "" {
		return errors.New("p14verify: manifest missing campaign_id or revision")
	}
	if len(m.FileSHA256) == 0 {
		return errors.New("p14verify: manifest lists zero files")
	}
	for _, req := range m.RequiredFiles {
		if _, ok := m.FileSHA256[req]; !ok {
			return fmt.Errorf("p14verify: required file %q omitted from manifest", req)
		}
	}
	absDir, err := filepath.Abs(dir)
	if err != nil {
		return err
	}
	for rel, wantHash := range m.FileSHA256 {
		clean := filepath.Clean(filepath.FromSlash(rel))
		if filepath.IsAbs(clean) || strings.HasPrefix(clean, "..") {
			return fmt.Errorf("p14verify: unsafe manifest path %q", rel)
		}
		full := filepath.Join(absDir, clean)
		info, serr := os.Lstat(full)
		if serr != nil {
			return fmt.Errorf("p14verify: missing manifest artifact %q: %w", rel, serr)
		}
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return fmt.Errorf("p14verify: artifact %q must be a regular non-symlink file", rel)
		}
		if wantLen, hasLen := m.FileBytes[rel]; hasLen && info.Size() != wantLen {
			return fmt.Errorf("p14verify: size mismatch on %q: got %d want %d", rel, info.Size(), wantLen)
		}
		b, rerr := os.ReadFile(full)
		if rerr != nil {
			return fmt.Errorf("p14verify: read artifact %q: %w", rel, rerr)
		}
		sum := sha256.Sum256(b)
		if got := hex.EncodeToString(sum[:]); got != wantHash {
			return fmt.Errorf("p14verify: sha256 mismatch on %q: got %s want %s", rel, got, wantHash)
		}
	}
	return nil
}

// LoadAndVerifyManifest reads manifest.json inside dir and verifies it independently.
func LoadAndVerifyManifest(dir string) (CampaignManifest, error) {
	raw, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		return CampaignManifest{}, err
	}
	var m CampaignManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		return CampaignManifest{}, err
	}
	return m, VerifyCampaignManifest(dir, m)
}
