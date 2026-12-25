package p14verify

import (
	"errors"
	"fmt"
	"sort"
)

// RawSample records one immutable monotonic-clock benchmark or recovery measurement.
type RawSample struct {
	RunID         string `json:"run_id"`
	Cohort        string `json:"cohort"`
	Workload      string `json:"workload"`
	Revision      string `json:"revision"`
	Environment   string `json:"environment"` // native_linux_ext4 | container | simulation
	OpID          string `json:"op_id"`
	OpKind        string `json:"op_kind"`
	DurationNS    int64  `json:"duration_ns"`
	Status        string `json:"status"` // "OK" | "TIMEOUT" | "FAIL" | "INVALID"
	BatchSize     int    `json:"batch_size,omitempty"`
	ValueBytes    int    `json:"value_bytes,omitempty"`
	KeyCount      int    `json:"key_count,omitempty"`
	AcceptedIsNew bool   `json:"accepted_is_new,omitempty"`
	Error         string `json:"error,omitempty"`
}

// DurationSummary computes exact integer-nanosecond statistics without rounding samples.
// When Count == 0, MinNS/MedianNS/P95NS/MaxNS are nil (never fabricated as zero).
type DurationSummary struct {
	Cohort       string   `json:"cohort"`
	Method       string   `json:"method"`
	Unit         string   `json:"unit"`
	Count        int      `json:"count"`
	TimeoutCount int      `json:"timeout_count"`
	FailedCount  int      `json:"failed_count"`
	InvalidCount int      `json:"invalid_count"`
	MinNS        *int64   `json:"min_ns"`
	MedianNS     *float64 `json:"median_ns"`
	P95NS        *int64   `json:"p95_ns"`
	MaxNS        *int64   `json:"max_ns"`
	MinMS        *float64 `json:"min_ms"`
	MedianMS     *float64 `json:"median_ms"`
	P95MS        *float64 `json:"p95_ms"`
	MaxMS        *float64 `json:"max_ms"`
}

// ErrNegativeDuration is returned when any sample records a negative elapsed duration.
var ErrNegativeDuration = errors.New("p14verify: negative duration sample")

// NearestRankIndex returns the 0-based index for nearest-rank percentile p (e.g. 95)
// over n >= 1 sorted elements using exact integer arithmetic: ceil((p*n)/100) - 1.
func NearestRankIndex(n, pct int) int {
	if n <= 0 {
		return -1
	}
	if pct <= 0 {
		return 0
	}
	if pct >= 100 {
		return n - 1
	}
	rank := (pct*n + 99) / 100
	if rank < 1 {
		rank = 1
	}
	if rank > n {
		rank = n
	}
	return rank - 1
}

// SummarizeDurations aggregates exact nonnegative OK durations while keeping
// timeouts, failures, and invalid cuts visible in separate counters.
func SummarizeDurations(cohort string, samples []RawSample) (DurationSummary, error) {
	out := DurationSummary{
		Cohort: cohort,
		Method: "nearest_rank_ceil_0.95n",
		Unit:   "ns",
	}
	if len(samples) == 0 {
		return out, nil
	}
	var baseEnv, baseRev, baseWork, baseCohort string
	okVals := make([]int64, 0, len(samples))
	for i, s := range samples {
		if i == 0 {
			baseEnv, baseRev, baseWork, baseCohort = s.Environment, s.Revision, s.Workload, s.Cohort
		} else {
			if s.Environment != baseEnv || s.Revision != baseRev || s.Workload != baseWork || s.Cohort != baseCohort {
				return DurationSummary{}, fmt.Errorf("p14verify: refused to pool incompatible cohorts (%s/%s/%s/%s vs %s/%s/%s/%s)",
					baseCohort, baseWork, baseRev, baseEnv, s.Cohort, s.Workload, s.Revision, s.Environment)
			}
		}
		if s.DurationNS < 0 && s.Status == "OK" {
			return DurationSummary{}, fmt.Errorf("%w on op %s (%d ns)", ErrNegativeDuration, s.OpID, s.DurationNS)
		}
		switch s.Status {
		case "OK":
			if s.DurationNS < 0 {
				return DurationSummary{}, fmt.Errorf("%w on op %s", ErrNegativeDuration, s.OpID)
			}
			okVals = append(okVals, s.DurationNS)
		case "TIMEOUT":
			out.TimeoutCount++
		case "FAIL":
			out.FailedCount++
		case "INVALID":
			out.InvalidCount++
		default:
			return DurationSummary{}, fmt.Errorf("p14verify: unknown sample status %q on op %s", s.Status, s.OpID)
		}
	}
	return finalizeSorted(out, okVals), nil
}

// SummarizeInt64Durations aggregates a raw slice of nonnegative nanosecond samples.
func SummarizeInt64Durations(cohort string, vals []int64, timeouts, failed, invalid int) (DurationSummary, error) {
	out := DurationSummary{
		Cohort:       cohort,
		Method:       "nearest_rank_ceil_0.95n",
		Unit:         "ns",
		TimeoutCount: timeouts,
		FailedCount:  failed,
		InvalidCount: invalid,
	}
	cp := make([]int64, len(vals))
	for i, v := range vals {
		if v < 0 {
			return DurationSummary{}, fmt.Errorf("%w at index %d (%d ns)", ErrNegativeDuration, i, v)
		}
		cp[i] = v
	}
	return finalizeSorted(out, cp), nil
}

func finalizeSorted(out DurationSummary, vals []int64) DurationSummary {
	n := len(vals)
	out.Count = n
	if n == 0 {
		return out
	}
	sort.Slice(vals, func(i, j int) bool { return vals[i] < vals[j] })
	minV := vals[0]
	maxV := vals[n-1]
	p95V := vals[NearestRankIndex(n, 95)]
	var med float64
	if n%2 == 1 {
		med = float64(vals[n/2])
	} else {
		// Avoid int64 overflow when summing two large central values.
		lo, hi := vals[n/2-1], vals[n/2]
		med = float64(lo) + float64(hi-lo)/2.0
	}
	minMS := float64(minV) / 1e6
	medMS := med / 1e6
	p95MS := float64(p95V) / 1e6
	maxMS := float64(maxV) / 1e6
	out.MinNS = &minV
	out.MedianNS = &med
	out.P95NS = &p95V
	out.MaxNS = &maxV
	out.MinMS = &minMS
	out.MedianMS = &medMS
	out.P95MS = &p95MS
	out.MaxMS = &maxMS
	return out
}

// SignedDiffNS computes a - b without clipping negative values to zero, and reports
// whether the difference is eligible for an after-exit-only nonnegative distribution.
func SignedDiffNS(a, b int64) (diff int64, afterExitEligible bool) {
	d := a - b
	return d, d >= 0
}
