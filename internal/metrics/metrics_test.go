package metrics

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestP13MET01_02_03_04_ExpositionCardinalityAndBuckets(t *testing.T) {
	r := NewRegistry(DefaultMaxSeries)
	maxPossible := r.MaxPossibleSeries()
	if maxPossible > DefaultMaxSeries {
		t.Fatalf("baseline max possible series %d exceeds budget %d", maxPossible, DefaultMaxSeries)
	}

	// Untrusted dynamic labels MUST be rejected without allocating series.
	before := r.SeriesCount()
	for i := 0; i < 500; i++ {
		if err := r.IncCounter("veritydb_read_requests_total", 1, fmt.Sprintf("client-%d", i), "ok"); err == nil {
			t.Fatalf("expected dynamic label rejection")
		}
	}
	if r.SeriesCount() != before || r.LabelRejections() != 500 {
		t.Fatalf("rejected labels leaked series or miscounted: series=%d rejects=%d", r.SeriesCount(), r.LabelRejections())
	}

	// Histogram boundaries: exact upper bound inclusive, negative rejected.
	if err := r.ObserveDurationSec("veritydb_read_duration_seconds", -0.01, "LINEARIZABLE"); err == nil {
		t.Fatalf("expected negative duration rejection")
	}
	if r.NegativeDurationRejections() != 1 {
		t.Fatalf("expected 1 negative duration rejection")
	}
	_ = r.ObserveDurationSec("veritydb_read_duration_seconds", 0, "LINEARIZABLE")
	_ = r.ObserveDurationSec("veritydb_read_duration_seconds", 0.001, "LINEARIZABLE")
	_ = r.ObserveDurationSec("veritydb_read_duration_seconds", 0.0011, "LINEARIZABLE")
	_ = r.ObserveDurationSec("veritydb_read_duration_seconds", 99.0, "LINEARIZABLE")

	_ = r.IncCounter("veritydb_transaction_decisions_total", 1, "accepted_new")
	_ = r.IncCounter("veritydb_transaction_decisions_total", 2, "accepted_replay")
	_ = r.SetGauge("veritydb_raft_term", 5)

	raw, err := r.Encode(DefaultMaxScrapeBytes)
	if err != nil {
		t.Fatalf("Encode: %v", err)
	}
	samples, _, types, err := ParseExposition(raw)
	if err != nil {
		t.Fatalf("ParseExposition: %v\n%s", err, raw)
	}
	if types["veritydb_read_duration_seconds"] != "histogram" {
		t.Fatalf("missing histogram TYPE")
	}
	vals := map[string]float64{}
	for _, s := range samples {
		vals[s.FullName] = s.Value
	}
	if vals[`veritydb_read_duration_seconds_bucket{mode="LINEARIZABLE",le="0.001"}`] != 2 {
		t.Fatalf("expected 2 samples <= 0.001, got %v", vals[`veritydb_read_duration_seconds_bucket{mode="LINEARIZABLE",le="0.001"}`])
	}
	if vals[`veritydb_read_duration_seconds_bucket{mode="LINEARIZABLE",le="+Inf"}`] != 4 {
		t.Fatalf("expected 4 samples in +Inf, got %v", vals[`veritydb_read_duration_seconds_bucket{mode="LINEARIZABLE",le="+Inf"}`])
	}
	if vals[`veritydb_read_duration_seconds_count{mode="LINEARIZABLE"}`] != 4 {
		t.Fatalf("expected count=4")
	}

	// Oversized output cap must fail instead of truncating.
	if _, err := r.Encode(32); err == nil {
		t.Fatalf("expected scrape byte cap error")
	}

	// Method restriction on Handler.
	h := r.Handler(nil)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/metrics", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 for POST /metrics, got %d", rec.Code)
	}
}

func FuzzMetricLabels(f *testing.F) {
	f.Add("LINEARIZABLE", "ok")
	f.Add("bad\nlabel", "x")
	f.Fuzz(func(_ *testing.T, mode, outcome string) {
		r := NewRegistry(DefaultMaxSeries)
		_ = r.IncCounter("veritydb_read_requests_total", 1, mode, outcome)
	})
}
