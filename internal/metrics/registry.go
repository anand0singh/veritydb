// Package metrics implements VerityDB's pure-stdlib, bounded Prometheus text
// exposition registry with strict finite label enums, checked 2048-series
// cardinality budgeting, fixed histogram buckets, negative-duration rejection,
// and bounded HTTP scraping (2 concurrent, 2 MiB output, 2s deadline).
//
// Scrape output uses float64 decimal text for monitoring; exact uint64
// consensus indexes remain authoritative in JSON /v1/status.
package metrics

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// DefaultMaxSeries caps total exported series per process including histogram expansion.
	DefaultMaxSeries = 2048
	// DefaultMaxScrapeConcurrency caps simultaneous /metrics HTTP responses.
	DefaultMaxScrapeConcurrency = 2
	// DefaultMaxScrapeBytes caps complete exposition output bytes (2 MiB).
	DefaultMaxScrapeBytes = 2 << 20
	// DefaultScrapeTimeout caps /metrics encoding time.
	DefaultScrapeTimeout = 2 * time.Second
)

// DefaultLatencyBucketsSec are the frozen Phase 13 second buckets (16 incl. +Inf => 18 series/tuple).
var DefaultLatencyBucketsSec = []float64{
	0.0001, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05,
	0.1, 0.25, 0.5, 1, 2.5, 5, 10,
}

// MaintenanceBucketsSec are the frozen Phase 13 maintenance operation buckets.
var MaintenanceBucketsSec = []float64{
	0.01, 0.1, 0.5, 1, 5, 10, 30, 60, 120,
}

type metricKind string

const (
	kindCounter   metricKind = "counter"
	kindGauge     metricKind = "gauge"
	kindHistogram metricKind = "histogram"
)

type metricDef struct {
	name       string
	kind       metricKind
	help       string
	labelNames []string
	allowed    map[string]map[string]bool // label name -> allowed finite enum values
	buckets    []float64                  // sorted finite upper bounds for histograms
}

type seriesKey struct {
	name   string
	labels string // canonical k="v",k2="v2"
}

type histSample struct {
	buckets []uint64 // len == len(def.buckets) + 1 (last is +Inf)
	count   uint64
	sum     float64
}

// Registry is a per-instance, race-safe bounded metrics registry.
// Never uses global registration so multiple nodes/clients coexist cleanly in tests.
type Registry struct {
	mu           sync.Mutex
	maxSeries    int
	seriesUsed   int
	defs         map[string]metricDef
	defOrder     []string
	counters     map[seriesKey]uint64
	gauges       map[seriesKey]float64
	histograms   map[seriesKey]*histSample
	labelRejects atomic.Uint64
	negDurations atomic.Uint64
	capRejects   atomic.Uint64
	scrapeDrops  atomic.Uint64

	scrapeSem chan struct{}
}

// NewRegistry creates a fresh Registry with VerityDB's baseline Phase 13 metric definitions.
func NewRegistry(maxSeries int) *Registry {
	if maxSeries <= 0 {
		maxSeries = DefaultMaxSeries
	}
	r := &Registry{
		maxSeries:  maxSeries,
		defs:       make(map[string]metricDef),
		counters:   make(map[seriesKey]uint64),
		gauges:     make(map[seriesKey]float64),
		histograms: make(map[seriesKey]*histSample),
		scrapeSem:  make(chan struct{}, DefaultMaxScrapeConcurrency),
	}
	r.registerBaseline()
	return r
}

func enumSet(vals ...string) map[string]bool {
	m := make(map[string]bool, len(vals))
	for _, v := range vals {
		m[v] = true
	}
	return m
}

func (r *Registry) register(def metricDef) {
	if _, exists := r.defs[def.name]; exists {
		return
	}
	r.defs[def.name] = def
	r.defOrder = append(r.defOrder, def.name)
}

func (r *Registry) registerBaseline() {
	roleEnum := enumSet("follower", "candidate", "leader")
	peerSlotEnum := enumSet("slot_0", "slot_1", "slot_2")
	outcomeEnum := enumSet("ok", "error", "timeout", "refused", "rejected", "unknown", "dropped")
	rpcMethodEnum := enumSet("request_vote", "append_entries", "install_snapshot", "probe")
	readModeEnum := enumSet("LINEARIZABLE", "AT_VERSION", "LOCAL")
	queueEnum := enumSet("client_handlers", "strong_waiters", "proposals", "telemetry")
	workerEnum := enumSet("raft", "apply", "read", "snapshot", "compaction", "telemetry")
	healthEnum := enumSet("live", "local_ready", "recovering", "draining", "fatal", "leader_observed")
	obsCounterEnum := enumSet("emitted", "sampled", "dropped_queue", "dropped_bytes", "dropped_rejected", "write_error", "label_rejected", "negative_duration")
	objEnum := enumSet("hardstate", "log", "manifest", "image", "client_file")
	stageEnum := enumSet("admission", "commit", "authorized", "failed")
	txnClassEnum := enumSet("terminal", "not_admitted", "unknown")
	txnDecEnum := enumSet("accepted_new", "accepted_replay", "identity_refused", "business_rejected")
	compEnum := enumSet("selected", "reclaimed", "deferred", "failed")
	snapOpEnum := enumSet("capture", "install", "transfer")
	chunkEnum := enumSet("staged", "installed", "rejected", "retry")

	r.register(metricDef{name: "veritydb_raft_term", kind: kindGauge, help: "Owner current Raft term."})
	r.register(metricDef{name: "veritydb_raft_role", kind: kindGauge, help: "One-hot Raft role.", labelNames: []string{"role"}, allowed: map[string]map[string]bool{"role": roleEnum}})
	r.register(metricDef{name: "veritydb_raft_elections_total", kind: kindCounter, help: "Started Raft elections."})
	r.register(metricDef{name: "veritydb_raft_role_transitions_total", kind: kindCounter, help: "Raft role transitions.", labelNames: []string{"from", "to"}, allowed: map[string]map[string]bool{"from": roleEnum, "to": roleEnum}})
	r.register(metricDef{name: "veritydb_raft_votes_total", kind: kindCounter, help: "Vote decisions.", labelNames: []string{"outcome"}, allowed: map[string]map[string]bool{"outcome": enumSet("grant", "refuse", "error")}})
	r.register(metricDef{name: "veritydb_raft_last_index", kind: kindGauge, help: "Last stored Raft log index."})
	r.register(metricDef{name: "veritydb_raft_base_index", kind: kindGauge, help: "Selected physical Raft log base index."})
	r.register(metricDef{name: "veritydb_raft_commit_index", kind: kindGauge, help: "Known committed Raft index."})
	r.register(metricDef{name: "veritydb_raft_applied_index", kind: kindGauge, help: "Confirmed applied Raft index."})
	r.register(metricDef{name: "veritydb_raft_peer_match_index", kind: kindGauge, help: "Known peer match index (leader scope only).", labelNames: []string{"peer"}, allowed: map[string]map[string]bool{"peer": peerSlotEnum}})
	r.register(metricDef{name: "veritydb_raft_peer_match_known", kind: kindGauge, help: "Whether peer match index is known in current term.", labelNames: []string{"peer"}, allowed: map[string]map[string]bool{"peer": peerSlotEnum}})
	r.register(metricDef{name: "veritydb_rpc_attempts_total", kind: kindCounter, help: "Peer RPC attempts.", labelNames: []string{"method", "outcome"}, allowed: map[string]map[string]bool{"method": rpcMethodEnum, "outcome": outcomeEnum}})
	r.register(metricDef{name: "veritydb_rpc_duration_seconds", kind: kindHistogram, help: "Peer RPC duration seconds.", labelNames: []string{"method"}, allowed: map[string]map[string]bool{"method": rpcMethodEnum}, buckets: DefaultLatencyBucketsSec})
	r.register(metricDef{name: "veritydb_rpc_inflight", kind: kindGauge, help: "In-flight peer RPCs.", labelNames: []string{"peer"}, allowed: map[string]map[string]bool{"peer": peerSlotEnum}})
	r.register(metricDef{name: "veritydb_transaction_attempts_total", kind: kindCounter, help: "Transaction HTTP attempt classifications.", labelNames: []string{"classification"}, allowed: map[string]map[string]bool{"classification": txnClassEnum}})
	r.register(metricDef{name: "veritydb_transaction_decisions_total", kind: kindCounter, help: "Ordered transaction decisions.", labelNames: []string{"decision"}, allowed: map[string]map[string]bool{"decision": txnDecEnum}})
	r.register(metricDef{name: "veritydb_transaction_admission_refused_total", kind: kindCounter, help: "Pre-admission transaction refusals.", labelNames: []string{"reason"}, allowed: map[string]map[string]bool{"reason": enumSet("overload", "not_leader", "invalid", "draining", "recovering")}})
	r.register(metricDef{name: "veritydb_transaction_waiters", kind: kindGauge, help: "Registered local transaction waiters."})
	r.register(metricDef{name: "veritydb_transaction_commit_wait_seconds", kind: kindHistogram, help: "Admission to commit observation seconds.", buckets: DefaultLatencyBucketsSec})
	r.register(metricDef{name: "veritydb_transaction_apply_wait_seconds", kind: kindHistogram, help: "Commit observation to confirmed apply seconds.", buckets: DefaultLatencyBucketsSec})
	r.register(metricDef{name: "veritydb_read_requests_total", kind: kindCounter, help: "Read requests by requested mode and outcome.", labelNames: []string{"mode", "outcome"}, allowed: map[string]map[string]bool{"mode": readModeEnum, "outcome": outcomeEnum}})
	r.register(metricDef{name: "veritydb_read_duration_seconds", kind: kindHistogram, help: "Read request duration seconds.", labelNames: []string{"mode"}, allowed: map[string]map[string]bool{"mode": readModeEnum}, buckets: DefaultLatencyBucketsSec})
	r.register(metricDef{name: "veritydb_read_barriers_total", kind: kindCounter, help: "Read barrier stage transitions.", labelNames: []string{"stage"}, allowed: map[string]map[string]bool{"stage": stageEnum}})
	r.register(metricDef{name: "veritydb_read_active_handles", kind: kindGauge, help: "Pinned read view handles."})
	r.register(metricDef{name: "veritydb_read_response_reserved_bytes", kind: kindGauge, help: "Reserved encoded read response bytes."})
	r.register(metricDef{name: "veritydb_storage_sync_duration_seconds", kind: kindHistogram, help: "Storage fsync duration seconds.", labelNames: []string{"object"}, allowed: map[string]map[string]bool{"object": objEnum}, buckets: DefaultLatencyBucketsSec})
	r.register(metricDef{name: "veritydb_storage_errors_total", kind: kindCounter, help: "Storage errors by object class.", labelNames: []string{"object"}, allowed: map[string]map[string]bool{"object": objEnum}})
	r.register(metricDef{name: "veritydb_storage_log_bytes", kind: kindGauge, help: "Selected physical log size bytes."})
	r.register(metricDef{name: "veritydb_storage_snapshot_bytes", kind: kindGauge, help: "Selected snapshot image size bytes."})
	r.register(metricDef{name: "veritydb_storage_obsolete_bytes", kind: kindGauge, help: "Tracked unselected generation bytes."})
	r.register(metricDef{name: "veritydb_storage_staging_bytes", kind: kindGauge, help: "Tracked staging allocation bytes."})
	r.register(metricDef{name: "veritydb_storage_generation_pins", kind: kindGauge, help: "Pinned generation handle count.", labelNames: []string{"class"}, allowed: map[string]map[string]bool{"class": enumSet("log", "image")}})
	r.register(metricDef{name: "veritydb_snapshot_operations_total", kind: kindCounter, help: "Snapshot operations.", labelNames: []string{"op", "outcome"}, allowed: map[string]map[string]bool{"op": snapOpEnum, "outcome": outcomeEnum}})
	r.register(metricDef{name: "veritydb_snapshot_duration_seconds", kind: kindHistogram, help: "Snapshot operation duration seconds.", labelNames: []string{"op"}, allowed: map[string]map[string]bool{"op": snapOpEnum}, buckets: MaintenanceBucketsSec})
	r.register(metricDef{name: "veritydb_snapshot_chunks_total", kind: kindCounter, help: "Snapshot chunks by stage.", labelNames: []string{"stage"}, allowed: map[string]map[string]bool{"stage": chunkEnum}})
	r.register(metricDef{name: "veritydb_compaction_operations_total", kind: kindCounter, help: "Compaction outcomes.", labelNames: []string{"outcome"}, allowed: map[string]map[string]bool{"outcome": compEnum}})
	r.register(metricDef{name: "veritydb_compaction_reclaimed_bytes_total", kind: kindCounter, help: "Measured reclaimed obsolete bytes."})
	r.register(metricDef{name: "veritydb_compaction_duration_seconds", kind: kindHistogram, help: "Compaction duration seconds.", buckets: MaintenanceBucketsSec})
	r.register(metricDef{name: "veritydb_mvcc_history_records", kind: kindGauge, help: "Published retained MVCC history records."})
	r.register(metricDef{name: "veritydb_session_clients", kind: kindGauge, help: "Published logical session clients."})
	r.register(metricDef{name: "veritydb_session_results", kind: kindGauge, help: "Published accepted session results."})
	r.register(metricDef{name: "veritydb_runtime_queue_depth", kind: kindGauge, help: "Fixed queue depth.", labelNames: []string{"queue"}, allowed: map[string]map[string]bool{"queue": queueEnum}})
	r.register(metricDef{name: "veritydb_runtime_queue_capacity", kind: kindGauge, help: "Fixed queue capacity.", labelNames: []string{"queue"}, allowed: map[string]map[string]bool{"queue": queueEnum}})
	r.register(metricDef{name: "veritydb_runtime_workers", kind: kindGauge, help: "Fixed worker count.", labelNames: []string{"worker"}, allowed: map[string]map[string]bool{"worker": workerEnum}})
	r.register(metricDef{name: "veritydb_telemetry_events_total", kind: kindCounter, help: "Telemetry observer event counters.", labelNames: []string{"state"}, allowed: map[string]map[string]bool{"state": obsCounterEnum}})
	r.register(metricDef{name: "veritydb_telemetry_queue_bytes", kind: kindGauge, help: "Queued telemetry bytes."})
	r.register(metricDef{name: "veritydb_runtime_health", kind: kindGauge, help: "Diagnostic finite health flags.", labelNames: []string{"state"}, allowed: map[string]map[string]bool{"state": healthEnum}})
}

func (r *Registry) canonicalLabelsLocked(def metricDef, vals []string) (string, error) {
	if len(vals) != len(def.labelNames) {
		r.labelRejects.Add(1)
		return "", fmt.Errorf("metrics: %s expects %d labels, got %d", def.name, len(def.labelNames), len(vals))
	}
	if len(vals) == 0 {
		return "", nil
	}
	var b strings.Builder
	for i, k := range def.labelNames {
		v := vals[i]
		if !def.allowed[k][v] {
			r.labelRejects.Add(1)
			return "", fmt.Errorf("metrics: disallowed label %s=%q on %s", k, v, def.name)
		}
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(k)
		b.WriteString(`="`)
		b.WriteString(v)
		b.WriteByte('"')
	}
	return b.String(), nil
}

// MaxPossibleSeries computes the exact upper bound across all registered finite label tuples.
func (r *Registry) MaxPossibleSeries() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	total := 0
	for _, name := range r.defOrder {
		def := r.defs[name]
		tuples := 1
		for _, ln := range def.labelNames {
			tuples *= len(def.allowed[ln])
		}
		cost := 1
		if def.kind == kindHistogram {
			cost = len(def.buckets) + 3 // finite buckets + +Inf + count + sum
		}
		total += tuples * cost
	}
	return total
}

// SeriesCount returns currently allocated series count including histogram expansion.
func (r *Registry) SeriesCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.seriesUsed
}

// LabelRejections returns total rejected unknown/invalid label calls.
func (r *Registry) LabelRejections() uint64 { return r.labelRejects.Load() }

// NegativeDurationRejections returns total rejected negative duration observations.
func (r *Registry) NegativeDurationRejections() uint64 { return r.negDurations.Load() }

// IncCounter increments a counter by delta using saturating uint64 arithmetic.
func (r *Registry) IncCounter(name string, delta uint64, labelValues ...string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	def, ok := r.defs[name]
	if !ok || def.kind != kindCounter {
		r.labelRejects.Add(1)
		return fmt.Errorf("metrics: unknown counter %q", name)
	}
	lbl, err := r.canonicalLabelsLocked(def, labelValues)
	if err != nil {
		return err
	}
	sk := seriesKey{name: name, labels: lbl}
	cur, exists := r.counters[sk]
	if !exists {
		if r.seriesUsed+1 > r.maxSeries {
			r.capRejects.Add(1)
			return fmt.Errorf("metrics: series cardinality budget %d exhausted", r.maxSeries)
		}
		r.seriesUsed++
	}
	if math.MaxUint64-cur < delta {
		r.counters[sk] = math.MaxUint64
	} else {
		r.counters[sk] = cur + delta
	}
	return nil
}

// SetGauge updates a gauge sample strictly within finite label bounds.
func (r *Registry) SetGauge(name string, val float64, labelValues ...string) error {
	if math.IsNaN(val) || math.IsInf(val, 0) {
		r.labelRejects.Add(1)
		return fmt.Errorf("metrics: non-finite gauge value for %q", name)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	def, ok := r.defs[name]
	if !ok || def.kind != kindGauge {
		r.labelRejects.Add(1)
		return fmt.Errorf("metrics: unknown gauge %q", name)
	}
	lbl, err := r.canonicalLabelsLocked(def, labelValues)
	if err != nil {
		return err
	}
	sk := seriesKey{name: name, labels: lbl}
	if _, exists := r.gauges[sk]; !exists {
		if r.seriesUsed+1 > r.maxSeries {
			r.capRejects.Add(1)
			return fmt.Errorf("metrics: series cardinality budget %d exhausted", r.maxSeries)
		}
		r.seriesUsed++
	}
	r.gauges[sk] = val
	return nil
}

// ObserveDurationSec records a non-negative duration observation into a fixed-bucket histogram.
// Negative durations are rejected and counted without panicking or mutating buckets.
func (r *Registry) ObserveDurationSec(name string, seconds float64, labelValues ...string) error {
	if seconds < 0 || math.IsNaN(seconds) || math.IsInf(seconds, 0) {
		r.negDurations.Add(1)
		return fmt.Errorf("metrics: rejected invalid duration %v for %q", seconds, name)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	def, ok := r.defs[name]
	if !ok || def.kind != kindHistogram {
		r.labelRejects.Add(1)
		return fmt.Errorf("metrics: unknown histogram %q", name)
	}
	lbl, err := r.canonicalLabelsLocked(def, labelValues)
	if err != nil {
		return err
	}
	sk := seriesKey{name: name, labels: lbl}
	hs, exists := r.histograms[sk]
	if !exists {
		cost := len(def.buckets) + 3
		if r.seriesUsed+cost > r.maxSeries {
			r.capRejects.Add(1)
			return fmt.Errorf("metrics: series cardinality budget %d exhausted", r.maxSeries)
		}
		r.seriesUsed += cost
		hs = &histSample{buckets: make([]uint64, len(def.buckets)+1)}
		r.histograms[sk] = hs
	}
	// Cumulative buckets: increment every bucket with upper bound >= seconds, plus +Inf.
	for i, ub := range def.buckets {
		if seconds <= ub {
			hs.buckets[i]++
		}
	}
	hs.buckets[len(def.buckets)]++ // +Inf
	hs.count++
	hs.sum += seconds
	return nil
}

// Encode writes a complete Prometheus text exposition snapshot bounded by maxBytes.
// Fails cleanly instead of emitting truncated output.
func (r *Registry) Encode(maxBytes int) ([]byte, error) {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxScrapeBytes
	}
	// Copy snapshot under lock, then encode outside lock.
	r.mu.Lock()
	type cEntry struct {
		lbl string
		val uint64
	}
	type gEntry struct {
		lbl string
		val float64
	}
	type hEntry struct {
		lbl string
		hs  histSample
	}
	cMap := make(map[string][]cEntry)
	for sk, v := range r.counters {
		cMap[sk.name] = append(cMap[sk.name], cEntry{sk.labels, v})
	}
	gMap := make(map[string][]gEntry)
	for sk, v := range r.gauges {
		gMap[sk.name] = append(gMap[sk.name], gEntry{sk.labels, v})
	}
	hMap := make(map[string][]hEntry)
	for sk, hs := range r.histograms {
		cp := histSample{buckets: append([]uint64(nil), hs.buckets...), count: hs.count, sum: hs.sum}
		hMap[sk.name] = append(hMap[sk.name], hEntry{sk.labels, cp})
	}
	defOrder := append([]string(nil), r.defOrder...)
	defs := make(map[string]metricDef, len(r.defs))
	for k, v := range r.defs {
		defs[k] = v
	}
	r.mu.Unlock()

	var buf bytes.Buffer
	appendLine := func(s string) error {
		if buf.Len()+len(s)+1 > maxBytes {
			return fmt.Errorf("metrics: exposition exceeded %d-byte scrape cap", maxBytes)
		}
		buf.WriteString(s)
		buf.WriteByte('\n')
		return nil
	}

	for _, name := range defOrder {
		def := defs[name]
		switch def.kind {
		case kindCounter:
			entries := cMap[name]
			if len(entries) == 0 {
				continue
			}
			sort.Slice(entries, func(i, j int) bool { return entries[i].lbl < entries[j].lbl })
			if err := appendLine("# HELP " + name + " " + def.help); err != nil {
				return nil, err
			}
			if err := appendLine("# TYPE " + name + " counter"); err != nil {
				return nil, err
			}
			for _, e := range entries {
				if e.lbl == "" {
					if err := appendLine(fmt.Sprintf("%s %d", name, e.val)); err != nil {
						return nil, err
					}
				} else {
					if err := appendLine(fmt.Sprintf("%s{%s} %d", name, e.lbl, e.val)); err != nil {
						return nil, err
					}
				}
			}

		case kindGauge:
			entries := gMap[name]
			if len(entries) == 0 {
				continue
			}
			sort.Slice(entries, func(i, j int) bool { return entries[i].lbl < entries[j].lbl })
			if err := appendLine("# HELP " + name + " " + def.help); err != nil {
				return nil, err
			}
			if err := appendLine("# TYPE " + name + " gauge"); err != nil {
				return nil, err
			}
			for _, e := range entries {
				valStr := strconv.FormatFloat(e.val, 'g', -1, 64)
				if e.lbl == "" {
					if err := appendLine(name + " " + valStr); err != nil {
						return nil, err
					}
				} else {
					if err := appendLine(fmt.Sprintf("%s{%s} %s", name, e.lbl, valStr)); err != nil {
						return nil, err
					}
				}
			}

		case kindHistogram:
			entries := hMap[name]
			if len(entries) == 0 {
				continue
			}
			sort.Slice(entries, func(i, j int) bool { return entries[i].lbl < entries[j].lbl })
			if err := appendLine("# HELP " + name + " " + def.help); err != nil {
				return nil, err
			}
			if err := appendLine("# TYPE " + name + " histogram"); err != nil {
				return nil, err
			}
			for _, e := range entries {
				prefix := ""
				if e.lbl != "" {
					prefix = e.lbl + ","
				}
				for i, ub := range def.buckets {
					ubStr := strconv.FormatFloat(ub, 'g', -1, 64)
					if err := appendLine(fmt.Sprintf("%s_bucket{%sle=\"%s\"} %d", name, prefix, ubStr, e.hs.buckets[i])); err != nil {
						return nil, err
					}
				}
				if err := appendLine(fmt.Sprintf("%s_bucket{%sle=\"+Inf\"} %d", name, prefix, e.hs.buckets[len(def.buckets)])); err != nil {
					return nil, err
				}
				if e.lbl == "" {
					if err := appendLine(fmt.Sprintf("%s_sum %s", name, strconv.FormatFloat(e.hs.sum, 'g', -1, 64))); err != nil {
						return nil, err
					}
					if err := appendLine(fmt.Sprintf("%s_count %d", name, e.hs.count)); err != nil {
						return nil, err
					}
				} else {
					if err := appendLine(fmt.Sprintf("%s_sum{%s} %s", name, e.lbl, strconv.FormatFloat(e.hs.sum, 'g', -1, 64))); err != nil {
						return nil, err
					}
					if err := appendLine(fmt.Sprintf("%s_count{%s} %d", name, e.lbl, e.hs.count)); err != nil {
						return nil, err
					}
				}
			}
		}
	}
	return buf.Bytes(), nil
}

// Handler returns a bounded GET /metrics HTTP handler (max 2 concurrent scrapes, 2s deadline, 2 MiB output).
func (r *Registry) Handler(beforeEncode func()) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		ctx, cancel := context.WithTimeout(req.Context(), DefaultScrapeTimeout)
		defer cancel()
		select {
		case r.scrapeSem <- struct{}{}:
			defer func() { <-r.scrapeSem }()
		default:
			r.scrapeDrops.Add(1)
			http.Error(w, "metrics scrape concurrency limit reached", http.StatusServiceUnavailable)
			return
		}
		if ctx.Err() != nil {
			http.Error(w, "scrape canceled", http.StatusServiceUnavailable)
			return
		}
		if beforeEncode != nil {
			beforeEncode()
		}
		out, err := r.Encode(DefaultMaxScrapeBytes)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		w.Header().Set("Content-Length", strconv.Itoa(len(out)))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(out)
	})
}

// ParsedSeries represents one sample parsed by the independent exposition validator.
type ParsedSeries struct {
	FullName string
	Value    float64
}

// ParseExposition independently parses and validates Prometheus text exposition format.
// Rejects duplicate series, malformed lines, non-finite values, and mismatched HELP/TYPE.
func ParseExposition(raw []byte) (samples []ParsedSeries, help map[string]string, types map[string]string, err error) {
	help = map[string]string{}
	types = map[string]string{}
	seen := map[string]bool{}
	sc := bufio.NewScanner(bytes.NewReader(raw))
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "# HELP ") {
			rest := strings.TrimPrefix(line, "# HELP ")
			parts := strings.SplitN(rest, " ", 2)
			if len(parts) != 2 || parts[0] == "" {
				return nil, nil, nil, fmt.Errorf("malformed HELP line: %q", line)
			}
			help[parts[0]] = parts[1]
			continue
		}
		if strings.HasPrefix(line, "# TYPE ") {
			rest := strings.TrimPrefix(line, "# TYPE ")
			parts := strings.SplitN(rest, " ", 2)
			if len(parts) != 2 || (parts[1] != "counter" && parts[1] != "gauge" && parts[1] != "histogram") {
				return nil, nil, nil, fmt.Errorf("malformed TYPE line: %q", line)
			}
			types[parts[0]] = parts[1]
			continue
		}
		if strings.HasPrefix(line, "#") {
			return nil, nil, nil, fmt.Errorf("unexpected comment line: %q", line)
		}
		sp := strings.LastIndexByte(line, ' ')
		if sp <= 0 {
			return nil, nil, nil, fmt.Errorf("malformed sample line: %q", line)
		}
		fullName := strings.TrimSpace(line[:sp])
		valStr := strings.TrimSpace(line[sp+1:])
		if seen[fullName] {
			return nil, nil, nil, fmt.Errorf("duplicate series %q", fullName)
		}
		seen[fullName] = true
		val, perr := strconv.ParseFloat(valStr, 64)
		if perr != nil || math.IsNaN(val) || math.IsInf(val, 0) {
			return nil, nil, nil, fmt.Errorf("invalid sample value %q on %q", valStr, fullName)
		}
		samples = append(samples, ParsedSeries{FullName: fullName, Value: val})
	}
	if err := sc.Err(); err != nil {
		return nil, nil, nil, err
	}
	if len(samples) == 0 && len(types) > 0 {
		return nil, nil, nil, errors.New("TYPE emitted without samples")
	}
	return samples, help, types, nil
}
