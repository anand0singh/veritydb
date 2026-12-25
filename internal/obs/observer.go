// Package obs implements VerityDB's per-instance bounded structured NDJSON
// observer with strict field allowlisting, redaction, deterministic sampling
// (independent of Raft election RNG), nonblocking queueing, and owned segment
// rotation.
//
// Telemetry has ZERO consensus or recovery authority: losing, sampling, or
// failing to write an event never blocks or alters Raft, storage, or client
// decisions.
package obs

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// EventSchemaVersion is the current NDJSON event envelope version.
	EventSchemaVersion = 1

	// Reference operational limits (FTTDB-P13-01 §3.2).
	DefaultQueueRecords  = 4096
	DefaultQueueBytes    = 8 << 20  // 8 MiB queued encoded bytes
	DefaultMaxEventBytes = 4096     // 4 KiB per encoded JSON line
	DefaultSegmentBytes  = 16 << 20 // 16 MiB active segment cap
	DefaultMaxClosedSegs = 4        // at most 4 retained closed segments
	DefaultSampleRate    = 100      // 1 in 100 for high-volume success in sampled mode
	MaxDetailLen         = 256
	MaxTokenLen          = 64
)

// Mode selects observer verbosity per instance.
type Mode string

const (
	ModeDisabled Mode = "disabled"
	ModeSampled  Mode = "sampled"
	ModeDetailed Mode = "detailed"
)

// Valid reports whether m is a supported observer mode.
func (m Mode) Valid() bool {
	return m == ModeDisabled || m == ModeSampled || m == ModeDetailed
}

// Allowed canonical event names (FTTDB-P13-01 §3.1).
var allowedEvents = map[string]bool{
	"raft.election.started":         true,
	"raft.vote.persisted":           true,
	"raft.role.changed":             true,
	"raft.append.durable":           true,
	"raft.commit.advanced":          true,
	"rsm.entry.published":           true,
	"rsm.apply.confirmed":           true,
	"client.result.selected":        true,
	"client.response.completed":     true,
	"sdk.pending.durable":           true,
	"sdk.result.durable":            true,
	"sdk.receipt.acknowledged":      true,
	"read.barrier.authorized":       true,
	"read.snapshot.selected":        true,
	"snapshot.capture.completed":    true,
	"snapshot.install.selected":     true,
	"compaction.manifest.durable":   true,
	"storage.reclamation.completed": true,
	"runtime.admission.refused":     true,
	"runtime.lifecycle.transition":  true,
	"fault.action.observed":         true,
}

// High-volume success events eligible for deterministic sampling in ModeSampled.
// Failures, role transitions, votes, compaction, and fault actions are never sampled.
var highVolumeEvents = map[string]bool{
	"raft.append.durable":       true,
	"raft.commit.advanced":      true,
	"rsm.entry.published":       true,
	"rsm.apply.confirmed":       true,
	"client.response.completed": true,
	"read.snapshot.selected":    true,
}

// IsAllowedEvent reports whether name is in the canonical Phase 13 event vocabulary.
func IsAllowedEvent(name string) bool { return allowedEvents[name] }

// AllowedLevels enumerates permitted severity labels.
func IsAllowedLevel(level string) bool {
	return level == "info" || level == "warn" || level == "error"
}

// Event is the strictly typed, allowlisted NDJSON observation record.
// Exact uint64 identifiers use canonical decimal strings so JSON consumers never lose precision.
type Event struct {
	SchemaVersion int    `json:"schema_version"`
	Event         string `json:"event"`
	Level         string `json:"level"`
	TimeUTC       string `json:"time_utc"`
	Seq           uint64 `json:"seq"`
	Subsystem     string `json:"subsystem"`
	ClusterID     string `json:"cluster_id,omitempty"`
	NodeID        string `json:"node_id,omitempty"`
	Incarnation   string `json:"incarnation,omitempty"`
	Role          string `json:"role,omitempty"`
	FromRole      string `json:"from_role,omitempty"`
	ToRole        string `json:"to_role,omitempty"`
	Term          string `json:"term,omitempty"`
	OldTerm       string `json:"old_term,omitempty"`
	Index         string `json:"index,omitempty"`
	PriorIndex    string `json:"prior_index,omitempty"`
	OriginalVer   string `json:"original_version,omitempty"`
	BaseIndex     string `json:"base_index,omitempty"`
	SnapshotVer   string `json:"snapshot_version,omitempty"`
	ReclaimedB    string `json:"reclaimed_bytes,omitempty"`
	DurationNS    string `json:"duration_ns,omitempty"`
	AttemptTag    string `json:"attempt_tag,omitempty"`
	Mode          string `json:"mode,omitempty"`
	ServedMode    string `json:"served_mode,omitempty"`
	Decision      string `json:"decision,omitempty"`
	Reason        string `json:"reason,omitempty"`
	Detail        string `json:"detail,omitempty"`
	Durable       *bool  `json:"durable,omitempty"`
}

// Options configures a per-instance Observer.
type Options struct {
	Mode          Mode
	ClusterID     string
	NodeID        string
	Incarnation   uint64
	QueueRecords  int
	QueueBytes    int
	MaxEventBytes int
	SampleRate    uint64
	// Sink receives encoded NDJSON lines asynchronously when Dir is empty.
	Sink io.Writer
	// Dir enables owned, non-symlink rotating log files inside Dir.
	Dir           string
	SegmentBytes  int64
	MaxClosedSegs int
	// WallClock supplies UTC timestamps for human correlation (never for durations!).
	WallClock func() time.Time
	// MonoStart anchors monotonic elapsed calculations inside one clock domain.
	MonoStart time.Time
	// StrictNoDrop returns an error from Emit when queue is full (for dedicated test recorders only).
	StrictNoDrop bool
	// DrainTimeout bounds Close() draining.
	DrainTimeout time.Duration
}

// Stats exposes loss and volume counters without exposing any event payload.
type Stats struct {
	Emitted       uint64 `json:"emitted"`
	Sampled       uint64 `json:"sampled"`
	DroppedQueue  uint64 `json:"dropped_queue"`
	DroppedBytes  uint64 `json:"dropped_bytes"`
	DroppedReject uint64 `json:"dropped_rejected"`
	WriteErrors   uint64 `json:"write_errors"`
	QueuedBytes   int64  `json:"queued_bytes"`
	QueuedRecords int64  `json:"queued_records"`
	Rotations     uint64 `json:"rotations"`
	NegDurations  uint64 `json:"negative_durations"`
}

// Observer is a safe-for-concurrent-use, per-instance nonblocking event recorder.
type Observer struct {
	mode          Mode
	clusterID     string
	nodeID        string
	incarnation   string
	sampleRate    uint64
	maxEventBytes int
	queueBytesCap int
	strictNoDrop  bool
	wallClock     func() time.Time
	monoStart     time.Time
	drainTimeout  time.Duration

	seq         atomic.Uint64
	sampleIdx   atomic.Uint64
	emitted     atomic.Uint64
	sampled     atomic.Uint64
	dropQueue   atomic.Uint64
	dropBytes   atomic.Uint64
	dropReject  atomic.Uint64
	writeErrors atomic.Uint64
	queuedBytes atomic.Int64
	queuedRecs  atomic.Int64
	rotations   atomic.Uint64
	negDurs     atomic.Uint64

	queue  chan []byte
	stopCh chan struct{}
	doneCh chan struct{}

	mu     sync.Mutex
	closed bool
	sink   io.Writer
	rot    *rotatingFile
	// Prevents recursive error reporting inside writer errors.
	inErr atomic.Bool
}

// New creates a per-instance Observer. ModeDisabled creates no goroutines or files.
func New(opts Options) (*Observer, error) {
	mode := opts.Mode
	if mode == "" {
		mode = ModeDisabled
	}
	if !mode.Valid() {
		return nil, fmt.Errorf("obs: unsupported mode %q", mode)
	}
	qRecs := opts.QueueRecords
	if qRecs <= 0 {
		qRecs = DefaultQueueRecords
	}
	qBytes := opts.QueueBytes
	if qBytes <= 0 {
		qBytes = DefaultQueueBytes
	}
	maxEv := opts.MaxEventBytes
	if maxEv <= 0 {
		maxEv = DefaultMaxEventBytes
	}
	if maxEv < 256 {
		return nil, fmt.Errorf("obs: MaxEventBytes %d must be >= 256", maxEv)
	}
	sRate := opts.SampleRate
	if sRate == 0 {
		sRate = DefaultSampleRate
	}
	wc := opts.WallClock
	if wc == nil {
		wc = func() time.Time { return time.Now().UTC() }
	}
	ms := opts.MonoStart
	if ms.IsZero() {
		ms = time.Now()
	}
	dt := opts.DrainTimeout
	if dt <= 0 {
		dt = 2 * time.Second
	}

	o := &Observer{
		mode:          mode,
		clusterID:     sanitizeToken(opts.ClusterID, MaxTokenLen),
		nodeID:        sanitizeToken(opts.NodeID, MaxTokenLen),
		incarnation:   strconv.FormatUint(opts.Incarnation, 10),
		sampleRate:    sRate,
		maxEventBytes: maxEv,
		queueBytesCap: qBytes,
		strictNoDrop:  opts.StrictNoDrop,
		wallClock:     wc,
		monoStart:     ms,
		drainTimeout:  dt,
	}
	if mode == ModeDisabled {
		return o, nil
	}

	var w io.Writer = opts.Sink
	if opts.Dir != "" {
		segBytes := opts.SegmentBytes
		if segBytes <= 0 {
			segBytes = DefaultSegmentBytes
		}
		maxClosed := opts.MaxClosedSegs
		if maxClosed <= 0 {
			maxClosed = DefaultMaxClosedSegs
		}
		rf, err := newRotatingFile(opts.Dir, segBytes, maxClosed, &o.rotations)
		if err != nil {
			return nil, err
		}
		o.rot = rf
		w = rf
	}
	if w == nil {
		w = io.Discard
	}
	o.sink = w
	o.queue = make(chan []byte, qRecs)
	o.stopCh = make(chan struct{})
	o.doneCh = make(chan struct{})
	go o.drainLoop()
	return o, nil
}

// Mode returns the configured observer mode.
func (o *Observer) Mode() Mode {
	if o == nil {
		return ModeDisabled
	}
	return o.mode
}

// SafeDuration returns d if non-negative, otherwise records a negative-duration
// anomaly and returns 0 so clock jumps never produce negative latencies.
func (o *Observer) SafeDuration(d time.Duration) time.Duration {
	if d < 0 {
		if o != nil {
			o.negDurs.Add(1)
		}
		return 0
	}
	return d
}

// Emit validates, redacts, optionally samples, and nonblockingly enqueues ev.
// Always assigns a monotonic per-incarnation sequence number BEFORE enqueue so
// dropped or sampled records leave observable sequence gaps.
func (o *Observer) Emit(ev Event) error {
	if o == nil || o.mode == ModeDisabled {
		return nil
	}
	if !IsAllowedEvent(ev.Event) {
		o.dropReject.Add(1)
		return fmt.Errorf("obs: disallowed event name %q", ev.Event)
	}
	if ev.Level == "" {
		ev.Level = "info"
	}
	if !IsAllowedLevel(ev.Level) {
		o.dropReject.Add(1)
		return fmt.Errorf("obs: disallowed event level %q", ev.Level)
	}
	ev.SchemaVersion = EventSchemaVersion
	ev.Seq = o.seq.Add(1)
	if ev.TimeUTC == "" {
		ev.TimeUTC = o.wallClock().UTC().Format(time.RFC3339Nano)
	}
	if ev.ClusterID == "" {
		ev.ClusterID = o.clusterID
	}
	if ev.NodeID == "" {
		ev.NodeID = o.nodeID
	}
	if ev.Incarnation == "" {
		ev.Incarnation = o.incarnation
	}

	// Deterministic sampling strictly independent of Raft election RNG.
	if o.mode == ModeSampled && ev.Level == "info" && highVolumeEvents[ev.Event] {
		idx := o.sampleIdx.Add(1)
		if idx%o.sampleRate != 1 {
			o.sampled.Add(1)
			return nil
		}
	}

	// Sanitize every allowed textual field against control-char / log-line injection.
	ev.Subsystem = sanitizeToken(ev.Subsystem, MaxTokenLen)
	ev.ClusterID = sanitizeToken(ev.ClusterID, MaxTokenLen)
	ev.NodeID = sanitizeToken(ev.NodeID, MaxTokenLen)
	ev.Role = sanitizeToken(ev.Role, 32)
	ev.FromRole = sanitizeToken(ev.FromRole, 32)
	ev.ToRole = sanitizeToken(ev.ToRole, 32)
	ev.AttemptTag = sanitizeToken(ev.AttemptTag, MaxTokenLen)
	ev.Mode = sanitizeToken(ev.Mode, 32)
	ev.ServedMode = sanitizeToken(ev.ServedMode, 32)
	ev.Decision = sanitizeToken(ev.Decision, 48)
	ev.Reason = sanitizeToken(ev.Reason, MaxTokenLen)
	ev.Detail = sanitizeDetail(ev.Detail, MaxDetailLen)

	raw, err := json.Marshal(ev)
	if err != nil {
		o.dropReject.Add(1)
		return err
	}
	raw = append(raw, '\n')
	if len(raw) > o.maxEventBytes {
		// Truncate detail safely once; if still oversized, reject cleanly.
		ev.Detail = ""
		ev.Reason = "EVENT_TRUNCATED"
		raw, err = json.Marshal(ev)
		if err != nil {
			o.dropReject.Add(1)
			return err
		}
		raw = append(raw, '\n')
		if len(raw) > o.maxEventBytes {
			o.dropReject.Add(1)
			return fmt.Errorf("obs: encoded event size %d exceeds max %d", len(raw), o.maxEventBytes)
		}
	}

	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return errors.New("obs: observer closed")
	}
	newBytes := o.queuedBytes.Add(int64(len(raw)))
	if newBytes > int64(o.queueBytesCap) {
		o.queuedBytes.Add(-int64(len(raw)))
		o.dropBytes.Add(1)
		o.mu.Unlock()
		if o.strictNoDrop {
			return errors.New("obs: byte queue saturated (strict recorder)")
		}
		return nil
	}
	select {
	case o.queue <- raw:
		o.queuedRecs.Add(1)
		o.emitted.Add(1)
		o.mu.Unlock()
		return nil
	default:
		o.queuedBytes.Add(-int64(len(raw)))
		o.dropQueue.Add(1)
		o.mu.Unlock()
		if o.strictNoDrop {
			return errors.New("obs: record queue saturated (strict recorder)")
		}
		return nil
	}
}

func (o *Observer) drainLoop() {
	defer close(o.doneCh)
	for {
		select {
		case rec, ok := <-o.queue:
			if !ok {
				return
			}
			o.writeOne(rec)
		case <-o.stopCh:
			for {
				select {
				case rec, ok := <-o.queue:
					if !ok {
						return
					}
					o.writeOne(rec)
				default:
					return
				}
			}
		}
	}
}

func (o *Observer) writeOne(rec []byte) {
	o.queuedRecs.Add(-1)
	o.queuedBytes.Add(-int64(len(rec)))
	if _, err := o.sink.Write(rec); err != nil {
		if o.inErr.CompareAndSwap(false, true) {
			o.writeErrors.Add(1)
			o.inErr.Store(false)
		}
	}
}

// Stats returns a safe snapshot of observer counters.
func (o *Observer) Stats() Stats {
	if o == nil {
		return Stats{}
	}
	return Stats{
		Emitted:       o.emitted.Load(),
		Sampled:       o.sampled.Load(),
		DroppedQueue:  o.dropQueue.Load(),
		DroppedBytes:  o.dropBytes.Load(),
		DroppedReject: o.dropReject.Load(),
		WriteErrors:   o.writeErrors.Load(),
		QueuedBytes:   o.queuedBytes.Load(),
		QueuedRecords: o.queuedRecs.Load(),
		Rotations:     o.rotations.Load(),
		NegDurations:  o.negDurs.Load(),
	}
}

// Close stops new enqueues, drains buffered records up to DrainTimeout, and closes owned files.
func (o *Observer) Close() error {
	if o == nil || o.mode == ModeDisabled {
		return nil
	}
	o.mu.Lock()
	if o.closed {
		o.mu.Unlock()
		return nil
	}
	o.closed = true
	close(o.stopCh)
	o.mu.Unlock()

	select {
	case <-o.doneCh:
	case <-time.After(o.drainTimeout):
	}
	if o.rot != nil {
		return o.rot.Close()
	}
	return nil
}

func sanitizeToken(s string, maxLen int) string {
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s) && b.Len() < maxLen; i++ {
		c := s[i]
		if c >= 0x20 && c <= 0x7e && c != '\\' && c != '"' {
			b.WriteByte(c)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

func sanitizeDetail(s string, maxLen int) string {
	if s == "" {
		return ""
	}
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s) && b.Len() < maxLen; i++ {
		c := s[i]
		if c < 0x20 || c == 0x7f {
			b.WriteByte(' ')
			continue
		}
		b.WriteByte(c)
	}
	return strings.TrimSpace(b.String())
}

// ParseNDJSONLine strictly parses one NDJSON event line for tests and the evidence analyzer.
// Rejects unknown fields, trailing JSON values, invalid schema version, and disallowed event names.
func ParseNDJSONLine(line []byte) (Event, error) {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 {
		return Event{}, errors.New("empty NDJSON line")
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	dec.DisallowUnknownFields()
	var ev Event
	if err := dec.Decode(&ev); err != nil {
		return Event{}, err
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		return Event{}, errors.New("trailing token after NDJSON event")
	}
	if ev.SchemaVersion != EventSchemaVersion {
		return Event{}, fmt.Errorf("unsupported schema_version %d", ev.SchemaVersion)
	}
	if !IsAllowedEvent(ev.Event) {
		return Event{}, fmt.Errorf("disallowed event %q", ev.Event)
	}
	if !IsAllowedLevel(ev.Level) {
		return Event{}, fmt.Errorf("disallowed level %q", ev.Level)
	}
	if ev.Seq == 0 {
		return Event{}, errors.New("event seq must be >= 1")
	}
	if ev.TimeUTC == "" {
		return Event{}, errors.New("event time_utc required")
	}
	return ev, nil
}

// rotatingFile manages strictly owned telemetry segments inside one validated directory.
// Never follows symlinks and never deletes non-owned sibling files.
type rotatingFile struct {
	mu        sync.Mutex
	dir       string
	segBytes  int64
	maxClosed int
	rotCount  *atomic.Uint64
	file      *os.File
	curSize   int64
	seq       int
}

func newRotatingFile(dir string, segBytes int64, maxClosed int, rotCount *atomic.Uint64) (*rotatingFile, error) {
	info, err := os.Lstat(dir)
	if err != nil {
		if !os.IsNotExist(err) {
			return nil, err
		}
		if merr := os.MkdirAll(dir, 0o700); merr != nil {
			return nil, merr
		}
	} else {
		if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
			return nil, fmt.Errorf("obs: telemetry dir %q must be a real non-symlink directory", dir)
		}
	}
	rf := &rotatingFile{
		dir:       dir,
		segBytes:  segBytes,
		maxClosed: maxClosed,
		rotCount:  rotCount,
	}
	if err := rf.openActive(); err != nil {
		return nil, err
	}
	return rf, nil
}

func (rf *rotatingFile) activePath() string {
	return filepath.Join(rf.dir, "veritydb-telemetry.ndjson")
}

func (rf *rotatingFile) openActive() error {
	p := rf.activePath()
	if info, err := os.Lstat(p); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return fmt.Errorf("obs: refusing non-regular/symlink telemetry file %q", p)
		}
		rf.curSize = info.Size()
	} else {
		rf.curSize = 0
	}
	f, err := os.OpenFile(p, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	rf.file = f
	return nil
}

func (rf *rotatingFile) Write(p []byte) (int, error) {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.file == nil {
		return 0, errors.New("obs: telemetry file closed")
	}
	if rf.curSize > 0 && rf.curSize+int64(len(p)) > rf.segBytes {
		if err := rf.rotateLocked(); err != nil {
			return 0, err
		}
	}
	n, err := rf.file.Write(p)
	rf.curSize += int64(n)
	return n, err
}

func (rf *rotatingFile) rotateLocked() error {
	_ = rf.file.Close()
	rf.file = nil
	rf.seq++
	closedName := fmt.Sprintf("veritydb-telemetry.%06d.ndjson", rf.seq)
	if err := os.Rename(rf.activePath(), filepath.Join(rf.dir, closedName)); err != nil {
		return err
	}
	if rf.rotCount != nil {
		rf.rotCount.Add(1)
	}
	// Prune strictly owned closed segment names only.
	entries, err := os.ReadDir(rf.dir)
	if err == nil {
		var segs []string
		for _, e := range entries {
			n := e.Name()
			if strings.HasPrefix(n, "veritydb-telemetry.") && strings.HasSuffix(n, ".ndjson") && n != "veritydb-telemetry.ndjson" {
				segs = append(segs, n)
			}
		}
		sort.Strings(segs)
		for len(segs) > rf.maxClosed {
			victim := filepath.Join(rf.dir, segs[0])
			if info, serr := os.Lstat(victim); serr == nil && info.Mode().IsRegular() {
				_ = os.Remove(victim)
			}
			segs = segs[1:]
		}
	}
	return rf.openActive()
}

func (rf *rotatingFile) Close() error {
	rf.mu.Lock()
	defer rf.mu.Unlock()
	if rf.file == nil {
		return nil
	}
	err := rf.file.Close()
	rf.file = nil
	return err
}
