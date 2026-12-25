package obs

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type syncBuf struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuf) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuf) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]byte(nil), b.buf.Bytes()...)
}

type failingWriter struct{}

func (failingWriter) Write(_ []byte) (int, error) { return 0, errors.New("disk full") }

type blockingWriter struct {
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (w *blockingWriter) Write(p []byte) (int, error) {
	w.once.Do(func() { close(w.started) })
	<-w.release
	return len(p), nil
}

func TestP13LOG01_04_TypedGrammarAndSanitization(t *testing.T) {
	var buf syncBuf
	ob, err := New(Options{
		Mode:        ModeDetailed,
		ClusterID:   "11111111-1111-4111-8111-111111111111",
		NodeID:      "node-1",
		Incarnation: 42,
		Sink:        &buf,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	durable := true
	if err := ob.Emit(Event{
		Event:     "raft.append.durable",
		Subsystem: "raft",
		Term:      "7",
		Index:     "18446744073709551615",
		Detail:    "line1\nline2\r\ninjected\x00byte",
		Durable:   &durable,
	}); err != nil {
		t.Fatalf("Emit: %v", err)
	}
	if err := ob.Emit(Event{Event: "evil.arbitrary.event", Subsystem: "x"}); err == nil {
		t.Fatalf("expected disallowed event rejection")
	}
	if err := ob.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	lines := bytes.Split(bytes.TrimSpace(buf.Bytes()), []byte("\n"))
	if len(lines) != 1 {
		t.Fatalf("expected 1 NDJSON line (newline sanitized), got %d: %q", len(lines), buf.Bytes())
	}
	ev, err := ParseNDJSONLine(lines[0])
	if err != nil {
		t.Fatalf("ParseNDJSONLine: %v", err)
	}
	if ev.Index != "18446744073709551615" || strings.ContainsAny(ev.Detail, "\n\r\x00") {
		t.Fatalf("uint64 or control-char sanitization failed: %+v", ev)
	}
	if _, err := ParseNDJSONLine([]byte(`{"schema_version":1,"event":"raft.append.durable","level":"info","time_utc":"2026-01-01T00:00:00Z","seq":1,"subsystem":"raft","unknown_field":"x"}`)); err == nil {
		t.Fatalf("expected unknown field rejection")
	}
}

func TestP13LOG05_QueueSaturationAndWriterError(t *testing.T) {
	bw := &blockingWriter{started: make(chan struct{}), release: make(chan struct{})}
	ob, err := New(Options{
		Mode:         ModeDetailed,
		QueueRecords: 2,
		QueueBytes:   4096,
		Sink:         bw,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	// First event enters writer and blocks; next 2 fill queue; remaining must drop nonblockingly!
	_ = ob.Emit(Event{Event: "raft.election.started", Subsystem: "raft"})
	<-bw.started
	for i := 0; i < 20; i++ {
		_ = ob.Emit(Event{Event: "raft.append.durable", Subsystem: "raft"})
	}
	close(bw.release)
	_ = ob.Close()
	st := ob.Stats()
	if st.DroppedQueue == 0 && st.DroppedBytes == 0 {
		t.Fatalf("expected drops under saturation, got %+v", st)
	}

	// Writer errors must never panic or recurse.
	obErr, _ := New(Options{Mode: ModeDetailed, Sink: failingWriter{}})
	_ = obErr.Emit(Event{Event: "raft.role.changed", Subsystem: "raft"})
	_ = obErr.Close()
	if obErr.Stats().WriteErrors != 1 {
		t.Fatalf("expected 1 write error, got %+v", obErr.Stats())
	}
}

func TestP13LOG06_07_08_SamplingRotationAndClockSafety(t *testing.T) {
	var buf syncBuf
	ob, err := New(Options{
		Mode:       ModeSampled,
		SampleRate: 10,
		Sink:       &buf,
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	for i := 0; i < 100; i++ {
		_ = ob.Emit(Event{Event: "raft.append.durable", Subsystem: "raft"})
	}
	// Role transition is NEVER sampled.
	_ = ob.Emit(Event{Event: "raft.role.changed", Subsystem: "raft", FromRole: "follower", ToRole: "candidate"})
	if d := ob.SafeDuration(-5 * time.Second); d != 0 {
		t.Fatalf("expected 0 for negative duration, got %v", d)
	}
	_ = ob.Close()
	st := ob.Stats()
	if st.Emitted != 11 || st.Sampled != 90 || st.NegDurations != 1 {
		t.Fatalf("unexpected sampled/neg stats: %+v", st)
	}

	// Rotation bounds closed segments without touching sibling sentinel file.
	dir := t.TempDir()
	sentinel := filepath.Join(dir, "keep-me.txt")
	_ = os.WriteFile(sentinel, []byte("keep"), 0o600)
	rf, err := New(Options{
		Mode:          ModeDetailed,
		Dir:           dir,
		SegmentBytes:  300,
		MaxClosedSegs: 2,
	})
	if err != nil {
		t.Fatalf("New rotating: %v", err)
	}
	for i := 0; i < 20; i++ {
		_ = rf.Emit(Event{Event: "raft.role.changed", Subsystem: "raft", Detail: strings.Repeat("x", 100)})
	}
	_ = rf.Close()
	if rf.Stats().Rotations == 0 {
		t.Fatalf("expected at least 1 rotation")
	}
	if b, err := os.ReadFile(sentinel); err != nil || string(b) != "keep" {
		t.Fatalf("sibling file disturbed: %v %q", err, b)
	}
	entries, _ := os.ReadDir(dir)
	closed := 0
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), "veritydb-telemetry.") && e.Name() != "veritydb-telemetry.ndjson" {
			closed++
		}
	}
	if closed > 2 {
		t.Fatalf("expected <= 2 closed segments, got %d", closed)
	}
}

func FuzzParseNDJSONLine(f *testing.F) {
	f.Add([]byte(`{"schema_version":1,"event":"raft.role.changed","level":"info","time_utc":"2026-01-01T00:00:00Z","seq":1,"subsystem":"raft"}`))
	f.Add([]byte(`{`))
	f.Add([]byte(`{"schema_version":99}`))
	f.Fuzz(func(_ *testing.T, data []byte) {
		_, _ = ParseNDJSONLine(data)
	})
}
