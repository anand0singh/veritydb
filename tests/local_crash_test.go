package tests

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/internal/storage/journal"
	"veritydb/internal/testkit"
)

// TestCrashChildHelper is invoked ONLY as an isolated child subprocess by
// crash/ownership tests via VERITYDB_TEST_CRASH_HELPER=1. It is never part
// of production CLI binaries.
func TestCrashChildHelper(t *testing.T) {
	if os.Getenv("VERITYDB_TEST_CRASH_HELPER") != "1" {
		return
	}
	mode := os.Getenv("VERITYDB_CRASH_MODE")
	dir := os.Getenv("VERITYDB_CRASH_DIR")
	runCrashChild(mode, dir)
	os.Exit(0)
}

type childEvent struct {
	Event string `json:"event"`
	Index uint64 `json:"index,omitempty"`
	Kind  string `json:"kind,omitempty"`
	Error string `json:"error,omitempty"`
}

func emitChildEvent(ev childEvent) {
	b, _ := json.Marshal(ev)
	_, _ = fmt.Fprintln(os.Stdout, string(b))
	_ = os.Stdout.Sync()
}

func waitUntilKilled() {
	var buf [1]byte
	_, _ = os.Stdin.Read(buf[:])
	// Keep process alive briefly if stdin closed unexpectedly unless parent kills it.
	time.Sleep(30 * time.Second)
}

// partialOSFS wraps real journal.OSFS to write exactly partialBytes on the N-th
// Write to local.wal using the REAL OS file descriptor, then signals and pauses.
type partialOSFS struct {
	journal.OSFS
	mu           sync.Mutex
	walWrites    int
	targetWrite  int
	partialBytes int
	onPartial    func()
}

type partialOSFile struct {
	journal.File
	parent *partialOSFS
	isWAL  bool
}

func (p *partialOSFS) OpenFile(path string, flag int, perm os.FileMode) (journal.File, error) {
	f, err := p.OSFS.OpenFile(path, flag, perm)
	if err != nil {
		return nil, err
	}
	return &partialOSFile{
		File:   f,
		parent: p,
		isWAL:  filepath.Base(path) == "local.wal" && (flag&(os.O_RDWR|os.O_WRONLY) != 0),
	}, nil
}

func (pf *partialOSFile) Write(b []byte) (int, error) {
	if !pf.isWAL {
		return pf.File.Write(b)
	}
	pf.parent.mu.Lock()
	pf.parent.walWrites++
	cur := pf.parent.walWrites
	target := pf.parent.targetWrite
	cut := pf.parent.partialBytes
	onPartial := pf.parent.onPartial
	pf.parent.mu.Unlock()

	if cur == target {
		if cut < 0 {
			cut = len(b) + cut
		}
		if cut < 1 {
			cut = 1
		}
		if cut >= len(b) {
			cut = len(b) - 1
		}
		n, err := pf.File.Write(b[:cut])
		if err != nil {
			return n, err
		}
		if onPartial != nil {
			onPartial()
		}
		return n, nil
	}
	return pf.File.Write(b)
}

func runCrashChild(mode, dir string) {
	switch mode {
	case "hold_lock":
		s, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
		if err != nil {
			emitChildEvent(childEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		emitChildEvent(childEvent{Event: "locked", Index: s.Status().AppliedIndex})
		waitUntilKilled()

	case "kill_after_open_put":
		s, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
		if err != nil {
			emitChildEvent(childEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		res, err := s.Put([]byte("pre"), []byte("1"))
		if err != nil {
			emitChildEvent(childEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		emitChildEvent(childEvent{Event: "locked", Index: res.Index})
		waitUntilKilled()

	case "kill_before_append":
		s, _, err := storage.OpenLocal(dir, storage.LocalOptions{
			Hooks: &storage.TestHooks{
				OnBeforeAppend: func(rec journal.Record) {
					emitChildEvent(childEvent{Event: "before_append", Index: rec.Index})
					waitUntilKilled()
				},
			},
		})
		if err != nil {
			emitChildEvent(childEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		_, _ = s.Put([]byte("new"), []byte("v1"))

	case "kill_mid_header", "kill_mid_body", "kill_mid_trailer":
		cut := 10
		if mode == "kill_mid_body" {
			cut = 28
		} else if mode == "kill_mid_trailer" {
			cut = -2
		}
		pfs := &partialOSFS{
			targetWrite:  1,
			partialBytes: cut,
			onPartial: func() {
				emitChildEvent(childEvent{Event: mode})
				waitUntilKilled()
			},
		}
		s, _, err := storage.OpenLocal(dir, storage.LocalOptions{FS: pfs})
		if err != nil {
			emitChildEvent(childEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		_, _ = s.Put([]byte{0x00, 0xff}, []byte{0xde, 0xad, 0xbe, 0xef, 0x01, 0x02, 0x03, 0x04})

	case "kill_after_write_before_sync":
		s, _, err := storage.OpenLocal(dir, storage.LocalOptions{
			Hooks: &storage.TestHooks{
				OnAfterAppendBeforeSync: func(rec journal.Record, off int64) {
					emitChildEvent(childEvent{Event: "after_write_before_sync", Index: rec.Index})
					waitUntilKilled()
				},
			},
		})
		if err != nil {
			emitChildEvent(childEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		_, _ = s.Put([]byte("unacked"), []byte("val"))

	case "kill_after_sync_before_publish":
		s, _, err := storage.OpenLocal(dir, storage.LocalOptions{
			Hooks: &storage.TestHooks{
				OnAfterSyncBeforePublish: func(rec journal.Record) {
					emitChildEvent(childEvent{Event: "after_sync_before_publish", Index: rec.Index})
					waitUntilKilled()
				},
			},
		})
		if err != nil {
			emitChildEvent(childEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		_, _ = s.Put([]byte("synced"), []byte("must-exist"))

	case "kill_after_publish_before_resp":
		var storeRef *storage.LocalStore
		s, _, err := storage.OpenLocal(dir, storage.LocalOptions{
			Hooks: &storage.TestHooks{
				OnAfterPublishBeforeReturn: func(res storage.WriteResult) {
					rr, gerr := storeRef.Get([]byte("pub"))
					if gerr != nil || !rr.Found || string(rr.Value) != "must-exist" || rr.Index != res.Index {
						emitChildEvent(childEvent{Event: "error", Error: "concurrent read post-publish saw incoherent state"})
						os.Exit(2)
					}
					emitChildEvent(childEvent{Event: "after_publish_before_resp", Index: res.Index})
					waitUntilKilled()
				},
			},
		})
		if err != nil {
			emitChildEvent(childEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		storeRef = s
		_, _ = s.Put([]byte("pub"), []byte("must-exist"))

	case "kill_after_external_ack":
		s, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
		if err != nil {
			emitChildEvent(childEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		if _, err := s.Put([]byte("k1"), []byte("v1")); err != nil {
			emitChildEvent(childEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		if _, err := s.Put([]byte("k1"), []byte("v2")); err != nil {
			emitChildEvent(childEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		if _, err := s.Put([]byte{0x00, 0xff}, []byte{}); err != nil {
			emitChildEvent(childEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		res, err := s.Delete([]byte("absent"))
		if err != nil {
			emitChildEvent(childEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		emitChildEvent(childEvent{Event: "ack", Index: res.Index, Kind: res.Kind.String()})
		waitUntilKilled()
	}
}

func startCrashChild(t *testing.T, mode, dir string) (*exec.Cmd, <-chan childEvent) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestCrashChildHelper$")
	cmd.Env = append(os.Environ(),
		"VERITYDB_TEST_CRASH_HELPER=1",
		"VERITYDB_CRASH_MODE="+mode,
		"VERITYDB_CRASH_DIR="+dir,
	)
	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("StdinPipe: %v", err)
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("StdoutPipe: %v", err)
	}
	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf

	if err := cmd.Start(); err != nil {
		t.Fatalf("start crash child (%s): %v", mode, err)
	}
	t.Cleanup(func() {
		_ = stdinPipe.Close()
		if cmd.Process != nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
	})

	events := make(chan childEvent, 4)
	go func() {
		defer close(events)
		sc := bufio.NewScanner(stdoutPipe)
		for sc.Scan() {
			var ev childEvent
			if json.Unmarshal(sc.Bytes(), &ev) == nil && ev.Event != "" {
				events <- ev
			}
		}
	}()
	return cmd, events
}

func awaitChildEvent(t *testing.T, ch <-chan childEvent, wantEvent string) childEvent {
	t.Helper()
	select {
	case ev, ok := <-ch:
		if !ok {
			t.Fatalf("crash child exited before emitting %q", wantEvent)
		}
		if ev.Event == "error" {
			t.Fatalf("crash child error before %q: %s", wantEvent, ev.Error)
		}
		if ev.Event != wantEvent {
			t.Fatalf("expected event %q, got %+v", wantEvent, ev)
		}
		return ev
	case <-time.After(10 * time.Second):
		t.Fatalf("timed out waiting for child event %q", wantEvent)
		return childEvent{}
	}
}

func killAndWait(t *testing.T, cmd *exec.Cmd) {
	t.Helper()
	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("Kill child: %v", err)
	}
	err := cmd.Wait()
	if err == nil {
		t.Fatalf("killed child unexpectedly exited 0")
	}
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) {
		t.Fatalf("unexpected wait error after Kill: %v", err)
	}
}

func seedStore(t *testing.T, dir string) journal.StoreID {
	t.Helper()
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatalf("CreateLocal: %v", err)
	}
	sid := s.Status().StoreID
	if _, err := s.Put([]byte("seed"), []byte("v0")); err != nil {
		t.Fatalf("seed Put: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("seed Close: %v", err)
	}
	return sid
}

func TestCrossProcessLockExclusion(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "xproc-lock")
	seedStore(t, dir)

	cmd, events := startCrashChild(t, "hold_lock", dir)
	awaitChildEvent(t, events, "locked")

	// Parent OpenLocal and VerifyLocal must both fail with ERR_LOCKED
	if _, _, err := storage.OpenLocal(dir, storage.LocalOptions{}); err == nil {
		t.Fatalf("OpenLocal succeeded while child process held LOCK")
	} else if code, _ := model.ErrorCodeOf(err); code != model.ErrLocked {
		t.Fatalf("expected ERR_LOCKED, got %v", err)
	}
	if _, err := storage.VerifyLocal(dir, storage.VerifyOptions{}); err == nil {
		t.Fatalf("VerifyLocal succeeded while child process held LOCK")
	} else if code, _ := model.ErrorCodeOf(err); code != model.ErrLocked {
		t.Fatalf("expected ERR_LOCKED, got %v", err)
	}

	killAndWait(t, cmd)

	// After child process exits, parent can reopen without removing LOCK
	s, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatalf("OpenLocal after child kill failed: %v", err)
	}
	_ = s.Close()
}

func TestCrashReleasesLockWithoutDeleting(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "crash-lock")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	sid := s.Status().StoreID
	_ = s.Close()

	cmd, events := startCrashChild(t, "kill_after_open_put", dir)
	awaitChildEvent(t, events, "locked")
	killAndWait(t, cmd)

	// LOCK file must remain on disk; OS released the kernel lock on process death
	if _, err := os.Stat(filepath.Join(dir, "LOCK")); err != nil {
		t.Fatalf("LOCK file missing after kill: %v", err)
	}
	s2, rep, err := storage.OpenLocal(dir, storage.LocalOptions{ExpectedStoreID: &sid})
	if err != nil {
		t.Fatalf("OpenLocal after child crash failed: %v", err)
	}
	defer s2.Close()
	if rep.AppliedIndex != 1 {
		t.Fatalf("AppliedIndex = %d, want 1", rep.AppliedIndex)
	}
	rr, err := s2.Get([]byte("pre"))
	if err != nil || !rr.Found || string(rr.Value) != "1" {
		t.Fatalf("Get(pre) = (%+v, %v)", rr, err)
	}
}

func TestLocalCrashKillBeforeAppend(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "crash-before-append")
	seedStore(t, dir)

	cmd, events := startCrashChild(t, "kill_before_append", dir)
	awaitChildEvent(t, events, "before_append")
	killAndWait(t, cmd)

	s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatalf("OpenLocal: %v", err)
	}
	defer s.Close()
	if rep.AppliedIndex != 1 || rep.RepairedTail || rep.DiscardedBytes != 0 {
		t.Fatalf("unexpected recovery report: %+v", rep)
	}
	if rr, _ := s.Get([]byte("new")); rr.Found {
		t.Fatalf("unappended key unexpectedly present")
	}
}

func TestLocalCrashKillMidHeader(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "crash-mid-header")
	seedStore(t, dir)
	beforeSize, _ := os.Stat(filepath.Join(dir, "local.wal"))

	cmd, events := startCrashChild(t, "kill_mid_header", dir)
	awaitChildEvent(t, events, "kill_mid_header")
	killAndWait(t, cmd)

	afterKillInfo, _ := os.Stat(filepath.Join(dir, "local.wal"))
	if afterKillInfo.Size() != beforeSize.Size()+10 {
		t.Logf("observed pre-recovery size=%d (seed=%d)", afterKillInfo.Size(), beforeSize.Size())
	}

	s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatalf("OpenLocal after mid-header kill failed: %v", err)
	}
	if rep.AppliedIndex != 1 || rep.FinalSize != beforeSize.Size() {
		t.Fatalf("unexpected recovery report: %+v (want idx=1 size=%d)", rep, beforeSize.Size())
	}
	if w2, err := s.Put([]byte("after"), []byte("ok")); err != nil || w2.Index != 2 {
		t.Fatalf("append after mid-header recovery failed: (%+v, %v)", w2, err)
	}
	_ = s.Close()
}

func TestLocalCrashKillMidBodyAndTrailer(t *testing.T) {
	for _, mode := range []string{"kill_mid_body", "kill_mid_trailer"} {
		t.Run(mode, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), mode)
			seedStore(t, dir)

			cmd, events := startCrashChild(t, mode, dir)
			awaitChildEvent(t, events, mode)
			killAndWait(t, cmd)

			s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
			if err != nil {
				t.Fatalf("OpenLocal after %s failed: %v", mode, err)
			}
			if rep.AppliedIndex != 1 {
				t.Fatalf("%s: AppliedIndex = %d, want 1", mode, rep.AppliedIndex)
			}
			if rr, _ := s.Get([]byte{0x00, 0xff}); rr.Found {
				t.Fatalf("%s: partial binary key leaked", mode)
			}
			if w2, err := s.Put([]byte("ok"), []byte("2")); err != nil || w2.Index != 2 {
				t.Fatalf("%s: next write failed: (%+v, %v)", mode, w2, err)
			}
			_ = s.Close()

			// Second clean reopen verifies zero further repair
			s2, rep2, err := storage.OpenLocal(dir, storage.LocalOptions{})
			if err != nil || rep2.RepairedTail || rep2.AppliedIndex != 2 {
				t.Fatalf("%s second reopen: rep=%+v err=%v", mode, rep2, err)
			}
			_ = s2.Close()
		})
	}
}

func TestLocalCrashKillAfterWriteBeforeSync(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "crash-after-write")
	seedStore(t, dir)

	cmd, events := startCrashChild(t, "kill_after_write_before_sync", dir)
	awaitChildEvent(t, events, "after_write_before_sync")
	killAndWait(t, cmd)

	// OS page cache typically preserves complete written frame after SIGKILL;
	// either index 1 (dropped volatile) or index 2 (valid complete frame replayed) is legal,
	// never partial corruption.
	s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatalf("OpenLocal after write-before-sync kill failed: %v", err)
	}
	defer s.Close()
	if rep.RepairedTail || (rep.AppliedIndex != 1 && rep.AppliedIndex != 2) {
		t.Fatalf("unexpected recovery report: %+v", rep)
	}
	t.Logf("observed pre-sync kill recovery: status=%s applied_index=%d final_size=%d", rep.Status, rep.AppliedIndex, rep.FinalSize)
}

func TestLocalCrashKillAfterSyncBeforePublish(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "crash-after-sync")
	seedStore(t, dir)

	cmd, events := startCrashChild(t, "kill_after_sync_before_publish", dir)
	awaitChildEvent(t, events, "after_sync_before_publish")
	killAndWait(t, cmd)

	s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatalf("OpenLocal: %v", err)
	}
	defer s.Close()
	if rep.AppliedIndex != 2 || rep.RepairedTail {
		t.Fatalf("post-sync crash lost record 2: %+v", rep)
	}
	rr, err := s.Get([]byte("synced"))
	if err != nil || !rr.Found || string(rr.Value) != "must-exist" || rr.MutationIndex != 2 {
		t.Fatalf("Get(synced) = (%+v, %v)", rr, err)
	}
}

func TestLocalCrashKillAfterPublishBeforeResp(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "crash-after-publish")
	seedStore(t, dir)

	cmd, events := startCrashChild(t, "kill_after_publish_before_resp", dir)
	awaitChildEvent(t, events, "after_publish_before_resp")
	killAndWait(t, cmd)

	s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatalf("OpenLocal: %v", err)
	}
	defer s.Close()
	if rep.AppliedIndex != 2 || rep.RepairedTail {
		t.Fatalf("post-publish crash lost record 2: %+v", rep)
	}
	rr, err := s.Get([]byte("pub"))
	if err != nil || !rr.Found || string(rr.Value) != "must-exist" || rr.MutationIndex != 2 {
		t.Fatalf("Get(pub) = (%+v, %v)", rr, err)
	}
}

func TestLocalCrashKillAfterExternalAck(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "crash-after-ack")
	sInit, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	sid := sInit.Status().StoreID
	_ = sInit.Close()

	oracle := testkit.NewStorageOracle()
	oracle.ApplyPut([]byte("k1"), []byte("v1"))
	oracle.ApplyPut([]byte("k1"), []byte("v2"))
	oracle.ApplyPut([]byte{0x00, 0xff}, []byte{})
	oracle.ApplyDelete([]byte("absent"))

	cmd, events := startCrashChild(t, "kill_after_external_ack", dir)
	ack := awaitChildEvent(t, events, "ack")
	if ack.Index != 4 || ack.Kind != "DELETE" {
		t.Fatalf("unexpected ack event: %+v", ack)
	}

	// Abruptly terminate child immediately after receiving external acknowledgment
	killAndWait(t, cmd)

	// Reopen with fresh LocalStore and verify complete oracle equality
	s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{ExpectedStoreID: &sid})
	if err != nil {
		t.Fatalf("OpenLocal after external ACK kill failed: %v", err)
	}
	if rep.AppliedIndex != 4 || rep.ValidRecords != 4 || rep.RepairedTail || rep.DiscardedBytes != 0 {
		t.Fatalf("unexpected recovery report: %+v", rep)
	}
	img, err := s.ExportCurrent()
	if err != nil {
		t.Fatal(err)
	}
	if img.SHA256 != oracle.CanonicalDigest() {
		t.Fatalf("recovered digest mismatch after external ACK kill")
	}
	for _, tk := range oracle.TouchedKeys {
		wantFound, wantVal, wantMut := oracle.Lookup(tk)
		got, err := s.Get(tk)
		if err != nil || got.Found != wantFound || !bytes.Equal(got.Value, wantVal) || got.MutationIndex != wantMut {
			t.Fatalf("key %x mismatch: got=%+v want=(%v,%x,%d) err=%v", tk, got, wantFound, wantVal, wantMut, err)
		}
	}

	// Append post-recovery record and verify second clean reopen
	w5, err := s.Put([]byte("post"), []byte("ok"))
	if err != nil || w5.Index != 5 {
		t.Fatalf("post-recovery Put failed: (%+v, %v)", w5, err)
	}
	_ = s.Close()

	s2, rep2, err := storage.OpenLocal(dir, storage.LocalOptions{ExpectedStoreID: &sid})
	if err != nil || rep2.AppliedIndex != 5 || rep2.RepairedTail {
		t.Fatalf("second reopen failed: rep=%+v err=%v", rep2, err)
	}
	r5, _ := s2.Get([]byte("post"))
	if !r5.Found || string(r5.Value) != "ok" || r5.MutationIndex != 5 {
		t.Fatalf("Get(post) = %+v", r5)
	}
	_ = s2.Close()
}
