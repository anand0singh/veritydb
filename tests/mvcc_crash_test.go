package tests

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"veritydb/internal/storage"
	"veritydb/internal/storage/journal"
	"veritydb/internal/storage/mvcc"
	"veritydb/internal/testkit"
)

// TestMVCCCrashChildHelper is invoked solely as an isolated OS subprocess by MVCC crash tests.
func TestMVCCCrashChildHelper(t *testing.T) {
	if os.Getenv("VERITYDB_TEST_MVCC_CRASH_HELPER") != "1" {
		return
	}
	mode := os.Getenv("VERITYDB_MVCC_CRASH_MODE")
	dir := os.Getenv("VERITYDB_MVCC_CRASH_DIR")
	runMVCCCrashChild(mode, dir)
	os.Exit(0)
}

func runMVCCCrashChild(mode, dir string) {
	switch mode {
	case "mvcc_kill_before_append":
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
		_, _ = s.Put([]byte("a"), []byte("unwritten-v6"))

	case "mvcc_kill_mid_header", "mvcc_kill_mid_body", "mvcc_kill_mid_trailer":
		cut := 10
		if mode == "mvcc_kill_mid_body" {
			cut = 30
		} else if mode == "mvcc_kill_mid_trailer" {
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
		_, _ = s.Put([]byte{0x00, 0xee}, []byte("partial-tail-bytes-abcdef"))

	case "mvcc_kill_after_write_before_sync":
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
		_, _ = s.Put([]byte("unsynced"), []byte("v6"))

	case "mvcc_kill_after_sync_before_publish":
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
		_, _ = s.Put([]byte("a"), []byte("synced-v6"))

	case "mvcc_kill_after_publish_before_resp":
		var ref *storage.LocalStore
		s, _, err := storage.OpenLocal(dir, storage.LocalOptions{
			Hooks: &storage.TestHooks{
				OnAfterPublishBeforeReturn: func(res storage.WriteResult) {
					vr, gerr := ref.GetAt([]byte("a"), res.Index)
					if gerr != nil || !vr.Item.Found || string(vr.Item.Value) != "pub-v6" {
						emitChildEvent(childEvent{Event: "error", Error: "post-publish historical read failed"})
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
		ref = s
		_, _ = s.Put([]byte("a"), []byte("pub-v6"))

	case "mvcc_kill_after_external_ack":
		s, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
		if err != nil {
			emitChildEvent(childEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		steps := []struct {
			put bool
			k   []byte
			v   []byte
		}{
			{true, []byte("a"), []byte("red")},
			{true, []byte("b"), []byte{}},
			{true, []byte("a"), []byte("red")},
			{false, []byte("c"), nil},
			{false, []byte("a"), nil},
			{false, []byte("a"), nil},
			{true, []byte("a"), []byte("blue")},
			{true, []byte("c"), []byte{0x00, 0xff}},
			{false, []byte("b"), nil},
			{true, []byte("b"), []byte{0x00}},
		}
		var last storage.WriteResult
		for _, st := range steps {
			if st.put {
				last, err = s.Put(st.k, st.v)
			} else {
				last, err = s.Delete(st.k)
			}
			if err != nil {
				emitChildEvent(childEvent{Event: "error", Error: err.Error()})
				os.Exit(2)
			}
		}
		emitChildEvent(childEvent{Event: "ack", Index: last.Index, Kind: last.Kind.String()})
		waitUntilKilled()
	}
}

func startMVCCCrashChild(t *testing.T, mode, dir string) (*exec.Cmd, <-chan childEvent) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestMVCCCrashChildHelper$")
	cmd.Env = append(os.Environ(),
		"VERITYDB_TEST_MVCC_CRASH_HELPER=1",
		"VERITYDB_MVCC_CRASH_MODE="+mode,
		"VERITYDB_MVCC_CRASH_DIR="+dir,
	)
	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf
	if err := cmd.Start(); err != nil {
		t.Fatalf("start MVCC crash child (%s): %v", mode, err)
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

// seedMVCCHistory creates a 5-index store covering Put, empty Put, Delete tombstone, Absent Delete, and Recreate.
func seedMVCCHistory(t *testing.T, dir string) (*testkit.MVCCOracle, int64) {
	t.Helper()
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	oracle := testkit.NewMVCCOracle()

	_, _ = s.Put([]byte("a"), []byte("v1"))
	oracle.ApplyPut([]byte("a"), []byte("v1"))
	_, _ = s.Put([]byte("b"), []byte{})
	oracle.ApplyPut([]byte("b"), []byte{})
	_, _ = s.Delete([]byte("a"))
	oracle.ApplyDelete([]byte("a"))
	_, _ = s.Delete([]byte("missing"))
	oracle.ApplyDelete([]byte("missing"))
	_, _ = s.Put([]byte("a"), []byte("v5"))
	oracle.ApplyPut([]byte("a"), []byte("v5"))

	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(filepath.Join(dir, "local.wal"))
	if err != nil {
		t.Fatal(err)
	}
	return oracle, info.Size()
}

func assertStoreMatchesOracleAllVersions(t *testing.T, s *storage.LocalStore, oracle *testkit.MVCCOracle, queryKeys [][]byte) {
	t.Helper()
	for v := uint64(0); v <= oracle.AppliedIndex(); v++ {
		br, err := s.GetManyAt(queryKeys, v)
		if err != nil {
			t.Fatalf("GetManyAt(%d): %v", v, err)
		}
		for i, k := range queryKeys {
			want, _ := oracle.LookupAt(v, k)
			got := br.Items[i]
			if string(got.Status) != string(want.Status) || got.Found != want.Found || got.Deleted != want.Deleted ||
				got.MutationIndex != want.MutationIndex || got.TombstoneVersion != want.TombstoneVersion || !bytes.Equal(got.Value, want.Value) {
				t.Fatalf("v=%d key=%x mismatch: got=%+v want=%+v", v, k, got, want)
			}
		}
	}
	wantHistSha, wantHistRaw, _ := oracle.HistoryDigestAt(oracle.AppliedIndex())
	gotHist, err := s.ExportHistory()
	if err != nil || gotHist.SHA256 != wantHistSha || !bytes.Equal(gotHist.RawBytes, wantHistRaw) {
		t.Fatalf("ExportHistory mismatch after crash recovery: err=%v got=%x want=%x", err, gotHist.SHA256, wantHistSha)
	}
}

// Covers P03-CRASH-01: Subprocess kill before append preserves full multi-version history & LOCK file.
func TestMVCCCrashKillBeforeAppend(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "mvcc-crash-before")
	oracle, walSize := seedMVCCHistory(t, dir)

	cmd, events := startMVCCCrashChild(t, "mvcc_kill_before_append", dir)
	awaitChildEvent(t, events, "before_append")
	killAndWait(t, cmd)

	if _, err := os.Stat(filepath.Join(dir, "LOCK")); err != nil {
		t.Fatalf("LOCK missing after kill: %v", err)
	}
	s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if rep.AppliedIndex != 5 || rep.RepairedTail || rep.FinalSize != walSize {
		t.Fatalf("unexpected recovery report: %+v", rep)
	}
	assertStoreMatchesOracleAllVersions(t, s, oracle, [][]byte{[]byte("a"), []byte("b"), []byte("missing")})
	t.Logf("P03-CRASH-01: status=%s applied=%d final_size=%d", rep.Status, rep.AppliedIndex, rep.FinalSize)
}

// Covers P03-CRASH-02: Subprocess kill mid-header/body/trailer truncates torn tail & preserves all prior histories.
func TestMVCCCrashKillPartialHeaderPayloadTrailer(t *testing.T) {
	for _, mode := range []string{"mvcc_kill_mid_header", "mvcc_kill_mid_body", "mvcc_kill_mid_trailer"} {
		t.Run(mode, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), mode)
			oracle, seedSize := seedMVCCHistory(t, dir)

			cmd, events := startMVCCCrashChild(t, mode, dir)
			awaitChildEvent(t, events, mode)
			killAndWait(t, cmd)

			s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
			if err != nil {
				t.Fatalf("OpenLocal after %s: %v", mode, err)
			}
			if rep.AppliedIndex != 5 || !rep.RepairedTail || rep.FinalSize != seedSize || rep.DiscardedBytes <= 0 {
				t.Fatalf("%s unexpected report: %+v (want final_size=%d)", mode, rep, seedSize)
			}
			assertStoreMatchesOracleAllVersions(t, s, oracle, [][]byte{[]byte("a"), []byte("b"), {0x00, 0xee}})
			w6, err := s.Put([]byte("post"), []byte("recovered"))
			if err != nil || w6.Index != 6 {
				t.Fatalf("%s post recovery write: (%+v, %v)", mode, w6, err)
			}
			_ = s.Close()

			// Second clean reopen must require zero further repair
			s2, rep2, err := storage.OpenLocal(dir, storage.LocalOptions{})
			if err != nil || rep2.RepairedTail || rep2.AppliedIndex != 6 {
				t.Fatalf("%s second reopen: rep=%+v err=%v", mode, rep2, err)
			}
			_ = s2.Close()
			t.Logf("%s: discarded=%d repaired=%v applied=%d", mode, rep.DiscardedBytes, rep.RepairedTail, rep.AppliedIndex)
		})
	}
}

// Covers P03-CRASH-03: Subprocess kill after complete write before sync recovers cleanly and preserves full history.
func TestMVCCCrashKillCompleteWriteBeforeSync(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "mvcc-crash-nosync")
	oracle, _ := seedMVCCHistory(t, dir)

	cmd, events := startMVCCCrashChild(t, "mvcc_kill_after_write_before_sync", dir)
	awaitChildEvent(t, events, "after_write_before_sync")
	killAndWait(t, cmd)

	s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if rep.RepairedTail || (rep.AppliedIndex != 5 && rep.AppliedIndex != 6) {
		t.Fatalf("unexpected pre-sync recovery: %+v", rep)
	}
	if rep.AppliedIndex == 6 {
		oracle.ApplyPut([]byte("unsynced"), []byte("v6"))
	}
	assertStoreMatchesOracleAllVersions(t, s, oracle, [][]byte{[]byte("a"), []byte("b"), []byte("unsynced")})
	t.Logf("P03-CRASH-03 observed: status=%s applied_index=%d final_size=%d", rep.Status, rep.AppliedIndex, rep.FinalSize)
}

// Covers P03-CRASH-04: Subprocess kill after durable Sync before root publication recovers entry #6 from WAL.
func TestMVCCCrashKillAfterSyncBeforePublish(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "mvcc-crash-sync-nopub")
	oracle, _ := seedMVCCHistory(t, dir)

	cmd, events := startMVCCCrashChild(t, "mvcc_kill_after_sync_before_publish", dir)
	awaitChildEvent(t, events, "after_sync_before_publish")
	killAndWait(t, cmd)

	oracle.ApplyPut([]byte("a"), []byte("synced-v6"))
	s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if rep.AppliedIndex != 6 || rep.RepairedTail {
		t.Fatalf("unexpected report: %+v", rep)
	}
	assertStoreMatchesOracleAllVersions(t, s, oracle, [][]byte{[]byte("a"), []byte("b"), []byte("missing")})
	// Boundary 1 and 3 on "a" stay v1 and tombstone!
	if g1, _ := s.GetAt([]byte("a"), 1); string(g1.Item.Value) != "v1" {
		t.Fatalf("v1 corrupted: %+v", g1)
	}
	if g3, _ := s.GetAt([]byte("a"), 3); !g3.Item.Deleted || g3.Item.TombstoneVersion != 3 {
		t.Fatalf("v3 tombstone lost: %+v", g3)
	}
	t.Logf("P03-CRASH-04: applied=%d size=%d", rep.AppliedIndex, rep.FinalSize)
}

// Covers P03-CRASH-05: Subprocess kill between publication and response retains committed history without duplication.
func TestMVCCCrashKillAfterPublishBeforeResp(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "mvcc-crash-pub-noresp")
	oracle, _ := seedMVCCHistory(t, dir)

	cmd, events := startMVCCCrashChild(t, "mvcc_kill_after_publish_before_resp", dir)
	awaitChildEvent(t, events, "after_publish_before_resp")
	killAndWait(t, cmd)

	oracle.ApplyPut([]byte("a"), []byte("pub-v6"))
	s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if rep.AppliedIndex != 6 || rep.RepairedTail {
		t.Fatalf("unexpected report: %+v", rep)
	}
	assertStoreMatchesOracleAllVersions(t, s, oracle, [][]byte{[]byte("a"), []byte("b")})
}

// Covers P03-CRASH-06 & P03-INV-11: Subprocess kill immediately after client ACK preserves all 10 Section 3.3 operations & reopens identically.
func TestMVCCCrashKillAfterExternalAck(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "mvcc-crash-ack")
	initStore, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	sid := initStore.Status().StoreID
	_ = initStore.Close()

	oracle := testkit.NewMVCCOracle()
	oracle.ApplyPut([]byte("a"), []byte("red"))
	oracle.ApplyPut([]byte("b"), []byte{})
	oracle.ApplyPut([]byte("a"), []byte("red"))
	oracle.ApplyDelete([]byte("c"))
	oracle.ApplyDelete([]byte("a"))
	oracle.ApplyDelete([]byte("a"))
	oracle.ApplyPut([]byte("a"), []byte("blue"))
	oracle.ApplyPut([]byte("c"), []byte{0x00, 0xff})
	oracle.ApplyDelete([]byte("b"))
	oracle.ApplyPut([]byte("b"), []byte{0x00})

	cmd, events := startMVCCCrashChild(t, "mvcc_kill_after_external_ack", dir)
	ack := awaitChildEvent(t, events, "ack")
	if ack.Index != 10 || ack.Kind != "PUT" {
		t.Fatalf("unexpected ack event: %+v", ack)
	}
	killTime := time.Now().UTC()
	killAndWait(t, cmd)

	s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{ExpectedStoreID: &sid})
	if err != nil {
		t.Fatalf("OpenLocal post-ack: %v", err)
	}
	if rep.AppliedIndex != 10 || rep.RepairedTail || rep.DiscardedBytes != 0 || rep.DistinctKeys != 3 || rep.TotalRecords != 8 {
		t.Fatalf("unexpected post-ack report: %+v", rep)
	}
	assertStoreMatchesOracleAllVersions(t, s, oracle, [][]byte{[]byte("a"), []byte("b"), []byte("c"), []byte("absent")})
	exp1, _ := s.ExportHistory()
	_ = s.Close()

	// Second reopen must preserve identical VDB-HISTORY-01 digest & zero repair
	s2, rep2, err := storage.OpenLocal(dir, storage.LocalOptions{ExpectedStoreID: &sid})
	if err != nil || rep2.RepairedTail || rep2.AppliedIndex != 10 {
		t.Fatalf("second reopen mismatch: rep=%+v err=%v", rep2, err)
	}
	defer s2.Close()
	exp2, _ := s2.ExportHistory()
	if exp1.SHA256 != exp2.SHA256 {
		t.Fatal("second reopen changed VDB-HISTORY-01 digest")
	}
	t.Logf("P03-CRASH-06: kill_at=%s ack_index=%d wal_size=%d history_sha256=%x",
		killTime.Format(time.RFC3339Nano), ack.Index, rep.FinalSize, exp2.SHA256)
	_ = mvcc.StatusPresent
	_ = fmt.Sprintf("traced")
}
