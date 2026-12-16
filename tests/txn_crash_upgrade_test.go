package tests

import (
	"bufio"
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/internal/storage/journal"
	"veritydb/internal/testkit"
	"veritydb/internal/transaction"
)

type p04ChildEvent struct {
	Event   string `json:"event"`
	Version uint64 `json:"version,omitempty"`
	Code    string `json:"code,omitempty"`
	Error   string `json:"error,omitempty"`
}

func emitP04Event(ev p04ChildEvent) {
	b, _ := json.Marshal(ev)
	_, _ = os.Stdout.Write(append(b, '\n'))
	_ = os.Stdout.Sync()
}

func waitUntilP04Killed() {
	buf := make([]byte, 1)
	for {
		_, err := os.Stdin.Read(buf)
		if err != nil {
			time.Sleep(30 * time.Second)
		}
	}
}

func p04ClientID(b byte) model.ClientID {
	var cid model.ClientID
	cid[0] = b
	cid[15] = b ^ 0x5a
	return cid
}

func TestPhase04CrashChildHelper(t *testing.T) {
	if os.Getenv("VERITYDB_P04_CRASH_HELPER") != "1" {
		return
	}
	mode := os.Getenv("VERITYDB_P04_CRASH_MODE")
	dir := os.Getenv("VERITYDB_P04_CRASH_DIR")
	runPhase04CrashChild(mode, dir)
	os.Exit(0)
}

func runPhase04CrashChild(mode, dir string) {
	lim := model.DefaultLimits()
	xferCmd, err := model.NewTransferCommand(p04ClientID(0x21), 1, []byte("acct/A"), []byte("acct/B"), 250, lim)
	if err != nil {
		emitP04Event(p04ChildEvent{Event: "error", Error: err.Error()})
		os.Exit(2)
	}
	rejectCmd := model.UserCommand{
		ClientID:   p04ClientID(0x22),
		Sequence:   1,
		Assertions: []model.Assertion{model.NewAssertIntAtLeast([]byte("acct/A"), 5000)},
		Mutations:  []model.Mutation{model.NewAddInt64Mutation([]byte("acct/A"), -250)},
	}

	switch mode {
	// UpgradeLocal crash checkpoints (P04-REC-04)
	case "upgrade_staging_create":
		_, _ = storage.UpgradeLocal(dir, storage.UpgradeOptions{
			Hooks: &storage.TestHooks{
				OnBeforeUpgradeStagingCreate: func() {
					emitP04Event(p04ChildEvent{Event: mode})
					waitUntilP04Killed()
				},
			},
		})
	case "upgrade_header_write":
		_, _ = storage.UpgradeLocal(dir, storage.UpgradeOptions{
			Hooks: &storage.TestHooks{
				OnAfterUpgradeHeaderWrite: func() {
					emitP04Event(p04ChildEvent{Event: mode})
					waitUntilP04Killed()
				},
			},
		})
	case "upgrade_copy_before_sync":
		_, _ = storage.UpgradeLocal(dir, storage.UpgradeOptions{
			Hooks: &storage.TestHooks{
				OnAfterUpgradeCopyBeforeSync: func() {
					emitP04Event(p04ChildEvent{Event: mode})
					waitUntilP04Killed()
				},
			},
		})
	case "upgrade_sync_before_close":
		_, _ = storage.UpgradeLocal(dir, storage.UpgradeOptions{
			Hooks: &storage.TestHooks{
				OnAfterUpgradeSyncBeforeClose: func() {
					emitP04Event(p04ChildEvent{Event: mode})
					waitUntilP04Killed()
				},
			},
		})
	case "upgrade_before_rename":
		_, _ = storage.UpgradeLocal(dir, storage.UpgradeOptions{
			Hooks: &storage.TestHooks{
				OnBeforeUpgradeRename: func() {
					emitP04Event(p04ChildEvent{Event: mode})
					waitUntilP04Killed()
				},
			},
		})
	case "upgrade_after_rename_before_dir":
		_, _ = storage.UpgradeLocal(dir, storage.UpgradeOptions{
			Hooks: &storage.TestHooks{
				OnAfterUpgradeRenameBeforeDir: func() {
					emitP04Event(p04ChildEvent{Event: mode})
					waitUntilP04Killed()
				},
			},
		})
	case "upgrade_after_dir_sync":
		_, _ = storage.UpgradeLocal(dir, storage.UpgradeOptions{
			Hooks: &storage.TestHooks{
				OnAfterUpgradeDirSyncBeforeReopen: func() {
					emitP04Event(p04ChildEvent{Event: mode})
					waitUntilP04Killed()
				},
			},
		})
	case "upgrade_after_return":
		_, _ = storage.UpgradeLocal(dir, storage.UpgradeOptions{
			Hooks: &storage.TestHooks{
				OnAfterUpgradeVerifyBeforeReturn: func(rep storage.UpgradeReport) {
					emitP04Event(p04ChildEvent{Event: mode, Version: rep.AppliedIndex})
					waitUntilP04Killed()
				},
			},
		})

	// Transaction pre-sync crash checkpoints (P04-REC-07)
	case "txn_before_append":
		s, _, err := storage.OpenLocal(dir, storage.LocalOptions{
			Hooks: &storage.TestHooks{
				OnBeforeTxnAppend: func(res transaction.TerminalResult) {
					emitP04Event(p04ChildEvent{Event: mode, Version: uint64(res.OutcomeVersion), Code: string(res.Code)})
					waitUntilP04Killed()
				},
			},
		})
		if err != nil {
			emitP04Event(p04ChildEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		_, _ = s.Execute(context.Background(), xferCmd)

	case "txn_partial_header", "txn_partial_payload", "txn_partial_trailer":
		cut := 10
		if mode == "txn_partial_payload" {
			cut = 32
		} else if mode == "txn_partial_trailer" {
			cut = -2
		}
		pfs := &partialOSFS{
			targetWrite:  1,
			partialBytes: cut,
			onPartial: func() {
				emitP04Event(p04ChildEvent{Event: mode})
				waitUntilP04Killed()
			},
		}
		s, _, err := storage.OpenLocal(dir, storage.LocalOptions{FS: pfs})
		if err != nil {
			emitP04Event(p04ChildEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		_, _ = s.Execute(context.Background(), xferCmd)

	case "txn_after_append_before_sync":
		s, _, err := storage.OpenLocal(dir, storage.LocalOptions{
			Hooks: &storage.TestHooks{
				OnAfterTxnAppendBeforeSync: func(res transaction.TerminalResult, off int64) {
					emitP04Event(p04ChildEvent{Event: mode, Version: uint64(res.OutcomeVersion), Code: string(res.Code)})
					waitUntilP04Killed()
				},
			},
		})
		if err != nil {
			emitP04Event(p04ChildEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		_, _ = s.Execute(context.Background(), xferCmd)

	// Transaction post-sync crash checkpoints for OK & ASSERTION_FAILED (P04-REC-08)
	case "txn_after_sync_before_publish", "txn_reject_after_sync_before_publish":
		cmd := xferCmd
		if mode == "txn_reject_after_sync_before_publish" {
			cmd = rejectCmd
		}
		s, _, err := storage.OpenLocal(dir, storage.LocalOptions{
			Hooks: &storage.TestHooks{
				OnAfterTxnSyncBeforePublish: func(res transaction.TerminalResult) {
					emitP04Event(p04ChildEvent{Event: mode, Version: uint64(res.OutcomeVersion), Code: string(res.Code)})
					waitUntilP04Killed()
				},
			},
		})
		if err != nil {
			emitP04Event(p04ChildEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		_, _ = s.Execute(context.Background(), cmd)

	case "txn_after_publish_before_resp", "txn_reject_after_publish_before_resp":
		cmd := xferCmd
		wantA := int64(750)
		wantB := int64(550)
		wantMut := uint64(3)
		if mode == "txn_reject_after_publish_before_resp" {
			cmd = rejectCmd
			wantA = 1000
			wantB = 300
			wantMut = 1
		}
		var storeRef *storage.LocalStore
		s, _, err := storage.OpenLocal(dir, storage.LocalOptions{
			Hooks: &storage.TestHooks{
				OnAfterExecutePublishBeforeReturn: func(res transaction.TerminalResult) {
					br, gerr := storeRef.GetManyLatest([][]byte{[]byte("acct/A"), []byte("acct/B")})
					if gerr != nil || len(br.Items) != 2 || br.Version != uint64(res.OutcomeVersion) {
						emitP04Event(p04ChildEvent{Event: "error", Error: "in-process read post-publish saw inconsistent boundary"})
						os.Exit(2)
					}
					gotA, _ := model.DecodeInt64(br.Items[0].Value)
					gotB, _ := model.DecodeInt64(br.Items[1].Value)
					if gotA != wantA || gotB != wantB || br.Items[0].MutationIndex != wantMut {
						emitP04Event(p04ChildEvent{Event: "error", Error: "in-process post-publish account state mismatch"})
						os.Exit(2)
					}
					emitP04Event(p04ChildEvent{Event: mode, Version: uint64(res.OutcomeVersion), Code: string(res.Code)})
					waitUntilP04Killed()
				},
			},
		})
		if err != nil {
			emitP04Event(p04ChildEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		storeRef = s
		_, _ = s.Execute(context.Background(), cmd)

	case "txn_after_external_ack":
		s, _, err := storage.OpenLocal(dir, storage.LocalOptions{})
		if err != nil {
			emitP04Event(p04ChildEvent{Event: "error", Error: err.Error()})
			os.Exit(2)
		}
		r3, err := s.Execute(context.Background(), xferCmd)
		if err != nil || r3.Code != model.ResultOK || r3.OutcomeVersion != 3 {
			emitP04Event(p04ChildEvent{Event: "error", Error: "step 3 xfer failed"})
			os.Exit(2)
		}
		r4, err := s.Execute(context.Background(), rejectCmd)
		if err != nil || r4.Code != model.ResultAssertionFailed || r4.OutcomeVersion != 4 {
			emitP04Event(p04ChildEvent{Event: "error", Error: "step 4 reject failed"})
			os.Exit(2)
		}
		r5Cmd := model.UserCommand{
			ClientID:   p04ClientID(0x23),
			Sequence:   1,
			Assertions: []model.Assertion{model.NewAssertIntEquals([]byte("acct/B"), 550)},
			Mutations: []model.Mutation{
				model.NewPutMutation([]byte("audit"), []byte("cleared")),
				model.NewDeleteMutation([]byte("scratch")),
			},
		}
		r5, err := s.Execute(context.Background(), r5Cmd)
		if err != nil || r5.Code != model.ResultOK || r5.OutcomeVersion != 5 {
			emitP04Event(p04ChildEvent{Event: "error", Error: "step 5 failed"})
			os.Exit(2)
		}
		emitP04Event(p04ChildEvent{Event: "ack", Version: uint64(r5.OutcomeVersion), Code: string(r5.Code)})
		waitUntilP04Killed()

	default:
		emitP04Event(p04ChildEvent{Event: "error", Error: "unknown crash mode: " + mode})
		os.Exit(2)
	}
}

func startP04CrashChild(t *testing.T, mode, dir string) (*exec.Cmd, <-chan p04ChildEvent) {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestPhase04CrashChildHelper$")
	cmd.Env = append(os.Environ(),
		"VERITYDB_P04_CRASH_HELPER=1",
		"VERITYDB_P04_CRASH_MODE="+mode,
		"VERITYDB_P04_CRASH_DIR="+dir,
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

	events := make(chan p04ChildEvent, 4)
	go func() {
		defer close(events)
		sc := bufio.NewScanner(stdoutPipe)
		for sc.Scan() {
			var ev p04ChildEvent
			if json.Unmarshal(sc.Bytes(), &ev) == nil && ev.Event != "" {
				events <- ev
			}
		}
	}()
	return cmd, events
}

func awaitP04Event(t *testing.T, ch <-chan p04ChildEvent, wantEvent string) p04ChildEvent {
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
		return p04ChildEvent{}
	}
}

func loadLegacyV1Fixture(t *testing.T) ([]byte, string, string) {
	t.Helper()
	hexPath := filepath.Join("..", "internal", "storage", "testdata", "phase03_legacy_v1_wal.hex")
	manPath := filepath.Join("..", "internal", "storage", "testdata", "phase03_legacy_manifest.json")
	rawHex, err := os.ReadFile(hexPath)
	if err != nil {
		t.Fatalf("read %s: %v", hexPath, err)
	}
	walBytes, err := hex.DecodeString(string(bytes.TrimSpace(rawHex)))
	if err != nil {
		t.Fatalf("decode %s: %v", hexPath, err)
	}
	manRaw, err := os.ReadFile(manPath)
	if err != nil {
		t.Fatalf("read %s: %v", manPath, err)
	}
	var man struct {
		DiagSHA256    string `json:"diag_sha256"`
		HistorySHA256 string `json:"history_sha256"`
	}
	if err := json.Unmarshal(manRaw, &man); err != nil {
		t.Fatal(err)
	}
	return walBytes, man.DiagSHA256, man.HistorySHA256
}

// Covers P04-REC-04: Real OS subprocess kill at every UpgradeLocal checkpoint.
func TestUpgradeCrashRecoveryMatrix(t *testing.T) {
	legacyWAL, wantDiagHex, wantHistHex := loadLegacyV1Fixture(t)

	type checkpointCase struct {
		mode              string
		expectStagingFile bool
		allowV2Already    bool
	}
	cases := []checkpointCase{
		{mode: "upgrade_staging_create", expectStagingFile: false, allowV2Already: false},
		{mode: "upgrade_header_write", expectStagingFile: true, allowV2Already: false},
		{mode: "upgrade_copy_before_sync", expectStagingFile: true, allowV2Already: false},
		{mode: "upgrade_sync_before_close", expectStagingFile: true, allowV2Already: false},
		{mode: "upgrade_before_rename", expectStagingFile: true, allowV2Already: false},
		{mode: "upgrade_after_rename_before_dir", expectStagingFile: false, allowV2Already: true},
		{mode: "upgrade_after_dir_sync", expectStagingFile: false, allowV2Already: true},
		{mode: "upgrade_after_return", expectStagingFile: false, allowV2Already: true},
	}

	for _, tc := range cases {
		t.Run(tc.mode, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), tc.mode)
			if err := os.MkdirAll(dir, 0o700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "LOCK"), nil, 0o600); err != nil {
				t.Fatal(err)
			}
			walPath := filepath.Join(dir, "local.wal")
			if err := os.WriteFile(walPath, legacyWAL, 0o600); err != nil {
				t.Fatal(err)
			}

			cmd, events := startP04CrashChild(t, tc.mode, dir)
			awaitP04Event(t, events, tc.mode)
			killAndWait(t, cmd)

			stagingPath := filepath.Join(dir, "local.wal.upgrade")
			_, stErr := os.Stat(stagingPath)
			if tc.expectStagingFile {
				if stErr != nil {
					t.Fatalf("%s: expected leftover local.wal.upgrade, got stat err: %v", tc.mode, stErr)
				}
				// Pre-rename: local.wal MUST remain untouched v1, and leftover staging MUST block silent auto-promotion.
				curWAL, _ := os.ReadFile(walPath)
				if !bytes.Equal(curWAL, legacyWAL) {
					t.Fatalf("%s altered authoritative v1 local.wal before RenameReplace", tc.mode)
				}
				if _, _, oerr := storage.OpenLocal(dir, storage.LocalOptions{}); oerr == nil {
					t.Fatalf("%s: OpenLocal allowed leftover local.wal.upgrade", tc.mode)
				}
				if _, uerr := storage.UpgradeLocal(dir, storage.UpgradeOptions{}); uerr == nil {
					t.Fatalf("%s: UpgradeLocal ignored leftover local.wal.upgrade", tc.mode)
				}
				// Operator discards leftover staging file, then resumes upgrade cleanly.
				if err := os.Remove(stagingPath); err != nil {
					t.Fatalf("remove leftover staging: %v", err)
				}
			} else if !tc.allowV2Already {
				curWAL, _ := os.ReadFile(walPath)
				if !bytes.Equal(curWAL, legacyWAL) {
					t.Fatalf("%s altered v1 WAL before staging creation", tc.mode)
				}
			}

			// UpgradeLocal must now finish cleanly (or report ALREADY_V2 for post-rename stages)
			upRep, upErr := storage.UpgradeLocal(dir, storage.UpgradeOptions{})
			if upErr != nil {
				t.Fatalf("%s post-crash UpgradeLocal failed: %v", tc.mode, upErr)
			}
			if tc.allowV2Already {
				if upRep.Outcome != storage.UpgradeOutcomeUpgraded && upRep.Outcome != storage.UpgradeOutcomeAlreadyV2 {
					t.Fatalf("%s unexpected post-rename upgrade outcome: %+v", tc.mode, upRep)
				}
			} else if upRep.Outcome != storage.UpgradeOutcomeUpgraded {
				t.Fatalf("%s expected UPGRADED after cleanup, got %+v", tc.mode, upRep)
			}
			if upRep.AppliedIndex != 7 ||
				hex.EncodeToString(upRep.DiagDigestSHA256[:]) != wantDiagHex ||
				hex.EncodeToString(upRep.HistoryDigestSHA256[:]) != wantHistHex {
				t.Fatalf("%s post-crash digest/index mismatch: %+v", tc.mode, upRep)
			}

			finalWAL, _ := os.ReadFile(walPath)
			if len(finalWAL) != len(legacyWAL) || !bytes.Equal(finalWAL[64:], legacyWAL[64:]) {
				t.Fatalf("%s suffix bytes diverged from original v1 WAL", tc.mode)
			}

			// Open v2 store, verify status, run post-upgrade transfer at index 8, reopen cleanly.
			s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{})
			if err != nil {
				t.Fatalf("%s OpenLocal failed: %v", tc.mode, err)
			}
			if st := s.Status(); st.FormatVersion != 2 || !st.SupportsTransactions || rep.AppliedIndex != 7 {
				_ = s.Close()
				t.Fatalf("%s unexpected reopened status: st=%+v rep=%+v", tc.mode, st, rep)
			}
			postCmd, _ := model.NewTransferCommand(p04ClientID(0x71), 1, []byte("acct/A"), []byte("acct/B"), 100, model.DefaultLimits())
			res, err := s.Execute(context.Background(), postCmd)
			if err != nil || res.Code != model.ResultOK || res.OutcomeVersion != 8 {
				_ = s.Close()
				t.Fatalf("%s post-upgrade Execute failed: (%+v, %v)", tc.mode, res, err)
			}
			_ = s.Close()

			s2, rep2, err := storage.OpenLocal(dir, storage.LocalOptions{})
			if err != nil || rep2.AppliedIndex != 8 || rep2.RepairedTail {
				t.Fatalf("%s final reopen mismatch: rep=%+v err=%v", tc.mode, rep2, err)
			}
			br, _ := s2.GetManyLatest([][]byte{[]byte("acct/A"), []byte("acct/B")})
			a, _ := model.DecodeInt64(br.Items[0].Value)
			b, _ := model.DecodeInt64(br.Items[1].Value)
			if a != 900 || b != 400 {
				_ = s2.Close()
				t.Fatalf("%s post-upgrade balances mismatch: A=%d B=%d", tc.mode, a, b)
			}
			_ = s2.Close()
		})
	}
}

func seedTxnCrashStore(t *testing.T, dir string) journal.StoreID {
	t.Helper()
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatalf("CreateLocal: %v", err)
	}
	sid := s.Status().StoreID
	if _, err := s.Put([]byte("acct/A"), model.EncodeInt64(1000)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put([]byte("acct/B"), model.EncodeInt64(300)); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	return sid
}

// Covers P04-REC-07: Real OS subprocess kill before durable sync of KindTxn frame.
func TestTxnCrashPreSyncMatrix(t *testing.T) {
	t.Run("before_append_and_partial_cuts", func(t *testing.T) {
		for _, mode := range []string{"txn_before_append", "txn_partial_header", "txn_partial_payload", "txn_partial_trailer"} {
			t.Run(mode, func(t *testing.T) {
				dir := filepath.Join(t.TempDir(), mode)
				sid := seedTxnCrashStore(t, dir)

				cmd, events := startP04CrashChild(t, mode, dir)
				awaitP04Event(t, events, mode)
				killAndWait(t, cmd)

				s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{ExpectedStoreID: &sid})
				if err != nil {
					t.Fatalf("%s OpenLocal failed: %v", mode, err)
				}
				if rep.AppliedIndex != 2 {
					_ = s.Close()
					t.Fatalf("%s AppliedIndex = %d, want 2", mode, rep.AppliedIndex)
				}
				if mode == "txn_before_append" && rep.RepairedTail {
					_ = s.Close()
					t.Fatalf("before_append unexpectedly repaired tail: %+v", rep)
				}
				if mode != "txn_before_append" && !rep.RepairedTail {
					_ = s.Close()
					t.Fatalf("%s expected tail repair, got %+v", mode, rep)
				}
				br, _ := s.GetManyLatest([][]byte{[]byte("acct/A"), []byte("acct/B")})
				a, _ := model.DecodeInt64(br.Items[0].Value)
				b, _ := model.DecodeInt64(br.Items[1].Value)
				if a != 1000 || b != 300 || br.Items[0].MutationIndex != 1 || br.Items[1].MutationIndex != 2 {
					_ = s.Close()
					t.Fatalf("%s partial state leak: A=%d@%d B=%d@%d", mode, a, br.Items[0].MutationIndex, b, br.Items[1].MutationIndex)
				}

				// Post-recovery transaction cleanly obtains version 3 and persists.
				followCmd, _ := model.NewTransferCommand(p04ClientID(0x31), 1, []byte("acct/A"), []byte("acct/B"), 200, model.DefaultLimits())
				res, err := s.Execute(context.Background(), followCmd)
				if err != nil || res.Code != model.ResultOK || res.OutcomeVersion != 3 {
					_ = s.Close()
					t.Fatalf("%s post-recovery Execute failed: (%+v, %v)", mode, res, err)
				}
				_ = s.Close()

				s2, rep2, err := storage.OpenLocal(dir, storage.LocalOptions{ExpectedStoreID: &sid})
				if err != nil || rep2.RepairedTail || rep2.AppliedIndex != 3 {
					t.Fatalf("%s second reopen mismatch: rep=%+v err=%v", mode, rep2, err)
				}
				_ = s2.Close()
			})
		}
	})

	t.Run("after_append_before_sync", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "after-append-before-sync")
		sid := seedTxnCrashStore(t, dir)

		cmd, events := startP04CrashChild(t, "txn_after_append_before_sync", dir)
		awaitP04Event(t, events, "txn_after_append_before_sync")
		killAndWait(t, cmd)

		s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{ExpectedStoreID: &sid})
		if err != nil {
			t.Fatalf("OpenLocal after append-before-sync failed: %v", err)
		}
		defer s.Close()
		if rep.RepairedTail || (rep.AppliedIndex != 2 && rep.AppliedIndex != 3) {
			t.Fatalf("unexpected recovery report: %+v", rep)
		}
		br, _ := s.GetManyLatest([][]byte{[]byte("acct/A"), []byte("acct/B")})
		a, _ := model.DecodeInt64(br.Items[0].Value)
		b, _ := model.DecodeInt64(br.Items[1].Value)
		if a+b != 1300 {
			t.Fatalf("conservation violated after crash: A=%d B=%d", a, b)
		}
	})
}

// Covers P04-REC-08: Real OS subprocess kill AFTER durable sync of KindTxn (both OK & ASSERTION_FAILED).
func TestTxnCrashPostSyncAndRejectedMatrix(t *testing.T) {
	t.Run("committed_ok_after_sync_and_publish", func(t *testing.T) {
		for _, mode := range []string{"txn_after_sync_before_publish", "txn_after_publish_before_resp"} {
			t.Run(mode, func(t *testing.T) {
				dir := filepath.Join(t.TempDir(), mode)
				sid := seedTxnCrashStore(t, dir)

				cmd, events := startP04CrashChild(t, mode, dir)
				ev := awaitP04Event(t, events, mode)
				if ev.Version != 3 || ev.Code != string(model.ResultOK) {
					t.Fatalf("%s unexpected event payload: %+v", mode, ev)
				}
				killAndWait(t, cmd)

				s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{ExpectedStoreID: &sid})
				if err != nil {
					t.Fatalf("%s reopen failed: %v", mode, err)
				}
				defer s.Close()
				if rep.AppliedIndex != 3 || rep.RepairedTail {
					t.Fatalf("%s lost synced committed txn: %+v", mode, rep)
				}
				br, _ := s.GetManyLatest([][]byte{[]byte("acct/A"), []byte("acct/B")})
				a, _ := model.DecodeInt64(br.Items[0].Value)
				b, _ := model.DecodeInt64(br.Items[1].Value)
				if a != 750 || b != 550 || br.Items[0].MutationIndex != 3 || br.Items[1].MutationIndex != 3 {
					t.Fatalf("%s post-crash balances mismatch: A=%d@%d B=%d@%d",
						mode, a, br.Items[0].MutationIndex, b, br.Items[1].MutationIndex)
				}
			})
		}
	})

	t.Run("durable_rejected_after_sync_and_publish", func(t *testing.T) {
		for _, mode := range []string{"txn_reject_after_sync_before_publish", "txn_reject_after_publish_before_resp"} {
			t.Run(mode, func(t *testing.T) {
				dir := filepath.Join(t.TempDir(), mode)
				sid := seedTxnCrashStore(t, dir)

				cmd, events := startP04CrashChild(t, mode, dir)
				ev := awaitP04Event(t, events, mode)
				if ev.Version != 3 || ev.Code != string(model.ResultAssertionFailed) {
					t.Fatalf("%s unexpected event payload: %+v", mode, ev)
				}
				killAndWait(t, cmd)

				var replayCodes []model.BusinessResultCode
				s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{
					ExpectedStoreID: &sid,
					Hooks: &storage.TestHooks{
						OnReplayTxnResult: func(index uint64, res transaction.TerminalResult) {
							if index == 3 {
								replayCodes = append(replayCodes, res.Code)
							}
						},
					},
				})
				if err != nil {
					t.Fatalf("%s reopen failed: %v", mode, err)
				}
				defer s.Close()
				if rep.AppliedIndex != 3 || rep.RepairedTail || len(replayCodes) != 1 || replayCodes[0] != model.ResultAssertionFailed {
					t.Fatalf("%s durable rejection recovery mismatch: rep=%+v codes=%v", mode, rep, replayCodes)
				}
				br, _ := s.GetManyLatest([][]byte{[]byte("acct/A"), []byte("acct/B")})
				a, _ := model.DecodeInt64(br.Items[0].Value)
				b, _ := model.DecodeInt64(br.Items[1].Value)
				if a != 1000 || b != 300 || br.Items[0].MutationIndex != 1 || br.Items[1].MutationIndex != 2 {
					t.Fatalf("%s rejected txn mutated balances: A=%d@%d B=%d@%d",
						mode, a, br.Items[0].MutationIndex, b, br.Items[1].MutationIndex)
				}
			})
		}
	})

	t.Run("after_external_ack_oracle_and_boundaries", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "after-ack")
		sInit, err := storage.CreateLocal(dir, storage.LocalOptions{})
		if err != nil {
			t.Fatal(err)
		}
		sid := sInit.Status().StoreID
		if _, err := sInit.Put([]byte("acct/A"), model.EncodeInt64(1000)); err != nil {
			t.Fatal(err)
		}
		if _, err := sInit.Put([]byte("acct/B"), model.EncodeInt64(300)); err != nil {
			t.Fatal(err)
		}
		_ = sInit.Close()

		oracle := testkit.NewLocalTxnOracle(model.DefaultLimits())
		_, _ = oracle.ApplyPrimitivePut([]byte("acct/A"), model.EncodeInt64(1000))
		_, _ = oracle.ApplyPrimitivePut([]byte("acct/B"), model.EncodeInt64(300))

		xferCmd, _ := model.NewTransferCommand(p04ClientID(0x21), 1, []byte("acct/A"), []byte("acct/B"), 250, model.DefaultLimits())
		rejectCmd := model.UserCommand{
			ClientID:   p04ClientID(0x22),
			Sequence:   1,
			Assertions: []model.Assertion{model.NewAssertIntAtLeast([]byte("acct/A"), 5000)},
			Mutations:  []model.Mutation{model.NewAddInt64Mutation([]byte("acct/A"), -250)},
		}
		r5Cmd := model.UserCommand{
			ClientID:   p04ClientID(0x23),
			Sequence:   1,
			Assertions: []model.Assertion{model.NewAssertIntEquals([]byte("acct/B"), 550)},
			Mutations: []model.Mutation{
				model.NewPutMutation([]byte("audit"), []byte("cleared")),
				model.NewDeleteMutation([]byte("scratch")),
			},
		}
		if _, err := oracle.ApplyUserCommand(xferCmd); err != nil {
			t.Fatal(err)
		}
		if _, err := oracle.ApplyUserCommand(rejectCmd); err != nil {
			t.Fatal(err)
		}
		if _, err := oracle.ApplyUserCommand(r5Cmd); err != nil {
			t.Fatal(err)
		}

		cmd, events := startP04CrashChild(t, "txn_after_external_ack", dir)
		ack := awaitP04Event(t, events, "ack")
		if ack.Version != 5 || ack.Code != string(model.ResultOK) {
			t.Fatalf("unexpected ack event: %+v", ack)
		}
		killAndWait(t, cmd)

		s, rep, err := storage.OpenLocal(dir, storage.LocalOptions{ExpectedStoreID: &sid})
		if err != nil {
			t.Fatalf("OpenLocal after external ack crash failed: %v", err)
		}
		if rep.AppliedIndex != 5 || rep.RepairedTail || rep.DiscardedBytes != 0 {
			_ = s.Close()
			t.Fatalf("unexpected recovery report: %+v", rep)
		}
		for v := uint64(0); v <= 5; v++ {
			gotD, err := s.ExportAt(v)
			if err != nil {
				_ = s.Close()
				t.Fatal(err)
			}
			wantD, _ := oracle.DiagDigestAt(v)
			if gotD.SHA256 != wantD {
				_ = s.Close()
				t.Fatalf("boundary %d ExportAt digest mismatch", v)
			}
			gotH, err := s.ExportHistoryAt(v)
			if err != nil {
				_ = s.Close()
				t.Fatal(err)
			}
			wantH, _ := oracle.HistoryDigestAt(v)
			if gotH.SHA256 != wantH {
				_ = s.Close()
				t.Fatalf("boundary %d ExportHistoryAt digest mismatch", v)
			}
		}

		post6, _ := model.NewTransferCommand(p04ClientID(0x24), 1, []byte("acct/B"), []byte("acct/A"), 50, model.DefaultLimits())
		r6, err := s.Execute(context.Background(), post6)
		if err != nil || r6.Code != model.ResultOK || r6.OutcomeVersion != 6 {
			_ = s.Close()
			t.Fatalf("post-recovery Execute 6 failed: (%+v, %v)", r6, err)
		}
		_ = s.Close()

		s2, rep2, err := storage.OpenLocal(dir, storage.LocalOptions{ExpectedStoreID: &sid})
		if err != nil || rep2.AppliedIndex != 6 || rep2.RepairedTail {
			t.Fatalf("second reopen mismatch: rep=%+v err=%v", rep2, err)
		}
		_ = s2.Close()
	})
}
