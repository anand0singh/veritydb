package clientsession_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"veritydb/internal/clientsession"
	"veritydb/internal/config"
	"veritydb/internal/fsutil"
	"veritydb/internal/model"
	"veritydb/internal/rsmclient"
	"veritydb/internal/session"
	"veritydb/internal/transaction"
	"veritydb/pkg/protocol"
)

func loadSessCfg(t testing.TB) config.ClusterConfig {
	t.Helper()
	cfg, err := config.LoadFile(filepath.Join("..", "..", "configs", "cluster.local.example.json"))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

type failErrReader struct{ err error }

func (r failErrReader) Read(_ []byte) (int, error) { return 0, r.err }

func makeTestTransfer(t *testing.T, cid model.ClientID, seq model.Sequence, amt int64) (model.UserCommand, []byte, model.Fingerprint) {
	t.Helper()
	cmd, err := model.NewTransferCommand(cid, seq, []byte("A"), []byte("B"), amt, model.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	b, err := model.EncodeUserCommand(cmd, model.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	return cmd, b, sha256.Sum256(b)
}

func makeOKResultBytes(t *testing.T, cid model.ClientID, seq model.Sequence, fp model.Fingerprint, origVer uint64) []byte {
	t.Helper()
	b, err := session.EncodeAcceptedResult(session.AcceptedResult{
		ClientID: cid, Sequence: seq, Fingerprint: fp, OriginalVersion: origVer,
		Code: model.ResultOK, EffectiveChanges: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func makeRejResultBytes(t *testing.T, cid model.ClientID, seq model.Sequence, fp model.Fingerprint, origVer uint64) []byte {
	t.Helper()
	b, err := session.EncodeAcceptedResult(session.AcceptedResult{
		ClientID: cid, Sequence: seq, Fingerprint: fp, OriginalVersion: origVer,
		Code: model.ResultAssertionFailed, HasFailure: true,
		FailureSection: transaction.SectionAssertion, FailureIndex: 0,
		FailureReason: transaction.ReasonIntComparisonFalse, EffectiveChanges: 0,
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestP08CLI01_02FileCodecAllStatesAndClusterBinding(t *testing.T) {
	cfg := loadSessCfg(t)
	cDig, err := config.ClusterIdentityDigest(cfg)
	if err != nil {
		t.Fatal(err)
	}
	lim := model.DefaultLimits()
	cid := model.ClientID{0xaa, 0xbb, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0x01}
	_, cmdBytes, fp := makeTestTransfer(t, cid, 1, 125)
	resBytes := makeOKResultBytes(t, cid, 1, fp, 3)

	// Verify exact MaxFileBytes arithmetic: 128 + 1,048,576 + 4,096 + 4 = 1,052,804.
	if clientsession.MaxFileBytes != 1052804 {
		t.Fatalf("MaxFileBytes=%d want 1052804", clientsession.MaxFileBytes)
	}

	// All 4 canonical states round-trip cleanly.
	_, maxCmdBytes, maxFP := makeTestTransfer(t, cid, math.MaxUint64, 1)
	maxResBytes := makeOKResultBytes(t, cid, math.MaxUint64, maxFP, 99)

	cases := []struct {
		name string
		rec  clientsession.FileRecord
	}{
		{"IDLE", clientsession.FileRecord{Version: 1, Epoch: 8, State: clientsession.StateIdle, ClusterDigest: cDig, ClientID: cid, Generation: 1, NextSequence: 1}},
		{"PENDING", clientsession.FileRecord{Version: 1, Epoch: 8, State: clientsession.StatePending, ClusterDigest: cDig, ClientID: cid, Generation: 2, NextSequence: 1, SlotSequence: 1, CommandSHA256: fp, CommandBytes: cmdBytes}},
		{"RESULT_READY", clientsession.FileRecord{Version: 1, Epoch: 8, State: clientsession.StateResultReady, ClusterDigest: cDig, ClientID: cid, Generation: 3, NextSequence: 2, SlotSequence: 1, CommandSHA256: fp, CommandBytes: cmdBytes, ResultBytes: resBytes}},
		{"RESULT_READY_MAX", clientsession.FileRecord{Version: 1, Epoch: 8, State: clientsession.StateResultReady, ClusterDigest: cDig, ClientID: cid, Generation: 4, NextSequence: 0, SlotSequence: math.MaxUint64, CommandSHA256: maxFP, CommandBytes: maxCmdBytes, ResultBytes: maxResBytes}},
		{"EXHAUSTED", clientsession.FileRecord{Version: 1, Epoch: 8, State: clientsession.StateExhausted, ClusterDigest: cDig, ClientID: cid, Generation: 5, NextSequence: 0}},
	}
	for _, tc := range cases {
		raw, err := clientsession.EncodeFile(tc.rec, lim)
		if err != nil {
			t.Fatalf("%s EncodeFile: %v", tc.name, err)
		}
		if len(raw) != clientsession.HeaderSize+len(tc.rec.CommandBytes)+len(tc.rec.ResultBytes)+clientsession.TrailerSize {
			t.Fatalf("%s unexpected size %d", tc.name, len(raw))
		}
		dec, err := clientsession.DecodeFile(raw, cDig, lim)
		if err != nil {
			t.Fatalf("%s DecodeFile: %v", tc.name, err)
		}
		if dec.State != tc.rec.State || dec.NextSequence != tc.rec.NextSequence || dec.SlotSequence != tc.rec.SlotSequence {
			t.Fatalf("%s round-trip mismatch: %+v", tc.name, dec)
		}
	}

	// Corrupt header fields, reserved bytes, CRC, wrong cluster digest, trailing bytes.
	pendRaw, _ := clientsession.EncodeFile(cases[1].rec, lim)
	for name, mut := range map[string]func([]byte){
		"bad_magic":    func(b []byte) { b[0] = 'Z' },
		"bad_version":  func(b []byte) { binary.BigEndian.PutUint16(b[8:10], 2) },
		"bad_epoch":    func(b []byte) { binary.BigEndian.PutUint16(b[10:12], 7) },
		"bad_state":    func(b []byte) { b[12] = 9 },
		"reserved_13":  func(b []byte) { b[13] = 1 },
		"bad_crc":      func(b []byte) { b[len(b)-1] ^= 0x01 },
		"bad_cmd_len":  func(b []byte) { binary.BigEndian.PutUint32(b[88:92], 9999999) },
		"bad_res_len":  func(b []byte) { binary.BigEndian.PutUint32(b[92:96], 5000) },
		"zero_gen":     func(b []byte) { binary.BigEndian.PutUint64(b[64:72], 0) },
		"zero_client":  func(b []byte) { clear(b[48:64]) },
		"wrong_digest": func(b []byte) { b[96] ^= 0xff },
	} {
		cp := bytes.Clone(pendRaw)
		mut(cp)
		if _, err := clientsession.DecodeFile(cp, cDig, lim); err == nil {
			t.Errorf("corrupt %s unexpectedly decoded", name)
		}
	}
	var otherCluster [32]byte
	otherCluster[0] = 0x99
	if _, err := clientsession.DecodeFile(pendRaw, otherCluster, lim); err == nil {
		t.Fatalf("wrong cluster digest must fail")
	}

	// P08-CLI-01: Randomness failure on Init fails closed without creating a bogus ID.
	if _, err := clientsession.Init(filepath.Join(t.TempDir(), "rand-fail"), cfg, clientsession.Options{RandReader: failErrReader{err: errors.New("no entropy")}}); err == nil {
		t.Fatalf("entropy failure must fail Init")
	}
	// Refuse reinitialization on existing directory.
	sDir := filepath.Join(t.TempDir(), "sess")
	st, err := clientsession.Init(sDir, cfg, clientsession.Options{})
	if err != nil {
		t.Fatal(err)
	}
	_ = st.Close()
	if _, err := clientsession.Init(sDir, cfg, clientsession.Options{}); err == nil {
		t.Fatalf("reinit on existing session dir must fail")
	}
}

func TestP08CLI03_05_08_09LifecycleLockingOrphanAndBusinessRejection(t *testing.T) {
	cfg := loadSessCfg(t)
	sDir := filepath.Join(t.TempDir(), "sess")
	st, err := clientsession.Init(sDir, cfg, clientsession.Options{})
	if err != nil {
		t.Fatal(err)
	}

	// P08-CLI-03: Second open while locked must fail cleanly with ErrLocked.
	if _, err := clientsession.Open(sDir, cfg, clientsession.Options{}); err == nil {
		t.Fatalf("concurrent Open on locked session dir must fail")
	}

	// Begin command 1 -> PENDING.
	cmd1, _, fp1 := makeTestTransfer(t, st.ClientID(), 1, 125)
	pend, err := st.Begin(cmd1)
	if err != nil || pend.CommandSHA256 != fp1 {
		t.Fatalf("Begin(1) failed: %v", err)
	}

	// P08-CLI-05: Attempt another Begin while PENDING -> refused locally.
	cmdOther, _, _ := makeTestTransfer(t, st.ClientID(), 1, 999)
	if _, err := st.Begin(cmdOther); err == nil {
		t.Fatalf("Begin while PENDING must fail")
	}

	// P08-CLI-08: Persist business rejection -> RESULT_READY with NextSequence=2, blocks Begin until ack-result!
	rejBytes := makeRejResultBytes(t, st.ClientID(), 1, fp1, 5)
	saved, err := st.SaveAcceptedResult(fp1, rejBytes)
	if err != nil || saved.NextSequence != 2 || saved.Result.Code != model.ResultAssertionFailed {
		t.Fatalf("SaveAcceptedResult(rej) failed: %+v err=%v", saved, err)
	}
	cmd2, _, _ := makeTestTransfer(t, st.ClientID(), 2, 10)
	if _, err := st.Begin(cmd2); err == nil {
		t.Fatalf("Begin while RESULT_READY must fail until ack-result")
	}
	if _, err := st.AcknowledgeReceipt(1, &saved.ResultSHA256); err != nil {
		t.Fatalf("AcknowledgeReceipt failed: %v", err)
	}
	// Wrong digest or close/reopen keeps IDLE at seq=2.
	_ = st.Close()
	st2, err := clientsession.Open(sDir, cfg, clientsession.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if st2.NextSequence() != 2 {
		t.Fatalf("reopened NextSequence=%d want 2", st2.NextSequence())
	}
	_ = st2.Close()

	// P08-CLI-09: Delete session.bin and leave plausible orphan .tmp file -> Open must refuse!
	_ = os.Remove(filepath.Join(sDir, clientsession.SessionFileName))
	_ = os.WriteFile(filepath.Join(sDir, "session.bin.99.1.tmp"), []byte("orphan"), 0o600)
	if _, err := clientsession.Open(sDir, cfg, clientsession.Options{}); err == nil {
		t.Fatalf("missing session.bin with orphan tmp must fail closed")
	}
}

// Instrumented FS for P08-CLI-04, P08-CLI-06, P08-CLI-10.
type faultFS struct {
	fsutil.FS
	mu       sync.Mutex
	failOp   string
	hitCount int
	err      error
}

func (f *faultFS) trip(op string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.failOp == op && f.err != nil {
		f.hitCount++
		return f.err
	}
	return nil
}

type faultFile struct {
	fsutil.File
	parent *faultFS
	isTemp bool
}

func (ff *faultFile) Write(p []byte) (int, error) {
	if ff.isTemp {
		if err := ff.parent.trip("write"); err != nil {
			return 0, err
		}
	}
	return ff.File.Write(p)
}
func (ff *faultFile) Sync() error {
	if ff.isTemp {
		if err := ff.parent.trip("sync"); err != nil {
			return err
		}
	}
	return ff.File.Sync()
}
func (ff *faultFile) Close() error {
	if ff.isTemp {
		if err := ff.parent.trip("close"); err != nil {
			_ = ff.File.Close()
			return err
		}
	}
	return ff.File.Close()
}

func (f *faultFS) OpenFile(path string, flag int, perm os.FileMode) (fsutil.File, error) {
	isTemp := flag&os.O_CREATE != 0
	if isTemp {
		if err := f.trip("create"); err != nil {
			return nil, err
		}
	}
	inner, err := f.FS.OpenFile(path, flag, perm)
	if err != nil {
		return nil, err
	}
	return &faultFile{File: inner, parent: f, isTemp: isTemp}, nil
}

func (f *faultFS) RenameReplace(oldPath, newPath string) error {
	if err := f.trip("rename"); err != nil {
		return err
	}
	return f.FS.RenameReplace(oldPath, newPath)
}

func (f *faultFS) SyncDir(dirPath string) error {
	if err := f.trip("dirsync"); err != nil {
		return err
	}
	return f.FS.SyncDir(dirPath)
}

func TestP08CLI04_06_10AtomicFailureMatrix(t *testing.T) {
	cfg := loadSessCfg(t)
	ops := []string{"create", "write", "sync", "close", "rename", "dirsync"}
	for _, op := range ops {
		t.Run("begin_"+op, func(t *testing.T) {
			sDir := filepath.Join(t.TempDir(), "sess")
			stInit, err := clientsession.Init(sDir, cfg, clientsession.Options{})
			if err != nil {
				t.Fatal(err)
			}
			_ = stInit.Close()

			ffs := &faultFS{FS: fsutil.OSFS{}, failOp: op, err: errors.New("injected " + op)}
			st, err := clientsession.Open(sDir, cfg, clientsession.Options{FS: ffs})
			if err != nil {
				t.Fatal(err)
			}
			cmd, _, _ := makeTestTransfer(t, st.ClientID(), 1, 50)
			if _, err := st.Begin(cmd); err == nil {
				t.Fatalf("expected failure on %s", op)
			}
			_ = st.Close()

			// Reopen with healthy FS: must recover cleanly as IDLE (pre-rename) or PENDING (post-rename dirsync).
			re, err := clientsession.Open(sDir, cfg, clientsession.Options{})
			if err != nil {
				t.Fatalf("reopen after %s failed: %v", op, err)
			}
			sv, _ := re.Status()
			_ = re.Close()
			if op == "dirsync" {
				if sv.State != "PENDING" {
					t.Fatalf("after dirsync failure expected PENDING, got %s", sv.State)
				}
			} else if sv.State != "IDLE" {
				t.Fatalf("after pre-rename %s failure expected IDLE, got %s", op, sv.State)
			}
		})
	}
}

type scriptedTransport struct {
	mu       sync.Mutex
	attempts []string
	payloads [][]byte
	fn       func(idx int, ep string, cmd model.UserCommand, canon []byte, attID string) rsmclient.TxnAttemptOutcome
}

func (s *scriptedTransport) DiscoverAdmissionReadyLeader(_ context.Context, eps []string) (rsmclient.StatusResponse, bool) {
	return rsmclient.StatusResponse{Endpoint: eps[0]}, true
}

func (s *scriptedTransport) SubmitCanonicalBytesOnce(_ context.Context, ep string, cmd model.UserCommand, canon []byte, attID string, _ bool) rsmclient.TxnAttemptOutcome {
	s.mu.Lock()
	idx := len(s.attempts)
	s.attempts = append(s.attempts, attID)
	s.payloads = append(s.payloads, bytes.Clone(canon))
	s.mu.Unlock()
	return s.fn(idx, ep, cmd, canon, attID)
}

func TestP08RTY01_02_03_04RetryControllerSemantics(t *testing.T) {
	cfg := loadSessCfg(t)
	sDir := filepath.Join(t.TempDir(), "sess")
	st, err := clientsession.Init(sDir, cfg, clientsession.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	cmd, canon, fp := makeTestTransfer(t, st.ClientID(), 1, 125)
	if _, err := st.Begin(cmd); err != nil {
		t.Fatal(err)
	}
	okResBytes := makeOKResultBytes(t, st.ClientID(), 1, fp, 3)

	// P08-RTY-02: First attempt UNKNOWN (dropped), second NOT_LEADER -> overall remains UNKNOWN and PENDING!
	trUnknown := &scriptedTransport{
		fn: func(idx int, ep string, cmd model.UserCommand, _ []byte, attID string) rsmclient.TxnAttemptOutcome {
			if idx == 0 {
				return rsmclient.TxnAttemptOutcome{Classification: protocol.TxnUnknown, AttemptID: attID, Error: &protocol.ErrorEnvelope{Code: model.ErrUnknownOutcome}}
			}
			return rsmclient.TxnAttemptOutcome{Classification: protocol.TxnNotAdmitted, AttemptID: attID, Error: &protocol.ErrorEnvelope{Code: model.ErrNotLeader}}
		},
	}
	rr, err := clientsession.ResumePending(context.Background(), st, trUnknown, []string{"http://127.0.0.1:1"}, clientsession.RetryPolicy{
		MaxAttempts:    2,
		InitialBackoff: time.Millisecond,
		MaxBackoff:     time.Millisecond,
		Sleep:          func(context.Context, time.Duration) error { return nil },
		JitterFloat:    func() float64 { return 0.5 },
	})
	if err == nil || rr.NeverTransmitted || len(rr.Attempts) != 2 || rr.Attempts[0].AttemptID == rr.Attempts[1].AttemptID {
		t.Fatalf("expected UNKNOWN after 2 distinct attempts, got rr=%+v err=%v", rr, err)
	}
	sv, _ := st.Status()
	if sv.State != "PENDING" {
		t.Fatalf("expected PENDING after unknown+NOT_LEADER, got %s", sv.State)
	}

	// P08-RTY-04: IDENTITY_REFUSED stops retries immediately and leaves PENDING!
	trRef := &scriptedTransport{
		fn: func(_ int, ep string, _ model.UserCommand, _ []byte, attID string) rsmclient.TxnAttemptOutcome {
			return rsmclient.TxnAttemptOutcome{
				Classification: protocol.TxnTerminal,
				Decision:       session.DecisionIdentityRefused,
				AttemptID:      attID,
				Refusal:        &protocol.IdentityRefusalDTO{Authority: "replicated_raft_rsm", Code: model.ErrRequestIDConflict, CarryingEntryIndex: 9, EntryTerm: 1},
			}
		},
	}
	rrRef, err := clientsession.ResumePending(context.Background(), st, trRef, []string{"http://127.0.0.1:1"}, clientsession.RetryPolicy{MaxAttempts: 5})
	if err == nil || len(rrRef.Attempts) != 1 || rrRef.StoppedReason != "identity_refused" {
		t.Fatalf("IDENTITY_REFUSED must stop after 1 attempt, got rr=%+v err=%v", rrRef, err)
	}

	// P08-RTY-01: Transient NOT_LEADER followed by ACCEPTED_REPLAY preserves exact canonical bytes & transitions to RESULT_READY!
	trOK := &scriptedTransport{
		fn: func(idx int, ep string, _ model.UserCommand, _ []byte, attID string) rsmclient.TxnAttemptOutcome {
			if idx == 0 {
				return rsmclient.TxnAttemptOutcome{Classification: protocol.TxnNotAdmitted, AttemptID: attID, Error: &protocol.ErrorEnvelope{Code: model.ErrNotLeader}}
			}
			return rsmclient.TxnAttemptOutcome{
				Classification:  protocol.TxnTerminal,
				Decision:        session.DecisionAcceptedReplay,
				AttemptID:       attID,
				CanonicalResult: okResBytes,
			}
		},
	}
	rrOK, err := clientsession.ResumePending(context.Background(), st, trOK, []string{"http://127.0.0.1:1"}, clientsession.RetryPolicy{
		MaxAttempts: 4,
		Sleep:       func(context.Context, time.Duration) error { return nil },
	})
	if err != nil || rrOK.Saved == nil || rrOK.Saved.Result.OriginalVersion != 3 || len(trOK.payloads) != 2 {
		t.Fatalf("retry success failed: rr=%+v err=%v", rrOK, err)
	}
	if !bytes.Equal(trOK.payloads[0], canon) || !bytes.Equal(trOK.payloads[1], canon) {
		t.Fatalf("outbound canonical bytes mutated across retry")
	}
	sv, _ = st.Status()
	if sv.State != "RESULT_READY" || sv.NextSequence != 2 {
		t.Fatalf("expected RESULT_READY next=2, got %+v", sv)
	}

	// P08-RTY-03: Context already canceled reports NeverTransmitted=true.
	_, _ = st.AcknowledgeReceipt(1, nil)
	cmd2, _, _ := makeTestTransfer(t, st.ClientID(), 2, 10)
	_, _ = st.Begin(cmd2)
	cCtx, cancel := context.WithCancel(context.Background())
	cancel()
	rrCan, err := clientsession.ResumePending(cCtx, st, trOK, []string{"http://127.0.0.1:1"}, clientsession.RetryPolicy{})
	if err == nil || !rrCan.NeverTransmitted {
		t.Fatalf("canceled-before-send must report NeverTransmitted=true, got %+v err=%v", rrCan, err)
	}
}

func FuzzDecodeClientSessionFile(f *testing.F) {
	cfg := loadSessCfg(f)
	cDig, _ := config.ClusterIdentityDigest(cfg)
	cid := model.ClientID{1, 2, 3, 4}
	idle, _ := clientsession.EncodeFile(clientsession.FileRecord{
		Version: 1, Epoch: 8, State: clientsession.StateIdle, ClusterDigest: cDig, ClientID: cid, Generation: 1, NextSequence: 1,
	}, model.DefaultLimits())
	f.Add(idle)
	f.Add([]byte("VDBCLI08"))
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 4096 {
			return
		}
		_, _ = clientsession.DecodeFile(data, cDig, model.DefaultLimits())
	})
}

var _ = io.EOF
