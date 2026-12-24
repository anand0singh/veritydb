package client

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"veritydb/internal/clientsession"
	"veritydb/internal/fsutil"
	"veritydb/internal/model"
	"veritydb/internal/session"
	"veritydb/internal/transaction"
	"veritydb/pkg/protocol"
)

type roundTripFunc func(req *http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func testClusterConfig(t *testing.T) ClusterConfig {
	t.Helper()
	cid, _ := ParseClusterID("11111111-1111-4111-8111-111111111111")
	return ClusterConfig{
		SchemaVersion: 1,
		ClusterID:     cid,
		Members: []MemberConfig{
			{NodeID: "node-1", PeerAddr: "127.0.0.1:17101", ClientAddr: "127.0.0.1:18101", DataDir: filepath.Join(t.TempDir(), "n1")},
			{NodeID: "node-2", PeerAddr: "127.0.0.1:17102", ClientAddr: "127.0.0.1:18102", DataDir: filepath.Join(t.TempDir(), "n2")},
			{NodeID: "node-3", PeerAddr: "127.0.0.1:17103", ClientAddr: "127.0.0.1:18103", DataDir: filepath.Join(t.TempDir(), "n3")},
		},
	}
}

func makeJSONResp(status int, body any) *http.Response {
	raw, _ := json.Marshal(body)
	return &http.Response{
		StatusCode: status,
		Header:     http.Header{"Content-Type": []string{"application/json; charset=utf-8"}},
		Body:       io.NopCloser(bytes.NewReader(raw)),
	}
}

func makeAcceptedResp(t *testing.T, clusterID, nodeID, attemptID string, cmd Command, decision string, origVer, carryIdx, term uint64, code model.BusinessResultCode, failSec transaction.FailureSection, failIdx int, failReason transaction.FailureReason, changes int) *http.Response {
	t.Helper()
	ar := session.AcceptedResult{
		ClientID:         model.ClientID(cmd.ClientID()),
		Sequence:         model.Sequence(cmd.Sequence()),
		Fingerprint:      model.Fingerprint(cmd.Fingerprint()),
		OriginalVersion:  origVer,
		Code:             code,
		HasFailure:       code != model.ResultOK,
		FailureSection:   failSec,
		FailureIndex:     failIdx,
		FailureReason:    failReason,
		EffectiveChanges: changes,
	}
	resBytes, err := session.EncodeAcceptedResult(ar)
	if err != nil {
		t.Fatalf("EncodeAcceptedResult: %v", err)
	}
	st := "ok"
	var fd *protocol.FailureDetailDTO
	if code != model.ResultOK {
		st = "rejected"
		fd = &protocol.FailureDetailDTO{Section: string(failSec), Index: failIdx, Reason: string(failReason)}
	}
	seq := protocol.Uint64String(cmd.Sequence())
	return makeJSONResp(http.StatusOK, protocol.ReplicatedTxnResponse{
		ProtocolVersion: protocol.ClientProtocolVersion1,
		SemanticsEpoch:  protocol.SemanticsEpoch8,
		Classification:  protocol.TxnTerminal,
		Decision:        decision,
		ClusterID:       clusterID,
		NodeID:          nodeID,
		Incarnation:     1,
		AttemptID:       attemptID,
		ClientID:        cmd.ClientID().String(),
		Sequence:        &seq,
		CommandSHA256:   cmd.Fingerprint().String(),
		Result: &protocol.ReplicatedTxnResultDTO{
			Authority:          "replicated_raft_rsm",
			Status:             st,
			Code:               code,
			OutcomeVersion:     protocol.Uint64String(origVer),
			CarryingEntryIndex: protocol.Uint64String(carryIdx),
			EntryTerm:          protocol.Uint64String(term),
			HasFailure:         code != model.ResultOK,
			Failure:            fd,
			EffectiveChanges:   changes,
			CanonicalResultB64: base64.StdEncoding.EncodeToString(resBytes),
		},
	})
}

func TestP12SDK02_03_05_GoldenOwnershipAndTransfer(t *testing.T) {
	// Golden byte parity with internal/model/testdata/golden_transfer.hex.
	rawHex, err := os.ReadFile(filepath.Join("..", "..", "internal", "model", "testdata", "golden_transfer.hex"))
	if err != nil {
		t.Fatalf("read golden_transfer.hex: %v", err)
	}
	wantBytes, err := hex.DecodeString(strings.TrimSpace(string(rawHex)))
	if err != nil {
		t.Fatalf("decode golden hex: %v", err)
	}
	goldenCmd, err := DecodeCanonicalCommand(wantBytes)
	if err != nil {
		t.Fatalf("DecodeCanonicalCommand: %v", err)
	}
	if !bytes.Equal(goldenCmd.CanonicalBytes(), wantBytes) {
		t.Fatalf("golden roundtrip bytes differ")
	}
	if goldenCmd.Fingerprint().String() != "2c062493ad57139d341ca250fe02721edff19f3c53b97b456fcc4b086e0a1aec" {
		t.Fatalf("unexpected golden digest: %s", goldenCmd.Fingerprint())
	}

	// Byte ownership: mutating caller slices after build and returned slices cannot alter Command.
	cid, _ := ParseClientID("0102030405060708090a0b0c0d0e0f10")
	key := []byte("acct:A")
	val := []byte("hello")
	cmd, err := NewCommandBuilder(cid, 1).Put(key, val).Build()
	if err != nil {
		t.Fatalf("Build: %v", err)
	}
	snapBytes := cmd.CanonicalBytes()
	key[0] = 'Z'
	val[0] = 'X'
	ret := cmd.CanonicalBytes()
	ret[0] ^= 0xff
	if !bytes.Equal(cmd.CanonicalBytes(), snapBytes) {
		t.Fatalf("command mutated through caller or returned slice alias")
	}

	// Duplicate mutation keys rejected structurally.
	if _, err := NewCommandBuilder(cid, 1).Put([]byte("k"), []byte("1")).Delete([]byte("k")).Build(); !errors.Is(err, ErrValidation) {
		t.Fatalf("expected ErrValidation for duplicate mutation key, got %v", err)
	}
	// Transfer validation: non-positive and identical keys rejected safely without negation overflow.
	if _, err := NewTransferCommand(cid, 1, []byte("a"), []byte("a"), 10); !errors.Is(err, ErrValidation) {
		t.Fatalf("expected same-key transfer refusal, got %v", err)
	}
	if _, err := NewTransferCommand(cid, 1, []byte("a"), []byte("b"), -9223372036854775808); !errors.Is(err, ErrValidation) {
		t.Fatalf("expected MinInt64 transfer refusal, got %v", err)
	}
	tx, err := NewTransferCommand(cid, 1, []byte("acct:A"), []byte("acct:B"), 125)
	if err != nil {
		t.Fatalf("NewTransferCommand: %v", err)
	}
	if tx.AssertionCount() != 1 || tx.MutationCount() != 2 {
		t.Fatalf("expected 1 assertion + 2 mutations in single atomic batch, got %d/%d", tx.AssertionCount(), tx.MutationCount())
	}
}

func TestP12SDK04_08_09_ValidationRedirectAndEndpointSafety(t *testing.T) {
	cfg := testClusterConfig(t)
	if _, err := NewClient(Options{
		Cluster:   cfg,
		Endpoints: []string{"http://user:pass@127.0.0.1:18101", "http://127.0.0.1:18102", "http://127.0.0.1:18103"},
	}); !errors.Is(err, ErrValidation) {
		t.Fatalf("expected userinfo URL rejection, got %v", err)
	}
	if _, err := NewClient(Options{
		Cluster:   cfg,
		Endpoints: []string{"http://127.0.0.1:18101/peer/v1", "http://127.0.0.1:18102", "http://127.0.0.1:18103"},
	}); !errors.Is(err, ErrValidation) {
		t.Fatalf("expected path URL rejection, got %v", err)
	}

	var hitUnconfigured atomic.Bool
	tr := &http.Transport{}
	// Use a custom RoundTripper wrapped via http.Client on Client is done via HTTPTransport? Wait:
	// http.Transport.DialContext isn't a RoundTripper, so register a custom protocol handler via Transport.RegisterProtocol.
	tr.RegisterProtocol("http", roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Host == "evil.example:9999" {
			hitUnconfigured.Store(true)
			return nil, errors.New("should never reach unconfigured host")
		}
		if req.URL.Path == "/v1/transactions" {
			return &http.Response{
				StatusCode: http.StatusTemporaryRedirect,
				Header:     http.Header{"Location": []string{"http://evil.example:9999/steal"}},
				Body:       io.NopCloser(strings.NewReader("")),
			}, nil
		}
		// ReadV2 returning LOCAL when LINEARIZABLE requested must be rejected!
		return makeJSONResp(http.StatusOK, protocol.ReadV2Response{
			ProtocolVersion: 1,
			SemanticsEpoch:  8,
			ClusterID:       cfg.ClusterID.String(),
			NodeID:          "node-1",
			Mode:            "LOCAL",
			StaleAllowed:    true,
			SnapshotVersion: 5,
			RetentionFloor:  0,
			Items:           []protocol.ReadV2ItemDTO{{Key: base64.StdEncoding.EncodeToString([]byte("k")), Status: "NEVER_MUTATED"}},
		}), nil
	}))

	cl, err := NewClient(Options{Cluster: cfg, HTTPTransport: tr, AttemptTimeout: 500 * time.Millisecond, TotalTimeout: 500 * time.Millisecond})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = cl.Close() }()

	cid, _ := ParseClientID("0102030405060708090a0b0c0d0e0f11")
	cmd, _ := NewCommandBuilder(cid, 1).Put([]byte("k"), []byte("v")).Build()
	out := cl.SubmitAttempt(context.Background(), cl.Endpoints()[0], cmd, "att-redir")
	if out.Classification != TxnUnknown || !out.ProtocolMismatch || hitUnconfigured.Load() {
		t.Fatalf("redirect must not follow and must yield UNKNOWN ProtocolMismatch: %+v hitEvil=%v", out, hitUnconfigured.Load())
	}

	// Strong read must reject silent LOCAL downgrade.
	_, rerr := cl.Get(context.Background(), []byte("k"), ReadOptions{Mode: ModeLinearizable, TargetMember: "node-1", Timeout: 250 * time.Millisecond})
	if !errors.Is(rerr, ErrProtocolMismatch) {
		t.Fatalf("expected ErrProtocolMismatch on silent LOCAL downgrade, got %v", rerr)
	}

	// AT_VERSION requires explicit AtVersion (including 0 allowed).
	if _, err := cl.Get(context.Background(), []byte("k"), ReadOptions{Mode: ModeAtVersion}); !errors.Is(err, ErrValidation) {
		t.Fatalf("expected ErrValidation when AtVersion omitted, got %v", err)
	}
}

func TestP12SES07_08_MalformedThenReplayAndStickyUnknown(t *testing.T) {
	cfg := testClusterConfig(t)
	var mu sync.Mutex
	var seenEPs []string
	var seenAttemptIDs []string
	var callCount int
	var script string

	tr := &http.Transport{}
	tr.RegisterProtocol("http", roundTripFunc(func(req *http.Request) (*http.Response, error) {
		var body protocol.ReplicatedTxnRequest
		b, _ := io.ReadAll(req.Body)
		_ = json.Unmarshal(b, &body)
		attID := ""
		if body.AttemptID != nil {
			attID = *body.AttemptID
		}
		canon, _ := base64.StdEncoding.DecodeString(*body.CommandB64)
		cmd, _ := DecodeCanonicalCommand(canon)

		mu.Lock()
		callCount++
		n := callCount
		seenEPs = append(seenEPs, req.URL.Host)
		seenAttemptIDs = append(seenAttemptIDs, attID)
		mode := script
		mu.Unlock()

		nodeID := "node-1"
		switch req.URL.Host {
		case "127.0.0.1:18102":
			nodeID = "node-2"
		case "127.0.0.1:18103":
			nodeID = "node-3"
		}

		if mode == "malformed_then_replay" {
			if n == 1 {
				return &http.Response{
					StatusCode: 200,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader("{truncated")),
				}, nil
			}
			return makeAcceptedResp(t, cfg.ClusterID.String(), nodeID, attID, cmd, "ACCEPTED_REPLAY", 3, 9, 2, model.ResultOK, "", 0, "", 1), nil
		}
		// sticky_unknown: attempt 1 drops, attempt 2 returns NOT_ADMITTED NOT_LEADER, attempt 3 returns permanent NOT_ADMITTED.
		if n == 1 {
			return nil, errors.New("connection reset after possible admission")
		}
		if n == 2 {
			return makeJSONResp(http.StatusServiceUnavailable, protocol.ReplicatedTxnResponse{
				ProtocolVersion: 1,
				Classification:  protocol.TxnNotAdmitted,
				ClusterID:       cfg.ClusterID.String(),
				NodeID:          nodeID,
				AttemptID:       attID,
				LeaderHint:      "evil-node-99", // must be ignored!
				Error:           &protocol.ErrorEnvelope{Code: model.ErrNotLeader, Category: model.CategoryLeadership, Message: "not leader"},
			}), nil
		}
		return makeJSONResp(http.StatusBadRequest, protocol.ReplicatedTxnResponse{
			ProtocolVersion: 1,
			Classification:  protocol.TxnNotAdmitted,
			ClusterID:       cfg.ClusterID.String(),
			NodeID:          nodeID,
			AttemptID:       attID,
			Error:           &protocol.ErrorEnvelope{Code: model.ErrInvalidCommand, Category: model.CategoryValidation, Message: "permanent reject"},
		}), nil
	}))

	cl, err := NewClient(Options{Cluster: cfg, HTTPTransport: tr})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = cl.Close() }()

	// Scenario 1: malformed response followed by valid ACCEPTED_REPLAY on different attempt ID.
	script = "malformed_then_replay"
	s1, err := InitSession(t.TempDir(), cfg)
	if err != nil {
		t.Fatalf("InitSession: %v", err)
	}
	defer func() { _ = s1.Close() }()
	now := time.Now()
	pol := RetryPolicy{
		TotalTimeout:   5 * time.Second,
		AttemptTimeout: 500 * time.Millisecond,
		InitialBackoff: 10 * time.Millisecond,
		MaxBackoff:     50 * time.Millisecond,
		MaxAttempts:    4,
		Now:            func() time.Time { return now },
		Sleep:          func(_ context.Context, d time.Duration) error { now = now.Add(d); return nil },
		JitterFloat:    func() float64 { return 0.5 },
	}
	draft, _ := NewCommandBuilder(ClientID{}, 0).Put([]byte("a"), []byte("1")).BuildDraft()
	rr, err := s1.ExecuteDraft(context.Background(), cl, draft, pol)
	if err != nil || rr.Saved == nil || rr.FinalOutcome.Decision != DecisionAcceptedReplay {
		t.Fatalf("expected ACCEPTED_REPLAY after malformed attempt, got rr=%+v err=%v", rr, err)
	}
	if len(seenAttemptIDs) != 2 || seenAttemptIDs[0] == seenAttemptIDs[1] {
		t.Fatalf("expected distinct attempt IDs across retry, got %v", seenAttemptIDs)
	}

	// Scenario 2: earlier UNKNOWN survives later NOT_ADMITTED and permanent NOT_ADMITTED.
	mu.Lock()
	callCount = 0
	script = "sticky_unknown"
	mu.Unlock()
	s2, err := InitSession(t.TempDir(), cfg)
	if err != nil {
		t.Fatalf("InitSession 2: %v", err)
	}
	defer func() { _ = s2.Close() }()
	_, err = s2.ExecuteDraft(context.Background(), cl, draft, pol)
	if !errors.Is(err, ErrUnknownOutcome) {
		t.Fatalf("expected sticky ErrUnknownOutcome over later NOT_ADMITTED, got %v", err)
	}
	st, _ := s2.Status()
	if st.State != "PENDING" {
		t.Fatalf("session must stay PENDING on sticky UNKNOWN, got %s", st.State)
	}
}

type failRenameFS struct {
	fsutil.OSFS
	failNext atomic.Bool
}

func (f *failRenameFS) RenameReplace(oldPath, newPath string) error {
	if f.failNext.CompareAndSwap(true, false) {
		return errors.New("injected disk full on rename")
	}
	return f.OSFS.RenameReplace(oldPath, newPath)
}

func TestP12SES05_ResultPersistFailedSeparatesRemoteAcceptance(t *testing.T) {
	cfg := testClusterConfig(t)
	icfg, err := cfg.toInternal()
	if err != nil {
		t.Fatalf("toInternal: %v", err)
	}
	dir := t.TempDir()
	ffs := &failRenameFS{}
	st, err := clientsession.Init(dir, icfg, clientsession.Options{FS: ffs})
	if err != nil {
		t.Fatalf("clientsession.Init: %v", err)
	}
	sess := &Session{dir: dir, store: st, cfg: cfg}
	defer func() { _ = sess.Close() }()

	tr := &http.Transport{}
	tr.RegisterProtocol("http", roundTripFunc(func(req *http.Request) (*http.Response, error) {
		var body protocol.ReplicatedTxnRequest
		b, _ := io.ReadAll(req.Body)
		_ = json.Unmarshal(b, &body)
		canon, _ := base64.StdEncoding.DecodeString(*body.CommandB64)
		cmd, _ := DecodeCanonicalCommand(canon)
		return makeAcceptedResp(t, cfg.ClusterID.String(), "node-1", *body.AttemptID, cmd, "ACCEPTED_NEW", 7, 7, 1, model.ResultOK, "", 0, "", 1), nil
	}))
	cl, _ := NewClient(Options{Cluster: cfg, HTTPTransport: tr})
	defer func() { _ = cl.Close() }()

	draft, _ := NewCommandBuilder(ClientID{}, 0).Put([]byte("k"), []byte("v")).BuildDraft()
	if _, err := sess.BeginDraft(draft); err != nil {
		t.Fatalf("BeginDraft: %v", err)
	}
	ffs.failNext.Store(true)
	rr, err := sess.Resume(context.Background(), cl)
	if !errors.Is(err, ErrResultPersistFailed) {
		t.Fatalf("expected ErrResultPersistFailed, got %v", err)
	}
	var se *SDKError
	if !errors.As(err, &se) || se.Outcome == nil || se.Outcome.ReceiptDurable {
		t.Fatalf("expected SDKError with non-durable verified Outcome, got %+v", se)
	}
	if rr.Saved != nil || rr.FinalOutcome.Result == nil || rr.FinalOutcome.Result.OriginalVersion != 7 {
		t.Fatalf("unexpected ResumeResult: %+v", rr)
	}
	_ = sess.Close()

	// Reopen validates PENDING survived cleanly (never lost or silently advanced!).
	reopened, err := OpenSession(dir, cfg)
	if err != nil {
		t.Fatalf("OpenSession after persist failure: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	sv, _ := reopened.Status()
	if sv.State != "PENDING" || sv.SlotSequence != 1 {
		t.Fatalf("expected PENDING seq=1 after reopen, got %+v", sv)
	}
}

func TestP12SDK10_CloseBorrowedTransportAndSessionIsolation(t *testing.T) {
	cfg := testClusterConfig(t)
	tr := &http.Transport{}
	cl, err := NewClient(Options{Cluster: cfg, HTTPTransport: tr})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	// Repeated Close is idempotent.
	if err := cl.Close(); err != nil {
		t.Fatalf("Close 1: %v", err)
	}
	if err := cl.Close(); err != nil {
		t.Fatalf("Close 2: %v", err)
	}
	// Operations after Close fail cleanly with ErrClosed.
	if _, err := cl.Get(context.Background(), []byte("k"), ReadOptions{}); !errors.Is(err, ErrClosed) {
		t.Fatalf("expected ErrClosed after Close, got %v", err)
	}
	// Exclusive lock prevents duplicate OpenSession on same directory.
	d := t.TempDir()
	s1, err := InitSession(d, cfg)
	if err != nil {
		t.Fatalf("InitSession: %v", err)
	}
	if _, err := OpenSession(d, cfg); !errors.Is(err, ErrSessionLocked) {
		t.Fatalf("expected ErrSessionLocked on concurrent open, got %v", err)
	}
	_ = s1.Close()
}
