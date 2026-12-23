package rsmclient_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/rsmclient"
	"veritydb/pkg/protocol"
)

func sampleCmd(t testing.TB) (model.UserCommand, string) {
	t.Helper()
	cmd := model.UserCommand{
		ClientID:  model.ClientID{1, 2, 3, 4},
		Sequence:  42,
		Mutations: []model.Mutation{model.NewPutMutation([]byte("k"), []byte("v"))},
	}
	b, err := model.EncodeUserCommand(cmd, model.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(b)
	return cmd, hex.EncodeToString(sum[:])
}

func TestP07API09ACK10OneAttemptClientSecurityAndMalformedResponses(t *testing.T) {
	cmd, sumHex := sampleCmd(t)

	// Case 1: Redirect response MUST NOT be followed AND MUST NOT trigger a second POST!
	var redirCalls, redirTargetCalls atomic.Int32
	redirTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirTargetCalls.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer redirTarget.Close()

	redirSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		redirCalls.Add(1)
		http.Redirect(w, r, redirTarget.URL, http.StatusTemporaryRedirect)
	}))
	defer redirSrv.Close()

	cl := rsmclient.New(rsmclient.Options{
		ExpectedClusterID: "11111111-1111-4111-8111-111111111111",
		EndpointNodeIDs: map[string]string{
			redirSrv.URL: "node-1",
		},
	})
	defer cl.Close()

	resRedir := cl.SubmitTxnOnce(context.Background(), redirSrv.URL, cmd, "att-redir")
	if resRedir.Classification != protocol.TxnUnknown || !resRedir.MalformedServer || redirCalls.Load() != 1 || redirTargetCalls.Load() != 0 {
		t.Fatalf("redirect handling violation: %+v calls=%d targetCalls=%d", resRedir, redirCalls.Load(), redirTargetCalls.Load())
	}

	// Case 2: Abrupt connection close AFTER receiving request -> exactly 1 POST -> UNKNOWN with retry warning & preserved identity.
	var dropCalls atomic.Int32
	dropSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dropCalls.Add(1)
		if hj, ok := w.(http.Hijacker); ok {
			conn, _, err := hj.Hijack()
			if err == nil {
				_ = conn.Close()
				return
			}
		}
	}))
	defer dropSrv.Close()

	cl2 := rsmclient.New(rsmclient.Options{})
	defer cl2.Close()
	resDrop := cl2.SubmitTxnOnce(context.Background(), dropSrv.URL, cmd, "att-drop")
	if resDrop.Classification != protocol.TxnUnknown || dropCalls.Load() != 1 ||
		resDrop.ClientID != cmd.ClientID.String() || resDrop.Sequence != 42 || resDrop.CommandSHA256 != sumHex || resDrop.RetryWarning == "" {
		t.Fatalf("dropped connection handling violation: %+v calls=%d", resDrop, dropCalls.Load())
	}

	// Case 3: Maliciously malformed TERMINAL payloads (wrong attempt_id, wrong client_id, zero version, impossible combination, truncated JSON, wrong protocol version) -> NONE can become TERMINAL!
	badPayloads := []string{
		`{"protocol_version":1,"classification":"TERMINAL","cluster_id":"11111111-1111-4111-8111-111111111111","node_id":"node-1","incarnation":"1","attempt_id":"WRONG-ATT","client_id":"01020304000000000000000000000000","sequence":"42","command_sha256":"` + sumHex + `","result":{"authority":"replicated_raft_rsm","status":"ok","code":"OK","outcome_version":"2","carrying_entry_index":"2","entry_term":"1","has_failure":false,"effective_changes":1,"not_deduplicated":true}}`,
		`{"protocol_version":1,"classification":"TERMINAL","cluster_id":"11111111-1111-4111-8111-111111111111","node_id":"node-1","incarnation":"1","attempt_id":"att-bad","client_id":"ffffffff000000000000000000000000","sequence":"42","command_sha256":"` + sumHex + `","result":{"authority":"replicated_raft_rsm","status":"ok","code":"OK","outcome_version":"2","carrying_entry_index":"2","entry_term":"1","has_failure":false,"effective_changes":1,"not_deduplicated":true}}`,
		`{"protocol_version":1,"classification":"TERMINAL","cluster_id":"11111111-1111-4111-8111-111111111111","node_id":"node-1","incarnation":"1","attempt_id":"att-bad","client_id":"01020304000000000000000000000000","sequence":"42","command_sha256":"` + sumHex + `","result":{"authority":"replicated_raft_rsm","status":"ok","code":"OK","outcome_version":"0","carrying_entry_index":"2","entry_term":"1","has_failure":false,"effective_changes":1,"not_deduplicated":true}}`,
		`{"protocol_version":1,"classification":"TERMINAL","cluster_id":"11111111-1111-4111-8111-111111111111","node_id":"node-1","incarnation":"1","attempt_id":"att-bad","result":null}`,
		`{"protocol_version":99,"classification":"TERMINAL","cluster_id":"11111111-1111-4111-8111-111111111111","node_id":"node-1","incarnation":"1","attempt_id":"att-bad","client_id":"01020304000000000000000000000000","sequence":"42","command_sha256":"` + sumHex + `","result":{"authority":"replicated_raft_rsm","status":"ok","code":"OK","outcome_version":"2","carrying_entry_index":"2","entry_term":"1","has_failure":false,"effective_changes":1,"not_deduplicated":true}}`,
		`{"protocol_version":1,"classification":"TERMINAL"`,
	}
	for i, raw := range badPayloads {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(raw))
		}))
		res := cl2.SubmitTxnOnce(context.Background(), srv.URL, cmd, "att-bad")
		srv.Close()
		if res.Classification != protocol.TxnUnknown || !res.MalformedServer {
			t.Fatalf("case %d accepted invalid TERMINAL payload: %+v", i, res)
		}
	}

	// Case 4: Endpoint outside configured allow-list MUST be refused locally with NOT_ADMITTED (zero HTTP calls).
	var unauthCalls atomic.Int32
	unauthSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		unauthCalls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{"should": "never_be_called"})
	}))
	defer unauthSrv.Close()
	resUnauth := cl.SubmitTxnOnce(context.Background(), unauthSrv.URL, cmd, "att-unauth")
	if resUnauth.Classification != protocol.TxnNotAdmitted || unauthCalls.Load() != 0 {
		t.Fatalf("expected unconfigured endpoint blocked before network, got %+v calls=%d", resUnauth, unauthCalls.Load())
	}
}
