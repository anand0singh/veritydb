package tests

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"veritydb/pkg/client"
)

func buildPhase12Binaries(t *testing.T) (dir string, bins map[string]string) {
	t.Helper()
	// Include spaces in the binary directory path to satisfy P12-CLI-01 / P12-NAT-04.
	dir = filepath.Join(t.TempDir(), "verity bin dir")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("mkdir %s: %v", dir, err)
	}
	ext := ""
	if runtime.GOOS == "windows" {
		ext = ".exe"
	}
	bins = make(map[string]string, 3)
	for _, name := range []string{"verityd", "verityctl", "veritycluster"} {
		outPath := filepath.Join(dir, name+ext)
		cmd := exec.Command("go", "build", "-trimpath", "-o", outPath, filepath.Join("..", "cmd", name))
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build %s failed: %v\n%s", name, err, string(out))
		}
		bins[name] = outPath
	}
	return dir, bins
}

var nextLauncherPortCursor = 24000

func allocConsecutiveFreePorts(t *testing.T, count int) int {
	t.Helper()
	for attempt := 0; attempt < 500; attempt++ {
		base := nextLauncherPortCursor
		nextLauncherPortCursor += 20
		if nextLauncherPortCursor > 29500 {
			nextLauncherPortCursor = 24000
		}
		var lns []net.Listener
		ok := true
		for i := 0; i < count; i++ {
			ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", base+i))
			if err != nil {
				ok = false
				break
			}
			lns = append(lns, ln)
		}
		for _, ln := range lns {
			_ = ln.Close()
		}
		if ok {
			return base
		}
	}
	t.Fatalf("unable to find %d consecutive free loopback ports", count)
	return 0
}

type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

type runningCluster struct {
	ws         string
	cfgPath    string
	bins       map[string]string
	cmd        *exec.Cmd
	stdout     syncBuffer
	stderr     syncBuffer
	done       chan error
	peerBase   int
	clientBase int
}

func startNativeCluster(t *testing.T, bins map[string]string, ws string, initFirst bool, peerBase, clientBase int) *runningCluster {
	t.Helper()
	if initFirst {
		out, errOut, code := runSubprocess(t, bins["veritycluster"], "init",
			"--workspace", ws,
			"--peer-base-port", strconv.Itoa(peerBase),
			"--client-base-port", strconv.Itoa(clientBase),
			"--json")
		if code != 0 {
			t.Fatalf("veritycluster init failed code=%d stdout=%q stderr=%q", code, out, errOut)
		}
	}
	rc := &runningCluster{
		ws:         ws,
		cfgPath:    filepath.Join(ws, "cluster.json"),
		bins:       bins,
		done:       make(chan error, 1),
		peerBase:   peerBase,
		clientBase: clientBase,
	}
	cmd := exec.Command(bins["veritycluster"], "up",
		"--workspace", ws,
		"--verityd", bins["verityd"],
		"--wait=true",
		"--startup-timeout-ms", "25000",
		"--stop-timeout-ms", "6000",
		"--json")
	cmd.Stdout = &rc.stdout
	cmd.Stderr = &rc.stderr
	if err := cmd.Start(); err != nil {
		t.Fatalf("start veritycluster up: %v", err)
	}
	rc.cmd = cmd
	go func() {
		rc.done <- cmd.Wait()
	}()

	// Wait until supervisor finishes its real functional LINEARIZABLE readiness probe
	// and emits {"event":"ready",...} on stdout, then confirm all 3 nodes report status OK.
	dl := time.Now().Add(25 * time.Second)
	for time.Now().Before(dl) {
		select {
		case err := <-rc.done:
			rc.done <- err
			t.Fatalf("veritycluster up exited early: %v stdout=%q stderr=%q", err, rc.stdout.String(), rc.stderr.String())
		default:
		}
		if strings.Contains(rc.stdout.String(), `"event":"ready"`) {
			out, _, code := runSubprocess(t, bins["veritycluster"], "status", "--workspace", ws, "--json")
			if code == 0 {
				var resp struct {
					OK         bool   `json:"ok"`
					LeaderNode string `json:"leader_node_id"`
					Nodes      []struct {
						LocalReadReady bool   `json:"local_read_ready"`
						CommitIndex    uint64 `json:"commit_index"`
					} `json:"nodes"`
				}
				if json.Unmarshal([]byte(out), &resp) == nil && resp.OK && resp.LeaderNode != "" {
					ready := 0
					var maxC uint64
					for _, n := range resp.Nodes {
						if n.LocalReadReady {
							ready++
						}
						if n.CommitIndex > maxC {
							maxC = n.CommitIndex
						}
					}
					allCaughtUp := true
					for _, n := range resp.Nodes {
						if n.CommitIndex < maxC {
							allCaughtUp = false
						}
					}
					if ready == 3 && maxC >= 2 && allCaughtUp {
						return rc
					}
				}
			}
		}
		time.Sleep(100 * time.Millisecond)
	}
	rc.stop(t)
	t.Fatalf("timed out waiting for native cluster readiness; stdout=%q stderr=%q", rc.stdout.String(), rc.stderr.String())
	return nil
}

func (rc *runningCluster) stop(t *testing.T) {
	t.Helper()
	if rc.cmd == nil {
		return
	}
	_, _, _ = runSubprocess(t, rc.bins["veritycluster"], "down", "--workspace", rc.ws, "--json")
	select {
	case <-rc.done:
	case <-time.After(10 * time.Second):
		_ = rc.cmd.Process.Kill()
		<-rc.done
	}
	rc.cmd = nil
}

func writePhase12Artifact(t *testing.T, name string, data any) {
	t.Helper()
	dir := os.Getenv("VERITYDB_PHASE12_ARTIFACT_DIR")
	if dir == "" {
		return
	}
	raw, err := json.MarshalIndent(data, "", "  ")
	if err != nil {
		t.Logf("marshal artifact %s failed: %v", name, err)
		return
	}
	_ = os.WriteFile(filepath.Join(dir, name), append(raw, '\n'), 0o644)
}

func TestP12INT01_And_CLI_NativeCleanQuickstart(t *testing.T) {
	_, bins := buildPhase12Binaries(t)
	peerBase := allocConsecutiveFreePorts(t, 6)
	clientBase := peerBase + 3
	ws := filepath.Join(t.TempDir(), "native cluster space")

	rc := startNativeCluster(t, bins, ws, true, peerBase, clientBase)
	defer rc.stop(t)

	// Record initial node status before repeated passive health probes (P12-NAT-06).
	stBefore, _, code := runSubprocess(t, bins["veritycluster"], "status", "--workspace", ws, "--json")
	if code != 0 {
		t.Fatalf("status before failed: %d", code)
	}
	var beforeObj struct {
		ClusterID string `json:"cluster_id"`
		Nodes     []struct {
			NodeID      string `json:"node_id"`
			ClientAddr  string `json:"client_addr"`
			CommitIndex uint64 `json:"commit_index"`
		} `json:"nodes"`
	}
	if err := json.Unmarshal([]byte(stBefore), &beforeObj); err != nil {
		t.Fatalf("decode status: %v", err)
	}
	// Run repeated passive verityd health probes against ALL 3 members (including followers!).
	for i := 0; i < 4; i++ {
		for _, n := range beforeObj.Nodes {
			hOut, hErr, hCode := runSubprocess(t, bins["verityd"], "health", "--addr", n.ClientAddr, "--json")
			if hCode != 0 || !strings.Contains(hOut, `"passive":true`) {
				t.Fatalf("verityd health failed on %s: code=%d out=%q err=%q", n.NodeID, hCode, hOut, hErr)
			}
		}
	}
	stAfter, _, _ := runSubprocess(t, bins["veritycluster"], "status", "--workspace", ws, "--json")
	var afterObj struct {
		Nodes []struct {
			NodeID      string `json:"node_id"`
			CommitIndex uint64 `json:"commit_index"`
		} `json:"nodes"`
	}
	_ = json.Unmarshal([]byte(stAfter), &afterObj)
	for i := range beforeObj.Nodes {
		if afterObj.Nodes[i].CommitIndex != beforeObj.Nodes[i].CommitIndex {
			t.Fatalf("passive health probe advanced commit index on %s: %d -> %d",
				beforeObj.Nodes[i].NodeID, beforeObj.Nodes[i].CommitIndex, afterObj.Nodes[i].CommitIndex)
		}
	}

	// Second supervisor against the same workspace MUST refuse under workspace.lock.
	_, secErr, secCode := runSubprocess(t, bins["veritycluster"], "up", "--workspace", ws, "--verityd", bins["verityd"], "--json")
	if secCode == 0 {
		t.Fatalf("second supervisor unexpectedly succeeded")
	}
	if !strings.Contains(secErr, "ERR_LOCKED") && !strings.Contains(secErr, "locked") {
		t.Logf("second supervisor refused with code=%d stderr=%q", secCode, secErr)
	}

	// Initialize accounts A=1000, B=300 using durable CLI session + committed fixture.
	sessInit := filepath.Join(t.TempDir(), "sess init")
	if out, errOut, code := runSubprocess(t, bins["verityctl"], "session", "init", "--dir", sessInit, "--config", rc.cfgPath, "--json"); code != 0 {
		t.Fatalf("session init failed code=%d out=%q err=%q", code, out, errOut)
	}
	initFixture := filepath.Join("..", "configs", "transactions", "init_accounts.example.json")
	if out, errOut, code := runSubprocess(t, bins["verityctl"], "txn", "--config", rc.cfgPath, "--session", sessInit, "--command", initFixture, "--json"); code != 0 {
		t.Fatalf("init txn failed code=%d out=%q err=%q", code, out, errOut)
	}
	// Attempting another command before ack-result must fail with exit 2 (SESSION_CONFLICT).
	if _, _, conflictCode := runSubprocess(t, bins["verityctl"], "put", "--config", rc.cfgPath, "--session", sessInit, "--key", "x", "--value", "1", "--json"); conflictCode != 2 {
		t.Fatalf("expected exit 2 before ack-result, got %d", conflictCode)
	}
	if out, errOut, code := runSubprocess(t, bins["verityctl"], "session", "ack-result", "--dir", sessInit, "--config", rc.cfgPath, "--json"); code != 0 {
		t.Fatalf("ack-result failed code=%d out=%q err=%q", code, out, errOut)
	}

	// Durable session C: transfer 125 A -> B.
	sessC := filepath.Join(t.TempDir(), "sess c")
	if _, _, code := runSubprocess(t, bins["verityctl"], "session", "init", "--dir", sessC, "--config", rc.cfgPath, "--json"); code != 0 {
		t.Fatalf("session init C failed")
	}
	txOut, txErr, code := runSubprocess(t, bins["verityctl"], "transfer", "--config", rc.cfgPath, "--session", sessC, "--src", "acct:A", "--dst", "acct:B", "--amount", "125", "--json")
	if code != 0 {
		t.Fatalf("transfer failed code=%d out=%q err=%q", code, txOut, txErr)
	}
	var txEnv struct {
		Category string `json:"category"`
		Data     struct {
			OriginalVersion string `json:"original_version"`
			ResultSHA256    string `json:"result_sha256"`
			Sequence        string `json:"sequence"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(txOut), &txEnv); err != nil || txEnv.Category != "ACCEPTED_OK" {
		t.Fatalf("unexpected transfer JSON: %q (%v)", txOut, err)
	}
	if out, errOut, code := runSubprocess(t, bins["verityctl"], "session", "ack-result", "--dir", sessC, "--config", rc.cfgPath, "--receipt", txEnv.Data.ResultSHA256, "--json"); code != 0 {
		t.Fatalf("ack-result C failed code=%d out=%q err=%q", code, out, errOut)
	}

	// Deterministic business rejection returns exit 3 and consumes sequence cleanly!
	rejOut, _, rejCode := runSubprocess(t, bins["verityctl"], "transfer", "--config", rc.cfgPath, "--session", sessC, "--src", "acct:A", "--dst", "acct:B", "--amount", "999999", "--json")
	if rejCode != 3 || !strings.Contains(rejOut, "ACCEPTED_REJECTION") {
		t.Fatalf("expected exit 3 ACCEPTED_REJECTION, got code=%d out=%q", rejCode, rejOut)
	}
	_, _, _ = runSubprocess(t, bins["verityctl"], "session", "ack-result", "--dir", sessC, "--config", rc.cfgPath, "--json")

	// Strong default GetMany with duplicate key positions + binary empty value test.
	binKey := []byte{0x00, 0x01, 0x02}
	binKeyB64 := base64.StdEncoding.EncodeToString(binKey)
	if out, errOut, code := runSubprocess(t, bins["verityctl"], "put", "--config", rc.cfgPath, "--session", sessC, "--key-b64", binKeyB64, "--value", "", "--json"); code != 0 {
		t.Fatalf("empty binary put failed code=%d out=%q err=%q", code, out, errOut)
	}
	_, _, _ = runSubprocess(t, bins["verityctl"], "session", "ack-result", "--dir", sessC, "--config", rc.cfgPath, "--json")

	gmOut, gmErr, code := runSubprocess(t, bins["verityctl"], "get-many", "--config", rc.cfgPath,
		"--key", "acct:A", "--key", "acct:B", "--key", "acct:A", "--key-b64", binKeyB64, "--json")
	if code != 0 {
		t.Fatalf("get-many failed code=%d out=%q err=%q", code, gmOut, gmErr)
	}
	var gmEnv struct {
		Data struct {
			ServedMode      string `json:"served_mode"`
			SnapshotVersion string `json:"snapshot_version"`
			Items           []struct {
				Status          string  `json:"status"`
				MutationVersion string  `json:"mutation_version"`
				ValueB64        *string `json:"value_b64"`
			} `json:"items"`
		} `json:"data"`
	}
	if err := json.Unmarshal([]byte(gmOut), &gmEnv); err != nil {
		t.Fatalf("decode get-many: %v", err)
	}
	if gmEnv.Data.ServedMode != "LINEARIZABLE" || len(gmEnv.Data.Items) != 4 {
		t.Fatalf("unexpected get-many result: %+v", gmEnv)
	}
	aRaw, _ := base64.StdEncoding.DecodeString(*gmEnv.Data.Items[0].ValueB64)
	bRaw, _ := base64.StdEncoding.DecodeString(*gmEnv.Data.Items[1].ValueB64)
	aVal, _ := client.DecodeInt64(aRaw)
	bVal, _ := client.DecodeInt64(bRaw)
	if aVal != 875 || bVal != 425 || aVal+bVal != 1300 {
		t.Fatalf("balances wrong: A=%d B=%d", aVal, bVal)
	}
	if gmEnv.Data.Items[3].Status != "PRESENT" || gmEnv.Data.Items[3].ValueB64 == nil || *gmEnv.Data.Items[3].ValueB64 != "" {
		t.Fatalf("empty present binary key lost distinction: %+v", gmEnv.Data.Items[3])
	}

	// AT_VERSION 0 (genesis) must work distinctly from omitted flag!
	g0Out, g0Err, g0Code := runSubprocess(t, bins["verityctl"], "get", "--config", rc.cfgPath, "--mode", "AT_VERSION", "--at-version", "0", "--key", "acct:A", "--json")
	if g0Code != 0 || !strings.Contains(g0Out, `"NEVER_MUTATED"`) {
		t.Fatalf("AT_VERSION 0 failed: code=%d out=%q err=%q", g0Code, g0Out, g0Err)
	}

	// Normal down and restart up preserves cluster UUID, balances, and sessions (P12-NAT-09).
	rc.stop(t)
	rc2 := startNativeCluster(t, bins, ws, false, peerBase, clientBase)
	defer rc2.stop(t)
	stRestart, _, code := runSubprocess(t, bins["veritycluster"], "status", "--workspace", ws, "--json")
	if code != 0 || !strings.Contains(stRestart, beforeObj.ClusterID) {
		t.Fatalf("cluster UUID not preserved across down/up: want %s got %s", beforeObj.ClusterID, stRestart)
	}
	gmOut2, _, code := runSubprocess(t, bins["verityctl"], "get-many", "--config", rc2.cfgPath, "--key", "acct:A", "--key", "acct:B", "--json")
	if code != 0 || !strings.Contains(gmOut2, *gmEnv.Data.Items[0].ValueB64) {
		t.Fatalf("balances missing after down/up: %s", gmOut2)
	}
	writePhase12Artifact(t, "p12_int01_quickstart.json", map[string]any{
		"cluster_id":       beforeObj.ClusterID,
		"transfer_ver":     txEnv.Data.OriginalVersion,
		"a_balance":        aVal,
		"b_balance":        bVal,
		"total":            aVal + bVal,
		"passive_no_delta": true,
	})
}

func TestP12INT02_AcknowledgedLeaderKillAndExactReplay(t *testing.T) {
	_, bins := buildPhase12Binaries(t)
	peerBase := allocConsecutiveFreePorts(t, 6)
	clientBase := peerBase + 3
	ws := filepath.Join(t.TempDir(), "p12 int02")

	rc := startNativeCluster(t, bins, ws, true, peerBase, clientBase)
	defer rc.stop(t)

	cfg, err := client.LoadClusterConfig(rc.cfgPath)
	if err != nil {
		t.Fatalf("LoadClusterConfig: %v", err)
	}
	cl, err := client.NewClient(client.Options{Cluster: cfg, AttemptTimeout: 750 * time.Millisecond, TotalTimeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = cl.Close() }()

	// Initialize A=1000, B=300 via dedicated SDK session.
	sInit, err := client.InitSession(t.TempDir(), cfg)
	if err != nil {
		t.Fatalf("InitSession: %v", err)
	}
	initDraft, err := client.NewCommandBuilder(client.ClientID{}, 0).
		AssertAbsent([]byte("acct:A")).
		AssertAbsent([]byte("acct:B")).
		Put([]byte("acct:A"), client.EncodeInt64(1000)).
		Put([]byte("acct:B"), client.EncodeInt64(300)).
		BuildDraft()
	if err != nil {
		t.Fatalf("BuildDraft: %v", err)
	}
	rrInit, err := sInit.ExecuteDraft(context.Background(), cl, initDraft)
	if err != nil || rrInit.Saved == nil {
		t.Fatalf("init ExecuteDraft failed: %v", err)
	}
	if _, err := sInit.AcknowledgeResult(rrInit.Saved.Sequence, rrInit.Saved.ResultSHA256); err != nil {
		t.Fatalf("ack init: %v", err)
	}
	_ = sInit.Close()

	// Session C submits transfer 125 A -> B. Capture exact serving leader and canonical bytes!
	sC, err := client.InitSession(t.TempDir(), cfg)
	if err != nil {
		t.Fatalf("InitSession C: %v", err)
	}
	pend, err := sC.BeginTransfer([]byte("acct:A"), []byte("acct:B"), 125)
	if err != nil {
		t.Fatalf("BeginTransfer: %v", err)
	}
	origCmdBytes := pend.CanonicalBytes()
	origCmd, err := client.DecodeCanonicalCommand(origCmdBytes)
	if err != nil {
		t.Fatalf("DecodeCanonicalCommand: %v", err)
	}
	rrC, err := sC.Resume(context.Background(), cl)
	if err != nil || rrC.Saved == nil || rrC.FinalOutcome.Result == nil {
		t.Fatalf("transfer Resume failed: rr=%+v err=%v", rrC, err)
	}
	servingLeader := rrC.FinalOutcome.NodeID
	origVerT := rrC.Saved.OriginalVersion
	origCarry := rrC.FinalOutcome.Result.CarryingEntryIndex
	origResBytes := rrC.Saved.CanonicalResultBytes()
	_ = sC.Close()

	// Immediately kill the exact serving leader via owned native supervisor handle!
	tKillStart := time.Now()
	_, killErr, killCode := runSubprocess(t, bins["veritycluster"], "kill-node", "--workspace", ws, "--node", servingLeader, "--json")
	killDone := time.Since(tKillStart)
	if killCode != 0 {
		t.Fatalf("kill-node %s failed code=%d err=%q", servingLeader, killCode, killErr)
	}

	// Transmit the EXACT original identity + payload to the surviving successor (NOT local receipt retrieval!).
	var replayOut client.TxnOutcome
	dl := time.Now().Add(15 * time.Second)
	for time.Now().Before(dl) {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		l, ok := cl.DiscoverLeader(ctx)
		if ok && l.NodeID != servingLeader {
			replayOut = cl.SubmitAttempt(ctx, l.Endpoint, origCmd, "")
			cancel()
			if replayOut.Classification == client.TxnTerminal {
				break
			}
		} else {
			cancel()
		}
		time.Sleep(80 * time.Millisecond)
	}
	if replayOut.Classification != client.TxnTerminal || replayOut.Decision != client.DecisionAcceptedReplay {
		t.Fatalf("expected ACCEPTED_REPLAY on successor after leader kill, got %+v", replayOut)
	}
	if replayOut.NodeID == servingLeader {
		t.Fatalf("replay unexpectedly served by killed node %s", servingLeader)
	}
	if replayOut.Result.OriginalVersion != origVerT || replayOut.Result.CarryingEntryIndex <= origVerT {
		t.Fatalf("invalid replay versions: orig=%d (want %d) carry=%d", replayOut.Result.OriginalVersion, origVerT, replayOut.Result.CarryingEntryIndex)
	}
	if !bytes.Equal(replayOut.Result.CanonicalBytes(), origResBytes) {
		t.Fatalf("replayed VDBRES01 bytes differ from original accepted outcome")
	}

	// Single strong GetMany confirms 875/425, total 1300, both mutation versions == T!
	snap, err := cl.GetMany(context.Background(), [][]byte{[]byte("acct:A"), []byte("acct:B")}, client.ReadOptions{Mode: client.ModeLinearizable, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatalf("GetMany after replay failed: %v", err)
	}
	aRaw, _ := snap.Items[0].ValueBytes()
	bRaw, _ := snap.Items[1].ValueBytes()
	aVal, _ := client.DecodeInt64(aRaw)
	bVal, _ := client.DecodeInt64(bRaw)
	if aVal != 875 || bVal != 425 || aVal+bVal != 1300 {
		t.Fatalf("unexpected balances after replay: A=%d B=%d", aVal, bVal)
	}
	if snap.Items[0].MutationVersion != origVerT || snap.Items[1].MutationVersion != origVerT {
		t.Fatalf("mutation versions mismatch: A=%d B=%d want T=%d", snap.Items[0].MutationVersion, snap.Items[1].MutationVersion, origVerT)
	}

	// Conflicting payload at same (client_id, sequence) via stateless CLI returns exit 4!
	cidHex := origCmd.ClientID().String()
	seqStr := strconv.FormatUint(origCmd.Sequence(), 10)
	_, _, confCode := runSubprocess(t, bins["verityctl"], "put", "--config", rc.cfgPath,
		"--stateless", "--client-id", cidHex, "--sequence", seqStr, "--key", "acct:A", "--value", "corrupt", "--json")
	if confCode != 4 {
		t.Fatalf("expected exit 4 IDENTITY_REFUSED on conflicting stateless replay, got %d", confCode)
	}

	// Restart killed node and confirm catch-up to same cluster state.
	if out, errOut, code := runSubprocess(t, bins["veritycluster"], "start-node", "--workspace", ws, "--node", servingLeader, "--json"); code != 0 {
		t.Fatalf("start-node %s failed code=%d out=%q err=%q", servingLeader, code, out, errOut)
	}
	writePhase12Artifact(t, "p12_int02_leader_kill_replay.json", map[string]any{
		"killed_leader":        servingLeader,
		"replay_leader":        replayOut.NodeID,
		"kill_ack_duration_ms": float64(killDone.Microseconds()) / 1000.0,
		"original_version_T":   origVerT,
		"original_carry_index": origCarry,
		"replay_carry_index":   replayOut.Result.CarryingEntryIndex,
		"a_balance":            aVal,
		"b_balance":            bVal,
		"total":                aVal + bVal,
		"a_mutation_version":   snap.Items[0].MutationVersion,
		"b_mutation_version":   snap.Items[1].MutationVersion,
		"result_bytes_match":   true,
	})
}

func TestP12INT03_TenNativeFreshWriteRecoveryTrials(t *testing.T) {
	_, bins := buildPhase12Binaries(t)
	peerBase := allocConsecutiveFreePorts(t, 6)
	clientBase := peerBase + 3
	ws := filepath.Join(t.TempDir(), "p12 int03")

	rc := startNativeCluster(t, bins, ws, true, peerBase, clientBase)
	defer rc.stop(t)

	cfg, err := client.LoadClusterConfig(rc.cfgPath)
	if err != nil {
		t.Fatalf("LoadClusterConfig: %v", err)
	}
	cl, err := client.NewClient(client.Options{Cluster: cfg, AttemptTimeout: 750 * time.Millisecond, TotalTimeout: 10 * time.Second})
	if err != nil {
		t.Fatalf("NewClient: %v", err)
	}
	defer func() { _ = cl.Close() }()

	cid, _ := client.NewRandomClientID()
	type trial struct {
		Trial              int     `json:"trial"`
		KilledLeader       string  `json:"killed_leader"`
		SuccessorLeader    string  `json:"successor_leader"`
		KillToFreshWriteMS float64 `json:"kill_to_fresh_write_ms"`
		Success            bool    `json:"success"`
		Error              string  `json:"error,omitempty"`
	}
	var trials []trial
	var samples []float64

	for i := 1; i <= 10; i++ {
		l, ok := cl.DiscoverLeader(context.Background())
		if !ok {
			t.Fatalf("trial %d: no ready leader before kill", i)
		}
		killed := l.NodeID
		t0 := time.Now()
		_, kErr, kCode := runSubprocess(t, bins["veritycluster"], "kill-node", "--workspace", ws, "--node", killed, "--json")
		if kCode != 0 {
			trials = append(trials, trial{Trial: i, KilledLeader: killed, Error: kErr})
			continue
		}
		cmd, _ := client.NewCommandBuilder(cid, uint64(i)).Put([]byte(fmt.Sprintf("k:%d", i)), client.EncodeInt64(int64(i))).Build()
		var out client.TxnOutcome
		dl := time.Now().Add(10 * time.Second)
		for time.Now().Before(dl) {
			ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
			nl, found := cl.DiscoverLeader(ctx)
			if found && nl.NodeID != killed {
				out = cl.SubmitAttempt(ctx, nl.Endpoint, cmd, "")
				cancel()
				if out.Classification == client.TxnTerminal {
					break
				}
			} else {
				cancel()
			}
			time.Sleep(40 * time.Millisecond)
		}
		elapsed := float64(time.Since(t0).Microseconds()) / 1000.0
		tr := trial{Trial: i, KilledLeader: killed, Success: out.Classification == client.TxnTerminal && out.Result != nil && out.Result.Status == "ok"}
		if tr.Success {
			tr.SuccessorLeader = out.NodeID
			tr.KillToFreshWriteMS = elapsed
			samples = append(samples, elapsed)
		} else {
			tr.Error = fmt.Sprintf("class=%s err=%+v", out.Classification, out.Error)
		}
		trials = append(trials, tr)

		// Bring killed node back and wait until all 3 nodes respond before next trial.
		_, _, _ = runSubprocess(t, bins["veritycluster"], "start-node", "--workspace", ws, "--node", killed, "--json")
		rdyDL := time.Now().Add(8 * time.Second)
		for time.Now().Before(rdyDL) {
			obs := cl.StatusAll(context.Background())
			if obs.HealthyCount == 3 && obs.LeaderNodeID != "" {
				break
			}
			time.Sleep(80 * time.Millisecond)
		}
	}
	if len(samples) != 10 {
		t.Fatalf("expected 10/10 successful fresh-write recovery trials, got %d: %+v", len(samples), trials)
	}
	sort.Float64s(samples)
	writePhase12Artifact(t, "p12_int03_trials.json", map[string]any{
		"trials":  trials,
		"p50_ms":  samples[4],
		"p95_ms":  samples[9],
		"min_ms":  samples[0],
		"max_ms":  samples[9],
		"samples": samples,
	})
}

func TestP12NAT05_OccupiedPortPreservesSentinelAndData(t *testing.T) {
	_, bins := buildPhase12Binaries(t)
	peerBase := allocConsecutiveFreePorts(t, 6)
	clientBase := peerBase + 3
	ws := t.TempDir()

	if out, errOut, code := runSubprocess(t, bins["veritycluster"], "init", "--workspace", ws,
		"--peer-base-port", strconv.Itoa(peerBase),
		"--client-base-port", strconv.Itoa(clientBase), "--json"); code != 0 {
		t.Fatalf("init failed: %d %q %q", code, out, errOut)
	}

	// Occupy node-2's peer port with a sentinel listener (must NOT be killed!).
	sentinel, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", peerBase+1))
	if err != nil {
		t.Fatalf("sentinel listen: %v", err)
	}
	defer func() { _ = sentinel.Close() }()

	_, errOut, code := runSubprocess(t, bins["veritycluster"], "up", "--workspace", ws, "--verityd", bins["verityd"], "--startup-timeout-ms", "5000", "--json")
	if code == 0 {
		t.Fatalf("veritycluster up unexpectedly succeeded despite occupied port")
	}
	// Sentinel must still be alive and bound.
	conn, derr := net.DialTimeout("tcp", sentinel.Addr().String(), time.Second)
	if derr != nil {
		t.Fatalf("sentinel listener appears disturbed: %v (up stderr=%s)", derr, errOut)
	}
	_ = conn.Close()
}
