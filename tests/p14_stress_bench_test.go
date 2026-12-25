package tests

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math/big"
	"math/rand"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/snapshot"
	"veritydb/internal/statemachine"
	"veritydb/internal/storage"
	"veritydb/internal/testkit/p14verify"
	"veritydb/internal/testkit/sessionoracle"
	"veritydb/internal/transport/wire"
	"veritydb/pkg/client"
)

func appendPhase14JSONL(t *testing.T, rel string, rows []p14verify.RawSample) {
	t.Helper()
	dir := os.Getenv("VERITYDB_PHASE14_ARTIFACT_DIR")
	if dir == "" || len(rows) == 0 {
		return
	}
	full := filepath.Join(dir, filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(full, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	enc := json.NewEncoder(f)
	for _, r := range rows {
		if err := enc.Encode(r); err != nil {
			t.Fatal(err)
		}
	}
}

func TestP14BEN04_MixedHighContentionStress(t *testing.T) {
	const (
		numSeeds    = 3
		opsPerSeed  = 10_000
		numAccounts = 100
		initBalance = int64(10_000)
	)
	expectedTotal := new(big.Int).Mul(big.NewInt(numAccounts), big.NewInt(initBalance))
	type seedSummary struct {
		Seed            int64  `json:"seed"`
		AttemptedOps    int    `json:"attempted_ops"`
		AcceptedOK      int    `json:"accepted_ok"`
		AcceptedReject  int    `json:"accepted_reject"`
		AcceptedReplays int    `json:"accepted_replays"`
		Conflicts       int    `json:"conflicts"`
		Gaps            int    `json:"gaps"`
		ReadsStrong     int    `json:"reads_strong"`
		ReadsLocal      int    `json:"reads_local"`
		ReadsAtVersion  int    `json:"reads_at_version"`
		FinalSum        string `json:"final_sum"`
		Conserved       bool   `json:"conserved"`
	}
	var summaries []seedSummary

	for si := 0; si < numSeeds; si++ {
		seed := int64(144001 + si*17)
		rng := rand.New(rand.NewSource(seed))
		m, err := statemachine.NewMachine(statemachine.Options{Incarnation: 1, Limits: model.DefaultLimits()})
		if err != nil {
			t.Fatal(err)
		}
		or := sessionoracle.New()
		lim := model.DefaultLimits()
		var sum seedSummary
		sum.Seed = seed

		// Initialize 100 accounts atomically at index 1.
		var bootCID model.ClientID
		bootCID[0] = 0x55
		muts := make([]model.Mutation, numAccounts)
		acctKeys := make([][]byte, numAccounts)
		for a := 0; a < numAccounts; a++ {
			acctKeys[a] = []byte(fmt.Sprintf("acct/%03d", a))
			muts[a] = model.NewPutMutation(acctKeys[a], model.EncodeInt64(initBalance))
		}
		bootRaw, err := model.EncodeUserCommand(model.UserCommand{ClientID: bootCID, Sequence: 1, Mutations: muts}, lim)
		if err != nil {
			t.Fatal(err)
		}
		idx := uint64(1)
		applyBoth(t, m, or, idx, p14verify.GeneratedCommand{RawCanon: bootRaw, Class: "init"})

		const numClients = 16
		nextSeq := make([]uint64, numClients)
		lastRaw := make([][]byte, numClients)
		for op := 0; op < opsPerSeed; op++ {
			sum.AttemptedOps++
			ci := rng.Intn(numClients)
			var cid model.ClientID
			cid[0] = 0x14
			cid[1] = byte(si + 1)
			cid[15] = byte(ci + 1)
			roll := rng.Intn(100)
			if roll < 10 {
				// Strong read (no-op barrier).
				idx++
				applyBoth(t, m, or, idx, p14verify.GeneratedCommand{IsNoop: true, Class: "noop"})
				rv, rerr := m.AcquireAt(idx)
				if rerr != nil {
					t.Fatal(rerr)
				}
				k := acctKeys[rng.Intn(numAccounts)]
				got, _ := rv.Get(k)
				if !got.Item.Found || !bytes.Equal(got.Item.Value, or.KV[string(k)].Value) {
					t.Fatalf("seed %d strong read mismatch at %d", seed, idx)
				}
				sum.ReadsStrong++
				continue
			}
			if roll < 20 {
				// Local / AT_VERSION read.
				ver := uint64(1 + rng.Int63n(int64(idx)))
				rv, rerr := m.AcquireAt(ver)
				if rerr != nil {
					t.Fatal(rerr)
				}
				if _, gerr := rv.Get(acctKeys[rng.Intn(numAccounts)]); gerr != nil {
					t.Fatal(gerr)
				}
				if roll < 15 {
					sum.ReadsLocal++
				} else {
					sum.ReadsAtVersion++
				}
				continue
			}
			if roll < 30 && len(lastRaw[ci]) > 0 {
				// Exact replay.
				idx++
				comp := applyBoth(t, m, or, idx, p14verify.GeneratedCommand{RawCanon: lastRaw[ci], Class: "replay"})
				if comp.SessionDecision == "ACCEPTED_REPLAY" {
					sum.AcceptedReplays++
				}
				continue
			}
			if roll < 35 && nextSeq[ci] > 0 {
				// Conflict.
				raw, _ := model.EncodeUserCommand(model.UserCommand{
					ClientID: cid, Sequence: model.Sequence(nextSeq[ci]),
					Mutations: []model.Mutation{model.NewPutMutation(acctKeys[0], model.EncodeInt64(1))},
				}, lim)
				idx++
				comp := applyBoth(t, m, or, idx, p14verify.GeneratedCommand{RawCanon: raw, Class: "conflict"})
				if comp.RefusalCode == model.ErrRequestIDConflict {
					sum.Conflicts++
				}
				continue
			}
			if roll < 38 {
				// Sequence gap.
				raw, _ := model.EncodeUserCommand(model.UserCommand{
					ClientID: cid, Sequence: model.Sequence(nextSeq[ci] + 3),
					Mutations: []model.Mutation{model.NewPutMutation(acctKeys[0], model.EncodeInt64(1))},
				}, lim)
				idx++
				comp := applyBoth(t, m, or, idx, p14verify.GeneratedCommand{RawCanon: raw, Class: "gap"})
				if comp.RefusalCode == model.ErrSequenceGap {
					sum.Gaps++
				}
				continue
			}
			// Transfer between two distinct accounts with sufficient-funds assertion.
			src := rng.Intn(numAccounts)
			dst := (src + 1 + rng.Intn(numAccounts-1)) % numAccounts
			amt := int64(1 + rng.Intn(500))
			if roll < 42 {
				amt = initBalance * 10 // intentional deterministic insufficient-funds rejection
			}
			nextSeq[ci]++
			raw, err := model.EncodeUserCommand(model.UserCommand{
				ClientID:   cid,
				Sequence:   model.Sequence(nextSeq[ci]),
				Assertions: []model.Assertion{model.NewAssertIntAtLeast(acctKeys[src], amt)},
				Mutations: []model.Mutation{
					model.NewAddInt64Mutation(acctKeys[src], -amt),
					model.NewAddInt64Mutation(acctKeys[dst], amt),
				},
			}, lim)
			if err != nil {
				t.Fatal(err)
			}
			lastRaw[ci] = raw
			idx++
			comp := applyBoth(t, m, or, idx, p14verify.GeneratedCommand{RawCanon: raw, Class: "transfer"})
			if comp.Terminal.Code == model.ResultOK {
				sum.AcceptedOK++
			} else {
				sum.AcceptedReject++
			}
		}

		// Arbitrary-precision total conservation & exact state comparison across all 100 accounts.
		compareFullStateAt(t, m, or, idx, acctKeys)
		rv, _ := m.AcquireAt(idx)
		total := new(big.Int)
		for _, k := range acctKeys {
			got, _ := rv.Get(k)
			v, _ := client.DecodeInt64(got.Item.Value)
			total.Add(total, big.NewInt(v))
		}
		sum.FinalSum = total.String()
		sum.Conserved = total.Cmp(expectedTotal) == 0
		if !sum.Conserved {
			t.Fatalf("seed %d sum conservation violated: got %s want %s", seed, sum.FinalSum, expectedTotal.String())
		}
		summaries = append(summaries, sum)
	}

	writePhase14JSON(t, "benchmarks/mixed_stress_3x10k.json", map[string]any{
		"seeds":        numSeeds,
		"ops_per_seed": opsPerSeed,
		"total_ops":    numSeeds * opsPerSeed,
		"summaries":    summaries,
		"status":       "PASS",
	})
	t.Logf("P14-BEN-04 PASS: 3 seeds x 10,000 ops (30,000 total) exact conservation & oracle match")
}

func TestP14BEN01_LocalDurableBaseline(t *testing.T) {
	rev := os.Getenv("VERITYDB_PHASE14_REVISION")
	if rev == "" {
		rev = "local"
	}
	results := make(map[string]p14verify.DurationSummary)
	for _, batch := range []int{1, 8} {
		dir := t.TempDir()
		ls, err := storage.CreateLocal(dir, storage.LocalOptions{})
		if err != nil {
			t.Fatal(err)
		}
		var cid model.ClientID
		cid[0] = 0x14
		cid[1] = byte(batch)
		// Warm-up (20 txns).
		var seq uint64
		for i := 0; i < 20; i++ {
			seq++
			muts := make([]model.Mutation, batch)
			for j := 0; j < batch; j++ {
				muts[j] = model.NewPutMutation([]byte(fmt.Sprintf("k/%d/%d", i%50, j)), bytes.Repeat([]byte("a"), 64))
			}
			_, _ = ls.Execute(context.Background(), model.UserCommand{ClientID: cid, Sequence: model.Sequence(seq), Mutations: muts})
		}
		// Measure 200 synchronous durable txns.
		const nMeas = 200
		samples := make([]p14verify.RawSample, 0, nMeas)
		wl := fmt.Sprintf("local_wal_batch_%d", batch)
		for i := 0; i < nMeas; i++ {
			seq++
			muts := make([]model.Mutation, batch)
			for j := 0; j < batch; j++ {
				muts[j] = model.NewPutMutation([]byte(fmt.Sprintf("m/%d/%d", i%50, j)), bytes.Repeat([]byte("x"), 64))
			}
			t0 := time.Now()
			_, err := ls.Execute(context.Background(), model.UserCommand{ClientID: cid, Sequence: model.Sequence(seq), Mutations: muts})
			dur := time.Since(t0).Nanoseconds()
			st := "OK"
			errStr := ""
			if err != nil {
				st = "FAIL"
				errStr = err.Error()
			}
			samples = append(samples, p14verify.RawSample{
				RunID: "ben01", Cohort: wl, Workload: wl, Revision: rev, Environment: "native_linux_ext4",
				OpID: fmt.Sprintf("op-%d", i), OpKind: "local_txn", DurationNS: dur, Status: st,
				BatchSize: batch, ValueBytes: 64, AcceptedIsNew: true, Error: errStr,
			})
		}
		_ = ls.Close()
		appendPhase14JSONL(t, "benchmarks/raw_samples.jsonl", samples)
		sum, err := p14verify.SummarizeDurations(wl, samples)
		if err != nil {
			t.Fatal(err)
		}
		results[wl] = sum
	}
	writePhase14JSON(t, "benchmarks/local_baseline.json", results)
}

func TestP14BEN02_03_DistributedBenchMatrix(t *testing.T) {
	rev := os.Getenv("VERITYDB_PHASE14_REVISION")
	if rev == "" {
		rev = "local"
	}
	full := os.Getenv("VERITYDB_PHASE14_BENCH_FULL") == "1"
	warmup := 1 * time.Second
	measure := 3 * time.Second
	if full {
		warmup = 3 * time.Second
		measure = 8 * time.Second
	}

	_, bins := buildPhase12Binaries(t)
	peerBase := allocConsecutiveFreePorts(t, 6)
	clientBase := peerBase + 3
	ws := t.TempDir()
	rc := startNativeCluster(t, bins, ws, true, peerBase, clientBase)
	defer rc.stop(t)

	cfg, err := client.LoadClusterConfig(rc.cfgPath)
	if err != nil {
		t.Fatal(err)
	}
	cl, err := client.NewClient(client.Options{Cluster: cfg, AttemptTimeout: 1500 * time.Millisecond, TotalTimeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = cl.Close() }()

	// Seed 256 keys for multi-key reads & writes.
	seedKeys := make([][]byte, 256)
	var bCID client.ClientID
	bCID[0] = 0xba
	blder := client.NewCommandBuilder(bCID, 1)
	for i := 0; i < 128; i++ {
		seedKeys[i] = []byte(fmt.Sprintf("bk/%03d", i))
		blder.Put(seedKeys[i], bytes.Repeat([]byte("v"), 64))
	}
	cmd1, _ := blder.Build()
	if out := cl.SubmitAttempt(context.Background(), cl.Endpoints()[0], cmd1, "seed-1"); out.Classification != client.TxnTerminal {
		t.Fatalf("seed 1 failed: %+v", out)
	}
	blder2 := client.NewCommandBuilder(bCID, 2)
	for i := 128; i < 256; i++ {
		seedKeys[i] = []byte(fmt.Sprintf("bk/%03d", i))
		blder2.Put(seedKeys[i], bytes.Repeat([]byte("v"), 64))
	}
	cmd2, _ := blder2.Build()
	if out := cl.SubmitAttempt(context.Background(), cl.Endpoints()[0], cmd2, "seed-2"); out.Classification != client.TxnTerminal {
		t.Fatalf("seed 2 failed: %+v", out)
	}

	type matrixRow struct {
		Workload   string                    `json:"workload"`
		TPS        float64                   `json:"tps"`
		UniqueOK   int                       `json:"unique_ok"`
		Timeouts   int                       `json:"timeouts"`
		Failures   int                       `json:"failures"`
		DurationMS float64                   `json:"duration_ms"`
		Latency    p14verify.DurationSummary `json:"latency"`
	}
	var rows []matrixRow

	runClosedLoop := func(name string, conc int, batch, valBytes int, fn func(wID int, seq uint64) error) {
		var stopFlag atomic.Bool
		var measureFlag atomic.Bool
		var mu sync.Mutex
		var samples []p14verify.RawSample
		var wg sync.WaitGroup
		var seqCounter atomic.Uint64
		for w := 0; w < conc; w++ {
			wg.Add(1)
			go func(id int) {
				defer wg.Done()
				for !stopFlag.Load() {
					seq := seqCounter.Add(1)
					t0 := time.Now()
					opErr := fn(id, seq)
					dur := time.Since(t0).Nanoseconds()
					if measureFlag.Load() {
						st := "OK"
						es := ""
						if opErr != nil {
							st = "FAIL"
							es = opErr.Error()
						}
						mu.Lock()
						samples = append(samples, p14verify.RawSample{
							RunID: "ben-matrix", Cohort: name, Workload: name, Revision: rev, Environment: "native_linux_ext4",
							OpID: fmt.Sprintf("%s-%d", name, seq), OpKind: name, DurationNS: dur, Status: st,
							BatchSize: batch, ValueBytes: valBytes, AcceptedIsNew: true, Error: es,
						})
						mu.Unlock()
					}
				}
			}(w)
		}
		time.Sleep(warmup)
		measureStart := time.Now()
		measureFlag.Store(true)
		time.Sleep(measure)
		stopFlag.Store(true)
		wg.Wait()
		elapsed := time.Since(measureStart).Seconds()
		appendPhase14JSONL(t, "benchmarks/raw_samples.jsonl", samples)
		sum, serr := p14verify.SummarizeDurations(name, samples)
		if serr != nil {
			t.Fatal(serr)
		}
		rows = append(rows, matrixRow{
			Workload: name, TPS: float64(sum.Count) / elapsed, UniqueOK: sum.Count,
			Timeouts: sum.TimeoutCount, Failures: sum.FailedCount, DurationMS: elapsed * 1000, Latency: sum,
		})
	}

	// 1. Concurrency sweep: 1, 4, 16 independent durable clients (stateless explicit identity on distinct ClientIDs).
	var cidBase atomic.Uint64
	runWrite := func(batch, valBytes int) func(wID int, seq uint64) error {
		idPrefix := cidBase.Add(1)
		payload := bytes.Repeat([]byte("p"), valBytes)
		var perWorkerSeq [64]atomic.Uint64
		return func(wID int, _ uint64) error {
			var cid client.ClientID
			cid[0] = 0x14
			cid[1] = byte(idPrefix)
			cid[2] = byte(wID)
			sq := perWorkerSeq[wID%64].Add(1)
			b := client.NewCommandBuilder(cid, sq)
			for j := 0; j < batch; j++ {
				b.Put([]byte(fmt.Sprintf("w/%d/%d/%d", idPrefix, wID, j)), payload)
			}
			cmd, err := b.Build()
			if err != nil {
				return err
			}
			for _, ep := range cl.Endpoints() {
				out := cl.SubmitAttempt(context.Background(), ep, cmd, fmt.Sprintf("b-%d-%d-%d", idPrefix, wID, sq))
				if out.Classification == client.TxnTerminal && out.Result != nil && out.Result.Code == "OK" {
					return nil
				}
			}
			return fmt.Errorf("write failed across endpoints")
		}
	}

	for _, c := range []int{1, 4, 16} {
		runClosedLoop(fmt.Sprintf("3node_writes_c%d", c), c, 1, 64, runWrite(1, 64))
	}
	for _, batch := range []int{2, 8, 32} {
		runClosedLoop(fmt.Sprintf("3node_batch_%d", batch), 1, batch, 64, runWrite(batch, 64))
	}
	for _, vs := range []int{8, 1024, 4096} {
		runClosedLoop(fmt.Sprintf("3node_val_%dB", vs), 1, 1, vs, runWrite(1, vs))
	}

	// 2. Read mode comparison (LINEARIZABLE, LOCAL, AT_VERSION).
	atV := uint64(2)
	runClosedLoop("read_linearizable_1key", 4, 1, 64, func(_ int, _ uint64) error {
		_, err := cl.GetMany(context.Background(), seedKeys[:1], client.ReadOptions{Mode: client.ModeLinearizable})
		return err
	})
	runClosedLoop("read_local_1key", 4, 1, 64, func(_ int, _ uint64) error {
		_, err := cl.GetMany(context.Background(), seedKeys[:1], client.ReadOptions{Mode: client.ModeLocal})
		return err
	})
	runClosedLoop("read_at_version_1key", 4, 1, 64, func(_ int, _ uint64) error {
		_, err := cl.GetMany(context.Background(), seedKeys[:1], client.ReadOptions{Mode: client.ModeAtVersion, AtVersion: &atV})
		return err
	})
	for _, kc := range []int{16, 64, 256} {
		keys := seedKeys[:kc]
		runClosedLoop(fmt.Sprintf("read_linearizable_%dkeys", kc), 1, kc, 64, func(_ int, _ uint64) error {
			_, err := cl.GetMany(context.Background(), keys, client.ReadOptions{Mode: client.ModeLinearizable})
			return err
		})
	}

	writePhase14JSON(t, "benchmarks/distributed_matrix.json", map[string]any{
		"environment": "native_linux_ext4",
		"revision":    rev,
		"warmup_s":    warmup.Seconds(),
		"measure_s":   measure.Seconds(),
		"rows":        rows,
		"container":   map[string]string{"status": "BLOCKED", "reason": "docker engine not available in this environment"},
	})
}

func TestP14BEN06_SnapshotCompactionRestartMetrics(t *testing.T) {
	m, err := statemachine.NewMachine(statemachine.Options{Incarnation: 1, Limits: model.DefaultLimits()})
	if err != nil {
		t.Fatal(err)
	}
	var cid model.ClientID
	cid[0] = 0x14
	cid[15] = 0x06
	for i := 1; i <= 250; i++ {
		raw, _ := model.EncodeUserCommand(model.UserCommand{
			ClientID:  cid,
			Sequence:  model.Sequence(i),
			Mutations: []model.Mutation{model.NewPutMutation([]byte(fmt.Sprintf("snap/%03d", i)), bytes.Repeat([]byte("s"), 128))},
		}, model.DefaultLimits())
		if _, err := m.ApplyCommitted(statemachine.CommitDelivery{
			Incarnation: 1, Generation: 1, Index: uint64(i), Term: 1,
			Kind: wire.EntryKindUserTxn, Payload: raw, PayloadSHA256: sha256.Sum256(raw), CommitWatermark: uint64(i),
		}); err != nil {
			t.Fatal(err)
		}
	}
	tCap0 := time.Now()
	ps, err := m.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	clusterID := []byte("11111111-1111-4111-8111-111111111111")
	voterDig := sha256.Sum256([]byte("voters"))
	var buf bytes.Buffer
	imgSum, err := snapshot.EncodeCombinedTo(&buf, ps.Root, ps.Sessions, snapshot.EncodeOptions{
		ClusterID:      clusterID,
		VoterSetDigest: voterDig,
		Boundary:       250,
		Term:           1,
	})
	capDur := time.Since(tCap0)
	if err != nil {
		t.Fatal(err)
	}
	tDec0 := time.Now()
	dec, err := snapshot.DecodeAndBuild(bytes.NewReader(buf.Bytes()), snapshot.DecodeOptions{
		ExpectedClusterID:      clusterID,
		ExpectedVoterSetDigest: voterDig,
		Limits:                 model.DefaultLimits(),
	})
	decDur := time.Since(tDec0)
	if err != nil || dec.Summary.LastIndex != 250 {
		t.Fatalf("snapshot decode failed: %v", err)
	}
	writePhase14JSON(t, "benchmarks/snapshot_metrics.json", map[string]any{
		"entries":               250,
		"image_bytes":           buf.Len(),
		"session_records":       imgSum.AcceptedRecordCount,
		"history_records":       imgSum.HistoryRecordCount,
		"encode_ms":             capDur.Seconds() * 1000,
		"decode_validate_ms":    decDur.Seconds() * 1000,
		"wire_image_sha256_hex": fmt.Sprintf("%x", imgSum.WireImageSHA256),
	})
}
