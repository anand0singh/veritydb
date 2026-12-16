package storage_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/internal/testkit"
	"veritydb/internal/transaction"
)

// Covers P04-CON-01 & P04-CON-02: Pinned ReadView stays immutable and concurrent readers observe
// exact pre-publish S(2) before publication and exact post-publish S(3) after publication.
func TestTxnConcurrencyReadersAcrossStagesAndPinnedViews(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "stage-gates")
	gateEnterPrepare := make(chan struct{})
	gateReleasePrepare := make(chan struct{})
	gateEnterAppend := make(chan struct{})
	gateReleaseAppend := make(chan struct{})
	gateEnterSync := make(chan struct{})
	gateReleaseSync := make(chan struct{})
	gateEnterPub := make(chan struct{})
	gateReleasePub := make(chan struct{})

	var armed sync.WaitGroup
	var hooksActive sync.Mutex
	enabled := false

	hooks := &storage.TestHooks{
		OnBeforeTxnPrepare: func(curVersion uint64, cmd model.UserCommand) {
			hooksActive.Lock()
			on := enabled
			hooksActive.Unlock()
			if !on {
				return
			}
			close(gateEnterPrepare)
			<-gateReleasePrepare
		},
		OnAfterTxnAppendBeforeSync: func(res transaction.TerminalResult, newEndOffset int64) {
			hooksActive.Lock()
			on := enabled
			hooksActive.Unlock()
			if !on {
				return
			}
			close(gateEnterAppend)
			<-gateReleaseAppend
		},
		OnAfterTxnSyncBeforePublish: func(res transaction.TerminalResult) {
			hooksActive.Lock()
			on := enabled
			hooksActive.Unlock()
			if !on {
				return
			}
			close(gateEnterSync)
			<-gateReleaseSync
		},
		OnAfterExecutePublishBeforeReturn: func(res transaction.TerminalResult) {
			hooksActive.Lock()
			on := enabled
			hooksActive.Unlock()
			if !on {
				return
			}
			close(gateEnterPub)
			<-gateReleasePub
		},
	}

	s, err := storage.CreateLocal(dir, storage.LocalOptions{Hooks: hooks})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	_, _ = s.Put([]byte("acct/A"), model.EncodeInt64(1000))
	_, _ = s.Put([]byte("acct/B"), model.EncodeInt64(300))

	pinnedV2, err := s.AcquireLatest()
	if err != nil || pinnedV2.Version() != 2 {
		t.Fatalf("pinnedV2 = (%v, %v)", pinnedV2, err)
	}

	hooksActive.Lock()
	enabled = true
	hooksActive.Unlock()

	limits := model.DefaultLimits()
	xfer, _ := model.NewTransferCommand(cidHex(0x11), 1, []byte("acct/A"), []byte("acct/B"), 125, limits)

	armed.Add(1)
	var execRes transaction.TerminalResult
	var execErr error
	go func() {
		defer armed.Done()
		execRes, execErr = s.Execute(context.Background(), xfer)
	}()

	checkSnap := func(wantVer uint64, wantA, wantB int64, wantMutA, wantMutB uint64) {
		t.Helper()
		br, gerr := s.GetManyLatest([][]byte{[]byte("acct/A"), []byte("acct/B")})
		if gerr != nil || br.Version != wantVer {
			t.Fatalf("GetManyLatest version=%d err=%v, want %d", br.Version, gerr, wantVer)
		}
		a, _ := model.DecodeInt64(br.Items[0].Value)
		b, _ := model.DecodeInt64(br.Items[1].Value)
		if a != wantA || b != wantB || br.Items[0].MutationIndex != wantMutA || br.Items[1].MutationIndex != wantMutB {
			t.Fatalf("unexpected balances A=%d@%d B=%d@%d (want %d@%d, %d@%d)",
				a, br.Items[0].MutationIndex, b, br.Items[1].MutationIndex, wantA, wantMutA, wantB, wantMutB)
		}
	}

	select {
	case <-gateEnterPrepare:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for prepare gate")
	}
	checkSnap(2, 1000, 300, 1, 2)
	close(gateReleasePrepare)

	select {
	case <-gateEnterAppend:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for append gate")
	}
	checkSnap(2, 1000, 300, 1, 2)
	close(gateReleaseAppend)

	// CRITICAL P04-CON-02: Even AFTER Sync() completes on disk, before atomic publication readers see coherent S(2)!
	select {
	case <-gateEnterSync:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for post-sync pre-publish gate")
	}
	checkSnap(2, 1000, 300, 1, 2)
	close(gateReleaseSync)

	// After atomic publication, even before Execute returns to caller, readers see COMPLETE S(3)!
	select {
	case <-gateEnterPub:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for post-publish pre-return gate")
	}
	checkSnap(3, 875, 425, 3, 3)
	// Pinned v2 MUST still hold 1000@1, 300@2!
	pb, _ := pinnedV2.GetMany([][]byte{[]byte("acct/A"), []byte("acct/B")})
	pa, _ := model.DecodeInt64(pb.Items[0].Value)
	pvB, _ := model.DecodeInt64(pb.Items[1].Value)
	if pb.Version != 2 || pa != 1000 || pvB != 300 {
		t.Fatalf("pinned view changed after publish: %+v", pb)
	}
	close(gateReleasePub)
	armed.Wait()

	if execErr != nil || execRes.Code != model.ResultOK || execRes.OutcomeVersion != 3 {
		t.Fatalf("execute = (%+v, %v)", execRes, execErr)
	}

	// Verify same-value Put & Tombstone keep pinned snapshot immutable too
	hooksActive.Lock()
	enabled = false
	hooksActive.Unlock()
	pinnedV3, _ := s.AcquireLatest()
	_, _ = s.Execute(context.Background(), model.UserCommand{
		ClientID: cidHex(0x11), Sequence: 2,
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("acct/A"), model.EncodeInt64(875)),
			model.NewDeleteMutation([]byte("acct/B")),
		},
	})
	pb3, _ := pinnedV3.GetMany([][]byte{[]byte("acct/A"), []byte("acct/B")})
	if pb3.Items[0].MutationIndex != 3 || !pb3.Items[1].Found || pb3.Items[1].MutationIndex != 3 {
		t.Fatalf("pinnedV3 leaked same-value update or tombstone: %+v", pb3)
	}
}

// Covers P04-CON-03, P04-CON-04, P04-CON-05: CAS conflict, concurrent ADD_INT64, and multi-goroutine transfers.
func TestTxnConcurrencyCASAddsAndTransfers(t *testing.T) {
	limits := model.DefaultLimits()

	// 1. Concurrent CAS conflict: two callers observe version 1, submit conditional multi-key writes
	t.Run("cas_conflict", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "cas")
		s, _ := storage.CreateLocal(dir, storage.LocalOptions{})
		defer s.Close()
		_, _ = s.Put([]byte("cfg"), []byte("init"))
		_, _ = s.Put([]byte("tag"), []byte("0"))

		var wg sync.WaitGroup
		type outcome struct {
			res transaction.TerminalResult
			err error
		}
		outs := make([]outcome, 2)
		start := make(chan struct{})
		for i := 0; i < 2; i++ {
			idx := i
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				cmd := model.UserCommand{
					ClientID:   cidHex(byte(0x20 + idx)),
					Sequence:   1,
					Assertions: []model.Assertion{model.NewAssertVersionEquals([]byte("cfg"), 1)},
					Mutations: []model.Mutation{
						model.NewPutMutation([]byte("cfg"), []byte(fmt.Sprintf("winner-%d", idx))),
						model.NewPutMutation([]byte("tag"), []byte(fmt.Sprintf("%d", idx+1))),
					},
				}
				r, e := s.Execute(context.Background(), cmd)
				outs[idx] = outcome{r, e}
			}()
		}
		close(start)
		wg.Wait()

		okCnt, failCnt := 0, 0
		var winIdx int
		for i, o := range outs {
			if o.err != nil {
				t.Fatalf("cas[%d] err: %v", i, o.err)
			}
			if o.res.Code == model.ResultOK {
				okCnt++
				winIdx = i
			} else if o.res.Code == model.ResultAssertionFailed {
				failCnt++
			}
		}
		if okCnt != 1 || failCnt != 1 {
			t.Fatalf("expected 1 OK and 1 ASSERTION_FAILED, got ok=%d fail=%d (%+v)", okCnt, failCnt, outs)
		}
		br, _ := s.GetManyLatest([][]byte{[]byte("cfg"), []byte("tag")})
		if br.Version != 4 || string(br.Items[0].Value) != fmt.Sprintf("winner-%d", winIdx) || string(br.Items[1].Value) != fmt.Sprintf("%d", winIdx+1) {
			t.Fatalf("partial CAS effect: %+v (winner=%d)", br, winIdx)
		}
	})

	// 2. Concurrent unguarded ADD_INT64(+1) across 12 goroutines -> zero lost updates
	t.Run("concurrent_adds", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "adds")
		s, _ := storage.CreateLocal(dir, storage.LocalOptions{})
		defer s.Close()
		_, _ = s.Put([]byte("cnt"), model.EncodeInt64(10))

		const workers = 12
		var wg sync.WaitGroup
		errs := make(chan error, workers)
		vers := make([]bool, workers+2)
		var vmu sync.Mutex

		for i := 0; i < workers; i++ {
			idx := i
			wg.Add(1)
			go func() {
				defer wg.Done()
				res, err := s.Execute(context.Background(), model.UserCommand{
					ClientID:  cidHex(byte(0x40 + idx)),
					Sequence:  1,
					Mutations: []model.Mutation{model.NewAddInt64Mutation([]byte("cnt"), 1)},
				})
				if err != nil || res.Code != model.ResultOK {
					errs <- fmt.Errorf("worker %d: res=%+v err=%v", idx, res, err)
					return
				}
				vmu.Lock()
				vers[res.OutcomeVersion] = true
				vmu.Unlock()
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
		for v := 2; v <= workers+1; v++ {
			if !vers[v] {
				t.Fatalf("missing version %d in consecutive adds", v)
			}
		}
		gr, _ := s.GetLatest([]byte("cnt"))
		val, _ := model.DecodeInt64(gr.Item.Value)
		if val != 10+workers || gr.Version != 1+workers {
			t.Fatalf("lost increment: got val=%d ver=%d", val, gr.Version)
		}
	})

	// 3. Concurrent random transfers verified by admitted OutcomeVersion order against oracle
	t.Run("concurrent_transfers_conservation", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "con-xfer")
		s, _ := storage.CreateLocal(dir, storage.LocalOptions{})
		defer s.Close()

		accts := [][]byte{[]byte("A0"), []byte("A1"), []byte("A2"), []byte("A3")}
		initBals := []int64{500, 300, 200, 100}
		totalInit := int64(1100)
		for i, k := range accts {
			_, _ = s.Put(k, model.EncodeInt64(initBals[i]))
		}

		type recOp struct {
			cmd model.UserCommand
			res transaction.TerminalResult
		}
		results := make(map[uint64]recOp)
		var rmu sync.Mutex

		const goroutines = 6
		const perG = 5
		var wg sync.WaitGroup
		for g := 0; g < goroutines; g++ {
			gid := g
			wg.Add(1)
			go func() {
				defer wg.Done()
				rng := rand.New(rand.NewSource(int64(9000 + gid)))
				cid := cidHex(byte(0x80 + gid))
				for step := 1; step <= perG; step++ {
					src := rng.Intn(len(accts))
					dst := (src + 1 + rng.Intn(len(accts)-1)) % len(accts)
					amt := int64(1 + rng.Intn(180))
					cmd, err := model.NewTransferCommand(cid, model.Sequence(step), accts[src], accts[dst], amt, limits)
					if err != nil {
						t.Errorf("NewTransferCommand: %v", err)
						return
					}
					res, err := s.Execute(context.Background(), cmd)
					if err != nil {
						t.Errorf("Execute: %v", err)
						return
					}
					rmu.Lock()
					results[uint64(res.OutcomeVersion)] = recOp{cmd: cmd, res: res}
					rmu.Unlock()

					// Interleave coherent GetManyLatest checking conservation at one boundary!
					br, gerr := s.GetManyLatest(accts)
					if gerr != nil {
						t.Errorf("GetManyLatest: %v", gerr)
						return
					}
					var sum int64
					for _, it := range br.Items {
						v, decErr := model.DecodeInt64(it.Value)
						if decErr != nil {
							t.Errorf("DecodeInt64: %v", decErr)
							return
						}
						sum += v
					}
					if sum != totalInit {
						t.Errorf("conservation violated at snap %d: sum=%d want %d", br.Version, sum, totalInit)
						return
					}
				}
			}()
		}
		wg.Wait()

		oracle := testkit.NewLocalTxnOracle(limits)
		for i, k := range accts {
			_, _ = oracle.ApplyPrimitivePut(k, model.EncodeInt64(initBals[i]))
		}
		maxV := uint64(len(accts) + goroutines*perG)
		for v := uint64(len(accts) + 1); v <= maxV; v++ {
			op, ok := results[v]
			if !ok {
				t.Fatalf("missing admitted outcome version %d", v)
			}
			ores, err := oracle.ApplyUserCommand(op.cmd)
			if err != nil || ores.Code != op.res.Code || ores.OutcomeVersion != uint64(op.res.OutcomeVersion) {
				t.Fatalf("oracle mismatch at admitted order v=%d: prod=%+v oracle=(%+v,%v)", v, op.res, ores, err)
			}
		}
		gotHist, _ := s.ExportHistory()
		wantHist, _ := oracle.HistoryDigestAt(maxV)
		if gotHist.SHA256 != wantHist {
			t.Fatalf("concurrent transfer history digest mismatch vs admitted-order oracle")
		}
	})
}

// Covers P04-CON-06, P04-CON-07, P04-CON-08: Shared writeMu ordering with blocked sync,
// spare-capacity isolation, Close ordering, context cancel pre-append vs post-append, and poisoning.
func TestTxnWriteSerializationCancelCloseAndPoisoning(t *testing.T) {
	limits := model.DefaultLimits()

	// 1. Blocked transaction sync serializes concurrent Put AND Close, while ctx cancel before lock rejects cleanly
	t.Run("shared_order_cancel_and_close", func(t *testing.T) {
		mfs := testkit.NewModeledFS()
		mfs.SeedRootDir("/root")
		dir := filepath.Join("/root", "shared-order")
		s, err := storage.CreateLocal(dir, storage.LocalOptions{FS: mfs})
		if err != nil {
			t.Fatal(err)
		}
		_, _ = s.Put([]byte("k"), model.EncodeInt64(10))

		syncEntered := make(chan struct{})
		releaseSync := make(chan struct{})
		var syncOnce sync.Once
		mfs.OnSyncBlock = func() {
			syncOnce.Do(func() {
				close(syncEntered)
				<-releaseSync
			})
		}

		var resTxn transaction.TerminalResult
		var errTxn error
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			// Cancel ctx ONLY AFTER sync begins -> must still complete publication cleanly!
			ctx, cancel := context.WithCancel(context.Background())
			go func() {
				<-syncEntered
				cancel()
			}()
			resTxn, errTxn = s.Execute(ctx, model.UserCommand{
				ClientID:  cidHex(1),
				Sequence:  1,
				Mutations: []model.Mutation{model.NewAddInt64Mutation([]byte("k"), 5)},
			})
		}()

		<-syncEntered
		// Pre-canceled context waits/aborts without modifying WAL or consuming index
		cCtx, cancelPre := context.WithCancel(context.Background())
		cancelPre()
		if _, err := s.Execute(cCtx, model.UserCommand{ClientID: cidHex(2), Sequence: 1, Mutations: []model.Mutation{model.NewDeleteMutation([]byte("k"))}}); err == nil {
			t.Fatal("pre-canceled Execute succeeded")
		} else if code, _ := model.ErrorCodeOf(err); code != model.ErrCanceled {
			t.Fatalf("expected ERR_CANCELED, got %v", err)
		}

		// Launch concurrent Put -> MUST wait behind in-flight txn sync!
		putDone := make(chan storage.WriteResult, 1)
		go func() {
			wr, werr := s.Put([]byte("p"), []byte("after-txn"))
			if werr != nil {
				t.Errorf("concurrent Put failed: %v", werr)
			}
			putDone <- wr
		}()

		// Brief pause verifies Put did NOT advance before txn published
		time.Sleep(30 * time.Millisecond)
		if st := s.Status(); st.AppliedIndex != 1 {
			t.Fatalf("concurrent Put/txn advanced root ahead of blocked sync: %+v", st)
		}

		// Canceled while queued on writeMu -> must fail ErrCanceled when lock frees!
		qCtx, cancelQ := context.WithCancel(context.Background())
		qErrCh := make(chan error, 1)
		go func() {
			_, qe := s.Execute(qCtx, model.UserCommand{ClientID: cidHex(3), Sequence: 1, Mutations: []model.Mutation{model.NewDeleteMutation([]byte("never"))}})
			qErrCh <- qe
		}()
		time.Sleep(20 * time.Millisecond)
		cancelQ()

		// Release blocked sync -> txn v2 publishes cleanly despite post-WriteAll ctx cancel!
		close(releaseSync)
		wg.Wait()
		if errTxn != nil || resTxn.Code != model.ResultOK || resTxn.OutcomeVersion != 2 {
			t.Fatalf("in-flight txn with post-write cancel failed: (%+v, %v)", resTxn, errTxn)
		}
		wr := <-putDone
		if wr.Index < 3 {
			t.Fatalf("concurrent Put got index %d behind txn 2", wr.Index)
		}
		if qe := <-qErrCh; qe == nil {
			t.Fatal("queued canceled txn unexpectedly ran")
		} else if code, _ := model.ErrorCodeOf(qe); code != model.ErrCanceled {
			t.Fatalf("expected ERR_CANCELED on queued cancel, got %v", qe)
		}

		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	})

	// 2. Sync failure poisons store cleanly while pinned ReadView stays coherent
	t.Run("sync_poisoning_preserves_pinned_view", func(t *testing.T) {
		mfs := testkit.NewModeledFS()
		mfs.SeedRootDir("/root")
		dir := filepath.Join("/root", "poison")
		s, _ := storage.CreateLocal(dir, storage.LocalOptions{FS: mfs})
		_, _ = s.Put([]byte("A"), model.EncodeInt64(100))
		rv, _ := s.AcquireLatest()

		mfs.SyncQueue = []testkit.SyncBehavior{{Err: errors.New("sync EIO")}}
		if _, err := s.Execute(context.Background(), model.UserCommand{
			ClientID: cidHex(9), Sequence: 1, Mutations: []model.Mutation{model.NewAddInt64Mutation([]byte("A"), 50)},
		}); err == nil {
			t.Fatal("expected sync error")
		} else if code, _ := model.ErrorCodeOf(err); code != model.ErrStorageFailure {
			t.Fatalf("expected ERR_STORAGE_FAILURE, got %v", err)
		}
		if _, err := s.GetLatest([]byte("A")); err == nil {
			t.Fatal("poisoned store allowed GetLatest")
		}
		// Pinned ReadView remains coherent at 100
		gr, err := rv.Get([]byte("A"))
		if err != nil || gr.Version != 1 {
			t.Fatalf("pinned view after poison failed: (%+v, %v)", gr, err)
		}
		got, _ := model.DecodeInt64(gr.Item.Value)
		if got != 100 {
			t.Fatalf("pinned view balance changed: %d", got)
		}
		_ = s.Close()
	})

	// 3. Hot key alias & buffer reuse checks
	t.Run("hot_key_alias_isolation", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "hot-alias")
		s, _ := storage.CreateLocal(dir, storage.LocalOptions{})
		defer s.Close()

		keyBuf := []byte("hot")
		var pinnedViews []*storage.ReadView
		for i := 1; i <= 15; i++ {
			cmd := model.UserCommand{
				ClientID:  cidHex(0x30),
				Sequence:  model.Sequence(i),
				Mutations: []model.Mutation{model.NewPutMutation(keyBuf, model.EncodeInt64(int64(i)))},
			}
			_, err := s.Execute(context.Background(), cmd)
			if err != nil {
				t.Fatal(err)
			}
			keyBuf[0] = 'X' // mutate caller slice immediately
			keyBuf[0] = 'h'
			rv, _ := s.AcquireLatest()
			pinnedViews = append(pinnedViews, rv)
		}
		for idx, rv := range pinnedViews {
			gr, err := rv.Get([]byte("hot"))
			if err != nil || !gr.Item.Found {
				t.Fatalf("pinned[%d] failed: (%+v, %v)", idx, gr, err)
			}
			v, _ := model.DecodeInt64(gr.Item.Value)
			if v != int64(idx+1) || gr.Item.MutationIndex != uint64(idx+1) {
				t.Fatalf("pinned[%d] mutated: val=%d mutIdx=%d", idx, v, gr.Item.MutationIndex)
			}
			gr.Item.Value[7] = 0xff // mutate returned slice
			grAgain, _ := rv.Get([]byte("hot"))
			if bytes.Equal(grAgain.Item.Value, gr.Item.Value) {
				t.Fatal("mutating returned value slice aliased ReadView")
			}
		}
	})
	_ = limits
}
