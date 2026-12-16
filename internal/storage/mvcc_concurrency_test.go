package storage_test

import (
	"bytes"
	"fmt"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"veritydb/internal/model"
	"veritydb/internal/storage"
	"veritydb/internal/storage/journal"
	"veritydb/internal/testkit"
)

func waitChTimeout(t *testing.T, ch <-chan struct{}, desc string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for %s", desc)
	}
}

// Covers P03-CON-01: Private root preparation is completely invisible before append/sync/publish.
func TestPrivatePrepareInvisible(t *testing.T) {
	inPrep := make(chan struct{})
	releasePrep := make(chan struct{})
	var relOnce sync.Once
	release := func() { relOnce.Do(func() { close(releasePrep) }) }
	t.Cleanup(release)

	dir := filepath.Join(t.TempDir(), "prep-invis")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	_, _ = s.Put([]byte("k"), []byte("v1"))
	_ = s.Close()

	var prepCount int
	s2, _, err := storage.OpenLocal(dir, storage.LocalOptions{
		Hooks: &storage.TestHooks{
			OnAfterPrepareBeforeAppend: func(rec journal.Record, candidateVersion uint64) {
				prepCount++
				if prepCount == 1 {
					if candidateVersion != 2 {
						t.Errorf("candidateVersion = %d, want 2", candidateVersion)
					}
					close(inPrep)
					select {
					case <-releasePrep:
					case <-time.After(5 * time.Second):
					}
				}
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s2.Close()

	done := make(chan storage.WriteResult, 1)
	go func() {
		r, werr := s2.Put([]byte("k"), []byte("v2"))
		if werr != nil {
			t.Errorf("Put: %v", werr)
		}
		done <- r
	}()

	waitChTimeout(t, inPrep, "OnAfterPrepareBeforeAppend")

	// Latest and exact readers must still observe boundary 1 and "v1"
	vLat, err := s2.AcquireLatest()
	if err != nil || vLat.Version() != 1 {
		t.Fatalf("AcquireLatest during prep = (%v, %v), want ver 1", vLat, err)
	}
	r1, err := vLat.Get([]byte("k"))
	if err != nil || string(r1.Item.Value) != "v1" || r1.Item.MutationIndex != 1 {
		t.Fatalf("reader during prep saw %+v", r1)
	}
	if _, err := s2.AcquireAt(2); err == nil {
		t.Fatal("AcquireAt(2) during private preparation must fail")
	} else {
		assertStorageErr(t, err, model.ErrVersionNotApplied)
	}

	release()
	wr := <-done
	if wr.Index != 2 {
		t.Fatalf("write index = %d, want 2", wr.Index)
	}
	r2, err := s2.GetLatest([]byte("k"))
	if err != nil || r2.Version != 2 || string(r2.Item.Value) != "v2" || r2.Item.MutationIndex != 2 {
		t.Fatalf("post-release latest read = (%+v, %v)", r2, err)
	}
}

// Covers P03-CON-02: Readers (latest + GetManyLatest) complete without blocking during blocked disk sync.
func TestBlockedDiskSyncReadersProceed(t *testing.T) {
	mfs := testkit.NewModeledFS()
	mfs.SeedRootDir("/root")
	dir := filepath.Join("/root", "sync-block")

	s, err := storage.CreateLocal(dir, storage.LocalOptions{FS: mfs})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	_, _ = s.Put([]byte("a"), []byte("1"))
	_, _ = s.Put([]byte("b"), []byte("2"))

	inSync := make(chan struct{})
	releaseSync := make(chan struct{})
	var relOnce sync.Once
	release := func() { relOnce.Do(func() { close(releaseSync) }) }
	t.Cleanup(release)

	mfs.OnSyncBlock = func() {
		close(inSync)
		select {
		case <-releaseSync:
		case <-time.After(5 * time.Second):
		}
	}

	writeDone := make(chan storage.WriteResult, 1)
	go func() {
		r, werr := s.Put([]byte("a"), []byte("new-a"))
		if werr != nil {
			t.Errorf("Put: %v", werr)
		}
		writeDone <- r
	}()

	waitChTimeout(t, inSync, "OnSyncBlock")

	pinnedBefore, err := s.AcquireLatest()
	if err != nil || pinnedBefore.Version() != 2 {
		t.Fatalf("AcquireLatest during blocked sync = (%+v, %v)", pinnedBefore, err)
	}
	batch, err := s.GetManyLatest([][]byte{[]byte("a"), []byte("b")})
	if err != nil || batch.Version != 2 || string(batch.Items[0].Value) != "1" || string(batch.Items[1].Value) != "2" {
		t.Fatalf("GetManyLatest during blocked sync = (%+v, %v)", batch, err)
	}

	mfs.OnSyncBlock = nil
	release()
	wr := <-writeDone
	if wr.Index != 3 {
		t.Fatalf("expected index 3, got %d", wr.Index)
	}

	after, err := s.GetLatest([]byte("a"))
	if err != nil || after.Version != 3 || string(after.Item.Value) != "new-a" {
		t.Fatalf("after sync read = (%+v, %v)", after, err)
	}
	// Old handle acquired during blocked sync remains unchanged
	stillOld, _ := pinnedBefore.Get([]byte("a"))
	if stillOld.Version != 2 || string(stillOld.Item.Value) != "1" {
		t.Fatalf("pinned handle mutated: %+v", stillOld)
	}
}

// Covers P03-CON-03 & P03-INV-10: Synced frame is invisible before root publication (both Put and Delete).
func TestDurableNotPublishedBoundary(t *testing.T) {
	for _, isDelete := range []bool{false, true} {
		name := "put"
		if isDelete {
			name = "delete"
		}
		t.Run(name, func(t *testing.T) {
			inHook := make(chan struct{})
			releaseHook := make(chan struct{})
			var relOnce sync.Once
			release := func() { relOnce.Do(func() { close(releaseHook) }) }
			t.Cleanup(release)

			dir := filepath.Join(t.TempDir(), name)
			initStore, err := storage.CreateLocal(dir, storage.LocalOptions{})
			if err != nil {
				t.Fatal(err)
			}
			_, _ = initStore.Put([]byte("k"), []byte("v1"))
			_ = initStore.Close()

			s, _, err := storage.OpenLocal(dir, storage.LocalOptions{
				Hooks: &storage.TestHooks{
					OnAfterSyncBeforePublish: func(rec journal.Record) {
						close(inHook)
						select {
						case <-releaseHook:
						case <-time.After(5 * time.Second):
						}
					},
				},
			})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Close()

			done := make(chan struct{})
			go func() {
				defer close(done)
				if isDelete {
					_, _ = s.Delete([]byte("k"))
				} else {
					_, _ = s.Put([]byte("k"), []byte("v2"))
				}
			}()

			waitChTimeout(t, inHook, "OnAfterSyncBeforePublish")

			lat, err := s.GetLatest([]byte("k"))
			if err != nil || lat.Version != 1 || !lat.Item.Found || string(lat.Item.Value) != "v1" {
				t.Fatalf("pre-publish latest read saw unpublished state: (%+v, %v)", lat, err)
			}
			if _, err := s.AcquireAt(2); err == nil {
				t.Fatal("AcquireAt(2) before publish must fail")
			} else {
				assertStorageErr(t, err, model.ErrVersionNotApplied)
			}

			release()
			waitChTimeout(t, done, "write completion")

			v2, err := s.AcquireAt(2)
			if err != nil || v2.Version() != 2 {
				t.Fatalf("AcquireAt(2) after publish failed: (%+v, %v)", v2, err)
			}
			r2, _ := v2.Get([]byte("k"))
			if isDelete {
				if r2.Item.Found || !r2.Item.Deleted || r2.Item.TombstoneVersion != 2 {
					t.Fatalf("post-publish delete view = %+v", r2)
				}
			} else {
				if !r2.Item.Found || string(r2.Item.Value) != "v2" || r2.Item.MutationIndex != 2 {
					t.Fatalf("post-publish put view = %+v", r2)
				}
			}
		})
	}
}

// Covers P03-CON-04 & P03-INV-10: Publication before ACK makes new boundary visible to new readers while old views keep old boundary.
func TestPublishedBeforeAckLinearizability(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "pub-before-ack")
	initStore, _ := storage.CreateLocal(dir, storage.LocalOptions{})
	_, _ = initStore.Put([]byte("k"), []byte("v1"))
	_ = initStore.Close()

	inPub := make(chan struct{})
	releasePub := make(chan struct{})
	var relOnce sync.Once
	release := func() { relOnce.Do(func() { close(releasePub) }) }
	t.Cleanup(release)

	s, _, err := storage.OpenLocal(dir, storage.LocalOptions{
		Hooks: &storage.TestHooks{
			OnAfterPublishBeforeReturn: func(res storage.WriteResult) {
				close(inPub)
				select {
				case <-releasePub:
				case <-time.After(5 * time.Second):
				}
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	oldView, err := s.AcquireLatest()
	if err != nil || oldView.Version() != 1 {
		t.Fatalf("oldView = (%+v, %v)", oldView, err)
	}

	writeDone := make(chan storage.WriteResult, 1)
	go func() {
		res, _ := s.Put([]byte("k"), []byte("v2"))
		writeDone <- res
	}()

	waitChTimeout(t, inPub, "OnAfterPublishBeforeReturn")

	// New latest reader between publish and ACK sees v2
	midView, err := s.AcquireLatest()
	if err != nil || midView.Version() != 2 {
		t.Fatalf("midView between publish and ack = (%+v, %v)", midView, err)
	}
	midRes, _ := midView.Get([]byte("k"))
	if !midRes.Item.Found || string(midRes.Item.Value) != "v2" || midRes.Item.MutationIndex != 2 {
		t.Fatalf("midView wrong value: %+v", midRes)
	}
	// Earlier view remains at v1
	oldRes, _ := oldView.Get([]byte("k"))
	if oldRes.Version != 1 || string(oldRes.Item.Value) != "v1" {
		t.Fatalf("oldView altered after publish: %+v", oldRes)
	}

	release()
	wr := <-writeDone
	postView, err := s.AcquireLatest()
	if err != nil || postView.Version() < wr.Index {
		t.Fatalf("post-ack latest read regressed below %d: (%+v, %v)", wr.Index, postView, err)
	}
}

// Covers P03-CON-05 & P03-INV-09: Paused GetMany between item lookups cannot mix root before & after two writes.
func TestNoMixedRootGetMany(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "no-mixed-batch")
	seed, _ := storage.CreateLocal(dir, storage.LocalOptions{})
	_, _ = seed.Put([]byte("a"), []byte("0"))
	_, _ = seed.Put([]byte("b"), []byte("0"))
	_ = seed.Close()

	pauseItem1 := make(chan struct{})
	resumeItem1 := make(chan struct{})
	var resOnce sync.Once
	resume := func() { resOnce.Do(func() { close(resumeItem1) }) }
	t.Cleanup(resume)

	var pausedOnce atomic.Bool
	s, _, err := storage.OpenLocal(dir, storage.LocalOptions{
		Hooks: &storage.TestHooks{
			OnBeforeBatchItemLookup: func(viewVersion uint64, itemIndex int) {
				if viewVersion == 2 && itemIndex == 1 && !pausedOnce.Swap(true) {
					close(pauseItem1)
					select {
					case <-resumeItem1:
					case <-time.After(5 * time.Second):
					}
				}
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	batchDone := make(chan storage.BatchRead, 1)
	go func() {
		br, berr := s.GetManyLatest([][]byte{[]byte("a"), []byte("b")})
		if berr != nil {
			t.Errorf("GetManyLatest: %v", berr)
		}
		batchDone <- br
	}()

	// Wait after item 0 ("a") lookup completes at boundary 2 (a=0), before item 1 ("b")!
	waitChTimeout(t, pauseItem1, "OnBeforeBatchItemLookup(item 1)")

	// Execute TWO ordered writes advancing (a=1, b=1)
	if _, err := s.Put([]byte("a"), []byte("1")); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Put([]byte("b"), []byte("1")); err != nil {
		t.Fatal(err)
	}

	resume()
	br := <-batchDone
	if br.Version != 2 || len(br.Items) != 2 || string(br.Items[0].Value) != "0" || string(br.Items[1].Value) != "0" {
		t.Fatalf("MIXED-ROOT GetMany detected! got=%+v (want version=2, a=0, b=0)", br)
	}
}

// Covers P03-CON-06: Concurrent writers + readers verified strictly by allocated index against MVCCOracle.
func TestConcurrentWritersReferenceOrdering(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "conc-ordered")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	type opEntry struct {
		idx uint64
		put bool
		k   []byte
		v   []byte
	}
	var logMu sync.Mutex
	var ops []opEntry
	var maxPublished atomic.Uint64

	const writers = 4
	const opsPerWriter = 15
	var wg sync.WaitGroup
	stopReaders := make(chan struct{})

	keyPool := [][]byte{[]byte("k0"), []byte("k1"), []byte("k2"), []byte("absent-target")}

	for r := 0; r < 3; r++ {
		wg.Add(1)
		go func(rid int) {
			defer wg.Done()
			for {
				select {
				case <-stopReaders:
					return
				default:
					br, berr := s.GetManyLatest(keyPool)
					if berr != nil {
						t.Errorf("reader %d GetManyLatest: %v", rid, berr)
						return
					}
					if br.Version > maxPublished.Load()+uint64(writers) {
						t.Errorf("reader %d impossible boundary %d", rid, br.Version)
						return
					}
					for _, it := range br.Items {
						if it.Found && (it.MutationIndex == 0 || it.MutationIndex > br.Version) {
							t.Errorf("incoherent item %+v at boundary %d", it, br.Version)
							return
						}
						if it.Deleted && (it.TombstoneVersion == 0 || it.TombstoneVersion > br.Version) {
							t.Errorf("incoherent tombstone %+v at boundary %d", it, br.Version)
							return
						}
					}
				}
			}
		}(r)
	}

	var writerWG sync.WaitGroup
	for w := 0; w < writers; w++ {
		writerWG.Add(1)
		go func(wid int) {
			defer writerWG.Done()
			for i := 0; i < opsPerWriter; i++ {
				k := keyPool[(wid+i)%len(keyPool)]
				if i%4 == 3 || bytes.Equal(k, []byte("absent-target")) {
					res, werr := s.Delete(k)
					if werr != nil {
						t.Errorf("Delete: %v", werr)
						return
					}
					for {
						cur := maxPublished.Load()
						if res.Index <= cur || maxPublished.CompareAndSwap(cur, res.Index) {
							break
						}
					}
					logMu.Lock()
					ops = append(ops, opEntry{idx: res.Index, put: false, k: k})
					logMu.Unlock()
				} else {
					val := []byte(fmt.Sprintf("w%d-%d", wid, i))
					res, werr := s.Put(k, val)
					if werr != nil {
						t.Errorf("Put: %v", werr)
						return
					}
					for {
						cur := maxPublished.Load()
						if res.Index <= cur || maxPublished.CompareAndSwap(cur, res.Index) {
							break
						}
					}
					logMu.Lock()
					ops = append(ops, opEntry{idx: res.Index, put: true, k: k, v: val})
					logMu.Unlock()
				}
			}
		}(w)
	}

	writerWG.Wait()
	close(stopReaders)
	wg.Wait()

	sort.Slice(ops, func(i, j int) bool { return ops[i].idx < ops[j].idx })
	oracle := testkit.NewMVCCOracle()
	for i, op := range ops {
		if op.idx != uint64(i+1) {
			t.Fatalf("nonconsecutive writer index %d at %d", op.idx, i)
		}
		if op.put {
			oracle.ApplyPut(op.k, op.v)
		} else {
			oracle.ApplyDelete(op.k)
		}
	}

	// Verify EVERY historical boundary 0..N against index-ordered MVCCOracle!
	for v := uint64(0); v <= oracle.AppliedIndex(); v++ {
		br, err := s.GetManyAt(keyPool, v)
		if err != nil {
			t.Fatalf("GetManyAt(%d): %v", v, err)
		}
		for pos, k := range keyPool {
			want, _ := oracle.LookupAt(v, k)
			got := br.Items[pos]
			if string(got.Status) != string(want.Status) || got.MutationIndex != want.MutationIndex || got.TombstoneVersion != want.TombstoneVersion || !bytes.Equal(got.Value, want.Value) {
				t.Fatalf("boundary=%d key=%s mismatch: got=%+v want=%+v", v, k, got, want)
			}
		}
	}
	wantHistSha, _, _ := oracle.HistoryDigestAt(oracle.AppliedIndex())
	gotHist, err := s.ExportHistory()
	if err != nil || gotHist.SHA256 != wantHistSha {
		t.Fatalf("full history digest mismatch: err=%v", err)
	}
}

// Covers P03-CON-07: Strict real-time read-after-write precedence + Close race safety.
func TestRealtimePrecedenceAndCloseRace(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "rt-close")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}

	// Real-time precedence across sequential writes + parallel readers checking ackedMax bound
	var ackedMax atomic.Uint64
	updateAckedMax := func(v uint64) {
		for {
			cur := ackedMax.Load()
			if v <= cur || ackedMax.CompareAndSwap(cur, v) {
				return
			}
		}
	}

	for i := 0; i < 20; i++ {
		res, werr := s.Put([]byte("seq"), []byte(fmt.Sprintf("v-%d", i)))
		if werr != nil {
			t.Fatal(werr)
		}
		updateAckedMax(res.Index)

		// Capture minBound immediately before invoking AcquireLatest: must be >= res.Index
		minBound := ackedMax.Load()
		rv, rerr := s.AcquireLatest()
		if rerr != nil {
			t.Fatal(rerr)
		}
		if rv.Version() < minBound {
			t.Fatalf("real-time precedence violation: read acquired %d < prior ACK %d", rv.Version(), minBound)
		}
	}

	// Close race against active readers
	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := 0; j < 25; j++ {
				rv, err := s.AcquireLatest()
				if err != nil {
					code, ok := model.ErrorCodeOf(err)
					if !ok || code != model.ErrIO {
						t.Errorf("worker %d unexpected acquire err during Close: %v", id, err)
					}
					continue
				}
				if _, gerr := rv.Get([]byte("seq")); gerr != nil {
					t.Errorf("stable acquired view failed after concurrent Close: %v", gerr)
				}
			}
		}(g)
	}

	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	wg.Wait()
}

// Covers P03-MODEL-01 & MVCC-01: Seeded deterministic historical oracle exploration across live, pinned views, and reopens.
func TestSeededHistoricalOracleExploration(t *testing.T) {
	seeds := []uint64{1337, 424242, 987654}
	keyPool := [][]byte{
		[]byte("alpha"),
		[]byte("a"),
		[]byte("aa"),
		{0x00, 0xff},
		{0xfe, 0x80, 0x00},
		[]byte("Case"),
		[]byte("case"),
	}

	for _, seed := range seeds {
		t.Run(fmt.Sprintf("seed_%d", seed), func(t *testing.T) {
			gen := testkit.NewGenerator(seed)
			oracle := testkit.NewMVCCOracle()
			dir := filepath.Join(t.TempDir(), "model")
			s, err := storage.CreateLocal(dir, storage.LocalOptions{})
			if err != nil {
				t.Fatal(err)
			}

			type pinnedRecord struct {
				boundary uint64
				view     *storage.ReadView
			}
			var pinned []*pinnedRecord
			type opLog struct {
				step uint64
				op   string
			}
			var trace []opLog

			checkViewMatchesOracle := func(v uint64, rv *storage.ReadView, context string) {
				t.Helper()
				if rv.Version() != v {
					t.Fatalf("seed=%d %s trace=%v: view version %d != %d", seed, context, trace, rv.Version(), v)
				}
				br, err := rv.GetMany(keyPool)
				if err != nil {
					t.Fatalf("seed=%d %s GetMany: %v", seed, context, err)
				}
				for i, k := range keyPool {
					want, _ := oracle.LookupAt(v, k)
					got := br.Items[i]
					if string(got.Status) != string(want.Status) || got.Found != want.Found || got.Deleted != want.Deleted ||
						got.MutationIndex != want.MutationIndex || got.TombstoneVersion != want.TombstoneVersion || !bytes.Equal(got.Value, want.Value) {
						t.Fatalf("seed=%d %s boundary=%d key=%x trace=%v: got=%+v want=%+v",
							seed, context, v, k, trace, got, want)
					}
				}
				wantDiag, _, _ := oracle.CurrentDigestAt(v)
				gotDiag, derr := rv.ExportCurrent()
				if derr != nil || gotDiag.SHA256 != wantDiag {
					t.Fatalf("seed=%d %s VDB-DIAG-01 mismatch at v=%d: derr=%v", seed, context, v, derr)
				}
				wantHist, _, _ := oracle.HistoryDigestAt(v)
				gotHist, herr := rv.ExportHistory()
				if herr != nil || gotHist.SHA256 != wantHist {
					t.Fatalf("seed=%d %s VDB-HISTORY-01 mismatch at v=%d: herr=%v", seed, context, v, herr)
				}
			}

			const totalSteps = 35
			for step := 1; step <= totalSteps; step++ {
				k := keyPool[gen.Intn(len(keyPool))]
				switch gen.Intn(5) {
				case 0: // invalid key must not advance boundary or WAL size
					before := s.Status()
					if _, err := s.Put([]byte{}, []byte("bad")); err == nil {
						t.Fatalf("empty key Put succeeded")
					}
					if _, err := s.Delete(bytes.Repeat([]byte("z"), model.DefaultMaxKeyBytes+1)); err == nil {
						t.Fatalf("oversized Delete succeeded")
					}
					after := s.Status()
					if after.AppliedIndex != before.AppliedIndex || after.JournalOffset != before.JournalOffset {
						t.Fatalf("seed=%d step=%d invalid ops mutated state", seed, step)
					}
				case 1: // delete (tests both present delete & absent delete)
					w, err := s.Delete(k)
					if err != nil {
						t.Fatalf("seed=%d step=%d Delete: %v", seed, step, err)
					}
					oIdx := oracle.ApplyDelete(k)
					if w.Index != oIdx {
						t.Fatalf("seed=%d idx %d != %d", seed, w.Index, oIdx)
					}
					trace = append(trace, opLog{step: oIdx, op: fmt.Sprintf("DEL(%x)", k)})
				case 2: // explicit empty value or 0x00 value
					v := []byte{}
					if gen.Intn(2) == 0 {
						v = []byte{0x00}
					}
					w, err := s.Put(k, v)
					if err != nil {
						t.Fatalf("seed=%d step=%d Put: %v", seed, step, err)
					}
					oIdx := oracle.ApplyPut(k, v)
					trace = append(trace, opLog{step: oIdx, op: fmt.Sprintf("PUT(%x,%x)", k, v)})
					_ = w
				default: // normal / binary Put
					v := gen.Bytes(1, 64)
					w, err := s.Put(k, v)
					if err != nil {
						t.Fatalf("seed=%d step=%d Put: %v", seed, step, err)
					}
					oIdx := oracle.ApplyPut(k, v)
					trace = append(trace, opLog{step: oIdx, op: fmt.Sprintf("PUT(%x,len=%d)", k, len(v))})
					_ = w
				}

				if step%7 == 0 {
					// Pin a view and verify all boundaries 0..AppliedIndex exhaustively
					rv, err := s.AcquireLatest()
					if err != nil {
						t.Fatal(err)
					}
					pinned = append(pinned, &pinnedRecord{boundary: rv.Version(), view: rv})

					curApplied := oracle.AppliedIndex()
					for v := uint64(0); v <= curApplied; v++ {
						hv, err := s.AcquireAt(v)
						if err != nil {
							t.Fatalf("AcquireAt(%d): %v", v, err)
						}
						checkViewMatchesOracle(v, hv, "live-exhaustive")
					}

					// Close & reopen checkpoint and verify all pinned views + reopened store
					_ = s.Close()
					var rep storage.RecoveryReport
					s, rep, err = storage.OpenLocal(dir, storage.LocalOptions{})
					if err != nil || rep.AppliedIndex != curApplied {
						t.Fatalf("seed=%d reopen checkpoint failed: rep=%+v err=%v", seed, rep, err)
					}
					rvAfterReopen, err := s.AcquireLatest()
					if err != nil {
						t.Fatal(err)
					}
					checkViewMatchesOracle(curApplied, rvAfterReopen, "reopen-latest")
				}
			}

			// Verify every earlier captured pinned view after full run & multiple reopens!
			for _, p := range pinned {
				checkViewMatchesOracle(p.boundary, p.view, "pinned-final")
			}
			_ = s.Close()
		})
	}
}

// Covers P03-MODEL-02: Mixed concurrent writers + latest/exact readers + exports with real-time precedence verification.
func TestMixedConcurrentStressAndPrecedence(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "mixed-stress")
	s, err := storage.CreateLocal(dir, storage.LocalOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()

	type committedOp struct {
		idx uint64
		put bool
		k   []byte
		v   []byte
	}
	type sampledLatest struct {
		minAcked uint64
		batch    storage.BatchRead
	}
	var opMu sync.Mutex
	var recordedOps []committedOp
	var sampleMu sync.Mutex
	var samples []sampledLatest
	var ackedMax atomic.Uint64

	keys := [][]byte{[]byte("hot"), []byte("cold"), {0x00, 0x01}, []byte("empty")}
	const writerCount = 4
	const opsPerWriter = 25

	var readerWG sync.WaitGroup
	stopReaders := make(chan struct{})
	for r := 0; r < 5; r++ {
		readerWG.Add(1)
		go func(rid int) {
			defer readerWG.Done()
			gen := testkit.NewGenerator(uint64(7000 + rid))
			for {
				select {
				case <-stopReaders:
					return
				default:
					minBound := ackedMax.Load()
					br, err := s.GetManyLatest(keys)
					if err != nil {
						t.Errorf("reader %d GetManyLatest: %v", rid, err)
						return
					}
					if br.Version < minBound {
						t.Errorf("reader %d precedence violation: got %d < ackedMax %d", rid, br.Version, minBound)
						return
					}
					sampleMu.Lock()
					if len(samples) < 200 {
						samples = append(samples, sampledLatest{minAcked: minBound, batch: br})
					}
					sampleMu.Unlock()

					if br.Version > 0 {
						histV := uint64(gen.Intn(int(br.Version + 1)))
						if _, err := s.GetManyAt(keys, histV); err != nil {
							t.Errorf("reader %d GetManyAt(%d): %v", rid, histV, err)
							return
						}
						if histV%5 == 0 {
							if _, err := s.ExportHistoryAt(histV); err != nil {
								t.Errorf("reader %d ExportHistoryAt(%d): %v", rid, histV, err)
								return
							}
						}
					}
				}
			}
		}(r)
	}

	var writerWG sync.WaitGroup
	for w := 0; w < writerCount; w++ {
		writerWG.Add(1)
		go func(wid int) {
			defer writerWG.Done()
			gen := testkit.NewGenerator(uint64(900 + wid))
			for i := 0; i < opsPerWriter; i++ {
				k := keys[gen.Intn(len(keys))]
				var res storage.WriteResult
				var werr error
				isPut := gen.Intn(4) != 0
				var val []byte
				if isPut {
					val = gen.Bytes(0, 24)
					res, werr = s.Put(k, val)
				} else {
					res, werr = s.Delete(k)
				}
				if werr != nil {
					t.Errorf("writer %d write failed: %v", wid, werr)
					return
				}
				for {
					cur := ackedMax.Load()
					if res.Index <= cur || ackedMax.CompareAndSwap(cur, res.Index) {
						break
					}
				}
				opMu.Lock()
				recordedOps = append(recordedOps, committedOp{idx: res.Index, put: isPut, k: k, v: val})
				opMu.Unlock()
			}
		}(w)
	}

	writerWG.Wait()
	close(stopReaders)
	readerWG.Wait()

	sort.Slice(recordedOps, func(i, j int) bool { return recordedOps[i].idx < recordedOps[j].idx })
	oracle := testkit.NewMVCCOracle()
	for i, op := range recordedOps {
		if op.idx != uint64(i+1) {
			t.Fatalf("index gap/duplicate at %d: %+v", i, op)
		}
		if op.put {
			oracle.ApplyPut(op.k, op.v)
		} else {
			oracle.ApplyDelete(op.k)
		}
	}

	// Verify all captured historical batches against exact boundary replay in MVCCOracle!
	for _, sm := range samples {
		for i, k := range keys {
			want, _ := oracle.LookupAt(sm.batch.Version, k)
			got := sm.batch.Items[i]
			if string(got.Status) != string(want.Status) || got.MutationIndex != want.MutationIndex || got.TombstoneVersion != want.TombstoneVersion || !bytes.Equal(got.Value, want.Value) {
				t.Fatalf("sampled batch boundary=%d key=%x mismatch: got=%+v want=%+v", sm.batch.Version, k, got, want)
			}
		}
	}

	wantHistSha, _, _ := oracle.HistoryDigestAt(oracle.AppliedIndex())
	gotHist, err := s.ExportHistory()
	if err != nil || gotHist.SHA256 != wantHistSha {
		t.Fatalf("final ExportHistory digest mismatch: err=%v", err)
	}
}
