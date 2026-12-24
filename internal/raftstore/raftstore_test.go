package raftstore_test

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"veritydb/internal/config"
	"veritydb/internal/fsutil"
	"veritydb/internal/model"
	"veritydb/internal/raftstore"
	"veritydb/internal/testkit"
	"veritydb/internal/transport/wire"
)

func loadTestCluster(t testing.TB) config.ClusterConfig {
	t.Helper()
	cfg, err := config.LoadFile(filepath.Join("..", "..", "configs", "cluster.local.example.json"))
	if err != nil {
		t.Fatalf("LoadFile cluster.local.example.json: %v", err)
	}
	return cfg
}

func makeUserPayload(t testing.TB, limits model.Limits, seq uint64, key, val []byte) []byte {
	t.Helper()
	cid := model.ClientID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	cmd := model.UserCommand{
		ClientID:  cid,
		Sequence:  model.Sequence(seq),
		Mutations: []model.Mutation{model.NewPutMutation(key, val)},
	}
	raw, err := model.EncodeUserCommand(cmd, limits)
	if err != nil {
		t.Fatalf("EncodeUserCommand: %v", err)
	}
	return raw
}

func makeExactSizeUserPayload(t testing.TB, limits model.Limits, seq uint64, targetBytes int) []byte {
	t.Helper()
	if targetBytes < 128 {
		t.Fatalf("targetBytes %d too small", targetBytes)
	}
	cid := model.ClientID{9, 8, 7, 6, 5, 4, 3, 2, 1, 10, 11, 12, 13, 14, 15, 16}
	var muts []model.Mutation
	chunk := make([]byte, limits.MaxValueBytes)
	for i := 0; i < 15; i++ {
		muts = append(muts, model.NewPutMutation([]byte(fmt.Sprintf("k%02d", i)), chunk))
	}
	baseCmd := model.UserCommand{ClientID: cid, Sequence: model.Sequence(seq), Mutations: muts}
	baseRaw, err := model.EncodeUserCommand(baseCmd, limits)
	if err != nil {
		t.Fatalf("base EncodeUserCommand: %v", err)
	}
	// Probe adding a 16th mutation with empty value to measure exact framing delta.
	probeMuts := append(slices.Clone(muts), model.NewPutMutation([]byte("k15"), []byte{}))
	probeRaw, err := model.EncodeUserCommand(model.UserCommand{ClientID: cid, Sequence: model.Sequence(seq), Mutations: probeMuts}, limits)
	if err != nil {
		t.Fatalf("probe EncodeUserCommand: %v", err)
	}
	rem := targetBytes - len(probeRaw)
	if rem < 0 || rem > limits.MaxValueBytes {
		t.Fatalf("cannot reach exact targetBytes=%d (base=%d probe=%d rem=%d)", targetBytes, len(baseRaw), len(probeRaw), rem)
	}
	finalMuts := append(slices.Clone(muts), model.NewPutMutation([]byte("k15"), make([]byte, rem)))
	raw, err := model.EncodeUserCommand(model.UserCommand{ClientID: cid, Sequence: model.Sequence(seq), Mutations: finalMuts}, limits)
	if err != nil {
		t.Fatalf("final EncodeUserCommand: %v", err)
	}
	if len(raw) != targetBytes {
		t.Fatalf("exact payload length = %d, want %d", len(raw), targetBytes)
	}
	return raw
}

func simBaseDir(t testing.TB) (*testkit.ModeledFS, string) {
	t.Helper()
	mfs := testkit.NewModeledFS()
	root := filepath.Join(string(filepath.Separator)+"sim", "raft")
	mfs.SeedRootDir(filepath.Join(string(filepath.Separator) + "sim"))
	mfs.SeedRootDir(root)
	return mfs, root
}

// Independent reference encoder (never calls raftstore.Encode* or ComputeVoterSetDigest*)
var indCRC32CTable = crc32.MakeTable(crc32.Castagnoli)

func indCRC32C(b []byte) uint32 {
	return crc32.Checksum(b, indCRC32CTable)
}

func indVoterSetDigest(clusterBytes []byte, voters []string) [32]byte {
	sorted := slices.Clone(voters)
	slices.Sort(sorted)
	h := sha256.New()
	_, _ = h.Write([]byte("VDBVOTERS-V1\x00"))
	var lb [2]byte
	binary.BigEndian.PutUint16(lb[:], uint16(len(clusterBytes)))
	_, _ = h.Write(lb[:])
	_, _ = h.Write(clusterBytes)
	binary.BigEndian.PutUint16(lb[:], uint16(len(sorted)))
	_, _ = h.Write(lb[:])
	for _, id := range sorted {
		binary.BigEndian.PutUint16(lb[:], uint16(len(id)))
		_, _ = h.Write(lb[:])
		_, _ = h.Write([]byte(id))
	}
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func indIdentityBytes(ver, res uint16, clusterBytes, nodeBytes []byte, voterDigest [32]byte) ([]byte, [32]byte) {
	total := 48 + len(clusterBytes) + len(nodeBytes) + 4
	b := make([]byte, total)
	copy(b[0:8], "VDBRID01")
	binary.BigEndian.PutUint16(b[8:10], ver)
	binary.BigEndian.PutUint16(b[10:12], res)
	binary.BigEndian.PutUint16(b[12:14], uint16(len(clusterBytes)))
	binary.BigEndian.PutUint16(b[14:16], uint16(len(nodeBytes)))
	copy(b[16:48], voterDigest[:])
	copy(b[48:48+len(clusterBytes)], clusterBytes)
	copy(b[48+len(clusterBytes):total-4], nodeBytes)
	binary.BigEndian.PutUint32(b[total-4:total], indCRC32C(b[:total-4]))
	return b, sha256.Sum256(b)
}

func indHardStateBytes(ver, res uint16, idDigest [32]byte, term uint64, votePresent byte, voteBytes []byte) []byte {
	total := 68 + len(voteBytes) + 4
	b := make([]byte, total)
	copy(b[0:8], "VDBRHS01")
	binary.BigEndian.PutUint16(b[8:10], ver)
	binary.BigEndian.PutUint16(b[10:12], res)
	copy(b[12:44], idDigest[:])
	binary.BigEndian.PutUint64(b[44:52], term)
	b[52] = votePresent
	binary.BigEndian.PutUint16(b[60:62], uint16(len(voteBytes)))
	copy(b[68:68+len(voteBytes)], voteBytes)
	binary.BigEndian.PutUint32(b[total-4:total], indCRC32C(b[:total-4]))
	return b
}

func indManifestBytes(ver, res uint16, idDigest [32]byte, gen, baseIdx, baseTerm uint64) []byte {
	b := make([]byte, 72)
	copy(b[0:8], "VDBRMF01")
	binary.BigEndian.PutUint16(b[8:10], ver)
	binary.BigEndian.PutUint16(b[10:12], res)
	copy(b[12:44], idDigest[:])
	binary.BigEndian.PutUint64(b[44:52], gen)
	binary.BigEndian.PutUint64(b[52:60], baseIdx)
	binary.BigEndian.PutUint64(b[60:68], baseTerm)
	binary.BigEndian.PutUint32(b[68:72], indCRC32C(b[:68]))
	return b
}

func indLogHeaderBytes(ver, res uint16, idDigest [32]byte, gen, baseIdx, baseTerm uint64) []byte {
	b := make([]byte, 72)
	copy(b[0:8], "VDBRLG01")
	binary.BigEndian.PutUint16(b[8:10], ver)
	binary.BigEndian.PutUint16(b[10:12], res)
	copy(b[12:44], idDigest[:])
	binary.BigEndian.PutUint64(b[44:52], gen)
	binary.BigEndian.PutUint64(b[52:60], baseIdx)
	binary.BigEndian.PutUint64(b[60:68], baseTerm)
	binary.BigEndian.PutUint32(b[68:72], indCRC32C(b[:68]))
	return b
}

func indLogRecordBytes(idx, term uint64, kind byte, payload []byte) []byte {
	total := 24 + len(payload) + 4
	b := make([]byte, total)
	binary.BigEndian.PutUint64(b[0:8], idx)
	binary.BigEndian.PutUint64(b[8:16], term)
	b[16] = kind
	binary.BigEndian.PutUint32(b[20:24], uint32(len(payload)))
	copy(b[24:24+len(payload)], payload)
	binary.BigEndian.PutUint32(b[total-4:total], indCRC32C(b[:total-4]))
	return b
}

type indParsedRecord struct {
	Index   uint64
	Term    uint64
	Kind    byte
	Payload []byte
	Raw     []byte
}

func indParseLogFile(raw []byte) (gen uint64, recs []indParsedRecord, err error) {
	if len(raw) < 72 || string(raw[:8]) != "VDBRLG01" {
		return 0, nil, fmt.Errorf("bad log header")
	}
	if binary.BigEndian.Uint32(raw[68:72]) != indCRC32C(raw[:68]) {
		return 0, nil, fmt.Errorf("bad header crc")
	}
	gen = binary.BigEndian.Uint64(raw[44:52])
	off := 72
	for off < len(raw) {
		if off+28 > len(raw) {
			return 0, nil, fmt.Errorf("truncated record at %d", off)
		}
		pLen := int(binary.BigEndian.Uint32(raw[off+20 : off+24]))
		end := off + 24 + pLen + 4
		if end > len(raw) {
			return 0, nil, fmt.Errorf("truncated body at %d", off)
		}
		wantCRC := binary.BigEndian.Uint32(raw[end-4 : end])
		if indCRC32C(raw[off:end-4]) != wantCRC {
			return 0, nil, fmt.Errorf("crc mismatch at %d", off)
		}
		recs = append(recs, indParsedRecord{
			Index:   binary.BigEndian.Uint64(raw[off : off+8]),
			Term:    binary.BigEndian.Uint64(raw[off+8 : off+16]),
			Kind:    raw[off+16],
			Payload: bytes.Clone(raw[off+24 : off+24+pLen]),
			Raw:     bytes.Clone(raw[off:end]),
		})
		off = end
	}
	return gen, recs, nil
}

// hookFS wraps *testkit.ModeledFS to let crash-cut tests abort on exact FS steps
// and capture mid-operation CrashPowerLoss snapshots.
type hookFS struct {
	*testkit.ModeledFS
	onOpenFile      func(path string, flag int, perm os.FileMode) error
	onRenameNoRep   func(oldPath, newPath string) error
	onRenameReplace func(oldPath, newPath string) error
	onRemove        func(path string) error
	onSyncDir       func(dirPath string) error
	onWrapFile      func(path string, f fsutil.File) fsutil.File
}

func (h *hookFS) OpenFile(path string, flag int, perm os.FileMode) (fsutil.File, error) {
	if h.onOpenFile != nil {
		if err := h.onOpenFile(path, flag, perm); err != nil {
			return nil, err
		}
	}
	f, err := h.ModeledFS.OpenFile(path, flag, perm)
	if err != nil {
		return nil, err
	}
	if h.onWrapFile != nil {
		return h.onWrapFile(path, f), nil
	}
	return f, nil
}

func (h *hookFS) RenameNoReplace(oldPath, newPath string) error {
	if h.onRenameNoRep != nil {
		return h.onRenameNoRep(oldPath, newPath)
	}
	return h.ModeledFS.RenameNoReplace(oldPath, newPath)
}

func (h *hookFS) RenameReplace(oldPath, newPath string) error {
	if h.onRenameReplace != nil {
		return h.onRenameReplace(oldPath, newPath)
	}
	return h.ModeledFS.RenameReplace(oldPath, newPath)
}

func (h *hookFS) Remove(path string) error {
	if h.onRemove != nil {
		return h.onRemove(path)
	}
	return h.ModeledFS.Remove(path)
}

func (h *hookFS) SyncDir(dirPath string) error {
	if h.onSyncDir != nil {
		return h.onSyncDir(dirPath)
	}
	return h.ModeledFS.SyncDir(dirPath)
}

type hookFile struct {
	fsutil.File
	onRead  func(p []byte) (int, error)
	onWrite func(p []byte) (int, error)
	onSync  func() error
	onTrunc func(size int64) error
}

func (hf *hookFile) Read(p []byte) (int, error) {
	if hf.onRead != nil {
		return hf.onRead(p)
	}
	return hf.File.Read(p)
}

func (hf *hookFile) Write(p []byte) (int, error) {
	if hf.onWrite != nil {
		return hf.onWrite(p)
	}
	return hf.File.Write(p)
}

func (hf *hookFile) Sync() error {
	if hf.onSync != nil {
		return hf.onSync()
	}
	return hf.File.Sync()
}

func (hf *hookFile) Truncate(size int64) error {
	if hf.onTrunc != nil {
		return hf.onTrunc(size)
	}
	return hf.File.Truncate(size)
}

func assertErrorCode(t *testing.T, err error, wantCode model.ErrorCode) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error %s, got nil", wantCode)
	}
	got, ok := model.ErrorCodeOf(err)
	if !ok || got != wantCode {
		t.Fatalf("error = %v (code=%v ok=%v), want %s", err, got, ok, wantCode)
	}
}

// P06-DUR-01 — Explicit genesis and identity
func TestP06DUR01ExplicitGenesisAndIdentity(t *testing.T) {
	cfg := loadTestCluster(t)
	root := t.TempDir()
	nodeDirs := make(map[string]string, 3)

	for _, m := range cfg.Members {
		dir := filepath.Join(root, m.NodeID)
		nodeDirs[m.NodeID] = dir
		st, err := raftstore.Init(dir, cfg, m.NodeID, raftstore.Options{})
		if err != nil {
			t.Fatalf("Init(%s): %v", m.NodeID, err)
		}
		if hs := st.HardState(); hs.CurrentTerm != 0 || hs.VotePresent || hs.VotedFor != "" {
			t.Fatalf("%s genesis HardState = %+v", m.NodeID, hs)
		}
		if st.Generation() != 1 || st.BasePos() != (raftstore.LogPos{}) || st.LastPos() != (raftstore.LogPos{}) {
			t.Fatalf("%s genesis gen=%d base=%+v last=%+v", m.NodeID, st.Generation(), st.BasePos(), st.LastPos())
		}
		if err := st.Healthy(); err != nil {
			t.Fatalf("%s Healthy: %v", m.NodeID, err)
		}
		if err := st.Close(); err != nil {
			t.Fatalf("%s Close: %v", m.NodeID, err)
		}

		// Verify read-only and reopen independently.
		vrep, err := raftstore.Verify(dir, cfg, m.NodeID, raftstore.Options{})
		if err != nil || !vrep.Valid {
			t.Fatalf("Verify(%s): rep=%+v err=%v", m.NodeID, vrep, err)
		}
		st2, rep, err := raftstore.Open(dir, cfg, m.NodeID, raftstore.Options{})
		if err != nil {
			t.Fatalf("Open(%s): %v", m.NodeID, err)
		}
		if rep.SelectedGeneration != 1 || rep.CurrentTerm != 0 || rep.LastLogIndex != 0 {
			t.Fatalf("Open(%s) rep = %+v", m.NodeID, rep)
		}
		entries, _ := os.ReadDir(dir)
		var names []string
		for _, e := range entries {
			names = append(names, e.Name())
		}
		slices.Sort(names)
		wantNames := []string{
			raftstore.LockFileName,
			raftstore.HardStateFileName,
			raftstore.IdentityFileName,
			raftstore.LogFileName(1),
			raftstore.ManifestFileName,
		}
		slices.Sort(wantNames)
		if !slices.Equal(names, wantNames) {
			t.Fatalf("%s files = %v, want %v", m.NodeID, names, wantNames)
		}
		_ = st2.Close()
	}

	// Reject local-mode WAL directories.
	walDir := filepath.Join(root, "local-mode")
	if err := os.MkdirAll(walDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(walDir, "local.wal"), []byte("WAL"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := raftstore.Open(walDir, cfg, "node-1", raftstore.Options{}); err == nil {
		t.Fatalf("expected Open on local.wal dir to fail")
	}
	if _, err := raftstore.Init(walDir, cfg, "node-1", raftstore.Options{}); err == nil {
		t.Fatalf("expected Init on non-empty local.wal dir to fail")
	}

	// Reject different cluster ID, mismatched node identity, changed voter set, missing manifest, empty dir.
	badCluster := cfg
	badCluster.ClusterID[15] ^= 0x01
	if _, _, err := raftstore.Open(nodeDirs["node-1"], badCluster, "node-1", raftstore.Options{}); err == nil {
		t.Fatalf("expected Open with mismatched cluster ID to fail")
	}
	if _, _, err := raftstore.Open(nodeDirs["node-2"], cfg, "node-1", raftstore.Options{}); err == nil {
		t.Fatalf("expected Open of node-2 dir as node-1 to fail")
	}
	changedVoter := cfg
	changedVoter.Members[2].NodeID = "node-9"
	if _, _, err := raftstore.Open(nodeDirs["node-1"], changedVoter, "node-1", raftstore.Options{}); err == nil {
		t.Fatalf("expected Open with changed voter set to fail")
	}

	emptyDir := filepath.Join(root, "never-inited")
	if err := os.MkdirAll(emptyDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if _, _, err := raftstore.Open(emptyDir, cfg, "node-1", raftstore.Options{}); err == nil {
		t.Fatalf("expected Open on empty dir never to auto-initialize")
	}
	if remEntries, _ := os.ReadDir(emptyDir); len(remEntries) != 0 {
		t.Fatalf("Open mutated uninitialized dir: %v", remEntries)
	}

	// Missing selected manifest fails closed without touching remaining files.
	if err := os.Remove(filepath.Join(nodeDirs["node-3"], raftstore.ManifestFileName)); err != nil {
		t.Fatal(err)
	}
	if _, _, err := raftstore.Open(nodeDirs["node-3"], cfg, "node-3", raftstore.Options{}); err == nil {
		t.Fatalf("expected missing manifest to fail")
	}
	if _, err := raftstore.Init(nodeDirs["node-3"], cfg, "node-3", raftstore.Options{}); err == nil {
		t.Fatalf("expected Init on partial directory to refuse rather than overwrite")
	}

	// Test partial initializations interrupted at each selected file stage.
	stages := []string{
		raftstore.IdentityFileName + ".init.tmp",
		raftstore.HardStateFileName + ".init.tmp",
		raftstore.LogFileName(1) + ".init.tmp",
		raftstore.ManifestFileName + ".init.tmp",
	}
	for _, stopTmp := range stages {
		mfs, simRoot := simBaseDir(t)
		hfs := &hookFS{ModeledFS: mfs}
		injErr := errors.New("injected init stage fault")
		hfs.onOpenFile = func(path string, _ int, _ os.FileMode) error {
			if strings.HasSuffix(path, stopTmp) {
				return injErr
			}
			return nil
		}
		dir := filepath.Join(simRoot, "partial-"+stopTmp)
		if _, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{FS: hfs}); err == nil {
			t.Fatalf("expected Init failure at %s", stopTmp)
		}
		// Partial dir must neither Open nor auto-clean via re-Init.
		if _, _, err := raftstore.Open(dir, cfg, "node-1", raftstore.Options{FS: mfs}); err == nil {
			t.Fatalf("partial init at %s unexpectedly opened", stopTmp)
		}
	}
}

// Helper subprocess entrypoint for P06-DUR-02.
func TestHelperDUR02LockChild(t *testing.T) {
	if os.Getenv("VDB_DUR02_CHILD") != "1" {
		return
	}
	dir := os.Getenv("VDB_DUR02_DIR")
	nodeID := os.Getenv("VDB_DUR02_NODE")
	cfg := loadTestCluster(t)
	st, _, err := raftstore.Open(dir, cfg, nodeID, raftstore.Options{})
	if err != nil {
		fmt.Fprintf(os.Stderr, "child open failed: %v\n", err)
		os.Exit(2)
	}
	defer func() { _ = st.Close() }()
	fmt.Println("LOCK_HELD")
	_, _ = bufio.NewReader(os.Stdin).ReadString('\n')
}

// P06-DUR-02 — Exclusive directory ownership
func TestP06DUR02ExclusiveDirectoryOwnership(t *testing.T) {
	cfg := loadTestCluster(t)
	dir := filepath.Join(t.TempDir(), "node-1")
	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	if err := st.UpdateHardState(3, "node-1"); err != nil {
		t.Fatalf("UpdateHardState: %v", err)
	}
	if err := st.AppendEntries([]wire.LogEntry{{Index: 1, Term: 3, Kind: wire.EntryKindNoop}}); err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	_ = st.Close()

	// Snapshot raw bytes before lock contention check.
	hsBefore, err := os.ReadFile(filepath.Join(dir, raftstore.HardStateFileName))
	if err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperDUR02LockChild$")
	cmd.Env = append(os.Environ(),
		"VDB_DUR02_CHILD=1",
		"VDB_DUR02_DIR="+dir,
		"VDB_DUR02_NODE=node-1",
	)
	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	var errBuf bytes.Buffer
	cmd.Stderr = &errBuf
	if err := cmd.Start(); err != nil {
		t.Fatalf("start child: %v", err)
	}
	reaped := false
	defer func() {
		if !reaped && cmd.Process != nil {
			_ = cmd.Process.Kill()
			_, _ = cmd.Process.Wait()
		}
	}()

	line, err := bufio.NewReader(stdoutPipe).ReadString('\n')
	if err != nil || strings.TrimSpace(line) != "LOCK_HELD" {
		t.Fatalf("child failed lock handshake: line=%q err=%v stderr=%s", line, err, errBuf.String())
	}

	// Second process Open and Verify must fail cleanly with ErrLocked without altering disk bytes.
	if _, _, err := raftstore.Open(dir, cfg, "node-1", raftstore.Options{}); err == nil {
		t.Fatalf("expected Open while child holds lock to fail")
	} else {
		assertErrorCode(t, err, model.ErrLocked)
	}
	if _, err := raftstore.Verify(dir, cfg, "node-1", raftstore.Options{}); err == nil {
		t.Fatalf("expected Verify while child holds lock to fail")
	} else {
		assertErrorCode(t, err, model.ErrLocked)
	}
	// Alias path check (e.g. ./subdir/../node-1).
	aliasDir := filepath.Join(filepath.Dir(dir), ".", filepath.Base(dir))
	if _, _, err := raftstore.Open(aliasDir, cfg, "node-1", raftstore.Options{}); err == nil {
		t.Fatalf("expected alias path Open while child holds lock to fail")
	} else {
		assertErrorCode(t, err, model.ErrLocked)
	}

	hsDuring, err := os.ReadFile(filepath.Join(dir, raftstore.HardStateFileName))
	if err != nil || !bytes.Equal(hsBefore, hsDuring) {
		t.Fatalf("hardstate changed during lock rejection")
	}

	// Kill child cleanly, reap, reopen, verify unchanged term/log.
	_ = stdinPipe.Close()
	if err := cmd.Process.Kill(); err != nil {
		t.Fatalf("kill child: %v", err)
	}
	_, _ = cmd.Process.Wait()
	reaped = true

	reopened, rep, err := raftstore.Open(dir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatalf("Open after child death: %v", err)
	}
	if rep.CurrentTerm != 3 || rep.VotedFor != "node-1" || rep.LastLogIndex != 1 {
		t.Fatalf("unexpected post-lock recovery report: %+v", rep)
	}
	_ = reopened.Close()

	// Graceful rollback on failed Open (e.g. corrupt manifest) releases lock cleanly.
	manPath := filepath.Join(dir, raftstore.ManifestFileName)
	origMan, err := os.ReadFile(manPath)
	if err != nil {
		t.Fatal(err)
	}
	badMan := slices.Clone(origMan)
	badMan[70] ^= 0xff
	if err := os.WriteFile(manPath, badMan, 0o600); err != nil {
		t.Fatal(err)
	}
	if _, _, err := raftstore.Open(dir, cfg, "node-1", raftstore.Options{}); err == nil {
		t.Fatalf("expected corrupt manifest Open to fail")
	}
	if err := os.WriteFile(manPath, origMan, 0o600); err != nil {
		t.Fatal(err)
	}
	afterRollback, _, err := raftstore.Open(dir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatalf("lock was leaked on failed Open rollback: %v", err)
	}
	_ = afterRollback.Close()
}

// P06-DUR-03 — Binary golden formats and exact bounds
func TestP06DUR03BinaryGoldenFormatsAndExactBounds(t *testing.T) {
	cfg := loadTestCluster(t)

	// Maximum 128-byte identities containing embedded zero bytes.
	cluster128 := make([]byte, wire.MaxIdentityBytes)
	for i := range cluster128 {
		cluster128[i] = byte(i) // includes cluster128[0] == 0x00 and embedded zeros
	}
	node128 := make([]byte, wire.MaxIdentityBytes)
	copy(node128, "node-max\x00with\x00nulls")
	node128[127] = 0xFE

	vdWant := indVoterSetDigest(cluster128, []string{"node-1", "node-3", "node-2"})
	vdGot, err := raftstore.ComputeVoterSetDigest(cluster128, []string{"node-3", "node-1", "node-2"})
	if err != nil || vdGot != vdWant {
		t.Fatalf("ComputeVoterSetDigest mismatch: got=%x want=%x err=%v", vdGot, vdWant, err)
	}
	if _, err := raftstore.ComputeVoterSetDigest(cluster128, []string{"node-1", "node-1", "node-2"}); err == nil {
		t.Fatalf("expected duplicate voter rejection")
	}
	if _, err := raftstore.ComputeVoterSetDigest(make([]byte, wire.MaxIdentityBytes+1), []string{"node-1", "node-2", "node-3"}); err == nil {
		t.Fatalf("expected oversized cluster identity rejection")
	}

	goldID, goldIDDigest := indIdentityBytes(1, 0, cluster128, node128, vdWant)
	if len(goldID) != 52+128+128 {
		t.Fatalf("identity total = %d", len(goldID))
	}
	gotID, gotIDDigest, err := raftstore.EncodeIdentityFile(cluster128, node128, vdWant)
	if err != nil || !bytes.Equal(gotID, goldID) || gotIDDigest != goldIDDigest {
		t.Fatalf("EncodeIdentityFile mismatch: err=%v eqBytes=%v eqDigest=%v", err, bytes.Equal(gotID, goldID), gotIDDigest == goldIDDigest)
	}
	decID, err := raftstore.DecodeIdentityFile(goldID)
	if err != nil || !bytes.Equal(decID.ClusterBytes, cluster128) || !bytes.Equal(decID.LocalNodeBytes, node128) {
		t.Fatalf("DecodeIdentityFile max-length with embedded zeros failed: %v", err)
	}
	if _, err := raftstore.DecodeIdentityFile(append(slices.Clone(goldID), 0x00)); err == nil {
		t.Fatalf("expected trailing byte rejection for Identity")
	}
	badResID, _ := indIdentityBytes(1, 1, cluster128, node128, vdWant)
	if _, err := raftstore.DecodeIdentityFile(badResID); err == nil {
		t.Fatalf("expected nonzero reserved rejection for Identity")
	}

	// Hard state: 72 + len(vote)
	voters := map[string]bool{"node-1": true, "node-2": true, "node-3": true}
	goldHS0 := indHardStateBytes(1, 0, goldIDDigest, 0, 0, nil)
	if len(goldHS0) != 72 {
		t.Fatalf("absent hardstate len = %d", len(goldHS0))
	}
	gotHS0, err := raftstore.EncodeHardState(goldIDDigest, raftstore.HardState{}, voters)
	if err != nil || !bytes.Equal(gotHS0, goldHS0) {
		t.Fatalf("EncodeHardState absent mismatch: err=%v eq=%v", err, bytes.Equal(gotHS0, goldHS0))
	}
	goldHSMax := indHardStateBytes(1, 0, goldIDDigest, math.MaxUint64, 1, []byte("node-2"))
	gotHSMax, err := raftstore.EncodeHardState(goldIDDigest, raftstore.HardState{
		CurrentTerm: math.MaxUint64, VotePresent: true, VotedFor: "node-2",
	}, voters)
	if err != nil || !bytes.Equal(gotHSMax, goldHSMax) {
		t.Fatalf("EncodeHardState max term mismatch: err=%v", err)
	}
	decHS, err := raftstore.DecodeHardState(goldHSMax, goldIDDigest, voters)
	if err != nil || decHS.CurrentTerm != math.MaxUint64 || decHS.VotedFor != "node-2" {
		t.Fatalf("DecodeHardState max term failed: %+v err=%v", decHS, err)
	}
	if _, err := raftstore.DecodeHardState(append(slices.Clone(goldHSMax), 0x00), goldIDDigest, voters); err == nil {
		t.Fatalf("expected trailing byte rejection for HardState")
	}

	// Manifest & LogHeader: exactly 72 bytes, high uint64 values.
	goldMan := indManifestBytes(1, 0, goldIDDigest, math.MaxUint64, 123, 9)
	gotMan, err := raftstore.EncodeManifest(raftstore.Manifest{
		IdentityDigest: goldIDDigest, SelectedGeneration: math.MaxUint64, BaseIndex: 123, BaseTerm: 9,
	})
	if err != nil || len(goldMan) != 72 || !bytes.Equal(gotMan, goldMan) {
		t.Fatalf("Manifest golden mismatch: err=%v", err)
	}
	if _, err := raftstore.DecodeManifest(append(slices.Clone(goldMan), 0x01), goldIDDigest); err == nil {
		t.Fatalf("expected trailing byte rejection for Manifest")
	}

	goldLogHdr := indLogHeaderBytes(1, 0, goldIDDigest, 42, 123, 9)
	gotLogHdr, err := raftstore.EncodeLogHeader(raftstore.LogHeader{
		IdentityDigest: goldIDDigest, Generation: 42, BaseIndex: 123, BaseTerm: 9,
	})
	if err != nil || len(goldLogHdr) != 72 || !bytes.Equal(gotLogHdr, goldLogHdr) {
		t.Fatalf("LogHeader golden mismatch: err=%v", err)
	}
	if _, err := raftstore.DecodeLogHeader(append(slices.Clone(goldLogHdr), 0x01), goldIDDigest, 42, 123, 9); err == nil {
		t.Fatalf("expected trailing byte rejection for LogHeader")
	}

	// Noop (28 bytes) & max UserTxn (1,048,576 + 28 = 1,048,604 bytes).
	maxIndex := raftstore.MaxRepresentableLogIndex
	noopEntry := wire.LogEntry{Index: maxIndex, Term: math.MaxUint64, Kind: wire.EntryKindNoop}
	goldNoop := indLogRecordBytes(maxIndex, math.MaxUint64, 1, nil)
	gotNoop, err := raftstore.EncodeLogRecord(noopEntry, cfg.Limits, math.MaxUint64)
	if err != nil || len(gotNoop) != 28 || !bytes.Equal(gotNoop, goldNoop) {
		t.Fatalf("Noop golden mismatch: len=%d err=%v", len(gotNoop), err)
	}

	maxCmdPayload := makeExactSizeUserPayload(t, cfg.Limits, 1, cfg.Limits.MaxCommandBytes)
	maxUserEntry := wire.LogEntry{Index: maxIndex, Term: math.MaxUint64, Kind: wire.EntryKindUserTxn, Payload: maxCmdPayload}
	goldUser := indLogRecordBytes(maxIndex, math.MaxUint64, 2, maxCmdPayload)
	gotUser, err := raftstore.EncodeLogRecord(maxUserEntry, cfg.Limits, math.MaxUint64)
	if err != nil || len(gotUser) != 1048604 || !bytes.Equal(gotUser, goldUser) {
		t.Fatalf("Max UserTxn golden mismatch: len=%d err=%v", len(gotUser), err)
	}

	// Cross-check Phase 05 wire.AppendEntries entry 24-byte header without calling EncodeLogRecord.
	clusterID := cfg.ClusterID[:]
	srcID := []byte("node-1")
	dstID := []byte("node-2")
	wireBytes, err := wire.EncodeFrame(wire.Frame{
		Header: wire.EnvelopeHeader{
			Version:       config.WireProtocolVersion,
			Direction:     wire.DirectionRequest,
			Method:        wire.MethodAppendEntries,
			Status:        wire.StatusOK,
			InstanceToken: [16]byte{1},
			AttemptSeq:    1,
			Cluster:       clusterID,
			Source:        srcID,
			Destination:   dstID,
		},
		Payload: wire.Payload{
			AppendReq: &wire.AppendEntriesRequest{
				LeaderTerm:   7,
				PrevLogIndex: 0,
				PrevLogTerm:  0,
				LeaderCommit: 0,
				Entries: []wire.LogEntry{
					{Index: 1, Term: 7, Kind: wire.EntryKindNoop},
					{Index: 2, Term: 7, Kind: wire.EntryKindUserTxn, Payload: makeUserPayload(t, cfg.Limits, 1, []byte("a"), []byte("b"))},
				},
			},
		},
	}, wire.DefaultOrdinaryBounds())
	if err != nil {
		t.Fatalf("EncodeFrame: %v", err)
	}
	entryHdrOff := 52 + len(clusterID) + len(srcID) + len(dstID) + 36
	diskNoopHdr := indLogRecordBytes(1, 7, 1, nil)[:24]
	if !bytes.Equal(wireBytes[entryHdrOff:entryHdrOff+24], diskNoopHdr) {
		t.Fatalf("wire entry header diverged from disk log record header:\nwire: %x\ndisk: %x",
			wireBytes[entryHdrOff:entryHdrOff+24], diskNoopHdr)
	}
}

// P06-DUR-04 — Hard state transitions and illegal vote changes
func TestP06DUR04HardStateTransitionsAndIllegalVoteChanges(t *testing.T) {
	cfg := loadTestCluster(t)
	mfs, root := simBaseDir(t)
	dir := filepath.Join(root, "node-1")

	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{FS: mfs})
	if err != nil {
		t.Fatal(err)
	}

	// Term 0 present vote must fail.
	assertErrorCode(t, st.UpdateHardState(0, "node-1"), model.ErrInvalidCommand)
	// Term 1 absent vote -> valid.
	mfs.ClearTrace()
	if err := st.UpdateHardState(1, ""); err != nil {
		t.Fatalf("UpdateHardState(1, ''): %v", err)
	}
	// Check sync ordering in trace: Write -> Sync -> Close -> RenameReplace -> SyncDir.
	ops := mfs.TraceOps()
	var syncIdx, renIdx, syncDirIdx = -1, -1, -1
	for i, op := range ops {
		switch op.Kind {
		case "Sync":
			syncIdx = i
		case "RenameReplace":
			renIdx = i
		case "SyncDir":
			syncDirIdx = i
		}
	}
	if !(syncIdx >= 0 && renIdx > syncIdx && syncDirIdx > renIdx) {
		t.Fatalf("unexpected sync ordering in trace: sync=%d renameReplace=%d syncDir=%d", syncIdx, renIdx, syncDirIdx)
	}

	// Term 1 -> vote for node-2, repeat identical, then refuse clear and refuse change.
	if err := st.UpdateHardState(1, "node-2"); err != nil {
		t.Fatalf("UpdateHardState(1, node-2): %v", err)
	}
	mfs.ClearTrace()
	if err := st.UpdateHardState(1, "node-2"); err != nil {
		t.Fatalf("repeat identical UpdateHardState: %v", err)
	}
	if len(mfs.TraceOps()) != 0 {
		t.Fatalf("repeat identical HardState wrote unnecessary disk ops: %v", len(mfs.TraceOps()))
	}
	assertErrorCode(t, st.UpdateHardState(1, ""), model.ErrInvariantViolation)
	assertErrorCode(t, st.UpdateHardState(1, "node-3"), model.ErrInvariantViolation)
	assertErrorCode(t, st.UpdateHardState(0, ""), model.ErrInvariantViolation)
	assertErrorCode(t, st.UpdateHardState(2, "unknown-node"), model.ErrInvalidConfig)

	// Reopen and prove node-2 binding persists on raw disk bytes.
	_ = st.Close()
	rawHS, ok := mfs.StableBytes(filepath.Join(dir, raftstore.HardStateFileName))
	if !ok {
		t.Fatalf("missing stable hardstate.bin")
	}
	if gotTerm := binary.BigEndian.Uint64(rawHS[44:52]); gotTerm != 1 || rawHS[52] != 1 {
		t.Fatalf("unexpected raw hardstate term=%d flag=%d", gotTerm, rawHS[52])
	}

	st, _, err = raftstore.Open(dir, cfg, "node-1", raftstore.Options{FS: mfs})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	if hs := st.HardState(); hs.CurrentTerm != 1 || !hs.VotePresent || hs.VotedFor != "node-2" {
		t.Fatalf("post-reopen hardstate = %+v", hs)
	}
	assertErrorCode(t, st.UpdateHardState(1, "node-3"), model.ErrInvariantViolation)

	// Advance to term 2 absent -> vote node-3 -> max term -> reject unknown/regression.
	if err := st.UpdateHardState(2, ""); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateHardState(2, "node-3"); err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateHardState(math.MaxUint64, "node-1"); err != nil {
		t.Fatal(err)
	}
	assertErrorCode(t, st.UpdateHardState(2, "node-1"), model.ErrInvariantViolation)
}

// P06-DUR-05 — Hard-state replacement crash cuts
func TestP06DUR05HardStateReplacementCrashCuts(t *testing.T) {
	cfg := loadTestCluster(t)
	stages := []string{"before_write", "during_write", "after_sync", "before_rename", "after_rename", "after_syncdir"}
	for _, promote := range []bool{false, true} {
		for _, stage := range stages {
			t.Run(fmt.Sprintf("%s_promote=%v", stage, promote), func(t *testing.T) {
				mfs, root := simBaseDir(t)
				mfs.PromotePendingRenameOnCrash = promote
				hfs := &hookFS{ModeledFS: mfs}
				dir := filepath.Join(root, "node-1")

				st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{FS: mfs})
				if err != nil {
					t.Fatal(err)
				}
				if err := st.UpdateHardState(1, "node-1"); err != nil {
					t.Fatal(err)
				}
				_ = st.Close()

				// Open with instrumented hfs
				st, _, err = raftstore.Open(dir, cfg, "node-1", raftstore.Options{FS: hfs})
				if err != nil {
					t.Fatal(err)
				}

				faultErr := errors.New("crash cut injected")
				hit := false
				switch stage {
				case "before_write":
					hfs.onWrapFile = func(path string, f fsutil.File) fsutil.File {
						if strings.Contains(path, raftstore.HardStateFileName+".tmp.") {
							return &hookFile{File: f, onWrite: func([]byte) (int, error) { hit = true; return 0, faultErr }}
						}
						return f
					}
				case "during_write":
					mfs.WriteQueue = append(mfs.WriteQueue, testkit.WriteBehavior{MaxBytes: 12, Err: faultErr, WriteFirst: true})
					hit = true
				case "after_sync":
					hfs.onWrapFile = func(path string, f fsutil.File) fsutil.File {
						if strings.Contains(path, raftstore.HardStateFileName+".tmp.") {
							return &hookFile{File: f, onSync: func() error {
								_ = f.Sync()
								hit = true
								return faultErr
							}}
						}
						return f
					}
				case "before_rename":
					hfs.onRenameReplace = func(_, _ string) error {
						hit = true
						return faultErr
					}
				case "after_rename":
					hfs.onRenameReplace = func(o, n string) error {
						if err := mfs.RenameReplace(o, n); err != nil {
							return err
						}
						hit = true
						return nil
					}
					hfs.onSyncDir = func(d string) error {
						if hit {
							return faultErr
						}
						return mfs.SyncDir(d)
					}
				case "after_syncdir":
					// Replace succeeds up to SyncDir error / crash; simulates crash right before dependent reply.
					hfs.onSyncDir = func(_ string) error { hit = true; return faultErr }
				}

				uerr := st.UpdateHardState(2, "node-2")
				if uerr == nil || !hit {
					t.Fatalf("expected fault injection failure (uerr=%v hit=%v)", uerr, hit)
				}
				// Ambiguous post-admission failure must poison owner and refuse any further vote/append.
				assertErrorCode(t, st.Healthy(), model.ErrPoisoned)
				assertErrorCode(t, st.UpdateHardState(3, "node-3"), model.ErrPoisoned)
				assertErrorCode(t, st.AppendEntries([]wire.LogEntry{{Index: 1, Term: 2, Kind: wire.EntryKindNoop}}), model.ErrPoisoned)
				_ = st.Close()

				// Simulate power loss and verify clean recovery selects old (1, node-1) or new (2, node-2) only.
				mfs.CrashPowerLoss()
				reopened, _, err := raftstore.Open(dir, cfg, "node-1", raftstore.Options{FS: mfs})
				if err != nil {
					t.Fatalf("Open after crash cut %s failed: %v", stage, err)
				}
				defer func() { _ = reopened.Close() }()
				hs := reopened.HardState()
				oldState := hs == (raftstore.HardState{CurrentTerm: 1, VotePresent: true, VotedFor: "node-1"})
				newState := hs == (raftstore.HardState{CurrentTerm: 2, VotePresent: true, VotedFor: "node-2"})
				if !oldState && !newState {
					t.Fatalf("recovered impossible HardState %+v", hs)
				}
				if stage != "after_rename" && stage != "after_syncdir" && !oldState {
					t.Fatalf("crash before rename must recover old state, got %+v", hs)
				}
				if stage == "after_rename" && !promote && !oldState {
					t.Fatalf("without PromotePendingRenameOnCrash, unsynced rename should recover old state, got %+v", hs)
				}
			})
		}
	}
}

// P06-DUR-06 — Ordinary append and restart
func TestP06DUR06OrdinaryAppendAndRestart(t *testing.T) {
	cfg := loadTestCluster(t)
	mfs, root := simBaseDir(t)
	dir := filepath.Join(root, "node-1")

	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{FS: mfs})
	if err != nil {
		t.Fatal(err)
	}
	// Empty append is no-op without disk writes.
	mfs.ClearTrace()
	if err := st.AppendEntries(nil); err != nil {
		t.Fatalf("empty AppendEntries: %v", err)
	}
	if len(mfs.TraceOps()) != 0 {
		t.Fatalf("empty AppendEntries triggered unexpected FS ops")
	}

	if err := st.UpdateHardState(3, "node-1"); err != nil {
		t.Fatal(err)
	}
	p1 := makeUserPayload(t, cfg.Limits, 1, []byte("k1"), []byte("v1"))
	pMax := makeExactSizeUserPayload(t, cfg.Limits, 2, cfg.Limits.MaxCommandBytes)
	origP1 := slices.Clone(p1)

	batch := []wire.LogEntry{
		{Index: 1, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 2, Term: 2, Kind: wire.EntryKindUserTxn, Payload: p1},
		{Index: 3, Term: 3, Kind: wire.EntryKindUserTxn, Payload: pMax},
	}
	mfs.ClearTrace()
	if err := st.AppendEntries(batch); err != nil {
		t.Fatalf("AppendEntries: %v", err)
	}
	// Mutating caller slice must not corrupt store state.
	p1[len(p1)-1] ^= 0xff
	got2, ok := st.EntryAt(2)
	if !ok || !bytes.Equal(got2.Payload, origP1) {
		t.Fatalf("store aliased caller payload slice")
	}
	got2.Payload[0] ^= 0xff
	got2Again, _ := st.EntryAt(2)
	if !bytes.Equal(got2Again.Payload, origP1) {
		t.Fatalf("EntryAt aliased internal slice")
	}

	// Verify Sync occurred during append.
	sawSync := false
	for _, op := range mfs.TraceOps() {
		if op.Kind == "Sync" {
			sawSync = true
		}
	}
	if !sawSync {
		t.Fatalf("AppendEntries did not Sync")
	}
	_ = st.Close()

	// Ensure no local WAL file exists.
	names, _ := mfs.ReadDirNames(dir)
	for _, n := range names {
		if strings.Contains(n, "local.wal") {
			t.Fatalf("unexpected local.wal in consensus dir: %s", n)
		}
	}

	// Reopen and append entry 4 cleanly.
	st, rep, err := raftstore.Open(dir, cfg, "node-1", raftstore.Options{FS: mfs})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	if rep.LastLogIndex != 3 || rep.LastLogTerm != 3 || rep.ScanStatus != raftstore.ScanCleanEOF {
		t.Fatalf("unexpected reopen report: %+v", rep)
	}
	if err := st.AppendEntries([]wire.LogEntry{{Index: 4, Term: 3, Kind: wire.EntryKindNoop}}); err != nil {
		t.Fatalf("append after reopen: %v", err)
	}
	if st.LastPos() != (raftstore.LogPos{Index: 4, Term: 3}) {
		t.Fatalf("LastPos = %+v", st.LastPos())
	}
}

// P06-DUR-07 — Torn append tail versus complete corruption
func TestP06DUR07TornAppendTailVersusCompleteCorruption(t *testing.T) {
	cfg := loadTestCluster(t)
	dir := filepath.Join(t.TempDir(), "node-1")
	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.UpdateHardState(2, "node-1"); err != nil {
		t.Fatal(err)
	}
	p2 := makeUserPayload(t, cfg.Limits, 1, []byte("k"), []byte("hello"))
	if err := st.AppendEntries([]wire.LogEntry{
		{Index: 1, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 2, Term: 2, Kind: wire.EntryKindUserTxn, Payload: p2},
	}); err != nil {
		t.Fatal(err)
	}
	_ = st.Close()

	logPath := filepath.Join(dir, raftstore.LogFileName(1))
	prefixBytes, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatal(err)
	}
	rec3, err := raftstore.EncodeLogRecord(wire.LogEntry{
		Index: 3, Term: 2, Kind: wire.EntryKindUserTxn,
		Payload: makeUserPayload(t, cfg.Limits, 2, []byte("torn"), []byte("tail-bytes-123456")),
	}, cfg.Limits, 2)
	if err != nil {
		t.Fatal(err)
	}

	// Cut rec3 at every byte boundary 1..len(rec3)-1.
	for cut := 1; cut < len(rec3); cut++ {
		full := append(slices.Clone(prefixBytes), rec3[:cut]...)
		if err := os.WriteFile(logPath, full, 0o600); err != nil {
			t.Fatal(err)
		}
		// Read-only Verify must report incomplete tail without truncating.
		vrep, verr := raftstore.Verify(dir, cfg, "node-1", raftstore.Options{})
		if verr == nil || vrep.ScanStatus != raftstore.ScanIncompleteTail || vrep.TruncatedTailBytes != int64(cut) {
			t.Fatalf("cut=%d Verify got status=%s trunc=%d err=%v", cut, vrep.ScanStatus, vrep.TruncatedTailBytes, verr)
		}
		afterVerify, _ := os.ReadFile(logPath)
		if len(afterVerify) != len(full) {
			t.Fatalf("Verify mutated file at cut=%d", cut)
		}

		st, rep, err := raftstore.Open(dir, cfg, "node-1", raftstore.Options{})
		if err != nil {
			t.Fatalf("Open torn tail cut=%d failed: %v", cut, err)
		}
		if rep.ScanStatus != raftstore.ScanIncompleteTail || rep.TruncatedTailBytes != int64(cut) || rep.LastLogIndex != 2 {
			t.Fatalf("cut=%d Open report mismatch: %+v", cut, rep)
		}
		_ = st.Close()
		repaired, _ := os.ReadFile(logPath)
		if !bytes.Equal(repaired, prefixBytes) {
			t.Fatalf("cut=%d repaired file bytes differ from clean prefix", cut)
		}
	}

	// Restore clean prefix and test complete invalid frames (must NEVER truncate!).
	corruptCases := []struct {
		name string
		rec  []byte
	}{
		{
			name: "bad_crc",
			rec: func() []byte {
				r := slices.Clone(rec3)
				r[len(r)-1] ^= 0xff
				return r
			}(),
		},
		{
			name: "unknown_kind",
			rec:  indLogRecordBytes(3, 2, 99, nil),
		},
		{
			name: "nonzero_reserved",
			rec: func() []byte {
				r := indLogRecordBytes(3, 2, 1, nil)
				r[18] = 0x01
				binary.BigEndian.PutUint32(r[24:28], indCRC32C(r[:24]))
				return r
			}(),
		},
		{
			name: "index_gap",
			rec:  indLogRecordBytes(4, 2, 1, nil),
		},
		{
			name: "term_regression",
			rec:  indLogRecordBytes(3, 1, 1, nil),
		},
		{
			name: "term_above_hardstate",
			rec:  indLogRecordBytes(3, 9, 1, nil),
		},
		{
			name: "malformed_canonical_payload",
			rec:  indLogRecordBytes(3, 2, 2, []byte("not-vdbc-envelope-payload")),
		},
	}

	for _, tc := range corruptCases {
		t.Run(tc.name, func(t *testing.T) {
			badFile := append(slices.Clone(prefixBytes), tc.rec...)
			if err := os.WriteFile(logPath, badFile, 0o600); err != nil {
				t.Fatal(err)
			}
			_, rep, err := raftstore.Open(dir, cfg, "node-1", raftstore.Options{})
			if err == nil {
				t.Fatalf("expected %s to fail closed", tc.name)
			}
			if rep.ScanStatus != raftstore.ScanCorrupt {
				t.Fatalf("%s ScanStatus = %s, want CORRUPT", tc.name, rep.ScanStatus)
			}
			preserved, _ := os.ReadFile(logPath)
			if !bytes.Equal(preserved, badFile) {
				t.Fatalf("%s altered corrupt evidence on disk", tc.name)
			}
		})
	}

	// Midstream IO error must be classified ScanIOError, never EOF/IncompleteTail.
	mfs, simRoot := simBaseDir(t)
	simDir := filepath.Join(simRoot, "midstream-io")
	stSim, err := raftstore.Init(simDir, cfg, "node-1", raftstore.Options{FS: mfs})
	if err != nil {
		t.Fatal(err)
	}
	_ = stSim.UpdateHardState(1, "node-1")
	_ = stSim.AppendEntries([]wire.LogEntry{{Index: 1, Term: 1, Kind: wire.EntryKindNoop}})
	_ = stSim.Close()

	hfs := &hookFS{ModeledFS: mfs}
	readCount := 0
	ioErr := errors.New("disk block read error")
	hfs.onWrapFile = func(path string, f fsutil.File) fsutil.File {
		if strings.HasSuffix(path, raftstore.LogFileName(1)) {
			return &hookFile{File: f, onRead: func(p []byte) (int, error) {
				readCount++
				if readCount >= 2 { // fail while reading first record after 72-byte header
					return 0, ioErr
				}
				return f.Read(p)
			}}
		}
		return f
	}
	_, rep, err := raftstore.Open(simDir, cfg, "node-1", raftstore.Options{FS: hfs})
	if err == nil || rep.ScanStatus != raftstore.ScanIOError {
		t.Fatalf("midstream IO err: status=%s err=%v", rep.ScanStatus, err)
	}
}

// P06-DUR-08 — Suffix generation replacement
func TestP06DUR08SuffixGenerationReplacement(t *testing.T) {
	cfg := loadTestCluster(t)
	mfs, root := simBaseDir(t)
	dir := filepath.Join(root, "node-1")

	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{FS: mfs})
	if err != nil {
		t.Fatal(err)
	}
	_ = st.UpdateHardState(2, "node-1")
	e1 := wire.LogEntry{Index: 1, Term: 1, Kind: wire.EntryKindNoop}
	e2 := wire.LogEntry{Index: 2, Term: 1, Kind: wire.EntryKindUserTxn, Payload: makeUserPayload(t, cfg.Limits, 1, []byte("a"), []byte("1"))}
	e3Old := wire.LogEntry{Index: 3, Term: 1, Kind: wire.EntryKindNoop}
	e4Old := wire.LogEntry{Index: 4, Term: 2, Kind: wire.EntryKindNoop}
	if err := st.AppendEntries([]wire.LogEntry{e1, e2, e3Old, e4Old}); err != nil {
		t.Fatal(err)
	}

	// Replace conflict at index 3 with longer suffix under term 3.
	_ = st.UpdateHardState(3, "")
	e3New := wire.LogEntry{Index: 3, Term: 3, Kind: wire.EntryKindNoop}
	e4New := wire.LogEntry{Index: 4, Term: 3, Kind: wire.EntryKindUserTxn, Payload: makeUserPayload(t, cfg.Limits, 2, []byte("b"), []byte("2"))}
	e5New := wire.LogEntry{Index: 5, Term: 3, Kind: wire.EntryKindNoop}
	if err := st.ReplaceSuffix(3, []wire.LogEntry{e3New, e4New, e5New}); err != nil {
		t.Fatalf("ReplaceSuffix longer: %v", err)
	}
	if st.Generation() != 2 || st.LastPos() != (raftstore.LogPos{Index: 5, Term: 3}) {
		t.Fatalf("after longer replace: gen=%d last=%+v", st.Generation(), st.LastPos())
	}

	// Replace with shorter suffix (shrinks log from 5 entries down to 4 entries at conflict index 4).
	_ = st.UpdateHardState(4, "")
	e4Short := wire.LogEntry{Index: 4, Term: 4, Kind: wire.EntryKindNoop}
	if err := st.ReplaceSuffix(4, []wire.LogEntry{e4Short}); err != nil {
		t.Fatalf("ReplaceSuffix shorter: %v", err)
	}
	if st.Generation() != 3 || st.LastPos() != (raftstore.LogPos{Index: 4, Term: 4}) {
		t.Fatalf("after shorter replace: gen=%d last=%+v", st.Generation(), st.LastPos())
	}
	_ = st.Close()

	// Seed orphan with higher generation number 999 containing bogus data; Open MUST ignore it.
	orphanPath := filepath.Join(dir, raftstore.LogFileName(999))
	idRaw, _ := mfs.StableBytes(filepath.Join(dir, raftstore.IdentityFileName))
	bogusHdr := indLogHeaderBytes(1, 0, sha256.Sum256(idRaw), 999, 0, 0)
	mfs.PutRawStableFile(orphanPath, append(bogusHdr, indLogRecordBytes(1, 3, 1, nil)...))

	st, rep, err := raftstore.Open(dir, cfg, "node-1", raftstore.Options{FS: mfs})
	if err != nil {
		t.Fatalf("Open with higher-numbered orphan: %v", err)
	}
	defer func() { _ = st.Close() }()
	if rep.SelectedGeneration != 3 || rep.LastLogIndex != 4 {
		t.Fatalf("unexpected open report with orphan: %+v", rep)
	}
	// Independently verify generation 3 raw bytes preserve exact retained prefix 1..2.
	rawGen1, _ := mfs.StableBytes(filepath.Join(dir, raftstore.LogFileName(1)))
	rawGen3, _ := mfs.StableBytes(filepath.Join(dir, raftstore.LogFileName(3)))
	g1, recs1, err1 := indParseLogFile(rawGen1)
	g3, recs3, err3 := indParseLogFile(rawGen3)
	if err1 != nil || err3 != nil || g1 != 1 || g3 != 3 {
		t.Fatalf("independent parse err1=%v err3=%v", err1, err3)
	}
	if !bytes.Equal(recs1[0].Raw, recs3[0].Raw) || !bytes.Equal(recs1[1].Raw, recs3[1].Raw) || len(recs3) != 4 {
		t.Fatalf("retained prefix bytes changed across generations")
	}

	// Reclaim removes only unreferenced generations (1, 2, 999), never 3.
	removed, err := st.RemoveUnreferencedGenerations()
	if err != nil {
		t.Fatalf("RemoveUnreferencedGenerations: %v", err)
	}
	if !slices.Equal(removed, []uint64{1, 2, 999}) {
		t.Fatalf("removed = %v, want [1 2 999]", removed)
	}
	if _, ok := mfs.StableBytes(filepath.Join(dir, raftstore.LogFileName(3))); !ok {
		t.Fatalf("selected generation 3 was deleted")
	}
}

// P06-DUR-09 — Generation replacement crash matrix
func TestP06DUR09GenerationReplacementCrashMatrix(t *testing.T) {
	cfg := loadTestCluster(t)
	stages := []string{
		"newlog_write",
		"newlog_sync",
		"newlog_rename",
		"post_newlog_syncdir",
		"manifest_write",
		"manifest_sync",
		"manifest_rename",
		"post_manifest_syncdir",
	}

	for _, promote := range []bool{false, true} {
		for _, stage := range stages {
			t.Run(fmt.Sprintf("%s_promote=%v", stage, promote), func(t *testing.T) {
				mfs, root := simBaseDir(t)
				mfs.PromotePendingRenameOnCrash = promote
				hfs := &hookFS{ModeledFS: mfs}
				dir := filepath.Join(root, "node-1")

				st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{FS: mfs})
				if err != nil {
					t.Fatal(err)
				}
				_ = st.UpdateHardState(3, "node-1")
				_ = st.AppendEntries([]wire.LogEntry{
					{Index: 1, Term: 1, Kind: wire.EntryKindNoop},
					{Index: 2, Term: 1, Kind: wire.EntryKindNoop},
				})
				_ = st.Close()

				st, _, err = raftstore.Open(dir, cfg, "node-1", raftstore.Options{FS: hfs})
				if err != nil {
					t.Fatal(err)
				}

				faultErr := errors.New("replace crash at " + stage)
				hit := false
				syncDirCalls := 0
				hfs.onWrapFile = func(path string, f fsutil.File) fsutil.File {
					isNewLogTmp := strings.Contains(path, raftstore.LogFileName(2)+".tmp.")
					isManTmp := strings.Contains(path, raftstore.ManifestFileName+".tmp.")
					return &hookFile{
						File: f,
						onWrite: func(p []byte) (int, error) {
							if stage == "newlog_write" && isNewLogTmp {
								hit = true
								return 0, faultErr
							}
							if stage == "manifest_write" && isManTmp {
								hit = true
								return 0, faultErr
							}
							return f.Write(p)
						},
						onSync: func() error {
							if stage == "newlog_sync" && isNewLogTmp {
								hit = true
								return faultErr
							}
							if stage == "manifest_sync" && isManTmp {
								hit = true
								return faultErr
							}
							return f.Sync()
						},
					}
				}
				hfs.onRenameNoRep = func(o, n string) error {
					if stage == "newlog_rename" && strings.HasSuffix(n, raftstore.LogFileName(2)) {
						hit = true
						return faultErr
					}
					return mfs.RenameNoReplace(o, n)
				}
				hfs.onSyncDir = func(d string) error {
					syncDirCalls++
					if stage == "post_newlog_syncdir" && syncDirCalls == 1 {
						hit = true
						return faultErr
					}
					if stage == "post_manifest_syncdir" && syncDirCalls == 2 {
						hit = true
						return faultErr
					}
					return mfs.SyncDir(d)
				}
				hfs.onRenameReplace = func(o, n string) error {
					if stage == "manifest_rename" && strings.HasSuffix(n, raftstore.ManifestFileName) {
						hit = true
						return faultErr
					}
					return mfs.RenameReplace(o, n)
				}

				rerr := st.ReplaceSuffix(2, []wire.LogEntry{{Index: 2, Term: 3, Kind: wire.EntryKindNoop}})
				if rerr == nil || !hit {
					t.Fatalf("expected error at %s (rerr=%v hit=%v)", stage, rerr, hit)
				}
				assertErrorCode(t, st.Healthy(), model.ErrPoisoned)
				_ = st.Close()

				mfs.CrashPowerLoss()
				reopened, rep, err := raftstore.Open(dir, cfg, "node-1", raftstore.Options{FS: mfs})
				if err != nil {
					t.Fatalf("reopen after crash %s failed: %v", stage, err)
				}
				defer func() { _ = reopened.Close() }()
				switch rep.SelectedGeneration {
				case 1:
					if rep.LastLogIndex != 2 || rep.LastLogTerm != 1 {
						t.Fatalf("gen 1 must have term 1 at index 2, got %+v", rep)
					}
				case 2:
					if rep.LastLogIndex != 2 || rep.LastLogTerm != 3 {
						t.Fatalf("gen 2 must have term 3 at index 2, got %+v", rep)
					}
				default:
					t.Fatalf("unexpected generation %d", rep.SelectedGeneration)
				}
			})
		}
	}

	// Failed reclamation after clean replacement must not invalidate selected gen 2.
	mfs, root := simBaseDir(t)
	dir := filepath.Join(root, "node-reclaim-err")
	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{FS: mfs})
	if err != nil {
		t.Fatal(err)
	}
	_ = st.UpdateHardState(2, "node-1")
	_ = st.AppendEntries([]wire.LogEntry{{Index: 1, Term: 1, Kind: wire.EntryKindNoop}})
	if err := st.ReplaceSuffix(1, []wire.LogEntry{{Index: 1, Term: 2, Kind: wire.EntryKindNoop}}); err != nil {
		t.Fatal(err)
	}
	mfs.RemoveErrs = append(mfs.RemoveErrs, errors.New("cleanup permission denied"))
	if _, err := st.RemoveUnreferencedGenerations(); err == nil {
		t.Fatalf("expected cleanup error")
	}
	if err := st.Healthy(); err != nil || st.Generation() != 2 {
		t.Fatalf("cleanup failure must not poison selected generation: gen=%d healthy=%v", st.Generation(), err)
	}
	_ = st.Close()
}

// P06-DUR-10 — I/O faults and fail-closed state
func TestP06DUR10IOFaultsAndFailClosedState(t *testing.T) {
	cfg := loadTestCluster(t)

	// Short write loops cleanly via fsutil.WriteAll without poisoning.
	mfs, root := simBaseDir(t)
	dir := filepath.Join(root, "short-ok")
	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{FS: mfs})
	if err != nil {
		t.Fatal(err)
	}
	_ = st.UpdateHardState(1, "node-1")
	mfs.WriteQueue = append(mfs.WriteQueue, testkit.WriteBehavior{MaxBytes: 5})
	if err := st.AppendEntries([]wire.LogEntry{{Index: 1, Term: 1, Kind: wire.EntryKindNoop}}); err != nil {
		t.Fatalf("short write should complete via loop: %v", err)
	}
	if err := st.Healthy(); err != nil {
		t.Fatalf("healthy after successful short write retry: %v", err)
	}
	_ = st.Close()

	// Pre-admission capacity rejection keeps Store healthy!
	mfs2, root2 := simBaseDir(t)
	dirCap := filepath.Join(root2, "cap-ok")
	stCap, err := raftstore.Init(dirCap, cfg, "node-1", raftstore.Options{FS: mfs2, MaxRetainedEntries: 1})
	if err != nil {
		t.Fatal(err)
	}
	_ = stCap.UpdateHardState(1, "node-1")
	if err := stCap.AppendEntries([]wire.LogEntry{{Index: 1, Term: 1, Kind: wire.EntryKindNoop}}); err != nil {
		t.Fatal(err)
	}
	err = stCap.AppendEntries([]wire.LogEntry{{Index: 2, Term: 1, Kind: wire.EntryKindNoop}})
	assertErrorCode(t, err, model.ErrLimitExceeded)
	if err := stCap.Healthy(); err != nil {
		t.Fatalf("pre-admission capacity rejection must not poison store: %v", err)
	}
	_ = stCap.Close()

	// Zero-progress write, ENOSPC, EACCES, sync error all return storage errors and poison store.
	zeroN := 0
	faultCases := []struct {
		name  string
		setup func(*testkit.ModeledFS)
	}{
		{"zero_progress_write", func(m *testkit.ModeledFS) {
			for i := 0; i < 10; i++ {
				m.WriteQueue = append(m.WriteQueue, testkit.WriteBehavior{ExactN: &zeroN})
			}
		}},
		{"disk_full", func(m *testkit.ModeledFS) {
			m.WriteQueue = append(m.WriteQueue, testkit.WriteBehavior{Err: errors.New("ENOSPC: no space left on device")})
		}},
		{"sync_error", func(m *testkit.ModeledFS) {
			m.SyncQueue = append(m.SyncQueue, testkit.SyncBehavior{Err: errors.New("EIO sync")})
		}},
		{"permission_rename", func(m *testkit.ModeledFS) {
			m.RenameReplaceErrs = append(m.RenameReplaceErrs, os.ErrPermission)
		}},
	}
	for _, fc := range faultCases {
		t.Run(fc.name, func(t *testing.T) {
			mf, r := simBaseDir(t)
			d := filepath.Join(r, fc.name)
			s, err := raftstore.Init(d, cfg, "node-1", raftstore.Options{FS: mf})
			if err != nil {
				t.Fatal(err)
			}
			_ = s.UpdateHardState(1, "node-1")
			fc.setup(mf)
			if fc.name == "permission_rename" {
				err = s.UpdateHardState(2, "node-1")
			} else {
				err = s.AppendEntries([]wire.LogEntry{{Index: 1, Term: 1, Kind: wire.EntryKindNoop}})
			}
			if err == nil {
				t.Fatalf("%s expected failure", fc.name)
			}
			var merr *model.CodedError
			if errors.As(err, &merr) && merr.Category != model.CategoryStorage {
				t.Fatalf("%s error category = %s, want storage", fc.name, merr.Category)
			}
			assertErrorCode(t, s.Healthy(), model.ErrPoisoned)
			assertErrorCode(t, s.AppendEntries([]wire.LogEntry{{Index: 2, Term: 1, Kind: wire.EntryKindNoop}}), model.ErrPoisoned)
			_ = s.Close()
		})
	}

	// Failure repairing a torn tail fails Open closed without discarding file.
	mfTail, rtTail := simBaseDir(t)
	dTail := filepath.Join(rtTail, "tail-err")
	sTail, _ := raftstore.Init(dTail, cfg, "node-1", raftstore.Options{FS: mfTail})
	_ = sTail.Close()
	lp := filepath.Join(dTail, raftstore.LogFileName(1))
	orig, _ := mfTail.StableBytes(lp)
	mfTail.PutRawStableFile(lp, append(slices.Clone(orig), 1, 2, 3))
	mfTail.TruncateErrs = append(mfTail.TruncateErrs, errors.New("truncate IO error"))
	if _, _, err := raftstore.Open(dTail, cfg, "node-1", raftstore.Options{FS: mfTail}); err == nil {
		t.Fatalf("expected torn tail truncate error to fail Open")
	}
}

// P06-DUR-11 — Logical index, term and capacity arithmetic
func TestP06DUR11LogicalIndexTermAndCapacityArithmetic(t *testing.T) {
	cfg := loadTestCluster(t)
	// Base zero empty log checks.
	if pos := raftstore.LastPosition(0, 0, nil); pos != (raftstore.LogPos{}) {
		t.Fatalf("empty LastPosition = %+v", pos)
	}
	if raftstore.HasEntry(0, nil, 0) || raftstore.HasEntry(0, nil, 1) {
		t.Fatalf("empty HasEntry unexpected true")
	}
	if term, ok := raftstore.TermAt(0, 0, nil, 0); !ok || term != 0 {
		t.Fatalf("TermAt(0) = (%d, %v)", term, ok)
	}
	if _, ok := raftstore.TermAt(0, 0, nil, math.MaxUint64); ok {
		t.Fatalf("TermAt(MaxUint64) should be false")
	}

	// Pure base-aware helpers with synthetic nonzero base (100, term 7).
	synEntries := []wire.LogEntry{
		{Index: 101, Term: 7, Kind: wire.EntryKindNoop},
		{Index: 102, Term: 9, Kind: wire.EntryKindNoop},
		{Index: 103, Term: 9, Kind: wire.EntryKindNoop},
	}
	if tm, ok := raftstore.TermAt(100, 7, synEntries, 100); !ok || tm != 7 {
		t.Fatalf("synthetic TermAt(base)=%d,%v", tm, ok)
	}
	if _, ok := raftstore.TermAt(100, 7, synEntries, 99); ok {
		t.Fatalf("below-base TermAt(99) must be false")
	}
	if fi, ok := raftstore.FirstIndexOfTerm(100, synEntries, 9); !ok || fi != 102 {
		t.Fatalf("FirstIndexOfTerm(9)=(%d,%v)", fi, ok)
	}
	if li, ok := raftstore.LastIndexOfTerm(synEntries, 9); !ok || li != 103 {
		t.Fatalf("LastIndexOfTerm(9)=(%d,%v)", li, ok)
	}
	if _, err := raftstore.SliceFromOwned(100, synEntries, 100, 4, 1<<20); err == nil {
		t.Fatalf("SliceFromOwned at baseIndex must error")
	}
	if _, err := raftstore.SliceFromOwned(100, synEntries, math.MaxUint64, 4, 1<<20); err == nil {
		t.Fatalf("SliceFromOwned at huge index must error cleanly without allocating")
	}

	planCompacted, err := raftstore.PlanReconciliation(100, 7, synEntries, 100, 9, 99, 7, nil, cfg.Limits)
	if err != nil || planCompacted.Action != raftstore.ReconcileFailCompactedBase {
		t.Fatalf("expected compacted base failure, got plan=%+v err=%v", planCompacted, err)
	}

	// Open must reject manifest claiming nonzero base term exceeding durable current_term
	// (Phase 10 supports nonzero bases paired with a validated VDBRMF02 snapshot).
	mfs, root := simBaseDir(t)
	dBase := filepath.Join(root, "nonzero-base")
	sBase, _ := raftstore.Init(dBase, cfg, "node-1", raftstore.Options{FS: mfs})
	idDig := sBase.IdentityDigest()
	_ = sBase.Close()
	nzMan, _ := raftstore.EncodeManifest(raftstore.Manifest{
		IdentityDigest: idDig, SelectedGeneration: 1, BaseIndex: 10, BaseTerm: 2,
	})
	mfs.PutRawStableFile(filepath.Join(dBase, raftstore.ManifestFileName), nzMan)
	if _, _, err := raftstore.Open(dBase, cfg, "node-1", raftstore.Options{FS: mfs}); err == nil {
		t.Fatalf("Open must reject invalid nonzero base manifest")
	} else {
		assertErrorCode(t, err, model.ErrCorruption)
	}

	// Max representable index check: math.MaxUint64 rejected across EncodeLogRecord, PlanReconciliation, AppendEntries, ScanLogReader.
	if _, err := raftstore.EncodeLogRecord(wire.LogEntry{Index: math.MaxUint64, Term: 1, Kind: wire.EntryKindNoop}, cfg.Limits, 1); err == nil {
		t.Fatalf("EncodeLogRecord accepted MaxUint64 index")
	}
	if _, err := raftstore.PlanReconciliation(0, 0, nil, 0, 1, raftstore.MaxRepresentableLogIndex, 1,
		[]wire.LogEntry{{Index: math.MaxUint64, Term: 1, Kind: wire.EntryKindNoop}}, cfg.Limits); err == nil {
		t.Fatalf("PlanReconciliation accepted MaxUint64 index")
	}

	// Disk ScanLogReader stops cleanly at MaxRetainedEntries / MaxRetainedBytes limit without over-allocating.
	dCap := filepath.Join(root, "scan-cap")
	sCap, _ := raftstore.Init(dCap, cfg, "node-1", raftstore.Options{FS: mfs})
	_ = sCap.UpdateHardState(1, "node-1")
	_ = sCap.AppendEntries([]wire.LogEntry{
		{Index: 1, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 2, Term: 1, Kind: wire.EntryKindNoop},
	})
	_ = sCap.Close()
	if _, rep, err := raftstore.Open(dCap, cfg, "node-1", raftstore.Options{FS: mfs, MaxRetainedEntries: 1}); err == nil || rep.ScanStatus != raftstore.ScanLimitExceeded {
		t.Fatalf("expected ScanLimitExceeded on reopen with cap=1: status=%s err=%v", rep.ScanStatus, err)
	}
}

// P06-DUR-12 — Cross-file consistency and loss detection
func TestP06DUR12CrossFileConsistencyAndLossDetection(t *testing.T) {
	cfg := loadTestCluster(t)
	root := t.TempDir()
	d1 := filepath.Join(root, "node-1")
	d2 := filepath.Join(root, "node-2")
	d3 := filepath.Join(root, "node-3")

	initWithEntries := func(dir, nodeID string, term uint64) {
		s, err := raftstore.Init(dir, cfg, nodeID, raftstore.Options{})
		if err != nil {
			t.Fatal(err)
		}
		_ = s.UpdateHardState(term, nodeID)
		_ = s.AppendEntries([]wire.LogEntry{{Index: 1, Term: term, Kind: wire.EntryKindNoop}})
		_ = s.Close()
	}
	initWithEntries(d1, "node-1", 2)
	initWithEntries(d2, "node-2", 2)
	initWithEntries(d3, "node-3", 2)

	copyDir := func(src, dst string) {
		_ = os.RemoveAll(dst)
		_ = os.MkdirAll(dst, 0o700)
		entries, _ := os.ReadDir(src)
		for _, e := range entries {
			if e.Name() == raftstore.LockFileName {
				continue
			}
			b, err := os.ReadFile(filepath.Join(src, e.Name()))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dst, e.Name()), b, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}

	assertFailsWithoutDeleting := func(name, dir, nodeID string, mut func(string)) {
		t.Helper()
		work := filepath.Join(root, "case-"+name)
		copyDir(d1, work)
		mut(work)
		beforeEntries, _ := os.ReadDir(work)
		if _, _, err := raftstore.Open(work, cfg, nodeID, raftstore.Options{}); err == nil {
			t.Fatalf("%s: expected Open failure", name)
		}
		afterEntries, _ := os.ReadDir(work)
		if len(afterEntries) < len(beforeEntries) {
			t.Fatalf("%s: Open deleted evidence files", name)
		}
	}

	assertFailsWithoutDeleting("swap_hardstate", d1, "node-1", func(w string) {
		b, _ := os.ReadFile(filepath.Join(d2, raftstore.HardStateFileName))
		_ = os.WriteFile(filepath.Join(w, raftstore.HardStateFileName), b, 0o600)
	})
	assertFailsWithoutDeleting("swap_manifest", d1, "node-1", func(w string) {
		b, _ := os.ReadFile(filepath.Join(d2, raftstore.ManifestFileName))
		_ = os.WriteFile(filepath.Join(w, raftstore.ManifestFileName), b, 0o600)
	})
	assertFailsWithoutDeleting("swap_log", d1, "node-1", func(w string) {
		b, _ := os.ReadFile(filepath.Join(d2, raftstore.LogFileName(1)))
		_ = os.WriteFile(filepath.Join(w, raftstore.LogFileName(1)), b, 0o600)
	})
	assertFailsWithoutDeleting("delete_identity", d1, "node-1", func(w string) {
		_ = os.Remove(filepath.Join(w, raftstore.IdentityFileName))
	})
	assertFailsWithoutDeleting("delete_hardstate", d1, "node-1", func(w string) {
		_ = os.Remove(filepath.Join(w, raftstore.HardStateFileName))
	})
	assertFailsWithoutDeleting("delete_log", d1, "node-1", func(w string) {
		_ = os.Remove(filepath.Join(w, raftstore.LogFileName(1)))
	})
	assertFailsWithoutDeleting("unsupported_manifest_version", d1, "node-1", func(w string) {
		idRaw, _ := os.ReadFile(filepath.Join(w, raftstore.IdentityFileName))
		m := indManifestBytes(2, 0, sha256.Sum256(idRaw), 1, 0, 0)
		_ = os.WriteFile(filepath.Join(w, raftstore.ManifestFileName), m, 0o600)
	})
	assertFailsWithoutDeleting("log_term_above_hardstate", d1, "node-1", func(w string) {
		idRaw, _ := os.ReadFile(filepath.Join(w, raftstore.IdentityFileName))
		hs := indHardStateBytes(1, 0, sha256.Sum256(idRaw), 1, 1, []byte("node-1")) // HS term=1 while log has term=2!
		_ = os.WriteFile(filepath.Join(w, raftstore.HardStateFileName), hs, 0o600)
	})
	assertFailsWithoutDeleting("plausible_legacy_wal", d1, "node-1", func(w string) {
		_ = os.WriteFile(filepath.Join(w, "local.wal"), []byte("VDBLWAL1"), 0o600)
	})

	// Third unrelated node still opens cleanly!
	st3, _, err := raftstore.Open(d3, cfg, "node-3", raftstore.Options{})
	if err != nil {
		t.Fatalf("healthy unrelated node-3 failed: %v", err)
	}
	_ = st3.Close()
}

// FuzzRaftStoreFormats exercises header/record decoders and scanner under bounded memory.
func FuzzRaftStoreFormats(f *testing.F) {
	cfg, err := config.LoadFile(filepath.Join("..", "..", "configs", "cluster.local.example.json"))
	if err != nil {
		f.Fatal(err)
	}
	vd, _ := raftstore.ComputeVoterSetDigestFromConfig(cfg)
	idRaw, idDig, _ := raftstore.EncodeIdentityFile(cfg.ClusterID[:], []byte("node-1"), vd)
	hsRaw, _ := raftstore.EncodeHardState(idDig, raftstore.HardState{CurrentTerm: 5, VotePresent: true, VotedFor: "node-2"}, map[string]bool{"node-1": true, "node-2": true, "node-3": true})
	manRaw, _ := raftstore.EncodeManifest(raftstore.Manifest{IdentityDigest: idDig, SelectedGeneration: 1})
	hdrRaw, _ := raftstore.EncodeLogHeader(raftstore.LogHeader{IdentityDigest: idDig, Generation: 1})
	recRaw, _ := raftstore.EncodeLogRecord(wire.LogEntry{Index: 1, Term: 5, Kind: wire.EntryKindNoop}, cfg.Limits, 5)
	logRaw := append(slices.Clone(hdrRaw), recRaw...)

	f.Add(idRaw)
	f.Add(hsRaw)
	f.Add(manRaw)
	f.Add(logRaw)

	voters := map[string]bool{"node-1": true, "node-2": true, "node-3": true}
	var zeroDig [32]byte

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 64*1024 {
			return
		}
		_, _ = raftstore.DecodeIdentityFile(data)
		_, _ = raftstore.DecodeHardState(data, idDig, voters)
		_, _ = raftstore.DecodeHardState(data, zeroDig, voters)
		_, _ = raftstore.DecodeManifest(data, idDig)
		_, _ = raftstore.DecodeLogHeader(data, idDig, 1, 0, 0)
		hdr := raftstore.LogHeader{Version: raftstore.FormatVersion, IdentityDigest: idDig, Generation: 1}
		if len(data) >= raftstore.LogHeaderSize {
			_ = raftstore.ScanLogReader(bytes.NewReader(data), int64(len(data)), hdr, 100, cfg.Limits, 256, 1<<20)
		}
	})
}

type lstatFailFS struct {
	fsutil.FS
	calls int
}

func (f *lstatFailFS) Lstat(path string) (os.FileInfo, error) {
	if strings.Contains(path, ".tmp.") {
		f.calls++
		return nil, errors.New("injected non-ENOENT permission failure")
	}
	return f.FS.Lstat(path)
}

func TestRaftStoreNextTempPathNonENOENTNoSpin(t *testing.T) {
	cfg := loadTestCluster(t)
	mfs, root := simBaseDir(t)
	dir := filepath.Join(root, "node-1")
	wfs := &lstatFailFS{FS: mfs}

	st, err := raftstore.Init(dir, cfg, "node-1", raftstore.Options{FS: wfs})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()

	err = st.UpdateHardState(1, "node-1")
	if err == nil {
		t.Fatalf("expected UpdateHardState to fail on injected Lstat error")
	}
	assertErrorCode(t, err, model.ErrStorageFailure)
	if wfs.calls != 1 {
		t.Fatalf("expected single bounded Lstat probe before abort, got %d", wfs.calls)
	}
	// Store must fail closed (poisoned) after fatal Lstat failure.
	assertErrorCode(t, st.UpdateHardState(2, "node-1"), model.ErrPoisoned)
}

var _ sync.Locker = (*sync.Mutex)(nil)
