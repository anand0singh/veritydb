package snapshot

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"veritydb/internal/fsutil"
	"veritydb/internal/model"
	"veritydb/internal/transport/wire"
)

// StagingKey uniquely binds a single inbound snapshot staging stream.
type StagingKey struct {
	ClusterID   []byte
	Sender      string
	Destination string
	Incarnation uint64
	Term        uint64
	TransferID  [16]byte
	LastIndex   uint64
	LastTerm    uint64
	TotalBytes  uint64
	ImageSHA256 [32]byte
}

func (k StagingKey) equal(other StagingKey) bool {
	return bytes.Equal(k.ClusterID, other.ClusterID) &&
		k.Sender == other.Sender &&
		k.Destination == other.Destination &&
		k.Incarnation == other.Incarnation &&
		k.Term == other.Term &&
		k.TransferID == other.TransferID &&
		k.LastIndex == other.LastIndex &&
		k.LastTerm == other.LastTerm &&
		k.TotalBytes == other.TotalBytes &&
		k.ImageSHA256 == other.ImageSHA256
}

// ChunkStatus reports the outcome of accepting a single inbound snapshot chunk.
type ChunkStatus uint8

const (
	ChunkRejected  ChunkStatus = 0
	ChunkStaged    ChunkStatus = 1
	ChunkDuplicate ChunkStatus = 2
	ChunkComplete  ChunkStatus = 3
)

// ChunkResult summarizes the receiver's contiguous staging progress after one chunk.
type ChunkResult struct {
	Status             ChunkStatus
	NextExpectedOffset uint64
	Complete           bool
	TempPath           string
	Reason             string
}

type activeStream struct {
	key        StagingKey
	tempPath   string
	file       *os.File
	written    uint64
	complete   bool
	verifiedOK bool
}

// StagingManager enforces at most one bounded, contiguous, per-chunk-fsynced
// inbound VDBSNP01 staging stream per receiver node incarnation.
type StagingManager struct {
	mu           sync.Mutex
	dir          string
	maxImage     uint64
	stagingQuota uint64
	fs           fsutil.FS
	seq          uint64
	active       *activeStream
}

// NewStagingManager creates a StagingManager storing temporary staging files inside dir.
func NewStagingManager(dir string, maxImageBytes, stagingQuotaBytes uint64) *StagingManager {
	if maxImageBytes == 0 {
		maxImageBytes = DefaultMaxImageBytes
	}
	if stagingQuotaBytes == 0 {
		stagingQuotaBytes = DefaultStagingQuotaBytes
	}
	return &StagingManager{
		dir:          dir,
		maxImage:     maxImageBytes,
		stagingQuota: stagingQuotaBytes,
		fs:           fsutil.OSFS{},
	}
}

// ActiveTransferID returns the transfer ID and term of the currently active staging stream, if any.
func (m *StagingManager) ActiveTransfer() (id [16]byte, term uint64, written uint64, active bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active == nil {
		return [16]byte{}, 0, 0, false
	}
	return m.active.key.TransferID, m.active.key.Term, m.active.written, true
}

// AcceptChunk validates and durably stages one InstallSnapshot chunk.
// Duplicate chunks strictly inside the already-written prefix are verified byte-for-byte
// against the durable temp file; mismatches abort and reject the stream.
func (m *StagingManager) AcceptChunk(key StagingKey, req wire.InstallSnapshotRequest) (ChunkResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if len(key.ClusterID) < 1 || key.Sender == "" || key.Destination == "" || key.Incarnation == 0 {
		return ChunkResult{Status: ChunkRejected, Reason: "invalid staging identity binding"}, nil
	}
	if key.Term == 0 || key.LastIndex == 0 || key.LastTerm == 0 || key.TotalBytes == 0 {
		return ChunkResult{Status: ChunkRejected, Reason: "invalid snapshot boundary or length"}, nil
	}
	if key.TotalBytes > m.maxImage || key.TotalBytes > m.stagingQuota {
		return ChunkResult{
			Status: ChunkRejected,
			Reason: fmt.Sprintf("total bytes %d exceeds image cap %d or staging quota %d", key.TotalBytes, m.maxImage, m.stagingQuota),
		}, nil
	}
	if key.TotalBytes < uint64(HeaderSize+1+MinCombinedStateSize+TrailerSize) {
		return ChunkResult{Status: ChunkRejected, Reason: "declared snapshot smaller than minimum VDBSNP01"}, nil
	}
	if len(req.ChunkData) == 0 || len(req.ChunkData) > MaxChunkBytes {
		return ChunkResult{Status: ChunkRejected, Reason: "chunk size out of bounds"}, nil
	}
	chunkLen := uint64(len(req.ChunkData))
	if req.ChunkOffset > key.TotalBytes || chunkLen > key.TotalBytes-req.ChunkOffset {
		return ChunkResult{Status: ChunkRejected, Reason: "chunk offset/length overflows declared total bytes"}, nil
	}
	endOff := req.ChunkOffset + chunkLen
	isLast := endOff == key.TotalBytes
	if req.Final != isLast {
		return ChunkResult{Status: ChunkRejected, Reason: "final flag disagrees with chunk end vs total bytes"}, nil
	}
	if sha256.Sum256(req.ChunkData) != req.ChunkSHA256 {
		return ChunkResult{Status: ChunkRejected, Reason: "chunk SHA-256 mismatch"}, nil
	}

	if m.active == nil {
		if req.ChunkOffset != 0 {
			return ChunkResult{Status: ChunkRejected, NextExpectedOffset: 0, Reason: "new snapshot stream must start at offset 0"}, nil
		}
		st, err := m.openStreamLocked(key)
		if err != nil {
			return ChunkResult{Status: ChunkRejected, Reason: err.Error()}, err
		}
		m.active = st
	} else {
		if !m.active.key.equal(key) {
			if m.active.key.TransferID == key.TransferID {
				return ChunkResult{
					Status:             ChunkRejected,
					NextExpectedOffset: m.active.written,
					Reason:             "transfer metadata mutated mid-stream",
				}, nil
			}
			return ChunkResult{
				Status:             ChunkRejected,
				NextExpectedOffset: m.active.written,
				Reason:             "another inbound snapshot transfer is already active",
			}, nil
		}
	}

	st := m.active
	// Duplicate chunk strictly within contiguous written prefix.
	if endOff <= st.written {
		if err := verifyRangeExact(st.file, int64(req.ChunkOffset), req.ChunkData); err != nil {
			m.abortLocked()
			return ChunkResult{Status: ChunkRejected, NextExpectedOffset: 0, Reason: "duplicate chunk byte mismatch"}, nil
		}
		if st.complete && req.Final {
			return ChunkResult{
				Status:             ChunkComplete,
				NextExpectedOffset: st.written,
				Complete:           true,
				TempPath:           st.tempPath,
			}, nil
		}
		return ChunkResult{
			Status:             ChunkDuplicate,
			NextExpectedOffset: st.written,
			Complete:           st.complete,
			TempPath:           st.tempPath,
		}, nil
	}
	// Reject partial overlaps or gaps.
	if req.ChunkOffset < st.written {
		return ChunkResult{
			Status:             ChunkRejected,
			NextExpectedOffset: st.written,
			Reason:             "partial overlapping chunk rejected",
		}, nil
	}
	if req.ChunkOffset > st.written {
		return ChunkResult{
			Status:             ChunkRejected,
			NextExpectedOffset: st.written,
			Reason:             fmt.Sprintf("non-contiguous chunk offset %d (expected %d)", req.ChunkOffset, st.written),
		}, nil
	}

	// Write contiguous chunk at st.written and Sync() before acknowledging ReceiptStaged.
	if _, err := st.file.Seek(int64(st.written), io.SeekStart); err != nil {
		m.abortLocked()
		return ChunkResult{Status: ChunkRejected, Reason: err.Error()}, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "snapshot.stage_seek", "failed seeking staging file", err)
	}
	if _, err := fsutil.WriteAll(st.file, req.ChunkData); err != nil {
		m.abortLocked()
		return ChunkResult{Status: ChunkRejected, Reason: err.Error()}, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "snapshot.stage_write", "failed writing staging chunk", err)
	}
	if err := st.file.Sync(); err != nil {
		m.abortLocked()
		return ChunkResult{Status: ChunkRejected, Reason: err.Error()}, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "snapshot.stage_sync", "failed syncing staging chunk", err)
	}
	st.written = endOff

	if req.Final {
		// Verify complete wire SHA-256 against declared ImageSHA256 before reporting complete.
		if err := verifyFileDigest(st.file, st.key.TotalBytes, st.key.ImageSHA256); err != nil {
			m.abortLocked()
			return ChunkResult{Status: ChunkRejected, NextExpectedOffset: 0, Reason: err.Error()}, nil
		}
		st.complete = true
		st.verifiedOK = true
		return ChunkResult{
			Status:             ChunkComplete,
			NextExpectedOffset: st.written,
			Complete:           true,
			TempPath:           st.tempPath,
		}, nil
	}
	return ChunkResult{
		Status:             ChunkStaged,
		NextExpectedOffset: st.written,
		TempPath:           st.tempPath,
	}, nil
}

// PromoteComplete syncs, closes, promotes the verified staging temp file to finalPath
// via RenameNoReplace + SyncDir, and clears the active stream.
func (m *StagingManager) PromoteComplete(transferID [16]byte, finalPath string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active == nil || m.active.key.TransferID != transferID {
		return model.NewError(model.ErrNotFound, model.CategoryStorage, "snapshot.stage", "no matching active staging stream")
	}
	st := m.active
	if !st.complete || !st.verifiedOK {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "snapshot.stage", "staging stream is incomplete or unverified")
	}
	tmpPath := st.tempPath
	if err := st.file.Sync(); err != nil {
		m.abortLocked()
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "snapshot.stage_sync", "failed syncing completed staging file", err)
	}
	if err := st.file.Close(); err != nil {
		st.file = nil
		m.abortLocked()
		return model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "snapshot.stage_close", "failed closing completed staging file", err)
	}
	st.file = nil
	if err := m.fs.RenameNoReplace(tmpPath, finalPath); err != nil {
		_ = m.fs.Remove(tmpPath)
		m.active = nil
		return err
	}
	if err := m.fs.SyncDir(m.dir); err != nil {
		m.active = nil
		return err
	}
	m.active = nil
	return nil
}

// Abort closes and removes any active inbound staging stream temp file.
func (m *StagingManager) Abort() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.abortLocked()
}

func (m *StagingManager) openStreamLocked(key StagingKey) (*activeStream, error) {
	m.seq++
	idPrefix := hex.EncodeToString(key.TransferID[:4])
	for probe := 0; probe < 1024; probe++ {
		name := fmt.Sprintf("raft-snapshot-stage-%s-%d-%d.tmp", idPrefix, m.seq, probe)
		path := filepath.Join(m.dir, name)
		f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
		if err != nil {
			if os.IsExist(err) {
				continue
			}
			return nil, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "snapshot.stage_open", "failed creating staging temp file", err)
		}
		return &activeStream{
			key:      key,
			tempPath: path,
			file:     f,
		}, nil
	}
	return nil, model.NewError(model.ErrStorageFailure, model.CategoryStorage, "snapshot.stage_open", "exhausted staging temp filenames")
}

func (m *StagingManager) abortLocked() {
	if m.active == nil {
		return
	}
	st := m.active
	m.active = nil
	if st.file != nil {
		_ = st.file.Close()
		st.file = nil
	}
	if st.tempPath != "" {
		_ = m.fs.Remove(st.tempPath)
	}
}

func verifyRangeExact(f *os.File, offset int64, want []byte) error {
	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return err
	}
	got := make([]byte, len(want))
	if _, err := io.ReadFull(f, got); err != nil {
		return err
	}
	if !bytes.Equal(got, want) {
		return fmt.Errorf("duplicate chunk bytes differ from staged prefix at offset %d", offset)
	}
	return nil
}

func verifyFileDigest(f *os.File, expectedLen uint64, expectedSHA [32]byte) error {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(f, int64(expectedLen)+1))
	if err != nil {
		return err
	}
	if uint64(n) != expectedLen {
		return fmt.Errorf("staged snapshot length %d != declared %d", n, expectedLen)
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	if sum != expectedSHA {
		return fmt.Errorf("staged snapshot wire SHA-256 mismatch")
	}
	return nil
}
