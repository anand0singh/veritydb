package snapshot

import (
	"crypto/sha256"
	"io"
	"os"

	"veritydb/internal/fsutil"
	"veritydb/internal/model"
	"veritydb/internal/raftstore"
	"veritydb/internal/session"
	"veritydb/internal/storage/mvcc"
)

// CaptureOptions configures pinned local checkpoint creation inside a consensus store directory.
type CaptureOptions struct {
	ClusterID      []byte
	VoterSetDigest [32]byte
	Boundary       uint64
	Term           uint64
	MaxImageBytes  uint64
	VerifyReadback bool
}

// CaptureLocalCheckpoint streams an immutable (root, tbl) pair at exact cutoff opts.Boundary
// into a new promoted raft-snapshot-<gen>.bin file, optionally verifies readback across all
// 4 integrity domains and cross-section semantics, and atomically selects it in VDBRMF02
// WITHOUT changing BaseIndex, selected_log_generation, or deleting any retained log entries.
func CaptureLocalCheckpoint(
	store *raftstore.Store,
	root *mvcc.Root,
	tbl *session.Table,
	opts CaptureOptions,
) (raftstore.SnapshotMeta, ImageSummary, error) {
	if store == nil {
		return raftstore.SnapshotMeta{}, ImageSummary{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "snapshot.store", "nil raftstore.Store")
	}
	if root == nil {
		return raftstore.SnapshotMeta{}, ImageSummary{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "snapshot.root", "nil MVCC root")
	}
	if opts.Boundary == 0 || opts.Term == 0 {
		return raftstore.SnapshotMeta{}, ImageSummary{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "snapshot.boundary",
			"local checkpoint requires positive boundary index and term")
	}
	maxImg := opts.MaxImageBytes
	if maxImg == 0 {
		maxImg = DefaultMaxImageBytes
	}

	// Pass 1: allocate generation and stream canonical VDBSNP01 to an exclusive temp file.
	gen, finalPath, err := store.NextSnapshotGeneration()
	if err != nil {
		return raftstore.SnapshotMeta{}, ImageSummary{}, err
	}
	tmpPath := finalPath + ".capture.tmp"
	f, err := os.OpenFile(tmpPath, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return raftstore.SnapshotMeta{}, ImageSummary{}, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "snapshot.capture_open", "failed creating checkpoint temp file", err)
	}
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = os.Remove(tmpPath)
		}
	}()

	summary, err := EncodeCombinedTo(f, root, tbl, EncodeOptions{
		ClusterID:      opts.ClusterID,
		VoterSetDigest: opts.VoterSetDigest,
		Boundary:       opts.Boundary,
		Term:           opts.Term,
		MaxImageBytes:  maxImg,
	})
	if err != nil {
		_ = f.Close()
		return raftstore.SnapshotMeta{}, ImageSummary{}, err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		return raftstore.SnapshotMeta{}, ImageSummary{}, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "snapshot.capture_sync", "failed syncing checkpoint temp file", err)
	}
	if err := f.Close(); err != nil {
		return raftstore.SnapshotMeta{}, ImageSummary{}, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "snapshot.capture_close", "failed closing checkpoint temp file", err)
	}

	if opts.VerifyReadback {
		if _, err := VerifyImageFile(func() (io.ReadCloser, error) {
			return os.Open(tmpPath)
		}, DecodeOptions{
			ExpectedClusterID:      opts.ClusterID,
			ExpectedVoterSetDigest: opts.VoterSetDigest,
			ExpectedWireSHA256:     &summary.WireImageSHA256,
			ExpectedBoundary:       &opts.Boundary,
			ExpectedTerm:           &opts.Term,
			MaxImageBytes:          maxImg,
		}); err != nil {
			return raftstore.SnapshotMeta{}, ImageSummary{}, err
		}
	} else {
		// Still confirm exact on-disk size and SHA-256 before promoting.
		if err := verifyPathSizeAndSHA(tmpPath, summary.TotalImageLength, summary.WireImageSHA256); err != nil {
			return raftstore.SnapshotMeta{}, ImageSummary{}, err
		}
	}

	if err := os.Rename(tmpPath, finalPath); err != nil {
		return raftstore.SnapshotMeta{}, ImageSummary{}, model.WrapError(model.ErrStorageFailure, model.CategoryStorage, "snapshot.capture_rename", "failed promoting checkpoint file", err)
	}
	cleanupTmp = false
	if err := (fsutil.OSFS{}).SyncDir(store.Dir()); err != nil {
		return raftstore.SnapshotMeta{}, ImageSummary{}, err
	}

	meta := raftstore.SnapshotMeta{
		Generation: gen,
		Index:      opts.Boundary,
		Term:       opts.Term,
		Length:     summary.TotalImageLength,
		SHA256:     summary.WireImageSHA256,
	}
	if err := store.SelectLocalCheckpoint(meta); err != nil {
		return raftstore.SnapshotMeta{}, ImageSummary{}, err
	}
	return meta, summary, nil
}

func verifyPathSizeAndSHA(path string, expectedLen uint64, expectedSHA [32]byte) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = f.Close() }()
	info, err := f.Stat()
	if err != nil {
		return err
	}
	if uint64(info.Size()) != expectedLen {
		return model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "snapshot.size",
			"checkpoint size %d != expected %d", info.Size(), expectedLen)
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(f, int64(expectedLen)+1))
	if err != nil {
		return err
	}
	if uint64(n) != expectedLen {
		return model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "snapshot.size",
			"checkpoint read %d != expected %d", n, expectedLen)
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	if sum != expectedSHA {
		return model.NewError(model.ErrCorruption, model.CategoryCorruption, "snapshot.digest",
			"checkpoint readback SHA-256 mismatch")
	}
	return nil
}
