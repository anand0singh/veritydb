package storage

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash"
	"io"
	"math"

	"veritydb/internal/model"
	"veritydb/internal/storage/mvcc"
)

const (
	// DiagnosticMagic identifies the canonical Phase 02 present-state diagnostic image domain.
	// Deliberately distinct from VDB-HISTORY-01 and reserved Phase 10 recovery snapshots.
	DiagnosticMagic = "VDB-DIAG-01"

	// HistoryMagic identifies the canonical Phase 03 full-history diagnostic image domain (14 bytes).
	// Deliberately distinct from VDB-DIAG-01 and reserved Phase 10 recovery snapshots.
	HistoryMagic = "VDB-HISTORY-01"
)

// DiagnosticEntry represents one present key-value pair sorted lexicographically.
type DiagnosticEntry struct {
	Key           []byte
	Value         []byte
	MutationIndex uint64
}

// DiagnosticImage is a canonical, identity-independent present-state view image (VDB-DIAG-01).
type DiagnosticImage struct {
	AppliedIndex uint64
	Entries      []DiagnosticEntry
	RawBytes     []byte
	SHA256       [32]byte
}

// HistoryImage is a canonical, identity-independent full-history diagnostic image (VDB-HISTORY-01)
// covering all effective mutations at or before BoundaryVersion. It is NOT a recovery snapshot.
type HistoryImage struct {
	BoundaryVersion uint64
	RetentionFloor  uint64
	Keys            []mvcc.KeyHistory
	TotalRecords    uint64
	RawBytes        []byte
	SHA256          [32]byte
}

// HistoryExportSummary reports progress, counts, and SHA-256 of a streamed VDB-HISTORY-01 export.
// If an export writer fails mid-stream, SHA256 stays zeroed and BytesWritten reflects delivered bytes.
type HistoryExportSummary struct {
	BoundaryVersion uint64
	RetentionFloor  uint64
	KeyCount        uint64
	TotalRecords    uint64
	BytesWritten    uint64
	SHA256          [32]byte
}

// ExportCurrent captures a coherent snapshot of the latest root, releases stateMu,
// and encodes the Phase 02-compatible VDB-DIAG-01 image and SHA-256 digest.
func (s *LocalStore) ExportCurrent() (DiagnosticImage, error) {
	view, err := s.AcquireLatest()
	if err != nil {
		return DiagnosticImage{}, err
	}
	return view.ExportCurrent()
}

// ExportAt captures one root at exact boundary version and encodes a VDB-DIAG-01
// point-in-time view image containing only keys present at version.
func (s *LocalStore) ExportAt(version uint64) (DiagnosticImage, error) {
	view, err := s.AcquireAt(version)
	if err != nil {
		return DiagnosticImage{}, err
	}
	return view.ExportCurrent()
}

// ExportHistory captures the latest root and encodes the complete VDB-HISTORY-01
// image bounded by max_export_bytes.
func (s *LocalStore) ExportHistory() (HistoryImage, error) {
	view, err := s.AcquireLatest()
	if err != nil {
		return HistoryImage{}, err
	}
	return view.ExportHistory()
}

// ExportHistoryAt captures one root at exact boundary version and encodes the
// VDB-HISTORY-01 prefix (omitting keys and records after version) bounded by max_export_bytes.
func (s *LocalStore) ExportHistoryAt(version uint64) (HistoryImage, error) {
	view, err := s.AcquireAt(version)
	if err != nil {
		return HistoryImage{}, err
	}
	return view.ExportHistory()
}

// ExportHistoryTo captures the latest root and streams canonical VDB-HISTORY-01 bytes to w.
// Export write errors are returned as ERR_IO with BytesWritten and never poison the healthy store.
func (s *LocalStore) ExportHistoryTo(w io.Writer) (HistoryExportSummary, error) {
	if w == nil {
		return HistoryExportSummary{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "writer", "export writer must not be nil")
	}
	view, err := s.AcquireLatest()
	if err != nil {
		return HistoryExportSummary{}, err
	}
	return view.ExportHistoryTo(w)
}

// ExportHistoryToAt captures one root at exact boundary version and streams canonical
// VDB-HISTORY-01 bytes for version to w without holding store locks during I/O.
func (s *LocalStore) ExportHistoryToAt(version uint64, w io.Writer) (HistoryExportSummary, error) {
	if w == nil {
		return HistoryExportSummary{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "writer", "export writer must not be nil")
	}
	view, err := s.AcquireAt(version)
	if err != nil {
		return HistoryExportSummary{}, err
	}
	return view.ExportHistoryTo(w)
}

// ExportCurrent encodes VDB-DIAG-01 present state at v.Version() bounded by v.maxExportBytes.
func (v *ReadView) ExportCurrent() (DiagnosticImage, error) {
	if err := v.validate(); err != nil {
		return DiagnosticImage{}, err
	}
	if v.hooks != nil && v.hooks.OnAfterExportCapture != nil {
		v.hooks.OnAfterExportCapture(v.version)
	}
	return buildDiagnosticImageFromRoot(v.root, v.version, v.maxExportBytes)
}

// ExportHistory encodes canonical VDB-HISTORY-01 state up to v.Version() bounded by v.maxExportBytes.
func (v *ReadView) ExportHistory() (HistoryImage, error) {
	if err := v.validate(); err != nil {
		return HistoryImage{}, err
	}
	if v.hooks != nil && v.hooks.OnAfterExportCapture != nil {
		v.hooks.OnAfterExportCapture(v.version)
	}
	return buildHistoryImageFromRoot(v.root, v.version, v.maxExportBytes)
}

// ExportHistoryTo streams canonical VDB-HISTORY-01 bytes up to v.Version() to w
// with bounded scratch buffering and strict short-write/zero-progress error handling.
func (v *ReadView) ExportHistoryTo(w io.Writer) (HistoryExportSummary, error) {
	if err := v.validate(); err != nil {
		return HistoryExportSummary{}, err
	}
	if w == nil {
		return HistoryExportSummary{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "writer", "export writer must not be nil")
	}
	if v.hooks != nil && v.hooks.OnAfterExportCapture != nil {
		v.hooks.OnAfterExportCapture(v.version)
	}

	keyCount, totalRecs, totalBytes, err := v.root.HistoryStatsAt(v.version, len(HistoryMagic))
	if err != nil {
		return HistoryExportSummary{}, err
	}

	summary := HistoryExportSummary{
		BoundaryVersion: v.version,
		RetentionFloor:  v.retentionFloor,
		KeyCount:        keyCount,
		TotalRecords:    totalRecs,
	}
	hasher := sha256.New()

	// Write fixed 38-byte header: Magic(14) | BoundaryVersion(8) | RetentionFloor(8) | KeyCount(8)
	var hdrBuf [38]byte
	copy(hdrBuf[0:14], HistoryMagic)
	binary.BigEndian.PutUint64(hdrBuf[14:22], v.version)
	binary.BigEndian.PutUint64(hdrBuf[22:30], v.retentionFloor)
	binary.BigEndian.PutUint64(hdrBuf[30:38], keyCount)
	if err := writeAllStream(w, hasher, &summary, hdrBuf[:], totalBytes); err != nil {
		return summary, err
	}

	var scratch []byte
	if err := v.root.VisitHistoryAt(v.version, func(key []byte, recs []mvcc.HistoryRecord) error {
		scratch = scratch[:0]
		scratch = binary.BigEndian.AppendUint32(scratch, uint32(len(key)))
		scratch = append(scratch, key...)
		scratch = binary.BigEndian.AppendUint64(scratch, uint64(len(recs)))
		if err := writeAllStream(w, hasher, &summary, scratch, totalBytes); err != nil {
			return err
		}
		for _, rec := range recs {
			scratch = scratch[:0]
			scratch = binary.BigEndian.AppendUint64(scratch, rec.Version)
			scratch = append(scratch, uint8(rec.Kind))
			if rec.Kind == mvcc.KindPut {
				scratch = binary.BigEndian.AppendUint32(scratch, uint32(len(rec.Value)))
				scratch = append(scratch, rec.Value...)
			} else {
				scratch = binary.BigEndian.AppendUint32(scratch, 0)
			}
			if err := writeAllStream(w, hasher, &summary, scratch, totalBytes); err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		return summary, err
	}

	if summary.BytesWritten != totalBytes {
		return summary, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "export.bytes",
			"streamed %d bytes, expected exact %d", summary.BytesWritten, totalBytes)
	}
	copy(summary.SHA256[:], hasher.Sum(nil))
	return summary, nil
}

func buildDiagnosticImageFromRoot(root *mvcc.Root, boundary uint64, maxExportBytes int) (DiagnosticImage, error) {
	items, err := root.SnapshotAt(boundary)
	if err != nil {
		return DiagnosticImage{}, err
	}
	entries := make([]DiagnosticEntry, len(items))
	for i, it := range items {
		entries[i] = DiagnosticEntry{
			Key:           it.Key,
			Value:         it.Value,
			MutationIndex: it.MutationVersion,
		}
	}
	return encodeDiagnosticEntries(boundary, entries, maxExportBytes)
}

func encodeDiagnosticEntries(applied uint64, captured []DiagnosticEntry, maxExportBytes int) (DiagnosticImage, error) {
	totalSize := uint64(len(DiagnosticMagic)) + 8 + 8
	if totalSize > uint64(maxExportBytes) {
		return DiagnosticImage{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "export",
			"diagnostic export exceeds max_export_bytes (%d)", maxExportBytes)
	}
	for _, e := range captured {
		itemSize := uint64(4) + 4 + 8 + uint64(len(e.Key)) + uint64(len(e.Value))
		var err error
		if totalSize, err = mvcc.CheckedAddUint64(totalSize, itemSize); err != nil {
			return DiagnosticImage{}, err
		}
		if totalSize > uint64(maxExportBytes) {
			return DiagnosticImage{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "export",
				"diagnostic export exceeds max_export_bytes (%d)", maxExportBytes)
		}
	}
	if totalSize > uint64(math.MaxInt) {
		return DiagnosticImage{}, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "export",
			"diagnostic export exceeds addressable allocation size")
	}

	raw := make([]byte, 0, int(totalSize))
	raw = append(raw, DiagnosticMagic...)
	raw = binary.BigEndian.AppendUint64(raw, applied)
	raw = binary.BigEndian.AppendUint64(raw, uint64(len(captured)))
	for _, e := range captured {
		raw = binary.BigEndian.AppendUint32(raw, uint32(len(e.Key)))
		raw = binary.BigEndian.AppendUint32(raw, uint32(len(e.Value)))
		raw = binary.BigEndian.AppendUint64(raw, e.MutationIndex)
		raw = append(raw, e.Key...)
		raw = append(raw, e.Value...)
	}

	return DiagnosticImage{
		AppliedIndex: applied,
		Entries:      captured,
		RawBytes:     raw,
		SHA256:       sha256.Sum256(raw),
	}, nil
}

func buildHistoryImageFromRoot(root *mvcc.Root, boundary uint64, maxExportBytes int) (HistoryImage, error) {
	keyCount, totalRecs, totalBytes, err := root.HistoryStatsAt(boundary, len(HistoryMagic))
	if err != nil {
		return HistoryImage{}, err
	}
	if totalBytes > uint64(maxExportBytes) {
		return HistoryImage{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "export",
			"history diagnostic export (%d bytes) exceeds max_export_bytes (%d)", totalBytes, maxExportBytes)
	}
	if totalBytes > uint64(math.MaxInt) {
		return HistoryImage{}, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "export",
			"history diagnostic export exceeds addressable allocation size")
	}

	keys, gotRecs, err := root.HistoryAt(boundary)
	if err != nil {
		return HistoryImage{}, err
	}
	if uint64(len(keys)) != keyCount || gotRecs != totalRecs {
		return HistoryImage{}, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "export.history",
			"history count mismatch during canonical encoding")
	}

	floor := root.RetentionFloor()
	raw := make([]byte, 0, int(totalBytes))
	raw = append(raw, HistoryMagic...)
	raw = binary.BigEndian.AppendUint64(raw, boundary)
	raw = binary.BigEndian.AppendUint64(raw, floor)
	raw = binary.BigEndian.AppendUint64(raw, keyCount)
	for _, kh := range keys {
		raw = binary.BigEndian.AppendUint32(raw, uint32(len(kh.Key)))
		raw = append(raw, kh.Key...)
		raw = binary.BigEndian.AppendUint64(raw, uint64(len(kh.Records)))
		for _, rec := range kh.Records {
			raw = binary.BigEndian.AppendUint64(raw, rec.Version)
			raw = append(raw, uint8(rec.Kind))
			if rec.Kind == mvcc.KindPut {
				raw = binary.BigEndian.AppendUint32(raw, uint32(len(rec.Value)))
				raw = append(raw, rec.Value...)
			} else {
				raw = binary.BigEndian.AppendUint32(raw, 0)
			}
		}
	}

	if uint64(len(raw)) != totalBytes {
		return HistoryImage{}, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "export.history",
			"encoded byte length %d != precomputed %d", len(raw), totalBytes)
	}

	return HistoryImage{
		BoundaryVersion: boundary,
		RetentionFloor:  floor,
		Keys:            keys,
		TotalRecords:    totalRecs,
		RawBytes:        raw,
		SHA256:          sha256.Sum256(raw),
	}, nil
}

func writeAllStream(w io.Writer, hasher hash.Hash, summary *HistoryExportSummary, buf []byte, totalBytes uint64) error {
	written := 0
	zeroWrites := 0
	for written < len(buf) {
		n, err := w.Write(buf[written:])
		if n < 0 || n > len(buf)-written {
			return model.FormatCodedError(model.ErrIO, model.CategoryStorage, "export.write",
				"export writer returned impossible count %d for remaining %d (delivered %d of %d bytes)",
				n, len(buf)-written, summary.BytesWritten, totalBytes)
		}
		if n > 0 {
			_, _ = hasher.Write(buf[written : written+n])
			summary.BytesWritten += uint64(n)
			written += n
			zeroWrites = 0
		}
		if err != nil {
			return model.WrapError(model.ErrIO, model.CategoryStorage, "export.write",
				fmt.Sprintf("history export failed after writing %d of %d bytes; output incomplete", summary.BytesWritten, totalBytes), err)
		}
		if n == 0 {
			zeroWrites++
			if zeroWrites > 8 {
				return model.FormatCodedError(model.ErrIO, model.CategoryStorage, "export.write",
					"export writer made zero progress after %d of %d bytes", summary.BytesWritten, totalBytes)
			}
		}
	}
	return nil
}
