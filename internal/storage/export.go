package storage

import (
	"io"

	"veritydb/internal/model"
	"veritydb/internal/storage/mvcc"
)

const (
	// DiagnosticMagic identifies the canonical Phase 02 present-state diagnostic image domain.
	DiagnosticMagic = mvcc.DiagnosticMagic

	// HistoryMagic identifies the canonical Phase 03 full-history diagnostic image domain (14 bytes).
	HistoryMagic = mvcc.HistoryMagic
)

// DiagnosticEntry represents one present key-value pair sorted lexicographically.
type DiagnosticEntry = mvcc.DiagnosticEntry

// DiagnosticImage is a canonical, identity-independent present-state view image (VDB-DIAG-01).
type DiagnosticImage = mvcc.DiagnosticImage

// HistoryImage is a canonical, identity-independent full-history diagnostic image (VDB-HISTORY-01).
type HistoryImage = mvcc.HistoryImage

// HistoryExportSummary reports progress, counts, and SHA-256 of a streamed VDB-HISTORY-01 export.
type HistoryExportSummary = mvcc.HistoryExportSummary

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
