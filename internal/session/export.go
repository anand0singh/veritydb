package session

import (
	"bytes"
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
	// CombinedExportMagic identifies the Phase 08 boundary-qualified combined logical export.
	CombinedExportMagic = "VDBSTA08"
	// CombinedExportVersion1 is the initial VDBSTA08 export grammar version.
	CombinedExportVersion1 uint16 = 1
	// CombinedHeaderSize is 8 (magic) + 2 (version) + 2 (epoch) + 8 (boundary) + 8 (historyLen).
	CombinedHeaderSize = 28
	// CombinedSessionPrefixSize is 16 (clientID) + 8 (last) + 8 (recordCount).
	CombinedSessionPrefixSize = 32
	// CombinedAcceptedPrefixSize is 8 (seq) + 32 (fp) + 8 (origVer) + 4 (resLen).
	CombinedAcceptedPrefixSize = 52
	// DefaultMaxCombinedExportBytes caps combined diagnostic export decoding/encoding.
	DefaultMaxCombinedExportBytes = mvcc.DefaultMaxExportBytes
)

// CombinedExportSummary reports counts, bytes written, and SHA-256 of a streamed VDBSTA08 export.
type CombinedExportSummary struct {
	BoundaryVersion     uint64
	ApplicationEpoch    uint16
	HistoryBytes        uint64
	SessionCount        uint64
	AcceptedRecordCount uint64
	BytesWritten        uint64
	SHA256              [32]byte
}

// CombinedImage holds a materialized VDBSTA08 diagnostic export for tests and small fixtures.
type CombinedImage struct {
	Summary  CombinedExportSummary
	RawBytes []byte
}

// DecodedCombinedExport summarizes a strictly validated VDBSTA08 stream (validation only;
// never publishes a root or establishes consensus commit knowledge).
type DecodedCombinedExport struct {
	BoundaryVersion     uint64
	ApplicationEpoch    uint16
	HistoryBytes        []byte
	SessionCount        uint64
	AcceptedRecordCount uint64
	Sessions            []ClientSnapshot
	SHA256              [32]byte
}

// ExportCombinedStateTo streams canonical VDBSTA08 bytes at exact boundary <= root.Version()
// using two-pass checked length computation and constant-memory streaming writes.
func ExportCombinedStateTo(w io.Writer, root *mvcc.Root, tbl *Table, boundary uint64, maxExportBytes int) (CombinedExportSummary, error) {
	if w == nil {
		return CombinedExportSummary{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "writer", "export writer must not be nil")
	}
	if root == nil {
		return CombinedExportSummary{}, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "mvcc.root", "nil MVCC root")
	}
	if boundary > root.Version() {
		return CombinedExportSummary{}, model.FormatCodedError(model.ErrVersionNotApplied, model.CategoryConsistency, "boundary",
			"requested combined export boundary %d exceeds published boundary %d", boundary, root.Version())
	}
	if maxExportBytes <= 0 {
		maxExportBytes = DefaultMaxCombinedExportBytes
	}

	_, _, histBytes, err := root.HistoryStatsAt(boundary, len(mvcc.HistoryMagic))
	if err != nil {
		return CombinedExportSummary{}, err
	}
	totalBytes, err := mvcc.CheckedAddUint64(CombinedHeaderSize, histBytes)
	if err != nil {
		return CombinedExportSummary{}, err
	}
	totalBytes, err = mvcc.CheckedAddUint64(totalBytes, 8) // session count
	if err != nil {
		return CombinedExportSummary{}, err
	}

	var sessCount, recCount uint64
	if err := tbl.VisitAt(boundary, func(cs ClientSnapshot) error {
		sessCount++
		totalBytes, err = mvcc.CheckedAddUint64(totalBytes, CombinedSessionPrefixSize)
		if err != nil {
			return err
		}
		for _, r := range cs.Records {
			recCount++
			recLen := uint64(CombinedAcceptedPrefixSize) + uint64(len(r.ResultBytes))
			totalBytes, err = mvcc.CheckedAddUint64(totalBytes, recLen)
			if err != nil {
				return err
			}
			if totalBytes > uint64(maxExportBytes) {
				return model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "export",
					"combined export (%d bytes) exceeds max_export_bytes (%d)", totalBytes, maxExportBytes)
			}
		}
		return nil
	}); err != nil {
		return CombinedExportSummary{}, err
	}
	if totalBytes > uint64(maxExportBytes) {
		return CombinedExportSummary{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "export",
			"combined export (%d bytes) exceeds max_export_bytes (%d)", totalBytes, maxExportBytes)
	}

	summary := CombinedExportSummary{
		BoundaryVersion:     boundary,
		ApplicationEpoch:    SemanticsEpoch8,
		HistoryBytes:        histBytes,
		SessionCount:        sessCount,
		AcceptedRecordCount: recCount,
	}
	hasher := sha256.New()

	var hdr [CombinedHeaderSize]byte
	copy(hdr[0:8], CombinedExportMagic)
	binary.BigEndian.PutUint16(hdr[8:10], CombinedExportVersion1)
	binary.BigEndian.PutUint16(hdr[10:12], SemanticsEpoch8)
	binary.BigEndian.PutUint64(hdr[12:20], boundary)
	binary.BigEndian.PutUint64(hdr[20:28], histBytes)
	if err := streamWrite(w, hasher, &summary, hdr[:], totalBytes); err != nil {
		return summary, err
	}

	// Stream exact VDB-HISTORY-01 bytes via an inline tee writer bounded to histBytes.
	v := boundary
	rv, err := mvcc.NewReadView(root, mvcc.ReadViewOptions{
		Version:        &v,
		MaxExportBytes: maxExportBytes,
	})
	if err != nil {
		return summary, err
	}
	hw := &countingHashWriter{
		dst:     w,
		hasher:  hasher,
		summary: &summary,
		total:   totalBytes,
	}
	hSum, err := rv.ExportHistoryTo(hw)
	if err != nil {
		return summary, err
	}
	if hSum.BytesWritten != histBytes {
		return summary, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "export.history_len",
			"streamed history %d != precomputed %d", hSum.BytesWritten, histBytes)
	}

	var countBuf [8]byte
	binary.BigEndian.PutUint64(countBuf[:], sessCount)
	if err := streamWrite(w, hasher, &summary, countBuf[:], totalBytes); err != nil {
		return summary, err
	}

	var sessHdr [CombinedSessionPrefixSize]byte
	var recHdr [CombinedAcceptedPrefixSize]byte
	if err := tbl.VisitAt(boundary, func(cs ClientSnapshot) error {
		copy(sessHdr[0:16], cs.ClientID[:])
		binary.BigEndian.PutUint64(sessHdr[16:24], cs.Last)
		binary.BigEndian.PutUint64(sessHdr[24:32], uint64(len(cs.Records)))
		if err := streamWrite(w, hasher, &summary, sessHdr[:], totalBytes); err != nil {
			return err
		}
		for _, r := range cs.Records {
			binary.BigEndian.PutUint64(recHdr[0:8], uint64(r.Sequence))
			copy(recHdr[8:40], r.Fingerprint[:])
			binary.BigEndian.PutUint64(recHdr[40:48], r.OriginalVersion)
			binary.BigEndian.PutUint32(recHdr[48:52], uint32(len(r.ResultBytes)))
			if err := streamWrite(w, hasher, &summary, recHdr[:], totalBytes); err != nil {
				return err
			}
			if err := streamWrite(w, hasher, &summary, r.ResultBytes, totalBytes); err != nil {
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

// BuildCombinedState materializes canonical VDBSTA08 bytes and SHA-256 up to boundary.
func BuildCombinedState(root *mvcc.Root, tbl *Table, boundary uint64, maxExportBytes int) (CombinedImage, error) {
	var buf bytes.Buffer
	sum, err := ExportCombinedStateTo(&buf, root, tbl, boundary, maxExportBytes)
	if err != nil {
		return CombinedImage{}, err
	}
	return CombinedImage{Summary: sum, RawBytes: buf.Bytes()}, nil
}

// DecodeAndValidateCombinedExport parses and strictly validates a bounded VDBSTA08 byte slice
// without installing any root or conferring consensus authority.
func DecodeAndValidateCombinedExport(raw []byte, maxExportBytes int) (DecodedCombinedExport, error) {
	if maxExportBytes <= 0 {
		maxExportBytes = DefaultMaxCombinedExportBytes
	}
	if len(raw) > maxExportBytes {
		return DecodedCombinedExport{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "export.size",
			"VDBSTA08 bytes (%d) exceed cap %d", len(raw), maxExportBytes)
	}
	if len(raw) < CombinedHeaderSize+8 {
		return DecodedCombinedExport{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "export.header",
			"truncated VDBSTA08 header (%d bytes)", len(raw))
	}
	if !bytes.Equal(raw[0:8], []byte(CombinedExportMagic)) {
		return DecodedCombinedExport{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.magic",
			"invalid VDBSTA08 magic")
	}
	ver := binary.BigEndian.Uint16(raw[8:10])
	if ver != CombinedExportVersion1 {
		return DecodedCombinedExport{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "export.version",
			"unsupported VDBSTA08 version %d", ver)
	}
	epoch := binary.BigEndian.Uint16(raw[10:12])
	if epoch != SemanticsEpoch8 {
		return DecodedCombinedExport{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "export.epoch",
			"unsupported VDBSTA08 application epoch %d (want %d)", epoch, SemanticsEpoch8)
	}
	boundary := binary.BigEndian.Uint64(raw[12:20])
	histLen := binary.BigEndian.Uint64(raw[20:28])
	rest := raw[CombinedHeaderSize:]
	if histLen > uint64(len(rest)) || histLen < uint64(len(mvcc.HistoryMagic)+24) {
		return DecodedCombinedExport{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "export.history_len",
			"invalid VDBSTA08 history length %d (remaining %d)", histLen, len(rest))
	}
	histBytes := bytes.Clone(rest[:int(histLen)])
	if err := validateHistorySectionBounds(histBytes, boundary); err != nil {
		return DecodedCombinedExport{}, err
	}
	rest = rest[int(histLen):]

	if len(rest) < 8 {
		return DecodedCombinedExport{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.session_count",
			"truncated session_count in VDBSTA08")
	}
	sessCount := binary.BigEndian.Uint64(rest[0:8])
	rest = rest[8:]

	// Never convert an attacker-controlled count directly to int or preallocate blindly.
	if sessCount > uint64(len(rest))/CombinedSessionPrefixSize {
		return DecodedCombinedExport{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "export.session_count",
			"session_count %d impossible for remaining %d bytes", sessCount, len(rest))
	}

	var sessions []ClientSnapshot
	var prevID model.ClientID
	hasPrevID := false
	seenVersions := make(map[uint64]model.ClientID)
	var totalAccepted uint64

	for s := uint64(0); s < sessCount; s++ {
		if len(rest) < CombinedSessionPrefixSize {
			return DecodedCombinedExport{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.session",
				"truncated session header in VDBSTA08")
		}
		var cid model.ClientID
		copy(cid[:], rest[0:16])
		if cid.IsZero() {
			return DecodedCombinedExport{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.client_id",
				"zero client_id in VDBSTA08")
		}
		if hasPrevID && bytes.Compare(cid[:], prevID[:]) <= 0 {
			return DecodedCombinedExport{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.client_order",
				"non-strictly-increasing or duplicate client_id in VDBSTA08")
		}
		prevID = cid
		hasPrevID = true

		last := binary.BigEndian.Uint64(rest[16:24])
		recCount := binary.BigEndian.Uint64(rest[24:32])
		rest = rest[CombinedSessionPrefixSize:]

		if last == 0 || recCount != last {
			return DecodedCombinedExport{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "export.record_count",
				"client %s last=%d recCount=%d mismatch", cid.String(), last, recCount)
		}
		minRecSize := uint64(CombinedAcceptedPrefixSize + AcceptedResultSize)
		if recCount > uint64(len(rest))/minRecSize {
			return DecodedCombinedExport{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "export.record_count",
				"client %s recCount %d exceeds remaining bytes", cid.String(), recCount)
		}

		recs := make([]Record, 0, int(recCount))
		var prevOrigVer uint64
		for i := uint64(0); i < recCount; i++ {
			if len(rest) < CombinedAcceptedPrefixSize {
				return DecodedCombinedExport{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.record",
					"truncated accepted record header in VDBSTA08")
			}
			seq := model.Sequence(binary.BigEndian.Uint64(rest[0:8]))
			var fp model.Fingerprint
			copy(fp[:], rest[8:40])
			origVer := binary.BigEndian.Uint64(rest[40:48])
			resLen := binary.BigEndian.Uint32(rest[48:52])
			rest = rest[CombinedAcceptedPrefixSize:]

			if uint64(seq) != i+1 {
				return DecodedCombinedExport{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "export.sequence",
					"client %s non-contiguous sequence %d (expected %d)", cid.String(), seq, i+1)
			}
			if origVer == 0 || origVer > boundary || origVer <= prevOrigVer {
				return DecodedCombinedExport{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "export.original_version",
					"client %s seq %d invalid original_version %d (prev=%d cutoff=%d)", cid.String(), seq, origVer, prevOrigVer, boundary)
			}
			if owner, dup := seenVersions[origVer]; dup {
				return DecodedCombinedExport{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "export.original_version",
					"original_version %d duplicated between %s and %s", origVer, owner.String(), cid.String())
			}
			if resLen != AcceptedResultSize {
				return DecodedCombinedExport{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "export.result_len",
					"result length %d != %d", resLen, AcceptedResultSize)
			}
			if uint64(len(rest)) < uint64(resLen) {
				return DecodedCombinedExport{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.result_bytes",
					"truncated result bytes in VDBSTA08")
			}
			resBytes := bytes.Clone(rest[:int(resLen)])
			rest = rest[int(resLen):]

			decRes, err := DecodeAcceptedResult(resBytes)
			if err != nil {
				return DecodedCombinedExport{}, err
			}
			if decRes.ClientID != cid || decRes.Sequence != seq || decRes.Fingerprint != fp || decRes.OriginalVersion != origVer {
				return DecodedCombinedExport{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.result_binding",
					"VDBRES01 identity/version/fingerprint disagrees with VDBSTA08 record header")
			}
			seenVersions[origVer] = cid
			prevOrigVer = origVer
			recs = append(recs, Record{
				Sequence:        seq,
				Fingerprint:     fp,
				OriginalVersion: origVer,
				ResultBytes:     resBytes,
			})
			totalAccepted++
		}
		sessions = append(sessions, ClientSnapshot{
			ClientID: cid,
			Last:     last,
			Records:  recs,
		})
	}

	if len(rest) != 0 {
		return DecodedCombinedExport{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "export.trailing_bytes",
			"unexpected %d trailing bytes in VDBSTA08", len(rest))
	}
	return DecodedCombinedExport{
		BoundaryVersion:     boundary,
		ApplicationEpoch:    epoch,
		HistoryBytes:        histBytes,
		SessionCount:        sessCount,
		AcceptedRecordCount: totalAccepted,
		Sessions:            sessions,
		SHA256:              sha256.Sum256(raw),
	}, nil
}

func validateHistorySectionBounds(hist []byte, wantBoundary uint64) error {
	mLen := len(mvcc.HistoryMagic)
	if len(hist) < mLen+24 {
		return model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.history", "history section too short")
	}
	if string(hist[0:mLen]) != mvcc.HistoryMagic {
		return model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.history_magic", "invalid VDB-HISTORY-01 magic")
	}
	b := binary.BigEndian.Uint64(hist[mLen : mLen+8])
	if b != wantBoundary {
		return model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "export.history_boundary",
			"history boundary %d != combined boundary %d", b, wantBoundary)
	}
	floor := binary.BigEndian.Uint64(hist[mLen+8 : mLen+16])
	if floor > wantBoundary {
		return model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.history_floor", "history retention floor exceeds boundary")
	}
	keyCount := binary.BigEndian.Uint64(hist[mLen+16 : mLen+24])
	rest := hist[mLen+24:]
	if keyCount > uint64(len(rest))/12 {
		return model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.history_keys", "history key count impossible for section length")
	}
	var prevKey []byte
	for k := uint64(0); k < keyCount; k++ {
		if len(rest) < 4 {
			return model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.history_key", "truncated key length")
		}
		kLen := binary.BigEndian.Uint32(rest[0:4])
		rest = rest[4:]
		if kLen == 0 || uint64(len(rest)) < uint64(kLen)+8 {
			return model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.history_key", "invalid or truncated history key")
		}
		key := rest[:int(kLen)]
		if prevKey != nil && bytes.Compare(key, prevKey) <= 0 {
			return model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.history_order", "non-strictly-increasing history key order")
		}
		prevKey = key
		rest = rest[int(kLen):]
		recCount := binary.BigEndian.Uint64(rest[0:8])
		rest = rest[8:]
		if recCount == 0 || recCount > uint64(len(rest))/13 {
			return model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.history_recs", "invalid history record count")
		}
		var prevVer uint64
		for r := uint64(0); r < recCount; r++ {
			if len(rest) < 13 {
				return model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.history_rec", "truncated history record")
			}
			ver := binary.BigEndian.Uint64(rest[0:8])
			kind := mvcc.RecordKind(rest[8])
			vLen := binary.BigEndian.Uint32(rest[9:13])
			rest = rest[13:]
			if ver == 0 || ver > wantBoundary || ver <= prevVer {
				return model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.history_ver", "invalid or non-monotonic history record version")
			}
			prevVer = ver
			if kind == mvcc.KindDelete {
				if vLen != 0 {
					return model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.history_val", "tombstone cannot carry value bytes")
				}
			} else if kind != mvcc.KindPut {
				return model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.history_kind", "unknown history record kind")
			}
			if uint64(len(rest)) < uint64(vLen) {
				return model.NewError(model.ErrCorruption, model.CategoryCorruption, "export.history_val", "truncated history record value")
			}
			rest = rest[int(vLen):]
		}
	}
	if len(rest) != 0 {
		return model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "export.history_trailing",
			"unexpected %d trailing bytes inside history section", len(rest))
	}
	return nil
}

type countingHashWriter struct {
	dst     io.Writer
	hasher  hash.Hash
	summary *CombinedExportSummary
	total   uint64
}

func (c *countingHashWriter) Write(p []byte) (int, error) {
	if c.summary.BytesWritten > math.MaxUint64-uint64(len(p)) {
		return 0, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "export.bytes", "byte counter overflow")
	}
	n, err := c.dst.Write(p)
	if n > 0 && n <= len(p) {
		_, _ = c.hasher.Write(p[:n])
		c.summary.BytesWritten += uint64(n)
	}
	return n, err
}

func streamWrite(w io.Writer, hasher hash.Hash, summary *CombinedExportSummary, buf []byte, total uint64) error {
	written := 0
	zero := 0
	for written < len(buf) {
		n, err := w.Write(buf[written:])
		if n < 0 || n > len(buf)-written {
			return model.FormatCodedError(model.ErrIO, model.CategoryStorage, "export.write",
				"writer returned invalid count %d for remaining %d", n, len(buf)-written)
		}
		if n > 0 {
			_, _ = hasher.Write(buf[written : written+n])
			summary.BytesWritten += uint64(n)
			written += n
			zero = 0
		}
		if err != nil {
			return model.WrapError(model.ErrIO, model.CategoryStorage, "export.write",
				fmt.Sprintf("combined export write failed after %d of %d bytes", summary.BytesWritten, total), err)
		}
		if n == 0 {
			zero++
			if zero > 8 {
				return model.FormatCodedError(model.ErrIO, model.CategoryStorage, "export.write",
					"combined export writer made zero progress after %d of %d bytes", summary.BytesWritten, total)
			}
		}
	}
	return nil
}
