// Package snapshot implements VerityDB's Phase 10 canonical VDBSNP01 recovery
// snapshot envelope, streaming encoder/decoder, cross-section semantic validator,
// and isolated immutable combined-root import builder.
package snapshot

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"hash"
	"hash/crc32"
	"io"
	"math"

	"veritydb/internal/model"
	"veritydb/internal/session"
	"veritydb/internal/storage/mvcc"
	"veritydb/internal/transport/wire"
)

const (
	// Magic identifies the canonical uncompressed VDBSNP01 recovery snapshot envelope.
	Magic = "VDBSNP01"
	// FormatVersion1 is the sole snapshot envelope format version in Phase 10.
	FormatVersion1 uint16 = 1
	// HeaderSize is the fixed big-endian header length (128 bytes).
	HeaderSize = 128
	// TrailerSize is the trailing SHA-256 integrity digest length (32 bytes).
	TrailerSize = 32
	// MinCombinedStateSize is 28 (VDBSTA08 hdr) + 38 (empty VDB-HISTORY-01) + 8 (sess count).
	MinCombinedStateSize = 74

	// Operational defaults (FTTDB-P10-01 §2.3).
	DefaultMaxImageBytes       uint64 = 256 << 20 // 256 MiB
	DefaultStagingQuotaBytes   uint64 = 512 << 20 // 512 MiB
	DefaultMaxDecodedRootBytes uint64 = 768 << 20 // 768 MiB
	DefaultChunkBytes                 = 1 << 20   // 1 MiB
	MaxChunkBytes                     = wire.DefaultMaxSnapshotChunkBytes
)

var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

func crc32c(data []byte) uint32 {
	return crc32.Checksum(data, castagnoliTable)
}

func isZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

// Header captures the decoded fixed 128-byte VDBSNP01 envelope metadata.
type Header struct {
	Version          uint16
	Epoch            uint16
	LastIndex        uint64
	LastTerm         uint64
	HistoryFloor     uint64
	ClusterLen       uint16
	BodyLen          uint64
	VoterSetDigest   [32]byte
	LogicalBodyHash  [32]byte
	TotalImageLength uint64
	HeaderCRC        uint32
}

// ImageSummary describes a complete verified VDBSNP01 image across all digest domains.
type ImageSummary struct {
	Header
	ClusterID           []byte
	WireImageSHA256     [32]byte // SHA-256 over all N bytes including trailer
	TrailerSHA256       [32]byte // SHA-256 over bytes 0..(N-32)
	SessionCount        uint64
	AcceptedRecordCount uint64
	HistoryBytes        uint64
	HistoryKeyCount     uint64
	HistoryRecordCount  uint64
}

// EncodeOptions configures identity, boundary term, and operational limits for encoding.
type EncodeOptions struct {
	ClusterID      []byte
	VoterSetDigest [32]byte
	Boundary       uint64
	Term           uint64
	MaxImageBytes  uint64
}

// EncodeCombinedTo streams a canonical VDBSNP01 image at exact cutoff opts.Boundary
// from an immutable (root, sessions) pair using two-pass length/digest computation
// (never buffers the full image in memory).
func EncodeCombinedTo(w io.Writer, root *mvcc.Root, tbl *session.Table, opts EncodeOptions) (ImageSummary, error) {
	if w == nil {
		return ImageSummary{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "snapshot.writer", "nil writer")
	}
	if root == nil {
		return ImageSummary{}, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "snapshot.root", "nil MVCC root")
	}
	if tbl == nil {
		tbl = session.NewTable()
	}
	if len(opts.ClusterID) < 1 || len(opts.ClusterID) > wire.MaxIdentityBytes {
		return ImageSummary{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "snapshot.cluster_id",
			"cluster_id length %d must be in 1..%d", len(opts.ClusterID), wire.MaxIdentityBytes)
	}
	if isZero(opts.VoterSetDigest[:]) {
		return ImageSummary{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "snapshot.voter_digest",
			"voter_set_digest must not be zero")
	}
	if (opts.Boundary == 0) != (opts.Term == 0) {
		return ImageSummary{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "snapshot.boundary",
			"snapshot boundary index and term must both be zero or both positive")
	}
	if opts.Boundary > root.Version() {
		return ImageSummary{}, model.FormatCodedError(model.ErrVersionNotApplied, model.CategoryConsistency, "snapshot.boundary",
			"capture boundary %d exceeds root version %d", opts.Boundary, root.Version())
	}
	maxImg := opts.MaxImageBytes
	if maxImg == 0 {
		maxImg = DefaultMaxImageBytes
	}
	if maxImg > math.MaxInt {
		maxImg = math.MaxInt
	}
	maxExp := int(maxImg)

	// Pass 1: stream VDBSTA08 into io.Discard to compute exact length L and logical SHA-256.
	pass1, err := session.ExportCombinedStateTo(io.Discard, root, tbl, opts.Boundary, maxExp)
	if err != nil {
		return ImageSummary{}, err
	}
	if pass1.BytesWritten < MinCombinedStateSize {
		return ImageSummary{}, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "snapshot.body_len",
			"VDBSTA08 body length %d below minimum %d", pass1.BytesWritten, MinCombinedStateSize)
	}

	kLen := uint64(len(opts.ClusterID))
	totalN, err := checkedTotalImageLen(kLen, pass1.BytesWritten)
	if err != nil {
		return ImageSummary{}, err
	}
	if totalN > maxImg {
		return ImageSummary{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "snapshot.size",
			"encoded snapshot size %d exceeds operational cap %d", totalN, maxImg)
	}

	hdr := Header{
		Version:          FormatVersion1,
		Epoch:            session.SemanticsEpoch8,
		LastIndex:        opts.Boundary,
		LastTerm:         opts.Term,
		HistoryFloor:     0,
		ClusterLen:       uint16(kLen),
		BodyLen:          pass1.BytesWritten,
		VoterSetDigest:   opts.VoterSetDigest,
		LogicalBodyHash:  pass1.SHA256,
		TotalImageLength: totalN,
	}
	var hdrBuf [HeaderSize]byte
	copy(hdrBuf[0:8], Magic)
	binary.BigEndian.PutUint16(hdrBuf[8:10], hdr.Version)
	binary.BigEndian.PutUint16(hdrBuf[10:12], hdr.Epoch)
	// bytes 12..15 flags remain 0
	binary.BigEndian.PutUint64(hdrBuf[16:24], hdr.LastIndex)
	binary.BigEndian.PutUint64(hdrBuf[24:32], hdr.LastTerm)
	binary.BigEndian.PutUint64(hdrBuf[32:40], hdr.HistoryFloor)
	binary.BigEndian.PutUint16(hdrBuf[40:42], hdr.ClusterLen)
	// bytes 42..43 reserved remain 0
	binary.BigEndian.PutUint64(hdrBuf[44:52], hdr.BodyLen)
	copy(hdrBuf[52:84], hdr.VoterSetDigest[:])
	copy(hdrBuf[84:116], hdr.LogicalBodyHash[:])
	binary.BigEndian.PutUint64(hdrBuf[116:124], hdr.TotalImageLength)
	hdr.HeaderCRC = crc32c(hdrBuf[0:124])
	binary.BigEndian.PutUint32(hdrBuf[124:128], hdr.HeaderCRC)

	trailerHash := sha256.New()
	wireHash := sha256.New()
	multi := io.MultiWriter(w, trailerHash, wireHash)

	if err := writeAllChecked(multi, hdrBuf[:]); err != nil {
		return ImageSummary{}, err
	}
	if err := writeAllChecked(multi, opts.ClusterID); err != nil {
		return ImageSummary{}, err
	}

	// Pass 2: stream exact same VDBSTA08 bytes from the same immutable root.
	cw := &countingPassWriter{w: multi}
	pass2, err := session.ExportCombinedStateTo(cw, root, tbl, opts.Boundary, maxExp)
	if err != nil {
		return ImageSummary{}, err
	}
	if pass2.BytesWritten != pass1.BytesWritten || pass2.SHA256 != pass1.SHA256 || cw.n != pass1.BytesWritten {
		return ImageSummary{}, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "snapshot.pass_mismatch",
			"second snapshot encoding pass disagreed with first pass length or digest")
	}

	var trailer [TrailerSize]byte
	copy(trailer[:], trailerHash.Sum(nil))
	if err := writeAllChecked(w, trailer[:]); err != nil {
		return ImageSummary{}, err
	}
	wireHash.Write(trailer[:])

	var wireDig [32]byte
	copy(wireDig[:], wireHash.Sum(nil))

	return ImageSummary{
		Header:              hdr,
		ClusterID:           bytes.Clone(opts.ClusterID),
		WireImageSHA256:     wireDig,
		TrailerSHA256:       trailer,
		SessionCount:        pass2.SessionCount,
		AcceptedRecordCount: pass2.AcceptedRecordCount,
		HistoryBytes:        pass2.HistoryBytes,
	}, nil
}

func checkedTotalImageLen(kLen, bodyLen uint64) (uint64, error) {
	total := uint64(HeaderSize)
	var err error
	if total, err = mvcc.CheckedAddUint64(total, kLen); err != nil {
		return 0, err
	}
	if total, err = mvcc.CheckedAddUint64(total, bodyLen); err != nil {
		return 0, err
	}
	return mvcc.CheckedAddUint64(total, TrailerSize)
}

type countingPassWriter struct {
	w io.Writer
	n uint64
}

func (c *countingPassWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	if n < 0 || n > len(p) {
		return n, model.NewError(model.ErrIO, model.CategoryStorage, "snapshot.write", "invalid write return count")
	}
	c.n += uint64(n)
	if err != nil {
		return n, err
	}
	if n != len(p) {
		return n, io.ErrShortWrite
	}
	return n, nil
}

func writeAllChecked(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if n < 0 || n > len(p) {
			return model.NewError(model.ErrIO, model.CategoryStorage, "snapshot.write", "invalid write byte count")
		}
		p = p[n:]
		if err != nil {
			return model.WrapError(model.ErrIO, model.CategoryStorage, "snapshot.write", "snapshot write failed", err)
		}
		if n == 0 {
			return model.NewError(model.ErrIO, model.CategoryStorage, "snapshot.write", "zero-progress snapshot write")
		}
	}
	return nil
}

// ParseHeader strictly validates the 128-byte VDBSNP01 header without allocating variable payload buffers.
func ParseHeader(raw []byte, maxImageBytes uint64) (Header, error) {
	if len(raw) != HeaderSize {
		return Header{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "snapshot.header",
			"header length %d != %d", len(raw), HeaderSize)
	}
	if string(raw[0:8]) != Magic {
		return Header{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "snapshot.magic",
			"invalid VDBSNP01 magic")
	}
	wantCRC := binary.BigEndian.Uint32(raw[124:128])
	if gotCRC := crc32c(raw[0:124]); gotCRC != wantCRC {
		return Header{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "snapshot.header_crc",
			"header CRC32C mismatch: got %#08x want %#08x", gotCRC, wantCRC)
	}
	ver := binary.BigEndian.Uint16(raw[8:10])
	if ver != FormatVersion1 {
		return Header{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "snapshot.version",
			"unsupported VDBSNP01 format version %d", ver)
	}
	epoch := binary.BigEndian.Uint16(raw[10:12])
	if epoch != session.SemanticsEpoch8 {
		return Header{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "snapshot.epoch",
			"unsupported semantics epoch %d (want %d)", epoch, session.SemanticsEpoch8)
	}
	if !isZero(raw[12:16]) {
		return Header{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "snapshot.flags",
			"non-zero reserved flags in VDBSNP01 header")
	}
	lastIdx := binary.BigEndian.Uint64(raw[16:24])
	lastTerm := binary.BigEndian.Uint64(raw[24:32])
	if (lastIdx == 0) != (lastTerm == 0) {
		return Header{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "snapshot.boundary",
			"snapshot last_index and last_term must both be zero or both positive")
	}
	floor := binary.BigEndian.Uint64(raw[32:40])
	if floor != 0 {
		return Header{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "snapshot.floor",
			"non-zero history floor %d unsupported prior to compaction", floor)
	}
	kLen := binary.BigEndian.Uint16(raw[40:42])
	if kLen < 1 || kLen > wire.MaxIdentityBytes {
		return Header{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "snapshot.cluster_len",
			"cluster_id length %d out of bounds (1..%d)", kLen, wire.MaxIdentityBytes)
	}
	if !isZero(raw[42:44]) {
		return Header{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "snapshot.reserved",
			"non-zero reserved bytes in VDBSNP01 header")
	}
	bodyLen := binary.BigEndian.Uint64(raw[44:52])
	if bodyLen < MinCombinedStateSize {
		return Header{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "snapshot.body_len",
			"combined state length %d below minimum %d", bodyLen, MinCombinedStateSize)
	}
	var h Header
	h.Version = ver
	h.Epoch = epoch
	h.LastIndex = lastIdx
	h.LastTerm = lastTerm
	h.HistoryFloor = floor
	h.ClusterLen = kLen
	h.BodyLen = bodyLen
	copy(h.VoterSetDigest[:], raw[52:84])
	if isZero(h.VoterSetDigest[:]) {
		return Header{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "snapshot.voter_digest",
			"all-zero voter-set digest in snapshot header")
	}
	copy(h.LogicalBodyHash[:], raw[84:116])
	h.TotalImageLength = binary.BigEndian.Uint64(raw[116:124])
	h.HeaderCRC = wantCRC

	expectedTotal, err := checkedTotalImageLen(uint64(kLen), bodyLen)
	if err != nil {
		return Header{}, err
	}
	if h.TotalImageLength != expectedTotal {
		return Header{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "snapshot.total_len",
			"header total_len %d != computed %d", h.TotalImageLength, expectedTotal)
	}
	if maxImageBytes == 0 {
		maxImageBytes = DefaultMaxImageBytes
	}
	if h.TotalImageLength > maxImageBytes {
		return Header{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "snapshot.size",
			"declared snapshot length %d exceeds operational cap %d", h.TotalImageLength, maxImageBytes)
	}
	return h, nil
}

// hashTeeReader hashes bytes read through it into one or more hashes.
type hashTeeReader struct {
	r io.Reader
	h hash.Hash
}

func (t *hashTeeReader) Read(p []byte) (int, error) {
	n, err := t.r.Read(p)
	if n > 0 {
		t.h.Write(p[:n])
	}
	return n, err
}

func fmtErr(field, format string, args ...any) error {
	return model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, field, format, args...)
}
