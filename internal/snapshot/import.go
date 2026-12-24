package snapshot

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"io"

	"veritydb/internal/model"
	"veritydb/internal/session"
	"veritydb/internal/storage/mvcc"
)

// DecodeOptions configures identity, digest, and memory bounds for decoding a VDBSNP01 stream.
type DecodeOptions struct {
	ExpectedClusterID      []byte
	ExpectedVoterSetDigest [32]byte
	ExpectedWireSHA256     *[32]byte // optional; verified over all N bytes when non-nil
	ExpectedBoundary       *uint64   // optional; verified against header LastIndex
	ExpectedTerm           *uint64   // optional; verified against header LastTerm
	MaxImageBytes          uint64
	MaxDecodedRootBytes    uint64
	Limits                 model.Limits
}

// DecodedSnapshot holds a fully validated, private, immutable combined root candidate
// and its verified envelope metadata. Nothing has been published or selected.
type DecodedSnapshot struct {
	Summary  ImageSummary
	Root     *mvcc.Root
	Sessions *session.Table
}

// DecodeAndBuild streams and strictly validates a VDBSNP01 byte stream into a private
// immutable (*mvcc.Root, *session.Table) pair, verifying:
//   - Header CRC32C, version, epoch, flags, reserved bytes, checked length equation, operational caps
//   - Exact cluster ID and voter-set digest match
//   - Exact EOF with zero trailing bytes
//   - Logical body SHA-256, trailer SHA-256, and optional expected whole-image wire SHA-256
//   - Full MVCC history invariants (strict bytewise keys, strict versions <= S, no tombstone payload, etc.)
//   - Full session invariants (strict bytewise clients, contiguous sequences, VDBRES01 coherence)
//   - Cross-section semantic consistency (effective mutation count per version matches accepted OK results;
//     zero mutations at rejected or unknown versions)
//   - Independent re-export digest verification on the constructed candidate root!
func DecodeAndBuild(r io.Reader, opts DecodeOptions) (*DecodedSnapshot, error) {
	if r == nil {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "snapshot.reader", "nil reader")
	}
	lim := opts.Limits
	if lim == (model.Limits{}) {
		lim = model.DefaultLimits()
	}
	maxImg := opts.MaxImageBytes
	if maxImg == 0 {
		maxImg = DefaultMaxImageBytes
	}
	maxRoot := opts.MaxDecodedRootBytes
	if maxRoot == 0 {
		maxRoot = DefaultMaxDecodedRootBytes
	}

	var hdrBuf [HeaderSize]byte
	if _, err := io.ReadFull(r, hdrBuf[:]); err != nil {
		return nil, model.WrapError(model.ErrCorruption, model.CategoryCorruption, "snapshot.header",
			"truncated or unreadable VDBSNP01 header", err)
	}
	hdr, err := ParseHeader(hdrBuf[:], maxImg)
	if err != nil {
		return nil, err
	}
	if opts.ExpectedBoundary != nil && hdr.LastIndex != *opts.ExpectedBoundary {
		return nil, fmtErr("snapshot.boundary", "snapshot index %d != expected %d", hdr.LastIndex, *opts.ExpectedBoundary)
	}
	if opts.ExpectedTerm != nil && hdr.LastTerm != *opts.ExpectedTerm {
		return nil, fmtErr("snapshot.term", "snapshot term %d != expected %d", hdr.LastTerm, *opts.ExpectedTerm)
	}
	if !isZero(opts.ExpectedVoterSetDigest[:]) && hdr.VoterSetDigest != opts.ExpectedVoterSetDigest {
		return nil, fmtErr("snapshot.voter_digest", "snapshot voter-set digest mismatches configured cluster")
	}

	trailerHash := sha256.New()
	wireHash := sha256.New()
	trailerHash.Write(hdrBuf[:])
	wireHash.Write(hdrBuf[:])

	clusterBuf := make([]byte, hdr.ClusterLen)
	if _, err := io.ReadFull(r, clusterBuf); err != nil {
		return nil, model.WrapError(model.ErrCorruption, model.CategoryCorruption, "snapshot.cluster_id",
			"truncated cluster_id bytes", err)
	}
	if len(opts.ExpectedClusterID) > 0 && !bytes.Equal(clusterBuf, opts.ExpectedClusterID) {
		return nil, fmtErr("snapshot.cluster_id", "snapshot cluster_id mismatches configured cluster")
	}
	trailerHash.Write(clusterBuf)
	wireHash.Write(clusterBuf)

	// Read exact L body bytes through bounded limited reader while hashing logical/trailer/wire domains.
	bodyHash := sha256.New()
	bodyReader := io.LimitReader(r, int64(hdr.BodyLen))
	bodyBuf := make([]byte, hdr.BodyLen)
	if _, err := io.ReadFull(bodyReader, bodyBuf); err != nil {
		return nil, model.WrapError(model.ErrCorruption, model.CategoryCorruption, "snapshot.body",
			"truncated or unreadable VDBSTA08 body", err)
	}
	bodyHash.Write(bodyBuf)
	trailerHash.Write(bodyBuf)
	wireHash.Write(bodyBuf)

	var gotLogical [32]byte
	copy(gotLogical[:], bodyHash.Sum(nil))
	if gotLogical != hdr.LogicalBodyHash {
		return nil, fmtErr("snapshot.logical_digest", "VDBSTA08 logical SHA-256 mismatches header")
	}

	// Verify 32-byte trailer SHA-256 over header + cluster + body.
	var gotTrailer [TrailerSize]byte
	if _, err := io.ReadFull(r, gotTrailer[:]); err != nil {
		return nil, model.WrapError(model.ErrCorruption, model.CategoryCorruption, "snapshot.trailer",
			"truncated snapshot trailer", err)
	}
	var wantTrailer [TrailerSize]byte
	copy(wantTrailer[:], trailerHash.Sum(nil))
	if gotTrailer != wantTrailer {
		return nil, fmtErr("snapshot.trailer", "snapshot trailer SHA-256 mismatch")
	}
	wireHash.Write(gotTrailer[:])

	// Ensure exact EOF (no trailing junk bytes!).
	var extra [1]byte
	nExtra, extraErr := r.Read(extra[:])
	if nExtra > 0 {
		return nil, fmtErr("snapshot.eof", "unexpected trailing bytes after snapshot trailer")
	}
	if extraErr != nil && extraErr != io.EOF {
		return nil, model.WrapError(model.ErrIO, model.CategoryStorage, "snapshot.eof",
			"error checking EOF after snapshot trailer", extraErr)
	}

	var gotWire [32]byte
	copy(gotWire[:], wireHash.Sum(nil))
	if opts.ExpectedWireSHA256 != nil && gotWire != *opts.ExpectedWireSHA256 {
		return nil, fmtErr("snapshot.wire_digest", "whole-image wire SHA-256 mismatch")
	}

	// Parse VDBSTA08 body strictly and construct isolated immutable root + session table.
	keys, hRecCount, histBytesLen, sessSnaps, accRecCount, err := parseVDBSTA08Strict(bodyBuf, hdr.LastIndex, lim, maxRoot)
	if err != nil {
		return nil, err
	}

	// Cross-section semantic consistency check (FTTDB-P10-01 §3.2):
	// count effective mutations per version and verify exact agreement with accepted OK results.
	if err := validateCrossSectionSemantics(keys, sessSnaps); err != nil {
		return nil, err
	}

	candRoot, err := mvcc.NewRootFromHistory(hdr.LastIndex, 0, keys)
	if err != nil {
		return nil, err
	}
	candSess, err := session.NewTableFromSnapshots(hdr.LastIndex, sessSnaps)
	if err != nil {
		return nil, err
	}

	// Independent canonical round-trip check: re-exporting candidate at S must match LogicalBodyHash!
	reExp, err := session.ExportCombinedStateTo(io.Discard, candRoot, candSess, hdr.LastIndex, int(maxImg))
	if err != nil {
		return nil, model.WrapError(model.ErrInvariantViolation, model.CategoryInternal, "snapshot.roundtrip",
			"failed re-exporting candidate snapshot root", err)
	}
	if reExp.BytesWritten != hdr.BodyLen || reExp.SHA256 != hdr.LogicalBodyHash {
		return nil, model.NewError(model.ErrCorruption, model.CategoryCorruption, "snapshot.roundtrip",
			"re-exported candidate VDBSTA08 disagrees with snapshot body length or digest")
	}

	return &DecodedSnapshot{
		Summary: ImageSummary{
			Header:              hdr,
			ClusterID:           clusterBuf,
			WireImageSHA256:     gotWire,
			TrailerSHA256:       gotTrailer,
			SessionCount:        uint64(len(sessSnaps)),
			AcceptedRecordCount: accRecCount,
			HistoryBytes:        histBytesLen,
			HistoryKeyCount:     uint64(len(keys)),
			HistoryRecordCount:  hRecCount,
		},
		Root:     candRoot,
		Sessions: candSess,
	}, nil
}

func parseVDBSTA08Strict(body []byte, expectedBoundary uint64, lim model.Limits, maxRootBytes uint64) (
	keys []mvcc.KeyHistory,
	histRecCount uint64,
	histLen uint64,
	snaps []session.ClientSnapshot,
	accRecCount uint64,
	err error,
) {
	if len(body) < session.CombinedHeaderSize+8 {
		return nil, 0, 0, nil, 0, fmtErr("vdbsta08.header", "body shorter than VDBSTA08 minimum")
	}
	if string(body[0:8]) != session.CombinedExportMagic {
		return nil, 0, 0, nil, 0, fmtErr("vdbsta08.magic", "invalid VDBSTA08 magic")
	}
	expVer := binary.BigEndian.Uint16(body[8:10])
	if expVer != session.CombinedExportVersion1 {
		return nil, 0, 0, nil, 0, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "vdbsta08.version",
			"unsupported VDBSTA08 version %d", expVer)
	}
	epoch := binary.BigEndian.Uint16(body[10:12])
	if epoch != session.SemanticsEpoch8 {
		return nil, 0, 0, nil, 0, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "vdbsta08.epoch",
			"unsupported VDBSTA08 epoch %d", epoch)
	}
	innerBoundary := binary.BigEndian.Uint64(body[12:20])
	if innerBoundary != expectedBoundary {
		return nil, 0, 0, nil, 0, fmtErr("vdbsta08.boundary", "inner boundary %d != header %d", innerBoundary, expectedBoundary)
	}
	histLen = binary.BigEndian.Uint64(body[20:28])
	rest := body[session.CombinedHeaderSize:]
	if histLen < uint64(len(mvcc.HistoryMagic)+24) || histLen > uint64(len(rest)) {
		return nil, 0, 0, nil, 0, fmtErr("vdbsta08.history_len", "invalid history_len %d (remaining %d)", histLen, len(rest))
	}
	histBytes := rest[:int(histLen)]
	rest = rest[int(histLen):]

	var memUsed uint64
	addMem := func(n uint64) error {
		if n > maxRootBytes || memUsed > maxRootBytes-n {
			return model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "snapshot.decoded_memory",
				"decoded root memory estimate exceeds budget %d", maxRootBytes)
		}
		memUsed += n
		return nil
	}

	// Parse VDB-HISTORY-01 section.
	if string(histBytes[0:14]) != mvcc.HistoryMagic {
		return nil, 0, 0, nil, 0, fmtErr("history.magic", "invalid VDB-HISTORY-01 magic")
	}
	hBound := binary.BigEndian.Uint64(histBytes[14:22])
	hFloor := binary.BigEndian.Uint64(histBytes[22:30])
	keyCount := binary.BigEndian.Uint64(histBytes[30:38])
	if hBound != expectedBoundary {
		return nil, 0, 0, nil, 0, fmtErr("history.boundary", "history boundary %d != %d", hBound, expectedBoundary)
	}
	if hFloor != 0 {
		return nil, 0, 0, nil, 0, fmtErr("history.floor", "history floor %d != 0", hFloor)
	}
	hPos := 38
	const minKeyBytes = 4 + 1 + 8 + 8 + 1 + 4
	if keyCount > uint64(len(histBytes)-hPos)/minKeyBytes {
		return nil, 0, 0, nil, 0, fmtErr("history.key_count", "implausible key count %d", keyCount)
	}
	keys = make([]mvcc.KeyHistory, 0, int(keyCount))
	var prevKey []byte
	for i := uint64(0); i < keyCount; i++ {
		if len(histBytes)-hPos < 4 {
			return nil, 0, 0, nil, 0, fmtErr("history.key_len", "truncated key length")
		}
		kLen := binary.BigEndian.Uint32(histBytes[hPos : hPos+4])
		hPos += 4
		if kLen == 0 || kLen > uint32(lim.MaxKeyBytes) || uint64(kLen) > uint64(len(histBytes)-hPos) {
			return nil, 0, 0, nil, 0, fmtErr("history.key_len", "invalid key length %d", kLen)
		}
		kBytes := bytes.Clone(histBytes[hPos : hPos+int(kLen)])
		hPos += int(kLen)
		if i > 0 && bytes.Compare(kBytes, prevKey) <= 0 {
			return nil, 0, 0, nil, 0, fmtErr("history.key_order", "history keys not strictly ascending unsigned bytes")
		}
		prevKey = kBytes
		if err := addMem(uint64(kLen) + 64); err != nil {
			return nil, 0, 0, nil, 0, err
		}

		if len(histBytes)-hPos < 8 {
			return nil, 0, 0, nil, 0, fmtErr("history.rec_count", "truncated record count")
		}
		recCount := binary.BigEndian.Uint64(histBytes[hPos : hPos+8])
		hPos += 8
		if recCount == 0 || recCount > uint64(len(histBytes)-hPos)/13 {
			return nil, 0, 0, nil, 0, fmtErr("history.rec_count", "invalid record count %d", recCount)
		}
		recs := make([]mvcc.HistoryRecord, 0, int(recCount))
		var prevVer uint64
		var prevKind mvcc.RecordKind
		for j := uint64(0); j < recCount; j++ {
			if len(histBytes)-hPos < 13 {
				return nil, 0, 0, nil, 0, fmtErr("history.rec", "truncated mutation record")
			}
			ver := binary.BigEndian.Uint64(histBytes[hPos : hPos+8])
			tag := mvcc.RecordKind(histBytes[hPos+8])
			vLen := binary.BigEndian.Uint32(histBytes[hPos+9 : hPos+13])
			hPos += 13
			if ver == 0 || ver > expectedBoundary || ver <= prevVer {
				return nil, 0, 0, nil, 0, fmtErr("history.rec_version", "invalid mutation version %d (prev=%d boundary=%d)", ver, prevVer, expectedBoundary)
			}
			if tag != mvcc.KindPut && tag != mvcc.KindDelete {
				return nil, 0, 0, nil, 0, fmtErr("history.rec_tag", "unknown record tag %d", tag)
			}
			if j == 0 && tag != mvcc.KindPut {
				return nil, 0, 0, nil, 0, fmtErr("history.tombstone", "first history record must be VALUE")
			}
			if vLen > uint32(lim.MaxValueBytes) || uint64(vLen) > uint64(len(histBytes)-hPos) {
				return nil, 0, 0, nil, 0, fmtErr("history.val_len", "invalid value length %d", vLen)
			}
			var vBytes []byte
			if tag == mvcc.KindDelete {
				if prevKind == mvcc.KindDelete || vLen != 0 {
					return nil, 0, 0, nil, 0, fmtErr("history.tombstone", "adjacent tombstone or non-zero tombstone value")
				}
			} else {
				vBytes = make([]byte, vLen)
				copy(vBytes, histBytes[hPos:hPos+int(vLen)])
			}
			hPos += int(vLen)
			if err := addMem(uint64(vLen) + 48); err != nil {
				return nil, 0, 0, nil, 0, err
			}
			recs = append(recs, mvcc.HistoryRecord{Version: ver, Kind: tag, Value: vBytes})
			prevVer = ver
			prevKind = tag
			histRecCount++
		}
		keys = append(keys, mvcc.KeyHistory{Key: kBytes, Records: recs})
	}
	if hPos != len(histBytes) {
		return nil, 0, 0, nil, 0, fmtErr("history.eof", "trailing bytes inside VDB-HISTORY-01 section")
	}

	// Parse session section.
	if len(rest) < 8 {
		return nil, 0, 0, nil, 0, fmtErr("session.count", "truncated session count")
	}
	sessCount := binary.BigEndian.Uint64(rest[0:8])
	sPos := 8
	minSessBytes := uint64(session.CombinedSessionPrefixSize + session.CombinedAcceptedPrefixSize + session.AcceptedResultSize)
	if sessCount > uint64(len(rest)-sPos)/minSessBytes {
		return nil, 0, 0, nil, 0, fmtErr("session.count", "implausible session count %d", sessCount)
	}
	snaps = make([]session.ClientSnapshot, 0, int(sessCount))
	var prevCID model.ClientID
	for i := uint64(0); i < sessCount; i++ {
		if len(rest)-sPos < session.CombinedSessionPrefixSize {
			return nil, 0, 0, nil, 0, fmtErr("session.prefix", "truncated session prefix")
		}
		var cid model.ClientID
		copy(cid[:], rest[sPos:sPos+16])
		last := binary.BigEndian.Uint64(rest[sPos+16 : sPos+24])
		rCnt := binary.BigEndian.Uint64(rest[sPos+24 : sPos+32])
		sPos += session.CombinedSessionPrefixSize
		if cid.IsZero() {
			return nil, 0, 0, nil, 0, fmtErr("session.client_id", "zero client_id")
		}
		if i > 0 && bytes.Compare(cid[:], prevCID[:]) <= 0 {
			return nil, 0, 0, nil, 0, fmtErr("session.order", "client IDs not strictly ascending unsigned bytes")
		}
		prevCID = cid
		if last == 0 || rCnt != last {
			return nil, 0, 0, nil, 0, fmtErr("session.last", "session last %d != record count %d", last, rCnt)
		}
		minRecLen := uint64(session.CombinedAcceptedPrefixSize + session.AcceptedResultSize)
		if rCnt > uint64(len(rest)-sPos)/minRecLen {
			return nil, 0, 0, nil, 0, fmtErr("session.rec_count", "implausible accepted record count %d", rCnt)
		}
		recs := make([]session.Record, 0, int(rCnt))
		for j := uint64(0); j < rCnt; j++ {
			if len(rest)-sPos < session.CombinedAcceptedPrefixSize {
				return nil, 0, 0, nil, 0, fmtErr("session.rec_prefix", "truncated accepted record prefix")
			}
			seq := binary.BigEndian.Uint64(rest[sPos : sPos+8])
			var fp model.Fingerprint
			copy(fp[:], rest[sPos+8:sPos+40])
			origVer := binary.BigEndian.Uint64(rest[sPos+40 : sPos+48])
			resLen := binary.BigEndian.Uint32(rest[sPos+48 : sPos+52])
			sPos += session.CombinedAcceptedPrefixSize
			if seq != j+1 {
				return nil, 0, 0, nil, 0, fmtErr("session.seq", "non-contiguous sequence %d (want %d)", seq, j+1)
			}
			if resLen != session.AcceptedResultSize || uint64(resLen) > uint64(len(rest)-sPos) {
				return nil, 0, 0, nil, 0, fmtErr("session.res_len", "invalid canonical result length %d", resLen)
			}
			resBytes := bytes.Clone(rest[sPos : sPos+int(resLen)])
			sPos += int(resLen)
			if err := addMem(uint64(resLen) + 128); err != nil {
				return nil, 0, 0, nil, 0, err
			}
			recs = append(recs, session.Record{
				Sequence:        model.Sequence(seq),
				Fingerprint:     fp,
				OriginalVersion: origVer,
				ResultBytes:     resBytes,
			})
			accRecCount++
		}
		snaps = append(snaps, session.ClientSnapshot{ClientID: cid, Last: last, Records: recs})
	}
	if sPos != len(rest) {
		return nil, 0, 0, nil, 0, fmtErr("vdbsta08.eof", "unexpected trailing bytes inside VDBSTA08")
	}
	return keys, histRecCount, histLen, snaps, accRecCount, nil
}

// validateCrossSectionSemantics ensures every effective mutation record belongs to an
// accepted ResultOK transaction version and counts match EffectiveChanges exactly.
func validateCrossSectionSemantics(keys []mvcc.KeyHistory, snaps []session.ClientSnapshot) error {
	mutCounts := make(map[uint64]int)
	for _, kh := range keys {
		for _, r := range kh.Records {
			mutCounts[r.Version]++
		}
	}

	accepted := make(map[uint64]session.AcceptedResult)
	for _, cs := range snaps {
		for _, r := range cs.Records {
			dec, err := session.DecodeAcceptedResult(r.ResultBytes)
			if err != nil {
				return err
			}
			if _, dup := accepted[dec.OriginalVersion]; dup {
				return fmtErr("snapshot.cross_section", "duplicate original_version %d across accepted records", dec.OriginalVersion)
			}
			accepted[dec.OriginalVersion] = dec
		}
	}

	for ver, cnt := range mutCounts {
		rec, ok := accepted[ver]
		if !ok {
			return fmtErr("snapshot.cross_section", "mutation at version %d has no accepted session result", ver)
		}
		if rec.Code != model.ResultOK {
			return fmtErr("snapshot.cross_section", "rejected transaction version %d carries %d effective mutations", ver, cnt)
		}
		if rec.EffectiveChanges != cnt {
			return fmtErr("snapshot.cross_section", "version %d effective mutation count %d != accepted result %d",
				ver, cnt, rec.EffectiveChanges)
		}
	}
	for ver, rec := range accepted {
		if rec.Code == model.ResultOK && rec.EffectiveChanges != mutCounts[ver] {
			return fmtErr("snapshot.cross_section", "accepted OK version %d expects %d effective mutations, found %d",
				ver, rec.EffectiveChanges, mutCounts[ver])
		}
	}
	return nil
}

// VerifyImageFile streams and validates a VDBSNP01 file against opts (never publishes).
func VerifyImageFile(openFn func() (io.ReadCloser, error), opts DecodeOptions) (*DecodedSnapshot, error) {
	rc, err := openFn()
	if err != nil {
		return nil, err
	}
	defer func() { _ = rc.Close() }()
	return DecodeAndBuild(rc, opts)
}
