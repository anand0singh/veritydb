package journal

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"

	"veritydb/internal/model"
)

// ScanStatus classifies the terminal condition encountered by ScanReader.
type ScanStatus string

const (
	ScanCleanEOF          ScanStatus = "CLEAN_EOF"
	ScanIncompleteTail    ScanStatus = "INCOMPLETE_TAIL"
	ScanCorrupt           ScanStatus = "CORRUPT"
	ScanUnsupportedFormat ScanStatus = "UNSUPPORTED_FORMAT"
	ScanIOError           ScanStatus = "IO_ERROR"
)

// ScanResult describes the validated prefix and exact boundary classification of a journal scan.
type ScanResult struct {
	Header             Header
	Status             ScanStatus
	FileSize           int64
	ValidEndOffset     int64
	FirstInvalidOffset int64
	ValidRecords       uint64
	LastValidIndex     uint64
	DiscardBytes       int64
	Reason             string
	Err                error
}

// ScanReader performs canonical streaming validation over r (representing a journal
// whose observed size is fileSize, or -1 if unknown), invoking onRecord sequentially
// for each fully checksum-validated record. It never mutates or truncates files.
func ScanReader(r io.Reader, fileSize int64, hardMaxKey, hardMaxVal uint32, onRecord func(Record) error) ScanResult {
	return scanReader(r, fileSize, hardMaxKey, hardMaxVal, false, nil, onRecord)
}

// ScanReaderChecked is identical to ScanReader except it also invokes onHeader
// immediately after header validation before reading any frame bytes.
func ScanReaderChecked(r io.Reader, fileSize int64, hardMaxKey, hardMaxVal uint32, onHeader func(Header) error, onRecord func(Record) error) ScanResult {
	return scanReader(r, fileSize, hardMaxKey, hardMaxVal, false, onHeader, onRecord)
}

// ScanReaderV1Strict validates a journal strictly under frozen Phase 02/03 VDBLOC01 rules,
// rejecting VDBLOC02 headers and VL02/KindTxn frames without modifying bytes.
func ScanReaderV1Strict(r io.Reader, fileSize int64, hardMaxKey, hardMaxVal uint32, onRecord func(Record) error) ScanResult {
	return scanReader(r, fileSize, hardMaxKey, hardMaxVal, true, nil, onRecord)
}

func scanReader(r io.Reader, fileSize int64, hardMaxKey, hardMaxVal uint32, legacyV1Only bool, onHeader func(Header) error, onRecord func(Record) error) ScanResult {
	res := ScanResult{
		FileSize: fileSize,
	}
	if r == nil {
		res.Status = ScanIOError
		res.Reason = "nil journal reader"
		res.Err = model.NewError(model.ErrIO, model.CategoryStorage, "reader", res.Reason)
		return res
	}

	var hdrBuf [HeaderSize]byte
	nHdr, err := readExactOrEOF(r, hdrBuf[:])
	if err != nil && !errors.Is(err, io.EOF) {
		res.Status = ScanIOError
		res.Reason = "I/O error reading journal file header"
		res.Err = model.WrapError(model.ErrIO, model.CategoryStorage, "header", res.Reason, err)
		return res
	}
	if nHdr == 0 && errors.Is(err, io.EOF) {
		res.Status = ScanCorrupt
		res.Reason = "empty journal file (missing 64-byte header)"
		res.Err = model.NewError(model.ErrCorruption, model.CategoryCorruption, "header", res.Reason)
		return res
	}
	if nHdr < HeaderSize {
		res.Status = ScanCorrupt
		res.Reason = fmt.Sprintf("truncated journal file header (%d of %d bytes)", nHdr, HeaderSize)
		res.Err = model.NewError(model.ErrCorruption, model.CategoryCorruption, "header", res.Reason)
		return res
	}

	var hdr Header
	if legacyV1Only {
		hdr, err = DecodeHeaderV1(hdrBuf[:], hardMaxKey, hardMaxVal)
	} else {
		hdr, err = DecodeHeader(hdrBuf[:], hardMaxKey, hardMaxVal)
	}
	if err != nil {
		code, _ := model.ErrorCodeOf(err)
		if code == model.ErrUnsupportedVersion || code == model.ErrInvalidConfig {
			res.Status = ScanUnsupportedFormat
		} else {
			res.Status = ScanCorrupt
		}
		res.Reason = err.Error()
		res.Err = err
		return res
	}

	res.Header = hdr
	res.ValidEndOffset = HeaderSize
	res.FirstInvalidOffset = HeaderSize
	if onHeader != nil {
		if herr := onHeader(hdr); herr != nil {
			code, _ := model.ErrorCodeOf(herr)
			if code == model.ErrUnsupportedVersion || code == model.ErrInvalidConfig {
				res.Status = ScanUnsupportedFormat
			} else {
				res.Status = ScanCorrupt
			}
			res.Reason = herr.Error()
			res.Err = herr
			return res
		}
	}

	// Reuse a single bounded frame buffer sized for a valid header's max frame.
	maxFrameSize := FrameHeaderSize + int(hdr.MaxPayloadBytes) + FrameTrailerSize
	frameBuf := make([]byte, maxFrameSize)
	sawV2Frame := false

	for {
		if res.LastValidIndex == math.MaxUint64 {
			// No further frame index is representable; only exact EOF is valid.
			var probe [1]byte
			pn, perr := readExactOrEOF(r, probe[:])
			if pn == 0 && errors.Is(perr, io.EOF) {
				res.Status = ScanCleanEOF
				res.FirstInvalidOffset = res.ValidEndOffset
				return res
			}
			if perr != nil && !errors.Is(perr, io.EOF) {
				res.Status = ScanIOError
				res.Reason = "I/O error probing end of max-index journal"
				res.Err = model.WrapError(model.ErrIO, model.CategoryStorage, "frame", res.Reason, perr)
				return res
			}
			res.Status = ScanCorrupt
			res.FirstInvalidOffset = res.ValidEndOffset
			res.Reason = "bytes present after MaxUint64 record index"
			res.Err = model.NewError(model.ErrCorruption, model.CategoryCorruption, "frame.index", res.Reason)
			return res
		}

		expectedIdx := res.LastValidIndex + 1
		fhBuf := frameBuf[:FrameHeaderSize]
		nFH, err := readExactOrEOF(r, fhBuf)
		if err != nil && !errors.Is(err, io.EOF) {
			res.Status = ScanIOError
			res.FirstInvalidOffset = res.ValidEndOffset
			res.Reason = fmt.Sprintf("I/O error reading frame header at offset %d", res.ValidEndOffset)
			res.Err = model.WrapError(model.ErrIO, model.CategoryStorage, "frame.header", res.Reason, err)
			return res
		}

		if nFH == 0 && errors.Is(err, io.EOF) {
			res.Status = ScanCleanEOF
			res.FirstInvalidOffset = res.ValidEndOffset
			return res
		}

		if nFH < FrameHeaderSize {
			// Candidate partial frame header at EOF.
			res.FirstInvalidOffset = res.ValidEndOffset
			unsupported, reason := checkPartialFrameHeaderFeasibleForHeader(fhBuf[:nFH], expectedIdx, hdr, sawV2Frame)
			if reason != "" {
				if unsupported {
					res.Status = ScanUnsupportedFormat
					res.Err = model.NewError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "frame.header", reason)
				} else {
					res.Status = ScanCorrupt
					res.Err = model.NewError(model.ErrCorruption, model.CategoryCorruption, "frame.header", reason)
				}
				res.Reason = fmt.Sprintf("corrupt partial header at offset %d: %s", res.ValidEndOffset, reason)
				return res
			}
			res.DiscardBytes = computeDiscard(fileSize, res.ValidEndOffset, int64(nFH))
			res.Status = ScanIncompleteTail
			res.Reason = fmt.Sprintf("incomplete frame header at offset %d (%d of %d bytes)", res.ValidEndOffset, nFH, FrameHeaderSize)
			return res
		}

		fh, err := DecodeFrameHeaderForHeader(hdr, fhBuf, expectedIdx, sawV2Frame)
		if err != nil {
			res.FirstInvalidOffset = res.ValidEndOffset
			code, _ := model.ErrorCodeOf(err)
			if code == model.ErrUnsupportedVersion {
				res.Status = ScanUnsupportedFormat
			} else {
				res.Status = ScanCorrupt
			}
			res.Reason = fmt.Sprintf("invalid complete frame header at offset %d: %s", res.ValidEndOffset, err.Error())
			res.Err = err
			return res
		}

		needBodyAndTrailer := int(fh.PayloadLen) + FrameTrailerSize
		restBuf := frameBuf[FrameHeaderSize : FrameHeaderSize+needBodyAndTrailer]
		nBody, err := readExactOrEOF(r, restBuf)
		if err != nil && !errors.Is(err, io.EOF) {
			res.Status = ScanIOError
			res.FirstInvalidOffset = res.ValidEndOffset
			res.Reason = fmt.Sprintf("I/O error reading frame body/trailer at offset %d", res.ValidEndOffset)
			res.Err = model.WrapError(model.ErrIO, model.CategoryStorage, "frame.body", res.Reason, err)
			return res
		}

		if nBody < needBodyAndTrailer {
			res.FirstInvalidOffset = res.ValidEndOffset
			if nBody <= int(fh.PayloadLen) {
				feasible, unsupported, reason := isFeasiblePartialPayloadForHeader(hdr, fh, restBuf[:nBody])
				if !feasible {
					if unsupported {
						res.Status = ScanUnsupportedFormat
						res.Err = model.NewError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "frame.payload", reason)
					} else {
						res.Status = ScanCorrupt
						res.Err = model.NewError(model.ErrCorruption, model.CategoryCorruption, "frame.payload", reason)
					}
					res.Reason = fmt.Sprintf("corrupt partial payload at offset %d: %s", res.ValidEndOffset, reason)
					return res
				}
				res.DiscardBytes = computeDiscard(fileSize, res.ValidEndOffset, int64(FrameHeaderSize+nBody))
				res.Status = ScanIncompleteTail
				res.Reason = fmt.Sprintf("incomplete frame payload at offset %d (%d of %d payload bytes)", res.ValidEndOffset, nBody, fh.PayloadLen)
				return res
			}
			// Complete payload is present, trailer is short (1..3 bytes).
			payloadSlice := restBuf[:int(fh.PayloadLen)]
			if _, perr := DecodePayloadForHeader(hdr, fh, payloadSlice); perr != nil {
				if code, ok := model.ErrorCodeOf(perr); ok && code == model.ErrUnsupportedVersion {
					res.Status = ScanUnsupportedFormat
				} else {
					res.Status = ScanCorrupt
				}
				res.Reason = fmt.Sprintf("corrupt complete payload before short trailer at offset %d: %v", res.ValidEndOffset, perr)
				res.Err = perr
				return res
			}
			trailerPrefix := restBuf[int(fh.PayloadLen):nBody]
			if !isFeasiblePartialTrailer(frameBuf[:FrameHeaderSize+int(fh.PayloadLen)], trailerPrefix) {
				res.Status = ScanCorrupt
				res.Reason = fmt.Sprintf("partial trailer CRC mismatch at offset %d", res.ValidEndOffset)
				res.Err = model.NewError(model.ErrCorruption, model.CategoryCorruption, "frame.crc32c", res.Reason)
				return res
			}
			res.DiscardBytes = computeDiscard(fileSize, res.ValidEndOffset, int64(FrameHeaderSize+nBody))
			res.Status = ScanIncompleteTail
			res.Reason = fmt.Sprintf("incomplete frame trailer at offset %d (%d of %d trailer bytes)", res.ValidEndOffset, len(trailerPrefix), FrameTrailerSize)
			return res
		}

		// Full frame bytes are present: validate frame CRC32C and decode payload.
		bodyEnd := FrameHeaderSize + int(fh.PayloadLen)
		wantCRC := binary.BigEndian.Uint32(frameBuf[bodyEnd : bodyEnd+FrameTrailerSize])
		gotCRC := CRC32C(frameBuf[:bodyEnd])
		if wantCRC != gotCRC {
			res.Status = ScanCorrupt
			res.FirstInvalidOffset = res.ValidEndOffset
			res.Reason = fmt.Sprintf("frame checksum mismatch at offset %d: stored 0x%08x, computed 0x%08x", res.ValidEndOffset, wantCRC, gotCRC)
			res.Err = model.NewError(model.ErrCorruption, model.CategoryCorruption, "frame.crc32c", res.Reason)
			return res
		}

		rec, err := DecodePayloadForHeader(hdr, fh, frameBuf[FrameHeaderSize:bodyEnd])
		if err != nil {
			if code, ok := model.ErrorCodeOf(err); ok && code == model.ErrUnsupportedVersion {
				res.Status = ScanUnsupportedFormat
			} else {
				res.Status = ScanCorrupt
			}
			res.FirstInvalidOffset = res.ValidEndOffset
			res.Reason = fmt.Sprintf("invalid payload at offset %d: %s", res.ValidEndOffset, err.Error())
			res.Err = err
			return res
		}

		if fh.FrameVer == 2 {
			sawV2Frame = true
		}

		if onRecord != nil {
			if err := onRecord(rec); err != nil {
				res.Status = ScanCorrupt
				res.FirstInvalidOffset = res.ValidEndOffset
				res.Reason = fmt.Sprintf("replay rejected record index %d at offset %d: %v", rec.Index, res.ValidEndOffset, err)
				res.Err = err
				return res
			}
		}

		nextEnd, err := CheckedAddInt64Offset(res.ValidEndOffset, int64(FrameHeaderSize+needBodyAndTrailer))
		if err != nil {
			res.Status = ScanCorrupt
			res.FirstInvalidOffset = res.ValidEndOffset
			res.Reason = err.Error()
			res.Err = err
			return res
		}
		res.ValidEndOffset = nextEnd
		res.FirstInvalidOffset = nextEnd
		res.ValidRecords++
		res.LastValidIndex = rec.Index
	}
}

func computeDiscard(fileSize, validEnd, observedPartial int64) int64 {
	if fileSize >= validEnd {
		return fileSize - validEnd
	}
	return observedPartial
}

// readExactOrEOF fills buf unless EOF or a real I/O error occurs.
// Unlike io.ReadFull, it guards against buggy readers returning (0, nil) forever
// and never discards an error when n > 0.
func readExactOrEOF(r io.Reader, buf []byte) (int, error) {
	total := 0
	zeroReads := 0
	for total < len(buf) {
		n, err := r.Read(buf[total:])
		if n < 0 || n > len(buf)-total {
			return total, model.FormatCodedError(model.ErrIO, model.CategoryStorage, "read",
				"reader returned impossible byte count %d for remaining %d", n, len(buf)-total)
		}
		total += n
		if err != nil {
			return total, err
		}
		if n == 0 {
			zeroReads++
			if zeroReads > 8 {
				return total, model.NewError(model.ErrIO, model.CategoryStorage, "read", "reader made zero progress")
			}
		} else {
			zeroReads = 0
		}
	}
	return total, nil
}

// checkPartialFrameHeaderFeasibleForHeader returns (unsupported, reason) if the 1..23 byte
// prefix cannot be extended into a valid frame header permitted under hdr and sawV2Frame.
func checkPartialFrameHeaderFeasibleForHeader(prefix []byte, expectedIndex uint64, hdr Header, sawV2Frame bool) (bool, string) {
	n := len(prefix)
	// 0..3: Magic
	matchesV1 := hdr.Version == FormatVersion1 || (hdr.Version == FormatVersion2 && !sawV2Frame)
	matchesV2 := hdr.Version == FormatVersion2
	for i := 0; i < n && i < 4; i++ {
		if matchesV1 && prefix[i] != FrameMagic[i] {
			matchesV1 = false
		}
		if matchesV2 && prefix[i] != FrameMagicV2[i] {
			matchesV2 = false
		}
	}
	if !matchesV1 && !matchesV2 {
		if hdr.Version == FormatVersion2 && sawV2Frame && n >= 4 && string(prefix[:4]) == FrameMagic {
			return false, "legacy VL01 frame prefix prohibited after VL02 frame"
		}
		if hdr.Version == FormatVersion1 && n >= 4 && string(prefix[:4]) == FrameMagicV2 {
			return true, "VL02 transaction/v2 frame unsupported in VDBLOC01 journal"
		}
		return false, fmt.Sprintf("magic mismatch in partial frame header (len=%d)", n)
	}

	primMax, err := ComputeMaxPayloadBytes(hdr.MaxKeyBytes, hdr.MaxValueBytes)
	if err != nil {
		return false, err.Error()
	}
	allowedMaxPayload := hdr.MaxPayloadBytes
	if matchesV1 && !matchesV2 {
		allowedMaxPayload = primMax
	}

	// 4..7: PayloadLen
	if n >= 8 {
		plen := binary.BigEndian.Uint32(prefix[4:8])
		if plen < 5 || plen > allowedMaxPayload {
			return false, fmt.Sprintf("declared payload length %d outside [5, %d]", plen, allowedMaxPayload)
		}
	} else if n > 4 {
		minPL, maxPL := uint32Interval(prefix[4:n])
		if maxPL < 5 || minPL > allowedMaxPayload {
			return false, fmt.Sprintf("partial payload length interval [%d, %d] outside [5, %d]", minPL, maxPL, allowedMaxPayload)
		}
	}

	// 8..15: Index must match big-endian prefix of expectedIndex
	var wantIdx [8]byte
	binary.BigEndian.PutUint64(wantIdx[:], expectedIndex)
	for i := 8; i < n && i < 16; i++ {
		if prefix[i] != wantIdx[i-8] {
			return false, fmt.Sprintf("index prefix byte %d mismatch (got 0x%02x, expected 0x%02x for index %d)", i-8, prefix[i], wantIdx[i-8], expectedIndex)
		}
	}

	// 16: Kind (when reached, magic 0..4 and payloadLen 4..8 are complete)
	if n >= 17 {
		kind := PrimitiveKind(prefix[16])
		plen := binary.BigEndian.Uint32(prefix[4:8])
		switch kind {
		case KindPut:
			if plen < 9 || plen > primMax {
				return false, fmt.Sprintf("PUT payload length %d outside [9, %d]", plen, primMax)
			}
		case KindDelete:
			maxDel := uint64(4) + uint64(hdr.MaxKeyBytes)
			if plen < 5 || uint64(plen) > maxDel {
				return false, fmt.Sprintf("DELETE payload length %d outside [5, %d]", plen, maxDel)
			}
		case KindTxn:
			if !matchesV2 || hdr.Version != FormatVersion2 {
				return true, "KindTxn unsupported in VL01/VDBLOC01"
			}
			if plen < MinUserTxnBytes || plen > hdr.TransactionLimit {
				return false, fmt.Sprintf("TXN payload length %d outside [%d, %d]", plen, MinUserTxnBytes, hdr.TransactionLimit)
			}
		default:
			return true, fmt.Sprintf("unsupported record kind %d", kind)
		}
	}

	// 17: Flags == 0
	if n >= 18 && prefix[17] != 0 {
		return false, "non-zero flags byte in partial header"
	}
	// 18..19: Reserved == 0
	for i := 18; i < n && i < 20; i++ {
		if prefix[i] != 0 {
			return false, fmt.Sprintf("non-zero reserved byte at offset %d", i)
		}
	}
	// 20..23: HeaderCRC prefix once full 20-byte body of header is present
	if n >= 21 {
		var wantCRC [4]byte
		binary.BigEndian.PutUint32(wantCRC[:], CRC32C(prefix[:20]))
		for i := 20; i < n && i < 24; i++ {
			if prefix[i] != wantCRC[i-20] {
				return false, fmt.Sprintf("partial header CRC mismatch at byte %d", i-20)
			}
		}
	}
	return false, ""
}

func isFeasiblePartialPayloadForHeader(hdr Header, fh FrameHeader, prefix []byte) (bool, bool, string) {
	if fh.Kind == KindTxn {
		return CheckPartialTxnPayload(hdr, fh.PayloadLen, prefix)
	}
	ok, reason := isFeasiblePartialPayload(fh.Kind, fh.PayloadLen, prefix, hdr.MaxKeyBytes, hdr.MaxValueBytes)
	return ok, false, reason
}

// CheckPartialTxnPayload implements VerityDB's bounded incremental VDBC v1 prefix
// classifier. It returns (feasible, unsupported, reason) using only prefix bytes already
// read and checked remaining-byte budgets derived from payloadLen and hdr limits.
func CheckPartialTxnPayload(hdr Header, payloadLen uint32, prefix []byte) (bool, bool, string) {
	if hdr.Version != FormatVersion2 {
		return false, true, "KindTxn prefix unsupported outside VDBLOC02"
	}
	if payloadLen < MinUserTxnBytes || payloadLen > hdr.TransactionLimit {
		return false, false, fmt.Sprintf("TXN payload length %d outside [%d, %d]", payloadLen, MinUserTxnBytes, hdr.TransactionLimit)
	}
	L := uint64(payloadLen)
	n := uint64(len(prefix))
	if n == 0 {
		return true, false, ""
	}
	if n > L {
		return false, false, fmt.Sprintf("partial payload len %d exceeds declared %d", n, L)
	}

	// [0..4): EnvelopeMagic "VDBC"
	for i := uint64(0); i < n && i < 4; i++ {
		if prefix[i] != model.EnvelopeMagic[i] {
			return false, false, fmt.Sprintf("invalid VDBC magic byte %d in partial txn", i)
		}
	}
	if n <= 4 {
		return true, false, ""
	}

	// [4..6): ProtocolVersion == 1 (big-endian uint16)
	if n == 5 {
		if prefix[4] != 0x00 {
			return false, true, fmt.Sprintf("unsupported protocol version high byte 0x%02x", prefix[4])
		}
		return true, false, ""
	}
	ver := binary.BigEndian.Uint16(prefix[4:6])
	if ver != model.ProtocolVersion1 {
		return false, true, fmt.Sprintf("unsupported VDBC protocol version %d", ver)
	}
	if n == 6 {
		return true, false, ""
	}

	// [6]: CommandKind == CommandKindUserTxn (0x01)
	if model.CommandKind(prefix[6]) != model.CommandKindUserTxn {
		return false, false, fmt.Sprintf("prohibited non-user command kind 0x%02x in transaction frame", prefix[6])
	}
	if n < 23 {
		return true, false, ""
	}

	// [7..23): ClientID nonzero
	allZeroID := true
	for i := 7; i < 23; i++ {
		if prefix[i] != 0 {
			allZeroID = false
			break
		}
	}
	if allZeroID {
		return false, false, "all-zero client_id in partial txn payload"
	}
	if n < 31 {
		return true, false, ""
	}

	// [23..31): Sequence >= 1
	if binary.BigEndian.Uint64(prefix[23:31]) == 0 {
		return false, false, "zero sequence in partial txn payload"
	}
	if n == 31 {
		return true, false, ""
	}

	maxAssertBytes := uint64(1+2) + uint64(hdr.MaxKeyBytes) + uint64(4) + uint64(hdr.MaxValueBytes)
	maxMutBytes := uint64(1+2) + uint64(hdr.MaxKeyBytes) + uint64(4) + uint64(hdr.MaxValueBytes)
	maxMutTotal := uint64(hdr.MaxMutations) * maxMutBytes
	remAfterA := L - 33

	checkAssertCount := func(a uint64) bool {
		if a > uint64(hdr.MaxAssertions) {
			return false
		}
		minNeed := 4*a + 2
		if a == 0 {
			minNeed += 4 // MutationCount + at least one mutation when A == 0
		}
		maxAllow := a*maxAssertBytes + 2 + maxMutTotal
		return remAfterA >= minNeed && remAfterA <= maxAllow
	}

	// [31..33): AssertionCount
	if n == 32 {
		minA, maxA := uint16Interval(prefix[31:32])
		capA := uint64(hdr.MaxAssertions)
		if uint64(maxA) < capA {
			capA = uint64(maxA)
		}
		for a := uint64(minA); a <= capA; a++ {
			if checkAssertCount(a) {
				return true, false, ""
			}
		}
		return false, false, fmt.Sprintf("partial assertion_count interval [%d,%d] infeasible for remaining %d bytes", minA, maxA, remAfterA)
	}

	assertCnt := uint64(binary.BigEndian.Uint16(prefix[31:33]))
	if !checkAssertCount(assertCnt) {
		return false, false, fmt.Sprintf("assertion_count %d infeasible for max %d and remaining %d bytes", assertCnt, hdr.MaxAssertions, remAfterA)
	}

	pos := uint64(33)
	for i := uint64(0); i < assertCnt; i++ {
		if pos == n {
			return true, false, ""
		}
		remAsserts := assertCnt - 1 - i
		minAfterThis := 4*remAsserts + 2
		maxAfterThis := remAsserts*maxAssertBytes + 2 + maxMutTotal

		tag := model.AssertionKind(prefix[pos])
		var extraFixed, extraMax uint64
		switch tag {
		case model.AssertExists, model.AssertAbsent:
			extraFixed, extraMax = 0, 0
		case model.AssertValueEquals:
			extraFixed, extraMax = 4, 4+uint64(hdr.MaxValueBytes)
		case model.AssertVersionEquals, model.AssertIntAtLeast, model.AssertIntEquals:
			extraFixed, extraMax = 8, 8
		default:
			return false, false, fmt.Sprintf("unknown assertion tag 0x%02x at index %d", uint8(tag), i)
		}
		if L-pos < 1+2+1+extraFixed+minAfterThis || L-pos > 1+2+uint64(hdr.MaxKeyBytes)+extraMax+maxAfterThis {
			return false, false, fmt.Sprintf("assertion[%d] remaining length %d infeasible for tag 0x%02x", i, L-pos, uint8(tag))
		}
		pos++
		if pos == n {
			return true, false, ""
		}

		// 2-byte KeyLen
		if L-pos < 2+1+extraFixed+minAfterThis {
			return false, false, fmt.Sprintf("assertion[%d] truncated declared key budget", i)
		}
		remFromKeyBytes := L - (pos + 2)
		maxAllowedK := uint64(hdr.MaxKeyBytes)
		if bound := remFromKeyBytes - extraFixed - minAfterThis; bound < maxAllowedK {
			maxAllowedK = bound
		}
		minAllowedK := uint64(1)
		if remFromKeyBytes > extraMax+maxAfterThis {
			if lb := remFromKeyBytes - (extraMax + maxAfterThis); lb > minAllowedK {
				minAllowedK = lb
			}
		}
		if minAllowedK > maxAllowedK {
			return false, false, fmt.Sprintf("assertion[%d] empty feasible key_len range", i)
		}
		if n-pos == 1 {
			minK, maxK := uint16Interval(prefix[pos : pos+1])
			loK := uint64(minK)
			if minAllowedK > loK {
				loK = minAllowedK
			}
			hiK := uint64(maxK)
			if maxAllowedK < hiK {
				hiK = maxAllowedK
			}
			if loK > hiK {
				return false, false, fmt.Sprintf("assertion[%d] partial key_len interval [%d,%d] outside [%d,%d]", i, minK, maxK, minAllowedK, maxAllowedK)
			}
			if remAsserts == 0 && tag != model.AssertValueEquals {
				anyValidMutBudget := false
				for k := loK; k <= hiK; k++ {
					remMut := remFromKeyBytes - k - extraFixed
					if remMut == 2 || remMut >= 6 {
						anyValidMutBudget = true
						break
					}
				}
				if !anyValidMutBudget {
					return false, false, fmt.Sprintf("assertion[%d] partial key_len leaves impossible mutation section budget", i)
				}
			}
			return true, false, ""
		}
		keyLen := uint64(binary.BigEndian.Uint16(prefix[pos : pos+2]))
		if keyLen < minAllowedK || keyLen > maxAllowedK {
			return false, false, fmt.Sprintf("assertion[%d] key_len %d outside feasible [%d,%d]", i, keyLen, minAllowedK, maxAllowedK)
		}
		if remAsserts == 0 && tag != model.AssertValueEquals {
			remMut := remFromKeyBytes - keyLen - extraFixed
			if remMut != 2 && remMut < 6 {
				return false, false, fmt.Sprintf("assertion[%d] leaves impossible mutation section budget %d", i, remMut)
			}
		}
		pos += 2
		if n-pos < keyLen {
			return true, false, ""
		}
		pos += keyLen

		switch tag {
		case model.AssertVersionEquals, model.AssertIntAtLeast, model.AssertIntEquals:
			if L-pos < 8+minAfterThis || L-pos > 8+maxAfterThis {
				return false, false, fmt.Sprintf("assertion[%d] 8B operand violates remaining budget", i)
			}
			if n-pos < 8 {
				return true, false, ""
			}
			pos += 8
		case model.AssertValueEquals:
			if L-pos < 4+minAfterThis {
				return false, false, fmt.Sprintf("assertion[%d] value_len budget short", i)
			}
			remFromVal := L - (pos + 4)
			maxV := uint64(hdr.MaxValueBytes)
			if remFromVal-minAfterThis < maxV {
				maxV = remFromVal - minAfterThis
			}
			minV := uint64(0)
			if remFromVal > maxAfterThis {
				minV = remFromVal - maxAfterThis
			}
			if minV > maxV {
				return false, false, fmt.Sprintf("assertion[%d] empty feasible val_len range", i)
			}
			if pos == n {
				return true, false, ""
			}
			if n-pos < 4 {
				minPV, maxPV := uint32Interval(prefix[pos:n])
				loV := uint64(minPV)
				if minV > loV {
					loV = minV
				}
				hiV := uint64(maxPV)
				if maxV < hiV {
					hiV = maxV
				}
				if loV > hiV {
					return false, false, fmt.Sprintf("assertion[%d] partial val_len [%d,%d] outside [%d,%d]", i, minPV, maxPV, minV, maxV)
				}
				if remAsserts == 0 && hiV-loV <= 16 {
					anyValidMutBudget := false
					for v := loV; v <= hiV; v++ {
						remMut := remFromVal - v
						if remMut == 2 || remMut >= 6 {
							anyValidMutBudget = true
							break
						}
					}
					if !anyValidMutBudget {
						return false, false, fmt.Sprintf("assertion[%d] partial val_len leaves impossible mutation section budget", i)
					}
				}
				return true, false, ""
			}
			valLen := uint64(binary.BigEndian.Uint32(prefix[pos : pos+4]))
			if valLen < minV || valLen > maxV {
				return false, false, fmt.Sprintf("assertion[%d] val_len %d outside [%d,%d]", i, valLen, minV, maxV)
			}
			if remAsserts == 0 {
				remMut := remFromVal - valLen
				if remMut != 2 && remMut < 6 {
					return false, false, fmt.Sprintf("assertion[%d] value_len %d leaves impossible mutation section budget %d", i, valLen, remMut)
				}
			}
			pos += 4
			if n-pos < valLen {
				return true, false, ""
			}
			pos += valLen
		}
	}

	// MutationCount (2B) at pos: remaining budget must be 2 (0 mutations) or >= 6 (>= 1 mutation).
	if rem := L - pos; rem != 2 && rem < 6 {
		return false, false, fmt.Sprintf("infeasible remaining mutation section length %d", rem)
	}
	if pos == n {
		return true, false, ""
	}
	minMut := uint64(0)
	if assertCnt == 0 {
		minMut = 1
	}
	remAfterM := L - (pos + 2)
	checkMutCount := func(m uint64) bool {
		if m < minMut || m > uint64(hdr.MaxMutations) {
			return false
		}
		return remAfterM >= 4*m && remAfterM <= m*maxMutBytes
	}
	if n-pos == 1 {
		minM, maxM := uint16Interval(prefix[pos : pos+1])
		capM := uint64(hdr.MaxMutations)
		if uint64(maxM) < capM {
			capM = uint64(maxM)
		}
		lo := uint64(minM)
		if minMut > lo {
			lo = minMut
		}
		for m := lo; m <= capM; m++ {
			if checkMutCount(m) {
				return true, false, ""
			}
		}
		return false, false, fmt.Sprintf("partial mutation_count [%d,%d] infeasible for remaining %d bytes", minM, maxM, remAfterM)
	}
	mutCnt := uint64(binary.BigEndian.Uint16(prefix[pos : pos+2]))
	if !checkMutCount(mutCnt) {
		return false, false, fmt.Sprintf("mutation_count %d infeasible for max %d, min %d, remaining %d bytes", mutCnt, hdr.MaxMutations, minMut, remAfterM)
	}
	pos += 2

	seenKeys := make(map[string]struct{}, mutCnt)
	for j := uint64(0); j < mutCnt; j++ {
		if pos == n {
			return true, false, ""
		}
		remMuts := mutCnt - 1 - j
		minAfterThis := 4 * remMuts
		maxAfterThis := remMuts * maxMutBytes

		mtag := model.MutationKind(prefix[pos])
		var extraFixed, extraMax uint64
		switch mtag {
		case model.MutPut:
			extraFixed, extraMax = 4, 4+uint64(hdr.MaxValueBytes)
		case model.MutDelete:
			extraFixed, extraMax = 0, 0
		case model.MutAddInt64:
			extraFixed, extraMax = 8, 8
		default:
			return false, false, fmt.Sprintf("unknown mutation tag 0x%02x at index %d", uint8(mtag), j)
		}
		if L-pos < 1+2+1+extraFixed+minAfterThis || L-pos > 1+2+uint64(hdr.MaxKeyBytes)+extraMax+maxAfterThis {
			return false, false, fmt.Sprintf("mutation[%d] remaining length %d infeasible for tag 0x%02x", j, L-pos, uint8(mtag))
		}
		pos++
		if pos == n {
			return true, false, ""
		}

		if L-pos < 2+1+extraFixed+minAfterThis {
			return false, false, fmt.Sprintf("mutation[%d] truncated declared key budget", j)
		}
		remFromKeyBytes := L - (pos + 2)
		maxAllowedK := uint64(hdr.MaxKeyBytes)
		if bound := remFromKeyBytes - extraFixed - minAfterThis; bound < maxAllowedK {
			maxAllowedK = bound
		}
		minAllowedK := uint64(1)
		if remFromKeyBytes > extraMax+maxAfterThis {
			if lb := remFromKeyBytes - (extraMax + maxAfterThis); lb > minAllowedK {
				minAllowedK = lb
			}
		}
		// Exact length determination for last mutation if non-Put
		if remMuts == 0 && (mtag == model.MutDelete || mtag == model.MutAddInt64) {
			exact := remFromKeyBytes - extraFixed
			if exact < 1 || exact > uint64(hdr.MaxKeyBytes) {
				return false, false, fmt.Sprintf("final mutation[%d] exact key_len %d out of range", j, exact)
			}
			minAllowedK, maxAllowedK = exact, exact
		}
		if minAllowedK > maxAllowedK {
			return false, false, fmt.Sprintf("mutation[%d] empty feasible key_len range", j)
		}
		if n-pos == 1 {
			minK, maxK := uint16Interval(prefix[pos : pos+1])
			if uint64(maxK) < minAllowedK || uint64(minK) > maxAllowedK {
				return false, false, fmt.Sprintf("mutation[%d] partial key_len [%d,%d] outside [%d,%d]", j, minK, maxK, minAllowedK, maxAllowedK)
			}
			return true, false, ""
		}
		keyLen := uint64(binary.BigEndian.Uint16(prefix[pos : pos+2]))
		if keyLen < minAllowedK || keyLen > maxAllowedK {
			return false, false, fmt.Sprintf("mutation[%d] key_len %d outside [%d,%d]", j, keyLen, minAllowedK, maxAllowedK)
		}
		pos += 2

		avail := n - pos
		if avail < keyLen {
			missing := keyLen - avail
			// When 1 byte of the key is missing and at least 256 prior keys were seen,
			// reject iff all 256 possible final bytes collide with previously seen keys.
			if missing == 1 && len(seenKeys) >= 256 {
				var usedLast [256]bool
				distinctMatches := 0
				keyPrefix := prefix[pos:n]
				for k := range seenKeys {
					if uint64(len(k)) == keyLen && strings.HasPrefix(k, string(keyPrefix)) {
						b := k[len(k)-1]
						if !usedLast[b] {
							usedLast[b] = true
							distinctMatches++
						}
					}
				}
				if distinctMatches == 256 {
					return false, false, fmt.Sprintf("mutation[%d] 1-byte missing key has all 256 completions already duplicated", j)
				}
			}
			return true, false, ""
		}

		kStr := string(prefix[pos : pos+keyLen])
		if _, dup := seenKeys[kStr]; dup {
			return false, false, fmt.Sprintf("duplicate mutation key at mutation index %d", j)
		}
		seenKeys[kStr] = struct{}{}
		pos += keyLen

		switch mtag {
		case model.MutAddInt64:
			if L-pos < 8+minAfterThis || L-pos > 8+maxAfterThis {
				return false, false, fmt.Sprintf("mutation[%d] add delta violates remaining budget", j)
			}
			if n-pos < 8 {
				return true, false, ""
			}
			pos += 8
		case model.MutPut:
			if L-pos < 4+minAfterThis {
				return false, false, fmt.Sprintf("mutation[%d] val_len budget short", j)
			}
			remFromVal := L - (pos + 4)
			maxV := uint64(hdr.MaxValueBytes)
			if remFromVal-minAfterThis < maxV {
				maxV = remFromVal - minAfterThis
			}
			minV := uint64(0)
			if remMuts == 0 {
				minV = remFromVal
				if remFromVal > uint64(hdr.MaxValueBytes) {
					return false, false, fmt.Sprintf("final Put val_len %d exceeds limit %d", remFromVal, hdr.MaxValueBytes)
				}
				maxV = remFromVal
			} else if remFromVal > maxAfterThis {
				minV = remFromVal - maxAfterThis
			}
			if minV > maxV {
				return false, false, fmt.Sprintf("mutation[%d] empty feasible val_len range", j)
			}
			if pos == n {
				return true, false, ""
			}
			if n-pos < 4 {
				minPV, maxPV := uint32Interval(prefix[pos:n])
				if uint64(maxPV) < minV || uint64(minPV) > maxV {
					return false, false, fmt.Sprintf("mutation[%d] partial val_len [%d,%d] outside [%d,%d]", j, minPV, maxPV, minV, maxV)
				}
				return true, false, ""
			}
			valLen := uint64(binary.BigEndian.Uint32(prefix[pos : pos+4]))
			if valLen < minV || valLen > maxV {
				return false, false, fmt.Sprintf("mutation[%d] val_len %d outside [%d,%d]", j, valLen, minV, maxV)
			}
			pos += 4
			if n-pos < valLen {
				return true, false, ""
			}
			pos += valLen
		}
	}

	if pos != L {
		return false, false, fmt.Sprintf("parsed txn clauses consumed %d of declared %d payload bytes", pos, L)
	}
	return true, false, ""
}

func uint16Interval(prefix []byte) (uint16, uint16) {
	if len(prefix) == 1 {
		b := uint16(prefix[0]) << 8
		return b, b | 0xFF
	}
	if len(prefix) >= 2 {
		v := binary.BigEndian.Uint16(prefix[:2])
		return v, v
	}
	return 0, math.MaxUint16
}

// isFeasiblePartialPayload validates partial payload bytes (0 <= len(prefix) <= payloadLen).
func isFeasiblePartialPayload(kind PrimitiveKind, payloadLen uint32, prefix []byte, maxKey, maxVal uint32) (bool, string) {
	n := len(prefix)
	if n == 0 {
		return true, ""
	}
	switch kind {
	case KindDelete:
		wantKeyLen := uint64(payloadLen) - 4
		if wantKeyLen < 1 || wantKeyLen > uint64(maxKey) {
			return false, "impossible DELETE key length"
		}
		if n < 4 {
			minK, maxK := uint32Interval(prefix)
			if uint64(minK) > wantKeyLen || uint64(maxK) < wantKeyLen {
				return false, fmt.Sprintf("partial DELETE key_len interval [%d, %d] cannot equal %d", minK, maxK, wantKeyLen)
			}
			return true, ""
		}
		gotKeyLen := binary.BigEndian.Uint32(prefix[0:4])
		if uint64(gotKeyLen) != wantKeyLen {
			return false, fmt.Sprintf("DELETE key_len %d != payload_len-4 (%d)", gotKeyLen, wantKeyLen)
		}
		return true, ""

	case KindPut:
		rem := uint64(payloadLen) - 8
		var minAllowedKey uint64 = 1
		if rem > uint64(maxVal) {
			minAllowedKey = rem - uint64(maxVal)
		}
		maxAllowedKey := uint64(maxKey)
		if rem < maxAllowedKey {
			maxAllowedKey = rem
		}
		if minAllowedKey > maxAllowedKey {
			return false, "impossible PUT key/value bounds for payload length"
		}
		if n < 4 {
			minK, maxK := uint32Interval(prefix)
			if uint64(maxK) < minAllowedKey || uint64(minK) > maxAllowedKey {
				return false, fmt.Sprintf("partial PUT key_len interval [%d, %d] misses valid range [%d, %d]", minK, maxK, minAllowedKey, maxAllowedKey)
			}
			return true, ""
		}
		gotKeyLen := binary.BigEndian.Uint32(prefix[0:4])
		if uint64(gotKeyLen) < minAllowedKey || uint64(gotKeyLen) > maxAllowedKey {
			return false, fmt.Sprintf("PUT key_len %d outside valid range [%d, %d]", gotKeyLen, minAllowedKey, maxAllowedKey)
		}
		wantValLen := rem - uint64(gotKeyLen)
		if wantValLen > uint64(maxVal) {
			return false, "PUT implied val_len exceeds maxVal"
		}
		if n < 8 {
			minV, maxV := uint32Interval(prefix[4:n])
			if uint64(minV) > wantValLen || uint64(maxV) < wantValLen {
				return false, fmt.Sprintf("partial PUT val_len interval [%d, %d] cannot equal %d", minV, maxV, wantValLen)
			}
			return true, ""
		}
		gotValLen := binary.BigEndian.Uint32(prefix[4:8])
		if uint64(gotValLen) != wantValLen {
			return false, fmt.Sprintf("PUT val_len %d != expected %d", gotValLen, wantValLen)
		}
		return true, ""
	default:
		return false, "unsupported kind"
	}
}

func isFeasiblePartialTrailer(frameNoTrailer []byte, trailerPrefix []byte) bool {
	if len(trailerPrefix) == 0 || len(trailerPrefix) >= FrameTrailerSize {
		return false
	}
	var want [4]byte
	binary.BigEndian.PutUint32(want[:], CRC32C(frameNoTrailer))
	for i := 0; i < len(trailerPrefix); i++ {
		if trailerPrefix[i] != want[i] {
			return false
		}
	}
	return true
}

// uint32Interval computes [min, max] over all 4-byte big-endian uint32 completions of prefix (1..3 bytes).
func uint32Interval(prefix []byte) (uint32, uint32) {
	var minV, maxV uint32
	for i := 0; i < 4; i++ {
		shift := uint((3 - i) * 8)
		if i < len(prefix) {
			b := uint32(prefix[i]) << shift
			minV |= b
			maxV |= b
		} else {
			maxV |= uint32(0xFF) << shift
		}
	}
	return minV, maxV
}
