package journal_test

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/storage/journal"
)

func buildV2Header(t *testing.T, sid journal.StoreID, limits model.Limits) journal.Header {
	t.Helper()
	h, err := journal.HeaderFromLimits(journal.FormatVersion2, sid, limits)
	if err != nil {
		t.Fatalf("HeaderFromLimits: %v", err)
	}
	return h
}

// Covers P04-FMT-01 & P04-FMT-09 (reference frame arithmetic).
func TestV2IndependentHeaderAndCRCFixture(t *testing.T) {
	rawHex, err := os.ReadFile(filepath.Join("testdata", "golden_v2_header.hex"))
	if err != nil {
		t.Fatalf("read golden_v2_header.hex: %v", err)
	}
	wantBytes, err := hex.DecodeString(strings.TrimSpace(string(rawHex)))
	if err != nil {
		t.Fatalf("decode golden_v2_header.hex: %v", err)
	}
	if len(wantBytes) != journal.HeaderSize {
		t.Fatalf("v2 header len = %d, want 64", len(wantBytes))
	}

	sid, _ := journal.ParseStoreID("00112233445566778899aabbccddeeff")
	limits := model.DefaultLimits()
	hdr := buildV2Header(t, sid, limits)
	if hdr.Version != journal.FormatVersion2 || hdr.Purpose != journal.PurposeLocalV2 || hdr.Encoding != journal.EncodingV2 ||
		hdr.TransactionLimit != 1048576 || hdr.MaxPayloadBytes != 1048576 || hdr.MaxAssertions != 128 || hdr.MaxMutations != 128 {
		t.Fatalf("unexpected v2 header defaults: %+v", hdr)
	}
	if maxPhys := uint64(journal.FrameHeaderSize) + uint64(hdr.MaxPayloadBytes) + uint64(journal.FrameTrailerSize); maxPhys != 1048604 {
		t.Fatalf("reference max physical record size = %d, want 1048604", maxPhys)
	}

	enc, err := journal.EncodeHeader(hdr)
	if err != nil {
		t.Fatalf("EncodeHeader v2: %v", err)
	}
	if !bytes.Equal(enc, wantBytes) {
		t.Fatalf("v2 header golden mismatch:\ngot:  %x\nwant: %x", enc, wantBytes)
	}
	dec, err := journal.DecodeHeader(wantBytes, model.HardMaxKeyBytes, model.HardMaxValueBytes)
	if err != nil || dec != hdr {
		t.Fatalf("DecodeHeader v2 = (%+v, %v), want %+v", dec, err, hdr)
	}

	// Semantic invalid v2 headers with recomputed CRCs fail closed.
	makeV2WithCRC := func(mut func([]byte)) []byte {
		buf := append([]byte(nil), wantBytes...)
		mut(buf)
		binary.BigEndian.PutUint32(buf[60:64], bitwiseCRC32C(buf[:60]))
		return buf
	}
	badCases := []struct {
		name string
		raw  []byte
		code model.ErrorCode
	}{
		{"wrong_purpose", makeV2WithCRC(func(b []byte) { binary.BigEndian.PutUint16(b[12:14], 1) }), model.ErrUnsupportedVersion},
		{"wrong_encoding", makeV2WithCRC(func(b []byte) { binary.BigEndian.PutUint16(b[14:16], 1) }), model.ErrUnsupportedVersion},
		{"zero_max_assertions", makeV2WithCRC(func(b []byte) { binary.BigEndian.PutUint16(b[48:50], 0) }), model.ErrInvalidConfig},
		{"zero_max_mutations", makeV2WithCRC(func(b []byte) { binary.BigEndian.PutUint16(b[50:52], 0) }), model.ErrInvalidConfig},
		{"tx_limit_too_small_for_kv", makeV2WithCRC(func(b []byte) { binary.BigEndian.PutUint32(b[44:48], 500) }), model.ErrInvalidConfig},
		{"inconsistent_max_payload", makeV2WithCRC(func(b []byte) { binary.BigEndian.PutUint32(b[40:44], 66568) }), model.ErrCorruption},
		{"nonzero_reserved", makeV2WithCRC(func(b []byte) { b[55] = 0x01 }), model.ErrCorruption},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			_, derr := journal.DecodeHeader(tc.raw, model.HardMaxKeyBytes, model.HardMaxValueBytes)
			assertJournalErr(t, derr, tc.code)
		})
	}
}

// Covers P04-FMT-02: golden v2 PUT, transfer TXN (24+71+4=99B), assertion-only TXN, and index continuity.
func TestV2TransactionFrameGoldensAndContinuity(t *testing.T) {
	metaBytes, err := os.ReadFile(filepath.Join("testdata", "golden_v2_frames.json"))
	if err != nil {
		t.Fatalf("read golden_v2_frames.json: %v", err)
	}
	var meta struct {
		StoreID   string `json:"store_id"`
		HeaderHex string `json:"header_hex"`
		Frames    []struct {
			Index       uint64 `json:"index"`
			Kind        string `json:"kind"`
			Magic       string `json:"magic"`
			StartOffset int64  `json:"start_offset"`
			EndOffset   int64  `json:"end_offset"`
			Length      int    `json:"length"`
			PayloadLen  int    `json:"payload_len"`
			Hex         string `json:"hex"`
		} `json:"frames"`
	}
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		t.Fatal(err)
	}
	hdrBytes, _ := hex.DecodeString(meta.HeaderHex)
	hdr, err := journal.DecodeHeader(hdrBytes, model.HardMaxKeyBytes, model.HardMaxValueBytes)
	if err != nil {
		t.Fatal(err)
	}
	sid, _ := model.ParseClientID(meta.StoreID)

	var wal bytes.Buffer
	wal.Write(hdrBytes)

	// Reconstruct each frame using production API and verify byte-for-byte against independent golden fixture.
	expectedFrames := make([][]byte, 0, len(meta.Frames))
	for _, fm := range meta.Frames {
		fb, err := hex.DecodeString(fm.Hex)
		if err != nil {
			t.Fatal(err)
		}
		if len(fb) != fm.Length {
			t.Fatalf("frame %d len=%d, want %d", fm.Index, len(fb), fm.Length)
		}
		expectedFrames = append(expectedFrames, fb)
		wal.Write(fb)
	}

	encF1, err := journal.EncodePrimitiveFrameForHeader(hdr, journal.Record{Index: 1, Kind: journal.KindPut, Key: []byte("A"), Value: model.EncodeInt64(1000)})
	if err != nil || !bytes.Equal(encF1, expectedFrames[0]) {
		t.Fatalf("frame 1 golden mismatch: err=%v", err)
	}
	encF2, err := journal.EncodePrimitiveFrameForHeader(hdr, journal.Record{Index: 2, Kind: journal.KindPut, Key: []byte("B"), Value: model.EncodeInt64(300)})
	if err != nil || !bytes.Equal(encF2, expectedFrames[1]) {
		t.Fatalf("frame 2 golden mismatch: err=%v", err)
	}
	xfer, err := model.NewTransferCommand(sid, 1, []byte("A"), []byte("B"), 125, model.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	xferBytes, err := model.EncodeUserCommand(xfer, model.DefaultLimits())
	if err != nil {
		t.Fatal(err)
	}
	encF3, err := journal.EncodeTxnFrame(hdr, 3, xferBytes)
	if err != nil || len(encF3) != 99 || !bytes.Equal(encF3, expectedFrames[2]) {
		t.Fatalf("frame 3 transfer golden mismatch: len=%d err=%v", len(encF3), err)
	}
	assertOnlyCmd := model.UserCommand{
		ClientID:   sid,
		Sequence:   2,
		Assertions: []model.Assertion{model.NewAssertIntEquals([]byte("B"), 425)},
	}
	assertBytes, _ := model.EncodeUserCommand(assertOnlyCmd, model.DefaultLimits())
	encF4, err := journal.EncodeTxnFrame(hdr, 4, assertBytes)
	if err != nil || !bytes.Equal(encF4, expectedFrames[3]) {
		t.Fatalf("frame 4 assertion-only golden mismatch: err=%v", err)
	}

	var recs []journal.Record
	scanRes := journal.ScanReader(bytes.NewReader(wal.Bytes()), int64(wal.Len()), model.HardMaxKeyBytes, model.HardMaxValueBytes, func(r journal.Record) error {
		recs = append(recs, r)
		return nil
	})
	if scanRes.Status != journal.ScanCleanEOF || scanRes.ValidRecords != 4 || scanRes.ValidEndOffset != meta.Frames[3].EndOffset || scanRes.LastValidIndex != 4 {
		t.Fatalf("scan golden WAL failed: %+v", scanRes)
	}
	if len(recs) != 4 || recs[2].Kind != journal.KindTxn || recs[3].Kind != journal.KindTxn {
		t.Fatalf("decoded records unexpected: %+v", recs)
	}

	// Non-contiguous/zero index in complete checksum-valid frame fails closed.
	badIdx := append([]byte(nil), encF3...)
	binary.BigEndian.PutUint64(badIdx[8:16], 4)
	binary.BigEndian.PutUint32(badIdx[20:24], bitwiseCRC32C(badIdx[:20]))
	bodyEnd := len(badIdx) - 4
	binary.BigEndian.PutUint32(badIdx[bodyEnd:], bitwiseCRC32C(badIdx[:bodyEnd]))
	var streamBad bytes.Buffer
	streamBad.Write(hdrBytes)
	streamBad.Write(encF1)
	streamBad.Write(encF2)
	streamBad.Write(badIdx)
	sBad := journal.ScanReader(bytes.NewReader(streamBad.Bytes()), int64(streamBad.Len()), model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
	if sBad.Status != journal.ScanCorrupt || sBad.ValidRecords != 2 {
		t.Fatalf("gap index frame yielded %+v, want ScanCorrupt at record 2", sBad)
	}
}

// Covers P04-FMT-04: frozen legacy v1 decoder rejects v2, invalid magic+ver combos, and VL01 prohibited after VL02.
func TestV2FormatConfusionUnknownKindsAndFrozenV1Decoder(t *testing.T) {
	sid, _ := journal.ParseStoreID("00112233445566778899aabbccddeeff")
	hdrV2 := buildV2Header(t, sid, model.DefaultLimits())
	hdrV2Bytes, _ := journal.EncodeHeader(hdrV2)

	hdrV1Bytes, _ := os.ReadFile(filepath.Join("testdata", "golden_header.hex"))
	hdrV1Raw, _ := hex.DecodeString(strings.TrimSpace(string(hdrV1Bytes)))

	// Frozen legacy decoder rejects VDBLOC02 explicitly without modifying bytes.
	origCopy := append([]byte(nil), hdrV2Bytes...)
	if _, err := journal.DecodeHeaderV1(hdrV2Bytes, model.HardMaxKeyBytes, model.HardMaxValueBytes); err == nil {
		t.Fatal("DecodeHeaderV1 accepted VDBLOC02")
	} else {
		assertJournalErr(t, err, model.ErrUnsupportedVersion)
	}
	if !bytes.Equal(origCopy, hdrV2Bytes) {
		t.Fatal("DecodeHeaderV1 mutated input bytes")
	}
	v1Scan := journal.ScanReaderV1Strict(bytes.NewReader(hdrV2Bytes), int64(len(hdrV2Bytes)), model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
	if v1Scan.Status != journal.ScanUnsupportedFormat {
		t.Fatalf("ScanReaderV1Strict on VDBLOC02 = %+v, want ScanUnsupportedFormat", v1Scan)
	}

	// Mismatched magic/version combinations with valid CRCs reject cleanly.
	combo1 := append([]byte(nil), hdrV2Bytes...)
	copy(combo1[0:8], journal.FileMagic) // VDBLOC01 magic with ver=2
	binary.BigEndian.PutUint32(combo1[60:64], bitwiseCRC32C(combo1[:60]))
	if _, err := journal.DecodeHeader(combo1, model.HardMaxKeyBytes, model.HardMaxValueBytes); err == nil {
		t.Fatal("accepted VDBLOC01 magic with version 2")
	}
	combo2 := append([]byte(nil), hdrV1Raw...)
	copy(combo2[0:8], journal.FileMagicV2) // VDBLOC02 magic with ver=1
	binary.BigEndian.PutUint32(combo2[60:64], bitwiseCRC32C(combo2[:60]))
	if _, err := journal.DecodeHeader(combo2, model.HardMaxKeyBytes, model.HardMaxValueBytes); err == nil {
		t.Fatal("accepted VDBLOC02 magic with version 1")
	}

	// Independently built migrated WAL (VDBLOC02 + VL01 frames 1..2 + VL02 txn 3) validates cleanly!
	migHex, err := os.ReadFile(filepath.Join("testdata", "golden_v2_migrated_wal.hex"))
	if err != nil {
		t.Fatal(err)
	}
	migBytes, _ := hex.DecodeString(strings.TrimSpace(string(migHex)))
	migScan := journal.ScanReader(bytes.NewReader(migBytes), int64(len(migBytes)), model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
	if migScan.Status != journal.ScanCleanEOF || migScan.ValidRecords != 3 || migScan.LastValidIndex != 3 {
		t.Fatalf("golden_v2_migrated_wal scan failed: %+v", migScan)
	}

	// Appending a VL01 frame AFTER a VL02 frame fails closed as ScanCorrupt.
	vl02Put1, _ := journal.EncodePrimitiveFrameForHeader(hdrV2, journal.Record{Index: 1, Kind: journal.KindPut, Key: []byte("a"), Value: []byte("1")})
	vl01Put2, _ := journal.EncodeFrame(journal.Record{Index: 2, Kind: journal.KindPut, Key: []byte("b"), Value: []byte("2")}, 1024, 65536)
	var mixedBad bytes.Buffer
	mixedBad.Write(hdrV2Bytes)
	mixedBad.Write(vl02Put1)
	mixedBad.Write(vl01Put2)
	sMixed := journal.ScanReader(bytes.NewReader(mixedBad.Bytes()), int64(mixedBad.Len()), model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
	if sMixed.Status != journal.ScanCorrupt || sMixed.ValidRecords != 1 {
		t.Fatalf("VL01 after VL02 yielded %+v, want ScanCorrupt after index 1", sMixed)
	}
	// Even a 4-byte partial "VL01" prefix after VL02 fails closed (not incomplete tail).
	var partialLegacyAfterV2 bytes.Buffer
	partialLegacyAfterV2.Write(hdrV2Bytes)
	partialLegacyAfterV2.Write(vl02Put1)
	partialLegacyAfterV2.WriteString("VL01")
	sPart := journal.ScanReader(bytes.NewReader(partialLegacyAfterV2.Bytes()), int64(partialLegacyAfterV2.Len()), model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
	if sPart.Status != journal.ScanCorrupt {
		t.Fatalf("partial VL01 after VL02 yielded %+v, want ScanCorrupt", sPart)
	}

	// Oversized primitive PUT inside VDBLOC02 (exceeding 8+maxKey+maxVal even though <= TransactionLimit) rejected!
	bigPrimVal := make([]byte, hdrV2.MaxValueBytes+1)
	badPrim := make([]byte, journal.FrameHeaderSize+8+1+len(bigPrimVal)+journal.FrameTrailerSize)
	copy(badPrim[0:4], journal.FrameMagicV2)
	binary.BigEndian.PutUint32(badPrim[4:8], uint32(8+1+len(bigPrimVal)))
	binary.BigEndian.PutUint64(badPrim[8:16], 1)
	badPrim[16] = uint8(journal.KindPut)
	binary.BigEndian.PutUint32(badPrim[20:24], bitwiseCRC32C(badPrim[:20]))
	pOff := 24
	binary.BigEndian.PutUint32(badPrim[pOff:pOff+4], 1)
	binary.BigEndian.PutUint32(badPrim[pOff+4:pOff+8], uint32(len(bigPrimVal)))
	badPrim[pOff+8] = 'k'
	binary.BigEndian.PutUint32(badPrim[len(badPrim)-4:], bitwiseCRC32C(badPrim[:len(badPrim)-4]))
	sBigPrim := journal.ScanReader(bytes.NewReader(append(append([]byte(nil), hdrV2Bytes...), badPrim...)), -1, model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
	if sBigPrim.Status != journal.ScanCorrupt {
		t.Fatalf("oversized PUT in v2 yielded %+v, want ScanCorrupt", sBigPrim)
	}
}

// Covers P04-FMT-05: exhaustive cuts 1..len(frame)-1 of transfer, assertion-only, mixed txn + sampled cuts near 1 MiB.
func TestExhaustiveValidTxnFrameCutPoints(t *testing.T) {
	sid, _ := journal.ParseStoreID("00112233445566778899aabbccddeeff")
	limits := model.DefaultLimits()
	hdr := buildV2Header(t, sid, limits)
	hdrBytes, _ := journal.EncodeHeader(hdr)
	cid := model.ClientID{0xaa, 0xbb, 0xcc, 0xdd, 1}

	xfer, _ := model.NewTransferCommand(cid, 1, []byte("acct/A"), []byte("acct/B"), 125, limits)
	xferBytes, _ := model.EncodeUserCommand(xfer, limits)
	xferFrame, _ := journal.EncodeTxnFrame(hdr, 1, xferBytes)

	assertOnly, _ := model.EncodeUserCommand(model.UserCommand{
		ClientID:   cid,
		Sequence:   2,
		Assertions: []model.Assertion{model.NewAssertValueEquals([]byte("k"), []byte("abc")), model.NewAssertExists([]byte("m"))},
	}, limits)
	assertOnlyFrame, _ := journal.EncodeTxnFrame(hdr, 1, assertOnly)

	mixedCmd, _ := model.EncodeUserCommand(model.UserCommand{
		ClientID: cid,
		Sequence: 3,
		Assertions: []model.Assertion{
			model.NewAssertAbsent([]byte("z")),
			model.NewAssertVersionEquals([]byte("v"), 7),
			model.NewAssertIntEquals([]byte("v"), -42),
		},
		Mutations: []model.Mutation{
			model.NewPutMutation([]byte("p"), []byte("hello world")),
			model.NewDeleteMutation([]byte("d")),
			model.NewAddInt64Mutation([]byte("a"), -99),
		},
	}, limits)
	mixedFrame, _ := journal.EncodeTxnFrame(hdr, 1, mixedCmd)

	for _, tc := range []struct {
		name  string
		frame []byte
	}{
		{"transfer", xferFrame},
		{"assertion_only", assertOnlyFrame},
		{"mixed_all_tags", mixedFrame},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for cut := 1; cut < len(tc.frame); cut++ {
				var buf bytes.Buffer
				buf.Write(hdrBytes)
				buf.Write(tc.frame[:cut])
				res := journal.ScanReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()), model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
				if res.Status != journal.ScanIncompleteTail || res.ValidEndOffset != journal.HeaderSize || res.DiscardBytes != int64(cut) {
					t.Fatalf("cut %d/%d classified as %+v, want ScanIncompleteTail", cut, len(tc.frame), res)
				}
			}
		})
	}

	// Bounded sampling near 1 MiB ceiling: 15 mutations of 64 KiB + extra bytes (total ~990 KiB <= 1 MiB)
	var largeMuts []model.Mutation
	val64k := bytes.Repeat([]byte{0x5a}, 64*1024)
	for i := 0; i < 15; i++ {
		largeMuts = append(largeMuts, model.NewPutMutation([]byte{byte('a' + i), byte(i)}, val64k))
	}
	largeBytes, err := model.EncodeUserCommand(model.UserCommand{
		ClientID:  cid,
		Sequence:  4,
		Mutations: largeMuts,
	}, limits)
	if err != nil {
		t.Fatal(err)
	}
	largeFrame, err := journal.EncodeTxnFrame(hdr, 1, largeBytes)
	if err != nil {
		t.Fatal(err)
	}
	// Sample structural boundaries across the large frame: header, VDBC fixed fields, every 10 KiB across values, trailer
	samples := []int{1, 3, 4, 8, 16, 20, 23, 24, 28, 30, 31, 55, 57, 65, 80, 128}
	for off := 1024; off < len(largeFrame)-10; off += 32768 {
		samples = append(samples, off)
	}
	for _, off := range []int{len(largeFrame) - 4, len(largeFrame) - 3, len(largeFrame) - 2, len(largeFrame) - 1} {
		samples = append(samples, off)
	}
	for _, cut := range samples {
		var buf bytes.Buffer
		buf.Write(hdrBytes)
		buf.Write(largeFrame[:cut])
		res := journal.ScanReader(bytes.NewReader(buf.Bytes()), int64(buf.Len()), model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
		if res.Status != journal.ScanIncompleteTail {
			t.Fatalf("large frame cut %d/%d yielded %+v, want ScanIncompleteTail", cut, len(largeFrame), res)
		}
	}
}

// Covers P04-FMT-06: contradictory incomplete transaction tails fail closed without truncation.
func TestContradictoryTxnPartialTails(t *testing.T) {
	sid, _ := journal.ParseStoreID("00112233445566778899aabbccddeeff")
	limits := model.DefaultLimits()
	hdr := buildV2Header(t, sid, limits)
	hdrBytes, _ := journal.EncodeHeader(hdr)
	cid := model.ClientID{0x11, 0x22, 0x33, 1}

	wrapTxnPrefix := func(declaredLen uint32, partial []byte) []byte {
		var hdr24 [24]byte
		copy(hdr24[0:4], journal.FrameMagicV2)
		binary.BigEndian.PutUint32(hdr24[4:8], declaredLen)
		binary.BigEndian.PutUint64(hdr24[8:16], 1)
		hdr24[16] = uint8(journal.KindTxn)
		binary.BigEndian.PutUint32(hdr24[20:24], bitwiseCRC32C(hdr24[:20]))
		var out bytes.Buffer
		out.Write(hdrBytes)
		out.Write(hdr24[:])
		out.Write(partial)
		return out.Bytes()
	}

	// Build a valid base payload prefix: VDBC + ver=1 + kind=1 + cid + seq=1 + A=0 + M=2
	validHdr := []byte{'V', 'D', 'B', 'C', 0, 1, 1}
	validHdr = append(validHdr, cid[:]...)
	validHdr = binary.BigEndian.AppendUint64(validHdr, 1)

	cases := []struct {
		name string
		raw  []byte
	}{
		{"bad_vdbc_magic", wrapTxnPrefix(40, []byte{'V', 'D', 'B', 'X'})},
		{"bad_vdbc_version", wrapTxnPrefix(40, []byte{'V', 'D', 'B', 'C', 0, 2})},
		{"system_command_noop", wrapTxnPrefix(40, []byte{'V', 'D', 'B', 'C', 0, 1, 2})},
		{"zero_client_id", func() []byte {
			b := append([]byte{'V', 'D', 'B', 'C', 0, 1, 1}, make([]byte, 16)...)
			return wrapTxnPrefix(45, b)
		}()},
		{"zero_sequence", func() []byte {
			b := append([]byte{'V', 'D', 'B', 'C', 0, 1, 1}, cid[:]...)
			b = append(b, make([]byte, 8)...)
			return wrapTxnPrefix(45, b)
		}()},
		{"impossible_assertion_count_vs_len", func() []byte {
			b := binary.BigEndian.AppendUint16(append([]byte(nil), validHdr...), 50) // needs >= 202 bytes after offset 33
			return wrapTxnPrefix(60, b)
		}()},
		{"zero_assertions_and_zero_mutations", func() []byte {
			b := binary.BigEndian.AppendUint16(append([]byte(nil), validHdr...), 0)
			b = binary.BigEndian.AppendUint16(b, 0)
			return wrapTxnPrefix(40, b)
		}()},
		{"bad_assertion_tag", func() []byte {
			b := binary.BigEndian.AppendUint16(append([]byte(nil), validHdr...), 1)
			b = append(b, 0x99)
			return wrapTxnPrefix(45, b)
		}()},
		{"bad_mutation_tag", func() []byte {
			b := binary.BigEndian.AppendUint16(append([]byte(nil), validHdr...), 0)
			b = binary.BigEndian.AppendUint16(b, 1)
			b = append(b, 0x77)
			return wrapTxnPrefix(45, b)
		}()},
		{"duplicate_completed_mutation_key", func() []byte {
			b := binary.BigEndian.AppendUint16(append([]byte(nil), validHdr...), 0)
			b = binary.BigEndian.AppendUint16(b, 2)
			b = append(b, uint8(model.MutDelete), 0, 1, 'a')
			b = append(b, uint8(model.MutDelete), 0, 1, 'a') // duplicate before final byte/trailer
			return wrapTxnPrefix(uint32(len(b)+5), b)
		}()},
		{"partial_trailer_mismatch", func() []byte {
			xfer, _ := model.NewTransferCommand(cid, 1, []byte("A"), []byte("B"), 10, limits)
			p, _ := model.EncodeUserCommand(xfer, limits)
			f, _ := journal.EncodeTxnFrame(hdr, 1, p)
			bad := append([]byte(nil), hdrBytes...)
			bad = append(bad, f[:len(f)-2]...)
			bad[len(bad)-1] ^= 0xff // flip last visible trailer byte
			return bad
		}()},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			res := journal.ScanReader(bytes.NewReader(tc.raw), int64(len(tc.raw)), model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
			if res.Status == journal.ScanIncompleteTail || res.Status == journal.ScanCleanEOF {
				t.Fatalf("%s classified as %s, expected fail-closed ScanCorrupt/ScanUnsupportedFormat", tc.name, res.Status)
			}
		})
	}

	// Partial key uniqueness edge case:
	// Build a custom header permitting MaxMutations=260, then prefix with 256 distinct 2-byte keys ["A", 0x00..0xff],
	// plus mutation[256] starting with 2-byte key length=2 and partial prefix "A" (missing 1 byte):
	// All 256 possible completions collide -> MUST reject!
	// Whereas with only 255 prior keys ["A", 0x00..0xfe], "A" IS extendable to ["A", 0xff] -> MUST accept as ScanIncompleteTail!
	wideLimits := limits
	wideLimits.MaxMutations = 300
	wideHdr := buildV2Header(t, sid, wideLimits)
	make256Partial := func(priorCount int) (uint32, []byte) {
		var p bytes.Buffer
		p.Write(validHdr)
		p.Write([]byte{0, 0})                                    // AssertionCount = 0
		binary.Write(&p, binary.BigEndian, uint16(priorCount+1)) // MutationCount
		for i := 0; i < priorCount; i++ {
			p.WriteByte(uint8(model.MutDelete))
			binary.Write(&p, binary.BigEndian, uint16(2))
			p.WriteByte('A')
			p.WriteByte(byte(i))
		}
		// Partial last MutDelete with key_len=2 and only 'A' present (total valid payload len = p.Len() + 5)
		totalLen := uint32(p.Len() + 1 + 2 + 2)
		p.WriteByte(uint8(model.MutDelete))
		binary.Write(&p, binary.BigEndian, uint16(2))
		p.WriteByte('A')
		return totalLen, p.Bytes()
	}
	tot256, part256 := make256Partial(256)
	ok256, _, reason256 := journal.CheckPartialTxnPayload(wideHdr, tot256, part256)
	if ok256 {
		t.Fatalf("expected 256-completion collision partial key to fail closed, accepted instead")
	}
	_ = reason256

	tot255, part255 := make256Partial(255)
	ok255, _, reason255 := journal.CheckPartialTxnPayload(wideHdr, tot255, part255)
	if !ok255 {
		t.Fatalf("expected 255-prior-key partial key 'A' to remain extendable, rejected: %s", reason255)
	}

	// Impossible 3..5-byte post-assertion remainders must fail closed (Finding #3).
	for _, remMut := range []int{3, 4, 5} {
		// AssertExists ("a" -> 4 bytes) + remMut impossible bytes -> total payloadLen = 33 + 4 + remMut
		pAssertEnd := append(append([]byte(nil), validHdr...), 0, 1) // assertCnt = 1
		pAssertEnd = append(pAssertEnd, uint8(model.AssertExists), 0, 1, 'a')
		declLen := uint32(len(pAssertEnd) + remMut)
		// 1) Stopped exactly at MutationCount offset (pos == len(pAssertEnd))
		if ok, _, _ := journal.CheckPartialTxnPayload(hdr, declLen, pAssertEnd); ok {
			t.Fatalf("CheckPartialTxnPayload accepted impossible %d-byte remainder at MutationCount", remMut)
		}
		// 2) Stopped inside AssertExists key_len after exact key_len=1 leaves 3..5 bytes
		if ok, _, _ := journal.CheckPartialTxnPayload(hdr, declLen, pAssertEnd[:len(pAssertEnd)-1]); ok {
			t.Fatalf("CheckPartialTxnPayload accepted AssertExists key_len leaving impossible %d-byte remainder", remMut)
		}
		// 3) Full ScanReader cut at MutationCount must classify ScanCorrupt, NOT ScanIncompleteTail
		badStream := wrapTxnPrefix(declLen, pAssertEnd)
		res := journal.ScanReader(bytes.NewReader(badStream), int64(len(badStream)), model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
		if res.Status != journal.ScanCorrupt {
			t.Fatalf("impossible %d-byte remainder yielded %s, want ScanCorrupt", remMut, res.Status)
		}
	}

	// Consistency across 0 vs 1..3 trailer bytes for unsupported VDBC version (ScanUnsupportedFormat)
	// and prohibited non-user CommandKindNoop (ScanCorrupt) (Finding #8).
	unsupVerPayload := append([]byte{'V', 'D', 'B', 'C', 0, 2, 1}, cid[:]...)
	unsupVerPayload = binary.BigEndian.AppendUint64(unsupVerPayload, 1)
	unsupVerPayload = append(unsupVerPayload, 0, 0, 0, 1, uint8(model.MutDelete), 0, 1, 'a')
	for _, tailCut := range []int{len(unsupVerPayload), len(unsupVerPayload) + 2, len(unsupVerPayload) + 4} {
		fFull := make([]byte, journal.FrameHeaderSize+len(unsupVerPayload)+journal.FrameTrailerSize)
		copy(fFull[0:4], journal.FrameMagicV2)
		binary.BigEndian.PutUint32(fFull[4:8], uint32(len(unsupVerPayload)))
		binary.BigEndian.PutUint64(fFull[8:16], 1)
		fFull[16] = uint8(journal.KindTxn)
		binary.BigEndian.PutUint32(fFull[20:24], bitwiseCRC32C(fFull[:20]))
		copy(fFull[24:24+len(unsupVerPayload)], unsupVerPayload)
		binary.BigEndian.PutUint32(fFull[24+len(unsupVerPayload):], bitwiseCRC32C(fFull[:24+len(unsupVerPayload)]))
		stream := append(append([]byte(nil), hdrBytes...), fFull[:journal.FrameHeaderSize+tailCut]...)
		resV := journal.ScanReader(bytes.NewReader(stream), int64(len(stream)), model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
		if resV.Status != journal.ScanUnsupportedFormat {
			t.Fatalf("VDBC v2 cut=%d yielded %s, want ScanUnsupportedFormat", tailCut, resV.Status)
		}
	}
	noopPayload := append([]byte{'V', 'D', 'B', 'C', 0, 1, uint8(model.CommandKindSystemNoop)}, cid[:]...)
	noopPayload = binary.BigEndian.AppendUint64(noopPayload, 1)
	noopPayload = append(noopPayload, 0, 0, 0, 1, uint8(model.MutDelete), 0, 1, 'a')
	for _, tailCut := range []int{len(noopPayload), len(noopPayload) + 2, len(noopPayload) + 4} {
		fFull := make([]byte, journal.FrameHeaderSize+len(noopPayload)+journal.FrameTrailerSize)
		copy(fFull[0:4], journal.FrameMagicV2)
		binary.BigEndian.PutUint32(fFull[4:8], uint32(len(noopPayload)))
		binary.BigEndian.PutUint64(fFull[8:16], 1)
		fFull[16] = uint8(journal.KindTxn)
		binary.BigEndian.PutUint32(fFull[20:24], bitwiseCRC32C(fFull[:20]))
		copy(fFull[24:24+len(noopPayload)], noopPayload)
		binary.BigEndian.PutUint32(fFull[24+len(noopPayload):], bitwiseCRC32C(fFull[:24+len(noopPayload)]))
		stream := append(append([]byte(nil), hdrBytes...), fFull[:journal.FrameHeaderSize+tailCut]...)
		resK := journal.ScanReader(bytes.NewReader(stream), int64(len(stream)), model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
		if resK.Status != journal.ScanCorrupt {
			t.Fatalf("CommandKindNoop in KindTxn cut=%d yielded %s, want ScanCorrupt", tailCut, resK.Status)
		}
	}
}

// Covers P04-FMT-07 & P04-FMT-08 (non-resync middle corruption and CheckPartialTxnPayload fuzzing).
func TestCompleteCorruptTxnFramesAndNonResync(t *testing.T) {
	sid, _ := journal.ParseStoreID("00112233445566778899aabbccddeeff")
	limits := model.DefaultLimits()
	hdr := buildV2Header(t, sid, limits)
	hdrBytes, _ := journal.EncodeHeader(hdr)
	cid := model.ClientID{1, 2, 3, 4}

	wrapCompleteV2Txn := func(idx uint64, rawPayload []byte) []byte {
		f := make([]byte, journal.FrameHeaderSize+len(rawPayload)+journal.FrameTrailerSize)
		copy(f[0:4], journal.FrameMagicV2)
		binary.BigEndian.PutUint32(f[4:8], uint32(len(rawPayload)))
		binary.BigEndian.PutUint64(f[8:16], idx)
		f[16] = uint8(journal.KindTxn)
		binary.BigEndian.PutUint32(f[20:24], bitwiseCRC32C(f[:20]))
		copy(f[24:24+len(rawPayload)], rawPayload)
		binary.BigEndian.PutUint32(f[24+len(rawPayload):], bitwiseCRC32C(f[:24+len(rawPayload)]))
		return f
	}

	// Build CRC-valid KindTxn frame carrying invalid duplicate mutation keys / bad version.
	dupPayload := []byte{'V', 'D', 'B', 'C', 0, 1, 1}
	dupPayload = append(dupPayload, cid[:]...)
	dupPayload = binary.BigEndian.AppendUint64(dupPayload, 1)
	dupPayload = binary.BigEndian.AppendUint16(dupPayload, 0)
	dupPayload = binary.BigEndian.AppendUint16(dupPayload, 2)
	dupPayload = append(dupPayload, uint8(model.MutDelete), 0, 1, 'x', uint8(model.MutDelete), 0, 1, 'x')
	fBadCanonical := wrapCompleteV2Txn(1, dupPayload)
	resDup := journal.ScanReader(bytes.NewReader(append(append([]byte(nil), hdrBytes...), fBadCanonical...)), -1, model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
	if resDup.Status != journal.ScanCorrupt {
		t.Fatalf("checksum-valid duplicate mutation payload yielded %+v, want ScanCorrupt", resDup)
	}

	// Valid frame 1 followed by corrupt middle frame 2 (carrying "VL02" inside payload) followed by valid frame 3:
	// must stop at frame 2 without resynchronizing on frame 3.
	cmd1, _ := model.NewTransferCommand(cid, 1, []byte("A"), []byte("B"), 1, limits)
	p1, _ := model.EncodeUserCommand(cmd1, limits)
	f1, _ := journal.EncodeTxnFrame(hdr, 1, p1)
	f2, _ := journal.EncodePrimitiveFrameForHeader(hdr, journal.Record{Index: 2, Kind: journal.KindPut, Key: []byte("VL02"), Value: []byte("bad")})
	f2[len(f2)-1] ^= 0xff // corrupt trailer of frame 2
	f3, _ := journal.EncodePrimitiveFrameForHeader(hdr, journal.Record{Index: 3, Kind: journal.KindPut, Key: []byte("c"), Value: []byte("good")})
	var mid bytes.Buffer
	mid.Write(hdrBytes)
	mid.Write(f1)
	mid.Write(f2)
	mid.Write(f3)
	resMid := journal.ScanReader(bytes.NewReader(mid.Bytes()), int64(mid.Len()), model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
	if resMid.Status != journal.ScanCorrupt || resMid.ValidRecords != 1 || resMid.FirstInvalidOffset != int64(len(hdrBytes)+len(f1)) {
		t.Fatalf("middle corrupt txn WAL yielded %+v", resMid)
	}

	// Non-EOF read I/O error during header/body returns ScanIOError, never ScanIncompleteTail.
	errReader := &ioErrPtrReader{data: append(append([]byte(nil), hdrBytes...), f1...), cut: len(hdrBytes) + 10, err: errors.New("io fault")}
	resIO := journal.ScanReader(errReader, -1, model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
	if resIO.Status != journal.ScanIOError {
		t.Fatalf("expected ScanIOError on injected read failure, got %+v", resIO)
	}
}

type ioErrPtrReader struct {
	data []byte
	pos  int
	cut  int
	err  error
}

func (r *ioErrPtrReader) Read(p []byte) (int, error) {
	if r.pos >= r.cut {
		return 0, r.err
	}
	rem := r.cut - r.pos
	if rem > len(p) {
		rem = len(p)
	}
	copy(p, r.data[r.pos:r.pos+rem])
	r.pos += rem
	if r.pos >= r.cut {
		return rem, r.err
	}
	return rem, nil
}

// Covers P04-FMT-08 bounded prefix classifier and v2 scanner fuzzing.
func FuzzTxnPrefix(f *testing.F) {
	sid, _ := journal.ParseStoreID("00112233445566778899aabbccddeeff")
	limits := model.DefaultLimits()
	hdr, _ := journal.HeaderFromLimits(journal.FormatVersion2, sid, limits)
	hdrBytes, _ := journal.EncodeHeader(hdr)
	cmd, _ := model.NewTransferCommand(model.ClientID{1}, 1, []byte("A"), []byte("B"), 10, limits)
	p, _ := model.EncodeUserCommand(cmd, limits)
	frame, _ := journal.EncodeTxnFrame(hdr, 1, p)

	f.Add(uint32(len(p)), p)
	f.Add(uint32(len(p)), p[:len(p)/2])
	f.Add(uint32(math.MaxUint32), []byte("VDBC"))
	f.Add(uint32(39), []byte{0, 1, 2, 3})

	f.Fuzz(func(t *testing.T, declaredLen uint32, partial []byte) {
		if len(partial) > 8192 {
			partial = partial[:8192]
		}
		_, _, _ = journal.CheckPartialTxnPayload(hdr, declaredLen, partial)
		var stream bytes.Buffer
		stream.Write(hdrBytes)
		stream.Write(frame[:10])
		stream.Write(partial)
		res := journal.ScanReader(bytes.NewReader(stream.Bytes()), int64(stream.Len()), model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
		if res.Status == "" {
			t.Fatal("empty scan status")
		}
	})
}
