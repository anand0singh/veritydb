package journal_test

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/storage/journal"
)

// bitwiseCRC32C is an independent table-free Castagnoli reference implementation
// used exclusively to verify golden fixtures and recompute CRCs in negative tests.
func bitwiseCRC32C(data []byte) uint32 {
	crc := uint32(0xffffffff)
	const poly = uint32(0x82f63b78)
	for _, b := range data {
		crc ^= uint32(b)
		for i := 0; i < 8; i++ {
			if crc&1 != 0 {
				crc = (crc >> 1) ^ poly
			} else {
				crc >>= 1
			}
		}
	}
	return crc ^ 0xffffffff
}

func assertJournalErr(t *testing.T, err error, want model.ErrorCode) {
	t.Helper()
	if err == nil {
		t.Fatalf("expected error code %s, got nil", want)
	}
	got, ok := model.ErrorCodeOf(err)
	if !ok || got != want {
		t.Fatalf("expected error code %s, got (%s, %v): %v", want, got, ok, err)
	}
}

func TestFileHeaderGoldenBytes(t *testing.T) {
	// Validate CRC32C check vector "123456789" == 0xe3069283 on both production and oracle.
	if got := journal.CRC32C([]byte("123456789")); got != 0xe3069283 {
		t.Fatalf("journal.CRC32C check vector = 0x%08x, want 0xe3069283", got)
	}
	if got := bitwiseCRC32C([]byte("123456789")); got != 0xe3069283 {
		t.Fatalf("bitwiseCRC32C check vector = 0x%08x, want 0xe3069283", got)
	}

	rawHex, err := os.ReadFile(filepath.Join("testdata", "golden_header.hex"))
	if err != nil {
		t.Fatalf("read golden_header.hex: %v", err)
	}
	wantBytes, err := hex.DecodeString(strings.TrimSpace(string(rawHex)))
	if err != nil {
		t.Fatalf("decode hex: %v", err)
	}
	if len(wantBytes) != journal.HeaderSize {
		t.Fatalf("golden header len = %d, want 64", len(wantBytes))
	}

	sid, err := journal.ParseStoreID("00112233445566778899aabbccddeeff")
	if err != nil {
		t.Fatalf("ParseStoreID: %v", err)
	}
	hdr := journal.Header{
		Version:         journal.FormatVersion1,
		Purpose:         journal.PurposeLocal,
		Encoding:        journal.EncodingBigEnd,
		StoreID:         sid,
		MaxKeyBytes:     1024,
		MaxValueBytes:   65536,
		MaxPayloadBytes: 8 + 1024 + 65536,
	}

	got1, err := journal.EncodeHeader(hdr)
	if err != nil {
		t.Fatalf("EncodeHeader: %v", err)
	}
	got2, err := journal.EncodeHeader(hdr)
	if err != nil {
		t.Fatalf("EncodeHeader repeat: %v", err)
	}
	if !bytes.Equal(got1, wantBytes) || !bytes.Equal(got1, got2) {
		t.Fatalf("header golden mismatch:\ngot:  %x\nwant: %x", got1, wantBytes)
	}

	dec, err := journal.DecodeHeader(wantBytes, model.HardMaxKeyBytes, model.HardMaxValueBytes)
	if err != nil {
		t.Fatalf("DecodeHeader: %v", err)
	}
	if dec != hdr {
		t.Fatalf("decoded header = %+v, want %+v", dec, hdr)
	}
}

func TestPrimitiveFrameGoldenBytes(t *testing.T) {
	metaBytes, err := os.ReadFile(filepath.Join("testdata", "golden_frames.json"))
	if err != nil {
		t.Fatalf("read golden_frames.json: %v", err)
	}
	var meta struct {
		StoreID   string `json:"store_id"`
		HeaderHex string `json:"header_hex"`
		Frames    []struct {
			Index       uint64 `json:"index"`
			Kind        string `json:"kind"`
			StartOffset int64  `json:"start_offset"`
			EndOffset   int64  `json:"end_offset"`
			Length      int    `json:"length"`
			Hex         string `json:"hex"`
		} `json:"frames"`
	}
	if err := json.Unmarshal(metaBytes, &meta); err != nil {
		t.Fatalf("unmarshal golden_frames.json: %v", err)
	}

	recs := []journal.Record{
		{Index: 1, Kind: journal.KindPut, Key: []byte("a"), Value: []byte("x")},
		{Index: 2, Kind: journal.KindPut, Key: []byte{0x00, 0xff}, Value: []byte{}},
		{Index: 3, Kind: journal.KindDelete, Key: []byte("a"), Value: nil},
		{Index: 4, Kind: journal.KindDelete, Key: []byte("missing"), Value: nil},
	}

	var offset int64 = journal.HeaderSize
	for i, fx := range meta.Frames {
		wantFrame, err := hex.DecodeString(fx.Hex)
		if err != nil {
			t.Fatalf("frame %d hex: %v", i, err)
		}
		if len(wantFrame) != fx.Length || offset != fx.StartOffset || offset+int64(len(wantFrame)) != fx.EndOffset {
			t.Fatalf("frame %d offset arithmetic mismatch", i)
		}
		gotFrame, err := journal.EncodeFrame(recs[i], 1024, 65536)
		if err != nil {
			t.Fatalf("EncodeFrame[%d]: %v", i, err)
		}
		if !bytes.Equal(gotFrame, wantFrame) {
			t.Fatalf("frame %d bytes mismatch:\ngot:  %x\nwant: %x", i, gotFrame, wantFrame)
		}
		dec, err := journal.DecodeFrame(wantFrame, recs[i].Index, 1024, 65536)
		if err != nil {
			t.Fatalf("DecodeFrame[%d]: %v", i, err)
		}
		if dec.Index != recs[i].Index || dec.Kind != recs[i].Kind || !bytes.Equal(dec.Key, recs[i].Key) || !bytes.Equal(dec.Value, recs[i].Value) {
			t.Fatalf("decoded frame[%d] mismatch: got %+v, want %+v", i, dec, recs[i])
		}
		if (recs[i].Kind == journal.KindPut && dec.Value == nil) || (recs[i].Kind == journal.KindDelete && dec.Value != nil) {
			t.Fatalf("frame[%d] value nilness mismatch: %+v", i, dec)
		}
		offset += int64(len(wantFrame))
	}

	// Scan full concatenated golden_4cmd_wal.hex and verify final state
	walHex, err := os.ReadFile(filepath.Join("testdata", "golden_4cmd_wal.hex"))
	if err != nil {
		t.Fatalf("read golden_4cmd_wal.hex: %v", err)
	}
	walBytes, err := hex.DecodeString(strings.TrimSpace(string(walHex)))
	if err != nil {
		t.Fatalf("decode wal hex: %v", err)
	}

	type kvEntry struct {
		val    []byte
		mutIdx uint64
	}
	state := make(map[string]kvEntry)
	scanRes := journal.ScanReader(bytes.NewReader(walBytes), int64(len(walBytes)), model.HardMaxKeyBytes, model.HardMaxValueBytes, func(r journal.Record) error {
		switch r.Kind {
		case journal.KindPut:
			state[string(r.Key)] = kvEntry{val: r.Value, mutIdx: r.Index}
		case journal.KindDelete:
			delete(state, string(r.Key))
		}
		return nil
	})
	if scanRes.Status != journal.ScanCleanEOF || scanRes.ValidRecords != 4 || scanRes.LastValidIndex != 4 || scanRes.ValidEndOffset != 212 {
		t.Fatalf("unexpected golden WAL scan result: %+v", scanRes)
	}
	if len(state) != 1 {
		t.Fatalf("expected 1 present key after 4 golden commands, got %d", len(state))
	}
	binEntry, ok := state[string([]byte{0x00, 0xff})]
	if !ok || len(binEntry.val) != 0 || binEntry.mutIdx != 2 {
		t.Fatalf("unexpected binary key state: ok=%v entry=%+v", ok, binEntry)
	}
}

func loadGoldenHeader(t *testing.T) []byte {
	t.Helper()
	rawHex, err := os.ReadFile(filepath.Join("testdata", "golden_header.hex"))
	if err != nil {
		t.Fatalf("read golden_header.hex: %v", err)
	}
	b, err := hex.DecodeString(strings.TrimSpace(string(rawHex)))
	if err != nil {
		t.Fatalf("hex decode: %v", err)
	}
	return b
}

func recomputeHeaderCRC(h []byte) []byte {
	out := append([]byte(nil), h...)
	binary.BigEndian.PutUint32(out[60:64], bitwiseCRC32C(out[:60]))
	return out
}

func TestBadOrIncompatibleFileHeader(t *testing.T) {
	base := loadGoldenHeader(t)

	// Empty and short header truncations
	for _, n := range []int{0, 1, 7, 16, 59, 63} {
		res := journal.ScanReader(bytes.NewReader(base[:n]), int64(n), model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
		if res.Status != journal.ScanCorrupt {
			t.Fatalf("header len %d: got status %s, want CORRUPT", n, res.Status)
		}
	}

	cases := []struct {
		name         string
		mutate       func([]byte)
		recomputeCRC bool
		wantCode     model.ErrorCode
	}{
		{"bad_magic", func(b []byte) { b[0] = 'X' }, true, model.ErrCorruption},
		{"bad_crc", func(b []byte) { b[63] ^= 0x01 }, false, model.ErrCorruption},
		{"unsupported_version", func(b []byte) { binary.BigEndian.PutUint16(b[8:10], 2) }, true, model.ErrUnsupportedVersion},
		{"wrong_header_len", func(b []byte) { binary.BigEndian.PutUint16(b[10:12], 128) }, true, model.ErrUnsupportedVersion},
		{"foreign_purpose_raft", func(b []byte) { binary.BigEndian.PutUint16(b[12:14], 2) }, true, model.ErrUnsupportedVersion},
		{"unsupported_encoding", func(b []byte) { binary.BigEndian.PutUint16(b[14:16], 2) }, true, model.ErrUnsupportedVersion},
		{"zero_store_id", func(b []byte) { copy(b[16:32], make([]byte, 16)) }, true, model.ErrCorruption},
		{"nonzero_reserved", func(b []byte) { b[50] = 0x01 }, true, model.ErrCorruption},
		{"zero_max_key", func(b []byte) { binary.BigEndian.PutUint32(b[32:36], 0) }, true, model.ErrInvalidConfig},
		{"excessive_max_key", func(b []byte) { binary.BigEndian.PutUint32(b[32:36], model.HardMaxKeyBytes+1) }, true, model.ErrInvalidConfig},
		{"below_min_max_val", func(b []byte) { binary.BigEndian.PutUint32(b[36:40], 4) }, true, model.ErrInvalidConfig},
		{"inconsistent_max_payload", func(b []byte) { binary.BigEndian.PutUint32(b[40:44], 99999) }, true, model.ErrCorruption},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := append([]byte(nil), base...)
			tc.mutate(b)
			if tc.recomputeCRC {
				b = recomputeHeaderCRC(b)
			}
			_, err := journal.DecodeHeader(b, model.HardMaxKeyBytes, model.HardMaxValueBytes)
			assertJournalErr(t, err, tc.wantCode)

			res := journal.ScanReader(bytes.NewReader(b), int64(len(b)), model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
			if res.Status == journal.ScanCleanEOF || res.Status == journal.ScanIncompleteTail {
				t.Fatalf("%s unexpectedly classified as %s", tc.name, res.Status)
			}
		})
	}
}

func makeFrameWithHeaderCRC(idx uint64, kind uint8, flags uint8, reserved uint16, payload []byte, corruptHdrCRC bool) []byte {
	f := make([]byte, 24+len(payload)+4)
	copy(f[0:4], journal.FrameMagic)
	binary.BigEndian.PutUint32(f[4:8], uint32(len(payload)))
	binary.BigEndian.PutUint64(f[8:16], idx)
	f[16] = kind
	f[17] = flags
	binary.BigEndian.PutUint16(f[18:20], reserved)
	hcrc := bitwiseCRC32C(f[:20])
	if corruptHdrCRC {
		hcrc ^= 0xff
	}
	binary.BigEndian.PutUint32(f[20:24], hcrc)
	copy(f[24:24+len(payload)], payload)
	binary.BigEndian.PutUint32(f[24+len(payload):], bitwiseCRC32C(f[:24+len(payload)]))
	return f
}

func TestInvalidRecordHeaderComplete(t *testing.T) {
	hdr := loadGoldenHeader(t)
	validPayload := []byte{0, 0, 0, 1, 0, 0, 0, 1, 'a', 'x'}

	cases := []struct {
		name       string
		frame      []byte
		wantStatus journal.ScanStatus
	}{
		{"wrong_magic", func() []byte {
			f := makeFrameWithHeaderCRC(1, 1, 0, 0, validPayload, false)
			f[0] = 'Z'
			binary.BigEndian.PutUint32(f[20:24], bitwiseCRC32C(f[:20]))
			binary.BigEndian.PutUint32(f[len(f)-4:], bitwiseCRC32C(f[:len(f)-4]))
			return f
		}(), journal.ScanCorrupt},
		{"unknown_kind_with_valid_crc", makeFrameWithHeaderCRC(1, 9, 0, 0, validPayload, false), journal.ScanUnsupportedFormat},
		{"nonzero_flags_with_valid_crc", makeFrameWithHeaderCRC(1, 1, 1, 0, validPayload, false), journal.ScanCorrupt},
		{"nonzero_reserved_with_valid_crc", makeFrameWithHeaderCRC(1, 1, 0, 1, validPayload, false), journal.ScanCorrupt},
		{"bad_header_crc", makeFrameWithHeaderCRC(1, 1, 0, 0, validPayload, true), journal.ScanCorrupt},
		{"huge_declared_payload_short_file", func() []byte {
			// Complete 24-byte header declaring 500 MiB payload with valid header CRC and immediate EOF!
			f := make([]byte, 24)
			copy(f[0:4], journal.FrameMagic)
			binary.BigEndian.PutUint32(f[4:8], 500*1024*1024)
			binary.BigEndian.PutUint64(f[8:16], 1)
			f[16] = 1
			binary.BigEndian.PutUint32(f[20:24], bitwiseCRC32C(f[:20]))
			return f
		}(), journal.ScanCorrupt},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wal := append(append([]byte(nil), hdr...), tc.frame...)
			res := journal.ScanReader(bytes.NewReader(wal), int64(len(wal)), model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
			if res.Status != tc.wantStatus {
				t.Fatalf("%s: got status %s, want %s (reason=%s)", tc.name, res.Status, tc.wantStatus, res.Reason)
			}
			if res.ValidEndOffset != 64 || res.FirstInvalidOffset != 64 {
				t.Fatalf("%s: unexpected offsets %+v", tc.name, res)
			}
		})
	}
}

func TestCanonicalPayloadAndTrailerRejection(t *testing.T) {
	hdr := loadGoldenHeader(t)

	cases := []struct {
		name  string
		frame []byte
	}{
		// PUT key_len=0 with valid outer CRC
		{"put_zero_key_len", makeFrameWithHeaderCRC(1, 1, 0, 0, []byte{0, 0, 0, 0, 0, 0, 0, 1, 'x'}, false)},
		// PUT key_len > maxKey (1025)
		{"put_oversized_key", makeFrameWithHeaderCRC(1, 1, 0, 0, append([]byte{0, 0, 4, 1, 0, 0, 0, 0}, make([]byte, 1025)...), false)},
		// PUT key_len+val_len+8 != L
		{"put_inconsistent_lengths", makeFrameWithHeaderCRC(1, 1, 0, 0, []byte{0, 0, 0, 1, 0, 0, 0, 2, 'a', 'x'}, false)},
		// DELETE with extra trailing byte inside L (key_len=1, L=6)
		{"delete_extra_byte", makeFrameWithHeaderCRC(1, 2, 0, 0, []byte{0, 0, 0, 1, 'a', 'z'}, false)},
		// Bad frame trailer CRC
		{"bad_trailer_crc", func() []byte {
			f := makeFrameWithHeaderCRC(1, 1, 0, 0, []byte{0, 0, 0, 1, 0, 0, 0, 1, 'a', 'x'}, false)
			f[len(f)-1] ^= 0xff
			return f
		}()},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			wal := append(append([]byte(nil), hdr...), tc.frame...)
			res := journal.ScanReader(bytes.NewReader(wal), int64(len(wal)), model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
			if res.Status != journal.ScanCorrupt {
				t.Fatalf("%s: got status %s, want CORRUPT", tc.name, res.Status)
			}
			if res.FirstInvalidOffset != 64 || res.ValidRecords != 0 {
				t.Fatalf("%s: unexpected result %+v", tc.name, res)
			}
		})
	}
}

func TestIndexContinuityAndArithmetic(t *testing.T) {
	hdr := loadGoldenHeader(t)
	f1, err := journal.EncodeFrame(journal.Record{Index: 1, Kind: journal.KindPut, Key: []byte("a"), Value: []byte("1")}, 1024, 65536)
	if err != nil {
		t.Fatalf("EncodeFrame 1: %v", err)
	}
	f2Valid, err := journal.EncodeFrame(journal.Record{Index: 2, Kind: journal.KindPut, Key: []byte("b"), Value: []byte("2")}, 1024, 65536)
	if err != nil {
		t.Fatalf("EncodeFrame 2: %v", err)
	}

	badIndices := []struct {
		name string
		idx  uint64
	}{
		{"zero_index", 0},
		{"repeated_index", 1},
		{"gap_index", 3},
	}
	for _, tc := range badIndices {
		t.Run(tc.name, func(t *testing.T) {
			bad := makeFrameWithHeaderCRC(tc.idx, 1, 0, 0, []byte{0, 0, 0, 1, 0, 0, 0, 1, 'x', 'y'}, false)
			// Append another valid-looking frame (index 2) after bad frame to verify no resynchronization!
			wal := append(append(append(append([]byte(nil), hdr...), f1...), bad...), f2Valid...)
			replayed := 0
			res := journal.ScanReader(bytes.NewReader(wal), int64(len(wal)), model.HardMaxKeyBytes, model.HardMaxValueBytes, func(r journal.Record) error {
				replayed++
				return nil
			})
			if res.Status != journal.ScanCorrupt || replayed != 1 || res.FirstInvalidOffset != int64(64+len(f1)) {
				t.Fatalf("%s: status=%s replayed=%d firstInvalid=%d", tc.name, res.Status, replayed, res.FirstInvalidOffset)
			}
		})
	}

	// Backwards index after index 2
	f2, _ := journal.EncodeFrame(journal.Record{Index: 2, Kind: journal.KindDelete, Key: []byte("absent")}, 1024, 65536)
	backwards := makeFrameWithHeaderCRC(1, 2, 0, 0, []byte{0, 0, 0, 1, 'a'}, false)
	walBack := append(append(append(append([]byte(nil), hdr...), f1...), f2...), backwards...)
	res := journal.ScanReader(bytes.NewReader(walBack), int64(len(walBack)), model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
	if res.Status != journal.ScanCorrupt || res.LastValidIndex != 2 {
		t.Fatalf("backwards index: %+v", res)
	}

	// Checked index & offset arithmetic at MaxUint64 / MaxInt64
	if next, err := journal.CheckedNextIndex(0); err != nil || next != 1 {
		t.Fatalf("CheckedNextIndex(0) = (%d, %v)", next, err)
	}
	if _, err := journal.CheckedNextIndex(math.MaxUint64); err == nil {
		t.Fatalf("CheckedNextIndex(MaxUint64) must fail")
	}
	if off, err := journal.CheckedAddInt64Offset(math.MaxInt64-10, 10); err != nil || off != math.MaxInt64 {
		t.Fatalf("CheckedAddInt64Offset max boundary failed: (%d, %v)", off, err)
	}
	if _, err := journal.CheckedAddInt64Offset(math.MaxInt64-10, 11); err == nil {
		t.Fatalf("CheckedAddInt64Offset overflow must fail")
	}
}

func TestDecoderOwnershipAndGiantLengths(t *testing.T) {
	k := []byte("owned-key")
	v := []byte("owned-value")
	frame, err := journal.EncodeFrame(journal.Record{Index: 1, Kind: journal.KindPut, Key: k, Value: v}, 1024, 65536)
	if err != nil {
		t.Fatalf("EncodeFrame: %v", err)
	}
	// Mutate caller slices
	k[0] = 'X'
	v[0] = 'Y'

	dec, err := journal.DecodeFrame(frame, 1, 1024, 65536)
	if err != nil {
		t.Fatalf("DecodeFrame: %v", err)
	}
	// Corrupt source frame buffer after DecodeFrame returns
	for i := range frame {
		frame[i] ^= 0xff
	}
	if string(dec.Key) != "owned-key" || string(dec.Value) != "owned-value" {
		t.Fatalf("decoded record aliased caller or input buffer: key=%q val=%q", dec.Key, dec.Value)
	}

	// Giant declared length in small buffer must fail immediately without OOM
	giantHdr := make([]byte, 24)
	copy(giantHdr[0:4], journal.FrameMagic)
	binary.BigEndian.PutUint32(giantHdr[4:8], math.MaxUint32)
	binary.BigEndian.PutUint64(giantHdr[8:16], 1)
	giantHdr[16] = 1
	binary.BigEndian.PutUint32(giantHdr[20:24], bitwiseCRC32C(giantHdr[:20]))
	_, err = journal.DecodeFrameHeader(giantHdr, 1, 1024, 65536, 8+1024+65536)
	assertJournalErr(t, err, model.ErrCorruption)
}

func FuzzDecodeFrame(f *testing.F) {
	f1, _ := journal.EncodeFrame(journal.Record{Index: 1, Kind: journal.KindPut, Key: []byte("a"), Value: []byte("x")}, 1024, 65536)
	f2, _ := journal.EncodeFrame(journal.Record{Index: 1, Kind: journal.KindPut, Key: []byte{0x00, 0xff}, Value: []byte{}}, 1024, 65536)
	f3, _ := journal.EncodeFrame(journal.Record{Index: 1, Kind: journal.KindDelete, Key: []byte("a")}, 1024, 65536)
	f.Add(f1)
	f.Add(f2)
	f.Add(f3)
	f.Add([]byte("VL01\xff\xff\xff\xff"))

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 70000 {
			return
		}
		rec, err := journal.DecodeFrame(data, 1, 1024, 65536)
		if err != nil {
			return
		}
		re, err := journal.EncodeFrame(rec, 1024, 65536)
		if err != nil {
			t.Fatalf("decoded valid frame failed re-encoding: %v", err)
		}
		if !bytes.Equal(data, re) {
			t.Fatalf("frame canonical round-trip mismatch")
		}
	})
}

func FuzzFramePrefix(f *testing.F) {
	hdrHex, err := os.ReadFile(filepath.Join("testdata", "golden_header.hex"))
	if err != nil {
		f.Fatal(err)
	}
	hdr, err := hex.DecodeString(strings.TrimSpace(string(hdrHex)))
	if err != nil {
		f.Fatal(err)
	}
	f1, _ := journal.EncodeFrame(journal.Record{Index: 1, Kind: journal.KindPut, Key: []byte("k"), Value: []byte("val")}, 1024, 65536)
	for cut := 0; cut <= len(f1); cut++ {
		f.Add(f1[:cut])
	}
	f.Add([]byte("VL01\x00\x00\x00\x05\x00\x00\x00\x00\x00\x00\x00\x01\x09"))

	f.Fuzz(func(t *testing.T, tail []byte) {
		if len(tail) > 70000 {
			return
		}
		wal := make([]byte, 0, len(hdr)+len(tail))
		wal = append(wal, hdr...)
		wal = append(wal, tail...)
		res := journal.ScanReader(bytes.NewReader(wal), int64(len(wal)), model.HardMaxKeyBytes, model.HardMaxValueBytes, nil)
		switch res.Status {
		case journal.ScanCleanEOF, journal.ScanIncompleteTail, journal.ScanCorrupt, journal.ScanUnsupportedFormat:
		default:
			t.Fatalf("unexpected scan status %s", res.Status)
		}
	})
}
