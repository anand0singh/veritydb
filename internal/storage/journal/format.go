// Package journal implements the VerityDB Phase 02 local write-ahead journal
// binary framing (VDBLOC01 file header, VL01 record frames), Castagnoli CRC32C
// validation, canonical streaming scanner, and OS ownership/durability adapters.
package journal

import (
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"hash/crc32"
	"math"

	"veritydb/internal/model"
)

const (
	FileMagic               = "VDBLOC01"
	FrameMagic              = "VL01"
	FileMagicV2             = "VDBLOC02"
	FrameMagicV2            = "VL02"
	HeaderSize              = 64
	FrameHeaderSize         = 24
	FrameTrailerSize        = 4
	FormatVersion1   uint16 = 1
	FormatVersion2   uint16 = 2
	PurposeLocal     uint16 = 1
	PurposeLocalV2   uint16 = 2
	EncodingBigEnd   uint16 = 1
	EncodingV2       uint16 = 2

	// Minimum persisted value ceiling matches Phase 01 model.Limits (8 bytes for int64).
	MinMaxValueBytes uint32 = 8

	// MinUserTxnBytes is the smallest valid VDBC v1 UserTxn command (7B hdr + 16B id + 8B seq + 2B acnt + 2B mcnt + 4B min clause).
	MinUserTxnBytes uint32 = 39
)

var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

// PrimitiveKind identifies a single-node local journal command kind.
type PrimitiveKind uint8

const (
	KindPut    PrimitiveKind = 1
	KindDelete PrimitiveKind = 2
	KindTxn    PrimitiveKind = 3
)

// String returns the canonical textual name for PrimitiveKind.
func (k PrimitiveKind) String() string {
	switch k {
	case KindPut:
		return "PUT"
	case KindDelete:
		return "DELETE"
	case KindTxn:
		return "TXN"
	default:
		return "UNKNOWN"
	}
}

// StoreID is the unique 128-bit durable identity generated on CreateLocal.
type StoreID [16]byte

// IsZero reports whether the StoreID is all-zero (invalid).
func (id StoreID) IsZero() bool {
	return id == (StoreID{})
}

// String returns the canonical 32-character lowercase hex representation.
func (id StoreID) String() string {
	return hex.EncodeToString(id[:])
}

// ParseStoreID strictly parses a 32-char lowercase hex StoreID and rejects all-zero.
func ParseStoreID(raw string) (StoreID, error) {
	var id StoreID
	if len(raw) != 32 {
		return id, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "store_id",
			"store_id must be 32 lowercase hex characters, got length %d", len(raw))
	}
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return id, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "store_id",
				"store_id must contain only lowercase hexadecimal digits [0-9a-f]")
		}
	}
	b, err := hex.DecodeString(raw)
	if err != nil || len(b) != 16 {
		return id, model.WrapError(model.ErrInvalidConfig, model.CategoryConfig, "store_id", "invalid hex store_id", err)
	}
	copy(id[:], b)
	if id.IsZero() {
		return StoreID{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "store_id", "all-zero store_id is prohibited")
	}
	return id, nil
}

// NewRandomStoreID generates a nonzero 128-bit StoreID from crypto/rand.
func NewRandomStoreID() (StoreID, error) {
	return NewRandomStoreIDFrom(rand.Reader)
}

// NewRandomStoreIDFrom generates a nonzero 128-bit StoreID from an entropy reader.
func NewRandomStoreIDFrom(entropy interface{ Read([]byte) (int, error) }) (StoreID, error) {
	if entropy == nil {
		return StoreID{}, model.NewError(model.ErrIO, model.CategoryStorage, "store_id", "nil entropy source")
	}
	var id StoreID
	for attempt := 0; attempt < 8; attempt++ {
		n, err := entropy.Read(id[:])
		if err != nil {
			return StoreID{}, model.WrapError(model.ErrIO, model.CategoryStorage, "store_id", "failed reading secure randomness", err)
		}
		if n != len(id) {
			return StoreID{}, model.NewError(model.ErrIO, model.CategoryStorage, "store_id", "short entropy read for store_id")
		}
		if !id.IsZero() {
			return id, nil
		}
	}
	return StoreID{}, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "store_id", "entropy generated all-zero store_id repeatedly")
}

// Header represents the persisted 64-byte VDBLOC01 or VDBLOC02 journal header.
// For FormatVersion1, TransactionLimit, MaxAssertions, and MaxMutations are zero.
type Header struct {
	Version          uint16
	Purpose          uint16
	Encoding         uint16
	StoreID          StoreID
	MaxKeyBytes      uint32
	MaxValueBytes    uint32
	MaxPayloadBytes  uint32
	TransactionLimit uint32
	MaxAssertions    uint16
	MaxMutations     uint16
}

// SupportsTransactions reports whether h is a format version that persists and admits KindTxn frames.
func (h Header) SupportsTransactions() bool {
	return h.Version == FormatVersion2
}

// SemanticLimits returns the persisted model.Limits enforced when decoding commands
// stored under h. Operational read/scan ceilings use VerityDB defaults unless overridden.
func (h Header) SemanticLimits() (model.Limits, error) {
	if h.Version == FormatVersion1 {
		return model.Limits{
			MaxKeyBytes:      int(h.MaxKeyBytes),
			MaxValueBytes:    int(h.MaxValueBytes),
			MaxAssertions:    model.DefaultMaxAssertions,
			MaxMutations:     model.DefaultMaxMutations,
			MaxCommandBytes:  int(minCommandBytesFor(h.MaxKeyBytes, h.MaxValueBytes)),
			MaxReadBatchKeys: model.DefaultMaxReadBatchKeys,
			MaxScanKeys:      model.DefaultMaxScanKeys,
		}, nil
	}
	if h.Version != FormatVersion2 {
		return model.Limits{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "header.version",
			"unsupported journal format version %d", h.Version)
	}
	limits := model.Limits{
		MaxKeyBytes:      int(h.MaxKeyBytes),
		MaxValueBytes:    int(h.MaxValueBytes),
		MaxAssertions:    int(h.MaxAssertions),
		MaxMutations:     int(h.MaxMutations),
		MaxCommandBytes:  int(h.TransactionLimit),
		MaxReadBatchKeys: model.DefaultMaxReadBatchKeys,
		MaxScanKeys:      model.DefaultMaxScanKeys,
	}
	if err := limits.Validate(); err != nil {
		return model.Limits{}, err
	}
	return limits, nil
}

// Record represents one decoded local primitive or transaction entry.
type Record struct {
	Index    uint64
	Kind     PrimitiveKind
	Key      []byte
	Value    []byte             // Present (non-nil) for KindPut; nil for KindDelete/KindTxn
	Txn      *model.UserCommand // Non-nil iff KindTxn
	RawTxn   []byte             // Owned canonical VDBC v1 UserTxn bytes iff KindTxn
	FrameVer uint16             // 1 for VL01, 2 for VL02 (optional when constructing records)
}

// CRC32C computes the big-endian Castagnoli CRC32C checksum over data.
func CRC32C(data []byte) uint32 {
	return crc32.Checksum(data, castagnoliTable)
}

// ComputeMaxPayloadBytes returns checked 8 + maxKey + maxVal or an error on overflow/invalid bounds.
func ComputeMaxPayloadBytes(maxKey, maxVal uint32) (uint32, error) {
	sum := uint64(8) + uint64(maxKey) + uint64(maxVal)
	if sum > math.MaxUint32 {
		return 0, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "max_payload_bytes", "payload limit overflows uint32")
	}
	return uint32(sum), nil
}

func minCommandBytesFor(maxKey, maxVal uint32) uint64 {
	// envelopeHeader(7) + clientID(16) + seq(8) + counts(4) + MutPut(1+2+maxKey+4+maxVal)
	m := uint64(42) + uint64(maxKey) + uint64(maxVal)
	if m < 64 {
		return 64
	}
	return m
}

// ComputeV2MaxPayloadBytes returns max(8 + maxKey + maxVal, txLimit) with overflow checks.
func ComputeV2MaxPayloadBytes(maxKey, maxVal, txLimit uint32) (uint32, error) {
	primMax, err := ComputeMaxPayloadBytes(maxKey, maxVal)
	if err != nil {
		return 0, err
	}
	maxPayload := uint64(primMax)
	if uint64(txLimit) > maxPayload {
		maxPayload = uint64(txLimit)
	}
	if maxPayload+uint64(FrameHeaderSize)+uint64(FrameTrailerSize) > math.MaxInt32 {
		return 0, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "max_payload_bytes",
			"v2 max frame size exceeds int32 bound")
	}
	return uint32(maxPayload), nil
}

// HeaderFromLimits constructs a validated VDBLOC01 or VDBLOC02 Header for storeID and limits.
func HeaderFromLimits(version uint16, storeID StoreID, limits model.Limits) (Header, error) {
	if err := limits.Validate(); err != nil {
		return Header{}, err
	}
	switch version {
	case FormatVersion1:
		maxPayload, err := ComputeMaxPayloadBytes(uint32(limits.MaxKeyBytes), uint32(limits.MaxValueBytes))
		if err != nil {
			return Header{}, err
		}
		return Header{
			Version:         FormatVersion1,
			Purpose:         PurposeLocal,
			Encoding:        EncodingBigEnd,
			StoreID:         storeID,
			MaxKeyBytes:     uint32(limits.MaxKeyBytes),
			MaxValueBytes:   uint32(limits.MaxValueBytes),
			MaxPayloadBytes: maxPayload,
		}, nil
	case FormatVersion2:
		maxPayload, err := ComputeV2MaxPayloadBytes(uint32(limits.MaxKeyBytes), uint32(limits.MaxValueBytes), uint32(limits.MaxCommandBytes))
		if err != nil {
			return Header{}, err
		}
		return Header{
			Version:          FormatVersion2,
			Purpose:          PurposeLocalV2,
			Encoding:         EncodingV2,
			StoreID:          storeID,
			MaxKeyBytes:      uint32(limits.MaxKeyBytes),
			MaxValueBytes:    uint32(limits.MaxValueBytes),
			MaxPayloadBytes:  maxPayload,
			TransactionLimit: uint32(limits.MaxCommandBytes),
			MaxAssertions:    uint16(limits.MaxAssertions),
			MaxMutations:     uint16(limits.MaxMutations),
		}, nil
	default:
		return Header{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "header.version",
			"unsupported journal format version %d", version)
	}
}

// ValidateHeader verifies header metadata and bounds against compiled hard caps.
func ValidateHeader(h Header, hardMaxKey, hardMaxVal uint32) error {
	if h.StoreID.IsZero() {
		return model.NewError(model.ErrCorruption, model.CategoryCorruption, "header.store_id", "all-zero store_id is invalid")
	}
	if h.MaxKeyBytes < 1 || h.MaxKeyBytes > hardMaxKey || h.MaxKeyBytes > model.HardMaxKeyBytes {
		return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "header.max_key_bytes",
			"max_key_bytes %d outside supported range [1, %d]", h.MaxKeyBytes, hardMaxKey)
	}
	if h.MaxValueBytes < MinMaxValueBytes || h.MaxValueBytes > hardMaxVal || h.MaxValueBytes > model.HardMaxValueBytes {
		return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "header.max_value_bytes",
			"max_value_bytes %d outside supported range [%d, %d]", h.MaxValueBytes, MinMaxValueBytes, hardMaxVal)
	}

	switch h.Version {
	case FormatVersion1:
		if h.Purpose != PurposeLocal {
			return model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "header.purpose",
				"unsupported journal purpose %d (expected local primitive journal %d)", h.Purpose, PurposeLocal)
		}
		if h.Encoding != EncodingBigEnd {
			return model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "header.encoding",
				"unsupported journal encoding %d (supported: %d)", h.Encoding, EncodingBigEnd)
		}
		if h.TransactionLimit != 0 || h.MaxAssertions != 0 || h.MaxMutations != 0 {
			return model.NewError(model.ErrCorruption, model.CategoryCorruption, "header.reserved",
				"format version 1 prohibits v2 transaction bounds")
		}
		wantPayload, err := ComputeMaxPayloadBytes(h.MaxKeyBytes, h.MaxValueBytes)
		if err != nil {
			return err
		}
		if h.MaxPayloadBytes != wantPayload {
			return model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "header.max_payload_bytes",
				"inconsistent max_payload_bytes %d (expected 8+%d+%d=%d)", h.MaxPayloadBytes, h.MaxKeyBytes, h.MaxValueBytes, wantPayload)
		}
		return nil

	case FormatVersion2:
		if h.Purpose != PurposeLocalV2 {
			return model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "header.purpose",
				"unsupported v2 journal purpose %d (expected %d)", h.Purpose, PurposeLocalV2)
		}
		if h.Encoding != EncodingV2 {
			return model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "header.encoding",
				"unsupported v2 journal encoding %d (expected %d)", h.Encoding, EncodingV2)
		}
		if h.MaxAssertions < 1 || int(h.MaxAssertions) > model.HardMaxAssertions {
			return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "header.max_assertions",
				"max_assertions %d outside supported range [1, %d]", h.MaxAssertions, model.HardMaxAssertions)
		}
		if h.MaxMutations < 1 || int(h.MaxMutations) > model.HardMaxMutations {
			return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "header.max_mutations",
				"max_mutations %d outside supported range [1, %d]", h.MaxMutations, model.HardMaxMutations)
		}
		minCmd := minCommandBytesFor(h.MaxKeyBytes, h.MaxValueBytes)
		if uint64(h.TransactionLimit) < minCmd || int(h.TransactionLimit) > model.HardMaxCommandBytes {
			return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "header.transaction_limit",
				"transaction_limit %d outside supported range [%d, %d]", h.TransactionLimit, minCmd, model.HardMaxCommandBytes)
		}
		wantPayload, err := ComputeV2MaxPayloadBytes(h.MaxKeyBytes, h.MaxValueBytes, h.TransactionLimit)
		if err != nil {
			return err
		}
		if h.MaxPayloadBytes != wantPayload {
			return model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "header.max_payload_bytes",
				"inconsistent v2 max_payload_bytes %d (expected %d)", h.MaxPayloadBytes, wantPayload)
		}
		return nil

	default:
		return model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "header.version",
			"unsupported journal format version %d (supported: %d, %d)", h.Version, FormatVersion1, FormatVersion2)
	}
}

// EncodeHeader validates and serializes a 64-byte VDBLOC01 or VDBLOC02 file header.
func EncodeHeader(h Header) ([]byte, error) {
	if err := ValidateHeader(h, model.HardMaxKeyBytes, model.HardMaxValueBytes); err != nil {
		return nil, err
	}
	buf := make([]byte, HeaderSize)
	if h.Version == FormatVersion1 {
		copy(buf[0:8], FileMagic)
	} else {
		copy(buf[0:8], FileMagicV2)
	}
	binary.BigEndian.PutUint16(buf[8:10], h.Version)
	binary.BigEndian.PutUint16(buf[10:12], HeaderSize)
	binary.BigEndian.PutUint16(buf[12:14], h.Purpose)
	binary.BigEndian.PutUint16(buf[14:16], h.Encoding)
	copy(buf[16:32], h.StoreID[:])
	binary.BigEndian.PutUint32(buf[32:36], h.MaxKeyBytes)
	binary.BigEndian.PutUint32(buf[36:40], h.MaxValueBytes)
	binary.BigEndian.PutUint32(buf[40:44], h.MaxPayloadBytes)
	if h.Version == FormatVersion2 {
		binary.BigEndian.PutUint32(buf[44:48], h.TransactionLimit)
		binary.BigEndian.PutUint16(buf[48:50], h.MaxAssertions)
		binary.BigEndian.PutUint16(buf[50:52], h.MaxMutations)
		// bytes 52:60 remain all zero
	}
	// bytes 44:60 remain all zero for V1
	crc := CRC32C(buf[0:60])
	binary.BigEndian.PutUint32(buf[60:64], crc)
	return buf, nil
}

// DecodeHeader strictly decodes and validates a 64-byte VDBLOC01 or VDBLOC02 header.
func DecodeHeader(data []byte, hardMaxKey, hardMaxVal uint32) (Header, error) {
	if len(data) != HeaderSize {
		return Header{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "header",
			"invalid journal header size %d (expected %d)", len(data), HeaderSize)
	}
	isV1 := bytes.Equal(data[0:8], []byte(FileMagic))
	isV2 := bytes.Equal(data[0:8], []byte(FileMagicV2))
	if !isV1 && !isV2 {
		return Header{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "header.magic", "invalid journal file magic")
	}
	wantCRC := binary.BigEndian.Uint32(data[60:64])
	gotCRC := CRC32C(data[0:60])
	if wantCRC != gotCRC {
		return Header{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "header.crc32c",
			"header checksum mismatch: stored 0x%08x, computed 0x%08x", wantCRC, gotCRC)
	}
	hdrLen := binary.BigEndian.Uint16(data[10:12])
	if hdrLen != HeaderSize {
		return Header{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "header.length",
			"unsupported header length %d (expected %d)", hdrLen, HeaderSize)
	}
	ver := binary.BigEndian.Uint16(data[8:10])
	if isV1 && ver != FormatVersion1 {
		return Header{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "header.version",
			"unsupported journal format version %d for magic VDBLOC01 (expected 1)", ver)
	}
	if isV2 && ver != FormatVersion2 {
		return Header{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "header.version",
			"unsupported journal format version %d for magic VDBLOC02 (expected 2)", ver)
	}

	reservedStart := 44
	if isV2 {
		reservedStart = 52
	}
	for i := reservedStart; i < 60; i++ {
		if data[i] != 0 {
			return Header{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "header.reserved",
				"non-zero reserved header byte at offset %d", i)
		}
	}

	var sid StoreID
	copy(sid[:], data[16:32])
	h := Header{
		Version:         ver,
		Purpose:         binary.BigEndian.Uint16(data[12:14]),
		Encoding:        binary.BigEndian.Uint16(data[14:16]),
		StoreID:         sid,
		MaxKeyBytes:     binary.BigEndian.Uint32(data[32:36]),
		MaxValueBytes:   binary.BigEndian.Uint32(data[36:40]),
		MaxPayloadBytes: binary.BigEndian.Uint32(data[40:44]),
	}
	if isV2 {
		h.TransactionLimit = binary.BigEndian.Uint32(data[44:48])
		h.MaxAssertions = binary.BigEndian.Uint16(data[48:50])
		h.MaxMutations = binary.BigEndian.Uint16(data[50:52])
	}
	if err := ValidateHeader(h, hardMaxKey, hardMaxVal); err != nil {
		return Header{}, err
	}
	return h, nil
}

// DecodeHeaderV1 represents a frozen legacy v1-only header decoder proving that
// un-upgraded readers reject VDBLOC02 explicitly rather than opening or truncating it.
func DecodeHeaderV1(data []byte, hardMaxKey, hardMaxVal uint32) (Header, error) {
	if len(data) != HeaderSize {
		return Header{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "header",
			"invalid journal header size %d (expected %d)", len(data), HeaderSize)
	}
	if bytes.Equal(data[0:8], []byte(FileMagicV2)) {
		return Header{}, model.NewError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "header.magic",
			"VDBLOC02 journal requires version-two capable VerityDB binary (legacy reader rejects v2)")
	}
	hdr, err := DecodeHeader(data, hardMaxKey, hardMaxVal)
	if err != nil {
		return Header{}, err
	}
	if hdr.Version != FormatVersion1 {
		return Header{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "header.version",
			"legacy decoder supports format version 1 only (got %d)", hdr.Version)
	}
	return hdr, nil
}

// ValidateRecord checks primitive structural invariants and returns an owned deep copy.
func ValidateRecord(rec Record, maxKey, maxVal uint32) (Record, error) {
	if rec.Index == 0 {
		return Record{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "record.index", "record index must be >= 1")
	}
	if len(rec.Key) == 0 {
		return Record{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "record.key", "key must not be empty")
	}
	if uint64(len(rec.Key)) > uint64(maxKey) {
		return Record{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "record.key",
			"key length %d exceeds persisted limit %d", len(rec.Key), maxKey)
	}
	keyCopy := make([]byte, len(rec.Key))
	copy(keyCopy, rec.Key)

	switch rec.Kind {
	case KindPut:
		if uint64(len(rec.Value)) > uint64(maxVal) {
			return Record{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "record.value",
				"value length %d exceeds persisted limit %d", len(rec.Value), maxVal)
		}
		valCopy := make([]byte, len(rec.Value))
		copy(valCopy, rec.Value)
		return Record{
			Index: rec.Index,
			Kind:  KindPut,
			Key:   keyCopy,
			Value: valCopy,
		}, nil
	case KindDelete:
		if rec.Value != nil {
			return Record{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "record.value",
				"DELETE record prohibits non-nil value")
		}
		return Record{
			Index: rec.Index,
			Kind:  KindDelete,
			Key:   keyCopy,
			Value: nil,
		}, nil
	default:
		return Record{}, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "record.kind",
			"unsupported primitive record kind %d", rec.Kind)
	}
}

// EncodeFrame validates rec and encodes a complete VL01 primitive frame (24B header + payload + 4B CRC32C).
func EncodeFrame(rec Record, maxKey, maxVal uint32) ([]byte, error) {
	return encodePrimitiveFrameWithMagic(FrameMagic, rec, maxKey, maxVal)
}

// EncodePrimitiveFrameForHeader encodes a primitive PUT/DELETE frame using VL01 (on v1) or VL02 (on v2).
func EncodePrimitiveFrameForHeader(hdr Header, rec Record) ([]byte, error) {
	magic := FrameMagic
	if hdr.Version == FormatVersion2 {
		magic = FrameMagicV2
	} else if hdr.Version != FormatVersion1 {
		return nil, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "header.version",
			"unsupported journal format version %d", hdr.Version)
	}
	return encodePrimitiveFrameWithMagic(magic, rec, hdr.MaxKeyBytes, hdr.MaxValueBytes)
}

// EncodeTxnFrame validates canonicalTxn against hdr's persisted semantic limits and encodes
// one complete VL02 KindTxn frame at index. Never permitted under FormatVersion1.
func EncodeTxnFrame(hdr Header, index uint64, canonicalTxn []byte) ([]byte, error) {
	if err := ValidateHeader(hdr, model.HardMaxKeyBytes, model.HardMaxValueBytes); err != nil {
		return nil, err
	}
	if hdr.Version != FormatVersion2 {
		return nil, model.NewError(model.ErrUpgradeRequired, model.CategoryCompatibility, "format_version",
			"journal format version 1 does not support transaction frames; upgrade to VDBLOC02 required")
	}
	if index == 0 {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "record.index", "record index must be >= 1")
	}
	limits, err := hdr.SemanticLimits()
	if err != nil {
		return nil, err
	}
	if uint64(len(canonicalTxn)) < uint64(MinUserTxnBytes) {
		return nil, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "txn.payload",
			"canonical transaction length %d below minimum %d", len(canonicalTxn), MinUserTxnBytes)
	}
	if uint64(len(canonicalTxn)) > uint64(hdr.TransactionLimit) {
		return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "txn.payload",
			"canonical transaction length %d exceeds persisted limit %d", len(canonicalTxn), hdr.TransactionLimit)
	}
	cmd, err := model.DecodeUserCommand(canonicalTxn, limits)
	if err != nil {
		return nil, err
	}
	reenc, err := model.EncodeUserCommand(cmd, limits)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(reenc, canonicalTxn) {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "txn.canonical",
			"transaction bytes are not in canonical VDBC representation")
	}

	payloadLen := uint32(len(reenc))
	totalLen := FrameHeaderSize + int(payloadLen) + FrameTrailerSize
	buf := make([]byte, totalLen)
	copy(buf[0:4], FrameMagicV2)
	binary.BigEndian.PutUint32(buf[4:8], payloadLen)
	binary.BigEndian.PutUint64(buf[8:16], index)
	buf[16] = uint8(KindTxn)
	buf[17] = 0
	buf[18] = 0
	buf[19] = 0
	binary.BigEndian.PutUint32(buf[20:24], CRC32C(buf[0:20]))
	copy(buf[24:24+int(payloadLen)], reenc)
	binary.BigEndian.PutUint32(buf[24+int(payloadLen):], CRC32C(buf[:24+int(payloadLen)]))
	return buf, nil
}

func encodePrimitiveFrameWithMagic(magic string, rec Record, maxKey, maxVal uint32) ([]byte, error) {
	if rec.Kind != KindPut && rec.Kind != KindDelete {
		return nil, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "record.kind",
			"primitive encoder requires PUT or DELETE kind, got %s", rec.Kind.String())
	}
	norm, err := ValidateRecord(rec, maxKey, maxVal)
	if err != nil {
		return nil, err
	}
	maxPayload, err := ComputeMaxPayloadBytes(maxKey, maxVal)
	if err != nil {
		return nil, err
	}

	var payloadLen uint32
	switch norm.Kind {
	case KindPut:
		payloadLen = uint32(8 + len(norm.Key) + len(norm.Value))
	case KindDelete:
		payloadLen = uint32(4 + len(norm.Key))
	}
	if payloadLen > maxPayload {
		return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "record.payload",
			"payload length %d exceeds limit %d", payloadLen, maxPayload)
	}

	totalLen := FrameHeaderSize + int(payloadLen) + FrameTrailerSize
	buf := make([]byte, totalLen)
	copy(buf[0:4], magic)
	binary.BigEndian.PutUint32(buf[4:8], payloadLen)
	binary.BigEndian.PutUint64(buf[8:16], norm.Index)
	buf[16] = uint8(norm.Kind)
	buf[17] = 0 // flags
	buf[18] = 0 // reserved
	buf[19] = 0 // reserved
	binary.BigEndian.PutUint32(buf[20:24], CRC32C(buf[0:20]))

	p := buf[24 : 24+int(payloadLen)]
	switch norm.Kind {
	case KindPut:
		binary.BigEndian.PutUint32(p[0:4], uint32(len(norm.Key)))
		binary.BigEndian.PutUint32(p[4:8], uint32(len(norm.Value)))
		copy(p[8:8+len(norm.Key)], norm.Key)
		copy(p[8+len(norm.Key):], norm.Value)
	case KindDelete:
		binary.BigEndian.PutUint32(p[0:4], uint32(len(norm.Key)))
		copy(p[4:], norm.Key)
	}

	frameCRC := CRC32C(buf[0 : 24+int(payloadLen)])
	binary.BigEndian.PutUint32(buf[24+int(payloadLen):], frameCRC)
	return buf, nil
}

// FrameHeader represents the parsed 24-byte VL01 or VL02 header.
type FrameHeader struct {
	Magic      string
	FrameVer   uint16
	PayloadLen uint32
	Index      uint64
	Kind       PrimitiveKind
}

// DecodeFrameHeader validates a complete 24-byte VL01 header against expectedIndex and v1 limits.
func DecodeFrameHeader(hdr []byte, expectedIndex uint64, maxKey, maxVal, maxPayload uint32) (FrameHeader, error) {
	wantPrim, err := ComputeMaxPayloadBytes(maxKey, maxVal)
	if err != nil {
		return FrameHeader{}, err
	}
	if maxPayload != wantPrim {
		return FrameHeader{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "header.max_payload_bytes",
			"v1 max_payload mismatch")
	}
	h := Header{
		Version:         FormatVersion1,
		Purpose:         PurposeLocal,
		Encoding:        EncodingBigEnd,
		StoreID:         StoreID{1},
		MaxKeyBytes:     maxKey,
		MaxValueBytes:   maxVal,
		MaxPayloadBytes: maxPayload,
	}
	return DecodeFrameHeaderForHeader(h, hdr, expectedIndex, false)
}

// DecodeFrameHeaderForHeader validates a 24-byte VL01 or VL02 frame header against fileHdr,
// expectedIndex, and mixed-prefix ordering (VL01 frames are rejected once sawV2Frame is true).
func DecodeFrameHeaderForHeader(fileHdr Header, hdr []byte, expectedIndex uint64, sawV2Frame bool) (FrameHeader, error) {
	if len(hdr) != FrameHeaderSize {
		return FrameHeader{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "frame.header",
			"expected %d frame header bytes, got %d", FrameHeaderSize, len(hdr))
	}
	isV1Frame := bytes.Equal(hdr[0:4], []byte(FrameMagic))
	isV2Frame := bytes.Equal(hdr[0:4], []byte(FrameMagicV2))
	if !isV1Frame && !isV2Frame {
		return FrameHeader{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "frame.magic", "invalid frame magic")
	}
	wantHdrCRC := binary.BigEndian.Uint32(hdr[20:24])
	gotHdrCRC := CRC32C(hdr[0:20])
	if wantHdrCRC != gotHdrCRC {
		return FrameHeader{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "frame.header_crc",
			"frame header checksum mismatch: stored 0x%08x, computed 0x%08x", wantHdrCRC, gotHdrCRC)
	}
	if isV2Frame && fileHdr.Version == FormatVersion1 {
		return FrameHeader{}, model.NewError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "frame.magic",
			"VL02 transaction/v2 frame prohibited inside VDBLOC01 journal")
	}
	if isV1Frame && fileHdr.Version == FormatVersion2 && sawV2Frame {
		return FrameHeader{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "frame.magic",
			"legacy VL01 frame prohibited after VL02 frame in VDBLOC02 journal")
	}
	if hdr[17] != 0 || hdr[18] != 0 || hdr[19] != 0 {
		return FrameHeader{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "frame.flags",
			"non-zero flags or reserved bytes in frame header")
	}

	kind := PrimitiveKind(hdr[16])
	payloadLen := binary.BigEndian.Uint32(hdr[4:8])
	index := binary.BigEndian.Uint64(hdr[8:16])

	primMax, err := ComputeMaxPayloadBytes(fileHdr.MaxKeyBytes, fileHdr.MaxValueBytes)
	if err != nil {
		return FrameHeader{}, err
	}
	switch kind {
	case KindPut:
		if payloadLen < 9 || payloadLen > primMax || payloadLen > fileHdr.MaxPayloadBytes {
			return FrameHeader{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "frame.payload_len",
				"PUT payload length %d outside valid range [9, %d]", payloadLen, primMax)
		}
	case KindDelete:
		maxDel := uint64(4) + uint64(fileHdr.MaxKeyBytes)
		if payloadLen < 5 || uint64(payloadLen) > maxDel || payloadLen > fileHdr.MaxPayloadBytes {
			return FrameHeader{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "frame.payload_len",
				"DELETE payload length %d outside valid range [5, %d]", payloadLen, maxDel)
		}
	case KindTxn:
		if !isV2Frame || fileHdr.Version != FormatVersion2 {
			return FrameHeader{}, model.NewError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "frame.kind",
				"KindTxn frame requires VDBLOC02/VL02 journal format")
		}
		if payloadLen < MinUserTxnBytes || payloadLen > fileHdr.TransactionLimit || payloadLen > fileHdr.MaxPayloadBytes {
			return FrameHeader{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "frame.payload_len",
				"TXN payload length %d outside valid range [%d, %d]", payloadLen, MinUserTxnBytes, fileHdr.TransactionLimit)
		}
	default:
		return FrameHeader{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "frame.kind",
			"unsupported record kind %d", kind)
	}

	if index == 0 || index != expectedIndex {
		return FrameHeader{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "frame.index",
			"noncontiguous frame index %d (expected %d)", index, expectedIndex)
	}

	frameVer := uint16(1)
	magicStr := FrameMagic
	if isV2Frame {
		frameVer = 2
		magicStr = FrameMagicV2
	}
	return FrameHeader{
		Magic:      magicStr,
		FrameVer:   frameVer,
		PayloadLen: payloadLen,
		Index:      index,
		Kind:       kind,
	}, nil
}

// DecodePayload validates and decodes the payload of a primitive VL01 frame.
func DecodePayload(fh FrameHeader, payload []byte, maxKey, maxVal uint32) (Record, error) {
	return DecodePayloadForHeader(Header{
		Version:       FormatVersion1,
		MaxKeyBytes:   maxKey,
		MaxValueBytes: maxVal,
	}, fh, payload)
}

// DecodePayloadForHeader validates and decodes the payload of a VL01 or VL02 frame
// against fileHdr limits, copying owned key, value, and transaction byte slices.
func DecodePayloadForHeader(fileHdr Header, fh FrameHeader, payload []byte) (Record, error) {
	if uint64(len(payload)) != uint64(fh.PayloadLen) {
		return Record{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "frame.payload",
			"payload size %d does not match declared %d", len(payload), fh.PayloadLen)
	}
	frameVer := fh.FrameVer
	if frameVer == 0 {
		frameVer = 1
	}
	switch fh.Kind {
	case KindPut:
		if len(payload) < 9 {
			return Record{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "frame.payload", "PUT payload too short")
		}
		keyLen := binary.BigEndian.Uint32(payload[0:4])
		valLen := binary.BigEndian.Uint32(payload[4:8])
		if keyLen < 1 || keyLen > fileHdr.MaxKeyBytes {
			return Record{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "frame.key_len",
				"PUT key_len %d outside [1, %d]", keyLen, fileHdr.MaxKeyBytes)
		}
		if valLen > fileHdr.MaxValueBytes {
			return Record{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "frame.val_len",
				"PUT val_len %d exceeds limit %d", valLen, fileHdr.MaxValueBytes)
		}
		if uint64(8)+uint64(keyLen)+uint64(valLen) != uint64(fh.PayloadLen) {
			return Record{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "frame.payload",
				"PUT key_len(%d)+val_len(%d)+8 != payload_len(%d)", keyLen, valLen, fh.PayloadLen)
		}
		key := make([]byte, int(keyLen))
		copy(key, payload[8:8+int(keyLen)])
		val := make([]byte, int(valLen))
		copy(val, payload[8+int(keyLen):])
		return Record{
			Index:    fh.Index,
			Kind:     KindPut,
			Key:      key,
			Value:    val,
			FrameVer: frameVer,
		}, nil
	case KindDelete:
		if len(payload) < 5 {
			return Record{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "frame.payload", "DELETE payload too short")
		}
		keyLen := binary.BigEndian.Uint32(payload[0:4])
		if keyLen < 1 || keyLen > fileHdr.MaxKeyBytes {
			return Record{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "frame.key_len",
				"DELETE key_len %d outside [1, %d]", keyLen, fileHdr.MaxKeyBytes)
		}
		if uint64(4)+uint64(keyLen) != uint64(fh.PayloadLen) {
			return Record{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "frame.payload",
				"DELETE key_len(%d)+4 != payload_len(%d)", keyLen, fh.PayloadLen)
		}
		key := make([]byte, int(keyLen))
		copy(key, payload[4:])
		return Record{
			Index:    fh.Index,
			Kind:     KindDelete,
			Key:      key,
			Value:    nil,
			FrameVer: frameVer,
		}, nil
	case KindTxn:
		if fileHdr.Version != FormatVersion2 || frameVer != 2 {
			return Record{}, model.NewError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "frame.kind",
				"KindTxn payload requires VDBLOC02/VL02")
		}
		limits, err := fileHdr.SemanticLimits()
		if err != nil {
			return Record{}, err
		}
		cmd, err := model.DecodeUserCommand(payload, limits)
		if err != nil {
			if code, ok := model.ErrorCodeOf(err); ok && code == model.ErrUnsupportedVersion {
				return Record{}, err
			}
			return Record{}, model.WrapError(model.ErrCorruption, model.CategoryCorruption, "frame.txn",
				"checksum-valid KindTxn payload failed structural VDBC decoding", err)
		}
		rawCopy := make([]byte, len(payload))
		copy(rawCopy, payload)
		return Record{
			Index:    fh.Index,
			Kind:     KindTxn,
			Txn:      &cmd,
			RawTxn:   rawCopy,
			FrameVer: 2,
		}, nil
	default:
		return Record{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "frame.kind",
			"unsupported record kind %d", fh.Kind)
	}
}

// DecodeFrame decodes one complete self-contained VL01 frame byte slice against expectedIndex.
func DecodeFrame(frame []byte, expectedIndex uint64, maxKey, maxVal uint32) (Record, error) {
	maxPayload, err := ComputeMaxPayloadBytes(maxKey, maxVal)
	if err != nil {
		return Record{}, err
	}
	return DecodeFrameForHeader(Header{
		Version:         FormatVersion1,
		Purpose:         PurposeLocal,
		Encoding:        EncodingBigEnd,
		StoreID:         StoreID{1},
		MaxKeyBytes:     maxKey,
		MaxValueBytes:   maxVal,
		MaxPayloadBytes: maxPayload,
	}, frame, expectedIndex, false)
}

// DecodeFrameForHeader decodes one complete VL01 or VL02 frame under fileHdr rules.
func DecodeFrameForHeader(fileHdr Header, frame []byte, expectedIndex uint64, sawV2Frame bool) (Record, error) {
	if len(frame) < FrameHeaderSize+FrameTrailerSize {
		return Record{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "frame",
			"truncated frame length %d", len(frame))
	}
	fh, err := DecodeFrameHeaderForHeader(fileHdr, frame[:FrameHeaderSize], expectedIndex, sawV2Frame)
	if err != nil {
		return Record{}, err
	}
	wantTotal := uint64(FrameHeaderSize) + uint64(fh.PayloadLen) + uint64(FrameTrailerSize)
	if uint64(len(frame)) != wantTotal {
		return Record{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "frame",
			"frame length %d does not match declared total %d", len(frame), wantTotal)
	}
	bodyEnd := FrameHeaderSize + int(fh.PayloadLen)
	wantCRC := binary.BigEndian.Uint32(frame[bodyEnd:])
	gotCRC := CRC32C(frame[:bodyEnd])
	if wantCRC != gotCRC {
		return Record{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "frame.crc32c",
			"frame checksum mismatch: stored 0x%08x, computed 0x%08x", wantCRC, gotCRC)
	}
	return DecodePayloadForHeader(fileHdr, fh, frame[FrameHeaderSize:bodyEnd])
}

// CheckedNextIndex returns idx+1 or ErrLimitExceeded if idx == math.MaxUint64.
func CheckedNextIndex(idx uint64) (uint64, error) {
	if idx == math.MaxUint64 {
		return 0, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "index", "journal index exhausted at MaxUint64")
	}
	return idx + 1, nil
}

// CheckedAddInt64Offset adds delta >= 0 to off without wrapping signed int64 file offsets.
func CheckedAddInt64Offset(off, delta int64) (int64, error) {
	if off < 0 || delta < 0 {
		return 0, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "offset", "negative file offset arithmetic")
	}
	if delta > math.MaxInt64-off {
		return 0, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "offset", "file offset exceeds MaxInt64")
	}
	return off + delta, nil
}
