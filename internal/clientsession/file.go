// Package clientsession implements VerityDB's durable Phase 08 client session
// file format (VDBCLI08), exclusive directory ownership (stable session.lock),
// atomic state transitions (IDLE/PENDING/RESULT_READY/EXHAUSTED), explicit local
// receipt acknowledgment, and bounded same-payload retry controller.
//
// session.bin has zero consensus authority; the server Raft log remains the sole
// distributed recovery authority.
package clientsession

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"hash/crc32"
	"math"

	"veritydb/internal/model"
	"veritydb/internal/session"
)

const (
	// FileMagic identifies canonical VDBCLI08 durable client session files.
	FileMagic = "VDBCLI08"
	// FormatVersion1 is the initial VDBCLI08 format version.
	FormatVersion1 uint16 = 1
	// HeaderSize is the exact 128-byte fixed big-endian header width.
	HeaderSize = 128
	// TrailerSize is the 4-byte Castagnoli CRC32C trailer.
	TrailerSize = 4
	// MaxCommandBytes matches the reference default canonical command ceiling.
	MaxCommandBytes = model.DefaultMaxCommandBytes // 1,048,576
	// MaxResultBytes is the reserved VDBCLI08 accepted result ceiling.
	MaxResultBytes = session.MaxClientFileResultBytes // 4,096
	// MaxFileBytes is 128 + 1,048,576 + 4,096 + 4 = 1,052,804.
	MaxFileBytes = HeaderSize + MaxCommandBytes + MaxResultBytes + TrailerSize

	// SessionFileName is the atomically replaced authoritative client session file.
	SessionFileName = "session.bin"
	// LockFileName is the stable, never-replaced exclusive lock file.
	LockFileName = "session.lock"
)

// State enumerates the four persisted VDBCLI08 lifecycle states.
type State uint8

const (
	StateIdle        State = 1
	StatePending     State = 2
	StateResultReady State = 3
	StateExhausted   State = 4
)

// String returns the canonical textual name of State.
func (s State) String() string {
	switch s {
	case StateIdle:
		return "IDLE"
	case StatePending:
		return "PENDING"
	case StateResultReady:
		return "RESULT_READY"
	case StateExhausted:
		return "EXHAUSTED"
	default:
		return "UNKNOWN"
	}
}

var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

func crc32c(b []byte) uint32 {
	return crc32.Checksum(b, castagnoliTable)
}

func isAllZero(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

// FileRecord is the validated in-memory representation of a VDBCLI08 file.
type FileRecord struct {
	Version       uint16
	Epoch         uint16
	State         State
	ClusterDigest [32]byte
	ClientID      model.ClientID
	Generation    uint64
	NextSequence  uint64
	SlotSequence  uint64
	CommandSHA256 [32]byte
	CommandBytes  []byte
	ResultBytes   []byte
}

// Clone returns an isolated deep copy of FileRecord.
func (r FileRecord) Clone() FileRecord {
	out := r
	out.CommandBytes = bytes.Clone(r.CommandBytes)
	out.ResultBytes = bytes.Clone(r.ResultBytes)
	return out
}

// Validate checks every VDBCLI08 header bound, state transition invariant,
// canonical command binding, and accepted VDBRES01 cross-field constraint.
func (r FileRecord) Validate(limits model.Limits) error {
	if r.Version != FormatVersion1 {
		return model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "session.version",
			"unsupported VDBCLI08 format version %d", r.Version)
	}
	if r.Epoch != session.SemanticsEpoch8 {
		return model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "session.epoch",
			"unsupported VDBCLI08 semantics epoch %d (expected %d)", r.Epoch, session.SemanticsEpoch8)
	}
	if isAllZero(r.ClusterDigest[:]) {
		return model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.cluster_digest",
			"cluster_digest cannot be all zeros")
	}
	if r.ClientID.IsZero() {
		return model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.client_id",
			"client_id cannot be all zeros")
	}
	if r.Generation == 0 {
		return model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.generation",
			"file generation must be >= 1")
	}
	if len(r.CommandBytes) > MaxCommandBytes {
		return model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "session.cmd_len",
			"command bytes %d exceed cap %d", len(r.CommandBytes), MaxCommandBytes)
	}
	if len(r.ResultBytes) > MaxResultBytes {
		return model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "session.res_len",
			"result bytes %d exceed cap %d", len(r.ResultBytes), MaxResultBytes)
	}
	if limits == (model.Limits{}) {
		limits = model.DefaultLimits()
	}

	switch r.State {
	case StateIdle:
		if r.NextSequence == 0 || r.SlotSequence != 0 || len(r.CommandBytes) != 0 || len(r.ResultBytes) != 0 || !isAllZero(r.CommandSHA256[:]) {
			return model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.idle",
				"IDLE requires positive next_sequence, zero slot_sequence, empty command/result, and zero digest")
		}
		return nil

	case StateExhausted:
		if r.NextSequence != 0 || r.SlotSequence != 0 || len(r.CommandBytes) != 0 || len(r.ResultBytes) != 0 || !isAllZero(r.CommandSHA256[:]) {
			return model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.exhausted",
				"EXHAUSTED requires zero next_sequence, zero slot_sequence, empty command/result, and zero digest")
		}
		return nil

	case StatePending:
		if r.NextSequence == 0 || r.SlotSequence != r.NextSequence {
			return model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.pending",
				"PENDING requires positive next_sequence == slot_sequence")
		}
		if len(r.CommandBytes) == 0 || len(r.ResultBytes) != 0 {
			return model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.pending",
				"PENDING requires non-empty command and empty result")
		}
		return validateBoundCommand(r, limits)

	case StateResultReady:
		if r.SlotSequence == 0 || len(r.CommandBytes) == 0 || len(r.ResultBytes) != session.AcceptedResultSize {
			return model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.result_ready",
				"RESULT_READY requires positive slot_sequence, command bytes, and 90-byte VDBRES01 result")
		}
		if r.SlotSequence == math.MaxUint64 {
			if r.NextSequence != 0 {
				return model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.result_ready",
					"RESULT_READY at MaxUint64 requires next_sequence == 0")
			}
		} else if r.NextSequence != r.SlotSequence+1 {
			return model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "session.result_ready",
				"RESULT_READY next_sequence %d != slot_sequence+1 (%d)", r.NextSequence, r.SlotSequence+1)
		}
		cmd, err := decodeBoundCommand(r, limits)
		if err != nil {
			return err
		}
		decRes, err := session.DecodeAcceptedResult(r.ResultBytes)
		if err != nil {
			return model.WrapError(model.ErrCorruption, model.CategoryCorruption, "session.result",
				"invalid VDBRES01 inside RESULT_READY", err)
		}
		if err := decRes.ValidateAgainstCommand(cmd, model.Fingerprint(r.CommandSHA256)); err != nil {
			return model.WrapError(model.ErrCorruption, model.CategoryCorruption, "session.result_binding",
				"RESULT_READY result mismatches stored command", err)
		}
		return nil

	default:
		return model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "session.state",
			"unknown VDBCLI08 state %d", r.State)
	}
}

func validateBoundCommand(r FileRecord, limits model.Limits) error {
	_, err := decodeBoundCommand(r, limits)
	return err
}

func decodeBoundCommand(r FileRecord, limits model.Limits) (model.UserCommand, error) {
	sum := sha256.Sum256(r.CommandBytes)
	if sum != r.CommandSHA256 {
		return model.UserCommand{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.cmd_sha256",
			"stored command SHA-256 mismatch")
	}
	cmd, err := model.DecodeUserCommand(r.CommandBytes, limits)
	if err != nil {
		return model.UserCommand{}, model.WrapError(model.ErrCorruption, model.CategoryCorruption, "session.command",
			"invalid canonical VDBC command in session file", err)
	}
	canon, err := model.EncodeUserCommand(cmd, limits)
	if err != nil || !bytes.Equal(canon, r.CommandBytes) {
		return model.UserCommand{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.command",
			"non-canonical VDBC bytes stored in session file")
	}
	if cmd.ClientID != r.ClientID || uint64(cmd.Sequence) != r.SlotSequence {
		return model.UserCommand{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.command_binding",
			"stored command identity or sequence disagrees with VDBCLI08 header")
	}
	return cmd, nil
}

// EncodeFile serializes r into canonical VDBCLI08 bytes (128-byte header + cmd + result + CRC32C).
func EncodeFile(r FileRecord, limits model.Limits) ([]byte, error) {
	if r.Version == 0 {
		r.Version = FormatVersion1
	}
	if r.Epoch == 0 {
		r.Epoch = session.SemanticsEpoch8
	}
	if err := r.Validate(limits); err != nil {
		return nil, err
	}
	total := uint64(HeaderSize) + uint64(len(r.CommandBytes)) + uint64(len(r.ResultBytes)) + uint64(TrailerSize)
	if total > MaxFileBytes {
		return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "session.file_size",
			"VDBCLI08 total size %d exceeds max %d", total, MaxFileBytes)
	}
	buf := make([]byte, int(total))
	copy(buf[0:8], FileMagic)
	binary.BigEndian.PutUint16(buf[8:10], r.Version)
	binary.BigEndian.PutUint16(buf[10:12], r.Epoch)
	buf[12] = uint8(r.State)
	// buf[13:16] zero
	copy(buf[16:48], r.ClusterDigest[:])
	copy(buf[48:64], r.ClientID[:])
	binary.BigEndian.PutUint64(buf[64:72], r.Generation)
	binary.BigEndian.PutUint64(buf[72:80], r.NextSequence)
	binary.BigEndian.PutUint64(buf[80:88], r.SlotSequence)
	binary.BigEndian.PutUint32(buf[88:92], uint32(len(r.CommandBytes)))
	binary.BigEndian.PutUint32(buf[92:96], uint32(len(r.ResultBytes)))
	copy(buf[96:128], r.CommandSHA256[:])
	off := HeaderSize
	copy(buf[off:off+len(r.CommandBytes)], r.CommandBytes)
	off += len(r.CommandBytes)
	copy(buf[off:off+len(r.ResultBytes)], r.ResultBytes)
	off += len(r.ResultBytes)
	binary.BigEndian.PutUint32(buf[off:off+4], crc32c(buf[:off]))
	return buf, nil
}

// DecodeFile strictly validates and decodes a bounded VDBCLI08 byte slice.
func DecodeFile(raw []byte, expectedClusterDigest [32]byte, limits model.Limits) (FileRecord, error) {
	if len(raw) < HeaderSize+TrailerSize || len(raw) > MaxFileBytes {
		return FileRecord{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "session.file_size",
			"VDBCLI08 length %d out of bounds %d..%d", len(raw), HeaderSize+TrailerSize, MaxFileBytes)
	}
	if string(raw[0:8]) != FileMagic {
		return FileRecord{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.magic",
			"invalid VDBCLI08 magic")
	}
	ver := binary.BigEndian.Uint16(raw[8:10])
	if ver != FormatVersion1 {
		return FileRecord{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "session.version",
			"unsupported VDBCLI08 version %d", ver)
	}
	epoch := binary.BigEndian.Uint16(raw[10:12])
	if epoch != session.SemanticsEpoch8 {
		return FileRecord{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "session.epoch",
			"unsupported VDBCLI08 semantics epoch %d (expected %d)", epoch, session.SemanticsEpoch8)
	}
	if !isAllZero(raw[13:16]) {
		return FileRecord{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.reserved",
			"non-zero reserved bytes in VDBCLI08 header")
	}

	cmdLen := binary.BigEndian.Uint32(raw[88:92])
	resLen := binary.BigEndian.Uint32(raw[92:96])
	if uint64(cmdLen) > MaxCommandBytes || uint64(resLen) > MaxResultBytes {
		return FileRecord{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "session.payload_len",
			"VDBCLI08 lengths (cmd=%d res=%d) exceed bounds", cmdLen, resLen)
	}
	wantTotal := uint64(HeaderSize) + uint64(cmdLen) + uint64(resLen) + uint64(TrailerSize)
	if uint64(len(raw)) != wantTotal {
		return FileRecord{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "session.file_size",
			"VDBCLI08 length mismatch: got %d want %d", len(raw), wantTotal)
	}
	wantCRC := binary.BigEndian.Uint32(raw[len(raw)-4:])
	if gotCRC := crc32c(raw[:len(raw)-4]); gotCRC != wantCRC {
		return FileRecord{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "session.crc",
			"VDBCLI08 CRC32C mismatch: got %#08x want %#08x", gotCRC, wantCRC)
	}

	var rec FileRecord
	rec.Version = ver
	rec.Epoch = epoch
	rec.State = State(raw[12])
	copy(rec.ClusterDigest[:], raw[16:48])
	copy(rec.ClientID[:], raw[48:64])
	rec.Generation = binary.BigEndian.Uint64(raw[64:72])
	rec.NextSequence = binary.BigEndian.Uint64(raw[72:80])
	rec.SlotSequence = binary.BigEndian.Uint64(raw[80:88])
	copy(rec.CommandSHA256[:], raw[96:128])
	off := HeaderSize
	if cmdLen > 0 {
		rec.CommandBytes = bytes.Clone(raw[off : off+int(cmdLen)])
		off += int(cmdLen)
	}
	if resLen > 0 {
		rec.ResultBytes = bytes.Clone(raw[off : off+int(resLen)])
	}

	if !isAllZero(expectedClusterDigest[:]) && rec.ClusterDigest != expectedClusterDigest {
		return FileRecord{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "session.cluster_digest",
			"client session belongs to a different cluster identity")
	}
	if err := rec.Validate(limits); err != nil {
		return FileRecord{}, err
	}
	return rec, nil
}
