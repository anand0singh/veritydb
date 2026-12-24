// Package raftstore implements VerityDB's crash-safe, generation-manifested Raft
// hard state, identity binding, and binary consensus log storage (Phase 06).
//
// It shares zero code or disk directories with Phase 04's local KV/MVCC WAL
// (internal/storage), using only internal/fsutil, internal/config, internal/model,
// and internal/transport/wire.
package raftstore

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"sort"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/transport/wire"
)

const (
	IdentityFileName   = "identity.bin"
	HardStateFileName  = "hardstate.bin"
	ManifestFileName   = "raft-manifest.bin"
	LockFileName       = "LOCK"
	LogFilePrefix      = "raft-log-"
	LogFileSuffix      = ".bin"
	VoterSetDomainTag  = "VDBVOTERS-V1\x00"
	IdentityMagic      = "VDBRID01"
	HardStateMagic     = "VDBRHS01"
	ManifestMagic      = "VDBRMF01"
	LogFileMagic       = "VDBRLG01"
	FormatVersion      = uint16(1)
	IdentityFixedSize  = 48
	IdentityTotalBase  = 52
	HardStateFixedSize = 68
	HardStateTotalBase = 72
	ManifestSize       = 72
	LogHeaderSize      = 72
	RecordHeaderSize   = 24
	RecordTrailerSize  = 4

	// MaxRepresentableLogIndex leaves room for NextIndex == LastLogIndex + 1 in uint64
	// without wrapping arithmetic anywhere in storage, transport, or consensus.
	MaxRepresentableLogIndex uint64 = math.MaxUint64 - 1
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

// IdentityRecord represents the validated contents of VDBRID01 (identity.bin).
type IdentityRecord struct {
	Version        uint16
	ClusterBytes   []byte
	LocalNodeBytes []byte
	VoterSetDigest [32]byte
	DigestSHA256   [32]byte // SHA-256 over the full validated identity.bin file bytes including CRC32C.
}

// HardState represents the atomic durable (CurrentTerm, VotedFor) consensus pair.
type HardState struct {
	CurrentTerm uint64
	VotePresent bool
	VotedFor    string
}

// Equal reports exact value equality between two HardStates.
func (h HardState) Equal(other HardState) bool {
	return h.CurrentTerm == other.CurrentTerm &&
		h.VotePresent == other.VotePresent &&
		h.VotedFor == other.VotedFor
}

// Manifest represents the validated VDBRMF01 (72-byte) or VDBRMF02 (136-byte) manifest.
type Manifest struct {
	Version            uint16
	IdentityDigest     [32]byte
	SelectedGeneration uint64
	BaseIndex          uint64
	BaseTerm           uint64
	Snapshot           SnapshotMeta
}

// LogHeader represents the validated 72-byte VDBRLG01 generation log file header.
type LogHeader struct {
	Version        uint16
	IdentityDigest [32]byte
	Generation     uint64
	BaseIndex      uint64
	BaseTerm       uint64
}

// LogFileName returns the fixed canonical generation log filename.
func LogFileName(generation uint64) string {
	return fmt.Sprintf("%s%020d%s", LogFilePrefix, generation, LogFileSuffix)
}

// ParseLogFileName parses a canonical 20-digit decimal log generation filename.
func ParseLogFileName(name string) (uint64, bool) {
	if len(name) != len(LogFilePrefix)+20+len(LogFileSuffix) {
		return 0, false
	}
	if name[:len(LogFilePrefix)] != LogFilePrefix || name[len(name)-len(LogFileSuffix):] != LogFileSuffix {
		return 0, false
	}
	digits := name[len(LogFilePrefix) : len(name)-len(LogFileSuffix)]
	var gen uint64
	for i := 0; i < len(digits); i++ {
		c := digits[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := uint64(c - '0')
		if gen > (math.MaxUint64-d)/10 {
			return 0, false
		}
		gen = gen*10 + d
	}
	if gen == 0 {
		return 0, false
	}
	return gen, true
}

// ComputeVoterSetDigest computes the domain-tagged SHA-256 digest of the canonical
// cluster ID and sorted voter node IDs, excluding addresses, data dirs, and timers.
func ComputeVoterSetDigest(clusterBytes []byte, sortedVoterIDs []string) ([32]byte, error) {
	if len(clusterBytes) == 0 || len(clusterBytes) > wire.MaxIdentityBytes {
		return [32]byte{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "cluster_id",
			"cluster bytes length out of bounds for voter-set digest")
	}
	if len(sortedVoterIDs) != config.ExpectedVoterCount {
		return [32]byte{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "voters",
			"voter set requires %d members, got %d", config.ExpectedVoterCount, len(sortedVoterIDs))
	}
	sorted := make([]string, len(sortedVoterIDs))
	copy(sorted, sortedVoterIDs)
	sort.Strings(sorted)
	for i, id := range sorted {
		if err := model.ValidateNodeID(id); err != nil {
			return [32]byte{}, err
		}
		if i > 0 && sorted[i] == sorted[i-1] {
			return [32]byte{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "voters",
				"duplicate voter identity %q in voter set", id)
		}
	}

	h := sha256.New()
	_, _ = h.Write([]byte(VoterSetDomainTag))
	var lenBuf [2]byte
	binary.BigEndian.PutUint16(lenBuf[:], uint16(len(clusterBytes)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write(clusterBytes)
	binary.BigEndian.PutUint16(lenBuf[:], uint16(len(sorted)))
	_, _ = h.Write(lenBuf[:])
	for _, id := range sorted {
		binary.BigEndian.PutUint16(lenBuf[:], uint16(len(id)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write([]byte(id))
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum, nil
}

// ComputeVoterSetDigestFromConfig returns the voter-set digest for a validated ClusterConfig.
func ComputeVoterSetDigestFromConfig(cfg config.ClusterConfig) ([32]byte, error) {
	if isZero(cfg.ClusterID[:]) {
		return [32]byte{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "cluster_id",
			"cluster_id must not be all zeros")
	}
	sorted := cfg.SortedMembers()
	ids := []string{sorted[0].NodeID, sorted[1].NodeID, sorted[2].NodeID}
	return ComputeVoterSetDigest(cfg.ClusterID[:], ids)
}

// EncodeIdentityFile encodes a canonical 52 + C + N VDBRID01 binary record.
func EncodeIdentityFile(clusterBytes, localNodeBytes []byte, voterSetDigest [32]byte) ([]byte, [32]byte, error) {
	cLen := len(clusterBytes)
	nLen := len(localNodeBytes)
	if cLen < 1 || cLen > wire.MaxIdentityBytes {
		return nil, [32]byte{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "cluster",
			"cluster identity length %d must be in 1..%d", cLen, wire.MaxIdentityBytes)
	}
	if nLen < 1 || nLen > wire.MaxIdentityBytes {
		return nil, [32]byte{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "node_id",
			"local node identity length %d must be in 1..%d", nLen, wire.MaxIdentityBytes)
	}
	if isZero(voterSetDigest[:]) {
		return nil, [32]byte{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "voter_set_digest",
			"voter_set_digest must not be empty")
	}

	total := IdentityTotalBase + cLen + nLen
	buf := make([]byte, total)
	copy(buf[0:8], IdentityMagic)
	binary.BigEndian.PutUint16(buf[8:10], FormatVersion)
	binary.BigEndian.PutUint16(buf[10:12], 0)
	binary.BigEndian.PutUint16(buf[12:14], uint16(cLen))
	binary.BigEndian.PutUint16(buf[14:16], uint16(nLen))
	copy(buf[16:48], voterSetDigest[:])
	copy(buf[48:48+cLen], clusterBytes)
	copy(buf[48+cLen:48+cLen+nLen], localNodeBytes)
	binary.BigEndian.PutUint32(buf[48+cLen+nLen:total], crc32c(buf[:48+cLen+nLen]))
	return buf, sha256.Sum256(buf), nil
}

// DecodeIdentityFile strictly validates and decodes a VDBRID01 binary record.
func DecodeIdentityFile(raw []byte) (IdentityRecord, error) {
	if len(raw) < IdentityTotalBase {
		return IdentityRecord{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "identity",
			"identity file too short (%d < %d)", len(raw), IdentityTotalBase)
	}
	if string(raw[0:8]) != IdentityMagic {
		return IdentityRecord{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "identity.magic",
			"invalid VDBRID01 magic")
	}
	ver := binary.BigEndian.Uint16(raw[8:10])
	if ver != FormatVersion {
		return IdentityRecord{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "identity.version",
			"unsupported identity format version %d", ver)
	}
	if !isZero(raw[10:12]) {
		return IdentityRecord{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "identity.reserved",
			"non-zero reserved bytes in identity file")
	}
	cLen := int(binary.BigEndian.Uint16(raw[12:14]))
	nLen := int(binary.BigEndian.Uint16(raw[14:16]))
	if cLen < 1 || cLen > wire.MaxIdentityBytes || nLen < 1 || nLen > wire.MaxIdentityBytes {
		return IdentityRecord{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "identity.len",
			"identity lengths (%d, %d) out of bounds", cLen, nLen)
	}
	wantTotal := IdentityTotalBase + cLen + nLen
	if len(raw) != wantTotal {
		return IdentityRecord{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "identity.len",
			"identity length mismatch: got %d, want %d", len(raw), wantTotal)
	}
	wantCRC := binary.BigEndian.Uint32(raw[wantTotal-4 : wantTotal])
	if gotCRC := crc32c(raw[:wantTotal-4]); gotCRC != wantCRC {
		return IdentityRecord{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "identity.crc",
			"identity CRC32C mismatch: got %#08x, want %#08x", gotCRC, wantCRC)
	}
	var rec IdentityRecord
	rec.Version = ver
	copy(rec.VoterSetDigest[:], raw[16:48])
	if isZero(rec.VoterSetDigest[:]) {
		return IdentityRecord{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "identity.voter_set_digest",
			"all-zero voter-set digest in identity file")
	}
	rec.ClusterBytes = bytes.Clone(raw[48 : 48+cLen])
	rec.LocalNodeBytes = bytes.Clone(raw[48+cLen : 48+cLen+nLen])
	rec.DigestSHA256 = sha256.Sum256(raw)
	return rec, nil
}

// ValidateHardStateConstraints checks structural and semantic hard-state invariants.
func ValidateHardStateConstraints(hs HardState, voters map[string]bool) error {
	if !hs.VotePresent {
		if hs.VotedFor != "" {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "voted_for",
				"voted_for must be empty when vote_present is false")
		}
		return nil
	}
	if hs.CurrentTerm == 0 {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "current_term",
			"vote_present requires positive current_term")
	}
	if err := model.ValidateNodeID(hs.VotedFor); err != nil {
		return err
	}
	if len(voters) > 0 && !voters[hs.VotedFor] {
		return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "voted_for",
			"voted_for %q is outside configured static voter set", hs.VotedFor)
	}
	return nil
}

// EncodeHardState encodes a 72 + len(VotedFor) VDBRHS01 hard-state record.
func EncodeHardState(identityDigest [32]byte, hs HardState, voters map[string]bool) ([]byte, error) {
	if isZero(identityDigest[:]) {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "identity_digest",
			"hard state requires nonzero identity digest")
	}
	if err := ValidateHardStateConstraints(hs, voters); err != nil {
		return nil, err
	}
	voteBytes := []byte(hs.VotedFor)
	if len(voteBytes) > wire.MaxIdentityBytes {
		return nil, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "voted_for",
			"voted_for exceeds maximum wire identity bytes")
	}
	total := HardStateTotalBase + len(voteBytes)
	buf := make([]byte, total)
	copy(buf[0:8], HardStateMagic)
	binary.BigEndian.PutUint16(buf[8:10], FormatVersion)
	binary.BigEndian.PutUint16(buf[10:12], 0)
	copy(buf[12:44], identityDigest[:])
	binary.BigEndian.PutUint64(buf[44:52], hs.CurrentTerm)
	if hs.VotePresent {
		buf[52] = 1
	} else {
		buf[52] = 0
	}
	binary.BigEndian.PutUint16(buf[60:62], uint16(len(voteBytes)))
	copy(buf[HardStateFixedSize:HardStateFixedSize+len(voteBytes)], voteBytes)
	binary.BigEndian.PutUint32(buf[total-4:total], crc32c(buf[:total-4]))
	return buf, nil
}

// DecodeHardState validates and decodes VDBRHS01 bytes against expected identityDigest and voters.
func DecodeHardState(raw []byte, expectedIdentityDigest [32]byte, voters map[string]bool) (HardState, error) {
	if len(raw) < HardStateTotalBase {
		return HardState{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "hardstate",
			"hard state file too short (%d < %d)", len(raw), HardStateTotalBase)
	}
	if string(raw[0:8]) != HardStateMagic {
		return HardState{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "hardstate.magic",
			"invalid VDBRHS01 magic")
	}
	ver := binary.BigEndian.Uint16(raw[8:10])
	if ver != FormatVersion {
		return HardState{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "hardstate.version",
			"unsupported hard state version %d", ver)
	}
	if !isZero(raw[10:12]) || !isZero(raw[53:60]) || !isZero(raw[62:68]) {
		return HardState{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "hardstate.reserved",
			"non-zero reserved bytes in hard state")
	}
	if !bytes.Equal(raw[12:44], expectedIdentityDigest[:]) {
		return HardState{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "hardstate.identity_digest",
			"hard state identity digest mismatch")
	}
	term := binary.BigEndian.Uint64(raw[44:52])
	voteFlag := raw[52]
	voteLen := int(binary.BigEndian.Uint16(raw[60:62]))
	switch voteFlag {
	case 0:
		if voteLen != 0 {
			return HardState{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "hardstate.vote_len",
				"absent vote cannot carry nonzero vote_len")
		}
	case 1:
		if voteLen == 0 || voteLen > wire.MaxIdentityBytes {
			return HardState{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "hardstate.vote_len",
				"present vote length %d out of bounds", voteLen)
		}
	default:
		return HardState{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "hardstate.vote_present",
			"invalid vote_present flag %d", voteFlag)
	}
	wantTotal := HardStateTotalBase + voteLen
	if len(raw) != wantTotal {
		return HardState{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "hardstate.len",
			"hard state length mismatch: got %d, want %d", len(raw), wantTotal)
	}
	wantCRC := binary.BigEndian.Uint32(raw[wantTotal-4 : wantTotal])
	if gotCRC := crc32c(raw[:wantTotal-4]); gotCRC != wantCRC {
		return HardState{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "hardstate.crc",
			"hard state CRC32C mismatch: got %#08x, want %#08x", gotCRC, wantCRC)
	}
	var hs HardState
	hs.CurrentTerm = term
	if voteFlag == 1 {
		hs.VotePresent = true
		hs.VotedFor = string(raw[HardStateFixedSize : HardStateFixedSize+voteLen])
	}
	if err := ValidateHardStateConstraints(hs, voters); err != nil {
		return HardState{}, model.WrapError(model.ErrCorruption, model.CategoryCorruption, "hardstate",
			"invalid hard state semantics", err)
	}
	return hs, nil
}

// EncodeManifest encodes a 72-byte VDBRMF01 manifest.
func EncodeManifest(m Manifest) ([]byte, error) {
	if m.Version == 0 {
		m.Version = FormatVersion
	}
	if m.Version != FormatVersion {
		return nil, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "manifest.version",
			"unsupported manifest version %d", m.Version)
	}
	if isZero(m.IdentityDigest[:]) {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "manifest.identity_digest",
			"manifest identity digest must be non-zero")
	}
	if m.SelectedGeneration == 0 {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "manifest.generation",
			"manifest selected_generation must be >= 1")
	}
	if (m.BaseIndex == 0) != (m.BaseTerm == 0) {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "manifest.base",
			"manifest base_index and base_term must both be zero or both nonzero")
	}
	buf := make([]byte, ManifestSize)
	copy(buf[0:8], ManifestMagic)
	binary.BigEndian.PutUint16(buf[8:10], m.Version)
	binary.BigEndian.PutUint16(buf[10:12], 0)
	copy(buf[12:44], m.IdentityDigest[:])
	binary.BigEndian.PutUint64(buf[44:52], m.SelectedGeneration)
	binary.BigEndian.PutUint64(buf[52:60], m.BaseIndex)
	binary.BigEndian.PutUint64(buf[60:68], m.BaseTerm)
	binary.BigEndian.PutUint32(buf[68:72], crc32c(buf[:68]))
	return buf, nil
}

// DecodeManifest validates and decodes a 72-byte VDBRMF01 manifest.
func DecodeManifest(raw []byte, expectedIdentityDigest [32]byte) (Manifest, error) {
	if len(raw) != ManifestSize {
		return Manifest{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "manifest.len",
			"manifest size %d != %d", len(raw), ManifestSize)
	}
	if string(raw[0:8]) != ManifestMagic {
		return Manifest{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "manifest.magic",
			"invalid VDBRMF01 magic")
	}
	ver := binary.BigEndian.Uint16(raw[8:10])
	if ver != FormatVersion {
		return Manifest{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "manifest.version",
			"unsupported manifest version %d", ver)
	}
	if !isZero(raw[10:12]) {
		return Manifest{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "manifest.reserved",
			"non-zero reserved bytes in manifest")
	}
	wantCRC := binary.BigEndian.Uint32(raw[68:72])
	if gotCRC := crc32c(raw[:68]); gotCRC != wantCRC {
		return Manifest{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "manifest.crc",
			"manifest CRC32C mismatch: got %#08x, want %#08x", gotCRC, wantCRC)
	}
	if !bytes.Equal(raw[12:44], expectedIdentityDigest[:]) {
		return Manifest{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "manifest.identity_digest",
			"manifest identity digest mismatch")
	}
	var m Manifest
	m.Version = ver
	copy(m.IdentityDigest[:], raw[12:44])
	m.SelectedGeneration = binary.BigEndian.Uint64(raw[44:52])
	m.BaseIndex = binary.BigEndian.Uint64(raw[52:60])
	m.BaseTerm = binary.BigEndian.Uint64(raw[60:68])
	if m.SelectedGeneration == 0 {
		return Manifest{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "manifest.generation",
			"manifest selected_generation must be >= 1")
	}
	if (m.BaseIndex == 0) != (m.BaseTerm == 0) {
		return Manifest{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "manifest.base",
			"inconsistent manifest base index/term pair")
	}
	return m, nil
}

// EncodeLogHeader encodes a 72-byte VDBRLG01 generation log file header.
func EncodeLogHeader(h LogHeader) ([]byte, error) {
	if h.Version == 0 {
		h.Version = FormatVersion
	}
	if h.Version != FormatVersion {
		return nil, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "log.version",
			"unsupported log header version %d", h.Version)
	}
	if isZero(h.IdentityDigest[:]) || h.Generation == 0 {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "log.header",
			"log header requires nonzero identity digest and generation")
	}
	if (h.BaseIndex == 0) != (h.BaseTerm == 0) {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "log.base",
			"log base_index and base_term must both be zero or both nonzero")
	}
	buf := make([]byte, LogHeaderSize)
	copy(buf[0:8], LogFileMagic)
	binary.BigEndian.PutUint16(buf[8:10], h.Version)
	binary.BigEndian.PutUint16(buf[10:12], 0)
	copy(buf[12:44], h.IdentityDigest[:])
	binary.BigEndian.PutUint64(buf[44:52], h.Generation)
	binary.BigEndian.PutUint64(buf[52:60], h.BaseIndex)
	binary.BigEndian.PutUint64(buf[60:68], h.BaseTerm)
	binary.BigEndian.PutUint32(buf[68:72], crc32c(buf[:68]))
	return buf, nil
}

// DecodeLogHeader validates a 72-byte VDBRLG01 file header against expected manifest & identity.
func DecodeLogHeader(raw []byte, expectedIdentityDigest [32]byte, expectedGen, expectedBaseIdx, expectedBaseTerm uint64) (LogHeader, error) {
	if len(raw) != LogHeaderSize {
		return LogHeader{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "log.header_len",
			"log header size %d != %d", len(raw), LogHeaderSize)
	}
	if string(raw[0:8]) != LogFileMagic {
		return LogHeader{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "log.magic",
			"invalid VDBRLG01 magic")
	}
	ver := binary.BigEndian.Uint16(raw[8:10])
	if ver != FormatVersion {
		return LogHeader{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "log.version",
			"unsupported log header version %d", ver)
	}
	if !isZero(raw[10:12]) {
		return LogHeader{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "log.reserved",
			"non-zero reserved bytes in log header")
	}
	wantCRC := binary.BigEndian.Uint32(raw[68:72])
	if gotCRC := crc32c(raw[:68]); gotCRC != wantCRC {
		return LogHeader{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "log.crc",
			"log header CRC32C mismatch: got %#08x, want %#08x", gotCRC, wantCRC)
	}
	if !bytes.Equal(raw[12:44], expectedIdentityDigest[:]) {
		return LogHeader{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "log.identity_digest",
			"log header identity digest mismatch")
	}
	var h LogHeader
	h.Version = ver
	copy(h.IdentityDigest[:], raw[12:44])
	h.Generation = binary.BigEndian.Uint64(raw[44:52])
	h.BaseIndex = binary.BigEndian.Uint64(raw[52:60])
	h.BaseTerm = binary.BigEndian.Uint64(raw[60:68])
	if h.Generation != expectedGen || h.BaseIndex != expectedBaseIdx || h.BaseTerm != expectedBaseTerm {
		return LogHeader{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "log.manifest_match",
			"log header (gen=%d, base=%d/%d) mismatches manifest (%d, %d/%d)",
			h.Generation, h.BaseIndex, h.BaseTerm, expectedGen, expectedBaseIdx, expectedBaseTerm)
	}
	return h, nil
}

// ValidateEntryPayload enforces canonical entry semantics for local append or disk validation.
func ValidateEntryPayload(e wire.LogEntry, cmdLimits model.Limits, maxTerm uint64) error {
	if err := cmdLimits.Validate(); err != nil {
		return err
	}
	if e.Index == 0 || e.Index > MaxRepresentableLogIndex {
		return model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "entry.index",
			"entry index %d outside supported representable range 1..%d", e.Index, MaxRepresentableLogIndex)
	}
	if e.Term == 0 {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "entry.term",
			"entry term must be positive")
	}
	if e.Term > maxTerm {
		return model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "entry.term",
			"entry term %d exceeds durable current_term %d", e.Term, maxTerm)
	}
	switch e.Kind {
	case wire.EntryKindNoop:
		if len(e.Payload) != 0 {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "entry.payload",
				"internal no-op entry must have empty payload")
		}
	case wire.EntryKindUserTxn:
		if len(e.Payload) == 0 {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "entry.payload",
				"user transaction entry requires non-empty VDBC payload")
		}
		if len(e.Payload) > cmdLimits.MaxCommandBytes {
			return model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "entry.payload",
				"user transaction payload %d exceeds MaxCommandBytes %d", len(e.Payload), cmdLimits.MaxCommandBytes)
		}
		cmd, err := model.DecodeUserCommand(e.Payload, cmdLimits)
		if err != nil {
			return err
		}
		reenc, err := model.EncodeUserCommand(cmd, cmdLimits)
		if err != nil {
			return err
		}
		if !bytes.Equal(reenc, e.Payload) {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "entry.payload",
				"noncanonical VDBC bytes in log entry")
		}
	default:
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "entry.kind",
			"unsupported log entry kind %d", e.Kind)
	}
	return nil
}

// EncodeLogRecord encodes a single 28 + len(Payload) VDBRLG01 record.
func EncodeLogRecord(e wire.LogEntry, cmdLimits model.Limits, maxTerm uint64) ([]byte, error) {
	if err := ValidateEntryPayload(e, cmdLimits, maxTerm); err != nil {
		return nil, err
	}
	if uint64(len(e.Payload)) > math.MaxUint32 {
		return nil, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "entry.payload", "payload overflows uint32")
	}
	pLen := len(e.Payload)
	total := RecordHeaderSize + pLen + RecordTrailerSize
	buf := make([]byte, total)
	binary.BigEndian.PutUint64(buf[0:8], e.Index)
	binary.BigEndian.PutUint64(buf[8:16], e.Term)
	buf[16] = uint8(e.Kind)
	// buf[17:20] = 0
	binary.BigEndian.PutUint32(buf[20:24], uint32(pLen))
	copy(buf[24:24+pLen], e.Payload)
	binary.BigEndian.PutUint32(buf[24+pLen:total], crc32c(buf[:24+pLen]))
	return buf, nil
}

// ScanStatus classifies the result of scanning a generation log file.
type ScanStatus string

const (
	ScanCleanEOF       ScanStatus = "CLEAN_EOF"
	ScanIncompleteTail ScanStatus = "INCOMPLETE_TAIL"
	ScanCorrupt        ScanStatus = "CORRUPT"
	ScanIOError        ScanStatus = "IO_ERROR"
	ScanLimitExceeded  ScanStatus = "LIMIT_EXCEEDED"
)

// ScanResult summarizes a complete sequential scan of a generation log file.
type ScanResult struct {
	Status          ScanStatus
	Entries         []wire.LogEntry
	RetainedBytes   int64
	ValidEndOffset  int64
	TotalFileBytes  int64
	DiscardBytes    int64
	Reason          string
	InvalidOffset   int64
	UnderlyingError error
}

// ScanLogReader scans VDBRLG01 records sequentially from an io.ReadSeeker positioned at
// expectedStartOffset (72), enforcing monotonic terms, contiguous indexes, bounded payloads,
// CRC32C checksums, and canonical VDBC encoding without turning complete corruption into truncation.
func ScanLogReader(rs io.ReadSeeker, totalSize int64, hdr LogHeader, hardStateTerm uint64, cmdLimits model.Limits, maxEntries int, maxRetainedBytes int64) ScanResult {
	if err := cmdLimits.Validate(); err != nil {
		return ScanResult{Status: ScanCorrupt, Reason: err.Error(), InvalidOffset: LogHeaderSize}
	}
	if _, err := rs.Seek(LogHeaderSize, io.SeekStart); err != nil {
		return ScanResult{Status: ScanIOError, Reason: "seek to first log record failed", UnderlyingError: err}
	}
	if totalSize < LogHeaderSize {
		return ScanResult{Status: ScanCorrupt, Reason: "log file shorter than 72-byte header", TotalFileBytes: totalSize, ValidEndOffset: 0}
	}

	curOffset := int64(LogHeaderSize)
	expectedIndex := hdr.BaseIndex + 1
	prevTerm := hdr.BaseTerm
	var entries []wire.LogEntry
	var retainedBytes int64
	var recHdr [RecordHeaderSize]byte

	for {
		n, err := io.ReadFull(rs, recHdr[:])
		if err == io.EOF && n == 0 {
			return ScanResult{
				Status:         ScanCleanEOF,
				Entries:        entries,
				RetainedBytes:  retainedBytes,
				ValidEndOffset: curOffset,
				TotalFileBytes: totalSize,
			}
		}
		if errorsIsUnexpectedOrEOF(err) && n > 0 && n < RecordHeaderSize {
			// Verify no trailing bytes remain past physical EOF due to spurious EOF errors.
			if curOffset+int64(n) != totalSize {
				return ScanResult{
					Status:          ScanIOError,
					Entries:         entries,
					RetainedBytes:   retainedBytes,
					ValidEndOffset:  curOffset,
					TotalFileBytes:  totalSize,
					InvalidOffset:   curOffset,
					Reason:          "midstream read returned fewer than 24 header bytes before EOF",
					UnderlyingError: err,
				}
			}
			return ScanResult{
				Status:         ScanIncompleteTail,
				Entries:        entries,
				RetainedBytes:  retainedBytes,
				ValidEndOffset: curOffset,
				TotalFileBytes: totalSize,
				DiscardBytes:   totalSize - curOffset,
				InvalidOffset:  curOffset,
				Reason:         "incomplete final record header",
			}
		}
		if err != nil {
			return ScanResult{
				Status:          ScanIOError,
				Entries:         entries,
				RetainedBytes:   retainedBytes,
				ValidEndOffset:  curOffset,
				TotalFileBytes:  totalSize,
				InvalidOffset:   curOffset,
				Reason:          "read error on log record header",
				UnderlyingError: err,
			}
		}

		// A full 24-byte header was read. Every header field MUST be structurally valid;
		// invalid complete headers are corruption rather than truncated tails.
		idx := binary.BigEndian.Uint64(recHdr[0:8])
		term := binary.BigEndian.Uint64(recHdr[8:16])
		kind := wire.EntryKind(recHdr[16])
		if !isZero(recHdr[17:20]) {
			return ScanResult{
				Status:         ScanCorrupt,
				Entries:        entries,
				RetainedBytes:  retainedBytes,
				ValidEndOffset: curOffset,
				TotalFileBytes: totalSize,
				InvalidOffset:  curOffset,
				Reason:         "non-zero reserved bytes in log record header",
			}
		}
		if idx != expectedIndex || idx == 0 || idx > MaxRepresentableLogIndex {
			return ScanResult{
				Status:         ScanCorrupt,
				Entries:        entries,
				RetainedBytes:  retainedBytes,
				ValidEndOffset: curOffset,
				TotalFileBytes: totalSize,
				InvalidOffset:  curOffset,
				Reason:         fmt.Sprintf("unexpected record index %d (expected %d)", idx, expectedIndex),
			}
		}
		if term == 0 || term < prevTerm || term > hardStateTerm {
			return ScanResult{
				Status:         ScanCorrupt,
				Entries:        entries,
				RetainedBytes:  retainedBytes,
				ValidEndOffset: curOffset,
				TotalFileBytes: totalSize,
				InvalidOffset:  curOffset,
				Reason:         fmt.Sprintf("invalid record term %d (prev=%d durable_term=%d)", term, prevTerm, hardStateTerm),
			}
		}

		pLenU32 := binary.BigEndian.Uint32(recHdr[20:24])
		switch kind {
		case wire.EntryKindNoop:
			if pLenU32 != 0 {
				return ScanResult{
					Status:         ScanCorrupt,
					Entries:        entries,
					RetainedBytes:  retainedBytes,
					ValidEndOffset: curOffset,
					TotalFileBytes: totalSize,
					InvalidOffset:  curOffset,
					Reason:         "noop record carries non-zero payload length",
				}
			}
		case wire.EntryKindUserTxn:
			if pLenU32 == 0 || uint64(pLenU32) > uint64(cmdLimits.MaxCommandBytes) {
				return ScanResult{
					Status:         ScanCorrupt,
					Entries:        entries,
					RetainedBytes:  retainedBytes,
					ValidEndOffset: curOffset,
					TotalFileBytes: totalSize,
					InvalidOffset:  curOffset,
					Reason:         fmt.Sprintf("user command payload length %d exceeds cap %d or is zero", pLenU32, cmdLimits.MaxCommandBytes),
				}
			}
		default:
			return ScanResult{
				Status:         ScanCorrupt,
				Entries:        entries,
				RetainedBytes:  retainedBytes,
				ValidEndOffset: curOffset,
				TotalFileBytes: totalSize,
				InvalidOffset:  curOffset,
				Reason:         fmt.Sprintf("unknown log entry kind %d", kind),
			}
		}

		needU64 := uint64(pLenU32) + uint64(RecordTrailerSize)
		if maxEntries > 0 && len(entries)+1 > maxEntries {
			return ScanResult{
				Status:         ScanLimitExceeded,
				Entries:        entries,
				RetainedBytes:  retainedBytes,
				ValidEndOffset: curOffset,
				TotalFileBytes: totalSize,
				InvalidOffset:  curOffset,
				Reason:         fmt.Sprintf("log exceeds MaxRetainedEntries (%d)", maxEntries),
			}
		}
		if uint64(pLenU32) > uint64(math.MaxInt64-retainedBytes) || (maxRetainedBytes > 0 && retainedBytes+int64(pLenU32) > maxRetainedBytes) {
			return ScanResult{
				Status:         ScanLimitExceeded,
				Entries:        entries,
				RetainedBytes:  retainedBytes,
				ValidEndOffset: curOffset,
				TotalFileBytes: totalSize,
				InvalidOffset:  curOffset,
				Reason:         fmt.Sprintf("log exceeds MaxRetainedBytes (%d)", maxRetainedBytes),
			}
		}

		// Ensure remaining file bytes before EOF check doesn't exceed remaining physical size cleanly.
		remPhys := totalSize - (curOffset + RecordHeaderSize)
		if remPhys < 0 || uint64(remPhys) < needU64 {
			// Structurally valid bounded header whose body + CRC was cut short at physical EOF.
			// Read remaining bytes to ensure no midstream IO error occurs before EOF!
			if remPhys > 0 && remPhys <= int64(cmdLimits.MaxCommandBytes)+RecordTrailerSize {
				tmp := make([]byte, remPhys)
				if _, rerr := io.ReadFull(rs, tmp); rerr != nil {
					return ScanResult{
						Status:          ScanIOError,
						Entries:         entries,
						RetainedBytes:   retainedBytes,
						ValidEndOffset:  curOffset,
						TotalFileBytes:  totalSize,
						InvalidOffset:   curOffset,
						Reason:          "read error while verifying incomplete record tail",
						UnderlyingError: rerr,
					}
				}
			}
			return ScanResult{
				Status:         ScanIncompleteTail,
				Entries:        entries,
				RetainedBytes:  retainedBytes,
				ValidEndOffset: curOffset,
				TotalFileBytes: totalSize,
				DiscardBytes:   totalSize - curOffset,
				InvalidOffset:  curOffset,
				Reason:         "incomplete record payload or CRC before EOF",
			}
		}

		bodyAndCRC := make([]byte, int(needU64))
		if _, berr := io.ReadFull(rs, bodyAndCRC); berr != nil {
			if errorsIsUnexpectedOrEOF(berr) {
				return ScanResult{
					Status:         ScanIncompleteTail,
					Entries:        entries,
					RetainedBytes:  retainedBytes,
					ValidEndOffset: curOffset,
					TotalFileBytes: totalSize,
					DiscardBytes:   totalSize - curOffset,
					InvalidOffset:  curOffset,
					Reason:         "truncated record body or CRC before EOF",
				}
			}
			return ScanResult{
				Status:          ScanIOError,
				Entries:         entries,
				RetainedBytes:   retainedBytes,
				ValidEndOffset:  curOffset,
				TotalFileBytes:  totalSize,
				InvalidOffset:   curOffset,
				Reason:          "read error while reading record body",
				UnderlyingError: berr,
			}
		}

		payload := bodyAndCRC[:int(pLenU32)]
		wantCRC := binary.BigEndian.Uint32(bodyAndCRC[int(pLenU32):])
		h := crc32.New(castagnoliTable)
		_, _ = h.Write(recHdr[:])
		_, _ = h.Write(payload)
		if h.Sum32() != wantCRC {
			return ScanResult{
				Status:         ScanCorrupt,
				Entries:        entries,
				RetainedBytes:  retainedBytes,
				ValidEndOffset: curOffset,
				TotalFileBytes: totalSize,
				InvalidOffset:  curOffset,
				Reason:         fmt.Sprintf("record %d CRC32C mismatch", idx),
			}
		}

		entry := wire.LogEntry{
			Index:   idx,
			Term:    term,
			Kind:    kind,
			Payload: bytes.Clone(payload),
		}
		if kind == wire.EntryKindUserTxn {
			if err := ValidateEntryPayload(entry, cmdLimits, hardStateTerm); err != nil {
				return ScanResult{
					Status:         ScanCorrupt,
					Entries:        entries,
					RetainedBytes:  retainedBytes,
					ValidEndOffset: curOffset,
					TotalFileBytes: totalSize,
					InvalidOffset:  curOffset,
					Reason:         fmt.Sprintf("record %d failed canonical command validation: %v", idx, err),
				}
			}
		}

		entries = append(entries, entry)
		retainedBytes += int64(pLenU32)
		curOffset += RecordHeaderSize + int64(needU64)
		expectedIndex++
		prevTerm = term
	}
}

func errorsIsUnexpectedOrEOF(err error) bool {
	return err == io.EOF || err == io.ErrUnexpectedEOF
}
