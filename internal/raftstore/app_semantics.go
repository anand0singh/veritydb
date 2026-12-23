package raftstore

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"

	"veritydb/internal/fsutil"
	"veritydb/internal/model"
)

const (
	// AppSemanticsFileName is the durable 64-byte application semantics marker file
	// placed inside consensus directories initialized for Phase 08+.
	AppSemanticsFileName = "app-semantics.bin"
	// AppSemanticsMagic identifies VDBAPP01 application semantics marker records.
	AppSemanticsMagic = "VDBAPP01"
	// AppSemanticsFormatVersion1 is the initial VDBAPP01 format version.
	AppSemanticsFormatVersion1 uint16 = 1
	// AppSemanticsEpoch8 identifies Phase 08 deduplicating client session semantics.
	AppSemanticsEpoch8 uint16 = 8
	// AppSemanticsSize is the exact fixed 64-byte big-endian marker width.
	AppSemanticsSize = 64
)

// AppSemanticsMarker represents a validated 64-byte VDBAPP01 marker.
type AppSemanticsMarker struct {
	Version        uint16
	Epoch          uint16
	IdentityDigest [32]byte
}

// EncodeAppSemanticsMarker encodes a canonical 64-byte big-endian VDBAPP01 file:
// magic(8) | version(2) | epoch(2) | identity_digest(32) | reserved(16) | crc32c(4).
func EncodeAppSemanticsMarker(epoch uint16, identityDigest [32]byte) ([]byte, error) {
	if epoch == 0 {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "semantics_epoch",
			"semantics epoch must be positive")
	}
	if isZero(identityDigest[:]) {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "identity_digest",
			"app semantics marker requires non-zero node identity digest")
	}
	buf := make([]byte, AppSemanticsSize)
	copy(buf[0:8], AppSemanticsMagic)
	binary.BigEndian.PutUint16(buf[8:10], AppSemanticsFormatVersion1)
	binary.BigEndian.PutUint16(buf[10:12], epoch)
	copy(buf[12:44], identityDigest[:])
	// buf[44:60] remain zero (16 reserved bytes).
	binary.BigEndian.PutUint32(buf[60:64], crc32c(buf[:60]))
	return buf, nil
}

// DecodeAppSemanticsMarker strictly validates a 64-byte VDBAPP01 marker against
// the expected node-bound identity digest and (when expectedEpoch > 0) required epoch.
func DecodeAppSemanticsMarker(raw []byte, expectedIdentityDigest [32]byte, expectedEpoch uint16) (AppSemanticsMarker, error) {
	if len(raw) != AppSemanticsSize {
		return AppSemanticsMarker{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "app_semantics.len",
			"app-semantics marker size %d != %d", len(raw), AppSemanticsSize)
	}
	if string(raw[0:8]) != AppSemanticsMagic {
		return AppSemanticsMarker{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "app_semantics.magic",
			"invalid VDBAPP01 magic")
	}
	ver := binary.BigEndian.Uint16(raw[8:10])
	if ver != AppSemanticsFormatVersion1 {
		return AppSemanticsMarker{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "app_semantics.version",
			"unsupported VDBAPP01 version %d", ver)
	}
	if !isZero(raw[44:60]) {
		return AppSemanticsMarker{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "app_semantics.reserved",
			"non-zero reserved bytes in VDBAPP01 marker")
	}
	wantCRC := binary.BigEndian.Uint32(raw[60:64])
	if gotCRC := crc32c(raw[:60]); gotCRC != wantCRC {
		return AppSemanticsMarker{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "app_semantics.crc",
			"VDBAPP01 CRC32C mismatch: got %#08x, want %#08x", gotCRC, wantCRC)
	}
	var m AppSemanticsMarker
	m.Version = ver
	m.Epoch = binary.BigEndian.Uint16(raw[10:12])
	copy(m.IdentityDigest[:], raw[12:44])
	if m.Epoch == 0 {
		return AppSemanticsMarker{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "app_semantics.epoch",
			"VDBAPP01 epoch cannot be zero")
	}
	if !bytes.Equal(m.IdentityDigest[:], expectedIdentityDigest[:]) {
		return AppSemanticsMarker{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "app_semantics.identity_digest",
			"VDBAPP01 identity digest does not match this node/cluster identity")
	}
	if expectedEpoch > 0 && m.Epoch != expectedEpoch {
		return AppSemanticsMarker{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "app_semantics.epoch",
			"incompatible application semantics epoch %d (expected %d)", m.Epoch, expectedEpoch)
	}
	return m, nil
}

// WriteAppSemanticsMarker writes app-semantics.bin atomically under s's exclusive directory lock.
// Must be invoked only during explicit fresh cluster initialization (never opportunistically on open).
func (s *Store) WriteAppSemanticsMarker(epoch uint16) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || !s.healthy {
		return model.NewError(model.ErrPoisoned, model.CategoryStorage, "app_semantics", "store closed or unhealthy")
	}
	raw, err := EncodeAppSemanticsMarker(epoch, s.identityDigest)
	if err != nil {
		return err
	}
	target := filepath.Join(s.dir, AppSemanticsFileName)
	tmp := target + ".init.tmp"
	if err := stageAndInstallNoReplace(s.fs, target, tmp, raw); err != nil {
		return err
	}
	return s.fs.SyncDir(s.dir)
}

// ValidateAppSemanticsMarker checks app-semantics.bin under s's exclusive directory lock
// without mutating any file. Fails closed on missing marker (e.g. legacy Phase 07 dir),
// wrong epoch, corruption, or identity mismatch.
func (s *Store) ValidateAppSemanticsMarker(expectedEpoch uint16) (AppSemanticsMarker, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || !s.healthy {
		return AppSemanticsMarker{}, model.NewError(model.ErrPoisoned, model.CategoryStorage, "app_semantics", "store closed or unhealthy")
	}
	return readAndValidateMarker(s.fs, s.dir, s.identityDigest, expectedEpoch, true)
}

// InspectAppSemanticsMarker checks app-semantics.bin if present, returning found=false
// when the directory predates Phase 08 (legacy consensus-only / Phase 07).
func (s *Store) InspectAppSemanticsMarker() (AppSemanticsMarker, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || !s.healthy {
		return AppSemanticsMarker{}, false, model.NewError(model.ErrPoisoned, model.CategoryStorage, "app_semantics", "store closed or unhealthy")
	}
	m, err := readAndValidateMarker(s.fs, s.dir, s.identityDigest, 0, false)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return AppSemanticsMarker{}, false, nil
		}
		return AppSemanticsMarker{}, false, err
	}
	return m, true, nil
}

func readAndValidateMarker(fsys fsutil.FS, dir string, expectedIdentityDigest [32]byte, expectedEpoch uint16, required bool) (AppSemanticsMarker, error) {
	p := filepath.Join(dir, AppSemanticsFileName)
	info, err := fsys.Lstat(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if !required {
				return AppSemanticsMarker{}, os.ErrNotExist
			}
			return AppSemanticsMarker{}, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "app_semantics",
				"missing %s: refusing to open legacy/unmarked consensus directory under Phase 08 semantics (initialize a fresh Phase 08 cluster)", AppSemanticsFileName)
		}
		return AppSemanticsMarker{}, model.WrapError(model.ErrIO, model.CategoryStorage, "app_semantics", "failed stating app-semantics marker", err)
	}
	if !info.Mode().IsRegular() {
		return AppSemanticsMarker{}, model.NewError(model.ErrCorruption, model.CategoryCorruption, "app_semantics",
			"app-semantics.bin must be a regular non-symlink file")
	}
	if info.Size() != AppSemanticsSize {
		return AppSemanticsMarker{}, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "app_semantics.len",
			"app-semantics.bin size %d != %d", info.Size(), AppSemanticsSize)
	}
	f, err := fsys.OpenFile(p, os.O_RDONLY, 0)
	if err != nil {
		return AppSemanticsMarker{}, model.WrapError(model.ErrIO, model.CategoryStorage, "app_semantics", "failed opening app-semantics.bin", err)
	}
	defer func() { _ = f.Close() }()

	buf, err := io.ReadAll(io.LimitReader(f, AppSemanticsSize+1))
	if err != nil {
		return AppSemanticsMarker{}, model.WrapError(model.ErrIO, model.CategoryStorage, "app_semantics", "failed reading app-semantics.bin", err)
	}
	return DecodeAppSemanticsMarker(buf, expectedIdentityDigest, expectedEpoch)
}
