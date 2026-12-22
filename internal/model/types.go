package model

import (
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"math"
)

const (
	// Hard safety ceilings above which configurations are rejected.
	HardMaxKeyBytes      = 65536
	HardMaxValueBytes    = 1048576
	HardMaxAssertions    = 4096
	HardMaxMutations     = 4096
	HardMaxCommandBytes  = 16777216
	HardMaxReadBatchKeys = 4096
	HardMaxScanKeys      = 10000

	// Reference default semantic limits.
	DefaultMaxKeyBytes      = 1024
	DefaultMaxValueBytes    = 65536
	DefaultMaxAssertions    = 128
	DefaultMaxMutations     = 128
	DefaultMaxCommandBytes  = 1048576
	DefaultMaxReadBatchKeys = 256
	DefaultMaxScanKeys      = 1000
)

// Limits defines the cluster-semantic bounds enforced identically on encoding,
// decoding, and structural validation.
type Limits struct {
	MaxKeyBytes      int
	MaxValueBytes    int
	MaxAssertions    int
	MaxMutations     int
	MaxCommandBytes  int
	MaxReadBatchKeys int
	MaxScanKeys      int
}

// DefaultLimits returns the FTTDB-MASTER-01 reference semantic limits.
func DefaultLimits() Limits {
	return Limits{
		MaxKeyBytes:      DefaultMaxKeyBytes,
		MaxValueBytes:    DefaultMaxValueBytes,
		MaxAssertions:    DefaultMaxAssertions,
		MaxMutations:     DefaultMaxMutations,
		MaxCommandBytes:  DefaultMaxCommandBytes,
		MaxReadBatchKeys: DefaultMaxReadBatchKeys,
		MaxScanKeys:      DefaultMaxScanKeys,
	}
}

// Validate checks that limits are internally consistent and within hard safety ceilings.
func (l Limits) Validate() error {
	if l.MaxKeyBytes < 1 || l.MaxKeyBytes > HardMaxKeyBytes {
		return FormatCodedError(ErrInvalidConfig, CategoryConfig, "limits.max_key_bytes",
			"must be between 1 and %d, got %d", HardMaxKeyBytes, l.MaxKeyBytes)
	}
	if l.MaxValueBytes < 8 || l.MaxValueBytes > HardMaxValueBytes {
		return FormatCodedError(ErrInvalidConfig, CategoryConfig, "limits.max_value_bytes",
			"must be between 8 (8-byte int64 minimum) and %d, got %d", HardMaxValueBytes, l.MaxValueBytes)
	}
	if l.MaxAssertions < 1 || l.MaxAssertions > HardMaxAssertions {
		return FormatCodedError(ErrInvalidConfig, CategoryConfig, "limits.max_assertions",
			"must be between 1 and %d, got %d", HardMaxAssertions, l.MaxAssertions)
	}
	if l.MaxMutations < 1 || l.MaxMutations > HardMaxMutations {
		return FormatCodedError(ErrInvalidConfig, CategoryConfig, "limits.max_mutations",
			"must be between 1 and %d, got %d", HardMaxMutations, l.MaxMutations)
	}
	if l.MaxReadBatchKeys < 1 || l.MaxReadBatchKeys > HardMaxReadBatchKeys {
		return FormatCodedError(ErrInvalidConfig, CategoryConfig, "limits.max_read_batch_keys",
			"must be between 1 and %d, got %d", HardMaxReadBatchKeys, l.MaxReadBatchKeys)
	}
	if l.MaxScanKeys < 1 || l.MaxScanKeys > HardMaxScanKeys {
		return FormatCodedError(ErrInvalidConfig, CategoryConfig, "limits.max_scan_keys",
			"must be between 1 and %d, got %d", HardMaxScanKeys, l.MaxScanKeys)
	}
	// Minimum command size must fit envelope header (7) + clientID (16) + sequence (8) +
	// counts (4) + one maximal MutPut (1 + 2 + MaxKeyBytes + 4 + MaxValueBytes),
	// and must also satisfy the documented 64-byte lower floor.
	minCmdBytes := int64(userTxnFixedHeaderBytes) + 1 + 2 + int64(l.MaxKeyBytes) + 4 + int64(l.MaxValueBytes)
	if minCmdBytes < 64 {
		minCmdBytes = 64
	}
	if int64(l.MaxCommandBytes) < minCmdBytes || l.MaxCommandBytes > HardMaxCommandBytes {
		return FormatCodedError(ErrInvalidConfig, CategoryConfig, "limits.max_command_bytes",
			"must be between %d (single maximal put) and %d, got %d", minCmdBytes, HardMaxCommandBytes, l.MaxCommandBytes)
	}
	return nil
}

// Version identifies a logical database boundary (0 = empty initial state).
type Version uint64

// CheckedNext returns v+1 or ErrLimitExceeded if v == math.MaxUint64.
func (v Version) CheckedNext() (Version, error) {
	if v == math.MaxUint64 {
		return 0, NewError(ErrLimitExceeded, CategoryValidation, "version", "version space exhausted at MaxUint64")
	}
	return v + 1, nil
}

// OptionalVersion distinguishes an absent outcome version from Version(0).
type OptionalVersion struct {
	Valid bool
	Value Version
}

// SomeVersion wraps a concrete Version.
func SomeVersion(v Version) OptionalVersion {
	return OptionalVersion{Valid: true, Value: v}
}

// NoVersion returns an explicit absent version.
func NoVersion() OptionalVersion {
	return OptionalVersion{Valid: false, Value: 0}
}

// LogIndex identifies a Raft log position (0 = empty sentinel, >= 1 for real entries).
type LogIndex uint64

// CheckedNext returns idx+1 or ErrLimitExceeded if idx == math.MaxUint64.
func (idx LogIndex) CheckedNext() (LogIndex, error) {
	if idx == math.MaxUint64 {
		return 0, NewError(ErrLimitExceeded, CategoryValidation, "log_index", "log index space exhausted at MaxUint64")
	}
	return idx + 1, nil
}

// Term identifies a monotonically nondecreasing consensus election epoch.
type Term uint64

// CheckedNext returns t+1 or ErrLimitExceeded if t == math.MaxUint64.
func (t Term) CheckedNext() (Term, error) {
	if t == math.MaxUint64 {
		return 0, NewError(ErrLimitExceeded, CategoryValidation, "term", "term space exhausted at MaxUint64")
	}
	return t + 1, nil
}

// Sequence identifies a per-client request sequence (>= 1 for user requests).
type Sequence uint64

// Validate returns an error if s == 0.
func (s Sequence) Validate() error {
	if s == 0 {
		return NewError(ErrInvalidCommand, CategoryValidation, "sequence", "request sequence must be >= 1")
	}
	return nil
}

// CheckedNext returns s+1 or ErrLimitExceeded if s == math.MaxUint64 (never wraps).
func (s Sequence) CheckedNext() (Sequence, error) {
	if s == 0 {
		return 0, NewError(ErrInvalidCommand, CategoryValidation, "sequence", "cannot advance invalid sequence 0")
	}
	if s == math.MaxUint64 {
		return 0, NewError(ErrLimitExceeded, CategoryValidation, "sequence", "client sequence exhausted at MaxUint64; rotate client identity")
	}
	return s + 1, nil
}

// ClientID is a 128-bit non-zero logical client identifier.
type ClientID [16]byte

// IsZero reports whether the ClientID is the reserved all-zero value.
func (id ClientID) IsZero() bool {
	return id == (ClientID{})
}

// String returns the canonical 32-character lowercase hexadecimal form.
func (id ClientID) String() string {
	return hex.EncodeToString(id[:])
}

// ParseClientID strictly parses a 32-character lowercase hexadecimal ClientID
// and rejects the reserved all-zero identity.
func ParseClientID(raw string) (ClientID, error) {
	var id ClientID
	if len(raw) != 32 {
		return id, FormatCodedError(ErrInvalidCommand, CategoryValidation, "client_id",
			"must be exactly 32 lowercase hex characters, got length %d", len(raw))
	}
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return id, NewError(ErrInvalidCommand, CategoryValidation, "client_id",
				"must contain only lowercase hexadecimal digits [0-9a-f]")
		}
	}
	decoded, err := hex.DecodeString(raw)
	if err != nil || len(decoded) != 16 {
		return id, WrapError(ErrInvalidCommand, CategoryValidation, "client_id", "invalid hex encoding", err)
	}
	copy(id[:], decoded)
	if id.IsZero() {
		return ClientID{}, NewError(ErrInvalidCommand, CategoryValidation, "client_id", "all-zero client_id is reserved")
	}
	return id, nil
}

// NewRandomClientID generates a cryptographically random non-zero ClientID.
func NewRandomClientID() (ClientID, error) {
	var id ClientID
	for attempt := 0; attempt < 8; attempt++ {
		if _, err := rand.Read(id[:]); err != nil {
			return ClientID{}, WrapError(ErrIO, CategoryStorage, "client_id", "failed reading cryptographic randomness", err)
		}
		if !id.IsZero() {
			return id, nil
		}
	}
	return ClientID{}, NewError(ErrInvariantViolation, CategoryInternal, "client_id", "failed to generate non-zero client_id")
}

// ClusterID is a 128-bit cluster identifier represented textually as a canonical
// lowercase hyphenated UUID (8-4-4-4-12).
type ClusterID [16]byte

// IsZero reports whether the ClusterID is the nil UUID.
func (id ClusterID) IsZero() bool {
	return id == (ClusterID{})
}

// String formats ClusterID as canonical lowercase hyphenated UUID.
func (id ClusterID) String() string {
	var buf [36]byte
	hex.Encode(buf[0:8], id[0:4])
	buf[8] = '-'
	hex.Encode(buf[9:13], id[4:6])
	buf[13] = '-'
	hex.Encode(buf[14:18], id[6:8])
	buf[18] = '-'
	hex.Encode(buf[19:23], id[8:10])
	buf[23] = '-'
	hex.Encode(buf[24:36], id[10:16])
	return string(buf[:])
}

// ParseClusterID strictly parses a lowercase hyphenated UUID and rejects the nil UUID.
func ParseClusterID(raw string) (ClusterID, error) {
	var id ClusterID
	if len(raw) != 36 {
		return id, FormatCodedError(ErrInvalidConfig, CategoryConfig, "cluster_id",
			"must be a 36-char lowercase UUID (8-4-4-4-12), got length %d", len(raw))
	}
	if raw[8] != '-' || raw[13] != '-' || raw[18] != '-' || raw[23] != '-' {
		return id, NewError(ErrInvalidConfig, CategoryConfig, "cluster_id", "invalid UUID hyphen positions")
	}
	compact := raw[0:8] + raw[9:13] + raw[14:18] + raw[19:23] + raw[24:36]
	for i := 0; i < len(compact); i++ {
		c := compact[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return id, NewError(ErrInvalidConfig, CategoryConfig, "cluster_id",
				"UUID must contain only lowercase hexadecimal digits [0-9a-f]")
		}
	}
	decoded, err := hex.DecodeString(compact)
	if err != nil || len(decoded) != 16 {
		return id, WrapError(ErrInvalidConfig, CategoryConfig, "cluster_id", "invalid UUID hex", err)
	}
	copy(id[:], decoded)
	if id.IsZero() {
		return ClusterID{}, NewError(ErrInvalidConfig, CategoryConfig, "cluster_id", "all-zero nil cluster_id is prohibited")
	}
	return id, nil
}

// Fingerprint is the 32-byte SHA-256 digest of canonical VDBC command bytes.
type Fingerprint [32]byte

// String returns the 64-character lowercase hex digest.
func (fp Fingerprint) String() string {
	return hex.EncodeToString(fp[:])
}

// EncodeInt64 encodes a signed 64-bit integer in canonical 8-byte big-endian
// two's-complement representation.
func EncodeInt64(v int64) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, uint64(v))
	return buf
}

// DecodeInt64 decodes an exact 8-byte big-endian two's-complement signed integer.
func DecodeInt64(b []byte) (int64, error) {
	if len(b) != 8 {
		return 0, FormatCodedError(ErrInvalidCommand, CategoryValidation, "int64",
			"integer value must be exactly 8 bytes, got %d", len(b))
	}
	return int64(binary.BigEndian.Uint64(b)), nil
}

// CheckedAddInt64 adds two signed 64-bit integers with explicit overflow/underflow detection
// and without negating MinInt64 or relying on wraparound.
func CheckedAddInt64(a, b int64) (int64, error) {
	if b > 0 && a > math.MaxInt64-b {
		return 0, NewError(ErrInvalidCommand, CategoryValidation, "int64", "signed 64-bit integer overflow")
	}
	if b < 0 && a < math.MinInt64-b {
		return 0, NewError(ErrInvalidCommand, CategoryValidation, "int64", "signed 64-bit integer underflow")
	}
	return a + b, nil
}

// cloneBytes returns an independent copy of src. If src == nil it returns nil;
// if len(src) == 0 && src != nil it returns an allocated non-nil empty slice.
func cloneBytes(src []byte) []byte {
	if src == nil {
		return nil
	}
	out := make([]byte, len(src))
	copy(out, src)
	return out
}

// cloneNonNilBytes returns an independent non-nil copy of src (normalizing nil to []byte{}).
func cloneNonNilBytes(src []byte) []byte {
	out := make([]byte, len(src))
	copy(out, src)
	return out
}

// MaxNodeIDBytes is the maximum canonical length of a static voting member NodeID.
const MaxNodeIDBytes = 64

// ValidateNodeID enforces the canonical Phase 01 node identifier grammar:
// 1..64 ASCII bytes starting with [a-z0-9] followed by [a-z0-9_-].
func ValidateNodeID(id string) error {
	if len(id) < 1 || len(id) > MaxNodeIDBytes {
		return FormatCodedError(ErrInvalidConfig, CategoryConfig, "node_id",
			"node_id length must be 1..%d, got %d", MaxNodeIDBytes, len(id))
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		isLower := c >= 'a' && c <= 'z'
		isDigit := c >= '0' && c <= '9'
		if i == 0 {
			if !isLower && !isDigit {
				return NewError(ErrInvalidConfig, CategoryConfig, "node_id",
					"node_id must begin with [a-z0-9]")
			}
			continue
		}
		if !isLower && !isDigit && c != '-' && c != '_' {
			return NewError(ErrInvalidConfig, CategoryConfig, "node_id",
				"node_id must contain only [a-z0-9_-]")
		}
	}
	return nil
}
