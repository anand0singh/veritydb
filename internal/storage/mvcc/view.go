package mvcc

import (
	"veritydb/internal/model"
)

// DefaultMaxReadResponseBytes caps aggregate value bytes across one GetMany batch at 16 MiB
// by default for LocalStore, and can be overridden via ReadViewOptions (e.g. 24 MiB HTTP read subset).
const DefaultMaxReadResponseBytes = 16 << 20

// DefaultMaxExportBytes bounds canonical VDB-DIAG-01 and VDB-HISTORY-01 image allocations at 16 MiB.
const DefaultMaxExportBytes = 16 << 20

// VersionedItem describes a single key's state at an exact read boundary.
// MutationIndex is positive strictly when Found is true (0 when NEVER_MUTATED or DELETED).
// TombstoneVersion is positive strictly when Deleted is true (0 when NEVER_MUTATED or PRESENT).
type VersionedItem struct {
	Status           LookupStatus
	Found            bool
	Value            []byte
	MutationIndex    uint64
	Deleted          bool
	TombstoneVersion uint64
}

// VersionedRead represents one single-key exact boundary lookup response.
type VersionedRead struct {
	Version uint64
	Item    VersionedItem
}

// BatchRead represents an atomic, positionally ordered multi-key lookup at one boundary.
// Results align index-for-index with the input keys slice (duplicates preserved).
type BatchRead struct {
	Version uint64
	Items   []VersionedItem
}

// ReadViewHooks provides optional whitebox instrumentation hooks for tests without polluting production paths.
type ReadViewHooks struct {
	OnBeforeBatchItemLookup func(boundary uint64, itemIndex int)
	OnAfterExportCapture    func(boundary uint64)
}

// ReadViewOptions configures immutable ReadView acquisition against an exact boundary.
type ReadViewOptions struct {
	Version              *uint64
	MaxKeyBytes          uint32
	MaxReadBatchKeys     int
	MaxReadResponseBytes int
	MaxExportBytes       int
	Hooks                *ReadViewHooks
}

// ReadView is an immutable, in-memory, garbage-collected snapshot handle bound to
// a single captured logical Root and exact boundary Version(). It holds no OS files
// or store locks and is NOT a durable recovery snapshot.
type ReadView struct {
	root                 *Root
	version              uint64
	retentionFloor       uint64
	maxKeyBytes          uint32
	maxReadBatchKeys     int
	maxReadResponseBytes int
	maxExportBytes       int
	hooks                *ReadViewHooks
}

// NewReadView creates a validated immutable ReadView pinned to root at opts.Version (or root.Version() when nil).
// Requests above root.Version() fail with ErrVersionNotApplied; requests below root.RetentionFloor() fail with ErrVersionCompacted.
func NewReadView(root *Root, opts ReadViewOptions) (*ReadView, error) {
	if root == nil {
		return nil, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "mvcc.root", "cannot construct ReadView over nil root")
	}
	targetVer := root.Version()
	if opts.Version != nil {
		targetVer = *opts.Version
	}
	if targetVer > root.Version() {
		return nil, model.FormatCodedError(model.ErrVersionNotApplied, model.CategoryConsistency, "version",
			"requested version %d exceeds applied boundary %d", targetVer, root.Version())
	}
	if targetVer < root.RetentionFloor() {
		return nil, model.FormatCodedError(model.ErrVersionCompacted, model.CategoryConsistency, "version",
			"requested version %d precedes retention floor %d", targetVer, root.RetentionFloor())
	}

	maxKeyBytes := opts.MaxKeyBytes
	if maxKeyBytes == 0 {
		maxKeyBytes = model.DefaultMaxKeyBytes
	}
	maxBatchKeys := opts.MaxReadBatchKeys
	if maxBatchKeys <= 0 {
		maxBatchKeys = model.DefaultMaxReadBatchKeys
	}
	maxReadResp := opts.MaxReadResponseBytes
	if maxReadResp <= 0 {
		maxReadResp = DefaultMaxReadResponseBytes
	}
	maxExp := opts.MaxExportBytes
	if maxExp <= 0 {
		maxExp = DefaultMaxExportBytes
	}

	return &ReadView{
		root:                 root,
		version:              targetVer,
		retentionFloor:       root.RetentionFloor(),
		maxKeyBytes:          maxKeyBytes,
		maxReadBatchKeys:     maxBatchKeys,
		maxReadResponseBytes: maxReadResp,
		maxExportBytes:       maxExp,
		hooks:                opts.Hooks,
	}, nil
}

// IsValid reports whether v was constructed over a non-nil immutable Root.
func (v *ReadView) IsValid() bool {
	return v != nil && v.root != nil
}

// Version returns the exact logical database boundary pinned by this ReadView.
func (v *ReadView) Version() uint64 {
	if !v.IsValid() {
		return 0
	}
	return v.version
}

// RetentionFloor returns the lowest historical boundary retained by this captured root.
func (v *ReadView) RetentionFloor() uint64 {
	if !v.IsValid() {
		return 0
	}
	return v.retentionFloor
}

func (v *ReadView) validate() error {
	if !v.IsValid() {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "view",
			"uninitialized ReadView: acquire via AcquireLatest or AcquireAt")
	}
	return nil
}

func versionedItemFromLookup(res LookupResult) VersionedItem {
	switch res.Status {
	case StatusPresent:
		return VersionedItem{
			Status:           StatusPresent,
			Found:            true,
			Value:            res.Value,
			MutationIndex:    res.MutationVersion,
			Deleted:          false,
			TombstoneVersion: 0,
		}
	case StatusDeleted:
		return VersionedItem{
			Status:           StatusDeleted,
			Found:            false,
			Value:            nil,
			MutationIndex:    0,
			Deleted:          true,
			TombstoneVersion: res.MutationVersion,
		}
	default:
		return VersionedItem{
			Status:           StatusNeverMutated,
			Found:            false,
			Value:            nil,
			MutationIndex:    0,
			Deleted:          false,
			TombstoneVersion: 0,
		}
	}
}

// Get reads key cleanly at v.Version() without mutating or acquiring locks.
func (v *ReadView) Get(key []byte) (VersionedRead, error) {
	if err := v.validate(); err != nil {
		return VersionedRead{}, err
	}
	if err := ValidateReadKey(key, v.maxKeyBytes); err != nil {
		return VersionedRead{}, err
	}
	res, err := v.root.LookupAt(v.version, key)
	if err != nil {
		return VersionedRead{}, err
	}
	return VersionedRead{
		Version: v.version,
		Item:    versionedItemFromLookup(res),
	}, nil
}

// GetMany reads every key in keys against v.Version() in input order, preserving duplicates.
// All keys and batch/response size budgets are validated strictly before returning any result.
func (v *ReadView) GetMany(keys [][]byte) (BatchRead, error) {
	if err := v.validate(); err != nil {
		return BatchRead{}, err
	}
	if err := ValidateBatchKeys(keys, v.maxReadBatchKeys, v.maxKeyBytes); err != nil {
		return BatchRead{}, err
	}

	items := make([]VersionedItem, len(keys))
	var totalValBytes uint64
	for i, k := range keys {
		if v.hooks != nil && v.hooks.OnBeforeBatchItemLookup != nil {
			v.hooks.OnBeforeBatchItemLookup(v.version, i)
		}
		res, err := v.root.LookupAt(v.version, k)
		if err != nil {
			return BatchRead{}, err
		}
		if res.Status == StatusPresent {
			totalValBytes, err = CheckedAddUint64(totalValBytes, uint64(len(res.Value)))
			if err != nil {
				return BatchRead{}, err
			}
			if totalValBytes > uint64(v.maxReadResponseBytes) {
				return BatchRead{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "batch.response_bytes",
					"multi-key response exceeds max_read_response_bytes (%d)", v.maxReadResponseBytes)
			}
		}
		items[i] = versionedItemFromLookup(res)
	}
	return BatchRead{
		Version: v.version,
		Items:   items,
	}, nil
}

// ValidateReadKey enforces non-empty key length bounds strictly against maxKeyBytes.
func ValidateReadKey(key []byte, maxKeyBytes uint32) error {
	if len(key) == 0 {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "key", "key must not be empty")
	}
	if uint64(len(key)) > uint64(maxKeyBytes) {
		return model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "key",
			"key length %d exceeds persisted limit %d", len(key), maxKeyBytes)
	}
	return nil
}

// ValidateBatchKeys enforces non-empty batch size, maxBatchKeys, and per-key byte length bounds.
func ValidateBatchKeys(keys [][]byte, maxBatchKeys int, maxKeyBytes uint32) error {
	if len(keys) == 0 {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "keys", "batch read requires at least one key")
	}
	if len(keys) > maxBatchKeys {
		return model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "keys",
			"batch key count %d exceeds limit %d", len(keys), maxBatchKeys)
	}
	for i, k := range keys {
		if len(k) == 0 {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "keys",
				"key at position %d must not be empty", i)
		}
		if uint64(len(k)) > uint64(maxKeyBytes) {
			return model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "keys",
				"key at position %d has length %d exceeding limit %d", i, len(k), maxKeyBytes)
		}
	}
	return nil
}
