package storage

import (
	"veritydb/internal/model"
	"veritydb/internal/storage/mvcc"
)

// DefaultMaxReadResponseBytes caps aggregate value bytes across one GetMany batch at 16 MiB
// (matching 256 * 64 KiB under FTTDB-MASTER-01 reference limits).
const DefaultMaxReadResponseBytes = 16 << 20

// VersionedItem describes a single key's state at an exact read boundary.
// MutationIndex is positive strictly when Found is true (0 when NEVER_MUTATED or DELETED).
// TombstoneVersion is positive strictly when Deleted is true (0 when NEVER_MUTATED or PRESENT).
type VersionedItem struct {
	Status           mvcc.LookupStatus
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

// ReadView is an immutable, in-memory, garbage-collected snapshot handle bound to
// a single captured logical Root and exact boundary Version(). It holds no OS files
// or store locks and is NOT a durable recovery snapshot.
type ReadView struct {
	root                 *mvcc.Root
	version              uint64
	retentionFloor       uint64
	maxKeyBytes          uint32
	maxReadBatchKeys     int
	maxReadResponseBytes int
	maxExportBytes       int
	hooks                *TestHooks
}

// IsValid reports whether v was constructed from an active store (false for nil or zero-value ReadView).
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

// RetentionFloor returns the lowest historical boundary retained by this captured root (0 in Phase 03).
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

func versionedItemFromLookup(res mvcc.LookupResult) VersionedItem {
	switch res.Status {
	case mvcc.StatusPresent:
		return VersionedItem{
			Status:           mvcc.StatusPresent,
			Found:            true,
			Value:            res.Value,
			MutationIndex:    res.MutationVersion,
			Deleted:          false,
			TombstoneVersion: 0,
		}
	case mvcc.StatusDeleted:
		return VersionedItem{
			Status:           mvcc.StatusDeleted,
			Found:            false,
			Value:            nil,
			MutationIndex:    0,
			Deleted:          true,
			TombstoneVersion: res.MutationVersion,
		}
	default:
		return VersionedItem{
			Status:           mvcc.StatusNeverMutated,
			Found:            false,
			Value:            nil,
			MutationIndex:    0,
			Deleted:          false,
			TombstoneVersion: 0,
		}
	}
}

// Get reads key cleanly at v.Version() without mutating or reacquiring any store lock.
func (v *ReadView) Get(key []byte) (VersionedRead, error) {
	if err := v.validate(); err != nil {
		return VersionedRead{}, err
	}
	if err := validateReadKey(key, v.maxKeyBytes); err != nil {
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
	if err := validateBatchKeys(keys, v.maxReadBatchKeys, v.maxKeyBytes); err != nil {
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
		if res.Status == mvcc.StatusPresent {
			totalValBytes, err = mvcc.CheckedAddUint64(totalValBytes, uint64(len(res.Value)))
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

func validateReadKey(key []byte, maxKeyBytes uint32) error {
	if len(key) == 0 {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "key", "key must not be empty")
	}
	if uint64(len(key)) > uint64(maxKeyBytes) {
		return model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "key",
			"key length %d exceeds persisted limit %d", len(key), maxKeyBytes)
	}
	return nil
}

func validateBatchKeys(keys [][]byte, maxBatchKeys int, maxKeyBytes uint32) error {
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
