package storage

import (
	"veritydb/internal/model"
	"veritydb/internal/storage/mvcc"
)

// DefaultMaxReadResponseBytes caps aggregate value bytes across one GetMany batch at 16 MiB
// (matching 256 * 64 KiB under FTTDB-MASTER-01 reference limits).
const DefaultMaxReadResponseBytes = mvcc.DefaultMaxReadResponseBytes

// VersionedItem describes a single key's state at an exact read boundary.
type VersionedItem = mvcc.VersionedItem

// VersionedRead represents one single-key exact boundary lookup response.
type VersionedRead = mvcc.VersionedRead

// BatchRead represents an atomic, positionally ordered multi-key lookup at one boundary.
type BatchRead = mvcc.BatchRead

// ReadView is an immutable, in-memory, garbage-collected snapshot handle bound to
// a single captured logical Root and exact boundary Version().
type ReadView = mvcc.ReadView

func newReadViewFromStore(root *mvcc.Root, targetVer uint64, maxKeyBytes uint32, maxReadBatchKeys, maxReadResponseBytes, maxExportBytes int, hooks *TestHooks) (*ReadView, error) {
	var rvHooks *mvcc.ReadViewHooks
	if hooks != nil && (hooks.OnBeforeBatchItemLookup != nil || hooks.OnAfterExportCapture != nil) {
		rvHooks = &mvcc.ReadViewHooks{
			OnBeforeBatchItemLookup: hooks.OnBeforeBatchItemLookup,
			OnAfterExportCapture:    hooks.OnAfterExportCapture,
		}
	}
	v := targetVer
	return mvcc.NewReadView(root, mvcc.ReadViewOptions{
		Version:              &v,
		MaxKeyBytes:          maxKeyBytes,
		MaxReadBatchKeys:     maxReadBatchKeys,
		MaxReadResponseBytes: maxReadResponseBytes,
		MaxExportBytes:       maxExportBytes,
		Hooks:                rvHooks,
	})
}

func validateReadKey(key []byte, maxKeyBytes uint32) error {
	return mvcc.ValidateReadKey(key, maxKeyBytes)
}

func validateBatchKeys(keys [][]byte, maxBatchKeys int, maxKeyBytes uint32) error {
	return mvcc.ValidateBatchKeys(keys, maxBatchKeys, maxKeyBytes)
}

var _ = model.ErrInvalidCommand
