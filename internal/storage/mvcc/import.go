package mvcc

import (
	"bytes"

	"veritydb/internal/model"
)

// NewRootFromHistory builds a strictly isolated, immutable Root directly from validated
// canonical KeyHistory records (in strictly ascending bytewise key order).
// All slices are deeply copied so callers cannot alias or mutate the returned Root.
func NewRootFromHistory(boundary, retentionFloor uint64, keys []KeyHistory) (*Root, error) {
	if retentionFloor > boundary {
		return nil, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "mvcc.import.floor",
			"retention_floor %d exceeds boundary %d", retentionFloor, boundary)
	}
	if len(keys) == 0 {
		return &Root{
			version:        boundary,
			retentionFloor: retentionFloor,
		}, nil
	}

	keyMap := make(map[string]keyChain, len(keys))
	var prevKey []byte
	var liveCount int
	var totalRecords uint64

	for i, kh := range keys {
		if len(kh.Key) == 0 {
			return nil, model.NewError(model.ErrCorruption, model.CategoryCorruption, "mvcc.import.key",
				"empty key in history import")
		}
		if i > 0 && bytes.Compare(kh.Key, prevKey) <= 0 {
			return nil, model.NewError(model.ErrCorruption, model.CategoryCorruption, "mvcc.import.order",
				"keys must be strictly ascending unsigned byte order with no duplicates")
		}
		prevKey = kh.Key
		if len(kh.Records) == 0 {
			return nil, model.NewError(model.ErrCorruption, model.CategoryCorruption, "mvcc.import.records",
				"key in history export must contain at least one mutation record")
		}

		recs := make([]record, len(kh.Records))
		var prevVer uint64
		var prevKind RecordKind
		for j, r := range kh.Records {
			if r.Version == 0 || r.Version > boundary || r.Version <= prevVer {
				return nil, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "mvcc.import.version",
					"record version %d invalid or out of order (prev=%d boundary=%d)", r.Version, prevVer, boundary)
			}
			if r.Kind != KindPut && r.Kind != KindDelete {
				return nil, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "mvcc.import.kind",
					"unknown record kind %d", r.Kind)
			}
			if j == 0 && r.Kind != KindPut {
				return nil, model.NewError(model.ErrCorruption, model.CategoryCorruption, "mvcc.import.tombstone",
					"first record for a key must be VALUE, not TOMBSTONE")
			}
			if r.Kind == KindDelete {
				if prevKind == KindDelete {
					return nil, model.NewError(model.ErrCorruption, model.CategoryCorruption, "mvcc.import.tombstone",
						"adjacent tombstone records are illegal")
				}
				if len(r.Value) != 0 {
					return nil, model.NewError(model.ErrCorruption, model.CategoryCorruption, "mvcc.import.tombstone",
						"tombstone record must carry zero value bytes")
				}
				recs[j] = record{version: r.Version, kind: KindDelete, value: nil}
			} else {
				recs[j] = record{version: r.Version, kind: KindPut, value: cloneNonNilBytes(r.Value)}
			}
			prevVer = r.Version
			prevKind = r.Kind
			totalRecords++
		}
		if prevKind == KindPut {
			liveCount++
		}
		keyMap[string(kh.Key)] = keyChain{records: recs}
	}

	return &Root{
		version:        boundary,
		retentionFloor: retentionFloor,
		keys:           keyMap,
		liveCount:      liveCount,
		totalRecords:   totalRecords,
	}, nil
}
