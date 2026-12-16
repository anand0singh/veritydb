// Package mvcc implements VerityDB's pure, immutable, in-memory multiversion
// logical root, per-key ordered history chains (values and tombstones),
// copy-on-write state transitions, private replay builder, and bounded lookup.
//
// It intentionally has zero dependencies on filesystems, locks, clocks,
// randomness, networking, or test helpers.
package mvcc

import (
	"encoding/binary"
	"math"
	"sort"

	"veritydb/internal/model"
)

// LookupStatus classifies the logical state of a key at a selected boundary.
type LookupStatus string

const (
	StatusNeverMutated LookupStatus = "NEVER_MUTATED"
	StatusPresent      LookupStatus = "PRESENT"
	StatusDeleted      LookupStatus = "DELETED"
)

// RecordKind distinguishes a present byte value from an explicit tombstone.
type RecordKind uint8

const (
	KindPut    RecordKind = 1
	KindDelete RecordKind = 2
)

// String returns the canonical textual representation of RecordKind.
func (k RecordKind) String() string {
	switch k {
	case KindPut:
		return "PUT"
	case KindDelete:
		return "DELETE"
	default:
		return "UNKNOWN"
	}
}

// LookupResult represents an owned, immutable read response for one key at a boundary.
type LookupResult struct {
	Status          LookupStatus
	Value           []byte // Non-nil owned slice ([]byte{} for empty Put) iff StatusPresent; nil otherwise
	MutationVersion uint64 // Positive record version for StatusPresent or StatusDeleted; 0 iff StatusNeverMutated
}

// HistoryRecord represents one immutable historical mutation returned by HistoryAt / VisitHistoryAt.
type HistoryRecord struct {
	Version uint64
	Kind    RecordKind
	Value   []byte // Non-nil owned slice iff KindPut; nil iff KindDelete
}

// KeyHistory represents one key's chronologically ordered retained mutations up to a boundary.
type KeyHistory struct {
	Key     []byte
	Records []HistoryRecord
}

// DiagnosticItem represents one key present at a selected boundary with its owned bytes and mutation index.
type DiagnosticItem struct {
	Key             []byte
	Value           []byte
	MutationVersion uint64
}

// BatchOp describes one key mutation inside an atomic single-version transition (Phase 04 seam).
type BatchOp struct {
	Key   []byte
	Kind  RecordKind
	Value []byte // Copied when KindPut; ignored for KindDelete
}

type record struct {
	version uint64
	kind    RecordKind
	value   []byte // Non-nil iff KindPut; owned strictly by mvcc
}

type keyChain struct {
	records []record // len >= 1; strictly increasing version >= 1
}

// Root is a strictly immutable logical MVCC database boundary (applied, H).
// Zero exported fields prevent external code from aliasing or mutating its internal map or slices.
type Root struct {
	version        uint64
	retentionFloor uint64
	keys           map[string]keyChain
	liveCount      int
	totalRecords   uint64
}

// NewRoot returns the genesis empty root at Version 0 with retention floor 0.
func NewRoot() *Root {
	return &Root{
		version:        0,
		retentionFloor: 0,
		keys:           nil,
		liveCount:      0,
		totalRecords:   0,
	}
}

func cloneNonNilBytes(b []byte) []byte {
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}

// appendIsolated always allocates a fresh backing slice of exact length len(old)+1
// so spare capacity on an existing Root's slice can never be overwritten.
func appendIsolated(old []record, rec record) []record {
	next := make([]record, len(old)+1)
	copy(next, old)
	next[len(old)] = rec
	return next
}

// CheckedAddUint64 adds a + b or returns ErrLimitExceeded on uint64 wraparound.
func CheckedAddUint64(a, b uint64) (uint64, error) {
	if b > math.MaxUint64-a {
		return 0, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "size",
			"unsigned 64-bit size arithmetic overflow")
	}
	return a + b, nil
}

// Version returns the root's applied boundary (0 if r is nil or empty).
func (r *Root) Version() uint64 {
	if r == nil {
		return 0
	}
	return r.version
}

// RetentionFloor returns the lowest readable logical boundary (always 0 in Phase 03).
func (r *Root) RetentionFloor() uint64 {
	if r == nil {
		return 0
	}
	return r.retentionFloor
}

// LiveCount returns the number of keys currently present (excluding tombstoned keys) at r.Version().
func (r *Root) LiveCount() int {
	if r == nil {
		return 0
	}
	return r.liveCount
}

// DistinctKeyCount returns the number of keys with at least one retained record.
func (r *Root) DistinctKeyCount() int {
	if r == nil {
		return 0
	}
	return len(r.keys)
}

// TotalRecords returns the total count of retained value and tombstone records across all keys.
func (r *Root) TotalRecords() uint64 {
	if r == nil {
		return 0
	}
	return r.totalRecords
}

// NextVersion returns r.Version()+1 or ErrLimitExceeded if Version() == MaxUint64.
func (r *Root) NextVersion() (uint64, error) {
	if r == nil {
		return 0, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "mvcc.root", "nil MVCC root")
	}
	if r.version == math.MaxUint64 {
		return 0, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "version",
			"version space exhausted at MaxUint64")
	}
	return r.version + 1, nil
}

// ApplyPut validates continuity and constructs a new immutable Root with a PUT record at expectedNextVersion.
func (r *Root) ApplyPut(expectedNextVersion uint64, key, value []byte) (*Root, error) {
	if len(key) == 0 {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "key", "key must not be empty")
	}
	return r.ApplyBatch(expectedNextVersion, []BatchOp{{
		Key:   key,
		Kind:  KindPut,
		Value: value,
	}})
}

// ApplyDelete validates continuity and constructs a new immutable Root advancing to expectedNextVersion.
// Deleting an absent key advances Version() without adding a tombstone, safely sharing the immutable key map.
func (r *Root) ApplyDelete(expectedNextVersion uint64, key []byte) (*Root, error) {
	if len(key) == 0 {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "key", "key must not be empty")
	}
	return r.ApplyBatch(expectedNextVersion, []BatchOp{{
		Key:  key,
		Kind: KindDelete,
	}})
}

// ApplyBatch atomically constructs the next immutable Root at expectedNextVersion from a set of
// distinct key mutations (Phase 04 batch seam; used for single primitives in Phase 03).
func (r *Root) ApplyBatch(expectedNextVersion uint64, ops []BatchOp) (*Root, error) {
	if r == nil {
		return nil, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "mvcc.root", "nil MVCC root")
	}
	if r.version == math.MaxUint64 {
		return nil, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "version",
			"version space exhausted at MaxUint64")
	}
	if expectedNextVersion != r.version+1 {
		return nil, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "version",
			"nonconsecutive root transition: current=%d expected_next=%d", r.version, expectedNextVersion)
	}

	seen := make(map[string]struct{}, len(ops))
	type stagedMutation struct {
		keyStr     string
		rec        record
		hadChain   bool
		oldChain   keyChain
		liveChange int
	}
	staged := make([]stagedMutation, 0, len(ops))

	for _, op := range ops {
		if len(op.Key) == 0 {
			return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "key", "key must not be empty")
		}
		kStr := string(op.Key)
		if _, dup := seen[kStr]; dup {
			return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "batch",
				"duplicate mutation key in single batch is prohibited")
		}
		seen[kStr] = struct{}{}

		ch, hasChain := r.keys[kStr]
		isPresent := false
		if hasChain && len(ch.records) > 0 {
			lastRec := ch.records[len(ch.records)-1]
			if lastRec.version >= expectedNextVersion {
				return nil, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "history",
					"existing record version %d is not strictly less than %d", lastRec.version, expectedNextVersion)
			}
			isPresent = lastRec.kind == KindPut
		}

		switch op.Kind {
		case KindPut:
			liveDelta := 0
			if !isPresent {
				liveDelta = 1
			}
			staged = append(staged, stagedMutation{
				keyStr: kStr,
				rec: record{
					version: expectedNextVersion,
					kind:    KindPut,
					value:   cloneNonNilBytes(op.Value),
				},
				hadChain:   hasChain,
				oldChain:   ch,
				liveChange: liveDelta,
			})
		case KindDelete:
			if !isPresent {
				// Absent delete leaves key history unchanged while advancing boundary.
				continue
			}
			staged = append(staged, stagedMutation{
				keyStr: kStr,
				rec: record{
					version: expectedNextVersion,
					kind:    KindDelete,
					value:   nil,
				},
				hadChain:   true,
				oldChain:   ch,
				liveChange: -1,
			})
		default:
			return nil, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "record.kind",
				"unsupported MVCC record kind %d", op.Kind)
		}
	}

	if len(staged) == 0 {
		// No effective key mutations: immutable r.keys map can be shared directly with zero allocation.
		return &Root{
			version:        expectedNextVersion,
			retentionFloor: r.retentionFloor,
			keys:           r.keys,
			liveCount:      r.liveCount,
			totalRecords:   r.totalRecords,
		}, nil
	}

	newTotal, err := CheckedAddUint64(r.totalRecords, uint64(len(staged)))
	if err != nil {
		return nil, err
	}

	newKeys := make(map[string]keyChain, len(r.keys)+len(staged))
	for k, ch := range r.keys {
		newKeys[k] = ch
	}
	newLive := r.liveCount
	for _, m := range staged {
		var nextChain []record
		if m.hadChain {
			nextChain = appendIsolated(m.oldChain.records, m.rec)
		} else {
			nextChain = []record{m.rec}
		}
		newKeys[m.keyStr] = keyChain{records: nextChain}
		newLive += m.liveChange
	}

	return &Root{
		version:        expectedNextVersion,
		retentionFloor: r.retentionFloor,
		keys:           newKeys,
		liveCount:      newLive,
		totalRecords:   newTotal,
	}, nil
}

func (r *Root) checkReadableBoundary(version uint64) error {
	if r == nil {
		return model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "mvcc.root", "nil MVCC root")
	}
	if version > r.version {
		return model.FormatCodedError(model.ErrVersionNotApplied, model.CategoryConsistency, "version",
			"requested version %d exceeds applied boundary %d", version, r.version)
	}
	if version < r.retentionFloor {
		return model.FormatCodedError(model.ErrVersionCompacted, model.CategoryConsistency, "version",
			"requested version %d precedes retention floor %d", version, r.retentionFloor)
	}
	return nil
}

// LookupLatest reads key at r.Version().
func (r *Root) LookupLatest(key []byte) (LookupResult, error) {
	if r == nil {
		return LookupResult{}, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "mvcc.root", "nil MVCC root")
	}
	return r.LookupAt(r.version, key)
}

// LookupAt performs an exact historical lookup of key at boundary version (0 <= version <= r.Version()).
func (r *Root) LookupAt(version uint64, key []byte) (LookupResult, error) {
	if len(key) == 0 {
		return LookupResult{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "key", "key must not be empty")
	}
	if err := r.checkReadableBoundary(version); err != nil {
		return LookupResult{}, err
	}
	if version == 0 || len(r.keys) == 0 {
		return LookupResult{Status: StatusNeverMutated}, nil
	}
	ch, ok := r.keys[string(key)]
	if !ok || len(ch.records) == 0 {
		return LookupResult{Status: StatusNeverMutated}, nil
	}

	// Find first record strictly > version using unsigned uint64 comparison (safe at MaxUint64).
	pos := sort.Search(len(ch.records), func(i int) bool {
		return ch.records[i].version > version
	})
	if pos == 0 {
		return LookupResult{Status: StatusNeverMutated}, nil
	}
	rec := ch.records[pos-1]
	switch rec.kind {
	case KindDelete:
		return LookupResult{
			Status:          StatusDeleted,
			Value:           nil,
			MutationVersion: rec.version,
		}, nil
	case KindPut:
		return LookupResult{
			Status:          StatusPresent,
			Value:           cloneNonNilBytes(rec.value),
			MutationVersion: rec.version,
		}, nil
	default:
		return LookupResult{}, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "mvcc.record",
			"invalid record kind %d in history chain", rec.kind)
	}
}

// SnapshotAt materializes all keys present at exact boundary version in unsigned byte sort order.
func (r *Root) SnapshotAt(version uint64) ([]DiagnosticItem, error) {
	if err := r.checkReadableBoundary(version); err != nil {
		return nil, err
	}
	if version == 0 || len(r.keys) == 0 {
		return []DiagnosticItem{}, nil
	}

	type livePair struct {
		keyStr string
		rec    record
	}
	var present []livePair
	for kStr, ch := range r.keys {
		pos := sort.Search(len(ch.records), func(i int) bool {
			return ch.records[i].version > version
		})
		if pos == 0 {
			continue
		}
		rec := ch.records[pos-1]
		if rec.kind == KindPut {
			present = append(present, livePair{keyStr: kStr, rec: rec})
		}
	}
	sort.Slice(present, func(i, j int) bool {
		return present[i].keyStr < present[j].keyStr // Go string < compares raw unsigned bytes identically to bytes.Compare
	})

	out := make([]DiagnosticItem, len(present))
	for i, p := range present {
		out[i] = DiagnosticItem{
			Key:             []byte(p.keyStr),
			Value:           cloneNonNilBytes(p.rec.value),
			MutationVersion: p.rec.version,
		}
	}
	return out, nil
}

// HistoryStatsAt computes the exact key count, record count, and encoded VDB-HISTORY-01 byte length
// at boundary version using checked uint64 arithmetic before any large output allocation.
func (r *Root) HistoryStatsAt(version uint64, magicLen int) (keyCount uint64, totalRecords uint64, byteLen uint64, err error) {
	if magicLen < 0 {
		return 0, 0, 0, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "export.magic", "magic length must not be negative")
	}
	if err := r.checkReadableBoundary(version); err != nil {
		return 0, 0, 0, err
	}
	totalBytes := uint64(magicLen) + 8 + 8 + 8
	if version == 0 || len(r.keys) == 0 {
		return 0, 0, totalBytes, nil
	}

	for kStr, ch := range r.keys {
		pos := sort.Search(len(ch.records), func(i int) bool {
			return ch.records[i].version > version
		})
		if pos == 0 {
			continue
		}
		keyCount++
		totalRecords += uint64(pos)
		if uint64(len(kStr)) > math.MaxUint32 {
			return 0, 0, 0, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "key", "key exceeds uint32 framing limit")
		}
		blockHdr := uint64(4) + uint64(len(kStr)) + uint64(8)
		if totalBytes, err = CheckedAddUint64(totalBytes, blockHdr); err != nil {
			return 0, 0, 0, err
		}
		for i := 0; i < pos; i++ {
			rec := ch.records[i]
			valLen := uint64(0)
			if rec.kind == KindPut {
				if uint64(len(rec.value)) > math.MaxUint32 {
					return 0, 0, 0, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "value", "value exceeds uint32 framing limit")
				}
				valLen = uint64(len(rec.value))
			}
			recSize := uint64(8) + 1 + 4 + valLen
			if totalBytes, err = CheckedAddUint64(totalBytes, recSize); err != nil {
				return 0, 0, 0, err
			}
		}
	}
	return keyCount, totalRecords, totalBytes, nil
}

// HistoryAt materializes every key's history records up to version in unsigned lexicographic key order.
func (r *Root) HistoryAt(version uint64) ([]KeyHistory, uint64, error) {
	if err := r.checkReadableBoundary(version); err != nil {
		return nil, 0, err
	}
	var out []KeyHistory
	var totalRecords uint64
	if err := r.VisitHistoryAt(version, func(key []byte, recs []HistoryRecord) error {
		totalRecords += uint64(len(recs))
		out = append(out, KeyHistory{
			Key:     key,
			Records: recs,
		})
		return nil
	}); err != nil {
		return nil, 0, err
	}
	if out == nil {
		out = []KeyHistory{}
	}
	return out, totalRecords, nil
}

// VisitHistoryAt iterates over every key having at least one effective record <= version,
// strictly sorted by unsigned key bytes, invoking fn with freshly cloned owned slices.
func (r *Root) VisitHistoryAt(version uint64, fn func(key []byte, recs []HistoryRecord) error) error {
	if err := r.checkReadableBoundary(version); err != nil {
		return err
	}
	if fn == nil {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "visitor", "history visitor must not be nil")
	}
	if version == 0 || len(r.keys) == 0 {
		return nil
	}

	type keyPrefix struct {
		keyStr string
		count  int
	}
	var matched []keyPrefix
	for kStr, ch := range r.keys {
		pos := sort.Search(len(ch.records), func(i int) bool {
			return ch.records[i].version > version
		})
		if pos > 0 {
			matched = append(matched, keyPrefix{keyStr: kStr, count: pos})
		}
	}
	sort.Slice(matched, func(i, j int) bool {
		return matched[i].keyStr < matched[j].keyStr
	})

	for _, item := range matched {
		ch := r.keys[item.keyStr]
		recs := make([]HistoryRecord, item.count)
		for i := 0; i < item.count; i++ {
			src := ch.records[i]
			var vCopy []byte
			if src.kind == KindPut {
				vCopy = cloneNonNilBytes(src.value)
			}
			recs[i] = HistoryRecord{
				Version: src.version,
				Kind:    src.kind,
				Value:   vCopy,
			}
		}
		if err := fn([]byte(item.keyStr), recs); err != nil {
			return err
		}
	}
	return nil
}

// EncodeDiagnosticV1Prefix header size constant reference check (unused export; internal helper verification).
func EncodeUint64BE(dst []byte, v uint64) []byte {
	return binary.BigEndian.AppendUint64(dst, v)
}

// Builder is a single-goroutine private accumulator used during WAL recovery
// to construct histories in O(N) amortized time before freezing into an immutable *Root.
// Once Freeze() is called, the Builder is permanently invalidated and cannot mutate the Root.
type Builder struct {
	version        uint64
	retentionFloor uint64
	keys           map[string]keyChain
	liveCount      int
	totalRecords   uint64
	frozen         bool
}

// NewBuilder constructs an empty unfrozen recovery Builder starting at boundary 0.
func NewBuilder() *Builder {
	return &Builder{
		version:        0,
		retentionFloor: 0,
		keys:           make(map[string]keyChain),
		liveCount:      0,
		totalRecords:   0,
		frozen:         false,
	}
}

// Version returns the builder's current boundary index.
func (b *Builder) Version() uint64 {
	if b == nil {
		return 0
	}
	return b.version
}

// LookupLatest reads key's latest committed state at b.Version() without mutating b.
// It is intended solely for single-goroutine deterministic replay prior to Freeze().
func (b *Builder) LookupLatest(key []byte) (LookupResult, error) {
	if b == nil || b.frozen {
		return LookupResult{}, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "mvcc.builder",
			"cannot lookup on nil or already-frozen recovery builder")
	}
	if len(key) == 0 {
		return LookupResult{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "key", "key must not be empty")
	}
	if b.version == 0 || len(b.keys) == 0 {
		return LookupResult{Status: StatusNeverMutated}, nil
	}
	ch, ok := b.keys[string(key)]
	if !ok || len(ch.records) == 0 {
		return LookupResult{Status: StatusNeverMutated}, nil
	}
	rec := ch.records[len(ch.records)-1]
	if rec.version > b.version {
		return LookupResult{}, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "history",
			"builder record version %d exceeds boundary %d", rec.version, b.version)
	}
	switch rec.kind {
	case KindDelete:
		return LookupResult{
			Status:          StatusDeleted,
			Value:           nil,
			MutationVersion: rec.version,
		}, nil
	case KindPut:
		return LookupResult{
			Status:          StatusPresent,
			Value:           cloneNonNilBytes(rec.value),
			MutationVersion: rec.version,
		}, nil
	default:
		return LookupResult{}, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "mvcc.record",
			"invalid record kind %d in builder chain", rec.kind)
	}
}

// ApplyBatch atomically validates and applies ops at expectedIndex == b.Version()+1.
// On any error, all builder state (version, keys, liveCount, totalRecords) remains unmodified.
func (b *Builder) ApplyBatch(expectedIndex uint64, ops []BatchOp) error {
	if b == nil || b.frozen {
		return model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "mvcc.builder",
			"cannot apply to nil or already-frozen recovery builder")
	}
	if b.version == math.MaxUint64 {
		return model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "version",
			"version space exhausted at MaxUint64")
	}
	if expectedIndex != b.version+1 {
		return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "version",
			"nonconsecutive replay index: current=%d got=%d", b.version, expectedIndex)
	}

	seen := make(map[string]struct{}, len(ops))
	type stagedOp struct {
		keyStr     string
		rec        record
		chain      keyChain
		liveChange int
	}
	staged := make([]stagedOp, 0, len(ops))

	for _, op := range ops {
		if len(op.Key) == 0 {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "key", "key must not be empty")
		}
		kStr := string(op.Key)
		if _, dup := seen[kStr]; dup {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "batch",
				"duplicate mutation key in single batch is prohibited")
		}
		seen[kStr] = struct{}{}

		ch, hasChain := b.keys[kStr]
		isPresent := false
		if hasChain && len(ch.records) > 0 {
			last := ch.records[len(ch.records)-1]
			if last.version >= expectedIndex {
				return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "history",
					"nonmonotonic replay version %d >= %d", last.version, expectedIndex)
			}
			isPresent = last.kind == KindPut
		}

		switch op.Kind {
		case KindPut:
			liveDelta := 0
			if !isPresent {
				liveDelta = 1
			}
			staged = append(staged, stagedOp{
				keyStr: kStr,
				rec: record{
					version: expectedIndex,
					kind:    KindPut,
					value:   cloneNonNilBytes(op.Value),
				},
				chain:      ch,
				liveChange: liveDelta,
			})
		case KindDelete:
			if !isPresent {
				continue
			}
			staged = append(staged, stagedOp{
				keyStr: kStr,
				rec: record{
					version: expectedIndex,
					kind:    KindDelete,
					value:   nil,
				},
				chain:      ch,
				liveChange: -1,
			})
		default:
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "record.kind",
				"unsupported MVCC record kind %d", op.Kind)
		}
	}

	if len(staged) > 0 {
		newTotal, err := CheckedAddUint64(b.totalRecords, uint64(len(staged)))
		if err != nil {
			return err
		}
		newLive := b.liveCount
		for _, s := range staged {
			s.chain.records = append(s.chain.records, s.rec)
			b.keys[s.keyStr] = s.chain
			newLive += s.liveChange
		}
		b.liveCount = newLive
		b.totalRecords = newTotal
	}

	b.version = expectedIndex
	return nil
}

// ApplyPut validates continuity and copies key/value bytes into the builder's private state.
func (b *Builder) ApplyPut(expectedIndex uint64, key, value []byte) error {
	if len(key) == 0 {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "key", "key must not be empty")
	}
	return b.ApplyBatch(expectedIndex, []BatchOp{{
		Key:   key,
		Kind:  KindPut,
		Value: value,
	}})
}

// ApplyDelete validates continuity and emits a tombstone iff key is currently present.
// Absent deletes advance boundary only, matching live Root transition semantics.
func (b *Builder) ApplyDelete(expectedIndex uint64, key []byte) error {
	if len(key) == 0 {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "key", "key must not be empty")
	}
	return b.ApplyBatch(expectedIndex, []BatchOp{{
		Key:  key,
		Kind: KindDelete,
	}})
}

// Freeze transfers all accumulated state into an immutable *Root, clips slice capacities,
// and permanently invalidates the Builder against future mutation.
func (b *Builder) Freeze() (*Root, error) {
	if b == nil || b.frozen {
		return nil, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "mvcc.builder",
			"cannot freeze nil or already-frozen recovery builder")
	}
	keys := b.keys
	for k, ch := range keys {
		// Clip backing slice capacity == len so no spare capacity remains.
		if cap(ch.records) != len(ch.records) {
			clipped := make([]record, len(ch.records))
			copy(clipped, ch.records)
			keys[k] = keyChain{records: clipped}
		} else {
			ch.records = ch.records[:len(ch.records):len(ch.records)]
			keys[k] = ch
		}
	}
	r := &Root{
		version:        b.version,
		retentionFloor: b.retentionFloor,
		keys:           keys,
		liveCount:      b.liveCount,
		totalRecords:   b.totalRecords,
	}
	b.frozen = true
	b.keys = nil
	b.liveCount = 0
	b.totalRecords = 0
	return r, nil
}
