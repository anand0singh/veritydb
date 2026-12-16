package testkit

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"sort"

	"veritydb/internal/model"
)

// OraclePrimitive stores one immutable recorded operation in applied order.
type OraclePrimitive struct {
	Index uint64
	IsPut bool
	Key   []byte
	Value []byte
}

// OracleMVCCStatus mirrors the three distinct key states without importing internal/storage/mvcc.
type OracleMVCCStatus string

const (
	OracleStatusNeverMutated OracleMVCCStatus = "NEVER_MUTATED"
	OracleStatusPresent      OracleMVCCStatus = "PRESENT"
	OracleStatusDeleted      OracleMVCCStatus = "DELETED"
)

// OracleMVCCResult describes one exact boundary lookup from the naive prefix replay model.
type OracleMVCCResult struct {
	Version          uint64
	Status           OracleMVCCStatus
	Found            bool
	Value            []byte
	MutationIndex    uint64 // > 0 iff Found == true
	Deleted          bool
	TombstoneVersion uint64 // > 0 iff Deleted == true
}

// OracleHistoryRecord mirrors one effective historical mutation computed independently.
type OracleHistoryRecord struct {
	Version uint64
	IsPut   bool
	Value   []byte // non-nil iff IsPut; nil for tombstone
}

// OracleKeyHistory lists one key's chronologically ordered effective mutations up to a boundary.
type OracleKeyHistory struct {
	Key     []byte
	Records []OracleHistoryRecord
}

// MVCCOracle is a deliberately simple sequential reference model (ordered operation slice
// + naive from-scratch loop replay) with zero production storage/MVCC logic shared.
type MVCCOracle struct {
	ops []OraclePrimitive
}

// NewMVCCOracle constructs an empty reference oracle starting at boundary 0.
func NewMVCCOracle() *MVCCOracle {
	return &MVCCOracle{}
}

func cloneOwnedNonNil(b []byte) []byte {
	cp := make([]byte, len(b))
	copy(cp, b)
	return cp
}

// AppliedIndex returns the oracle's current boundary (number of applied operations).
func (o *MVCCOracle) AppliedIndex() uint64 {
	return uint64(len(o.ops))
}

// ApplyPut appends an immutable PUT primitive and returns its 1-based index.
func (o *MVCCOracle) ApplyPut(key, val []byte) uint64 {
	idx := uint64(len(o.ops) + 1)
	o.ops = append(o.ops, OraclePrimitive{
		Index: idx,
		IsPut: true,
		Key:   cloneOwnedNonNil(key),
		Value: cloneOwnedNonNil(val),
	})
	return idx
}

// ApplyDelete appends an immutable DELETE primitive and returns its 1-based index.
func (o *MVCCOracle) ApplyDelete(key []byte) uint64 {
	idx := uint64(len(o.ops) + 1)
	o.ops = append(o.ops, OraclePrimitive{
		Index: idx,
		IsPut: false,
		Key:   cloneOwnedNonNil(key),
		Value: nil,
	})
	return idx
}

// LookupAt replays o.ops[:version] sequentially for key using simple linear scanning.
func (o *MVCCOracle) LookupAt(version uint64, key []byte) (OracleMVCCResult, error) {
	if version > o.AppliedIndex() {
		return OracleMVCCResult{}, model.FormatCodedError(model.ErrVersionNotApplied, model.CategoryConsistency, "version",
			"requested version %d exceeds oracle applied %d", version, o.AppliedIndex())
	}
	res := OracleMVCCResult{
		Version: version,
		Status:  OracleStatusNeverMutated,
	}
	for _, op := range o.ops[:version] {
		if !bytes.Equal(op.Key, key) {
			continue
		}
		if op.IsPut {
			res.Status = OracleStatusPresent
			res.Found = true
			res.Value = cloneOwnedNonNil(op.Value)
			res.MutationIndex = op.Index
			res.Deleted = false
			res.TombstoneVersion = 0
		} else if res.Found {
			res.Status = OracleStatusDeleted
			res.Found = false
			res.Value = nil
			res.MutationIndex = 0
			res.Deleted = true
			res.TombstoneVersion = op.Index
		}
	}
	return res, nil
}

// ReplayHistoriesAt computes the exact ordered effective histories at version by naive replay.
func (o *MVCCOracle) ReplayHistoriesAt(version uint64) ([]OracleKeyHistory, uint64, error) {
	if version > o.AppliedIndex() {
		return nil, 0, model.FormatCodedError(model.ErrVersionNotApplied, model.CategoryConsistency, "version",
			"requested version %d exceeds oracle applied %d", version, o.AppliedIndex())
	}
	histMap := make(map[string][]OracleHistoryRecord)
	present := make(map[string]bool)
	var totalRecords uint64

	for _, op := range o.ops[:version] {
		kStr := string(op.Key)
		if op.IsPut {
			histMap[kStr] = append(histMap[kStr], OracleHistoryRecord{
				Version: op.Index,
				IsPut:   true,
				Value:   cloneOwnedNonNil(op.Value),
			})
			present[kStr] = true
			totalRecords++
		} else if present[kStr] {
			histMap[kStr] = append(histMap[kStr], OracleHistoryRecord{
				Version: op.Index,
				IsPut:   false,
				Value:   nil,
			})
			present[kStr] = false
			totalRecords++
		}
	}

	keys := make([][]byte, 0, len(histMap))
	for k := range histMap {
		keys = append(keys, []byte(k))
	}
	sort.Slice(keys, func(i, j int) bool {
		return bytes.Compare(keys[i], keys[j]) < 0
	})

	out := make([]OracleKeyHistory, len(keys))
	for i, k := range keys {
		out[i] = OracleKeyHistory{
			Key:     k,
			Records: histMap[string(k)],
		}
	}
	return out, totalRecords, nil
}

// CurrentDigestAt independently encodes VDB-DIAG-01 bytes and SHA-256 at exact boundary version.
func (o *MVCCOracle) CurrentDigestAt(version uint64) ([32]byte, []byte, error) {
	if version > o.AppliedIndex() {
		return [32]byte{}, nil, model.FormatCodedError(model.ErrVersionNotApplied, model.CategoryConsistency, "version",
			"requested version %d exceeds oracle applied %d", version, o.AppliedIndex())
	}
	type entry struct {
		key   []byte
		val   []byte
		mutIx uint64
	}
	live := make(map[string]entry)
	for _, op := range o.ops[:version] {
		kStr := string(op.Key)
		if op.IsPut {
			live[kStr] = entry{key: cloneOwnedNonNil(op.Key), val: cloneOwnedNonNil(op.Value), mutIx: op.Index}
		} else {
			delete(live, kStr)
		}
	}
	list := make([]entry, 0, len(live))
	for _, e := range live {
		list = append(list, e)
	}
	sort.Slice(list, func(i, j int) bool {
		return bytes.Compare(list[i].key, list[j].key) < 0
	})

	var buf bytes.Buffer
	buf.WriteString("VDB-DIAG-01")
	_ = binary.Write(&buf, binary.BigEndian, version)
	_ = binary.Write(&buf, binary.BigEndian, uint64(len(list)))
	for _, e := range list {
		_ = binary.Write(&buf, binary.BigEndian, uint32(len(e.key)))
		_ = binary.Write(&buf, binary.BigEndian, uint32(len(e.val)))
		_ = binary.Write(&buf, binary.BigEndian, e.mutIx)
		buf.Write(e.key)
		buf.Write(e.val)
	}
	raw := buf.Bytes()
	return sha256.Sum256(raw), raw, nil
}

// HistoryDigestAt independently encodes VDB-HISTORY-01 bytes and SHA-256 at exact boundary version.
func (o *MVCCOracle) HistoryDigestAt(version uint64) ([32]byte, []byte, error) {
	histories, _, err := o.ReplayHistoriesAt(version)
	if err != nil {
		return [32]byte{}, nil, err
	}

	var buf bytes.Buffer
	buf.WriteString("VDB-HISTORY-01")
	_ = binary.Write(&buf, binary.BigEndian, version)
	_ = binary.Write(&buf, binary.BigEndian, uint64(0)) // retention floor = 0
	_ = binary.Write(&buf, binary.BigEndian, uint64(len(histories)))
	for _, kh := range histories {
		_ = binary.Write(&buf, binary.BigEndian, uint32(len(kh.Key)))
		buf.Write(kh.Key)
		_ = binary.Write(&buf, binary.BigEndian, uint64(len(kh.Records)))
		for _, rec := range kh.Records {
			_ = binary.Write(&buf, binary.BigEndian, rec.Version)
			if rec.IsPut {
				buf.WriteByte(1)
				_ = binary.Write(&buf, binary.BigEndian, uint32(len(rec.Value)))
				buf.Write(rec.Value)
			} else {
				buf.WriteByte(2)
				_ = binary.Write(&buf, binary.BigEndian, uint32(0))
			}
		}
	}
	raw := buf.Bytes()
	return sha256.Sum256(raw), raw, nil
}

// TouchedKeysSorted returns all distinct keys touched up to version in unsigned byte order.
func (o *MVCCOracle) TouchedKeysSorted(version uint64) [][]byte {
	if version > o.AppliedIndex() {
		version = o.AppliedIndex()
	}
	seen := make(map[string]struct{})
	var keys [][]byte
	for _, op := range o.ops[:version] {
		kStr := string(op.Key)
		if _, ok := seen[kStr]; !ok {
			seen[kStr] = struct{}{}
			keys = append(keys, cloneOwnedNonNil(op.Key))
		}
	}
	sort.Slice(keys, func(i, j int) bool {
		return bytes.Compare(keys[i], keys[j]) < 0
	})
	return keys
}
