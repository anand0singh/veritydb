package testkit

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"sort"
)

// OracleKVEntry represents one entry in the Phase 02 independent current-state oracle.
type OracleKVEntry struct {
	Value         []byte
	MutationIndex uint64
}

// StorageOracle is an independent, test-only reference model for single-node
// Phase 02 primitive put/delete semantics (without importing internal/storage).
type StorageOracle struct {
	AppliedIndex uint64
	Entries      map[string]OracleKVEntry
	TouchedKeys  map[string][]byte
}

// NewStorageOracle creates an empty Phase 02 reference state at index 0.
func NewStorageOracle() *StorageOracle {
	return &StorageOracle{
		AppliedIndex: 0,
		Entries:      make(map[string]OracleKVEntry),
		TouchedKeys:  make(map[string][]byte),
	}
}

// ApplyPut evaluates a primitive PUT and returns the new applied index.
func (o *StorageOracle) ApplyPut(key, val []byte) uint64 {
	o.AppliedIndex++
	kCopy := make([]byte, len(key))
	copy(kCopy, key)
	vCopy := make([]byte, len(val))
	copy(vCopy, val)
	o.TouchedKeys[string(kCopy)] = kCopy
	o.Entries[string(kCopy)] = OracleKVEntry{
		Value:         vCopy,
		MutationIndex: o.AppliedIndex,
	}
	return o.AppliedIndex
}

// ApplyDelete evaluates a primitive DELETE and returns the new applied index.
func (o *StorageOracle) ApplyDelete(key []byte) uint64 {
	o.AppliedIndex++
	kCopy := make([]byte, len(key))
	copy(kCopy, key)
	o.TouchedKeys[string(kCopy)] = kCopy
	delete(o.Entries, string(kCopy))
	return o.AppliedIndex
}

// Lookup returns a copy of key's expected state in the oracle.
func (o *StorageOracle) Lookup(key []byte) (found bool, value []byte, mutationIndex uint64) {
	ent, ok := o.Entries[string(key)]
	if !ok {
		return false, nil, 0
	}
	cp := make([]byte, len(ent.Value))
	copy(cp, ent.Value)
	return true, cp, ent.MutationIndex
}

// CanonicalDigest computes the independent VDB-DIAG-01 SHA-256 over the oracle state.
func (o *StorageOracle) CanonicalDigest() [32]byte {
	type item struct {
		k []byte
		v []byte
		m uint64
	}
	list := make([]item, 0, len(o.Entries))
	for k, ent := range o.Entries {
		list = append(list, item{k: []byte(k), v: ent.Value, m: ent.MutationIndex})
	}
	sort.Slice(list, func(i, j int) bool {
		return bytes.Compare(list[i].k, list[j].k) < 0
	})
	var buf bytes.Buffer
	buf.WriteString("VDB-DIAG-01")
	_ = binary.Write(&buf, binary.BigEndian, o.AppliedIndex)
	_ = binary.Write(&buf, binary.BigEndian, uint64(len(list)))
	for _, it := range list {
		_ = binary.Write(&buf, binary.BigEndian, uint32(len(it.k)))
		_ = binary.Write(&buf, binary.BigEndian, uint32(len(it.v)))
		_ = binary.Write(&buf, binary.BigEndian, it.m)
		buf.Write(it.k)
		buf.Write(it.v)
	}
	return sha256.Sum256(buf.Bytes())
}
