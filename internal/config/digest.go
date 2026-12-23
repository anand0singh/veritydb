package config

import (
	"crypto/sha256"
	"encoding/binary"
	"sort"

	"veritydb/internal/model"
)

// VoterSetDigestDomainTag matches raftstore.VoterSetDomainTag so cluster-only digests
// remain identical across server and client packages without creating a dependency on raftstore.
const VoterSetDigestDomainTag = "VDBVOTERS-V1\x00"

// ClusterIdentityDigest computes the domain-tagged SHA-256 digest of the canonical
// cluster ID and sorted voter node IDs, excluding addresses, data dirs, timers, and
// local node identity. It is strictly distinct from per-node VDBRID01 IdentityDigest.
func ClusterIdentityDigest(cfg ClusterConfig) ([32]byte, error) {
	if cfg.ClusterID.IsZero() {
		return [32]byte{}, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "cluster_id",
			"cluster_id must not be all zeros")
	}
	sorted := cfg.SortedMembers()
	ids := []string{sorted[0].NodeID, sorted[1].NodeID, sorted[2].NodeID}
	sort.Strings(ids)
	for i, id := range ids {
		if err := model.ValidateNodeID(id); err != nil {
			return [32]byte{}, err
		}
		if i > 0 && ids[i] == ids[i-1] {
			return [32]byte{}, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "voters",
				"duplicate voter identity %q in voter set", id)
		}
	}

	h := sha256.New()
	_, _ = h.Write([]byte(VoterSetDigestDomainTag))
	var lenBuf [2]byte
	binary.BigEndian.PutUint16(lenBuf[:], uint16(len(cfg.ClusterID)))
	_, _ = h.Write(lenBuf[:])
	_, _ = h.Write(cfg.ClusterID[:])
	binary.BigEndian.PutUint16(lenBuf[:], uint16(len(ids)))
	_, _ = h.Write(lenBuf[:])
	for _, id := range ids {
		binary.BigEndian.PutUint16(lenBuf[:], uint16(len(id)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write([]byte(id))
	}
	var sum [32]byte
	copy(sum[:], h.Sum(nil))
	return sum, nil
}
