package raft

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"math"
	"sort"

	"veritydb/internal/config"
	"veritydb/internal/transport/wire"
)

// IsCandidateLogAtLeastAsUpToDate implements Raft term-first lexicographical freshness:
// candidate is fresh iff candLastTerm > localLastTerm, or equal terms and candLastIndex >= localLastIndex.
func IsCandidateLogAtLeastAsUpToDate(candLastTerm, candLastIndex, localLastTerm, localLastIndex uint64) bool {
	if candLastTerm != localLastTerm {
		return candLastTerm > localLastTerm
	}
	return candLastIndex >= localLastIndex
}

// ComputeMajorityCommit computes the largest N > oldCommit such that at least two distinct
// configured voters (from sortedVoters) have verified durable match >= N AND TermAt(N) == currentTerm.
// Returns (oldCommit, false) if no index satisfies all predicates.
func ComputeMajorityCommit(
	sortedVoters [config.ExpectedVoterCount]string,
	selfMatch uint64,
	selfID string,
	remoteMatches map[string]uint64,
	termAt func(uint64) (uint64, bool),
	currentTerm uint64,
	oldCommit uint64,
	baseIndex uint64,
	lastIndex uint64,
) (uint64, bool) {
	if currentTerm == 0 || lastIndex <= baseIndex || lastIndex <= oldCommit {
		return oldCommit, false
	}

	var m [config.ExpectedVoterCount]uint64
	for i, id := range sortedVoters {
		if id == selfID {
			if selfMatch > lastIndex {
				m[i] = lastIndex
			} else {
				m[i] = selfMatch
			}
			continue
		}
		rm := remoteMatches[id]
		if rm > lastIndex {
			rm = lastIndex
		}
		m[i] = rm
	}

	// Quorum of 3 voters is 2; sorting ascending puts the second-largest (median) at index 1.
	sort.Slice(m[:], func(i, j int) bool { return m[i] < m[j] })
	quorumPos := m[1]
	if quorumPos <= oldCommit || quorumPos <= baseIndex {
		return oldCommit, false
	}
	// Descend from quorumPos down to max(oldCommit, baseIndex)+1 looking for the highest entry
	// whose term equals currentTerm (for monotone terms, testing quorumPos first succeeds O(1) when valid).
	floor := oldCommit
	if baseIndex > floor {
		floor = baseIndex
	}
	for n := quorumPos; n > floor; n-- {
		t, ok := termAt(n)
		if !ok {
			return oldCommit, false
		}
		if t == currentTerm {
			return n, true
		}
		if t < currentTerm {
			// Because log terms are nondecreasing across consecutive indexes, no earlier index
			// below quorumPos can belong to currentTerm once term < currentTerm.
			break
		}
	}
	return oldCommit, false
}

// ComputeNextAfterConflict calculates a strictly decreasing, safe nextIndex cursor for a genuine
// current-term AppendEntries rejection without trusting the hint as durable match evidence.
// Returns contradiction=true if the follower rejected at or below confirmed matchIndex or genesis.
func ComputeNextAfterConflict(
	lastLogIndex uint64,
	baseIndex uint64,
	confirmedMatch uint64,
	attemptNext uint64,
	resp wire.AppendEntriesResponse,
	lastIndexOfTerm func(uint64) (uint64, bool),
) (nextIdx uint64, contradiction bool, reason string) {
	minSafe := confirmedMatch + 1
	if baseIndex+1 > minSafe {
		minSafe = baseIndex + 1
	}
	if attemptNext <= minSafe {
		return 0, true, fmt.Sprintf("peer rejected AppendEntries at/below confirmed match %d (attemptNext=%d)", confirmedMatch, attemptNext)
	}
	// Conservative single-step backtrack guaranteed >= minSafe and < attemptNext.
	fallback := attemptNext - 1
	if fallback > lastLogIndex+1 {
		fallback = lastLogIndex + 1
	}
	if fallback < minSafe {
		return minSafe, false, ""
	}

	switch resp.ConflictKind {
	case wire.ConflictMissingSuffix:
		if resp.ConflictIndex <= confirmedMatch {
			return 0, true, fmt.Sprintf("missing-suffix hint %d contradicts confirmed match %d", resp.ConflictIndex, confirmedMatch)
		}
		cand := resp.ConflictIndex
		if cand > lastLogIndex+1 {
			cand = lastLogIndex + 1
		}
		if cand >= minSafe && cand < attemptNext {
			return cand, false, ""
		}
		return fallback, false, ""

	case wire.ConflictConflictingTerm:
		cand := resp.ConflictIndex
		if lastIndexOfTerm != nil && resp.ConflictTerm > 0 {
			if li, ok := lastIndexOfTerm(resp.ConflictTerm); ok && li >= baseIndex && li < math.MaxUint64 {
				cand = li + 1
			}
		}
		if cand > lastLogIndex+1 {
			cand = lastLogIndex + 1
		}
		if cand >= minSafe && cand < attemptNext {
			return cand, false, ""
		}
		return fallback, false, ""

	case wire.ConflictCompactedBoundary:
		// Phase 10: follower's durable base is already ahead of prevLogIndex.
		// Never fabricate matchIndex from a peer conflict hint.
		if resp.ConflictIndex < baseIndex || resp.ConflictIndex < confirmedMatch {
			return 0, true, fmt.Sprintf("compacted_boundary hint %d contradicts local base %d / confirmed match %d", resp.ConflictIndex, baseIndex, confirmedMatch)
		}
		cand := resp.ConflictIndex + 1
		if resp.ConflictIndex == math.MaxUint64 || cand > lastLogIndex+1 {
			cand = lastLogIndex + 1
		}
		if cand < minSafe {
			cand = minSafe
		}
		if cand < attemptNext {
			return cand, false, ""
		}
		return fallback, false, ""

	default:
		return fallback, false, ""
	}
}

// PayloadDigestSHA256 computes a canonical SHA-256 over entry payload bytes (empty slice hashes as SHA-256 of nil).
func PayloadDigestSHA256(payload []byte) [32]byte {
	return sha256.Sum256(payload)
}

// EncodeCommitRecordTranscript encodes one CommitRecord deterministically for test transcript equivalence:
// Index(8B BE) | Term(8B BE) | Kind(1B) | PayloadLen(4B BE) | Payload.
func EncodeCommitRecordTranscript(rec CommitRecord) []byte {
	var b bytes.Buffer
	var hdr [21]byte
	hdr[0] = byte(rec.Index >> 56)
	hdr[1] = byte(rec.Index >> 48)
	hdr[2] = byte(rec.Index >> 40)
	hdr[3] = byte(rec.Index >> 32)
	hdr[4] = byte(rec.Index >> 24)
	hdr[5] = byte(rec.Index >> 16)
	hdr[6] = byte(rec.Index >> 8)
	hdr[7] = byte(rec.Index)
	hdr[8] = byte(rec.Term >> 56)
	hdr[9] = byte(rec.Term >> 48)
	hdr[10] = byte(rec.Term >> 40)
	hdr[11] = byte(rec.Term >> 32)
	hdr[12] = byte(rec.Term >> 24)
	hdr[13] = byte(rec.Term >> 16)
	hdr[14] = byte(rec.Term >> 8)
	hdr[15] = byte(rec.Term)
	hdr[16] = byte(rec.Kind)
	pLen := uint32(len(rec.Payload))
	hdr[17] = byte(pLen >> 24)
	hdr[18] = byte(pLen >> 16)
	hdr[19] = byte(pLen >> 8)
	hdr[20] = byte(pLen)
	b.Write(hdr[:])
	b.Write(rec.Payload)
	return b.Bytes()
}
