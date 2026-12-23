package raft

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"

	"veritydb/internal/model"
)

// CommitConsumer handles immutable sequentially ordered committed entries strictly
// outside the Raft owner goroutine. Returning an error prevents consumedIndex from advancing.
type CommitConsumer interface {
	ConsumeCommitted(rec CommitRecord) error
}

// ResultCommitConsumer extends CommitConsumer for Phase 07+ state machines returning
// deterministic publication metadata cleanly back to the owner.
type ResultCommitConsumer interface {
	CommitConsumer
	ConsumeCommittedResult(rec CommitRecord, commitWatermark uint64) CommitAck
}

// TranscriptEntry stores immutable metadata and optional full entry payload bytes recorded
// by TranscriptConsumer at an observed sequential committed boundary.
type TranscriptEntry struct {
	Incarnation   uint64 `json:"incarnation"`
	Index         uint64 `json:"index"`
	Term          uint64 `json:"term"`
	Kind          string `json:"kind"`
	PayloadLen    int    `json:"payload_len"`
	PayloadSHA256 string `json:"payload_sha256"`
}

// TranscriptConsumer is a Phase 06 test/diagnostic ordered commit consumer that verifies strict
// contiguous delivery (including internal no-ops) and maintains a running canonical digest without
// modifying KV/MVCC or local WAL storage.
type TranscriptConsumer struct {
	mu          sync.Mutex
	entries     []TranscriptEntry
	rawEncoded  [][]byte
	consumedIdx uint64
	lastTerm    uint64
	failOnIndex uint64
	failErr     error
	blockCh     chan struct{}
	enteredCh   chan uint64
}

// NewTranscriptConsumer initializes an empty Phase 06 diagnostic transcript consumer.
func NewTranscriptConsumer() *TranscriptConsumer {
	return &TranscriptConsumer{}
}

// FailAt configures a test fault causing ConsumeCommitted on index to return err without advancing.
func (c *TranscriptConsumer) FailAt(index uint64, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.failOnIndex = index
	c.failErr = err
}

// PauseNext blocks ConsumeCommitted on blockCh until Release is called (bounded test seam).
func (c *TranscriptConsumer) Pause() (entered <-chan uint64, release func()) {
	c.mu.Lock()
	ch := make(chan struct{})
	ent := make(chan uint64, 16)
	c.blockCh = ch
	c.enteredCh = ent
	c.mu.Unlock()
	var once sync.Once
	return ent, func() {
		once.Do(func() {
			c.mu.Lock()
			c.blockCh = nil
			c.enteredCh = nil
			c.mu.Unlock()
			close(ch)
		})
	}
}

func (c *TranscriptConsumer) ConsumeCommitted(rec CommitRecord) error {
	c.mu.Lock()
	bCh := c.blockCh
	eCh := c.enteredCh
	c.mu.Unlock()

	if eCh != nil {
		select {
		case eCh <- rec.Index:
		default:
		}
	}
	if bCh != nil {
		<-bCh
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failOnIndex != 0 && rec.Index == c.failOnIndex && c.failErr != nil {
		return c.failErr
	}
	if rec.Index != c.consumedIdx+1 {
		return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "consumer.index",
			"out-of-order commit delivery index %d (expected %d)", rec.Index, c.consumedIdx+1)
	}
	if rec.Term == 0 || rec.Term < c.lastTerm {
		return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "consumer.term",
			"non-monotone or zero commit record term %d (last=%d)", rec.Term, c.lastTerm)
	}
	if sha256.Sum256(rec.Payload) != rec.PayloadSHA256 {
		return model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "consumer.digest",
			"commit record payload digest mismatch")
	}

	c.consumedIdx = rec.Index
	c.lastTerm = rec.Term
	c.entries = append(c.entries, TranscriptEntry{
		Incarnation:   rec.Incarnation,
		Index:         rec.Index,
		Term:          rec.Term,
		Kind:          rec.Kind.String(),
		PayloadLen:    len(rec.Payload),
		PayloadSHA256: hex.EncodeToString(rec.PayloadSHA256[:]),
	})
	c.rawEncoded = append(c.rawEncoded, EncodeCommitRecordTranscript(rec))
	return nil
}

// Snapshot returns a copy of all consumed transcript entries through consumedIdx.
func (c *TranscriptConsumer) Snapshot() []TranscriptEntry {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]TranscriptEntry, len(c.entries))
	copy(out, c.entries)
	return out
}

// ConsumedIndex returns the highest contiguous index acknowledged by this consumer instance.
func (c *TranscriptConsumer) ConsumedIndex() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.consumedIdx
}

// DigestAt computes the canonical SHA-256 over committed transcript records [1..boundary].
// Allows independent comparison across two replicas at the same boundary even if one lags.
func (c *TranscriptConsumer) DigestAt(boundary uint64) (string, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if boundary > uint64(len(c.rawEncoded)) {
		return "", fmt.Errorf("transcript boundary %d exceeds consumed %d", boundary, len(c.rawEncoded))
	}
	h := sha256.New()
	_, _ = h.Write([]byte("VDB-RAFT-TRANSCRIPT-V1\x00"))
	for i := uint64(0); i < boundary; i++ {
		_, _ = h.Write(c.rawEncoded[i])
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}
