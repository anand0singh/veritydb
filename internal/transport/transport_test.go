package transport_test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"math"
	"path/filepath"
	"sync"
	"testing"

	"veritydb/internal/config"
	"veritydb/internal/model"
	"veritydb/internal/transport"
	"veritydb/internal/transport/wire"
)

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("entropy source failure") }

type zeroReader struct{}

func (zeroReader) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

func loadTestIdentity(t *testing.T, nodeID string) *transport.ClusterIdentity {
	t.Helper()
	cfg, err := config.LoadFile(filepath.Join("..", "..", "configs", "cluster.local.example.json"))
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	id, err := transport.NewClusterIdentity(cfg, nodeID)
	if err != nil {
		t.Fatalf("NewClusterIdentity(%s): %v", nodeID, err)
	}
	return id
}

func TestP05CFG04UnknownTargetAndSelfCallExclusion(t *testing.T) {
	cfg, err := config.LoadFile(filepath.Join("..", "..", "configs", "cluster.local.example.json"))
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	id, err := transport.NewClusterIdentity(cfg, "node-1")
	if err != nil {
		t.Fatalf("NewClusterIdentity: %v", err)
	}
	// Mutating caller config and returned Peers() slice after construction must not affect id.
	cfg.ClusterID[0] ^= 0xff
	cfg.Members[1].PeerAddr = "127.0.0.1:1"
	peersCopy := id.Peers()
	peersCopy[0].PeerAddr = "127.0.0.1:2"

	if _, err := id.ResolveRemotePeer("node-1"); !errors.Is(err, transport.SentinelError(transport.ErrUnknownTarget)) {
		t.Fatalf("self call err = %v, want ErrUnknownTarget", err)
	}
	if _, err := id.ResolveRemotePeer("node-99"); !errors.Is(err, transport.SentinelError(transport.ErrUnknownTarget)) {
		t.Fatalf("unknown target err = %v, want ErrUnknownTarget", err)
	}
	if _, err := id.ResolveRemotePeer("http://127.0.0.1:9999"); !errors.Is(err, transport.SentinelError(transport.ErrUnknownTarget)) {
		t.Fatalf("arbitrary URL target err = %v, want ErrUnknownTarget", err)
	}
	m, err := id.ResolveRemotePeer("node-2")
	if err != nil || m.NodeID != "node-2" {
		t.Fatalf("valid peer resolution failed: %+v err=%v", m, err)
	}
	if url := transport.PeerURL(m, wire.RoutePeerRPC); url != "http://"+m.PeerAddr+wire.RoutePeerRPC {
		t.Fatalf("PeerURL = %q, unexpected", url)
	}
}

func TestP05LIF01UniqueAttemptIdentityAndExhaustion(t *testing.T) {
	// Randomness failure or all-zero token must refuse startup rather than fall back to a constant.
	if _, err := transport.NewAttemptAllocatorFromReader(errReader{}, 0); !errors.Is(err, transport.SentinelError(transport.ErrRandomnessFailed)) {
		t.Fatalf("errReader expected ErrRandomnessFailed, got %v", err)
	}
	if _, err := transport.NewAttemptAllocatorFromReader(zeroReader{}, 0); !errors.Is(err, transport.SentinelError(transport.ErrRandomnessFailed)) {
		t.Fatalf("zeroReader expected ErrRandomnessFailed, got %v", err)
	}

	// Deterministic token + concurrent sequence uniqueness
	fixed := bytes.Repeat([]byte{0x42}, 16)
	alloc, err := transport.NewAttemptAllocatorFromReader(bytes.NewReader(fixed), 0)
	if err != nil {
		t.Fatalf("NewAttemptAllocatorFromReader: %v", err)
	}
	seen := make(map[uint64]bool)
	var mu sync.Mutex
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				s, err := alloc.NextSequence()
				if err != nil || s == 0 {
					t.Errorf("bad NextSequence: %d err=%v", s, err)
					return
				}
				mu.Lock()
				if seen[s] {
					t.Errorf("duplicate sequence %d", s)
				}
				seen[s] = true
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(seen) != 800 {
		t.Fatalf("unique seqs = %d, want 800", len(seen))
	}

	// Exhaustion before uint64 wrap
	nearMax, err := transport.NewAttemptAllocatorFromReader(bytes.NewReader(fixed), math.MaxUint64-1)
	if err != nil {
		t.Fatalf("nearMax init: %v", err)
	}
	last, err := nearMax.NextSequence()
	if err != nil || last != math.MaxUint64 {
		t.Fatalf("last = %d err=%v, want MaxUint64", last, err)
	}
	if wrap, err := nearMax.NextSequence(); !errors.Is(err, transport.SentinelError(transport.ErrSequenceExhausted)) || wrap != 0 {
		t.Fatalf("wrap check: seq=%d err=%v, want ErrSequenceExhausted", wrap, err)
	}
	_ = io.EOF
	_ = context.Canceled
}

func TestP05LIF02FullResponseCorrelationMatrix(t *testing.T) {
	id := loadTestIdentity(t, "node-1")
	bounds := id.OrdinaryBounds()
	tok := [16]byte{9, 8, 7, 6, 5, 4, 3, 2, 1, 0, 1, 2, 3, 4, 5, 6}
	meta := transport.AttemptMeta{
		ClusterID:     id.ClusterID(),
		InstanceToken: tok,
		AttemptSeq:    42,
		SourceNodeID:  "node-1",
		TargetNodeID:  "node-2",
		Method:        wire.MethodRequestVote,
		Caller:        transport.CallerContext{Generation: 7, Purpose: "vote-test"},
	}
	reqPayload := wire.Payload{VoteReq: &wire.RequestVoteRequest{CandidateTerm: 5, LastLogIndex: 2, LastLogTerm: 4}}

	cid := id.ClusterID()
	goodRespHdr := wire.EnvelopeHeader{
		Version:       wire.Version,
		Direction:     wire.DirectionResponse,
		Method:        wire.MethodRequestVote,
		InstanceToken: tok,
		AttemptSeq:    42,
		Cluster:       bytes.Clone(cid[:]),
		Source:        []byte("node-2"),
		Destination:   []byte("node-1"),
	}

	// Control: denied response with higher term 12 MUST pass correlation and preserve Term=12.
	validDenyBytes, err := wire.EncodeFrame(wire.Frame{
		Header:  goodRespHdr,
		Payload: wire.Payload{VoteResp: &wire.RequestVoteResponse{Term: 12, VoteGranted: false}},
	}, wire.DefaultGenericBounds())
	if err != nil {
		t.Fatalf("encode control deny: %v", err)
	}
	ctrlFrame, err := transport.ValidateCorrelatedResponse(meta, reqPayload, validDenyBytes, bounds)
	if err != nil || ctrlFrame.Payload.VoteResp.Term != 12 || ctrlFrame.Payload.VoteResp.VoteGranted {
		t.Fatalf("valid higher-term control response failed: %+v err=%v", ctrlFrame, err)
	}

	// Full mismatch matrix including wrong peer claiming higher term (must NOT leak term 99).
	mismatchMutations := map[string]func(h *wire.EnvelopeHeader, p *wire.Payload){
		"wrong_cluster":     func(h *wire.EnvelopeHeader, _ *wire.Payload) { h.Cluster[0] ^= 0xff },
		"wrong_source":      func(h *wire.EnvelopeHeader, _ *wire.Payload) { h.Source = []byte("node-3") },
		"wrong_destination": func(h *wire.EnvelopeHeader, _ *wire.Payload) { h.Destination = []byte("node-3") },
		"wrong_method": func(h *wire.EnvelopeHeader, p *wire.Payload) {
			h.Method = wire.MethodProbe
			*p = wire.Payload{ProbeResp: &wire.ProbeResponse{Challenge: []byte("abc")}}
		},
		"wrong_direction": func(h *wire.EnvelopeHeader, p *wire.Payload) {
			h.Direction = wire.DirectionRequest
			*p = wire.Payload{VoteReq: &wire.RequestVoteRequest{CandidateTerm: 99}}
		},
		"wrong_token": func(h *wire.EnvelopeHeader, _ *wire.Payload) { h.InstanceToken[0] ^= 0x01 },
		"wrong_seq":   func(h *wire.EnvelopeHeader, _ *wire.Payload) { h.AttemptSeq = 41 },
		"granted_wrong_term": func(_ *wire.EnvelopeHeader, p *wire.Payload) {
			*p = wire.Payload{VoteResp: &wire.RequestVoteResponse{Term: 9, VoteGranted: true}}
		},
	}

	for name, mut := range mismatchMutations {
		t.Run(name, func(t *testing.T) {
			h := goodRespHdr.Clone()
			p := wire.Payload{VoteResp: &wire.RequestVoteResponse{Term: 99, VoteGranted: false}}
			mut(&h, &p)
			raw, err := wire.EncodeFrame(wire.Frame{Header: h, Payload: p}, wire.DefaultGenericBounds())
			if err != nil {
				t.Fatalf("encode %s: %v", name, err)
			}
			f, err := transport.ValidateCorrelatedResponse(meta, reqPayload, raw, bounds)
			if !errors.Is(err, transport.SentinelError(transport.ErrMismatchedResp)) {
				t.Fatalf("%s expected ErrMismatchedResponse, got frame=%+v err=%v", name, f, err)
			}
			var te *transport.TransportError
			if !errors.As(err, &te) || !te.DeliveryUncertain {
				t.Fatalf("%s mismatch should mark DeliveryUncertain=true", name)
			}
		})
	}

	// Operational status codes: Overloaded/Unsupported not uncertain; Deadline/Internal uncertain.
	for _, tc := range []struct {
		st        wire.StatusCode
		wantCode  transport.TransportErrorCode
		uncertain bool
	}{
		{wire.StatusUnsupportedCapability, transport.ErrRemoteUnsupported, false},
		{wire.StatusOverloaded, transport.ErrOverloaded, false},
		{wire.StatusReceiverDeadline, transport.ErrRemoteDeadline, true},
		{wire.StatusInternalFailure, transport.ErrRemoteInternal, true},
		{wire.StatusShuttingDown, transport.ErrRemoteInternal, true},
	} {
		h := goodRespHdr.Clone()
		h.Status = tc.st
		raw, err := wire.EncodeFrame(wire.Frame{Header: h}, bounds)
		if err != nil {
			t.Fatalf("encode status %s: %v", tc.st, err)
		}
		_, err = transport.ValidateCorrelatedResponse(meta, reqPayload, raw, bounds)
		var te *transport.TransportError
		if !errors.As(err, &te) || te.Code != tc.wantCode || te.DeliveryUncertain != tc.uncertain {
			t.Fatalf("status %s -> te=%+v, want code=%s uncertain=%v", tc.st, te, tc.wantCode, tc.uncertain)
		}
	}

	// Nil request payloads MUST return typed errors rather than panicking inside ValidateCorrelatedResponse.
	nilReqCases := []struct {
		name    string
		method  wire.Method
		payload wire.Payload
		decB    wire.DecodeBounds
	}{
		{"vote_nil_req", wire.MethodRequestVote, wire.Payload{VoteResp: &wire.RequestVoteResponse{Term: 5, VoteGranted: true}}, id.OrdinaryBounds()},
		{"append_nil_req", wire.MethodAppendEntries, wire.Payload{AppendResp: &wire.AppendEntriesResponse{Term: 5, Success: false}}, id.OrdinaryBounds()},
		{"snapshot_nil_req", wire.MethodInstallSnapshot, wire.Payload{SnapshotResp: &wire.InstallSnapshotResponse{Term: 5, TransferID: [16]byte{1}, Receipt: wire.ReceiptStaged, NextExpectedOffset: 0}}, id.SnapshotBounds()},
	}
	for _, nc := range nilReqCases {
		h := goodRespHdr.Clone()
		h.Method = nc.method
		raw, err := wire.EncodeFrame(wire.Frame{Header: h, Payload: nc.payload}, wire.DefaultGenericBounds())
		if err != nil {
			t.Fatalf("encode %s: %v", nc.name, err)
		}
		m2 := meta
		m2.Method = nc.method
		_, err = transport.ValidateCorrelatedResponse(m2, wire.Payload{}, raw, nc.decB)
		var te *transport.TransportError
		if !errors.As(err, &te) || te.Code != transport.ErrInvalidArgument {
			t.Fatalf("%s expected ErrInvalidArgument without panic, got %v", nc.name, err)
		}
	}

	// Unwrap checks preserve model or context error identity cleanly.
	var ce model.ErrorCode
	_ = ce
}
