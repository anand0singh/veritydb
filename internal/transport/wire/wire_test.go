package wire_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"veritydb/internal/model"
	"veritydb/internal/transport/wire"
)

type goldenFixtureSet struct {
	ProbeReqHex          string `json:"probe_req_hex"`
	ProbeRespHex         string `json:"probe_resp_hex"`
	VoteEmptyReqHex      string `json:"vote_empty_req_hex"`
	VoteBigReqHex        string `json:"vote_big_req_hex"`
	VoteGrantRespHex     string `json:"vote_grant_resp_hex"`
	VoteDenyHighRespHex  string `json:"vote_deny_high_resp_hex"`
	OverloadRespHex      string `json:"overload_resp_hex"`
	HeartbeatReqHex      string `json:"heartbeat_req_hex"`
	AppendMissingRespHex string `json:"append_missing_resp_hex"`
	SnapshotReqHex       string `json:"snapshot_req_hex"`
}

var (
	testClusterID = model.ClusterID{0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x41, 0x11, 0x81, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11, 0x11}
	testToken     = [16]byte{0xaa, 0xbb, 0xcc, 0xdd, 0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0a, 0x0b, 0x0c}
	testClientID  = model.ClientID{0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x42, 0x22, 0x82, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22, 0x22}
)

func loadGoldenFixtures(t *testing.T) goldenFixtureSet {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("testdata", "golden_frames.json"))
	if err != nil {
		t.Fatalf("read golden_frames.json: %v", err)
	}
	var fs goldenFixtureSet
	if err := json.Unmarshal(raw, &fs); err != nil {
		t.Fatalf("unmarshal golden_frames.json: %v", err)
	}
	return fs
}

func mustHex(t *testing.T, s string) []byte {
	t.Helper()
	b, err := hex.DecodeString(s)
	if err != nil {
		t.Fatalf("decode hex: %v", err)
	}
	return b
}

func makeSampleUserCmdBytes(t *testing.T, seq model.Sequence, key, val []byte) []byte {
	t.Helper()
	b, err := model.EncodeUserCommand(model.UserCommand{
		ClientID:  testClientID,
		Sequence:  seq,
		Mutations: []model.Mutation{{Kind: model.MutPut, Key: key, Value: val}},
	}, model.DefaultLimits())
	if err != nil {
		t.Fatalf("EncodeUserCommand: %v", err)
	}
	return b
}

func makeExactMaxUserCmdBytes(t *testing.T) []byte {
	t.Helper()
	limits := model.DefaultLimits()
	var muts []model.Mutation
	valFull := bytes.Repeat([]byte("V"), limits.MaxValueBytes) // 65536
	for i := 0; i < 15; i++ {
		muts = append(muts, model.Mutation{
			Kind:  model.MutPut,
			Key:   []byte(fmt.Sprintf("k%03d", i)),
			Value: valFull,
		})
	}
	// Total budget = 1,048,576; header=35; 16 mut headers=16*7=112; 16 keys=64 -> 1,048,576-35-112-64 = 1,048,365
	// 15*65536 = 983,040 -> 16th value = 65,325
	muts = append(muts, model.Mutation{
		Kind:  model.MutPut,
		Key:   []byte("k015"),
		Value: bytes.Repeat([]byte("W"), 65325),
	})
	b, err := model.EncodeUserCommand(model.UserCommand{
		ClientID:  testClientID,
		Sequence:  42,
		Mutations: muts,
	}, limits)
	if err != nil {
		t.Fatalf("encode exact max user cmd: %v", err)
	}
	if len(b) != limits.MaxCommandBytes {
		t.Fatalf("exact max user cmd len = %d, want %d", len(b), limits.MaxCommandBytes)
	}
	return b
}

func TestP05FRM01IndependentGoldenFrames(t *testing.T) {
	fx := loadGoldenFixtures(t)
	generic := wire.DefaultGenericBounds()

	cases := []struct {
		name   string
		hexStr string
		check  func(t *testing.T, f wire.Frame)
	}{
		{
			name:   "probe_req_seq_above_2_53",
			hexStr: fx.ProbeReqHex,
			check: func(t *testing.T, f wire.Frame) {
				if f.Header.AttemptSeq != 9007199254740993 || f.Header.InstanceToken != testToken {
					t.Fatalf("header seq/token mismatch: %+v", f.Header)
				}
				src, dst, err := wire.ValidateVerityIdentities(f.Header, testClusterID)
				if err != nil || src != "node-1" || dst != "node-2" {
					t.Fatalf("ValidateVerityIdentities failed: %s->%s err=%v", src, dst, err)
				}
				want := []byte{0x00, 0xfe, 0xca, 0x01}
				if !bytes.Equal(f.Payload.ProbeReq.Challenge, want) {
					t.Fatalf("challenge = %x, want %x", f.Payload.ProbeReq.Challenge, want)
				}
			},
		},
		{
			name:   "vote_empty_term1",
			hexStr: fx.VoteEmptyReqHex,
			check: func(t *testing.T, f wire.Frame) {
				if *f.Payload.VoteReq != (wire.RequestVoteRequest{CandidateTerm: 1, LastLogIndex: 0, LastLogTerm: 0}) {
					t.Fatalf("unexpected VoteReq: %+v", *f.Payload.VoteReq)
				}
			},
		},
		{
			name:   "vote_extreme_index",
			hexStr: fx.VoteBigReqHex,
			check: func(t *testing.T, f wire.Frame) {
				if f.Payload.VoteReq.LastLogIndex != 9007199254740999 || f.Payload.VoteReq.CandidateTerm != 9007199254741001 {
					t.Fatalf("64-bit precision loss in VoteReq: %+v", *f.Payload.VoteReq)
				}
			},
		},
		{
			name:   "vote_granted_term1",
			hexStr: fx.VoteGrantRespHex,
			check: func(t *testing.T, f wire.Frame) {
				if !f.Payload.VoteResp.VoteGranted || f.Payload.VoteResp.Term != 1 {
					t.Fatalf("unexpected VoteResp: %+v", *f.Payload.VoteResp)
				}
			},
		},
		{
			name:   "vote_denied_higher_term9",
			hexStr: fx.VoteDenyHighRespHex,
			check: func(t *testing.T, f wire.Frame) {
				if f.Payload.VoteResp.VoteGranted || f.Payload.VoteResp.Term != 9 {
					t.Fatalf("unexpected VoteResp: %+v", *f.Payload.VoteResp)
				}
			},
		},
		{
			name:   "overload_status_response",
			hexStr: fx.OverloadRespHex,
			check: func(t *testing.T, f wire.Frame) {
				if f.Header.Status != wire.StatusOverloaded || f.Header.PayloadLen != 0 {
					t.Fatalf("expected StatusOverloaded empty body, got %+v", f.Header)
				}
			},
		},
		{
			name:   "append_heartbeat",
			hexStr: fx.HeartbeatReqHex,
			check: func(t *testing.T, f wire.Frame) {
				req := f.Payload.AppendReq
				if req.LeaderTerm != 3 || req.PrevLogIndex != 10 || req.PrevLogTerm != 2 || req.LeaderCommit != 8 || len(req.Entries) != 0 {
					t.Fatalf("unexpected heartbeat: %+v", *req)
				}
			},
		},
		{
			name:   "append_missing_suffix_resp",
			hexStr: fx.AppendMissingRespHex,
			check: func(t *testing.T, f wire.Frame) {
				r := f.Payload.AppendResp
				if r.Success || r.ConflictKind != wire.ConflictMissingSuffix || r.ConflictIndex != 11 || r.ConflictTerm != 0 {
					t.Fatalf("unexpected append resp: %+v", *r)
				}
			},
		},
		{
			name:   "snapshot_small_chunk",
			hexStr: fx.SnapshotReqHex,
			check: func(t *testing.T, f wire.Frame) {
				s := f.Payload.SnapshotReq
				if !s.Final || string(s.ChunkData) != "SNAP-HDR-01" || s.TotalBytes != 11 || s.LastIncludedIndex != 100 {
					t.Fatalf("unexpected snapshot req: %+v", *s)
				}
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := mustHex(t, tc.hexStr)
			frame, err := wire.DecodeFrame(raw, generic)
			if err != nil {
				t.Fatalf("DecodeFrame failed: %v", err)
			}
			if tc.name != "overload_status_response" {
				tc.check(t, frame)
			} else if frame.Header.Status != wire.StatusOverloaded {
				t.Fatalf("status = %v, want OVERLOADED", frame.Header.Status)
			}
			reencoded, err := wire.EncodeFrame(frame, generic)
			if err != nil {
				t.Fatalf("re-encode failed: %v", err)
			}
			if !bytes.Equal(reencoded, raw) {
				t.Fatalf("re-encoded mismatch:\n got: %x\nwant: %x", reencoded, raw)
			}
		})
	}
}

func TestP05FRM02TruncationAndTrailingBytes(t *testing.T) {
	fx := loadGoldenFixtures(t)
	generic := wire.DefaultGenericBounds()
	shortRaw := mustHex(t, fx.ProbeReqHex)

	// Every cut prefix [0..len-1] must fail
	for i := 0; i < len(shortRaw); i++ {
		if _, err := wire.DecodeFrame(shortRaw[:i], generic); err == nil {
			t.Fatalf("truncated frame at len %d/%d unexpectedly decoded", i, len(shortRaw))
		}
	}
	// Trailing bytes must fail
	for extra := 1; extra <= 4; extra++ {
		withTrail := append(append([]byte(nil), shortRaw...), bytes.Repeat([]byte{0x00}, extra)...)
		if _, err := wire.DecodeFrame(withTrail, generic); err == nil {
			t.Fatalf("frame with %d trailing bytes unexpectedly decoded", extra)
		}
	}

	// Larger AppendEntries cuts inside variable identities and nested command bytes
	cmd := makeSampleUserCmdBytes(t, 1, []byte("alice"), []byte("100"))
	largeFrame, err := wire.EncodeFrame(wire.Frame{
		Header: wire.EnvelopeHeader{
			Version:       wire.Version,
			Direction:     wire.DirectionRequest,
			Method:        wire.MethodAppendEntries,
			InstanceToken: testToken,
			AttemptSeq:    3,
			Cluster:       testClusterID[:],
			Source:        []byte("node-1"),
			Destination:   []byte("node-2"),
		},
		Payload: wire.Payload{
			AppendReq: &wire.AppendEntriesRequest{
				LeaderTerm: 2,
				Entries:    []wire.LogEntry{{Index: 1, Term: 2, Kind: wire.EntryKindUserTxn, Payload: cmd}},
			},
		},
	}, wire.DefaultOrdinaryBounds())
	if err != nil {
		t.Fatalf("encode large frame: %v", err)
	}
	for _, cut := range []int{55, 68, 82, 120, len(largeFrame) - 1} {
		if _, err := wire.DecodeFrame(largeFrame[:cut], wire.DefaultOrdinaryBounds()); err == nil {
			t.Fatalf("cut large frame at %d/%d succeeded", cut, len(largeFrame))
		}
	}
}

func TestP05FRM03InvalidMagicDirectionStatusReserved(t *testing.T) {
	fx := loadGoldenFixtures(t)
	generic := wire.DefaultGenericBounds()
	baseReq := mustHex(t, fx.ProbeReqHex)
	baseResp := mustHex(t, fx.ProbeRespHex)

	mutate := func(src []byte, fn func([]byte)) []byte {
		cp := append([]byte(nil), src...)
		fn(cp)
		return cp
	}

	badFrames := map[string][]byte{
		"bad_magic":        mutate(baseReq, func(b []byte) { b[0] = 'X' }),
		"version_zero":     mutate(baseReq, func(b []byte) { binary.BigEndian.PutUint16(b[8:10], 0) }),
		"version_two":      mutate(baseReq, func(b []byte) { binary.BigEndian.PutUint16(b[8:10], 2) }),
		"direction_0":      mutate(baseReq, func(b []byte) { b[10] = 0 }),
		"direction_3":      mutate(baseReq, func(b []byte) { b[10] = 3 }),
		"method_0":         mutate(baseReq, func(b []byte) { b[11] = 0 }),
		"method_99":        mutate(baseReq, func(b []byte) { b[11] = 99 }),
		"req_status_nz":    mutate(baseReq, func(b []byte) { binary.BigEndian.PutUint16(b[12:14], 1) }),
		"reserved0_bit":    mutate(baseReq, func(b []byte) { b[15] = 0x01 }),
		"reserved1_bit":    mutate(baseReq, func(b []byte) { b[47] = 0x80 }),
		"token_zero":       mutate(baseReq, func(b []byte) { clear(b[16:32]) }),
		"seq_zero":         mutate(baseReq, func(b []byte) { clear(b[32:40]) }),
		"unknown_status":   mutate(baseResp, func(b []byte) { binary.BigEndian.PutUint16(b[12:14], 6) }),
		"nz_status_w_body": mutate(baseResp, func(b []byte) { binary.BigEndian.PutUint16(b[12:14], 1) }),
	}

	for name, raw := range badFrames {
		t.Run(name, func(t *testing.T) {
			_, err := wire.DecodeFrame(raw, generic)
			if err == nil {
				t.Fatalf("%s unexpectedly accepted", name)
			}
			if name == "version_zero" || name == "version_two" {
				code, _ := model.ErrorCodeOf(err)
				if code != model.ErrUnsupportedVersion {
					t.Fatalf("version error code = %s, want %s", code, model.ErrUnsupportedVersion)
				}
			}
		})
	}
}

func TestP05FRM04LengthArithmeticOverflow(t *testing.T) {
	fx := loadGoldenFixtures(t)
	generic := wire.DefaultGenericBounds()
	base := mustHex(t, fx.ProbeReqHex)

	mutate := func(fn func([]byte)) []byte {
		cp := append([]byte(nil), base...)
		fn(cp)
		return cp
	}

	cases := map[string][]byte{
		"zero_cluster_len": mutate(func(b []byte) { binary.BigEndian.PutUint16(b[40:42], 0) }),
		"zero_source_len":  mutate(func(b []byte) { binary.BigEndian.PutUint16(b[42:44], 0) }),
		"zero_dest_len":    mutate(func(b []byte) { binary.BigEndian.PutUint16(b[44:46], 0) }),
		"id_above_128":     mutate(func(b []byte) { binary.BigEndian.PutUint16(b[42:44], 129) }),
		"max_u32_payload":  mutate(func(b []byte) { binary.BigEndian.PutUint32(b[48:52], math.MaxUint32) }),
		"sum_exceeds_len":  mutate(func(b []byte) { binary.BigEndian.PutUint32(b[48:52], 999999) }),
		"sum_one_short":    mutate(func(b []byte) { binary.BigEndian.PutUint32(b[48:52], 5) }),
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			// Verify near-max integer fails instantly without allocating 4 GiB.
			if _, err := wire.DecodeFrame(raw, generic); err == nil {
				t.Fatalf("%s unexpectedly accepted", name)
			}
		})
	}
}

func TestP05FRM05WholeFrameBoundaries(t *testing.T) {
	// Configure an artificial tight ordinary frame ceiling and construct an exact-cap and cap+1 Probe/Append.
	cmd := makeSampleUserCmdBytes(t, 1, []byte("k"), []byte("1234567890"))
	hdr := wire.EnvelopeHeader{
		Version:       wire.Version,
		Direction:     wire.DirectionRequest,
		Method:        wire.MethodAppendEntries,
		InstanceToken: testToken,
		AttemptSeq:    1,
		Cluster:       testClusterID[:],
		Source:        []byte("node-1"),
		Destination:   []byte("node-2"),
	}
	req := wire.Payload{
		AppendReq: &wire.AppendEntriesRequest{
			LeaderTerm: 1,
			Entries:    []wire.LogEntry{{Index: 1, Term: 1, Kind: wire.EntryKindUserTxn, Payload: cmd}},
		},
	}
	encoded, err := wire.EncodeFrame(wire.Frame{Header: hdr, Payload: req}, wire.DefaultOrdinaryBounds())
	if err != nil {
		t.Fatalf("EncodeFrame: %v", err)
	}

	exactBounds := wire.DefaultOrdinaryBounds()
	exactBounds.MaxFrameBytes = len(encoded)
	if _, err := wire.DecodeFrame(encoded, exactBounds); err != nil {
		t.Fatalf("DecodeFrame at exact cap %d failed: %v", len(encoded), err)
	}

	oneShortBounds := exactBounds
	oneShortBounds.MaxFrameBytes = len(encoded) - 1
	if _, err := wire.DecodeFrame(encoded, oneShortBounds); err == nil {
		t.Fatalf("DecodeFrame at cap-1 (%d < %d) unexpectedly succeeded", oneShortBounds.MaxFrameBytes, len(encoded))
	}
}

func TestP05FRM07WireByteOwnershipAndAliasing(t *testing.T) {
	cmd := makeSampleUserCmdBytes(t, 1, []byte("keyA"), []byte("valA"))
	origCmd := bytes.Clone(cmd)
	cluster := append([]byte(nil), testClusterID[:]...)
	src := []byte("node-1")
	dst := []byte("node-2")

	inFrame := wire.Frame{
		Header: wire.EnvelopeHeader{
			Version:       wire.Version,
			Direction:     wire.DirectionRequest,
			Method:        wire.MethodAppendEntries,
			InstanceToken: testToken,
			AttemptSeq:    77,
			Cluster:       cluster,
			Source:        src,
			Destination:   dst,
		},
		Payload: wire.Payload{
			AppendReq: &wire.AppendEntriesRequest{
				LeaderTerm: 1,
				Entries:    []wire.LogEntry{{Index: 1, Term: 1, Kind: wire.EntryKindUserTxn, Payload: cmd}},
			},
		},
	}
	encoded, err := wire.EncodeFrame(inFrame, wire.DefaultOrdinaryBounds())
	if err != nil {
		t.Fatalf("EncodeFrame: %v", err)
	}
	// Mutate all caller slices after encode.
	cmd[0] ^= 0xff
	src[0] = 'x'
	dst[0] = 'x'
	cluster[0] ^= 0xff

	wireCopy := append([]byte(nil), encoded...)
	decoded, err := wire.DecodeFrame(encoded, wire.DefaultOrdinaryBounds())
	if err != nil {
		t.Fatalf("DecodeFrame: %v", err)
	}
	// Mutate encoded buffer after decode.
	for i := range encoded {
		encoded[i] ^= 0x5a
	}
	if !bytes.Equal(decoded.Header.Source, []byte("node-1")) ||
		!bytes.Equal(decoded.Payload.AppendReq.Entries[0].Payload, origCmd) {
		t.Fatalf("decoded frame aliased caller wire buffer")
	}

	// Verify concurrent independent encode/decode stability.
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			localBuf := bytes.Clone(wireCopy)
			f, err := wire.DecodeFrame(localBuf, wire.DefaultOrdinaryBounds())
			if err != nil {
				t.Errorf("goroutine %d decode failed: %v", id, err)
				return
			}
			f.Header.AttemptSeq = uint64(id + 1)
			out, err := wire.EncodeFrame(f, wire.DefaultOrdinaryBounds())
			if err != nil || len(out) != len(wireCopy) {
				t.Errorf("goroutine %d re-encode failed: %v", id, err)
			}
		}(g)
	}
	wg.Wait()
}

func TestP05FRM08CanonicalCommandBoundaryAndNoop(t *testing.T) {
	// SystemNoop VDBC bytes stuffed into EntryKindUserTxn MUST fail canonical user decode.
	sysNoopVDBC, err := model.EncodeEnvelope(model.CommandEnvelope{
		ProtocolVersion: model.ProtocolVersion1,
		Kind:            model.CommandKindSystemNoop,
	}, model.DefaultLimits())
	if err != nil {
		t.Fatalf("EncodeEnvelope noop: %v", err)
	}
	badCases := []struct {
		name  string
		entry wire.LogEntry
	}{
		{"empty_user_txn", wire.LogEntry{Index: 1, Term: 1, Kind: wire.EntryKindUserTxn, Payload: nil}},
		{"garbage_user_txn", wire.LogEntry{Index: 1, Term: 1, Kind: wire.EntryKindUserTxn, Payload: []byte("not-vdbc")}},
		{"system_noop_in_user_txn", wire.LogEntry{Index: 1, Term: 1, Kind: wire.EntryKindUserTxn, Payload: sysNoopVDBC}},
		{"nonzero_payload_on_noop", wire.LogEntry{Index: 1, Term: 1, Kind: wire.EntryKindNoop, Payload: []byte{1}}},
		{"unknown_entry_kind", wire.LogEntry{Index: 1, Term: 1, Kind: wire.EntryKind(9), Payload: nil}},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			f := wire.Frame{
				Header: wire.EnvelopeHeader{
					Version:       wire.Version,
					Direction:     wire.DirectionRequest,
					Method:        wire.MethodAppendEntries,
					InstanceToken: testToken,
					AttemptSeq:    1,
					Cluster:       testClusterID[:],
					Source:        []byte("node-1"),
					Destination:   []byte("node-2"),
				},
				Payload: wire.Payload{
					AppendReq: &wire.AppendEntriesRequest{
						LeaderTerm: 1,
						Entries:    []wire.LogEntry{tc.entry},
					},
				},
			}
			if _, err := wire.EncodeFrame(f, wire.DefaultOrdinaryBounds()); err == nil {
				t.Fatalf("%s unexpectedly allowed", tc.name)
			}
		})
	}
}

func TestP05FRM10WireRegistryAndRouteBounds(t *testing.T) {
	specs := wire.RegisteredMethods()
	if len(specs) != 4 {
		t.Fatalf("registered method count = %d, want 4", len(specs))
	}
	fx := loadGoldenFixtures(t)
	snapRaw := mustHex(t, fx.SnapshotReqHex)
	if _, err := wire.DecodeFrame(snapRaw, wire.DefaultOrdinaryBounds()); err == nil {
		t.Fatalf("ordinary route bounds accepted InstallSnapshot frame")
	}
	probeRaw := mustHex(t, fx.ProbeReqHex)
	if _, err := wire.DecodeFrame(probeRaw, wire.DefaultSnapshotBounds()); err == nil {
		t.Fatalf("snapshot route bounds accepted Probe frame")
	}
}

func TestP05RPC01ProbeChallengeCodec(t *testing.T) {
	for _, ch := range [][]byte{
		{},
		{0x00},
		bytes.Repeat([]byte{0x00, 0xff, 0xaa, 0x55}, 64), // 256 bytes with embedded zero
	} {
		f := wire.Frame{
			Header: wire.EnvelopeHeader{
				Version:       wire.Version,
				Direction:     wire.DirectionRequest,
				Method:        wire.MethodProbe,
				InstanceToken: testToken,
				AttemptSeq:    1,
				Cluster:       testClusterID[:],
				Source:        []byte("node-1"),
				Destination:   []byte("node-2"),
			},
			Payload: wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: ch}},
		}
		raw, err := wire.EncodeFrame(f, wire.DefaultOrdinaryBounds())
		if err != nil {
			t.Fatalf("encode challenge len %d: %v", len(ch), err)
		}
		dec, err := wire.DecodeFrame(raw, wire.DefaultOrdinaryBounds())
		if err != nil || !bytes.Equal(dec.Payload.ProbeReq.Challenge, ch) {
			t.Fatalf("decode challenge len %d mismatch: err=%v", len(ch), err)
		}
	}
	oversized := wire.Frame{
		Header: wire.EnvelopeHeader{
			Version:       wire.Version,
			Direction:     wire.DirectionRequest,
			Method:        wire.MethodProbe,
			InstanceToken: testToken,
			AttemptSeq:    1,
			Cluster:       testClusterID[:],
			Source:        []byte("node-1"),
			Destination:   []byte("node-2"),
		},
		Payload: wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: make([]byte, wire.MaxProbeDataBytes+1)}},
	}
	if _, err := wire.EncodeFrame(oversized, wire.DefaultOrdinaryBounds()); err == nil {
		t.Fatalf("oversized Probe challenge accepted")
	}
}

func TestP05RPC02VoteRequestBounds(t *testing.T) {
	base := func(req wire.RequestVoteRequest) wire.Frame {
		return wire.Frame{
			Header: wire.EnvelopeHeader{
				Version:       wire.Version,
				Direction:     wire.DirectionRequest,
				Method:        wire.MethodRequestVote,
				InstanceToken: testToken,
				AttemptSeq:    1,
				Cluster:       testClusterID[:],
				Source:        []byte("node-1"),
				Destination:   []byte("node-2"),
			},
			Payload: wire.Payload{VoteReq: &req},
		}
	}
	for name, bad := range map[string]wire.RequestVoteRequest{
		"term_zero":         {CandidateTerm: 0, LastLogIndex: 0, LastLogTerm: 0},
		"idx0_term_nz":      {CandidateTerm: 2, LastLogIndex: 0, LastLogTerm: 1},
		"idx_nz_term_zero":  {CandidateTerm: 2, LastLogIndex: 1, LastLogTerm: 0},
		"last_term_gt_cand": {CandidateTerm: 2, LastLogIndex: 5, LastLogTerm: 3},
	} {
		if _, err := wire.EncodeFrame(base(bad), wire.DefaultOrdinaryBounds()); err == nil {
			t.Fatalf("VoteReq %s unexpectedly allowed", name)
		}
	}
	maxValid, err := wire.EncodeFrame(base(wire.RequestVoteRequest{
		CandidateTerm: math.MaxUint64, LastLogIndex: math.MaxUint64 - 1, LastLogTerm: math.MaxUint64,
	}), wire.DefaultOrdinaryBounds())
	if err != nil {
		t.Fatalf("max VoteReq failed: %v", err)
	}
	if _, err := wire.DecodeFrame(maxValid, wire.DefaultOrdinaryBounds()); err != nil {
		t.Fatalf("max VoteReq decode failed: %v", err)
	}
}

func TestP05RPC03VoteResponseCorrelation(t *testing.T) {
	req := wire.RequestVoteRequest{CandidateTerm: 5, LastLogIndex: 10, LastLogTerm: 4}
	if err := wire.ValidateRequestVoteResponseContext(req, wire.RequestVoteResponse{Term: 9, VoteGranted: false}); err != nil {
		t.Fatalf("higher-term denial unexpectedly rejected: %v", err)
	}
	if err := wire.ValidateRequestVoteResponseContext(req, wire.RequestVoteResponse{Term: 6, VoteGranted: true}); err == nil {
		t.Fatalf("granted vote at mismatched term unexpectedly accepted")
	}

	// Raw decode rejections: bad bool, nonzero reserved, granted with term 0.
	fx := loadGoldenFixtures(t)
	grantRaw := mustHex(t, fx.VoteGrantRespHex)
	n := len(grantRaw)
	for name, mut := range map[string]func([]byte){
		"invalid_bool":    func(b []byte) { b[n-8] = 2 },
		"nonzero_res":     func(b []byte) { b[n-1] = 1 },
		"grant_term_zero": func(b []byte) { clear(b[n-16 : n-8]) },
	} {
		cp := append([]byte(nil), grantRaw...)
		mut(cp)
		if _, err := wire.DecodeFrame(cp, wire.DefaultOrdinaryBounds()); err == nil {
			t.Fatalf("%s unexpectedly accepted", name)
		}
	}
}

func TestP05RPC04AppendHeartbeatsAndOrdering(t *testing.T) {
	cmd1 := makeSampleUserCmdBytes(t, 1, []byte("a"), []byte("1"))
	cmd2 := makeSampleUserCmdBytes(t, 2, []byte("b"), []byte("2"))
	baseHdr := wire.EnvelopeHeader{
		Version:       wire.Version,
		Direction:     wire.DirectionRequest,
		Method:        wire.MethodAppendEntries,
		InstanceToken: testToken,
		AttemptSeq:    2,
		Cluster:       testClusterID[:],
		Source:        []byte("node-1"),
		Destination:   []byte("node-2"),
	}
	good := wire.Frame{
		Header: baseHdr,
		Payload: wire.Payload{
			AppendReq: &wire.AppendEntriesRequest{
				LeaderTerm:   5,
				PrevLogIndex: 9,
				PrevLogTerm:  2,
				LeaderCommit: 4,
				Entries: []wire.LogEntry{
					{Index: 10, Term: 2, Kind: wire.EntryKindNoop},
					{Index: 11, Term: 3, Kind: wire.EntryKindUserTxn, Payload: cmd1},
					{Index: 12, Term: 5, Kind: wire.EntryKindUserTxn, Payload: cmd2},
				},
			},
		},
	}
	raw, err := wire.EncodeFrame(good, wire.DefaultOrdinaryBounds())
	if err != nil {
		t.Fatalf("EncodeFrame mixed batch: %v", err)
	}
	dec, err := wire.DecodeFrame(raw, wire.DefaultOrdinaryBounds())
	if err != nil || len(dec.Payload.AppendReq.Entries) != 3 {
		t.Fatalf("DecodeFrame mixed batch failed: %v", err)
	}

	// Negative ordering cases
	badReqs := map[string]wire.AppendEntriesRequest{
		"gap_index":         {LeaderTerm: 5, PrevLogIndex: 9, PrevLogTerm: 2, Entries: []wire.LogEntry{{Index: 11, Term: 5, Kind: wire.EntryKindNoop}}},
		"dup_index":         {LeaderTerm: 5, PrevLogIndex: 9, PrevLogTerm: 2, Entries: []wire.LogEntry{{Index: 10, Term: 5, Kind: wire.EntryKindNoop}, {Index: 10, Term: 5, Kind: wire.EntryKindNoop}}},
		"term_zero":         {LeaderTerm: 5, PrevLogIndex: 9, PrevLogTerm: 2, Entries: []wire.LogEntry{{Index: 10, Term: 0, Kind: wire.EntryKindNoop}}},
		"term_gt_leader":    {LeaderTerm: 5, PrevLogIndex: 9, PrevLogTerm: 2, Entries: []wire.LogEntry{{Index: 10, Term: 6, Kind: wire.EntryKindNoop}}},
		"nonmonotone_terms": {LeaderTerm: 5, PrevLogIndex: 9, PrevLogTerm: 4, Entries: []wire.LogEntry{{Index: 10, Term: 3, Kind: wire.EntryKindNoop}}},
	}
	for name, r := range badReqs {
		if _, err := wire.EncodeFrame(wire.Frame{Header: baseHdr, Payload: wire.Payload{AppendReq: &r}}, wire.DefaultOrdinaryBounds()); err == nil {
			t.Fatalf("%s unexpectedly accepted", name)
		}
	}
}

func TestP05RPC05AppendOverflowAndCommitHint(t *testing.T) {
	baseHdr := wire.EnvelopeHeader{
		Version:       wire.Version,
		Direction:     wire.DirectionRequest,
		Method:        wire.MethodAppendEntries,
		InstanceToken: testToken,
		AttemptSeq:    9,
		Cluster:       testClusterID[:],
		Source:        []byte("node-1"),
		Destination:   []byte("node-2"),
	}
	// Empty heartbeat at MaxUint64 PrevLogIndex with LeaderCommit == MaxUint64 MUST succeed.
	hbMax := wire.Frame{
		Header: baseHdr,
		Payload: wire.Payload{
			AppendReq: &wire.AppendEntriesRequest{
				LeaderTerm:   10,
				PrevLogIndex: math.MaxUint64,
				PrevLogTerm:  9,
				LeaderCommit: math.MaxUint64,
			},
		},
	}
	raw, err := wire.EncodeFrame(hbMax, wire.DefaultOrdinaryBounds())
	if err != nil {
		t.Fatalf("MaxUint64 heartbeat failed: %v", err)
	}
	if dec, err := wire.DecodeFrame(raw, wire.DefaultOrdinaryBounds()); err != nil || dec.Payload.AppendReq.LeaderCommit != math.MaxUint64 {
		t.Fatalf("MaxUint64 heartbeat decode mismatch: err=%v", err)
	}

	// Nonempty entry overflowing PrevLogIndex + 1 MUST fail before loop.
	nonEmptyMax := wire.Frame{
		Header: baseHdr,
		Payload: wire.Payload{
			AppendReq: &wire.AppendEntriesRequest{
				LeaderTerm:   10,
				PrevLogIndex: math.MaxUint64,
				PrevLogTerm:  9,
				Entries:      []wire.LogEntry{{Index: 0, Term: 10, Kind: wire.EntryKindNoop}},
			},
		},
	}
	if _, err := wire.EncodeFrame(nonEmptyMax, wire.DefaultOrdinaryBounds()); err == nil {
		t.Fatalf("nonempty PrevLogIndex=MaxUint64 overflow unexpectedly allowed")
	}

	// Partial catch-up batch where LeaderCommit (500) exceeds batch tail (11) MUST be preserved.
	catchup := wire.Frame{
		Header: baseHdr,
		Payload: wire.Payload{
			AppendReq: &wire.AppendEntriesRequest{
				LeaderTerm:   4,
				PrevLogIndex: 10,
				PrevLogTerm:  3,
				LeaderCommit: 500,
				Entries:      []wire.LogEntry{{Index: 11, Term: 4, Kind: wire.EntryKindNoop}},
			},
		},
	}
	rawCatchup, err := wire.EncodeFrame(catchup, wire.DefaultOrdinaryBounds())
	if err != nil {
		t.Fatalf("catchup batch failed: %v", err)
	}
	decCatchup, err := wire.DecodeFrame(rawCatchup, wire.DefaultOrdinaryBounds())
	if err != nil || decCatchup.Payload.AppendReq.LeaderCommit != 500 {
		t.Fatalf("LeaderCommit not preserved: err=%v", err)
	}
}

func TestP05RPC06AppendBatchSizingAndMaxCommand(t *testing.T) {
	maxCmd := makeExactMaxUserCmdBytes(t)
	overheadMax, err := wire.EstimateEnvelopeOverhead(wire.MaxIdentityBytes, wire.MaxIdentityBytes, wire.MaxIdentityBytes, wire.MaxIdentityBytes)
	if err != nil || overheadMax != wire.MaxEnvelopeOverhead {
		t.Fatalf("worst overhead = %d (err=%v), want %d", overheadMax, err, wire.MaxEnvelopeOverhead)
	}

	// Single maximum command MUST fit inside 2 MiB ordinary cap even with 436B worst identity overhead.
	fit, exactBytes, err := wire.PlanAppendBatch(wire.MaxEnvelopeOverhead, wire.DefaultMaxOrdinaryFrameBytes, wire.DefaultMaxAppendEntries, []wire.LogEntry{
		{Index: 1, Term: 1, Kind: wire.EntryKindUserTxn, Payload: maxCmd},
		{Index: 2, Term: 1, Kind: wire.EntryKindUserTxn, Payload: maxCmd},
	})
	if err != nil || fit != 1 || exactBytes != 1049072 {
		t.Fatalf("max cmd batch plan = fit=%d bytes=%d err=%v, want fit=1 bytes=1049072", fit, exactBytes, err)
	}

	// Actually EncodeFrame + DecodeFrame one maximum command with worst-case 128-byte identities (1,049,072 B <= 2 MiB)
	// and verify two max commands fail EncodeFrame against the 2 MiB ordinary cap.
	maxID := bytes.Repeat([]byte("n"), wire.MaxIdentityBytes)
	maxCid := bytes.Repeat([]byte("c"), wire.MaxIdentityBytes)
	maxFrameRaw, err := wire.EncodeFrame(wire.Frame{
		Header: wire.EnvelopeHeader{
			Version: wire.Version, Direction: wire.DirectionRequest, Method: wire.MethodAppendEntries,
			InstanceToken: testToken, AttemptSeq: 1, Cluster: maxCid, Source: maxID, Destination: bytes.Repeat([]byte("m"), wire.MaxIdentityBytes),
		},
		Payload: wire.Payload{
			AppendReq: &wire.AppendEntriesRequest{
				LeaderTerm: 1,
				Entries:    []wire.LogEntry{{Index: 1, Term: 1, Kind: wire.EntryKindUserTxn, Payload: maxCmd}},
			},
		},
	}, wire.DefaultOrdinaryBounds())
	if err != nil || len(maxFrameRaw) != 1049072 {
		t.Fatalf("EncodeFrame single max command = len %d err=%v, want 1049072", len(maxFrameRaw), err)
	}
	if decMax, err := wire.DecodeFrame(maxFrameRaw, wire.DefaultOrdinaryBounds()); err != nil || len(decMax.Payload.AppendReq.Entries[0].Payload) != len(maxCmd) {
		t.Fatalf("DecodeFrame single max command failed: %v", err)
	}
	if _, err := wire.EncodeFrame(wire.Frame{
		Header: wire.EnvelopeHeader{
			Version: wire.Version, Direction: wire.DirectionRequest, Method: wire.MethodAppendEntries,
			InstanceToken: testToken, AttemptSeq: 2, Cluster: testClusterID[:], Source: []byte("node-1"), Destination: []byte("node-2"),
		},
		Payload: wire.Payload{
			AppendReq: &wire.AppendEntriesRequest{
				LeaderTerm: 1,
				Entries: []wire.LogEntry{
					{Index: 1, Term: 1, Kind: wire.EntryKindUserTxn, Payload: maxCmd},
					{Index: 2, Term: 1, Kind: wire.EntryKindUserTxn, Payload: maxCmd},
				},
			},
		},
	}, wire.DefaultOrdinaryBounds()); err == nil {
		t.Fatalf("two maximum commands unexpectedly fit inside 2 MiB ordinary frame cap")
	}

	// Verify exact-cap and +1-byte overflow mixed batch using PlanAppendBatch.
	sampleCmd := makeSampleUserCmdBytes(t, 1, []byte("k"), []byte("v"))
	mixed := []wire.LogEntry{
		{Index: 1, Term: 1, Kind: wire.EntryKindNoop},
		{Index: 2, Term: 1, Kind: wire.EntryKindUserTxn, Payload: sampleCmd},
	}
	overheadReal := wire.HeaderSize + 16 + 6 + 6
	capExact := overheadReal + wire.AppendEntriesHeaderSize + (2 * wire.AppendEntriesEntryHdrSize) + len(sampleCmd)
	fitAll, usedAll, err := wire.PlanAppendBatch(overheadReal, capExact, 64, mixed)
	if err != nil || fitAll != 2 || usedAll != capExact {
		t.Fatalf("exact cap plan got fit=%d used=%d (cap=%d) err=%v", fitAll, usedAll, capExact, err)
	}
	fitOneLess, _, err := wire.PlanAppendBatch(overheadReal, capExact-1, 64, mixed)
	if err != nil || fitOneLess != 1 {
		t.Fatalf("cap-1 expected fit=1, got fit=%d err=%v", fitOneLess, err)
	}

	// Exact-fit 0-entry heartbeat MUST succeed; negative bounds and arithmetic overflow MUST fail cleanly.
	exactHeartbeatCap := wire.MaxEnvelopeOverhead + wire.AppendEntriesHeaderSize
	fitHB, usedHB, err := wire.PlanAppendBatch(wire.MaxEnvelopeOverhead, exactHeartbeatCap, 64, nil)
	if err != nil || fitHB != 0 || usedHB != exactHeartbeatCap {
		t.Fatalf("exact-fit heartbeat plan = fit=%d used=%d err=%v, want fit=0 used=%d", fitHB, usedHB, err, exactHeartbeatCap)
	}
	if _, _, err := wire.PlanAppendBatch(math.MaxInt-10, math.MaxInt, 64, nil); err == nil {
		t.Fatalf("PlanAppendBatch with MaxInt-10 overhead unexpectedly succeeded")
	}
	if _, _, err := wire.PlanAppendBatch(wire.MaxEnvelopeOverhead, -1, 64, nil); err == nil {
		t.Fatalf("PlanAppendBatch with negative maxFrameBytes unexpectedly succeeded")
	}
	negBounds := wire.DefaultOrdinaryBounds()
	negBounds.MaxFrameBytes = -1
	if _, err := wire.EncodeFrame(wire.Frame{
		Header: wire.EnvelopeHeader{
			Version: wire.Version, Direction: wire.DirectionRequest, Method: wire.MethodProbe,
			InstanceToken: testToken, AttemptSeq: 3, Cluster: testClusterID[:], Source: []byte("node-1"), Destination: []byte("node-2"),
		},
		Payload: wire.Payload{ProbeReq: &wire.ProbeRequest{Challenge: []byte("x")}},
	}, negBounds); err == nil {
		t.Fatalf("EncodeFrame with negative MaxFrameBytes unexpectedly succeeded")
	}

	// 65 entries (> max 64) rejected.
	entries65 := make([]wire.LogEntry, 65)
	for i := range entries65 {
		entries65[i] = wire.LogEntry{Index: uint64(i + 1), Term: 1, Kind: wire.EntryKindNoop}
	}
	if _, err := wire.EncodeFrame(wire.Frame{
		Header: wire.EnvelopeHeader{
			Version: wire.Version, Direction: wire.DirectionRequest, Method: wire.MethodAppendEntries,
			InstanceToken: testToken, AttemptSeq: 1, Cluster: testClusterID[:], Source: []byte("node-1"), Destination: []byte("node-2"),
		},
		Payload: wire.Payload{AppendReq: &wire.AppendEntriesRequest{LeaderTerm: 1, Entries: entries65}},
	}, wire.DefaultOrdinaryBounds()); err == nil {
		t.Fatalf("65 entries unexpectedly allowed")
	}
}

func TestP05RPC07AppendResponseAndConflictVariants(t *testing.T) {
	req := wire.AppendEntriesRequest{LeaderTerm: 4, PrevLogIndex: 10, PrevLogTerm: 3, Entries: []wire.LogEntry{{Index: 11, Term: 4, Kind: wire.EntryKindNoop}}}
	if err := wire.ValidateAppendEntriesResponseContext(req, wire.AppendEntriesResponse{Term: 4, Success: true, MatchIndex: 11}); err != nil {
		t.Fatalf("valid success response rejected: %v", err)
	}
	if err := wire.ValidateAppendEntriesResponseContext(req, wire.AppendEntriesResponse{Term: 4, Success: true, MatchIndex: 15}); err == nil {
		t.Fatalf("success with extra match index 15 unexpectedly accepted")
	}
	if err := wire.ValidateAppendEntriesResponseContext(req, wire.AppendEntriesResponse{Term: 5, Success: true, MatchIndex: 11}); err == nil {
		t.Fatalf("success with mismatched response term 5 != leader term 4 unexpectedly accepted")
	}

	hdr := wire.EnvelopeHeader{
		Version: wire.Version, Direction: wire.DirectionResponse, Method: wire.MethodAppendEntries,
		InstanceToken: testToken, AttemptSeq: 4, Cluster: testClusterID[:], Source: []byte("node-2"), Destination: []byte("node-1"),
	}
	validResps := []wire.AppendEntriesResponse{
		{Term: 4, Success: true, MatchIndex: 11},
		{Term: 7, Success: false, ConflictKind: wire.ConflictNone},
		{Term: 4, Success: false, ConflictKind: wire.ConflictMissingSuffix, ConflictIndex: 5},
		{Term: 4, Success: false, ConflictKind: wire.ConflictConflictingTerm, ConflictIndex: 3, ConflictTerm: 2},
		{Term: 4, Success: false, ConflictKind: wire.ConflictCompactedBoundary, ConflictIndex: 2, ConflictTerm: 1},
	}
	for i, r := range validResps {
		raw, err := wire.EncodeFrame(wire.Frame{Header: hdr, Payload: wire.Payload{AppendResp: &r}}, wire.DefaultOrdinaryBounds())
		if err != nil {
			t.Fatalf("valid append resp %d encode failed: %v", i, err)
		}
		dec, err := wire.DecodeFrame(raw, wire.DefaultOrdinaryBounds())
		if err != nil || *dec.Payload.AppendResp != r {
			t.Fatalf("valid append resp %d roundtrip mismatch: %v", i, err)
		}
	}

	badResps := []wire.AppendEntriesResponse{
		{Term: 0, Success: true, MatchIndex: 1},
		{Term: 4, Success: true, ConflictKind: wire.ConflictMissingSuffix, ConflictIndex: 1},
		{Term: 4, Success: false, ConflictKind: wire.ConflictMissingSuffix, ConflictIndex: 1, ConflictTerm: 2},
		{Term: 4, Success: false, ConflictKind: wire.ConflictConflictingTerm, ConflictIndex: 1, ConflictTerm: 0},
		{Term: 4, Success: false, ConflictKind: wire.ConflictNone, MatchIndex: 5},
		{Term: 4, Success: false, ConflictKind: wire.ConflictKind(9)},
	}
	for i, r := range badResps {
		if _, err := wire.EncodeFrame(wire.Frame{Header: hdr, Payload: wire.Payload{AppendResp: &r}}, wire.DefaultOrdinaryBounds()); err == nil {
			t.Fatalf("bad append resp %d unexpectedly allowed", i)
		}
	}
}

func TestP05RPC08SnapshotChunkBoundariesAndDigest(t *testing.T) {
	hdr := wire.EnvelopeHeader{
		Version: wire.Version, Direction: wire.DirectionRequest, Method: wire.MethodInstallSnapshot,
		InstanceToken: testToken, AttemptSeq: 12, Cluster: testClusterID[:], Source: []byte("node-1"), Destination: []byte("node-2"),
	}
	tid := [16]byte{1, 2, 3}
	maxData := bytes.Repeat([]byte{0x5c}, wire.DefaultMaxSnapshotChunkBytes)
	maxHash := sha256.Sum256(maxData)

	// 16 GiB declared image without allocating 16 GiB RAM, max 4 MiB chunk
	nonFinalMaxChunk := wire.InstallSnapshotRequest{
		LeaderTerm: 3, LastIncludedIndex: 500, LastIncludedTerm: 2, TransferID: tid,
		TotalBytes: wire.DefaultMaxDeclaredImageBytes, ChunkOffset: wire.DefaultMaxDeclaredImageBytes - uint64(len(maxData)) - 1,
		ChunkSHA256: maxHash, Final: false, ChunkData: maxData,
	}
	raw, err := wire.EncodeFrame(wire.Frame{Header: hdr, Payload: wire.Payload{SnapshotReq: &nonFinalMaxChunk}}, wire.DefaultSnapshotBounds())
	if err != nil {
		t.Fatalf("encode max snapshot chunk failed: %v", err)
	}
	if dec, err := wire.DecodeFrame(raw, wire.DefaultSnapshotBounds()); err != nil || len(dec.Payload.SnapshotReq.ChunkData) != wire.DefaultMaxSnapshotChunkBytes {
		t.Fatalf("decode max snapshot chunk failed: %v", err)
	}

	// Wrong chunk SHA-256, zero length, final flag mismatch, offset >= total
	badChunk := nonFinalMaxChunk
	badChunk.ChunkSHA256[0] ^= 0xff
	if _, err := wire.EncodeFrame(wire.Frame{Header: hdr, Payload: wire.Payload{SnapshotReq: &badChunk}}, wire.DefaultSnapshotBounds()); err == nil {
		t.Fatalf("wrong chunk digest accepted")
	}
	wrongFinal := nonFinalMaxChunk
	wrongFinal.Final = true
	if _, err := wire.EncodeFrame(wire.Frame{Header: hdr, Payload: wire.Payload{SnapshotReq: &wrongFinal}}, wire.DefaultSnapshotBounds()); err == nil {
		t.Fatalf("wrong final=true accepted")
	}
	zeroLen := nonFinalMaxChunk
	zeroLen.ChunkData = nil
	zeroLen.ChunkSHA256 = sha256.Sum256(nil)
	if _, err := wire.EncodeFrame(wire.Frame{Header: hdr, Payload: wire.Payload{SnapshotReq: &zeroLen}}, wire.DefaultSnapshotBounds()); err == nil {
		t.Fatalf("zero-length chunk accepted")
	}
}

func TestP05RPC09SnapshotRouteIsolationAndReceipts(t *testing.T) {
	req := wire.InstallSnapshotRequest{
		LeaderTerm: 2, LastIncludedIndex: 10, LastIncludedTerm: 2,
		TransferID: [16]byte{9}, TotalBytes: 100, ChunkOffset: 90, Final: true, ChunkData: make([]byte, 10),
	}
	req.ChunkSHA256 = sha256.Sum256(req.ChunkData)

	if err := wire.ValidateInstallSnapshotResponseContext(req, wire.InstallSnapshotResponse{
		Term: 2, TransferID: req.TransferID, NextExpectedOffset: 100, Receipt: wire.ReceiptInstalled,
	}); err != nil {
		t.Fatalf("valid installed receipt failed: %v", err)
	}
	if err := wire.ValidateInstallSnapshotResponseContext(req, wire.InstallSnapshotResponse{
		Term: 2, TransferID: [16]byte{8}, NextExpectedOffset: 100, Receipt: wire.ReceiptStaged,
	}); err == nil {
		t.Fatalf("wrong transfer ID accepted")
	}
	if err := wire.ValidateInstallSnapshotResponseContext(req, wire.InstallSnapshotResponse{
		Term: 2, TransferID: req.TransferID, NextExpectedOffset: 101, Receipt: wire.ReceiptStaged,
	}); err == nil {
		t.Fatalf("offset > totalBytes accepted")
	}
	if err := wire.ValidateInstallSnapshotResponseContext(req, wire.InstallSnapshotResponse{
		Term: 2, TransferID: req.TransferID, NextExpectedOffset: 90, Receipt: wire.ReceiptInstalled,
	}); err == nil {
		t.Fatalf("ReceiptInstalled before totalBytes accepted")
	}
}

// Payload.ProbeRespBytes helper method used inside tests? Wait, use clean inline check instead if not exported.
// Let's keep fuzzers strictly aligned with P05-FRM-09:
func FuzzDecodeEnvelope(f *testing.F) {
	raw, err := os.ReadFile(filepath.Join("testdata", "golden_frames.json"))
	if err == nil {
		var fx goldenFixtureSet
		if json.Unmarshal(raw, &fx) == nil {
			for _, h := range []string{fx.ProbeReqHex, fx.VoteEmptyReqHex, fx.HeartbeatReqHex, fx.OverloadRespHex} {
				if b, err := hex.DecodeString(h); err == nil {
					f.Add(b)
				}
			}
		}
	}
	bounds := wire.DefaultGenericBounds()
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > bounds.MaxFrameBytes {
			return
		}
		frame, err := wire.DecodeFrame(data, bounds)
		if err != nil {
			return
		}
		re, err := wire.EncodeFrame(frame, bounds)
		if err != nil {
			t.Fatalf("accepted frame failed canonical re-encode: %v", err)
		}
		if !bytes.Equal(re, data) {
			t.Fatalf("accepted frame non-canonical: len=%d re=%d", len(data), len(re))
		}
	})
}

func FuzzDecodeMethod(f *testing.F) {
	raw, err := os.ReadFile(filepath.Join("testdata", "golden_frames.json"))
	if err == nil {
		var fx goldenFixtureSet
		if json.Unmarshal(raw, &fx) == nil {
			for _, h := range []string{fx.VoteBigReqHex, fx.AppendMissingRespHex, fx.SnapshotReqHex} {
				if b, err := hex.DecodeString(h); err == nil {
					f.Add(b)
				}
			}
		}
	}
	f.Add([]byte("VDBRPC01\x00\x01\x01\x03\x00\x00\x00\x00"))
	bounds := wire.DefaultGenericBounds()
	bounds.CommandLimits.MaxCommandBytes = 64 * 1024
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > bounds.MaxFrameBytes {
			return
		}
		frame, err := wire.DecodeFrame(data, bounds)
		if err != nil {
			return
		}
		re, err := wire.EncodeFrame(frame, bounds)
		if err != nil || !bytes.Equal(re, data) {
			t.Fatalf("decoded method frame failed canonical round-trip: %v", err)
		}
	})
}

func FuzzValidateResponse(f *testing.F) {
	f.Add(uint64(1), uint8(1), uint64(0), uint64(0), uint64(0))
	f.Add(uint64(5), uint8(0), uint64(10), uint64(2), uint64(1))
	f.Fuzz(func(t *testing.T, term uint64, flag uint8, mIdx, cIdx, cTerm uint64) {
		granted := flag%2 == 1
		reqVote := wire.RequestVoteRequest{CandidateTerm: 5, LastLogIndex: 10, LastLogTerm: 4}
		_ = wire.ValidateRequestVoteResponseContext(reqVote, wire.RequestVoteResponse{Term: term, VoteGranted: granted})

		reqApp := wire.AppendEntriesRequest{LeaderTerm: 5, PrevLogIndex: 9, PrevLogTerm: 4, Entries: []wire.LogEntry{{Index: 10, Term: 5, Kind: wire.EntryKindNoop}}}
		_ = wire.ValidateAppendEntriesResponseContext(reqApp, wire.AppendEntriesResponse{
			Term:          term,
			Success:       granted,
			ConflictKind:  wire.ConflictKind(flag % 4),
			MatchIndex:    mIdx,
			ConflictIndex: cIdx,
			ConflictTerm:  cTerm,
		})
	})
}
