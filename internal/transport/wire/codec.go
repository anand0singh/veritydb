package wire

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"math"

	"veritydb/internal/model"
)

func isZeroBytes(b []byte) bool {
	for _, v := range b {
		if v != 0 {
			return false
		}
	}
	return true
}

func validateDecodeBounds(b DecodeBounds) (int, int, error) {
	maxID := b.MaxIdentityBytes
	if maxID <= 0 {
		maxID = MaxIdentityBytes
	}
	if maxID > MaxIdentityBytes {
		return 0, 0, model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "max_identity_bytes",
			"max_identity_bytes %d exceeds wire max %d", maxID, MaxIdentityBytes)
	}
	maxFrame := b.MaxFrameBytes
	if maxFrame <= 0 {
		return 0, 0, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "max_frame_bytes",
			"max_frame_bytes must be positive")
	}
	return maxID, maxFrame, nil
}

func validateHeaderCommon(h EnvelopeHeader, bounds DecodeBounds) (MethodSpec, int, error) {
	maxID, maxFrame, err := validateDecodeBounds(bounds)
	if err != nil {
		return MethodSpec{}, 0, err
	}
	if h.Version != Version {
		return MethodSpec{}, 0, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "version",
			"unsupported wire version %d (supported: %d)", h.Version, Version)
	}
	if h.Direction != DirectionRequest && h.Direction != DirectionResponse {
		return MethodSpec{}, 0, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "direction",
			"invalid direction %d", h.Direction)
	}
	spec, ok := LookupMethod(h.Method)
	if !ok {
		return MethodSpec{}, 0, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "method",
			"unknown method %d", h.Method)
	}
	if bounds.AllowedRoute != "" && spec.Route != bounds.AllowedRoute {
		return MethodSpec{}, 0, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "route",
			"method %s is prohibited on route %q (requires %q)", spec.Name, bounds.AllowedRoute, spec.Route)
	}
	if !h.Status.Valid() {
		return MethodSpec{}, 0, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "status",
			"unknown status code %d", h.Status)
	}
	if h.Direction == DirectionRequest && h.Status != StatusOK {
		return MethodSpec{}, 0, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "status",
			"request frame must carry status 0")
	}
	if h.Direction == DirectionResponse && h.Status != StatusOK && h.PayloadLen != 0 {
		return MethodSpec{}, 0, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "payload_len",
			"nonzero response status must carry empty payload")
	}
	if isZeroBytes(h.InstanceToken[:]) {
		return MethodSpec{}, 0, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "instance_token",
			"instance_token must be nonzero")
	}
	if h.AttemptSeq == 0 {
		return MethodSpec{}, 0, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "attempt_seq",
			"attempt_seq must be nonzero")
	}
	for _, idField := range []struct {
		name string
		val  []byte
	}{
		{"cluster", h.Cluster},
		{"source", h.Source},
		{"destination", h.Destination},
	} {
		if len(idField.val) < 1 || len(idField.val) > maxID {
			return MethodSpec{}, 0, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, idField.name,
				"%s identity length must be 1..%d, got %d", idField.name, maxID, len(idField.val))
		}
	}
	return spec, maxFrame, nil
}

// ValidateVerityIdentities validates that wire identity fields satisfy canonical
// VerityDB ClusterID ([16]byte non-zero == expected) and NodeID ([1..64] ASCII) rules.
func ValidateVerityIdentities(h EnvelopeHeader, expectedCluster model.ClusterID) (string, string, error) {
	if len(h.Cluster) != len(expectedCluster) {
		return "", "", model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "cluster",
			"cluster identity width %d does not match canonical %d bytes", len(h.Cluster), len(expectedCluster))
	}
	if isZeroBytes(h.Cluster) || !bytes.Equal(h.Cluster, expectedCluster[:]) {
		return "", "", model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "cluster",
			"cluster identity mismatch")
	}
	src := string(h.Source)
	dst := string(h.Destination)
	if err := model.ValidateNodeID(src); err != nil {
		return "", "", model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "source",
			"invalid canonical source node_id", err)
	}
	if err := model.ValidateNodeID(dst); err != nil {
		return "", "", model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "destination",
			"invalid canonical destination node_id", err)
	}
	return src, dst, nil
}

// EncodeFrame validates and encodes frame into a newly allocated owned byte slice.
func EncodeFrame(frame Frame, bounds DecodeBounds) ([]byte, error) {
	if _, _, err := validateDecodeBounds(bounds); err != nil {
		return nil, err
	}
	if err := frame.Payload.validateVariant(frame.Header.Direction, frame.Header.Method, frame.Header.Status); err != nil {
		return nil, err
	}
	h := frame.Header
	var payloadBytes []byte
	if h.Status == StatusOK {
		var err error
		payloadBytes, err = encodePayload(h.Direction, h.Method, frame.Payload, bounds)
		if err != nil {
			return nil, err
		}
	}
	if uint64(len(payloadBytes)) > math.MaxUint32 {
		return nil, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "payload_len", "payload overflows uint32")
	}
	h.PayloadLen = uint32(len(payloadBytes))

	_, maxFrame, err := validateHeaderCommon(h, bounds)
	if err != nil {
		return nil, err
	}

	totalU64 := uint64(HeaderSize) + uint64(len(h.Cluster)) + uint64(len(h.Source)) + uint64(len(h.Destination)) + uint64(h.PayloadLen)
	if totalU64 > uint64(maxFrame) || totalU64 > uint64(math.MaxInt) {
		return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "frame",
			"encoded frame size %d exceeds limit %d", totalU64, maxFrame)
	}

	out := make([]byte, int(totalU64))
	copy(out[0:8], Magic)
	binary.BigEndian.PutUint16(out[8:10], h.Version)
	out[10] = uint8(h.Direction)
	out[11] = uint8(h.Method)
	binary.BigEndian.PutUint16(out[12:14], uint16(h.Status))
	binary.BigEndian.PutUint16(out[14:16], 0)
	copy(out[16:32], h.InstanceToken[:])
	binary.BigEndian.PutUint64(out[32:40], h.AttemptSeq)
	binary.BigEndian.PutUint16(out[40:42], uint16(len(h.Cluster)))
	binary.BigEndian.PutUint16(out[42:44], uint16(len(h.Source)))
	binary.BigEndian.PutUint16(out[44:46], uint16(len(h.Destination)))
	binary.BigEndian.PutUint16(out[46:48], 0)
	binary.BigEndian.PutUint32(out[48:52], h.PayloadLen)

	pos := HeaderSize
	pos += copy(out[pos:], h.Cluster)
	pos += copy(out[pos:], h.Source)
	pos += copy(out[pos:], h.Destination)
	copy(out[pos:], payloadBytes)
	return out, nil
}

// DecodeFrame validates envelope + method payload boundaries and returns a deep-owned Frame.
func DecodeFrame(raw []byte, bounds DecodeBounds) (Frame, error) {
	hdr, payloadSlice, err := DecodeEnvelopeHeader(raw, bounds)
	if err != nil {
		return Frame{}, err
	}
	if hdr.Status != StatusOK {
		return Frame{Header: hdr}, nil
	}
	p, err := decodePayload(hdr.Direction, hdr.Method, payloadSlice, bounds)
	if err != nil {
		return Frame{}, err
	}
	return Frame{
		Header:  hdr,
		Payload: p,
	}, nil
}

// DecodeEnvelopeHeader validates the 52-byte VDBRPC01 header and identity slices without allocating oversized payloads.
func DecodeEnvelopeHeader(raw []byte, bounds DecodeBounds) (EnvelopeHeader, []byte, error) {
	maxID, maxFrame, err := validateDecodeBounds(bounds)
	if err != nil {
		return EnvelopeHeader{}, nil, err
	}
	if len(raw) > maxFrame {
		return EnvelopeHeader{}, nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "frame",
			"frame length %d exceeds cap %d", len(raw), maxFrame)
	}
	if len(raw) < HeaderSize {
		return EnvelopeHeader{}, nil, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "frame",
			"truncated prefix: need %d bytes, got %d", HeaderSize, len(raw))
	}
	if string(raw[0:8]) != Magic {
		return EnvelopeHeader{}, nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "magic",
			"invalid VDBRPC01 magic")
	}

	version := binary.BigEndian.Uint16(raw[8:10])
	if version != Version {
		return EnvelopeHeader{}, nil, model.FormatCodedError(model.ErrUnsupportedVersion, model.CategoryCompatibility, "version",
			"unsupported wire version %d (supported: %d)", version, Version)
	}
	dir := Direction(raw[10])
	method := Method(raw[11])
	status := StatusCode(binary.BigEndian.Uint16(raw[12:14]))
	reserved0 := binary.BigEndian.Uint16(raw[14:16])
	if reserved0 != 0 {
		return EnvelopeHeader{}, nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "reserved0",
			"reserved header bits at offset 14 must be zero")
	}
	var token [16]byte
	copy(token[:], raw[16:32])
	attemptSeq := binary.BigEndian.Uint64(raw[32:40])
	clusterLen := binary.BigEndian.Uint16(raw[40:42])
	sourceLen := binary.BigEndian.Uint16(raw[42:44])
	destLen := binary.BigEndian.Uint16(raw[44:46])
	reserved1 := binary.BigEndian.Uint16(raw[46:48])
	if reserved1 != 0 {
		return EnvelopeHeader{}, nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "reserved1",
			"reserved header bits at offset 46 must be zero")
	}
	payloadLen := binary.BigEndian.Uint32(raw[48:52])

	for _, idCheck := range []struct {
		name string
		n    uint16
	}{
		{"cluster_len", clusterLen},
		{"source_len", sourceLen},
		{"destination_len", destLen},
	} {
		if idCheck.n < 1 || int(idCheck.n) > maxID {
			return EnvelopeHeader{}, nil, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, idCheck.name,
				"%s=%d must be in 1..%d", idCheck.name, idCheck.n, maxID)
		}
	}

	totalU64 := uint64(HeaderSize) + uint64(clusterLen) + uint64(sourceLen) + uint64(destLen) + uint64(payloadLen)
	if totalU64 > uint64(maxFrame) {
		return EnvelopeHeader{}, nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "frame",
			"declared frame length %d exceeds cap %d", totalU64, maxFrame)
	}
	if totalU64 != uint64(len(raw)) {
		return EnvelopeHeader{}, nil, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "frame",
			"frame byte length mismatch: declared %d, actual %d", totalU64, len(raw))
	}

	cEnd := HeaderSize + int(clusterLen)
	sEnd := cEnd + int(sourceLen)
	dEnd := sEnd + int(destLen)

	hdr := EnvelopeHeader{
		Version:       version,
		Direction:     dir,
		Method:        method,
		Status:        status,
		InstanceToken: token,
		AttemptSeq:    attemptSeq,
		Cluster:       bytes.Clone(raw[HeaderSize:cEnd]),
		Source:        bytes.Clone(raw[cEnd:sEnd]),
		Destination:   bytes.Clone(raw[sEnd:dEnd]),
		PayloadLen:    payloadLen,
	}
	if _, _, err := validateHeaderCommon(hdr, bounds); err != nil {
		return EnvelopeHeader{}, nil, err
	}
	payloadCopy := bytes.Clone(raw[dEnd:])
	return hdr, payloadCopy, nil
}

type cursor struct {
	b   []byte
	off int
}

func (c *cursor) rem() int { return len(c.b) - c.off }

func (c *cursor) readU8(field string) (uint8, error) {
	if c.rem() < 1 {
		return 0, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, field, "truncated uint8 for %s", field)
	}
	v := c.b[c.off]
	c.off++
	return v, nil
}

func (c *cursor) readBool(field string) (bool, error) {
	v, err := c.readU8(field)
	if err != nil {
		return false, err
	}
	switch v {
	case 0:
		return false, nil
	case 1:
		return true, nil
	default:
		return false, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, field,
			"invalid boolean byte 0x%02x for %s (must be 0 or 1)", v, field)
	}
}

func (c *cursor) readU16(field string) (uint16, error) {
	if c.rem() < 2 {
		return 0, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, field, "truncated uint16 for %s", field)
	}
	v := binary.BigEndian.Uint16(c.b[c.off : c.off+2])
	c.off += 2
	return v, nil
}

func (c *cursor) readU32(field string) (uint32, error) {
	if c.rem() < 4 {
		return 0, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, field, "truncated uint32 for %s", field)
	}
	v := binary.BigEndian.Uint32(c.b[c.off : c.off+4])
	c.off += 4
	return v, nil
}

func (c *cursor) readU64(field string) (uint64, error) {
	if c.rem() < 8 {
		return 0, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, field, "truncated uint64 for %s", field)
	}
	v := binary.BigEndian.Uint64(c.b[c.off : c.off+8])
	c.off += 8
	return v, nil
}

func (c *cursor) readZero(n int, field string) error {
	if c.rem() < n {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, field, "truncated reserved bytes for %s", field)
	}
	for i := 0; i < n; i++ {
		if c.b[c.off+i] != 0 {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, field, "non-zero reserved bytes for %s", field)
		}
	}
	c.off += n
	return nil
}

func (c *cursor) readBytesCopy(n uint64, field string) ([]byte, error) {
	if n > uint64(c.rem()) || n > uint64(math.MaxInt) {
		return nil, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, field,
			"truncated %s: need %d bytes, have %d", field, n, c.rem())
	}
	ni := int(n)
	cp := bytes.Clone(c.b[c.off : c.off+ni])
	c.off += ni
	return cp, nil
}

func (c *cursor) mustEOF(field string) error {
	if c.rem() != 0 {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, field,
			"unexpected %d trailing payload bytes", c.rem())
	}
	return nil
}

func encodePayload(dir Direction, method Method, p Payload, bounds DecodeBounds) ([]byte, error) {
	switch method {
	case MethodProbe:
		var ch []byte
		if dir == DirectionRequest {
			ch = p.ProbeReq.Challenge
		} else {
			ch = p.ProbeResp.Challenge
		}
		if len(ch) > MaxProbeDataBytes {
			return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "challenge",
				"probe challenge length %d exceeds max %d", len(ch), MaxProbeDataBytes)
		}
		out := make([]byte, 2+len(ch))
		binary.BigEndian.PutUint16(out[0:2], uint16(len(ch)))
		copy(out[2:], ch)
		return out, nil

	case MethodRequestVote:
		if dir == DirectionRequest {
			req := *p.VoteReq
			if err := validateVoteReq(req); err != nil {
				return nil, err
			}
			out := make([]byte, 24)
			binary.BigEndian.PutUint64(out[0:8], req.CandidateTerm)
			binary.BigEndian.PutUint64(out[8:16], req.LastLogIndex)
			binary.BigEndian.PutUint64(out[16:24], req.LastLogTerm)
			return out, nil
		}
		resp := *p.VoteResp
		if err := validateVoteResp(resp); err != nil {
			return nil, err
		}
		out := make([]byte, 16)
		binary.BigEndian.PutUint64(out[0:8], resp.Term)
		if resp.VoteGranted {
			out[8] = 1
		}
		return out, nil

	case MethodAppendEntries:
		if dir == DirectionRequest {
			return encodeAppendEntriesReq(*p.AppendReq, bounds)
		}
		resp := *p.AppendResp
		if err := validateAppendResp(resp); err != nil {
			return nil, err
		}
		out := make([]byte, 40)
		binary.BigEndian.PutUint64(out[0:8], resp.Term)
		if resp.Success {
			out[8] = 1
		}
		out[9] = uint8(resp.ConflictKind)
		binary.BigEndian.PutUint64(out[16:24], resp.MatchIndex)
		binary.BigEndian.PutUint64(out[24:32], resp.ConflictIndex)
		binary.BigEndian.PutUint64(out[32:40], resp.ConflictTerm)
		return out, nil

	case MethodInstallSnapshot:
		if dir == DirectionRequest {
			return encodeInstallSnapshotReq(*p.SnapshotReq, bounds)
		}
		resp := *p.SnapshotResp
		if err := validateSnapshotResp(resp); err != nil {
			return nil, err
		}
		out := make([]byte, 40)
		binary.BigEndian.PutUint64(out[0:8], resp.Term)
		copy(out[8:24], resp.TransferID[:])
		binary.BigEndian.PutUint64(out[24:32], resp.NextExpectedOffset)
		out[32] = uint8(resp.Receipt)
		return out, nil

	default:
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "method", "unsupported method")
	}
}

func decodePayload(dir Direction, method Method, raw []byte, bounds DecodeBounds) (Payload, error) {
	c := cursor{b: raw}
	switch method {
	case MethodProbe:
		n, err := c.readU16("challenge_len")
		if err != nil {
			return Payload{}, err
		}
		if int(n) > MaxProbeDataBytes {
			return Payload{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "challenge_len",
				"probe challenge length %d exceeds max %d", n, MaxProbeDataBytes)
		}
		ch, err := c.readBytesCopy(uint64(n), "challenge")
		if err != nil {
			return Payload{}, err
		}
		if err := c.mustEOF("probe"); err != nil {
			return Payload{}, err
		}
		if dir == DirectionRequest {
			return Payload{ProbeReq: &ProbeRequest{Challenge: ch}}, nil
		}
		return Payload{ProbeResp: &ProbeResponse{Challenge: ch}}, nil

	case MethodRequestVote:
		if dir == DirectionRequest {
			term, err := c.readU64("candidate_term")
			if err != nil {
				return Payload{}, err
			}
			lastIdx, err := c.readU64("last_log_index")
			if err != nil {
				return Payload{}, err
			}
			lastTerm, err := c.readU64("last_log_term")
			if err != nil {
				return Payload{}, err
			}
			if err := c.mustEOF("request_vote_req"); err != nil {
				return Payload{}, err
			}
			req := RequestVoteRequest{CandidateTerm: term, LastLogIndex: lastIdx, LastLogTerm: lastTerm}
			if err := validateVoteReq(req); err != nil {
				return Payload{}, err
			}
			return Payload{VoteReq: &req}, nil
		}
		term, err := c.readU64("term")
		if err != nil {
			return Payload{}, err
		}
		granted, err := c.readBool("vote_granted")
		if err != nil {
			return Payload{}, err
		}
		if err := c.readZero(7, "request_vote_resp.reserved"); err != nil {
			return Payload{}, err
		}
		if err := c.mustEOF("request_vote_resp"); err != nil {
			return Payload{}, err
		}
		resp := RequestVoteResponse{Term: term, VoteGranted: granted}
		if err := validateVoteResp(resp); err != nil {
			return Payload{}, err
		}
		return Payload{VoteResp: &resp}, nil

	case MethodAppendEntries:
		if dir == DirectionRequest {
			req, err := decodeAppendEntriesReq(&c, bounds)
			if err != nil {
				return Payload{}, err
			}
			return Payload{AppendReq: &req}, nil
		}
		term, err := c.readU64("term")
		if err != nil {
			return Payload{}, err
		}
		success, err := c.readBool("success")
		if err != nil {
			return Payload{}, err
		}
		ckByte, err := c.readU8("conflict_kind")
		if err != nil {
			return Payload{}, err
		}
		if err := c.readZero(6, "append_resp.reserved"); err != nil {
			return Payload{}, err
		}
		matchIdx, err := c.readU64("match_index")
		if err != nil {
			return Payload{}, err
		}
		confIdx, err := c.readU64("conflict_index")
		if err != nil {
			return Payload{}, err
		}
		confTerm, err := c.readU64("conflict_term")
		if err != nil {
			return Payload{}, err
		}
		if err := c.mustEOF("append_resp"); err != nil {
			return Payload{}, err
		}
		resp := AppendEntriesResponse{
			Term:          term,
			Success:       success,
			ConflictKind:  ConflictKind(ckByte),
			MatchIndex:    matchIdx,
			ConflictIndex: confIdx,
			ConflictTerm:  confTerm,
		}
		if err := validateAppendResp(resp); err != nil {
			return Payload{}, err
		}
		return Payload{AppendResp: &resp}, nil

	case MethodInstallSnapshot:
		if dir == DirectionRequest {
			req, err := decodeInstallSnapshotReq(&c, bounds)
			if err != nil {
				return Payload{}, err
			}
			return Payload{SnapshotReq: &req}, nil
		}
		term, err := c.readU64("term")
		if err != nil {
			return Payload{}, err
		}
		idBytes, err := c.readBytesCopy(16, "transfer_id")
		if err != nil {
			return Payload{}, err
		}
		var tid [16]byte
		copy(tid[:], idBytes)
		nextOff, err := c.readU64("next_expected_offset")
		if err != nil {
			return Payload{}, err
		}
		recByte, err := c.readU8("receipt_kind")
		if err != nil {
			return Payload{}, err
		}
		if err := c.readZero(7, "snapshot_resp.reserved"); err != nil {
			return Payload{}, err
		}
		if err := c.mustEOF("snapshot_resp"); err != nil {
			return Payload{}, err
		}
		resp := InstallSnapshotResponse{
			Term:               term,
			TransferID:         tid,
			NextExpectedOffset: nextOff,
			Receipt:            SnapshotReceiptKind(recByte),
		}
		if err := validateSnapshotResp(resp); err != nil {
			return Payload{}, err
		}
		return Payload{SnapshotResp: &resp}, nil

	default:
		return Payload{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "method", "unsupported method")
	}
}

func validateVoteReq(r RequestVoteRequest) error {
	if r.CandidateTerm == 0 {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "candidate_term", "candidate_term must be positive")
	}
	if r.LastLogIndex == 0 {
		if r.LastLogTerm != 0 {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "last_log_term", "empty log index 0 requires last_log_term 0")
		}
		return nil
	}
	if r.LastLogTerm == 0 || r.LastLogTerm > r.CandidateTerm {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "last_log_term",
			"non-empty last_log_term must be in 1..candidate_term")
	}
	return nil
}

func validateVoteResp(r RequestVoteResponse) error {
	if r.VoteGranted && r.Term == 0 {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "term",
			"granted RequestVote response must carry positive term")
	}
	return nil
}

func validateAppendResp(r AppendEntriesResponse) error {
	if !r.ConflictKind.Valid() {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "conflict_kind",
			"unknown conflict_kind %d", r.ConflictKind)
	}
	if r.Success {
		if r.Term == 0 {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "term",
				"successful AppendEntries response requires positive term")
		}
		if r.ConflictKind != ConflictNone || r.ConflictIndex != 0 || r.ConflictTerm != 0 {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "conflict",
				"successful AppendEntries response must zero conflict fields")
		}
		return nil
	}
	if r.MatchIndex != 0 {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "match_index",
			"unsuccessful AppendEntries response must have match_index 0")
	}
	switch r.ConflictKind {
	case ConflictNone:
		if r.ConflictIndex != 0 || r.ConflictTerm != 0 {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "conflict",
				"ConflictNone requires zero conflict_index and conflict_term")
		}
	case ConflictMissingSuffix:
		if r.ConflictIndex == 0 || r.ConflictTerm != 0 {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "conflict",
				"ConflictMissingSuffix requires positive conflict_index and zero conflict_term")
		}
	case ConflictConflictingTerm, ConflictCompactedBoundary:
		if r.ConflictIndex == 0 || r.ConflictTerm == 0 {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "conflict",
				"conflict variant requires positive conflict_index and positive conflict_term")
		}
	}
	return nil
}

func validateAppendHeaderAndEntries(r AppendEntriesRequest, bounds DecodeBounds) error {
	maxEntries := bounds.MaxAppendEntries
	if maxEntries <= 0 {
		maxEntries = DefaultMaxAppendEntries
	}
	if maxEntries > math.MaxUint16 {
		return model.FormatCodedError(model.ErrInvalidConfig, model.CategoryConfig, "max_append_entries",
			"max_append_entries %d exceeds uint16 wire maximum", maxEntries)
	}
	if r.LeaderTerm == 0 {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "leader_term", "leader_term must be positive")
	}
	if r.PrevLogIndex == 0 {
		if r.PrevLogTerm != 0 {
			return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "prev_log_term",
				"prev_log_index 0 requires prev_log_term 0")
		}
	} else if r.PrevLogTerm == 0 || r.PrevLogTerm > r.LeaderTerm {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "prev_log_term",
			"nonzero prev_log_term must be in 1..leader_term")
	}
	if len(r.Entries) > maxEntries || len(r.Entries) > math.MaxUint16 {
		return model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "entry_count",
			"entry count %d exceeds cap %d", len(r.Entries), maxEntries)
	}
	if len(r.Entries) > 0 && r.PrevLogIndex > math.MaxUint64-uint64(len(r.Entries)) {
		return model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "prev_log_index",
			"prev_log_index + entry_count overflows uint64")
	}
	cmdLimits := bounds.CommandLimits
	if cmdLimits.MaxCommandBytes <= 0 {
		cmdLimits = model.DefaultLimits()
	}
	prevTerm := r.PrevLogTerm
	for i, e := range r.Entries {
		wantIdx := r.PrevLogIndex + uint64(i) + 1
		if e.Index != wantIdx {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "entry.index",
				"entry[%d] index %d != expected %d", i, e.Index, wantIdx)
		}
		if e.Term == 0 || e.Term > r.LeaderTerm {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "entry.term",
				"entry[%d] term %d must be in 1..leader_term (%d)", i, e.Term, r.LeaderTerm)
		}
		if bounds.RejectNonMonotoneEntries && e.Term < prevTerm {
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "entry.term",
				"entry[%d] term %d violates monotone ordering after term %d", i, e.Term, prevTerm)
		}
		prevTerm = e.Term
		switch e.Kind {
		case EntryKindNoop:
			if len(e.Payload) != 0 {
				return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "entry.payload",
					"entry[%d] noop must carry zero payload bytes, got %d", i, len(e.Payload))
			}
		case EntryKindUserTxn:
			if len(e.Payload) == 0 || len(e.Payload) > cmdLimits.MaxCommandBytes {
				return model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "entry.payload",
					"entry[%d] user_txn payload %d out of range 1..%d", i, len(e.Payload), cmdLimits.MaxCommandBytes)
			}
			if _, err := model.DecodeUserCommand(e.Payload, cmdLimits); err != nil {
				return model.WrapError(model.ErrInvalidCommand, model.CategoryValidation, "entry.payload",
					"entry payload failed canonical VDBC user command check", err)
			}
		default:
			return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "entry.kind",
				"unknown entry kind %d", e.Kind)
		}
	}
	return nil
}

func encodeAppendEntriesReq(r AppendEntriesRequest, bounds DecodeBounds) ([]byte, error) {
	if bounds.MaxFrameBytes <= 0 {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "max_frame_bytes", "max_frame_bytes must be positive")
	}
	if err := validateAppendHeaderAndEntries(r, bounds); err != nil {
		return nil, err
	}
	totalU64 := uint64(AppendEntriesHeaderSize)
	for _, e := range r.Entries {
		if uint64(len(e.Payload)) > math.MaxUint32 {
			return nil, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "entry.payload", "entry payload overflows uint32")
		}
		totalU64 += uint64(AppendEntriesEntryHdrSize) + uint64(len(e.Payload))
	}
	if totalU64 > uint64(bounds.MaxFrameBytes) || totalU64 > uint64(math.MaxInt) {
		return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "append_entries",
			"AppendEntries payload %d exceeds frame cap %d", totalU64, bounds.MaxFrameBytes)
	}
	out := make([]byte, int(totalU64))
	binary.BigEndian.PutUint64(out[0:8], r.LeaderTerm)
	binary.BigEndian.PutUint64(out[8:16], r.PrevLogIndex)
	binary.BigEndian.PutUint64(out[16:24], r.PrevLogTerm)
	binary.BigEndian.PutUint64(out[24:32], r.LeaderCommit)
	binary.BigEndian.PutUint16(out[32:34], uint16(len(r.Entries)))
	binary.BigEndian.PutUint16(out[34:36], 0)
	pos := AppendEntriesHeaderSize
	for _, e := range r.Entries {
		binary.BigEndian.PutUint64(out[pos:pos+8], e.Index)
		binary.BigEndian.PutUint64(out[pos+8:pos+16], e.Term)
		out[pos+16] = uint8(e.Kind)
		out[pos+17], out[pos+18], out[pos+19] = 0, 0, 0
		binary.BigEndian.PutUint32(out[pos+20:pos+24], uint32(len(e.Payload)))
		pos += AppendEntriesEntryHdrSize
		pos += copy(out[pos:], e.Payload)
	}
	return out, nil
}

func decodeAppendEntriesReq(c *cursor, bounds DecodeBounds) (AppendEntriesRequest, error) {
	maxEntries := bounds.MaxAppendEntries
	if maxEntries <= 0 {
		maxEntries = DefaultMaxAppendEntries
	}
	leaderTerm, err := c.readU64("leader_term")
	if err != nil {
		return AppendEntriesRequest{}, err
	}
	prevIdx, err := c.readU64("prev_log_index")
	if err != nil {
		return AppendEntriesRequest{}, err
	}
	prevTerm, err := c.readU64("prev_log_term")
	if err != nil {
		return AppendEntriesRequest{}, err
	}
	leaderCommit, err := c.readU64("leader_commit")
	if err != nil {
		return AppendEntriesRequest{}, err
	}
	count, err := c.readU16("entry_count")
	if err != nil {
		return AppendEntriesRequest{}, err
	}
	if err := c.readZero(2, "append_req.reserved"); err != nil {
		return AppendEntriesRequest{}, err
	}
	if int(count) > maxEntries {
		return AppendEntriesRequest{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "entry_count",
			"entry count %d exceeds cap %d", count, maxEntries)
	}
	if count > 0 && prevIdx > math.MaxUint64-uint64(count) {
		return AppendEntriesRequest{}, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "prev_log_index",
			"prev_log_index + entry_count overflows uint64")
	}
	// Check minimum remaining bytes before allocating slice for EntryCount.
	if uint64(count)*uint64(AppendEntriesEntryHdrSize) > uint64(c.rem()) {
		return AppendEntriesRequest{}, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "entry_count",
			"entry_count %d cannot fit in remaining %d bytes", count, c.rem())
	}

	var entries []LogEntry
	if count > 0 {
		entries = make([]LogEntry, 0, int(count))
	}
	cmdLimits := bounds.CommandLimits
	if cmdLimits.MaxCommandBytes <= 0 {
		cmdLimits = model.DefaultLimits()
	}
	for i := 0; i < int(count); i++ {
		idx, err := c.readU64("entry.index")
		if err != nil {
			return AppendEntriesRequest{}, err
		}
		term, err := c.readU64("entry.term")
		if err != nil {
			return AppendEntriesRequest{}, err
		}
		kindByte, err := c.readU8("entry.kind")
		if err != nil {
			return AppendEntriesRequest{}, err
		}
		if err := c.readZero(3, "entry.reserved"); err != nil {
			return AppendEntriesRequest{}, err
		}
		plen, err := c.readU32("entry.payload_len")
		if err != nil {
			return AppendEntriesRequest{}, err
		}
		kind := EntryKind(kindByte)
		switch kind {
		case EntryKindNoop:
			if plen != 0 {
				return AppendEntriesRequest{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "entry.payload_len",
					"noop entry must have zero payload_len")
			}
		case EntryKindUserTxn:
			if plen == 0 || uint64(plen) > uint64(cmdLimits.MaxCommandBytes) {
				return AppendEntriesRequest{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "entry.payload_len",
					"user_txn payload_len %d out of range 1..%d", plen, cmdLimits.MaxCommandBytes)
			}
		default:
			return AppendEntriesRequest{}, model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "entry.kind",
				"unknown entry kind %d", kind)
		}
		payloadCopy, err := c.readBytesCopy(uint64(plen), "entry.payload")
		if err != nil {
			return AppendEntriesRequest{}, err
		}
		entries = append(entries, LogEntry{
			Index:   idx,
			Term:    term,
			Kind:    kind,
			Payload: payloadCopy,
		})
	}
	if err := c.mustEOF("append_entries_req"); err != nil {
		return AppendEntriesRequest{}, err
	}
	req := AppendEntriesRequest{
		LeaderTerm:   leaderTerm,
		PrevLogIndex: prevIdx,
		PrevLogTerm:  prevTerm,
		LeaderCommit: leaderCommit,
		Entries:      entries,
	}
	if err := validateAppendHeaderAndEntries(req, bounds); err != nil {
		return AppendEntriesRequest{}, err
	}
	return req, nil
}

func validateSnapshotReq(r InstallSnapshotRequest, bounds DecodeBounds) error {
	maxChunk := bounds.MaxSnapshotChunkBytes
	if maxChunk <= 0 {
		maxChunk = DefaultMaxSnapshotChunkBytes
	}
	maxImg := bounds.MaxDeclaredImageBytes
	if maxImg == 0 {
		maxImg = DefaultMaxDeclaredImageBytes
	}
	if r.LeaderTerm == 0 {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "leader_term", "leader_term must be positive")
	}
	if r.LastIncludedIndex == 0 || r.LastIncludedTerm == 0 || r.LastIncludedTerm > r.LeaderTerm {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "last_included",
			"last_included_index and last_included_term must be positive and term <= leader_term")
	}
	if isZeroBytes(r.TransferID[:]) {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "transfer_id", "transfer_id must be nonzero")
	}
	if r.TotalBytes == 0 || r.TotalBytes > maxImg {
		return model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "total_bytes",
			"total_bytes %d must be in 1..%d", r.TotalBytes, maxImg)
	}
	if r.ChunkOffset >= r.TotalBytes {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "chunk_offset",
			"chunk_offset must be strictly less than total_bytes")
	}
	if len(r.ChunkData) == 0 || len(r.ChunkData) > maxChunk || uint64(len(r.ChunkData)) > math.MaxUint32 {
		return model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "chunk_len",
			"chunk length %d must be in 1..%d", len(r.ChunkData), maxChunk)
	}
	remaining := r.TotalBytes - r.ChunkOffset
	if uint64(len(r.ChunkData)) > remaining {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "chunk_len",
			"chunk extends past declared total_bytes")
	}
	wantFinal := uint64(len(r.ChunkData)) == remaining
	if r.Final != wantFinal {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "final",
			"final=%v contradicts chunk_offset+chunk_len vs total_bytes", r.Final)
	}
	sum := sha256.Sum256(r.ChunkData)
	if sum != r.ChunkSHA256 {
		return model.NewError(model.ErrCorruption, model.CategoryValidation, "chunk_sha256",
			"chunk SHA-256 mismatch")
	}
	return nil
}

func validateSnapshotResp(r InstallSnapshotResponse) error {
	if !r.Receipt.Valid() {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "receipt_kind",
			"unknown receipt_kind %d", r.Receipt)
	}
	if isZeroBytes(r.TransferID[:]) {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "transfer_id",
			"transfer_id must be nonzero")
	}
	if r.Receipt != ReceiptRejected && r.Term == 0 {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "term",
			"non-rejected snapshot receipt requires positive term")
	}
	return nil
}

func encodeInstallSnapshotReq(r InstallSnapshotRequest, bounds DecodeBounds) ([]byte, error) {
	if bounds.MaxFrameBytes <= 0 {
		return nil, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "max_frame_bytes", "max_frame_bytes must be positive")
	}
	if err := validateSnapshotReq(r, bounds); err != nil {
		return nil, err
	}
	totalU64 := uint64(InstallSnapshotHeaderSize) + uint64(len(r.ChunkData))
	if totalU64 > uint64(bounds.MaxFrameBytes) || totalU64 > uint64(math.MaxInt) {
		return nil, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "snapshot_chunk",
			"encoded snapshot payload %d exceeds frame cap %d", totalU64, bounds.MaxFrameBytes)
	}
	out := make([]byte, int(totalU64))
	binary.BigEndian.PutUint64(out[0:8], r.LeaderTerm)
	binary.BigEndian.PutUint64(out[8:16], r.LastIncludedIndex)
	binary.BigEndian.PutUint64(out[16:24], r.LastIncludedTerm)
	copy(out[24:40], r.TransferID[:])
	binary.BigEndian.PutUint64(out[40:48], r.TotalBytes)
	binary.BigEndian.PutUint64(out[48:56], r.ChunkOffset)
	copy(out[56:88], r.ImageSHA256[:])
	copy(out[88:120], r.ChunkSHA256[:])
	binary.BigEndian.PutUint32(out[120:124], uint32(len(r.ChunkData)))
	if r.Final {
		out[124] = 1
	}
	copy(out[128:], r.ChunkData)
	return out, nil
}

func decodeInstallSnapshotReq(c *cursor, bounds DecodeBounds) (InstallSnapshotRequest, error) {
	maxChunk := bounds.MaxSnapshotChunkBytes
	if maxChunk <= 0 {
		maxChunk = DefaultMaxSnapshotChunkBytes
	}
	leaderTerm, err := c.readU64("leader_term")
	if err != nil {
		return InstallSnapshotRequest{}, err
	}
	lastIdx, err := c.readU64("last_included_index")
	if err != nil {
		return InstallSnapshotRequest{}, err
	}
	lastTerm, err := c.readU64("last_included_term")
	if err != nil {
		return InstallSnapshotRequest{}, err
	}
	tidSlice, err := c.readBytesCopy(16, "transfer_id")
	if err != nil {
		return InstallSnapshotRequest{}, err
	}
	var tid [16]byte
	copy(tid[:], tidSlice)
	totalBytes, err := c.readU64("total_bytes")
	if err != nil {
		return InstallSnapshotRequest{}, err
	}
	offset, err := c.readU64("chunk_offset")
	if err != nil {
		return InstallSnapshotRequest{}, err
	}
	imgSlice, err := c.readBytesCopy(32, "image_sha256")
	if err != nil {
		return InstallSnapshotRequest{}, err
	}
	chkSlice, err := c.readBytesCopy(32, "chunk_sha256")
	if err != nil {
		return InstallSnapshotRequest{}, err
	}
	var imgHash, chkHash [32]byte
	copy(imgHash[:], imgSlice)
	copy(chkHash[:], chkSlice)

	chunkLen, err := c.readU32("chunk_len")
	if err != nil {
		return InstallSnapshotRequest{}, err
	}
	if chunkLen == 0 || uint64(chunkLen) > uint64(maxChunk) {
		return InstallSnapshotRequest{}, model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "chunk_len",
			"chunk_len %d must be in 1..%d", chunkLen, maxChunk)
	}
	finalFlag, err := c.readBool("final")
	if err != nil {
		return InstallSnapshotRequest{}, err
	}
	if err := c.readZero(3, "snapshot_req.reserved"); err != nil {
		return InstallSnapshotRequest{}, err
	}
	data, err := c.readBytesCopy(uint64(chunkLen), "chunk_data")
	if err != nil {
		return InstallSnapshotRequest{}, err
	}
	if err := c.mustEOF("install_snapshot_req"); err != nil {
		return InstallSnapshotRequest{}, err
	}

	req := InstallSnapshotRequest{
		LeaderTerm:        leaderTerm,
		LastIncludedIndex: lastIdx,
		LastIncludedTerm:  lastTerm,
		TransferID:        tid,
		TotalBytes:        totalBytes,
		ChunkOffset:       offset,
		ImageSHA256:       imgHash,
		ChunkSHA256:       chkHash,
		Final:             finalFlag,
		ChunkData:         data,
	}
	if err := validateSnapshotReq(req, bounds); err != nil {
		return InstallSnapshotRequest{}, err
	}
	return req, nil
}

// ValidateRequestVoteResponseContext checks attempt-specific contextual invariants after envelope correlation.
func ValidateRequestVoteResponseContext(req RequestVoteRequest, resp RequestVoteResponse) error {
	if resp.VoteGranted && resp.Term != req.CandidateTerm {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "vote_granted",
			"granted vote at term %d contradicts request candidate_term %d", resp.Term, req.CandidateTerm)
	}
	return nil
}

// ValidateAppendEntriesResponseContext enforces Term and MatchIndex consistency for successful appends.
func ValidateAppendEntriesResponseContext(req AppendEntriesRequest, resp AppendEntriesResponse) error {
	if !resp.Success {
		return nil
	}
	if resp.Term != req.LeaderTerm {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "term",
			"successful AppendEntries response term %d != request leader_term %d", resp.Term, req.LeaderTerm)
	}
	wantMatch := req.PrevLogIndex + uint64(len(req.Entries))
	if resp.MatchIndex != wantMatch {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "match_index",
			"successful AppendEntries match_index %d != expected %d", resp.MatchIndex, wantMatch)
	}
	return nil
}

// ValidateInstallSnapshotResponseContext checks transfer correlation and offset monotonicity bounds.
func ValidateInstallSnapshotResponseContext(req InstallSnapshotRequest, resp InstallSnapshotResponse) error {
	if resp.TransferID != req.TransferID {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "transfer_id",
			"snapshot response transfer_id mismatch")
	}
	if resp.NextExpectedOffset > req.TotalBytes {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "next_expected_offset",
			"next_expected_offset %d exceeds total_bytes %d", resp.NextExpectedOffset, req.TotalBytes)
	}
	if resp.Receipt == ReceiptInstalled && resp.NextExpectedOffset != req.TotalBytes {
		return model.FormatCodedError(model.ErrInvalidCommand, model.CategoryValidation, "next_expected_offset",
			"ReceiptInstalled requires next_expected_offset == total_bytes (%d), got %d", req.TotalBytes, resp.NextExpectedOffset)
	}
	return nil
}

// EstimateEnvelopeOverhead returns 52 + clusterLen + srcLen + dstLen within bounds.
func EstimateEnvelopeOverhead(clusterLen, srcLen, dstLen, maxIdentityBytes int) (int, error) {
	if maxIdentityBytes <= 0 {
		maxIdentityBytes = MaxIdentityBytes
	}
	if clusterLen < 1 || clusterLen > maxIdentityBytes ||
		srcLen < 1 || srcLen > maxIdentityBytes ||
		dstLen < 1 || dstLen > maxIdentityBytes {
		return 0, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "identity_len",
			"identity length out of bounds")
	}
	return HeaderSize + clusterLen + srcLen + dstLen, nil
}

// PlanAppendBatch determines how many prefix entries fit atomically inside maxFrameBytes and maxEntries
// without splitting any canonical transaction payload or overflowing arithmetic bounds.
func PlanAppendBatch(overhead, maxFrameBytes, maxEntries int, entries []LogEntry) (fitCount int, exactFrameBytes int, err error) {
	if overhead < HeaderSize+3 || maxEntries < 1 || maxEntries > math.MaxUint16 || maxFrameBytes <= 0 {
		return 0, 0, model.NewError(model.ErrInvalidConfig, model.CategoryConfig, "batch_plan",
			"invalid envelope overhead or frame cap for AppendEntries batch")
	}
	used := uint64(overhead) + uint64(AppendEntriesHeaderSize)
	if used > uint64(maxFrameBytes) {
		return 0, 0, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "batch_plan",
			"empty AppendEntries frame exceeds cap")
	}
	if len(entries) == 0 {
		return 0, int(used), nil
	}
	limit := len(entries)
	if limit > maxEntries {
		limit = maxEntries
	}
	for i := 0; i < limit; i++ {
		entrySize := uint64(AppendEntriesEntryHdrSize) + uint64(len(entries[i].Payload))
		if entrySize > uint64(maxFrameBytes)-used {
			if i == 0 {
				return 0, int(used), model.FormatCodedError(model.ErrLimitExceeded, model.CategoryValidation, "entry.payload",
					"single entry size %d causes frame size %d > cap %d", entrySize, used+entrySize, maxFrameBytes)
			}
			break
		}
		used += entrySize
		fitCount++
	}
	return fitCount, int(used), nil
}
