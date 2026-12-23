package session

import (
	"bytes"
	"fmt"
	"math"
	"sort"

	"veritydb/internal/model"
)

// Action identifies the deterministic session classification outcome for a valid UserCommand.
type Action string

const (
	ActionAcceptNew      Action = "ACCEPT_NEW"
	ActionReplayAccepted Action = "REPLAY_ACCEPTED"
	ActionRefuseConflict Action = "REFUSE_CONFLICT"
	ActionRefuseGap      Action = "REFUSE_GAP"
	ActionFatal          Action = "FATAL"
)

// CarryingDecision identifies the public per-carrying-entry decision string in Phase 08 responses.
const (
	DecisionAcceptedNew     = "ACCEPTED_NEW"
	DecisionAcceptedReplay  = "ACCEPTED_REPLAY"
	DecisionIdentityRefused = "IDENTITY_REFUSED"
)

// Record is one immutable accepted logical request retained indefinitely inside Table.
// All byte slices are exclusively owned by Table and copied before leaving package boundaries.
type Record struct {
	Sequence        model.Sequence
	Fingerprint     model.Fingerprint
	OriginalVersion uint64
	ResultBytes     []byte // exact 90-byte VDBRES01 encoding
}

// Clone returns an owned deep copy of Record.
func (r Record) Clone() Record {
	return Record{
		Sequence:        r.Sequence,
		Fingerprint:     r.Fingerprint,
		OriginalVersion: r.OriginalVersion,
		ResultBytes:     bytes.Clone(r.ResultBytes),
	}
}

type clientEntry struct {
	last    uint64   // >= 1
	records []Record // contiguous sequences 1..last in ascending order (synthetic boundary tests may use override)
}

// Table is a strictly immutable copy-on-write map of all accepted client sessions.
// Zero exported fields prevent external mutation or map/slice aliasing.
type Table struct {
	clients        map[model.ClientID]clientEntry
	totalAccepted  uint64
	totalResultLen uint64
}

// NewTable returns an empty immutable session Table.
func NewTable() *Table {
	return &Table{}
}

// Stats captures aggregate fixed-label retention metrics for a published session Table.
type Stats struct {
	SessionCount         uint64 `json:"session_count"`
	AcceptedRecordCount  uint64 `json:"accepted_record_count"`
	CanonicalResultBytes uint64 `json:"canonical_result_bytes"`
}

// Stats returns aggregate retention counters without iterating the map.
func (t *Table) Stats() Stats {
	if t == nil {
		return Stats{}
	}
	return Stats{
		SessionCount:         uint64(len(t.clients)),
		AcceptedRecordCount:  t.totalAccepted,
		CanonicalResultBytes: t.totalResultLen,
	}
}

// Classification describes the exact pure decision computed by Classify against a preceding Table.
type Classification struct {
	Action           Action
	ExpectedSequence uint64            // populated only for ActionRefuseGap (1 for unknown client, last+1 for known)
	RefusalCode      model.ErrorCode   // ErrRequestIDConflict or ErrSequenceGap for refusals
	Matched          *Record           // owned copy populated only for ActionReplayAccepted
	Err              error             // non-nil only for ActionFatal
	CachedResult     *AcceptedResult   // decoded owned result populated only for ActionReplayAccepted
	Fingerprint      model.Fingerprint // submitted canonical command fingerprint
}

// LookupStatus distinguishes absent client, missing future sequence, retained record, and internal corruption.
type LookupStatus uint8

const (
	LookupNoClient LookupStatus = iota
	LookupFutureSequence
	LookupFound
	LookupFatalMissing
)

// Lookup inspects (clientID, seq) strictly against t without allocating or mutating.
// Returns an owned copy of Record when LookupFound.
func (t *Table) Lookup(clientID model.ClientID, seq model.Sequence) (LookupStatus, Record, error) {
	if clientID.IsZero() {
		return LookupFatalMissing, Record{}, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "client_id", "all-zero client_id prohibited")
	}
	if err := seq.Validate(); err != nil {
		return LookupFatalMissing, Record{}, err
	}
	if t == nil || len(t.clients) == 0 {
		return LookupNoClient, Record{}, nil
	}
	ent, ok := t.clients[clientID]
	if !ok {
		return LookupNoClient, Record{}, nil
	}
	if ent.last == 0 {
		return LookupFatalMissing, Record{}, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.entry",
			"client %s present with last=0", clientID.String())
	}
	if uint64(seq) > ent.last {
		return LookupFutureSequence, Record{}, nil
	}
	// Contiguous records invariant: index == seq-1 and len(records) == last.
	if uint64(len(ent.records)) != ent.last {
		return LookupFatalMissing, Record{}, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.missing_record",
			"client %s record count %d != last %d", clientID.String(), len(ent.records), ent.last)
	}
	pos := int(uint64(seq) - 1)
	if pos < 0 || pos >= len(ent.records) {
		return LookupFatalMissing, Record{}, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.missing_record",
			"client %s sequence %d missing below last %d", clientID.String(), seq, ent.last)
	}
	rec := ent.records[pos]
	if rec.Sequence != seq {
		return LookupFatalMissing, Record{}, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.corrupt_record",
			"client %s slot %d holds mismatched sequence %d", clientID.String(), seq, rec.Sequence)
	}
	if rec.OriginalVersion == 0 || len(rec.ResultBytes) != AcceptedResultSize {
		return LookupFatalMissing, Record{}, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.corrupt_record",
			"client %s sequence %d holds invalid version %d or result length %d", clientID.String(), seq, rec.OriginalVersion, len(rec.ResultBytes))
	}
	return LookupFound, rec.Clone(), nil
}

// LastSequence returns the client's highest accepted sequence (0 if unknown).
func (t *Table) LastSequence(clientID model.ClientID) uint64 {
	if t == nil {
		return 0
	}
	ent, ok := t.clients[clientID]
	if !ok {
		return 0
	}
	return ent.last
}

// ClassifyFromLast evaluates pure checked sequence arithmetic without requiring
// materializing 2^64-1 historical records (used by exhaustion boundary tests).
func ClassifyFromLast(last uint64, seq model.Sequence, hasRecord bool, storedFP, incomingFP model.Fingerprint) Classification {
	if seq == 0 {
		return Classification{
			Action: ActionFatal,
			Err:    model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "sequence", "sequence 0 prohibited"),
		}
	}
	if uint64(seq) <= last {
		if !hasRecord {
			return Classification{
				Action: ActionFatal,
				Err:    model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "session.missing_record", "missing accepted record <= last"),
			}
		}
		if storedFP != incomingFP {
			return Classification{
				Action:      ActionRefuseConflict,
				RefusalCode: model.ErrRequestIDConflict,
				Fingerprint: incomingFP,
			}
		}
		return Classification{
			Action:      ActionReplayAccepted,
			Fingerprint: incomingFP,
		}
	}
	if last == math.MaxUint64 || uint64(seq) != last+1 {
		var exp uint64
		if last < math.MaxUint64 {
			exp = last + 1
		}
		return Classification{
			Action:           ActionRefuseGap,
			RefusalCode:      model.ErrSequenceGap,
			ExpectedSequence: exp,
			Fingerprint:      incomingFP,
		}
	}
	return Classification{
		Action:      ActionAcceptNew,
		Fingerprint: incomingFP,
	}
}

// Classify deterministically selects exactly one action for a structurally valid
// UserCommand against preceding Table t at applied boundary precedingBoundary.
func Classify(t *Table, cmd model.UserCommand, fp model.Fingerprint, precedingBoundary uint64) Classification {
	if cmd.ClientID.IsZero() {
		return Classification{
			Action: ActionFatal,
			Err:    model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "client_id", "all-zero client_id prohibited"),
		}
	}
	if err := cmd.Sequence.Validate(); err != nil {
		return Classification{Action: ActionFatal, Err: err}
	}

	var ent clientEntry
	var exists bool
	if t != nil {
		ent, exists = t.clients[cmd.ClientID]
	}
	if exists && ent.last == 0 {
		return Classification{
			Action: ActionFatal,
			Err: model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.entry",
				"client %s has corrupt last=0", cmd.ClientID.String()),
		}
	}

	last := uint64(0)
	if exists {
		last = ent.last
	}

	if uint64(cmd.Sequence) <= last {
		// Previously accepted sequence: fetch and strictly validate retained record.
		if uint64(len(ent.records)) != ent.last {
			return Classification{
				Action: ActionFatal,
				Err: model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.missing_record",
					"client %s record slice len %d != last %d", cmd.ClientID.String(), len(ent.records), ent.last),
			}
		}
		idx := int(uint64(cmd.Sequence) - 1)
		if idx < 0 || idx >= len(ent.records) {
			return Classification{
				Action: ActionFatal,
				Err: model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.missing_record",
					"client %s sequence %d unexpectedly missing below last %d", cmd.ClientID.String(), cmd.Sequence, ent.last),
			}
		}
		orig := ent.records[idx]
		if err := validateRetainedRecord(orig, cmd.ClientID, cmd.Sequence, precedingBoundary); err != nil {
			return Classification{Action: ActionFatal, Err: err}
		}
		decoded, err := DecodeAcceptedResult(orig.ResultBytes)
		if err != nil {
			return Classification{Action: ActionFatal, Err: err}
		}
		if decoded.ClientID != cmd.ClientID || decoded.Sequence != cmd.Sequence ||
			decoded.Fingerprint != orig.Fingerprint || decoded.OriginalVersion != orig.OriginalVersion {
			return Classification{
				Action: ActionFatal,
				Err: model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.corrupt_record",
					"retained VDBRES01 binding mismatch for client %s seq %d", cmd.ClientID.String(), cmd.Sequence),
			}
		}
		if orig.Fingerprint != fp {
			return Classification{
				Action:      ActionRefuseConflict,
				RefusalCode: model.ErrRequestIDConflict,
				Fingerprint: fp,
			}
		}
		owned := orig.Clone()
		return Classification{
			Action:       ActionReplayAccepted,
			Matched:      &owned,
			CachedResult: &decoded,
			Fingerprint:  fp,
		}
	}

	// Exhausted at MaxUint64 or skipped sequence > last+1 -> ordered gap without allocating.
	if last == math.MaxUint64 || uint64(cmd.Sequence) != last+1 {
		var exp uint64
		if last < math.MaxUint64 {
			exp = last + 1
		}
		return Classification{
			Action:           ActionRefuseGap,
			RefusalCode:      model.ErrSequenceGap,
			ExpectedSequence: exp,
			Fingerprint:      fp,
		}
	}

	// Verify monotonicity of predecessor outcome version before accepting next sequence.
	if exists {
		if uint64(len(ent.records)) != ent.last {
			return Classification{
				Action: ActionFatal,
				Err: model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.missing_record",
					"client %s record slice len %d != last %d", cmd.ClientID.String(), len(ent.records), ent.last),
			}
		}
		prevRec := ent.records[len(ent.records)-1]
		if prevRec.OriginalVersion == 0 || prevRec.OriginalVersion > precedingBoundary {
			return Classification{
				Action: ActionFatal,
				Err: model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.corrupt_record",
					"client %s previous record version %d exceeds preceding boundary %d",
					cmd.ClientID.String(), prevRec.OriginalVersion, precedingBoundary),
			}
		}
	}

	return Classification{
		Action:      ActionAcceptNew,
		Fingerprint: fp,
	}
}

func validateRetainedRecord(rec Record, wantClient model.ClientID, wantSeq model.Sequence, maxBoundary uint64) error {
	if rec.Sequence != wantSeq {
		return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.corrupt_record",
			"client %s sequence mismatch: got %d want %d", wantClient.String(), rec.Sequence, wantSeq)
	}
	if rec.OriginalVersion == 0 || rec.OriginalVersion > maxBoundary {
		return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.corrupt_record",
			"client %s seq %d invalid original_version %d (boundary %d)", wantClient.String(), wantSeq, rec.OriginalVersion, maxBoundary)
	}
	if len(rec.ResultBytes) != AcceptedResultSize {
		return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.corrupt_record",
			"client %s seq %d invalid result length %d", wantClient.String(), wantSeq, len(rec.ResultBytes))
	}
	return nil
}

// ApplyNew returns a new immutable Table containing the newly accepted record without
// mutating t or sharing mutable map/slice capacity with any prior Table.
func (t *Table) ApplyNew(cmd model.UserCommand, fp model.Fingerprint, originalVersion uint64, resultBytes []byte) (*Table, error) {
	if cmd.ClientID.IsZero() {
		return nil, model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "client_id", "all-zero client_id prohibited")
	}
	if err := cmd.Sequence.Validate(); err != nil {
		return nil, err
	}
	if originalVersion == 0 {
		return nil, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "session.original_version", "original_version must be >= 1")
	}
	decoded, err := DecodeAcceptedResult(resultBytes)
	if err != nil {
		return nil, err
	}
	if decoded.ClientID != cmd.ClientID || decoded.Sequence != cmd.Sequence ||
		decoded.Fingerprint != fp || decoded.OriginalVersion != originalVersion {
		return nil, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "session.binding",
			"accepted result bytes mismatch command identity, fingerprint, or original_version")
	}

	var prevClients map[model.ClientID]clientEntry
	var prevAccepted, prevResLen uint64
	if t != nil {
		prevClients = t.clients
		prevAccepted = t.totalAccepted
		prevResLen = t.totalResultLen
	}

	oldEnt, exists := prevClients[cmd.ClientID]
	var nextRecords []Record
	if !exists {
		if uint64(cmd.Sequence) != 1 {
			return nil, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.sequence",
				"cannot insert unknown client %s at sequence %d != 1", cmd.ClientID.String(), cmd.Sequence)
		}
		nextRecords = []Record{{
			Sequence:        cmd.Sequence,
			Fingerprint:     fp,
			OriginalVersion: originalVersion,
			ResultBytes:     bytes.Clone(resultBytes),
		}}
	} else {
		if oldEnt.last == math.MaxUint64 || uint64(cmd.Sequence) != oldEnt.last+1 {
			return nil, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.sequence",
				"cannot append client %s sequence %d after last %d", cmd.ClientID.String(), cmd.Sequence, oldEnt.last)
		}
		if uint64(len(oldEnt.records)) != oldEnt.last {
			return nil, model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "session.missing_record",
				"corrupt prior session record slice length")
		}
		prevRec := oldEnt.records[len(oldEnt.records)-1]
		if originalVersion <= prevRec.OriginalVersion {
			return nil, model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.original_version",
				"non-increasing original_version %d <= previous %d", originalVersion, prevRec.OriginalVersion)
		}
		// Allocate exact len+1 backing array so prior immutable Tables never share spare capacity.
		nextRecords = make([]Record, len(oldEnt.records)+1)
		copy(nextRecords, oldEnt.records)
		nextRecords[len(oldEnt.records)] = Record{
			Sequence:        cmd.Sequence,
			Fingerprint:     fp,
			OriginalVersion: originalVersion,
			ResultBytes:     bytes.Clone(resultBytes),
		}
	}

	nextClients := make(map[model.ClientID]clientEntry, len(prevClients)+1)
	for k, v := range prevClients {
		nextClients[k] = v
	}
	nextClients[cmd.ClientID] = clientEntry{
		last:    uint64(cmd.Sequence),
		records: nextRecords,
	}

	if prevAccepted == math.MaxUint64 || uint64(len(resultBytes)) > math.MaxUint64-prevResLen {
		return nil, model.NewError(model.ErrLimitExceeded, model.CategoryValidation, "session.stats", "session stats arithmetic overflow")
	}
	return &Table{
		clients:        nextClients,
		totalAccepted:  prevAccepted + 1,
		totalResultLen: prevResLen + uint64(len(resultBytes)),
	}, nil
}

// ClientSnapshot represents one client's sorted contiguous accepted prefix at a boundary cutoff.
type ClientSnapshot struct {
	ClientID model.ClientID
	Last     uint64
	Records  []Record // strictly ascending sequences 1..Last with OriginalVersion <= cutoff
}

// VisitAt iterates over every client having at least one accepted record with OriginalVersion <= cutoff,
// strictly ordered by unsigned lexicographic 16-byte ClientID, passing cloned owned records to fn.
func (t *Table) VisitAt(cutoff uint64, fn func(ClientSnapshot) error) error {
	if fn == nil {
		return model.NewError(model.ErrInvalidCommand, model.CategoryValidation, "visitor", "session visitor must not be nil")
	}
	if t == nil || len(t.clients) == 0 || cutoff == 0 {
		return nil
	}
	ids := make([]model.ClientID, 0, len(t.clients))
	for id := range t.clients {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool {
		return bytes.Compare(ids[i][:], ids[j][:]) < 0
	})
	for _, id := range ids {
		ent := t.clients[id]
		if uint64(len(ent.records)) != ent.last {
			return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.missing_record",
				"client %s record count %d != last %d", id.String(), len(ent.records), ent.last)
		}
		// OriginalVersions strictly increase per client, so binary search finds the exact cutoff prefix.
		count := sort.Search(len(ent.records), func(i int) bool {
			return ent.records[i].OriginalVersion > cutoff
		})
		if count == 0 {
			continue
		}
		recs := make([]Record, count)
		for i := 0; i < count; i++ {
			recs[i] = ent.records[i].Clone()
		}
		if err := fn(ClientSnapshot{
			ClientID: id,
			Last:     uint64(count),
			Records:  recs,
		}); err != nil {
			return err
		}
	}
	return nil
}

// StatsAt computes exact aggregate session counts at historical cutoff version <= current boundary.
func (t *Table) StatsAt(cutoff uint64) (Stats, error) {
	var st Stats
	err := t.VisitAt(cutoff, func(cs ClientSnapshot) error {
		st.SessionCount++
		st.AcceptedRecordCount += uint64(len(cs.Records))
		for _, r := range cs.Records {
			st.CanonicalResultBytes += uint64(len(r.ResultBytes))
		}
		return nil
	})
	if err != nil {
		return Stats{}, err
	}
	return st, nil
}

// ValidateFull verifies all contiguous session invariants across the entire Table
// (global uniqueness of OriginalVersion, per-client monotonic sequences/versions, valid VDBRES01).
func (t *Table) ValidateFull(boundary uint64) error {
	if t == nil {
		return nil
	}
	seenVersions := make(map[uint64]model.ClientID, t.totalAccepted)
	var totalRecs, totalRes uint64
	for id, ent := range t.clients {
		if id.IsZero() {
			return model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "session.client_id", "zero client_id in session table")
		}
		if ent.last == 0 || uint64(len(ent.records)) != ent.last {
			return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.missing_record",
				"client %s last=%d len=%d inconsistent", id.String(), ent.last, len(ent.records))
		}
		var prevVer uint64
		for i, rec := range ent.records {
			wantSeq := model.Sequence(uint64(i) + 1)
			if err := validateRetainedRecord(rec, id, wantSeq, boundary); err != nil {
				return err
			}
			if rec.OriginalVersion <= prevVer {
				return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.original_version",
					"client %s seq %d original_version %d <= previous %d", id.String(), wantSeq, rec.OriginalVersion, prevVer)
			}
			if owner, dup := seenVersions[rec.OriginalVersion]; dup {
				return model.FormatCodedError(model.ErrInvariantViolation, model.CategoryInternal, "session.original_version",
					"duplicate original_version %d shared by %s and %s", rec.OriginalVersion, owner.String(), id.String())
			}
			seenVersions[rec.OriginalVersion] = id
			prevVer = rec.OriginalVersion
			dec, err := DecodeAcceptedResult(rec.ResultBytes)
			if err != nil {
				return err
			}
			if dec.ClientID != id || dec.Sequence != wantSeq || dec.Fingerprint != rec.Fingerprint || dec.OriginalVersion != rec.OriginalVersion {
				return model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "session.corrupt_record",
					fmt.Sprintf("client %s seq %d VDBRES01 mismatch", id.String(), wantSeq))
			}
			totalRecs++
			totalRes += uint64(len(rec.ResultBytes))
		}
	}
	if totalRecs != t.totalAccepted || totalRes != t.totalResultLen {
		return model.NewError(model.ErrInvariantViolation, model.CategoryInternal, "session.stats", "cached session stats mismatch full table scan")
	}
	return nil
}

// CorruptForTest returns a cloned Table with one retained record intentionally altered
// for whitebox negative testing (P08-SEM-10). Production code must never call this.
func (t *Table) CorruptForTest(clientID model.ClientID, mode string) *Table {
	out := make(map[model.ClientID]clientEntry, len(t.clients))
	for k, v := range t.clients {
		recs := make([]Record, len(v.records))
		for i, r := range v.records {
			recs[i] = r.Clone()
		}
		out[k] = clientEntry{last: v.last, records: recs}
	}
	if ent, ok := out[clientID]; ok {
		switch mode {
		case "drop_last_record":
			if len(ent.records) > 0 {
				ent.records = ent.records[:len(ent.records)-1]
			}
		case "corrupt_fingerprint":
			if len(ent.records) > 0 {
				ent.records[0].Fingerprint[0] ^= 0xff
			}
		case "corrupt_result_sequence":
			if len(ent.records) > 0 && len(ent.records[0].ResultBytes) == AcceptedResultSize {
				ent.records[0].ResultBytes[35] ^= 0xff
			}
		case "corrupt_result_magic":
			if len(ent.records) > 0 && len(ent.records[0].ResultBytes) == AcceptedResultSize {
				ent.records[0].ResultBytes[0] = 'X'
			}
		}
		out[clientID] = ent
	}
	return &Table{
		clients:        out,
		totalAccepted:  t.totalAccepted,
		totalResultLen: t.totalResultLen,
	}
}
