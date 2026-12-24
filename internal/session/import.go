package session

import (
	"bytes"
	"fmt"

	"veritydb/internal/model"
)

// NewTableFromSnapshots constructs an immutable, deeply owned session Table from validated
// strictly ascending ClientSnapshot slices at exact cutoff boundary.
func NewTableFromSnapshots(boundary uint64, snaps []ClientSnapshot) (*Table, error) {
	if len(snaps) == 0 {
		return NewTable(), nil
	}
	clients := make(map[model.ClientID]clientEntry, len(snaps))
	seenVersions := make(map[uint64]model.ClientID)
	var prevID model.ClientID
	var totalAccepted uint64
	var totalResultLen uint64

	for i, cs := range snaps {
		if cs.ClientID.IsZero() {
			return nil, model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.import.client_id",
				"all-zero client_id in session snapshot")
		}
		if i > 0 && bytes.Compare(cs.ClientID[:], prevID[:]) <= 0 {
			return nil, model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.import.order",
				"session client IDs must be strictly ascending unsigned byte order")
		}
		prevID = cs.ClientID
		if cs.Last == 0 || uint64(len(cs.Records)) != cs.Last {
			return nil, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "session.import.last",
				"client %s last sequence %d != record count %d", cs.ClientID.String(), cs.Last, len(cs.Records))
		}
		recs := make([]Record, len(cs.Records))
		var prevVer uint64
		for j, r := range cs.Records {
			wantSeq := model.Sequence(uint64(j) + 1)
			if err := validateRetainedRecord(r, cs.ClientID, wantSeq, boundary); err != nil {
				return nil, err
			}
			if r.OriginalVersion <= prevVer {
				return nil, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "session.import.version",
					"client %s seq %d original_version %d <= previous %d", cs.ClientID.String(), wantSeq, r.OriginalVersion, prevVer)
			}
			if owner, dup := seenVersions[r.OriginalVersion]; dup {
				return nil, model.FormatCodedError(model.ErrCorruption, model.CategoryCorruption, "session.import.version",
					"duplicate original_version %d across %s and %s", r.OriginalVersion, owner.String(), cs.ClientID.String())
			}
			dec, err := DecodeAcceptedResult(r.ResultBytes)
			if err != nil {
				return nil, err
			}
			if dec.ClientID != cs.ClientID || dec.Sequence != wantSeq || dec.Fingerprint != r.Fingerprint || dec.OriginalVersion != r.OriginalVersion {
				return nil, model.NewError(model.ErrCorruption, model.CategoryCorruption, "session.import.result",
					fmt.Sprintf("client %s seq %d embedded VDBRES01 mismatches parent record", cs.ClientID.String(), wantSeq))
			}
			seenVersions[r.OriginalVersion] = cs.ClientID
			prevVer = r.OriginalVersion
			recs[j] = r.Clone()
			totalAccepted++
			totalResultLen += uint64(len(r.ResultBytes))
		}
		clients[cs.ClientID] = clientEntry{last: cs.Last, records: recs}
	}

	return &Table{
		clients:        clients,
		totalAccepted:  totalAccepted,
		totalResultLen: totalResultLen,
	}, nil
}
