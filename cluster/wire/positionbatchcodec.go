package wire

import (
	"encoding/binary"
	"fmt"
	"slices"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// PositionBatchQuery is POSITION_BATCH_QUERY (kind 0x2F): [bitmapLen:2][slotBitmap], the bitmap
// of HANDOFF_REQ. The database is the envelope's. A restart-held node asks each peer once per
// database for every pair it is about to prove, instead of once per pair (BUG-0973).
type PositionBatchQuery struct {
	Bitmap []byte
}

// PositionBatchEntry is one slot of a POSITION_BATCH_REPLY: what POSITION_REPLY answers for that
// pair, without the cursor nobody reads.
type PositionBatchEntry struct {
	Slot       uint16
	State      uint8
	AppliedPos cluster.Position
}

// PositionBatchReplaying is the entry state of a pair whose boot replay has not finished: the
// peer gives no position for it, as a POSITION_QUERY for it is answered with an error. It is not
// a slot-record state of conv section 12.
const PositionBatchReplaying uint8 = 0

// positionBatchEntrySize is [slot:2][state:1][appliedPos:16].
const positionBatchEntrySize = 2 + 1 + positionSize

// EncodePositionBatchQuery returns the body of a POSITION_BATCH_QUERY.
func EncodePositionBatchQuery(msg PositionBatchQuery) ([]byte, error) {
	if err := checkBitmap(len(msg.Bitmap)); err != nil {
		return nil, err
	}
	return appendBitmap(make([]byte, 0, 2+len(msg.Bitmap)), msg.Bitmap), nil
}

// DecodePositionBatchQuery reads a POSITION_BATCH_QUERY body.
func DecodePositionBatchQuery(body []byte) (PositionBatchQuery, error) {
	bitmap, rest, err := cutBitmap(body)
	if err != nil {
		return PositionBatchQuery{}, err
	}
	if len(rest) != 0 {
		return PositionBatchQuery{}, trailingBytes("POSITION_BATCH_QUERY", len(rest))
	}
	return PositionBatchQuery{Bitmap: bitmap}, nil
}

func checkBatchState(state uint8) error {
	if state > PositionStateRetiring {
		return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: fmt.Sprintf(
			"a POSITION_BATCH_REPLY entry state is 0 replaying, 1 seeding, 2 ready, 3 retired or 4 retiring and this one is %d. The reply was dropped", state)}
	}
	return nil
}

// EncodePositionBatchReply returns the body of a POSITION_BATCH_REPLY. The entries are in
// ascending slot order, one per slot the query named.
func EncodePositionBatchReply(entries []PositionBatchEntry) ([]byte, error) {
	if len(entries) == 0 || len(entries) > barrierSlots {
		return nil, &cluster.Error{Code: cluster.CodeInvalidArgument, Message: fmt.Sprintf(
			"a POSITION_BATCH_REPLY holds 1 to %d entries, got %d", barrierSlots, len(entries))}
	}
	out := binary.BigEndian.AppendUint16(make([]byte, 0, 2+len(entries)*positionBatchEntrySize), uint16(len(entries)))
	for i, entry := range entries {
		if err := checkSlotNumber(entry.Slot); err != nil {
			return nil, err
		}
		if err := checkBatchState(entry.State); err != nil {
			return nil, err
		}
		if i > 0 && entry.Slot <= entries[i-1].Slot {
			return nil, unorderedBatch(entries[i-1].Slot, entry.Slot)
		}
		out = binary.BigEndian.AppendUint16(out, entry.Slot)
		out = append(out, entry.State)
		out = cluster.AppendPosition(out, entry.AppliedPos)
	}
	return out, nil
}

// DecodePositionBatchReply reads a POSITION_BATCH_REPLY body. The count is checked against
// the body before anything is allocated.
func DecodePositionBatchReply(body []byte) ([]PositionBatchEntry, error) {
	if len(body) < 2 {
		return nil, shortBody("entry count", 2, len(body))
	}
	count := int(binary.BigEndian.Uint16(body))
	body = body[2:]
	if count == 0 || count > barrierSlots {
		return nil, &cluster.Error{Code: cluster.CodeInvalidArgument, Message: fmt.Sprintf(
			"a POSITION_BATCH_REPLY holds 1 to %d entries and this one says %d. The reply was dropped", barrierSlots, count)}
	}
	if want := count * positionBatchEntrySize; len(body) != want {
		if len(body) < want {
			return nil, shortBody("entries", want, len(body))
		}
		return nil, trailingBytes("POSITION_BATCH_REPLY", len(body)-want)
	}
	entries := make([]PositionBatchEntry, count)
	for i := range entries {
		raw := body[i*positionBatchEntrySize : (i+1)*positionBatchEntrySize]
		applied, err := cluster.DecodePosition(raw[3:])
		if err != nil {
			return nil, fmt.Errorf("reading POSITION_BATCH_REPLY entry %d: %w", i, err)
		}
		entry := PositionBatchEntry{Slot: binary.BigEndian.Uint16(raw), State: raw[2], AppliedPos: applied}
		if err := checkSlotNumber(entry.Slot); err != nil {
			return nil, err
		}
		if err := checkBatchState(entry.State); err != nil {
			return nil, err
		}
		if i > 0 && entry.Slot <= entries[i-1].Slot {
			return nil, unorderedBatch(entries[i-1].Slot, entry.Slot)
		}
		entries[i] = entry
	}
	return entries, nil
}

func unorderedBatch(previous, slot uint16) error {
	return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: fmt.Sprintf(
		"a POSITION_BATCH_REPLY lists slot %d after slot %d: its slots are strictly ascending. The reply was dropped", slot, previous)}
}

// matchPositionBatch refuses a reply that does not name exactly the slots asked, in the order
// asked (ascending). A partial answer is never taken for the slots it does name: a peer that
// sends one has a bug, and its other entries are no better evidence than the missing ones.
func matchPositionBatch(asked []uint16, entries []PositionBatchEntry) error {
	matches := len(asked) == len(entries)
	for i := 0; matches && i < len(asked); i++ {
		matches = entries[i].Slot == asked[i]
	}
	if matches {
		return nil
	}
	return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: fmt.Sprintf(
		"a POSITION_BATCH_REPLY answered %d slots when %d were asked, or other slots than the ones asked: no entry of it is used, and the pairs keep their hold until they are asked again. A node that sends this has a bug, so report it with its version",
		len(entries), len(asked))}
}

// batchEntryFor is the entry of a POSITION_BATCH_REPLY for slot, asked in slots (ascending). It
// refuses a slot that was not asked, a reply too short for its place and an entry that names
// another slot, so a consumer never indexes a reply on the trust that matchPositionBatch ran first.
func batchEntryFor(slots []uint16, entries []PositionBatchEntry, slot uint16) (PositionBatchEntry, error) {
	index, asked := slices.BinarySearch(slots, slot)
	if asked && index < len(entries) && entries[index].Slot == slot {
		return entries[index], nil
	}
	return PositionBatchEntry{}, &cluster.Error{Code: cluster.CodeInvalidArgument, Message: fmt.Sprintf(
		"a POSITION_BATCH_REPLY of %d entries for %d slots asked holds no entry for slot %d where one was expected: no entry of it is used for that slot. A node that sends this has a bug, so report it with its version",
		len(entries), len(slots), slot)}
}
