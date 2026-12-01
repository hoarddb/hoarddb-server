package wire

import (
	"bytes"
	"encoding/hex"
	"errors"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestPositionBatchLayoutsAreTheRegistryBytes pins POSITION_BATCH_QUERY (0x2F) and
// POSITION_BATCH_REPLY (0x30) to the bytes conventions 6.1 gives them (BUG-0973): the query is
// HANDOFF_REQ's bitmap, the reply [count:2] then count x [slot:2][state:1][appliedPos:16].
func TestPositionBatchLayoutsAreTheRegistryBytes(t *testing.T) {
	query, err := EncodePositionBatchQuery(PositionBatchQuery{Bitmap: []byte{0x05, 0x80}}) // slots 0, 2, 15
	if err != nil {
		t.Fatal(err)
	}
	if got, want := hex.EncodeToString(query), "00020580"; got != want {
		t.Fatalf("POSITION_BATCH_QUERY = %s, want %s", got, want)
	}
	reply, err := EncodePositionBatchReply([]PositionBatchEntry{
		{Slot: 0, State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 3, Seq: 9}},
		{Slot: 2, State: PositionBatchReplaying},
		{Slot: 15, State: PositionStateRetired, AppliedPos: cluster.Position{Epoch: 1, Seq: 0x0102}},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := "0003" +
		"0000" + "02" + "0000000000000003" + "0000000000000009" +
		"0002" + "00" + "0000000000000000" + "0000000000000000" +
		"000f" + "03" + "0000000000000001" + "0000000000000102"
	if got := hex.EncodeToString(reply); got != want {
		t.Fatalf("POSITION_BATCH_REPLY =\n%s, want\n%s", got, want)
	}
	if channel, ok := transport.KindChannel(kindPositionBatchQuery); !ok || channel != transport.ChannelData || kindPositionBatchQuery != 0x2F {
		t.Fatalf("POSITION_BATCH_QUERY is kind 0x%02x on %v (%v), want 0x2F on the data channel", kindPositionBatchQuery, channel, ok)
	}
	if channel, ok := transport.KindChannel(kindPositionBatchReply); !ok || channel != transport.ChannelData || kindPositionBatchReply != 0x30 {
		t.Fatalf("POSITION_BATCH_REPLY is kind 0x%02x on %v (%v), want 0x30 on the data channel", kindPositionBatchReply, channel, ok)
	}
}

func TestPositionBatchRoundTrips(t *testing.T) {
	slots := []uint16{1, 7, 4000, 8191}
	query, err := EncodePositionBatchQuery(PositionBatchQuery{Bitmap: BitmapOfSlots(slots)})
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodePositionBatchQuery(query)
	if err != nil {
		t.Fatal(err)
	}
	if got := SlotsOfBitmap(decoded.Bitmap); !equalSlots(got, slots) {
		t.Fatalf("query slots = %v, want %v", got, slots)
	}
	entries := make([]PositionBatchEntry, len(slots))
	for i, slot := range slots {
		entries[i] = PositionBatchEntry{Slot: slot, State: uint8(i%4) + 1, AppliedPos: cluster.Position{Epoch: uint64(i), Seq: uint64(slot)}}
	}
	raw, err := EncodePositionBatchReply(entries)
	if err != nil {
		t.Fatal(err)
	}
	back, err := DecodePositionBatchReply(raw)
	if err != nil {
		t.Fatal(err)
	}
	if len(back) != len(entries) {
		t.Fatalf("decoded %d entries, want %d", len(back), len(entries))
	}
	for i := range entries {
		if back[i] != entries[i] {
			t.Fatalf("entry %d = %+v, want %+v", i, back[i], entries[i])
		}
	}
	// A whole database is the largest batch: 8192 entries, far under a frame.
	all := make([]PositionBatchEntry, barrierSlots)
	for slot := range all {
		all[slot] = PositionBatchEntry{Slot: uint16(slot), State: PositionStateReady}
	}
	raw, err = EncodePositionBatchReply(all)
	if err != nil {
		t.Fatal(err)
	}
	if len(raw) != 2+barrierSlots*positionBatchEntrySize || len(raw) > transport.MaxFrameLength {
		t.Fatalf("a full batch reply is %d bytes", len(raw))
	}
	if _, err := DecodePositionBatchReply(raw); err != nil {
		t.Fatalf("a full batch reply does not decode: %v", err)
	}
}

func equalSlots(a, b []uint16) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestPositionBatchCodecRefusesWhatItCannotRead(t *testing.T) {
	entry := func(slot uint16, state uint8) []byte {
		raw, err := EncodePositionBatchReply([]PositionBatchEntry{{Slot: slot, State: state}})
		if err != nil {
			t.Fatal(err)
		}
		return raw[2:]
	}
	twoEntries := append(append([]byte{0, 2}, entry(5, PositionStateReady)...), entry(9, PositionStateReady)...)
	cases := map[string][]byte{
		"empty":                {},
		"count only":           {0, 1},
		"zero entries":         {0, 0},
		"count above entries":  append([]byte{0, 3}, twoEntries[2:]...),
		"trailing bytes":       append(bytes.Clone(twoEntries), 0),
		"slots not ascending":  append(append([]byte{0, 2}, entry(9, PositionStateReady)...), entry(5, PositionStateReady)...),
		"slot repeated":        append(append([]byte{0, 2}, entry(5, PositionStateReady)...), entry(5, PositionStateReady)...),
		"state above retiring": append([]byte{0, 1}, func() []byte { e := entry(5, PositionStateReady); e[2] = 5; return e }()...),
		"slot above the last":  append([]byte{0, 1}, func() []byte { e := entry(5, PositionStateReady); e[0], e[1] = 0x20, 0x00; return e }()...),
	}
	for name, body := range cases {
		if _, err := DecodePositionBatchReply(body); err == nil {
			t.Errorf("%s: POSITION_BATCH_REPLY %x decoded", name, body)
		}
	}
	for name, body := range map[string][]byte{
		"empty":          {},
		"empty bitmap":   {0, 0},
		"short bitmap":   {0, 2, 1},
		"trailing bytes": {0, 1, 1, 0},
		"too long":       append([]byte{0x04, 0x01}, make([]byte, 1025)...),
	} {
		if _, err := DecodePositionBatchQuery(body); err == nil {
			t.Errorf("%s: POSITION_BATCH_QUERY %x decoded", name, body)
		}
	}
	if _, err := EncodePositionBatchReply(nil); err == nil {
		t.Error("an empty POSITION_BATCH_REPLY encoded")
	}
	if _, err := EncodePositionBatchQuery(PositionBatchQuery{}); err == nil {
		t.Error("a POSITION_BATCH_QUERY with no slot encoded")
	}
}

// TestMatchPositionBatchRefusesAPartialAnswer: a reply is taken only when it names exactly the
// slots asked. One that leaves a slot out, or adds one, is a peer bug, and no slot of it is used.
func TestMatchPositionBatchRefusesAPartialAnswer(t *testing.T) {
	asked := []uint16{3, 8, 11}
	full := []PositionBatchEntry{{Slot: 3, State: 2}, {Slot: 8, State: 2}, {Slot: 11, State: 2}}
	if err := matchPositionBatch(asked, full); err != nil {
		t.Fatalf("an exact answer was refused: %v", err)
	}
	for name, entries := range map[string][]PositionBatchEntry{
		"missing a slot":  full[:2],
		"an extra slot":   append(append([]PositionBatchEntry(nil), full...), PositionBatchEntry{Slot: 12, State: 2}),
		"another slot":    {{Slot: 3, State: 2}, {Slot: 9, State: 2}, {Slot: 11, State: 2}},
		"nothing at all":  nil,
		"slots reordered": {{Slot: 8, State: 2}, {Slot: 3, State: 2}, {Slot: 11, State: 2}},
	} {
		err := matchPositionBatch(asked, entries)
		if err == nil {
			t.Errorf("%s: a partial answer was taken", name)
			continue
		}
		if !strings.Contains(err.Error(), "asked") {
			t.Errorf("%s: the refusal %q does not say what was asked", name, err)
		}
		var coded *cluster.Error
		if !errors.As(err, &coded) || coded.Code != cluster.CodeInvalidArgument {
			t.Errorf("%s: the refusal is not INVALID_ARGUMENT: %v", name, err)
		}
	}
}

// TestABuildFromBeforeThePositionBatchIsRefused: a node of an earlier build of this line does not
// serve POSITION_BATCH_QUERY, so a restarted node of this build would keep its pairs held against
// it. The two must refuse each other at the handshake instead (owner 2026-11-28: a mixed-version
// cluster refuses), which the state-level range does only when the batch came with its own level
// (cluster.LevelPositionBatch): a build at the level below it must not overlap this one. The range
// is derived from the constants, so a re-bump of the batch keeps the test true.
// [BREAK: give the batch no level of its own (leave cluster.StateLevel at the level before it)]
func TestABuildFromBeforeThePositionBatchIsRefused(t *testing.T) {
	if cluster.StateLevel < cluster.LevelPositionBatch {
		t.Fatalf("this build is level %d, below the level %d that brought the position batch", cluster.StateLevel, cluster.LevelPositionBatch)
	}
	below := cluster.LevelPositionBatch - 1
	before := cluster.StateRange{Min: min(cluster.MinStateLevel(), below), Max: below, Writes: below}
	if cluster.BuildStateRange().Overlaps(before) {
		t.Fatalf("this build (%+v) and a build from before POSITION_BATCH_QUERY (%+v) accept each other's connections", cluster.BuildStateRange(), before)
	}
}

// TestBatchEntryForFailsClosed is review F3: the consumers of a batch reply (the Tick's askBatch and
// the coalescer) read a slot's entry through batchEntryFor, which refuses a reply too short for the
// slot or whose entry names another slot, instead of indexing on the trust that matchPositionBatch
// ran first.
// [BREAK: return entries[index] without checking its length and its slot]
func TestBatchEntryForFailsClosed(t *testing.T) {
	asked := []uint16{3, 8, 11}
	full := []PositionBatchEntry{{Slot: 3, State: 2}, {Slot: 8, State: 3}, {Slot: 11, State: 2}}
	if entry, err := batchEntryFor(asked, full, 8); err != nil || entry != full[1] {
		t.Fatalf("slot 8 of an exact reply: %+v, %v", entry, err)
	}
	for name, tc := range map[string]struct {
		entries []PositionBatchEntry
		slot    uint16
	}{
		"reply shorter than the slot's index": {entries: full[:2], slot: 11},
		"no entries at all":                   {entries: nil, slot: 3},
		"entry names another slot":            {entries: []PositionBatchEntry{{Slot: 3}, {Slot: 9}, {Slot: 11}}, slot: 8},
		"slot never asked":                    {entries: full, slot: 5},
	} {
		entry, err := batchEntryFor(asked, tc.entries, tc.slot)
		if err == nil {
			t.Errorf("%s: took %+v", name, entry)
			continue
		}
		var coded *cluster.Error
		if !errors.As(err, &coded) || coded.Code != cluster.CodeInvalidArgument || !strings.Contains(err.Error(), "POSITION_BATCH_REPLY") {
			t.Errorf("%s: the refusal is not an INVALID_ARGUMENT naming the reply: %v", name, err)
		}
	}
}
