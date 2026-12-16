package wire

import (
	"context"
	"encoding/binary"
	"errors"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestDumpPinKindsAreTheSpecsBytes pins trap T13: DUMP_PIN and DUMP_PIN_REPLY are 0x37 and 0x38 on
// the data channel.
func TestDumpPinKindsAreTheSpecsBytes(t *testing.T) {
	if transport.KindDumpPin != 0x37 || transport.KindDumpPinReply != 0x38 {
		t.Fatalf("dump pin kinds are 0x%02x and 0x%02x, want 0x37 and 0x38", transport.KindDumpPin, transport.KindDumpPinReply)
	}
	for _, kind := range []byte{transport.KindDumpPin, transport.KindDumpPinReply} {
		if channel, ok := transport.KindChannel(kind); !ok || channel != transport.ChannelData {
			t.Fatalf("kind 0x%02x is on channel %v (registered %v), want the data channel", kind, channel, ok)
		}
	}
}

func TestDumpPinCodecRoundTripAndStrict(t *testing.T) {
	id := dumpID(0xA7)
	requests := []DumpPinRequest{
		{Op: DumpPinOpen, ID: id, Epoch: 12, User: "alice", DBs: []uint64{3, 9, 1 << 40}},
		{Op: DumpPinOpen, ID: id, Epoch: 1, DBs: []uint64{5}},
		{Op: DumpPinTouch, ID: id, Epoch: 12},
		{Op: DumpPinClose, ID: id, Epoch: 13},
	}
	for _, want := range requests {
		body, err := EncodeDumpPin(want)
		if err != nil {
			t.Fatalf("encoding %+v: %v", want, err)
		}
		got, err := DecodeDumpPin(body)
		if err != nil {
			t.Fatalf("decoding %+v: %v", want, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("DUMP_PIN round trip: got %+v, want %+v", got, want)
		}
	}
	open, err := EncodeDumpPin(requests[0])
	if err != nil {
		t.Fatal(err)
	}
	// [op:1][id:16][epoch:8][userLen:1][user][dbCount:2][db:8]*
	if len(open) != 1+16+8+1+5+2+3*8 || open[0] != 1 || open[25] != 5 || binary.BigEndian.Uint16(open[31:]) != 3 {
		t.Fatalf("the open's bytes are not the spec's layout: % x", open)
	}

	encodeRefusals := []struct {
		name string
		req  DumpPinRequest
		says string
	}{
		{"a user over 255 bytes", DumpPinRequest{Op: DumpPinOpen, ID: id, User: strings.Repeat("u", 256), DBs: []uint64{1}}, "user"},
		{"an open with no databases", DumpPinRequest{Op: DumpPinOpen, ID: id}, "database"},
		{"unsorted databases", DumpPinRequest{Op: DumpPinOpen, ID: id, DBs: []uint64{9, 3}}, "database"},
		{"a duplicate database", DumpPinRequest{Op: DumpPinOpen, ID: id, DBs: []uint64{3, 3}}, "database"},
		{"an unknown op", DumpPinRequest{Op: 4, ID: id}, "op"},
		{"a touch with a user", DumpPinRequest{Op: DumpPinTouch, ID: id, User: "alice"}, "touch"},
		{"a close with databases", DumpPinRequest{Op: DumpPinClose, ID: id, DBs: []uint64{1}}, "close"},
	}
	for _, tc := range encodeRefusals {
		if _, err := EncodeDumpPin(tc.req); err == nil || !strings.Contains(err.Error(), tc.says) {
			t.Errorf("encoding %s: got %v, want a refusal naming %q", tc.name, err, tc.says)
		}
	}

	raw := func(op byte, user string, dbs ...uint64) []byte {
		body := append([]byte{op}, id[:]...)
		body = binary.BigEndian.AppendUint64(body, 12)
		body = append(body, byte(len(user)))
		body = append(body, user...)
		body = binary.BigEndian.AppendUint16(body, uint16(len(dbs)))
		for _, db := range dbs {
			body = binary.BigEndian.AppendUint64(body, db)
		}
		return body
	}
	decodeRefusals := []struct {
		name string
		body []byte
		says string
	}{
		{"an unknown op", raw(4, ""), "op"},
		{"op 0", raw(0, ""), "op"},
		{"an open with no databases", raw(1, "alice"), "database"},
		{"unsorted databases", raw(1, "alice", 9, 3), "database"},
		{"a duplicate database", raw(1, "alice", 3, 3), "database"},
		{"a user that is not UTF-8", raw(1, "\xff\xfe", 3), "user"},
		{"a touch with a user", raw(2, "alice"), "touch"},
		{"a close with databases", raw(3, "", 1), "close"},
		{"a trailing byte", append(raw(1, "alice", 3), 0), "after its last field"},
		{"a short body", raw(1, "alice", 3)[:20], "more bytes"},
	}
	for _, tc := range decodeRefusals {
		_, err := DecodeDumpPin(tc.body)
		if err == nil || !errors.Is(err, errPeerBody) || !strings.Contains(err.Error(), tc.says) {
			t.Errorf("decoding %s: got %v, want a peer refusal naming %q", tc.name, err, tc.says)
		}
	}

	replies := []DumpPinReply{
		{ExpiresMs: 1_799_000, IdleMs: 60_000, Pin: DumpPinHeld},
		{Pin: DumpPinClosed},
		{},
		{Refusal: &cluster.Error{Code: cluster.CodeUnavailable, Message: "node n2 already holds 4 dump snapshots"}},
	}
	for _, want := range replies {
		got, err := DecodeDumpPinReply(EncodeDumpPinReply(want))
		if err != nil {
			t.Fatalf("decoding the reply %+v: %v", want, err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("DUMP_PIN_REPLY round trip: got %+v, want %+v", got, want)
		}
	}
	answered := EncodeDumpPinReply(replies[0])
	if len(answered) != 1+8+4+1 || answered[0] != 0 || answered[13] != 1 {
		t.Fatalf("the answered reply's bytes are not the spec's layout: % x", answered)
	}
	if closed := EncodeDumpPinReply(replies[1]); closed[13] != 2 {
		t.Fatalf("a closed pin's reply carries pin byte %d, want 2", closed[13])
	}
	pinOf := map[string]struct {
		answer dumpPinAnswer
		want   DumpPinState
	}{
		"an open or a touch":        {dumpPinAnswer{Held: true}, DumpPinHeld},
		"a close that ended a pin":  {dumpPinAnswer{Closed: true}, DumpPinClosed},
		"a close of an id not held": {dumpPinAnswer{}, DumpPinNone},
	}
	for name, tc := range pinOf {
		reply, err := dumpPinReplyOf(tc.answer, nil)
		if err != nil || reply.Pin != tc.want {
			t.Errorf("the reply to %s carries pin %d (%v), want %d", name, reply.Pin, err, tc.want)
		}
	}
	replyRefusals := []struct {
		name string
		body []byte
		says string
	}{
		{"an unknown status", []byte{2}, "status"},
		{"a pin byte of 3", append(append([]byte{0}, make([]byte, 12)...), 3), "pin"},
		{"expires_ms with its top bit set", append(append([]byte{0, 0x80}, make([]byte, 11)...), 1), "expires_ms"},
		{"idle_ms with its top bit set", append(append([]byte{0}, append(make([]byte, 8), 0x80, 0, 0, 0)...), 1), "idle_ms"},
		{"a trailing byte", append(slices.Clone(answered), 0), "after its last field"},
		{"a short answer", answered[:5], "more bytes"},
	}
	for _, tc := range replyRefusals {
		_, err := DecodeDumpPinReply(tc.body)
		if err == nil || !errors.Is(err, errPeerBody) || !strings.Contains(err.Error(), tc.says) {
			t.Errorf("decoding a reply with %s: got %v, want a peer refusal naming %q", tc.name, err, tc.says)
		}
	}
}

// TestDumpPinPeerKindRefusedBelowVersion8 is the receiver's half of the version gate (spec 4.1): a
// hand-built DUMP_PIN to a node at cluster version 7 is refused with RequireFeature's words and pins
// nothing. The same frame once the cluster is finalized to 8 opens a pin, which is the control.
func TestDumpPinPeerKindRefusedBelowVersion8(t *testing.T) {
	below := cluster.FeatureDumpSnapshot.Level - 1
	dir := filepath.Join(t.TempDir(), "ring")
	ru1Close(t, ru1MustOpen(t, dir, ru1Range(below, below, below), nil))
	node := ru1MustOpen(t, dir, ru1Range(below, cluster.StateLevel, below), nil)
	defer ru1Close(t, node)
	if _, err := node.CreateDatabaseRF(context.Background(), u30iDB, 1); err != nil {
		t.Fatalf("CreateDatabaseRF: %v", err)
	}
	dbID, found := node.topology.DatabaseID(u30iDB)
	if !found {
		t.Fatalf("database %q not found after it was created", u30iDB)
	}
	frame := func() transport.Message {
		body, err := EncodeDumpPin(DumpPinRequest{Op: DumpPinOpen, ID: dumpID(1), Epoch: node.topology.Committed(), DBs: []uint64{dbID}})
		if err != nil {
			t.Fatal(err)
		}
		return transport.Message{Env: transport.Envelope{Version: transport.EnvelopeVersion, Kind: transport.KindDumpPin, Epoch: node.topology.Committed()}, Body: body}
	}
	send := func() DumpPinReply {
		t.Helper()
		answer, err := node.serveData(context.Background(), transport.Handshake{NodeID: "n2"}, frame())
		if err != nil {
			t.Fatalf("serving DUMP_PIN: %v", err)
		}
		if answer.Env.Kind != transport.KindDumpPinReply {
			t.Fatalf("DUMP_PIN answered kind 0x%02x, want DUMP_PIN_REPLY", answer.Env.Kind)
		}
		reply, err := DecodeDumpPinReply(answer.Body)
		if err != nil {
			t.Fatalf("decoding the reply: %v", err)
		}
		return reply
	}

	broken := frame()
	broken.Body = []byte{9}
	if answer, err := node.serveData(context.Background(), transport.Handshake{NodeID: "n2"}, broken); err != nil {
		t.Fatalf("a malformed DUMP_PIN at version %d was refused as a bad body (%v); the version is checked first", below, err)
	} else if reply, err := DecodeDumpPinReply(answer.Body); err != nil || reply.Refusal == nil || reply.Refusal.Code != cluster.CodeInvalidArgument {
		t.Fatalf("a malformed DUMP_PIN at version %d answered %+v (%v), want the version refusal", below, reply, err)
	}

	reply := send()
	var gate *cluster.Error
	if !errors.As(cluster.RequireFeature(below, cluster.FeatureDumpSnapshot), &gate) {
		t.Fatal("RequireFeature does not refuse below the feature's level")
	}
	want := gate.Message
	if reply.Refusal == nil || reply.Refusal.Code != cluster.CodeInvalidArgument || reply.Refusal.Message != want {
		t.Fatalf("DUMP_PIN at cluster version %d answered %+v, want INVALID_ARGUMENT %q", below, reply, want)
	}
	if held := dumpPinsHeld(node.cl.dumps); held != 0 {
		t.Fatalf("a refused DUMP_PIN left %d pins", held)
	}

	ru1Finalize(t, node, below, cluster.FeatureDumpSnapshot.Level)
	s0Await(t, "DUMP_PIN to open a pin at cluster version 8", 20*time.Second, func() bool {
		reply := send()
		return reply.Refusal == nil && reply.Pin == DumpPinHeld
	})
	if held := dumpPinsHeld(node.cl.dumps); held != 1 {
		t.Fatalf("after an answered open the node holds %d pins, want 1", held)
	}
}

// dumpPinsHeld is how many pins d holds now.
func dumpPinsHeld(d *DumpPins) int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.pins)
}
