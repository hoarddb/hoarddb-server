package wire

import (
	"bytes"
	"testing"

	"github.com/hoarddb/hoarddb-server/store"
)

// TestForwardReadSnapshotFlag: [GUARD a forwarded read through a dump snapshot sets bit 7 of the
// sub-kind and ends with the session id; sub-kinds 0, 2 and 3 carry it, a declaration read never
// does].
func TestForwardReadSnapshotFlag(t *testing.T) {
	plain := vouchedFrameRequest()
	pinned := plain
	pinned.Snapshot = snapshotTestID
	projected := pinned
	projected.Fields = []uint16{4, 6}
	list := FieldForward{Req: pinned, Op: FieldOpList, FieldID: 5, Engine: store.FieldEngine(1), Limit: 10}
	count := FieldForward{Req: pinned, Op: FieldOpCount, FieldID: 5, Engine: store.FieldEngine(1)}
	carried := []struct {
		name  string
		sub   byte
		msg   ForwardReadBody
		plain ForwardReadBody
	}{
		{"document", 0, ForwardReadBody{Req: pinned}, ForwardReadBody{Req: plain}},
		{"projected", 2, ForwardReadBody{Req: projected}, func() ForwardReadBody { r := plain; r.Fields = []uint16{4, 6}; return ForwardReadBody{Req: r} }()},
		{"store list", 3, ForwardReadBody{Req: pinned, Field: &list}, func() ForwardReadBody { f := list; f.Req = plain; return ForwardReadBody{Req: plain, Field: &f} }()},
		{"store count", 3, ForwardReadBody{Req: pinned, Field: &count}, func() ForwardReadBody { f := count; f.Req = plain; return ForwardReadBody{Req: plain, Field: &f} }()},
	}
	for _, tc := range carried {
		without, err := EncodeForwardReadBody(tc.plain)
		if err != nil {
			t.Fatalf("%s without the flag: %v", tc.name, err)
		}
		got, err := EncodeForwardReadBody(tc.msg)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		want := append([]byte{tc.sub | 0x80}, without[1:]...)
		want = append(want, snapshotTestID[:]...)
		if !bytes.Equal(got, want) {
			t.Fatalf("%s: encoded %x, want the plain body with bit 7 set and the id at the end: %x", tc.name, got, want)
		}
		back, err := DecodeForwardReadBody(got)
		if err != nil {
			t.Fatalf("%s: decoding %x: %v", tc.name, got, err)
		}
		if back.Req.Snapshot != snapshotTestID {
			t.Fatalf("%s: decoded snapshot %x, want %x", tc.name, back.Req.Snapshot, snapshotTestID)
		}
		if back.Field != nil && back.Field.Req.Snapshot != snapshotTestID {
			t.Fatalf("%s: the store read's own request lost the snapshot", tc.name)
		}
		if plainBack, err := DecodeForwardReadBody(without); err != nil || plainBack.Req.Snapshot != ([16]byte{}) {
			t.Fatalf("%s: the plain body decoded as %+v, %v", tc.name, plainBack.Req, err)
		}
	}

	if _, err := EncodeForwardReadBody(ForwardReadBody{Stored: true, Req: pinned}); err == nil {
		t.Fatal("a stored declaration read with a snapshot was encoded")
	}
	if _, err := EncodeForwardReadBody(ForwardReadBody{Vouched: true, Asked: 7, Req: pinned}); err == nil {
		t.Fatal("a vouched declaration read with a snapshot was encoded")
	}
	stored := append(storedFrameBytes(1|0x80, plain), snapshotTestID[:]...)
	if _, err := DecodeForwardReadBody(stored); err == nil {
		t.Fatal("a stored declaration read (sub-kind 1) with the snapshot flag was decoded")
	}
	short := append([]byte{0x80}, mustForwardBody(t, ForwardReadBody{Req: plain})[1:]...)
	if _, err := DecodeForwardReadBody(append(short, snapshotTestID[:15]...)); err == nil {
		t.Fatal("a flagged read whose id is 15 bytes was decoded")
	}
	if _, err := DecodeForwardReadBody(append(short, make([]byte, 16)...)); err == nil {
		t.Fatal("a flagged read whose id is all zeros was decoded")
	}
}

func mustForwardBody(t *testing.T, msg ForwardReadBody) []byte {
	t.Helper()
	body, err := EncodeForwardReadBody(msg)
	if err != nil {
		t.Fatal(err)
	}
	return body
}
