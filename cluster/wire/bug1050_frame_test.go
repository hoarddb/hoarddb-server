package wire

import (
	"bytes"
	"context"
	"encoding/binary"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/peer"
	"github.com/hoarddb/hoarddb-server/store"
	"github.com/hoarddb/hoarddb-server/transport"
)

// vouchedFrameRequest is the read every test below encodes: bucket 3, epoch 9, a one-byte id.
func vouchedFrameRequest() ReadRequest {
	return ReadRequest{Hop: 1, BucketID: 3, ClientEpoch: 9, RequestID: [16]byte{1, 2, 3}, ID: "k", EncID: []byte{0xAA, 0xBB}}
}

// storedFrameBytes is the layout of a sub-kind 1 body written out by hand, so a change to the shared
// prefix shows up here whatever the encoder does.
func storedFrameBytes(sub byte, req ReadRequest) []byte {
	body := []byte{sub, req.Hop}
	body = binary.BigEndian.AppendUint64(body, req.BucketID)
	body = binary.BigEndian.AppendUint64(body, req.ClientEpoch)
	body = append(body, req.RequestID[:]...)
	body = binary.BigEndian.AppendUint16(body, uint16(len(req.ID)))
	body = append(body, req.ID...)
	body = binary.BigEndian.AppendUint16(body, uint16(len(req.EncID)))
	return append(body, req.EncID...)
}

func TestForwardReadVouchedRoundTrips(t *testing.T) {
	req := vouchedFrameRequest()
	encoded, err := EncodeForwardReadBody(ForwardReadBody{Vouched: true, Asked: 7, Req: req})
	if err != nil {
		t.Fatal(err)
	}
	want := binary.BigEndian.AppendUint64(storedFrameBytes(4, req), 7)
	if !bytes.Equal(encoded, want) {
		t.Fatalf("sub-kind 4 request = %x, want the sub-kind 1 body with the first byte 4 and 8 bytes of asked: %x", encoded, want)
	}
	decoded, err := DecodeForwardReadBody(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if !decoded.Vouched || decoded.Asked != 7 || decoded.Stored || decoded.Req.BucketID != 3 || string(decoded.Req.EncID) != string(req.EncID) {
		t.Fatalf("decoded = %+v, want a vouched read of asked 7", decoded)
	}

	reply, err := EncodeForwardReadVouched(map[uint16][]byte{2: []byte("two")}, true, 9)
	if err != nil {
		t.Fatal(err)
	}
	stored, found, vouched, err := DecodeForwardReadVouched(reply)
	if err != nil || !found || vouched != 9 || string(stored[2]) != "two" || len(stored) != 1 {
		t.Fatalf("vouched reply = %v %v %d, %v", stored, found, vouched, err)
	}
	atOnce, err := EncodeForwardReadVouched(nil, false, 4)
	if err != nil {
		t.Fatal(err)
	}
	if _, found, vouched, err = DecodeForwardReadVouched(atOnce); err != nil || found || vouched != 4 {
		t.Fatalf("at-once reply = %v %d, %v", found, vouched, err)
	}
}

func TestForwardReadSubKindsZeroToThreeEncodeAsBefore(t *testing.T) {
	req := vouchedFrameRequest()
	fieldRead := FieldForward{Req: req, Op: FieldOpCount, FieldID: 5, Engine: store.FieldEngine(1)}
	cases := []struct {
		name string
		msg  ForwardReadBody
		want []byte
	}{
		{"document", ForwardReadBody{Req: req}, storedFrameBytes(0, req)},
		{"stored", ForwardReadBody{Stored: true, Req: req}, storedFrameBytes(1, req)},
		{"projected", func() ForwardReadBody { r := req; r.Fields = []uint16{4, 6}; return ForwardReadBody{Req: r} }(),
			append(storedFrameBytes(2, req), 2, 0, 4, 0, 6)},
		{"store read", ForwardReadBody{Field: &fieldRead, Req: req}, append(storedFrameBytes(3, req), byte(FieldOpCount), 0, 5, 1)},
	}
	for _, tc := range cases {
		got, err := EncodeForwardReadBody(tc.msg)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if !bytes.Equal(got, tc.want) {
			t.Errorf("%s: encoded %x, want %x", tc.name, got, tc.want)
		}
	}
}

func TestForwardReadVouchedRefusesAnyOtherLength(t *testing.T) {
	req := vouchedFrameRequest()
	request, err := EncodeForwardReadBody(ForwardReadBody{Vouched: true, Asked: 7, Req: req})
	if err != nil {
		t.Fatal(err)
	}
	reply, err := EncodeForwardReadVouched(map[uint16][]byte{2: []byte("two")}, true, 9)
	if err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string][]byte{"request one byte short": request[:len(request)-1], "request one byte long": append(bytes.Clone(request), 0)} {
		if _, err := DecodeForwardReadBody(body); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	for name, body := range map[string][]byte{"reply one byte short": reply[:len(reply)-1], "reply one byte long": append(bytes.Clone(reply), 0)} {
		if _, _, _, err := DecodeForwardReadVouched(body); err == nil {
			t.Errorf("%s was accepted", name)
		}
	}
	// The plain stored reply must not take the vouched tail either.
	if _, _, err := DecodeForwardReadStored(reply); err == nil {
		t.Error("a sub-kind 1 decoder accepted the vouched tail")
	}
	if _, err := DecodeForwardReadBody(storedFrameBytes(5, req)); err == nil {
		t.Error("sub-kind 5 was accepted")
	}
	if _, err := EncodeForwardReadBody(ForwardReadBody{Vouched: true, Stored: true, Req: req}); err == nil {
		t.Error("a vouched read that also says stored was encoded")
	}
}

// subKindOwner records the sub-kind of every FORWARD_READ it receives and answers in the form the
// sub-kind asks for.
func subKindOwner(t *testing.T) (addr string, sent func() []byte) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	var subs []byte
	owner, err := peer.New(peer.Config{
		Self: "n2", Listener: listener, Addr: func(string) (string, bool) { return "", false },
		Hello: func() transport.Handshake { return transport.Handshake{NodeID: "n2", Incarnation: 1} },
		Data: func(_ context.Context, _ transport.Handshake, req transport.Message) (*transport.Message, error) {
			mu.Lock()
			subs = append(subs, req.Body[0])
			mu.Unlock()
			var raw []byte
			var err error
			if req.Body[0] == forwardReadVouched {
				raw, err = EncodeForwardReadVouched(nil, false, 9)
			} else {
				raw, err = EncodeForwardReadStored(nil, false)
			}
			env := transport.Envelope{Version: transport.EnvelopeVersion, Kind: transport.KindForwardReadReply}
			return &transport.Message{Env: env, Body: raw}, err
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Close() })
	return owner.Addr().String(), func() []byte { mu.Lock(); defer mu.Unlock(); return bytes.Clone(subs) }
}

func TestAMemberBelowLevel8SendsSubKind1(t *testing.T) {
	addr, sent := subKindOwner(t)
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hello := func() transport.Handshake { return transport.Handshake{NodeID: "n1", Incarnation: 1} }
	caller, err := peer.New(peer.Config{
		Self: "n1", Listener: listener, Addr: func(string) (string, bool) { return addr, true }, Hello: hello,
		BackoffBase: 20 * time.Millisecond, BackoffMax: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = caller.Close() })

	read := DeclarationRead{DBID: 1, Slot: 7, EncodedID: []byte("outbox")}
	for _, tc := range []struct {
		version     uint8
		wantSub     byte
		wantVouched int64
	}{{7, forwardReadStored, -1}, {8, forwardReadVouched, 9}} {
		links := &peerLinks{self: "n1", net: caller, hello: hello, version: func() uint8 { return tc.version }}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, _, vouched, err := links.readVouched(ctx, "n2", read, 5)
		cancel()
		if err != nil {
			t.Fatalf("version %d: %v", tc.version, err)
		}
		subs := sent()
		if got := subs[len(subs)-1]; got != tc.wantSub || vouched != tc.wantVouched {
			t.Errorf("at cluster version %d the member sent sub-kind %d and read vouched %d, want %d and %d", tc.version, got, vouched, tc.wantSub, tc.wantVouched)
		}
	}
}
