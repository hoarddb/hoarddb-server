package cluster

import (
	"bytes"
	"io"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/go-msgpack/v2/codec"
	hraft "github.com/hashicorp/raft"
)

// TestAuditFix01CARaftRequestNamingAnotherMemberIsRefused: a Raft request is served only when the
// id in its header is the id its connection was admitted for, so a member cannot speak for another,
// even one that holds a connection of its own at the same moment.
func TestAuditFix01CARaftRequestNamingAnotherMemberIsRefused(t *testing.T) {
	const forgedTerm = 7
	receiverLink := answerAgeLink(t, "n2")
	conf := hraft.DefaultConfig()
	conf.Logger = hclog.NewNullLogger()
	receiver := newRaftTransport(receiverLink, conf)
	delivered := make(chan *hraft.AppendEntriesRequest, 8)
	go func() {
		for rpc := range receiver.Consumer() {
			delivered <- rpc.Command.(*hraft.AppendEntriesRequest)
			rpc.Respond(&hraft.AppendEntriesResponse{Term: 1, Success: true}, nil)
		}
	}()
	t.Cleanup(func() { _ = receiver.Close() })
	target := hraft.ServerAddress(receiverLink.Addr().String())
	sender := func(id string) func(header string, term uint64) error {
		link := answerAgeLink(t, id)
		trans := newRaftTransport(link, conf)
		t.Cleanup(func() { _ = trans.Close() })
		return func(header string, term uint64) error {
			var resp hraft.AppendEntriesResponse
			return trans.AppendEntries("n2", target, &hraft.AppendEntriesRequest{RPCHeader: hraft.RPCHeader{ID: []byte(header), Addr: []byte(header)}, Term: term}, &resp)
		}
	}
	asN1, asN3 := sender("n1"), sender("n3")
	// n3 is served first, so it holds an admitted connection while n1's request names it.
	if err := asN3("n3", 1); err != nil {
		t.Fatalf("a request from n3 on its own connection was refused: %v", err)
	}
	if err := asN1("n1", 1); err != nil {
		t.Fatalf("a request naming the member its connection was admitted for was refused: %v", err)
	}
	if err := asN1("n3", forgedTerm); err == nil {
		t.Fatal("a request naming n3 on a connection admitted for n1 was served while n3 held a connection of its own")
	}
	if err := asN1("", forgedTerm); err == nil {
		t.Fatal("a request with no member id on a connection admitted for n1 was served")
	}
	deadline := time.After(time.Second)
	for {
		select {
		case request := <-delivered:
			if request.Term == forgedTerm {
				t.Fatalf("the library was handed a request naming %q on a connection admitted for n1", request.ID)
			}
		case <-deadline:
			return
		}
	}
}

// TestAuditFix01CBAHeartbeatNamingAnotherMemberIsRefused: the library answers a heartbeat on its
// own fast path, so the header check holds for heartbeats as well as for queued requests.
func TestAuditFix01CBAHeartbeatNamingAnotherMemberIsRefused(t *testing.T) {
	receiverLink := answerAgeLink(t, "n2")
	conf := hraft.DefaultConfig()
	conf.Logger = hclog.NewNullLogger()
	receiver := newRaftTransport(receiverLink, conf)
	heard := make(chan string, 8)
	receiver.SetHeartbeatHandler(func(rpc hraft.RPC) {
		heard <- string(rpc.Command.(*hraft.AppendEntriesRequest).ID)
		rpc.Respond(&hraft.AppendEntriesResponse{Term: 1, Success: true}, nil)
	})
	t.Cleanup(func() { _ = receiver.Close() })
	senderLink := answerAgeLink(t, "n1")
	sender := newRaftTransport(senderLink, conf)
	t.Cleanup(func() { _ = sender.Close() })
	target := hraft.ServerAddress(receiverLink.Addr().String())
	heartbeat := func(header string) error {
		var resp hraft.AppendEntriesResponse
		return sender.AppendEntries("n2", target, &hraft.AppendEntriesRequest{
			RPCHeader: hraft.RPCHeader{ID: []byte(header), Addr: []byte(header)}, Term: 9,
		}, &resp)
	}
	if err := heartbeat("n1"); err != nil {
		t.Fatalf("a heartbeat naming the member its connection was admitted for was refused: %v", err)
	}
	if got := <-heard; got != "n1" {
		t.Fatalf("heartbeat handler saw %q, want n1", got)
	}
	if err := heartbeat("n4"); err == nil {
		t.Fatal("a heartbeat naming n4 on a connection admitted for n1 was served")
	}
	select {
	case got := <-heard:
		t.Fatalf("the heartbeat handler was handed a heartbeat naming %q on a connection admitted for n1", got)
	case <-time.After(500 * time.Millisecond):
	}
}

// TestAuditFix01CCASnapshotAndTheRequestAfterItPassTheGateIntact: the header check reads each
// request before the library does, so the raw snapshot bytes that follow an InstallSnapshot
// request, and the request after them on the same connection, must reach the library unchanged.
func TestAuditFix01CCASnapshotAndTheRequestAfterItPassTheGateIntact(t *testing.T) {
	receiverLink := answerAgeLink(t, "n2")
	conf := hraft.DefaultConfig()
	conf.Logger = hclog.NewNullLogger()
	receiver := newRaftTransport(receiverLink, conf)
	got := make(chan []byte, 2)
	go func() {
		for rpc := range receiver.Consumer() {
			switch command := rpc.Command.(type) {
			case *hraft.InstallSnapshotRequest:
				body, err := io.ReadAll(rpc.Reader)
				if err != nil {
					rpc.Respond(nil, err)
					continue
				}
				got <- body
				rpc.Respond(&hraft.InstallSnapshotResponse{Term: command.Term, Success: true}, nil)
			case *hraft.AppendEntriesRequest:
				got <- command.Entries[0].Data
				rpc.Respond(&hraft.AppendEntriesResponse{Term: command.Term, Success: true}, nil)
			}
		}
	}()
	t.Cleanup(func() { _ = receiver.Close() })
	senderLink := answerAgeLink(t, "n1")
	sender := newRaftTransport(senderLink, conf)
	t.Cleanup(func() { _ = sender.Close() })
	target := hraft.ServerAddress(receiverLink.Addr().String())
	header := hraft.RPCHeader{ID: []byte("n1"), Addr: []byte("n1")}
	snapshot := bytes.Repeat([]byte("snapshot-bytes-"), 40_000)
	var installed hraft.InstallSnapshotResponse
	if err := sender.InstallSnapshot("n2", target, &hraft.InstallSnapshotRequest{RPCHeader: header, Term: 3, Size: int64(len(snapshot))}, &installed, bytes.NewReader(snapshot)); err != nil {
		t.Fatalf("install snapshot: %v", err)
	}
	if body := <-got; !bytes.Equal(body, snapshot) {
		t.Fatalf("the library read %d snapshot bytes, want the %d sent unchanged", len(body), len(snapshot))
	}
	var appended hraft.AppendEntriesResponse
	entry := []byte("the entry after the snapshot")
	if err := sender.AppendEntries("n2", target, &hraft.AppendEntriesRequest{RPCHeader: header, Term: 3, PrevLogEntry: 9, PrevLogTerm: 3, Entries: []*hraft.Log{{Index: 10, Term: 3, Data: entry}}}, &appended); err != nil {
		t.Fatalf("append after the snapshot: %v", err)
	}
	if data := <-got; !bytes.Equal(data, entry) {
		t.Fatalf("the request after the snapshot reached the library as %q, want %q", data, entry)
	}
}

// raftRequestFrom is the bytes of one AppendEntries request from member id, as the library's
// transport writes it: the type byte, then the encoded request.
func raftRequestFrom(t *testing.T, id string) []byte {
	t.Helper()
	encoded := bytes.NewBuffer([]byte{raftRPCAppendEntries})
	if err := codec.NewEncoder(encoded, &codec.MsgpackHandle{}).Encode(&hraft.AppendEntriesRequest{RPCHeader: hraft.RPCHeader{ID: []byte(id), Addr: []byte(id)}, Term: 1}); err != nil {
		t.Fatal(err)
	}
	return encoded.Bytes()
}
