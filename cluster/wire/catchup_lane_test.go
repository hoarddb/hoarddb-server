package wire

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/peer"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestACatchUpDoesNotWaitBehindReplicationOnTheSameLane is BUG-0991 part 2: a node's catch-up
// request to a peer and its replication writes to that peer must not share one serial connection.
// With a WRITE held on the replication lane, a CATCHUP_REQ to the same peer is still answered
// within its call bound.
// [BREAK: send CATCHUP_REQ on peer.LaneMain in peerLinks.CatchUp]
func TestACatchUpDoesNotWaitBehindReplicationOnTheSameLane(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	var writesHeld atomic.Int32
	owner, err := peer.New(peer.Config{
		Self: "n2", Listener: ln, Addr: func(string) (string, bool) { return "", false },
		Hello: func() transport.Handshake { return transport.Handshake{NodeID: "n2", Incarnation: 1} },
		Data: func(ctx context.Context, _ transport.Handshake, req transport.Message) (*transport.Message, error) {
			env := transport.Envelope{Version: transport.EnvelopeVersion}
			if req.Env.Kind == 0x03 { // CATCHUP_REQ: answered at once, as a pair at its tail is
				body, err := EncodeCatchUpChunkBody(CatchUpChunk{CaughtUp: true})
				env.Kind = 0x04
				return &transport.Message{Env: env, Body: body}, err
			}
			// A WRITE: held until the test ends, keeping the replication lane busy.
			writesHeld.Add(1)
			defer writesHeld.Add(-1)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return nil, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Close() })
	addr := owner.Addr().String()

	callerLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hello := func() transport.Handshake { return transport.Handshake{NodeID: "n1", Incarnation: 1} }
	caller, err := peer.New(peer.Config{
		Self: "n1", Listener: callerLn, Addr: func(string) (string, bool) { return addr, true }, Hello: hello,
		BackoffBase: 20 * time.Millisecond, BackoffMax: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = caller.Close() })
	links := &peerLinks{self: "n1", net: caller, hello: hello, onAck: func(WriteAck) {}}

	// A replication write the owner holds: the replication lane's one connection is busy.
	writeDone := make(chan struct{})
	go func() {
		defer close(writeDone)
		_, _ = links.call(context.Background(), "n2", peer.LaneMain, links.envelope(0x01, 1, 7, 1), []byte{0}, 0)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for writesHeld.Load() < 1 {
		if time.Now().After(deadline) {
			t.Fatal("the held write never reached the owner")
		}
		time.Sleep(time.Millisecond)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := links.CatchUp(ctx, "n2", CatchUpRequest{Slot: 7, DB: 1, Node: "n1", Epoch: 1}); err != nil {
		close(release)
		<-writeDone
		t.Fatalf("a catch-up behind a held replication write failed after %s: %v", time.Since(start).Round(time.Millisecond), err)
	}
	close(release)
	<-writeDone
}

// TestACatchUpFromASlowOwnerIsAnsweredPastTheLinkBound is BUG-0993: a served catch-up is a log
// read, and on an owner whose cache is cold after a restart and whose disk is busy it can take
// longer than the 2 s that bounds a replication call. A copy's catch-up waits for it instead of
// failing every time.
// [BREAK: bound LaneCatchUp calls by linkCallTimeout in peerLinks.callOn]
func TestACatchUpFromASlowOwnerIsAnsweredPastTheLinkBound(t *testing.T) {
	const serveTime = linkCallTimeout + 500*time.Millisecond
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	owner, err := peer.New(peer.Config{
		Self: "n2", Listener: ln, Addr: func(string) (string, bool) { return "", false },
		Hello: func() transport.Handshake { return transport.Handshake{NodeID: "n2", Incarnation: 1} },
		Data: func(ctx context.Context, _ transport.Handshake, req transport.Message) (*transport.Message, error) {
			select {
			case <-time.After(serveTime):
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			body, err := EncodeCatchUpChunkBody(CatchUpChunk{CaughtUp: true})
			return &transport.Message{Env: transport.Envelope{Version: transport.EnvelopeVersion, Kind: 0x04}, Body: body}, err
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Close() })
	addr := owner.Addr().String()
	callerLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hello := func() transport.Handshake { return transport.Handshake{NodeID: "n1", Incarnation: 1} }
	caller, err := peer.New(peer.Config{Self: "n1", Listener: callerLn, Addr: func(string) (string, bool) { return addr, true }, Hello: hello})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = caller.Close() })
	links := &peerLinks{self: "n1", net: caller, hello: hello, onAck: func(WriteAck) {}}
	start := time.Now()
	if _, err := links.CatchUp(context.Background(), "n2", CatchUpRequest{Slot: 7, DB: 1, Node: "n1", Epoch: 1}); err != nil {
		t.Fatalf("a catch-up the owner answers in %s failed after %s: %v", serveTime, time.Since(start).Round(time.Millisecond), err)
	}
}
