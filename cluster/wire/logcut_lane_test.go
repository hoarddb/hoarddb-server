package wire

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/peer"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestTheCutWalkAsksOnItsOwnLane is T-L1 of the armed log cut (BUG-0829): the walk's position questions go
// out on a lane of their own, so they are answered while this node's replication lane to that peer is
// held by a write, and a handoff's position question still goes out on the replication lane.
// [BREAK: send on peer.LaneMain in peerLinks.QueryPositionsOn whatever lane was asked]
func TestTheCutWalkAsksOnItsOwnLane(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	release := make(chan struct{})
	var writesHeld, positionsServed atomic.Int32
	owner, err := peer.New(peer.Config{
		Self: "n2", Listener: ln, Addr: func(string) (string, bool) { return "", false },
		Hello: func() transport.Handshake { return transport.Handshake{NodeID: "n2", Incarnation: 1} },
		Data: func(ctx context.Context, _ transport.Handshake, req transport.Message) (*transport.Message, error) {
			env := transport.Envelope{Version: transport.EnvelopeVersion}
			if req.Env.Kind == kindPositionBatchQuery { // answered at once, as Node.servePositions answers
				query, err := DecodePositionBatchQuery(req.Body)
				if err != nil {
					return nil, err
				}
				var entries []PositionBatchEntry
				for _, slot := range SlotsOfBitmap(query.Bitmap) {
					entries = append(entries, PositionBatchEntry{Slot: slot, State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 1, Seq: 9}})
				}
				body, err := EncodePositionBatchReply(entries)
				env.Kind = kindPositionBatchReply
				positionsServed.Add(1)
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

	writeDone := make(chan struct{})
	go func() {
		defer close(writeDone)
		_, _ = links.call(context.Background(), "n2", peer.LaneMain, links.envelope(0x01, 1, 7, 1), []byte{0}, 0)
	}()
	t.Cleanup(func() { <-writeDone })
	t.Cleanup(func() { close(release) })
	deadline := time.Now().Add(5 * time.Second)
	for writesHeld.Load() < 1 {
		if time.Now().After(deadline) {
			t.Fatal("the held write never reached the owner")
		}
		time.Sleep(time.Millisecond)
	}

	// The walk's question, on its own lane: answered while the replication lane is held.
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	start := time.Now()
	entries, err := links.QueryPositionsOn(ctx, "n2", peer.LaneLogCut, 1, []uint16{7, 9})
	if err != nil {
		t.Fatalf("the walk's call waited for LaneMain: it failed after %s behind a held replication write: %v", time.Since(start).Round(time.Millisecond), err)
	}
	if len(entries) != 2 || entries[0].Slot != 7 || entries[1].Slot != 9 || entries[0].AppliedPos.Seq != 9 {
		t.Fatalf("the walk's call returned %+v, want the two slots asked at 1:9", entries)
	}

	// A handoff's question stays on the replication lane: with that lane held it is not served.
	short, cancelShort := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancelShort()
	served := positionsServed.Load()
	if _, err := links.QueryPositions(short, "n2", 1, []uint16{7}); err == nil {
		t.Fatal("QueryPositions was answered while the replication lane was held: it no longer asks on LaneMain")
	}
	if got := positionsServed.Load(); got != served {
		t.Fatalf("QueryPositions reached the owner %d times while the replication lane was held, want 0", got-served)
	}
}
