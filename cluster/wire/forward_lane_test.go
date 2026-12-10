package wire

import (
	"context"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/peer"
	"github.com/hoarddb/hoarddb-server/transport"
)

// forwardLaneOwner is an owner whose main-lane call and forwarded writes both block until
// release, counting each set separately, and which answers a forwarded write with an empty
// answer. The main lane is the channel's ordinary lane (replication on the data channel); its
// pool is one connection, so a held main-lane call holds that lane's only turn.
func forwardLaneOwner(t *testing.T, release <-chan struct{}) (addr string, forwardBlocked, mainHeld func() int) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var mu sync.Mutex
	forwards, mains := 0, 0
	owner, err := peer.New(peer.Config{
		Self: "n2", Listener: ln, Addr: func(string) (string, bool) { return "", false },
		Hello: func() transport.Handshake { return transport.Handshake{NodeID: "n2", Incarnation: 1} },
		Data: func(ctx context.Context, _ transport.Handshake, req transport.Message) (*transport.Message, error) {
			env := transport.Envelope{Version: transport.EnvelopeVersion, Kind: req.Env.Kind}
			if req.Env.Kind != transport.KindForwardWrite && req.Env.Kind != transport.KindWriteBatch {
				return nil, fmt.Errorf("the lane test's owner was asked for kind 0x%02x, which it does not serve", req.Env.Kind)
			}
			mu.Lock()
			if req.Env.Kind == transport.KindForwardWrite {
				forwards++
			} else {
				mains++
			}
			mu.Unlock()
			select {
			case <-release:
			case <-ctx.Done():
			}
			mu.Lock()
			if req.Env.Kind == transport.KindForwardWrite {
				forwards--
			} else {
				mains--
			}
			mu.Unlock()
			if req.Env.Kind == transport.KindForwardWrite {
				env.Kind = transport.KindForwardWriteReply
				return &transport.Message{Env: env, Body: EncodeForwardWriteAnswer(WriteAnswer{})}, nil
			}
			env.Kind = transport.KindWriteAckBatch
			return &transport.Message{Env: env}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = owner.Close() })
	count := func(n *int) func() int {
		return func() int { mu.Lock(); defer mu.Unlock(); return *n }
	}
	return owner.Addr().String(), count(&forwards), count(&mains)
}

// TestForwardedWritesDoNotWaitOnTheMainLane is BUG-0723 as it stands after the legacy server
// went: a forwarded write no longer shares the request lane's slots (transport, 24 per peer), it
// has a lane and a pool of its own (peer.LaneForward, peer.ForwardConns). With the main lane's
// single turn held by one call, peer.ForwardConns forwarded writes must still reach the owner at
// once. Break: send the forward on peer.LaneMain again; the forwards queue behind the held main
// call and the owner never sees them.
func TestForwardedWritesDoNotWaitOnTheMainLane(t *testing.T) {
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	addr, forwardBlocked, mainHeld := forwardLaneOwner(t, release)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	hello := func() transport.Handshake { return transport.Handshake{NodeID: "n1", Incarnation: 1} }
	caller, err := peer.New(peer.Config{
		Self: "n1", Listener: ln, Addr: func(string) (string, bool) { return addr, true }, Hello: hello,
		BackoffBase: 20 * time.Millisecond, BackoffMax: 100 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = caller.Close() })
	links := &peerLinks{self: "n1", net: caller, hello: hello}

	// One main-lane call: a replication batch held at the owner, so the main lane's only
	// connection cannot carry anything else.
	mainCtx, cancelMain := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelMain()
	mainDone := make(chan struct{})
	go func() {
		defer close(mainDone)
		_, _ = links.call(mainCtx, "n2", peer.LaneMain, links.envelope(transport.KindWriteBatch, 1, 7, 1), []byte{0}, 0)
	}()
	deadline := time.Now().Add(2 * time.Second)
	for mainHeld() < 1 {
		if time.Now().After(deadline) {
			unblock()
			<-mainDone
			t.Fatal("the owner never saw the main-lane call: the test cannot hold the main lane")
		}
		time.Sleep(time.Millisecond)
	}

	var writes sync.WaitGroup
	for i := 0; i < peer.ForwardConns+2; i++ {
		writes.Add(1)
		go func(i int) {
			defer writes.Done()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			_, _ = links.ForwardWrite(ctx, "n2", WriteRequest{
				Slot: 7, DBID: 1, Op: insertOp(fmt.Sprintf("e%d", i)), RequestID: [16]byte{0x72, byte(i)}, Deadline: 30 * time.Second,
			})
		}(i)
	}
	t.Cleanup(func() { unblock(); writes.Wait(); <-mainDone })

	deadline = time.Now().Add(1500 * time.Millisecond)
	for forwardBlocked() < peer.ForwardConns {
		if time.Now().After(deadline) {
			t.Fatalf("only %d forwarded writes reached the owner while the main lane held its one turn, want the forward lane's %d: forwarded writes are waiting on the main lane again (BUG-0723)", forwardBlocked(), peer.ForwardConns)
		}
		time.Sleep(time.Millisecond)
	}
}
