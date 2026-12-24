package cluster

import (
	"net"
	"runtime"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
)

// writeBlockingConn lets Dial reach its handshake write and stay there until the test releases
// or closes it, so the layer's connection stays live while the test closes outbound connections.
type writeBlockingConn struct {
	released chan struct{}
	closed   chan struct{}
	once     sync.Once
}

func newWriteBlockingConn() *writeBlockingConn {
	return &writeBlockingConn{released: make(chan struct{}), closed: make(chan struct{})}
}

func (c *writeBlockingConn) Read([]byte) (int, error) {
	<-c.closed
	return 0, net.ErrClosed
}

func (c *writeBlockingConn) Write(p []byte) (int, error) {
	select {
	case <-c.released:
		return len(p), nil
	case <-c.closed:
		return 0, net.ErrClosed
	}
}

func (c *writeBlockingConn) Close() error {
	c.once.Do(func() { close(c.closed) })
	return nil
}

func (c *writeBlockingConn) LocalAddr() net.Addr              { return dummyAddr("local") }
func (c *writeBlockingConn) RemoteAddr() net.Addr             { return dummyAddr("remote") }
func (c *writeBlockingConn) SetDeadline(time.Time) error      { return nil }
func (c *writeBlockingConn) SetReadDeadline(time.Time) error  { return nil }
func (c *writeBlockingConn) SetWriteDeadline(time.Time) error { return nil }

type dummyAddr string

func (a dummyAddr) Network() string { return "tcp" }
func (a dummyAddr) String() string  { return string(a) }

// TestADialledConnectionsAddressIsSetUnderTheLayerLock: track publishes the new connection in
// s.live before Dial records its dialled address, and endOutbound walks s.live reading that
// address under s.mu. Without the lock on Dial's write the detector sees an unsynchronised
// read/write pair; with it, endOutbound and Dial are ordered by s.mu whichever runs first.
// Run with -race: red before the fix, green after.
func TestADialledConnectionsAddressIsSetUnderTheLayerLock(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	layer := newStreamLayer(listener, streamHooks{
		local:                func() localIdentity { return localIdentity{NodeID: "n1", Range: BuildStateRange()} },
		committedIncarnation: func(string) (uint64, bool) { return 0, false },
	}, RaftLimits{}, hclog.NewNullLogger())
	t.Cleanup(func() { _ = layer.Close() })

	raw := newWriteBlockingConn()
	layer.dial = func(string, time.Duration) (net.Conn, error) { return raw, nil }

	type dialResult struct {
		conn net.Conn
		err  error
	}
	results := make(chan dialResult, 1)
	go func() {
		conn, err := layer.Dial("peer:1", time.Second)
		results <- dialResult{conn: conn, err: err}
	}()

	// Wait for track to publish the connection, without synchronising on anything Dial does
	// after track: the point is to read the address while Dial's own write is unordered.
	for {
		layer.mu.Lock()
		live := len(layer.live)
		layer.mu.Unlock()
		if live > 0 {
			break
		}
		select {
		case res := <-results:
			t.Fatalf("Dial finished before it was tracked: conn=%v err=%v", res.conn, res.err)
		default:
			runtime.Gosched()
		}
	}

	layer.endOutbound()
	close(raw.released)

	select {
	case res := <-results:
		if res.conn != nil {
			_ = res.conn.Close()
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Dial did not return after the test closed outbound connections and released the handshake write")
	}
}
