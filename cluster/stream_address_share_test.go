package cluster

import (
	"net"
	"testing"
	"time"
)

// TestAuditFix04CRaftOneAddressCannotFillTheHandshakeSlots: one source address that opens
// MaxConns connections and never sends its handshake must not hold every inbound slot of the
// Raft channel, so a member connecting from another address is still admitted.
// [GUARD: count every unidentified connection against the total cap only]
func TestAuditFix04CRaftOneAddressCannotFillTheHandshakeSlots(t *testing.T) {
	const maxConns = 4
	layer, addr := streamUnderTestLimits(t, RaftLimits{MaxConns: maxConns})
	dialer := net.Dialer{LocalAddr: &net.TCPAddr{IP: net.ParseIP("127.0.0.2")}}
	for range maxConns {
		conn, err := dialer.Dial("tcp", addr)
		if err != nil {
			t.Skipf("cannot bind a second loopback address: %v", err)
		}
		t.Cleanup(func() { _ = conn.Close() })
	}
	// Let the accept loop take every silent connection before the member dials.
	time.Sleep(200 * time.Millisecond)

	got := make(chan net.Conn, 1)
	go func() {
		conn, err := layer.Accept()
		if err == nil {
			got <- conn
		}
	}()
	dialWithHandshake(t, addr, stepTwoBRaftHello())
	select {
	case served := <-got:
		_ = served.Close() // as the library does, so the layer's Close does not wait for it
	case <-time.After(3 * time.Second):
		t.Fatalf("a member from 127.0.0.1 was not admitted while 127.0.0.2 held %d silent connections", maxConns)
	}
}
