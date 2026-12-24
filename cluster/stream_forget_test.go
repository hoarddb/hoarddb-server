package cluster

import (
	"io"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestAuditFix01AMemberRemovedLaterIsRefusedOnItsNextCall: a Raft connection admitted for a
// member is closed when that member is forgotten, so its next call fails.
func TestAuditFix01AMemberRemovedLaterIsRefusedOnItsNextCall(t *testing.T) {
	layer, addr := streamUnderTest(t)
	held := make(chan io.Closer, 1)
	go func() {
		conn, err := layer.Accept()
		if err != nil {
			return
		}
		held <- conn
		buf := make([]byte, 8)
		for {
			if _, err := conn.Read(buf); err != nil {
				_ = conn.Close()
				return
			}
		}
	}()
	member := dialWithHandshake(t, addr, transport.Handshake{Channel: transport.HandshakeChannelRaft, ClusterID: [16]byte{9}, NodeID: "n2", Incarnation: 2})
	if _, err := member.Write(raftRequestFrom(t, "n2")); err != nil {
		t.Fatal(err)
	}
	select {
	case <-held:
	case <-time.After(3 * time.Second):
		t.Fatal("the member's connection was not admitted")
	}
	if got := layer.closeFrom("n2"); got != 1 {
		t.Fatalf("closeFrom(n2) closed %d connections, want 1", got)
	}
	_ = member.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := member.Read(make([]byte, 1)); err == nil {
		t.Fatal("the removed member's Raft connection still answered")
	}
}
