package cluster

import (
	"net"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestAuditFix01AMemberRemovedDuringItsAdmissionIsNotAdmitted: a member forgotten after its
// membership check but before its connection is labelled still has the connection closed.
func TestAuditFix01AMemberRemovedDuringItsAdmissionIsNotAdmitted(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	local := localIdentity{NodeID: "n1", Incarnation: 1, ClusterID: [16]byte{9}, Epoch: 3, StateSeq: 8}
	var layer *streamLayer
	layer = newStreamLayer(listener, streamHooks{
		local: func() localIdentity { return local },
		committedIncarnation: func(id string) (uint64, bool) {
			if id == "n2" {
				return 2, true
			}
			return 0, false
		},
		admit: func(h transport.Handshake) error {
			layer.closeFrom(h.NodeID) // the removal lands after the check, before the label
			return nil
		},
	}, RaftLimits{}, hclog.NewNullLogger())
	layer.start()
	t.Cleanup(func() { _ = layer.Close() })
	go func() { _, _ = layer.Accept() }() // the connection is held open, never served
	member := dialWithHandshake(t, listener.Addr().String(), transport.Handshake{Channel: transport.HandshakeChannelRaft, ClusterID: [16]byte{9}, NodeID: "n2", Incarnation: 2})
	_ = member.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := member.Read(make([]byte, 1)); err == nil {
		t.Fatal("read succeeded")
	} else if ne, ok := err.(net.Error); ok && ne.Timeout() {
		t.Fatal("the removed member's connection stayed open after its admission")
	}
}
