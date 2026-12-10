package wire

import (
	"context"
	"net"
	"testing"
)

// TestAWildcardSeedlessNodeBootstrapsAtLoopbackSeat (A1a-4): a node that founds a cluster of one
// dials nobody, so a wildcard peer listener with no advertise address is seated at loopback on
// its own port instead of being refused.
func TestAWildcardSeedlessNodeBootstrapsAtLoopbackSeat(t *testing.T) {
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	node, err := OpenNode(context.Background(), NodeConfig{
		Dir: t.TempDir(), NodeID: "node-a", Cluster: &ClusterOptions{Listener: listener, InsecureTestOnly: true},
	})
	if err != nil {
		_ = listener.Close()
		t.Fatalf("a seedless node on a wildcard listener did not open: %v", err)
	}
	t.Cleanup(func() { _ = node.Close() })
	_, port, err := net.SplitHostPort(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	want := net.JoinHostPort("127.0.0.1", port)
	if got := node.Identity().DataAddr; got != want {
		t.Errorf("identity data address %q, want %q", got, want)
	}
	members := node.State().Members
	if len(members) != 1 || members[0].DataAddr != want {
		t.Errorf("committed members %+v, want one at %q", members, want)
	}
}

// TestAWildcardJoinerStillNeedsAnAdvertise: a node that joins an existing cluster is dialled
// back, so the loopback seat is for founders only.
func TestAWildcardJoinerStillNeedsAnAdvertise(t *testing.T) {
	listener, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	node, err := OpenNode(context.Background(), NodeConfig{
		Dir: t.TempDir(), NodeID: "node-b", Cluster: &ClusterOptions{Listener: listener, Join: true, InsecureTestOnly: true},
	})
	if err == nil {
		_ = node.Close()
		t.Fatal("a joiner on a wildcard listener with no advertise address opened")
	}
	_ = listener.Close()
}
