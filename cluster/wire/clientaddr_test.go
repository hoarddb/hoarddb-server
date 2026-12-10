package wire

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestClientAddrForPublishesLoopbackOnALoopbackRing: [GUARD BUG-1126: a loopback tcp.listen is
// published when the node's cluster address is loopback too, because every peer and driver of
// such a ring is on this machine; a wildcard or hostless listen still publishes nothing].
func TestClientAddrForPublishesLoopbackOnALoopbackRing(t *testing.T) {
	for _, c := range clientAddrForCases {
		if got := ClientAddrFor("", c.listen, c.cluster); got != c.want {
			t.Errorf("ClientAddrFor(\"\", %q, %q) = %q, want %q", c.listen, c.cluster, got, c.want)
		}
	}
}

// TestClientAddrForPublishesOnlyWhatTheCommitAccepts: [GUARD BUG-1126 rejection: every address
// ClientAddrFor publishes passes cluster.ValidateClientAddr against the node's cluster address, so a
// published address can never stop the start; a localhost/127.0.0.1 mix is one host].
func TestClientAddrForPublishesOnlyWhatTheCommitAccepts(t *testing.T) {
	for _, c := range clientAddrForCases {
		published := ClientAddrFor("", c.listen, c.cluster)
		if published == "" {
			continue
		}
		if err := cluster.ValidateClientAddr(published, c.cluster); err != nil {
			t.Errorf("ClientAddrFor(\"\", %q, %q) published %q, which the commit refuses: %v", c.listen, c.cluster, published, err)
		}
	}
}

var clientAddrForCases = []struct{ listen, cluster, want string }{
	{"127.0.0.1:7433", "127.0.0.1:5433", "127.0.0.1:7433"},
	{"127.0.0.1:7433", "localhost:5433", "127.0.0.1:7433"},
	{"localhost:7433", "127.0.0.1:5433", "localhost:7433"},
	{"[::1]:7433", "[::1]:5433", "[::1]:7433"},
	{"127.0.0.1:7433", "192.0.2.9:5433", ""},
	{"127.0.0.1:7433", "0.0.0.0:5433", ""},
	{"127.0.0.1:7433", "", ""},
	{"0.0.0.0:7433", "127.0.0.1:5433", ""},
	{":7433", "127.0.0.1:5433", ""},
	{"[::]:7433", "[::1]:5433", ""},
	{"127.0.0.1:7433", "[::1]:5433", "127.0.0.1:7433"},
	{"localhost:7433", "localhost.:5433", "localhost:7433"},
	{"192.0.2.9:7433", "192.0.2.9:5433", "192.0.2.9:7433"},
}
