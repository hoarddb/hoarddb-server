package wire

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// openAtLevel opens a one-voter cluster node that declares exactly state level level, so its committed
// cluster version is level, and creates database app with bucket User on it.
func openAtLevel(t *testing.T, level uint8) (*Node, *vouchOwner) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	declared := cluster.StateRange{Min: level, Max: level, Writes: level}
	node, err := OpenNode(ctx, vouchedTestConfig(t, NodeConfig{Dir: t.TempDir(), NodeID: "s0", Cluster: &ClusterOptions{
		Listener: listener, InsecureTestOnly: true, RaftLogger: hclog.NewNullLogger(), StateRange: &declared,
	}}))
	if err != nil {
		t.Fatalf("opening a node at state level %d: %v", level, err)
	}
	t.Cleanup(func() { _ = node.Close() })
	dbID := s0Schema(t, node)
	if got := node.raft.ClusterVersion(); got != level {
		t.Fatalf("PRECONDITION NOT REACHED: the cluster runs version %d, want %d", got, level)
	}
	encID, err := store.EncodeComponent("User")
	if err != nil {
		t.Fatal(err)
	}
	owner := &vouchOwner{t: t, node: node, dbID: dbID, encID: encID,
		slot: storage.SlotOf(storage.PlacementKey(u30iDB, "_buckets", encID))}
	return node, owner
}

// TestTheFetcherOfANodeVouchesOnlyAtLevel8 (BUG-1050): the closure Node.wire gives the Fetcher reads the
// node's own committed cluster version, so a member below level 8 never asks for a vouch (an older owner
// would refuse sub-kind 4) and one at level 8 always does. The tests that inject FetcherConfig.Vouching
// themselves never reach this closure.
func TestTheFetcherOfANodeVouchesOnlyAtLevel8(t *testing.T) {
	for _, tc := range []struct {
		level uint8
		want  bool
	}{{7, false}, {8, true}} {
		node, _ := openAtLevel(t, tc.level)
		if got := node.fetcher.cfg.Vouching(); got != tc.want {
			t.Errorf("a node at cluster version %d has Vouching() = %v, want %v", tc.level, got, tc.want)
		}
	}
}

// TestTheReceiverServesSubKind4AtAnyLevel (BUG-1050): the owner does not look at its own cluster version
// when it is asked a vouched read; only the sender gates. A node at version 7 that is sent sub-kind 4 (by a
// member that already runs 8) answers it, at the version it has published.
func TestTheReceiverServesSubKind4AtAnyLevel(t *testing.T) {
	_, owner := openAtLevel(t, 7)
	published := owner.published()
	answer := owner.serve(true, published)
	if answer.err != nil || !answer.found || answer.vouched != published {
		t.Fatalf("a node at cluster version 7 answered sub-kind 4 with found %v, vouched %d, err %v; want the declaration vouched at %d",
			answer.found, answer.vouched, answer.err, published)
	}
}
