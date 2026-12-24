package wire_test

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestRingStateAccessorsNameTheLeader: in a three-node cluster exactly one node leads, all share
// the term, and every node has counted the election that made the leader.
func TestRingStateAccessorsNameTheLeader(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{FastDetection: true})
	c.AwaitLeader(30 * time.Second)
	c.AwaitConverged(30 * time.Second)
	leaders := 0
	for _, id := range c.IDs() {
		node := c.Node(id)
		if node.IsLeader() {
			leaders++
		}
		if node.RaftTerm() == 0 {
			t.Errorf("node %s reports term 0 in a formed cluster", id)
		}
		if got := node.LeaderChanges(); got < 1 {
			t.Errorf("node %s saw a leader but counts %d leader changes, want at least 1", id, got)
		}
		if got := node.MemberStateCounts()[cluster.MemberActive]; got != 3 {
			t.Errorf("node %s counts %d active members, want 3", id, got)
		}
	}
	if leaders != 1 {
		t.Fatalf("%d nodes report they lead, want exactly 1", leaders)
	}
}

// TestLeaderChangeCountsOnce: when the leader stops, each survivor's counter rises by one, not once
// per heartbeat or per empty-leader look.
func TestLeaderChangeCountsOnce(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{FastDetection: true})
	old := c.AwaitLeader(30 * time.Second)
	c.AwaitConverged(30 * time.Second)
	before := map[string]uint64{}
	for _, id := range c.IDs() {
		before[id] = c.Node(id).LeaderChanges()
		if before[id] == 0 {
			t.Fatalf("node %s counts no leader change after the first election", id)
		}
	}
	c.Stop(old)
	next := c.AwaitLeader(30 * time.Second)
	time.Sleep(2 * time.Second)
	for _, id := range c.Running() {
		if got := c.Node(id).LeaderChanges() - before[id]; got != 1 {
			t.Errorf("node %s (new leader %s) counted %d leader changes for one handover, want 1", id, next, got)
		}
	}
}

// TestRingFormatAndVersionAreTheNodes: the accessors read what the node holds.
func TestRingFormatAndVersionAreTheNodes(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{FastDetection: true})
	c.AwaitLeader(30 * time.Second)
	node := c.Node(c.IDs()[0])
	if node.RingFormat() < 1 {
		t.Errorf("RingFormat = %d, want the marker's number (at least 1)", node.RingFormat())
	}
	if node.ClusterVersion() < 1 {
		t.Errorf("ClusterVersion = %d, want the applied version (at least 1)", node.ClusterVersion())
	}
}
