package server

import (
	"slices"
	"testing"
)

// The joiner learns its previous owner (on-demand pull build doc step 9; spec
// §6.7, O-7 (b)): the answer a joiner adopts its join from — a gossip answer
// or the join's commit — carries the cluster's record of the joiner's
// provisional epoch, which the joiner writes over its provisional record, so
// its take-over asks the bucket's previous owner first instead of every
// member.

// founderRecordAt fails the test unless c's history records epoch with
// exactly the member IDs want.
func founderRecordAt(t *testing.T, c *Cluster, epoch uint64, want []string) {
	t.Helper()
	members, recorded := c.membersAt(epoch)
	if !recorded {
		t.Fatalf("%s's history does not record epoch %d; want the cluster's record %v", c.self.ID, epoch, want)
	}
	got := memberIDsOf(members)
	slices.Sort(got)
	sorted := slices.Sorted(slices.Values(want))
	if !slices.Equal(got, sorted) {
		t.Errorf("%s's history records epoch %d as %v; want the cluster's record %v", c.self.ID, epoch, got, sorted)
	}
}

// skipGossipOf skips nodeID's gossip reconciliations, both sides, until the
// test ends: what it adopts, it adopts from a membership change's commit.
func skipGossipOf(t *testing.T, nodeID string) {
	t.Helper()
	skip := func(at, _, _ string) bool { return at == nodeID }
	gossipReconcileHook.Store(&skip)
	t.Cleanup(func() { gossipReconcileHook.Store(nil) })
}

// TestAJoinerRestartedMidJoinKeepsTheFoundingRecord is §6.7's restart seam: a
// newcomer that has written the cluster's record of its provisional epoch over
// its own, and crashed before membership.json moved, starts again on its
// provisional view. Loading the history at start keeps the cluster's record
// of that epoch (it is the current epoch's record), so ringAt(1) is the
// cluster's ring, not the seed view. Guard: the start does not write the seed
// view back over an existing record.
func TestAJoinerRestartedMidJoinKeepsTheFoundingRecord(t *testing.T) {
	tc := newTestCluster(t, 2, 3)
	t.Cleanup(tc.stop)
	ports := reserveNodePorts(t)
	skipGossipOf(t, ports.ringAddr)
	newcomer := startJoinTarget(t, tc, ports, tc.token)
	t.Cleanup(func() { _ = newcomer.client.Close() })
	c := newcomer.server.core.cluster
	if !c.bootstrapped.Load() || c.Epoch() != InitialEpoch {
		t.Fatalf("setup: the newcomer is not provisional at epoch %d (bootstrapped %t, epoch %d)", InitialEpoch, c.bootstrapped.Load(), c.Epoch())
	}
	founders := peersToNodes(tc.nodes[0].server.core.cluster.memberNodes())
	if err := c.overwriteMembership(InitialEpoch, founders); err != nil {
		t.Fatalf("writing the cluster's record of epoch %d: %v", InitialEpoch, err)
	}
	// What a start does with the node store it finds.
	if err := c.loadMembershipHistory(); err != nil {
		t.Fatalf("loading the history as a start does: %v", err)
	}
	founderRecordAt(t, c, InitialEpoch, memberIDsOf(founders))
	placed, recorded := c.ringAt(InitialEpoch)
	if !recorded {
		t.Fatalf("ringAt(%d) is not recorded after the restart", InitialEpoch)
	}
	if nodeListed(placed.Nodes(), c.self.ID) {
		t.Errorf("ringAt(%d) places on the newcomer itself: the seed view came back", InitialEpoch)
	}
}
