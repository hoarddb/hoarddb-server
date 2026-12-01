package server

import (
	"testing"
)

// Nested buckets step 8: a field write is an ordinary write to its parent
// bucket, so every test here drives the cluster's own paths — placement,
// replication, replay, commutation, the join fence — and asserts that a
// field store rides them with no mechanism of its own.

// ownerIndexOf is the index of the node that owns (database, bucket).
func ownerIndexOf(t *testing.T, tc *testCluster, bucket string) int {
	t.Helper()
	owner, err := tc.nodes[0].server.core.cluster.Owner(placementOf(testDatabase, bucket))
	if err != nil {
		t.Fatalf("owner of %q: %v", bucket, err)
	}
	return nodeIndexByAddr(t, tc.addrs, owner.ID)
}
