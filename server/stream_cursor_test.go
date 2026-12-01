package server

import (
	"context"
	"testing"
	"time"
)

// Dispatch 5 of the replication stream: retention over every member's cursor,
// and the advance notice that keeps an idle stream from holding the log
// (spec §19.3.9, §19.3.10).

// streamTo is the peer object of from's stream to the node at index.
func streamTo(t *testing.T, tc *testCluster, from, to int) *peer {
	t.Helper()
	cluster := tc.nodes[from].server.core.cluster
	return cluster.peerFor(mustNode(t, cluster, tc.addrs[to]))
}

// caughtUpWithin waits until p's stream has replayed the log to its peer and
// the peer has acknowledged it.
func caughtUpWithin(t *testing.T, p *peer, wait time.Duration) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), wait)
	defer cancel()
	if err := catchUpPeer(ctx, p); err != nil {
		t.Fatalf("the stream to %s did not catch up: %v", p.node.ID, err)
	}
}
