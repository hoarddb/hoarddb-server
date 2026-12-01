package server

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/ring"
)

// TestARealMemberThatMissedItsRemovalStillMarksItselfRemoved: the rule above
// is for a node no member has confirmed. A confirmed member partitioned
// across its own removal learns it on reconnect from the members' history,
// and marks itself removed, as before.
func TestARealMemberThatMissedItsRemovalStillMarksItselfRemoved(t *testing.T) {
	tc := newTestCluster(t, 4, 3)
	defer tc.stop()
	const removedIndex = 3
	removedID := tc.addrs[removedIndex]
	missing := clusterOf(tc, removedIndex)

	release := make(chan struct{})
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	held := func(inner peerConn) peerConn { return &heldAllConn{peerConn: inner, release: release} }
	for index := range tc.nodes {
		if index == removedIndex {
			continue
		}
		wrapPeerConn(clusterOf(tc, index).peerFor(ring.Node{ID: removedID, Addr: removedID}), held)
		wrapPeerConn(missing.peerFor(ring.Node{ID: tc.addrs[index], Addr: tc.addrs[index]}), held)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := clusterOf(tc, 0).proposeRemoval(ctx, removedID); err != nil {
		t.Fatalf("removing node %d: %v", removedIndex+1, err)
	}
	if missing.removed() || missing.bootstrapped.Load() {
		t.Fatalf("test setup: the partitioned member is removed=%v bootstrapped=%v before it reconnects", missing.removed(), missing.bootstrapped.Load())
	}

	close(release)
	released = true
	deadline := time.Now().Add(20 * time.Second)
	for !missing.removed() {
		if time.Now().After(deadline) {
			t.Fatalf("a member that missed its own removal reconnected and did not mark itself removed (epoch %d)", missing.Epoch())
		}
		missing.wakeGossip()
		time.Sleep(50 * time.Millisecond)
	}
}
