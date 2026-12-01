package server

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// Dispatch 9, step 9.3: a removed node remembers, and stays a source (T-117;
// A-9.3).

// heldAllConn holds every request sent on it until release is closed or the
// request's context ends: a connection a partition holds, gossip included.
type heldAllConn struct {
	peerConn
	release <-chan struct{}
}

func (h *heldAllConn) SendRequest(ctx context.Context, lane transport.Lane, op transport.Opcode, payload []byte) (*transport.Frame, error) {
	select {
	case <-h.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return h.peerConn.SendRequest(ctx, lane, op, payload)
}

// removeAndTell removes the node at removedIndex through via and hands it what
// the next gossip round would, so a test does not wait twenty seconds for it.
func removeAndTell(t *testing.T, tc *testCluster, via, removedIndex int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	proposer := clusterOf(tc, via)
	if err := proposer.proposeRemoval(ctx, tc.addrs[removedIndex]); err != nil {
		t.Fatalf("removing node %d: %v", removedIndex+1, err)
	}
	if err := clusterOf(tc, removedIndex).reconcileMembership(proposer.self.ID, proposer.memberNodes(), proposer.memberIDs(), proposer.Epoch()); err != nil {
		t.Fatalf("telling node %d of its removal: %v", removedIndex+1, err)
	}
}

// TestARemovedNodeFollowsALaterEpoch: a removed node shown the next epoch by a
// member of the membership it recorded rewrites its record and its view, so a
// member's pull from it on that epoch is not refused across epochs. Guard: no
// rewrite.
func TestARemovedNodeFollowsALaterEpoch(t *testing.T) {
	tc := newTestCluster(t, 5, 3)
	defer tc.stop()
	const removedIndex, laterIndex = 4, 3
	removeAndTell(t, tc, 0, removedIndex)
	removed := clusterOf(tc, removedIndex)
	firstRemoval := removed.Epoch()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	proposer := clusterOf(tc, 0)
	if err := proposer.proposeRemoval(ctx, tc.addrs[laterIndex]); err != nil {
		t.Fatalf("removing node %d: %v", laterIndex+1, err)
	}
	later := proposer.Epoch()
	if err := removed.reconcileMembership(proposer.self.ID, proposer.memberNodes(), proposer.memberIDs(), later); err != nil {
		t.Fatalf("showing the removed node epoch %d: %v", later, err)
	}

	record, found, err := readRemovalRecord(removed.s.kv)
	if err != nil || !found || record.Epoch != later {
		t.Errorf("the removed node's record of its removal is at epoch %d (found %v, %v); it was shown epoch %d (it was removed at %d)",
			record.Epoch, found, err, later, firstRemoval)
	}
	if refusal := removed.refuseAPullAcrossEpochs(MigrateStartRequest{FromNode: proposer.self.ID, Database: testDatabase, Bucket: testBucket, Epoch: later}); refusal != nil {
		t.Errorf("the removed node refuses a member's pull on epoch %d across epochs: %v", later, refusal)
	}
}
