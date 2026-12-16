package wire_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// BUG-1136: mayBeBehind took the local Raft state Leader as proof that this node's committed
// state is the cluster's, so a leader cut off from every voter, which keeps that state until its
// lease runs out, answered a keyed miss with the final PERMISSION_DENIED. A successor may have
// created the bucket meanwhile; the cut leader cannot know, so its answer must be the transient
// UNAVAILABLE. The lease here is two seconds, so the cut leader is still in state Leader when it
// is asked. The id is one no database holds: to a leader that cannot reach a quorum it is
// indistinguishable from one a successor just created. Before the cut, a healthy leader must
// still answer a true miss as final.
func TestADeposedLeaderDoesNotAnswerAKeyedMissAsFinal(t *testing.T) {
	const database, missing = "app", uint64(0x7eadbeef1136)
	c := harness.NewCluster(t, 3, harness.Options{RaftTimeout: 4 * time.Second, NoDetection: true})
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	leaderID := c.AwaitLeader(30 * time.Second)
	leader := c.Node(leaderID)
	if _, err := leader.CreateDatabaseRF(ctx, database, 3); err != nil {
		t.Fatalf("CreateDatabaseRF %s: %v", database, err)
	}
	c.AwaitConverged(30 * time.Second)

	var coded *cluster.Error
	err := leader.BucketByIDForTest(ctx, missing)
	if !errors.As(err, &coded) || coded.Code != cluster.CodePermissionDenied {
		t.Fatalf("a healthy leader answered a true keyed miss with %v, want the final PERMISSION_DENIED", err)
	}

	for _, id := range c.IDs() {
		if id != leaderID {
			c.BlockOneWay(leaderID, id, true)
			c.BlockOneWay(id, leaderID, true)
		}
	}
	if !leader.IsLeader() {
		t.Fatalf("%s left state Leader before it was asked; the two-second lease should have held it", leaderID)
	}
	err = leader.BucketByIDForTest(ctx, missing)
	if !errors.As(err, &coded) || coded.Code != cluster.CodeUnavailable {
		t.Fatalf("a leader cut off from every voter answered a keyed miss with %v, want the transient UNAVAILABLE", err)
	}
}
