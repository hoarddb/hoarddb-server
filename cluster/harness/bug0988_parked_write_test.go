package harness_test

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestCreateBucketInAnOlderDatabaseAfterAFollowerRestartNeedsNoRetry is BUG-0988's acceptance test:
// on three nodes, a database that existed before a follower restarted keeps the restart hold on
// every pair the follower owns, and each create bucket through the follower draws a fresh bucket id,
// so its reverse-index write is the first touch of a pair and meets that hold as it opens. A write
// that meets a hold parks until the hold ends, so no create is refused. Before the fix the write
// path answered Held and create bucket refused "its pair is held ... Retry ... in a few seconds" for
// each create whose pair the follower owned, about a third of them.
func TestCreateBucketInAnOlderDatabaseAfterAFollowerRestartNeedsNoRetry(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true})
	leaderID := c.AwaitLeader(10 * time.Second)
	leader := c.Node(leaderID)
	if err := proofRetryTransient(c, func() error { _, err := leader.CreateDatabaseRF(proofCtx(t), "a0", 3); return err }); err != nil {
		t.Fatalf("creating database a0: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	if err := proofRetryTransient(c, func() error {
		_, err := leader.CreateBucket(proofCtx(t), "a0", "Item", wire.Field{Name: "N", Type: "int"})
		return err
	}); err != nil {
		t.Fatalf("creating bucket Item in a0: %v", err)
	}
	var follower string
	for _, id := range c.IDs() {
		if id != leaderID {
			follower = id
			break
		}
	}
	c.Kill(follower)
	c.Restart(follower)
	held, err := bug0987CreateBuckets(t, c, follower, "a0", "Older")
	if err != nil || len(held) > 0 {
		t.Fatalf("database a0, created before %s restarted, through it: error %v, %d of %d creates refused by a held pair (first: %v; %s)",
			follower, err, len(held), bug0987Buckets, firstErr(held), bug0987HoldDetail(c, follower, "a0"))
	}
}
