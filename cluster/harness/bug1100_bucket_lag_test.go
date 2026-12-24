package harness_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// These tests pin what BUG-1100 feared and the code already does: a bucket's row is a slot
// document, not Raft state, so an owner that lags on Raft still resolves the bucket from the ring,
// and a forwarded store read passes refusedUntilApplied in serveForwardRead before it reaches
// serveForwardField. The bug was not reproduced; they keep it from regressing.

// bug1100Fixture returns a lagging cluster whose database is applied everywhere, the creator,
// the laggard, and a bucket created through the creator that the laggard has not applied yet.
func bug1100Fixture(t *testing.T, lag time.Duration) (c *harness.Cluster, creator, laggard *wire.Node, id string) {
	t.Helper()
	c, creator, laggard = laggingMemberCluster(t, lag)
	if _, err := creator.CreateDatabaseRF(proofCtx(t), "b1100", 1); err != nil {
		t.Fatalf("creating the database: %v", err)
	}
	c.AwaitConverged(60 * time.Second)
	// BUG-1153: the lag is most of the 500 ms quorum bound, so a majority round rests on the leader
	// and one follower alone and a loaded host can age it past the bound; the setup create is then
	// refused NO_QUORUM, which says nothing was done. Wait for a fresh round and send again.
	err := proofRetryTransient(c, func() error {
		_, createErr := creator.CreateBucket(proofCtx(t), "b1100", "logs",
			wire.Field{Name: "name", Type: "string"}, wire.Field{Name: "Queue", Type: "fifoStore"})
		return createErr
	})
	if err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	laggardID := ""
	for _, nodeID := range c.IDs() {
		if c.Node(nodeID) == laggard {
			laggardID = nodeID
		}
	}
	for i := range 4000 {
		id = fmt.Sprintf("doc-%d", i)
		owner, _, err := creator.Owner(proofCtx(t), "b1100", "logs", id)
		if err == nil && owner == laggardID {
			return c, creator, laggard, id
		}
	}
	t.Fatal("no document id is owned by the laggard")
	return
}

// TestAnInsertRightAfterCreateBucketWaitsForALaggingOwner (BUG-1100): the owner knows the database
// but has not applied the new bucket's row, so a forwarded insert must be held, not refused with
// ids.
func TestAnInsertRightAfterCreateBucketWaitsForALaggingOwner(t *testing.T) {
	c, creator, _, id := bug1100Fixture(t, 400*time.Millisecond)
	if err := bug1100Insert(t, c, creator, id); err != nil {
		t.Fatalf("insert right after create bucket through a member whose owner lags: %v", err)
	}
}

// TestAnInsertThroughTheLaggardRightAfterCreateBucketWaits: the member that lags is the one asked.
func TestAnInsertThroughTheLaggardRightAfterCreateBucketWaits(t *testing.T) {
	c, _, laggard, _ := bug1100Fixture(t, 400*time.Millisecond)
	for i := range 6 {
		id := fmt.Sprintf("via-%d", i)
		if err := bug1100InsertThroughLaggard(t, c, laggard, id); err != nil {
			t.Fatalf("insert %s through the lagging member right after create bucket: %v", id, err)
		}
	}
}

// TestAnInsertThroughTheLaggardAfterCreateBucketSurvivesATransientNoQuorum (BUG-1210): on a loaded
// host the laggard can lose its lease for a moment and answer LEASE_LAPSED or NO_QUORUM, which
// says nothing was written and passes by itself. The stall makes that refusal certain; the insert
// loop must still reach the accepted answer.
func TestAnInsertThroughTheLaggardAfterCreateBucketSurvivesATransientNoQuorum(t *testing.T) {
	c, _, laggard, _ := bug1100Fixture(t, 400*time.Millisecond)
	bug1100StallQuorum(t, c, 1500*time.Millisecond)
	for i := range 6 {
		id := fmt.Sprintf("via-stall-%d", i)
		if err := bug1100InsertThroughLaggard(t, c, laggard, id); err != nil {
			t.Fatalf("insert %s through the lagging member right after create bucket, during a quorum stall: %v", id, err)
		}
	}
}

// TestAStoreReadRightAfterCreateBucketWaitsForALaggingOwner (BUG-1100): the same for a forwarded
// store-field read.
func TestAStoreReadRightAfterCreateBucketWaitsForALaggingOwner(t *testing.T) {
	c, creator, _, id := bug1100Fixture(t, 400*time.Millisecond)
	bug1100AssertCountNotFound(t, c, creator, id)
}

// bug1100Insert sends the insert under test through creator. BUG-1160: the lag is most of the
// 500 ms quorum bound, so a loaded host can age a majority round past it and the insert is
// refused NO_QUORUM, which says nothing was done; that refusal alone is sent again, bounded by
// proofRetryTransient. Any other answer, the BUG-1100 refusal included, is returned as it came.
func bug1100Insert(t *testing.T, c *harness.Cluster, creator *wire.Node, id string) error {
	t.Helper()
	return proofRetryTransient(c, func() error {
		_, err := creator.Insert(proofCtx(t), "b1100", "logs", bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "x"}})
		return err
	})
}

// bug1100InsertThroughLaggard sends the insert under test through laggard. BUG-1210: as in
// bug1100Insert, a loaded host can age the laggard's lease or majority round past the bound and
// refuse LEASE_LAPSED or NO_QUORUM, which says nothing was done; proofRetryTransient sends it
// again, while any other answer, the BUG-1100 refusal included, is returned as it came.
func bug1100InsertThroughLaggard(t *testing.T, c *harness.Cluster, laggard *wire.Node, id string) error {
	t.Helper()
	return proofRetryTransient(c, func() error {
		_, err := laggard.Insert(proofCtx(t), "b1100", "logs", bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "x"}})
		return err
	})
}

// bug1100AssertCountNotFound sends the store read under test through creator and wants the
// owner's NOT_FOUND for a document nobody inserted.
func bug1100AssertCountNotFound(t *testing.T, c *harness.Cluster, creator *wire.Node, id string) {
	t.Helper()
	// BUG-1161: a NO_QUORUM or LEASE_LAPSED refusal from a loaded host is sent again, as in
	// bug1100Insert; the NOT_FOUND below is not transient, so it ends the retry at once.
	err := proofRetryTransient(c, func() error {
		_, countErr := creator.CountField(proofCtx(t), wire.StoreTarget{Database: "b1100", Bucket: "logs", ID: id, Field: "Queue"})
		return countErr
	})
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeNotFound || !strings.Contains(refusal.Message, `document "`+id+`" is not in b1100.logs`) {
		t.Fatalf("count of a document nobody inserted, right after create bucket through a member whose owner lags: %v, want the owner's NOT_FOUND naming the document and bucket", err)
	}
}

// bug1100StallQuorum delays every follower's lease requests to the leader past the 500 ms
// quorum bound for stall, as a loaded host does (BUG-1160, BUG-1161), and waits until each
// follower's last confirmed majority round has aged past the bound, so the operation sent next
// meets NO_QUORUM on whichever member serves it. The laggard keeps its Raft lag.
func bug1100StallQuorum(t *testing.T, c *harness.Cluster, stall time.Duration) {
	t.Helper()
	leaderID := c.AwaitLeader(10 * time.Second)
	var followers []string
	for _, nodeID := range c.IDs() {
		if nodeID != leaderID {
			followers = append(followers, nodeID)
			c.DelayChannel(nodeID, leaderID, transport.ChannelControl, stall)
		}
	}
	restore := time.AfterFunc(stall, func() {
		for _, nodeID := range followers {
			c.DelayChannel(nodeID, leaderID, transport.ChannelControl, 0)
		}
	})
	t.Cleanup(func() { restore.Stop() })
	deadline := time.Now().Add(10 * time.Second)
	for _, nodeID := range followers {
		for !c.Node(nodeID).QuorumLost() {
			if time.Now().After(deadline) {
				t.Fatalf("the stall never aged %s's quorum round past the bound", nodeID)
			}
			// sleep-lint:allow poll pacing inside a 10 s deadline loop
			time.Sleep(5 * time.Millisecond)
		}
	}
}

// TestAStoreReadAfterCreateBucketSurvivesATransientNoQuorum (BUG-1161): on a loaded host a
// majority round can age past the 500 ms bound while the fixture's laggard lags, and the read
// under test is then refused NO_QUORUM, which is retryable and says nothing was done. The stall
// makes that refusal certain; the read must still reach the BUG-1100 answer.
func TestAStoreReadAfterCreateBucketSurvivesATransientNoQuorum(t *testing.T) {
	c, creator, _, id := bug1100Fixture(t, 400*time.Millisecond)
	bug1100StallQuorum(t, c, 1500*time.Millisecond)
	bug1100AssertCountNotFound(t, c, creator, id)
}

// TestAnInsertAfterCreateBucketSurvivesATransientNoQuorum (BUG-1160): the same for the insert.
func TestAnInsertAfterCreateBucketSurvivesATransientNoQuorum(t *testing.T) {
	c, creator, _, id := bug1100Fixture(t, 400*time.Millisecond)
	bug1100StallQuorum(t, c, 1500*time.Millisecond)
	if err := bug1100Insert(t, c, creator, id); err != nil {
		t.Fatalf("insert through a member whose owner lags, during a quorum stall: %v", err)
	}
}
