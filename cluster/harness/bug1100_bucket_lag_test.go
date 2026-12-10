package harness_test

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// These tests pin what BUG-1100 feared and the code already does: a bucket's row is a slot
// document, not Raft state, so an owner that lags on Raft still resolves the bucket from the ring,
// and a forwarded store read passes refusedUntilApplied in serveForwardRead before it reaches
// serveForwardField. The bug was not reproduced; they keep it from regressing.

// bug1100Fixture returns a lagging cluster whose database is applied everywhere, the creator,
// the laggard, and a bucket created through the creator that the laggard has not applied yet.
func bug1100Fixture(t *testing.T, lag time.Duration) (creator, laggard *wire.Node, id string) {
	t.Helper()
	c, creator, laggard := laggingMemberCluster(t, lag)
	if _, err := creator.CreateDatabaseRF(proofCtx(t), "b1100", 1); err != nil {
		t.Fatalf("creating the database: %v", err)
	}
	c.AwaitConverged(60 * time.Second)
	if _, err := creator.CreateBucket(proofCtx(t), "b1100", "logs",
		wire.Field{Name: "name", Type: "string"}, wire.Field{Name: "Queue", Type: "fifoStore"}); err != nil {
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
			return creator, laggard, id
		}
	}
	t.Fatal("no document id is owned by the laggard")
	return
}

// TestAnInsertRightAfterCreateBucketWaitsForALaggingOwner (BUG-1100 finding 2): the owner knows the
// database but has not applied the new bucket's row, so a forwarded insert must be held, not
// refused with ids.
func TestAnInsertRightAfterCreateBucketWaitsForALaggingOwner(t *testing.T) {
	creator, _, id := bug1100Fixture(t, 400*time.Millisecond)
	if _, err := creator.Insert(proofCtx(t), "b1100", "logs", bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "x"}}); err != nil {
		t.Fatalf("insert right after create bucket through a member whose owner lags: %v", err)
	}
}

// TestAnInsertThroughTheLaggardRightAfterCreateBucketWaits: the member that lags is the one asked.
func TestAnInsertThroughTheLaggardRightAfterCreateBucketWaits(t *testing.T) {
	creator, laggard, _ := bug1100Fixture(t, 400*time.Millisecond)
	for i := range 6 {
		id := fmt.Sprintf("via-%d", i)
		if _, err := laggard.Insert(proofCtx(t), "b1100", "logs", bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "x"}}); err != nil {
			t.Fatalf("insert %s through the lagging member right after create bucket: %v", id, err)
		}
	}
	_ = creator
}

// TestAStoreReadRightAfterCreateBucketWaitsForALaggingOwner (BUG-1100 finding 1): the same for a
// forwarded store-field read.
func TestAStoreReadRightAfterCreateBucketWaitsForALaggingOwner(t *testing.T) {
	creator, _, id := bug1100Fixture(t, 400*time.Millisecond)
	_, err := creator.CountField(proofCtx(t), wire.StoreTarget{Database: "b1100", Bucket: "logs", ID: id, Field: "Queue"})
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeNotFound || !strings.Contains(refusal.Message, `document "`+id+`" is not in b1100.logs`) {
		t.Fatalf("count of a document nobody inserted, right after create bucket through a member whose owner lags: %v, want the owner's NOT_FOUND naming the document and bucket", err)
	}
}
