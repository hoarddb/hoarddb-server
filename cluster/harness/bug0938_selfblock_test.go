package harness_test

import (
	"context"
	"encoding/binary"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// TestACopyThatOwnsTheReverseSlotReadsTheEntryFromAnotherMember is the deterministic pin of the
// self-block of BUG-0938. When a new owner applies a catch-up record of a bucket whose reverse
// document is missing from its own store, the entry is resolved through the slot's owner, which is
// the node itself (a new owner is not a copy, so nothing routes the read elsewhere), and a read of
// its own Badger finds nothing; the entry may sit behind the record in the same catch-up, so
// waiting for it waits for itself. Here a replication factor 2 database keeps the document on two
// members: it is deleted from the owner's raw store only, the owner's declaration cache is
// emptied, and the owner must still resolve the id, from the copy. Without the read of the other
// members' stores it refuses with the missing-entry text.
func TestACopyThatOwnsTheReverseSlotReadsTheEntryFromAnotherMember(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{FastDetection: true, WCTimeout: 5 * time.Second})
	const database = "pair"
	bug0834Retry(t, "creating the database", func(ctx context.Context) error {
		_, err := c.Node(c.AwaitLeader(30*time.Second)).CreateDatabaseRF(ctx, database, 2)
		return err
	})
	c.AwaitConverged(30 * time.Second)
	c.AwaitLeases(30 * time.Second)
	bug0834Retry(t, "creating the bucket", func(ctx context.Context) error {
		_, err := c.Node(c.AwaitLeader(30*time.Second)).CreateBucket(ctx, database, "orders", wire.Field{Name: "name", Type: "string"})
		return err
	})
	probe := c.Running()[0]
	bucket, err := c.Node(probe).ClientBucket(proofCtx(t), database, "orders")
	if err != nil {
		t.Fatalf("looking up the bucket: %v", err)
	}
	var raw [8]byte
	binary.BigEndian.PutUint64(raw[:], bucket.BucketID)
	encodedID, err := store.EncodeComponent(raw[:])
	if err != nil {
		t.Fatalf("encoding the bucket id: %v", err)
	}
	dbID := uint64(c.Node(probe).State().Databases[0].ID)
	owner, known := c.Node(probe).OwnerOfSlot(storage.SlotOf(storage.PlacementKey(database, "_buckets", encodedID)), dbID)
	if !known {
		t.Fatal("no owner is known for the slot of the reverse document")
	}
	// The create answered only once both copies of the reverse document were durable (an RF 2 write
	// at majority is not a success when degraded), so the owner's copy holds it too.
	if err := c.Node(owner).DropReverseDocumentForTest(database, bucket.BucketID); err != nil {
		t.Fatalf("dropping the reverse document at %s: %v", owner, err)
	}
	if err := c.Node(owner).ForgetDeclarationsForTest(database); err != nil {
		t.Fatalf("emptying the declaration cache of %s: %v", owner, err)
	}
	err = c.Node(owner).SchemaReady(dbID, cluster.Op{BucketID: bucket.BucketID, DeclVersion: 1})
	if err != nil {
		t.Fatalf("%s could not resolve bucket id %016x with the entry gone from its own store and present at its copy: %v", owner, bucket.BucketID, err)
	}
	t.Logf("%s resolved bucket id %016x from another member", owner, bucket.BucketID)
}
