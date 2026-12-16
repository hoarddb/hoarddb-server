package harness_test

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// bug1052Placement is one bucket whose declaration and reverse-index documents are placed, told
// apart by the members that own their slots.
type bug1052Placement struct {
	name         string
	bucketID     uint64
	declOwner    string
	reverseOwner string
}

// bug1052Find creates buckets of database until it has one of each placement the test needs: a
// bucket whose declaration and reverse-index document are owned by the same member (so a drop run
// there reaches its last step) and one whose reverse-index document is owned by a member other
// than its declaration's. The bucket id is random, so it creates as many as it takes; the
// placement is checked, never assumed.
func bug1052Find(t *testing.T, c *harness.Cluster, database string) (same, remote bug1052Placement) {
	t.Helper()
	probe := c.Running()[0]
	dbID := uint64(c.Node(probe).State().Databases[0].ID)
	var haveSame, haveRemote bool
	for attempt := 0; attempt < 200 && (!haveSame || !haveRemote); attempt++ {
		name := fmt.Sprintf("drop%03d", attempt)
		encodedName, err := store.EncodeComponent(name)
		if err != nil {
			t.Fatalf("encoding %q: %v", name, err)
		}
		bug0834Retry(t, "creating "+name, func(ctx context.Context) error {
			_, err := c.Node(c.AwaitLeader(30*time.Second)).CreateBucket(ctx, database, name, wire.Field{Name: "name", Type: "string"})
			return err
		})
		bucket, err := c.Node(probe).ClientBucket(proofCtx(t), database, name)
		if err != nil {
			t.Fatalf("looking up bucket %q: %v", name, err)
		}
		var raw [8]byte
		binary.BigEndian.PutUint64(raw[:], bucket.BucketID)
		encodedID, err := store.EncodeComponent(raw[:])
		if err != nil {
			t.Fatalf("encoding bucket id %d: %v", bucket.BucketID, err)
		}
		declOwner, known := c.Node(probe).OwnerOfSlot(storage.SlotOf(storage.PlacementKey(database, "_buckets", encodedName)), dbID)
		if !known {
			continue
		}
		reverseOwner, known := c.Node(probe).OwnerOfSlot(storage.SlotOf(storage.PlacementKey(database, "_buckets", encodedID)), dbID)
		if !known {
			continue
		}
		placement := bug1052Placement{name: name, bucketID: bucket.BucketID, declOwner: declOwner, reverseOwner: reverseOwner}
		switch {
		case !haveSame && declOwner == reverseOwner:
			same, haveSame = placement, true
		case !haveRemote && declOwner != reverseOwner:
			remote, haveRemote = placement, true
		}
	}
	if !haveSame || !haveRemote {
		t.Fatalf("no bucket of 200 had its two documents on the same member (%v) or on two members (%v)", haveSame, haveRemote)
	}
	return same, remote
}

// bug1052ReversePresent reports whether the reverse-index document of bucketID is listed on member.
func bug1052ReversePresent(t *testing.T, c *harness.Cluster, database string, member string, bucketID uint64) (bool, error) {
	t.Helper()
	_, reverse, err := bug0938TryDocumentsOn(t, c, database, []string{member})
	if err != nil {
		return false, err
	}
	_, present := reverse[bucketID]
	return present, nil
}

// TestADropOnANetworkedNodeFreesTheBucketID is BUG-1052: on a ring cluster a bucket whose
// declaration and reverse-index document are both owned by the node running the drop goes all the
// way through the sweep, and then the step that frees the id asks that node's own declaration
// reader for the reverse document's state. A networked node's reader is networkDeclarations, which
// had no ReadReverseState, so the drop failed with "this declaration reader cannot read a
// reverse-index document's state", the declaration was already deleted, and the reverse-index
// document stayed dropping with its id never freed. The drop must succeed, the id's document must
// be gone, and the name must be creatable again.
func TestADropOnANetworkedNodeFreesTheBucketID(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{FastDetection: true})
	const database = "solo"
	bug0834Retry(t, "creating the database", func(ctx context.Context) error {
		_, err := c.Node(c.AwaitLeader(30*time.Second)).CreateDatabaseRF(ctx, database, 1)
		return err
	})
	c.AwaitConverged(30 * time.Second)
	home, _ := bug1052Find(t, c, database)
	c.AwaitLeases(30 * time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := c.Node(home.declOwner).DropBucket(ctx, database, home.name); err != nil {
		t.Fatalf("dropping bucket %q, whose declaration and reverse-index document are both owned by %s: %v\nwhat the user sees", home.name, home.declOwner, err)
	}
	c.Await("the reverse-index document of the dropped bucket to be gone", 30*time.Second, func() bool {
		present, err := bug1052ReversePresent(t, c, database, home.declOwner, home.bucketID)
		return err == nil && !present
	})
	// The id is freed only with its document: the name must be creatable again, and the create
	// mints a new id because the old one no longer resolves to this name.
	bug0834Retry(t, "creating "+home.name+" again", func(ctx context.Context) error {
		_, err := c.Node(c.AwaitLeader(30*time.Second)).CreateBucket(ctx, database, home.name, wire.Field{Name: "name", Type: "string"})
		return err
	})
	again, err := c.Node(c.Running()[0]).ClientBucket(proofCtx(t), database, home.name)
	if err != nil {
		t.Fatalf("looking up the re-created bucket %q: %v", home.name, err)
	}
	if again.BucketID == home.bucketID {
		t.Fatalf("the re-created bucket %q carries the freed id %016x, want a new one", home.name, home.bucketID)
	}
}

// TestADropWhoseReverseDocumentIsOnAnotherMemberCompletes is the other placement. Until BUG-1129
// was fixed it pinned a refusal: a drop's marker and deletes are read-modify-writes, which the ring
// refused to forward (SPEC-GAP U57-13), so a drop run from the declaration's owner while another
// member owned the bucket id's slot stopped at the reverse-index marker and named that member. The
// step is now sent to the key's owner, which runs the same guard under its pair lock, so the drop
// goes all the way: both documents are gone and the name can be created again under a new id.
func TestADropWhoseReverseDocumentIsOnAnotherMemberCompletes(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{FastDetection: true})
	const database = "solo"
	bug0834Retry(t, "creating the database", func(ctx context.Context) error {
		_, err := c.Node(c.AwaitLeader(30*time.Second)).CreateDatabaseRF(ctx, database, 1)
		return err
	})
	c.AwaitConverged(30 * time.Second)
	_, remote := bug1052Find(t, c, database)
	c.AwaitLeases(30 * time.Second)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := c.Node(remote.declOwner).DropBucket(ctx, database, remote.name); err != nil {
		t.Fatalf("dropping bucket %q from %s, whose reverse-index document %s owns: %v\nwhat the user sees", remote.name, remote.declOwner, remote.reverseOwner, err)
	}
	c.Await("both documents of the dropped bucket to be gone on every member", 30*time.Second, func() bool {
		declared, reverse, err := bug0938TryDocumentsOn(t, c, database, c.Running())
		if err != nil {
			return false
		}
		_, named := declared[remote.name]
		_, numbered := reverse[remote.bucketID]
		return !named && !numbered
	})
	bug0834Retry(t, "creating "+remote.name+" again", func(ctx context.Context) error {
		_, err := c.Node(c.AwaitLeader(30*time.Second)).CreateBucket(ctx, database, remote.name, wire.Field{Name: "name", Type: "string"})
		return err
	})
	again, err := c.Node(c.Running()[0]).ClientBucket(proofCtx(t), database, remote.name)
	if err != nil {
		t.Fatalf("looking up the re-created bucket %q: %v", remote.name, err)
	}
	if again.BucketID == remote.bucketID {
		t.Fatalf("the re-created bucket %q carries the freed id %016x, want a new one", remote.name, remote.bucketID)
	}
}
