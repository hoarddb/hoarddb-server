package wire

import (
	"context"
	"testing"
)

// BUG-1087: bucketByID walked the topology's last built view instead of the current one. A
// follower never rebuilds the view on its own, so a member that had applied a database row
// (state_seq moved, so mayBeBehind said "current") still searched a view without it, found no
// reverse index, and told a client that had just been told "created" that no bucket has the id.
// The fixture makes the view stale by installing one that holds no database, the shape a
// follower is in between applying the row and the next reader's rebuild.
func TestBucketByIDSearchesTheCurrentViewNotTheLastBuiltOne(t *testing.T) {
	ctx := context.Background()
	node := s0OpenClusterNode(t, t.TempDir(), nil)
	if _, err := node.CreateDatabaseRF(ctx, u30iDB, 1); err != nil {
		t.Fatalf("CreateDatabaseRF %s: %v", u30iDB, err)
	}
	bucketID, err := node.CreateBucket(ctx, u30iDB, "Box", Field{Name: "Name", Type: "string"})
	if err != nil {
		t.Fatalf("CreateBucket Box in %s: %v", u30iDB, err)
	}
	built := node.topology.view.Load()
	stale := *built
	stale.byID = map[uint64]databaseRow{}
	node.topology.view.Store(&stale)
	node.topology.seq.Store(built.seq - 1)

	ref, err := node.bucketByID(ctx, bucketID, func(string, string) error { return nil })
	if err != nil {
		t.Fatalf("a bucket the node holds, looked up while the last built view lacked its database: %v", err)
	}
	if ref.name != "Box" {
		t.Fatalf("the lookup resolved %q, want Box", ref.name)
	}
}
