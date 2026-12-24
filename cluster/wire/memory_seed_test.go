package wire

import (
	"bytes"
	"context"
	"testing"
)

// TestPairDumpOfAMemoryDatabaseHoldsItsDocuments pins that a seed or dump cut of a memory database
// reads the volatile store: the document's bytes are in the pair range though the durable store
// holds none of them.
func TestPairDumpOfAMemoryDatabaseHoldsItsDocuments(t *testing.T) {
	node := openMemoryNode(t, 0)
	ctx := context.Background()
	if _, err := node.Insert(ctx, "cache", "Session", sessionDoc("s1", "grace-hopper")); err != nil {
		t.Fatal(err)
	}
	dbID, ok := node.topology.DatabaseID("cache")
	if !ok {
		t.Fatal("database cache not in the topology")
	}
	slot, err := PlacementOf("cache", "Session", "s1")
	if err != nil {
		t.Fatal(err)
	}
	_, entries, err := node.PairDump(slot, dbID)
	if err != nil {
		t.Fatalf("PairDump: %v", err)
	}
	found := false
	for _, entry := range entries {
		if bytes.Contains(entry.Value, []byte("grace-hopper")) {
			found = true
		}
	}
	if !found {
		t.Fatalf("the dump of %d entries holds no document of the memory database", len(entries))
	}
}

// TestSyncOfAMemoryDatabaseFlushesNothing pins that sync on a memory database succeeds: there is
// no log to flush, so a loader needs no branch.
func TestSyncOfAMemoryDatabaseFlushesNothing(t *testing.T) {
	node := openMemoryNode(t, 0)
	ctx := context.Background()
	if _, err := node.Insert(ctx, "cache", "Session", sessionDoc("s1", "ada")); err != nil {
		t.Fatal(err)
	}
	if _, err := node.SyncDatabase(ctx, "cache"); err != nil {
		t.Fatalf("SyncDatabase on a memory database: %v", err)
	}
}

// TestDropBucketOfAMemoryDatabaseHidesItsDocuments pins that a dropped memory bucket's documents
// are unreadable. The sweep that frees the volatile bytes is asynchronous; its byte count is not
// asserted here.
func TestDropBucketOfAMemoryDatabaseHidesItsDocuments(t *testing.T) {
	node := openMemoryNode(t, 0)
	ctx := context.Background()
	for _, id := range []string{"a", "b", "c", "d"} {
		if _, err := node.Insert(ctx, "cache", "Session", sessionDoc(id, string(bytes.Repeat([]byte("x"), 4096)))); err != nil {
			t.Fatal(err)
		}
	}
	if err := node.DropBucket(ctx, "cache", "Session"); err != nil {
		t.Fatalf("DropBucket: %v", err)
	}
	if _, err := node.Get(ctx, "cache", "Session", "a"); err == nil {
		t.Fatal("a document of the dropped bucket is still readable")
	}
}
