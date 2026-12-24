package wire

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/storage"
)

// openMemoryNode opens a node with a document cache and a memory database cache holding bucket Session.
func openMemoryNode(t *testing.T, cacheMB int) *Node {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	node, err := OpenNode(ctx, vouchedTestConfig(t, NodeConfig{Dir: t.TempDir(), DocumentCacheMB: cacheMB}))
	if err != nil {
		t.Fatalf("OpenNode: %v", err)
	}
	t.Cleanup(func() {
		if err := node.Close(); err != nil {
			t.Errorf("closing the node: %v", err)
		}
	})
	if _, err := node.CreateDatabaseWithStorage(ctx, "cache", 1, "memory"); err != nil {
		t.Fatalf("creating the memory database: %v", err)
	}
	if _, err := node.CreateBucket(ctx, "cache", "Session", Field{Name: "User", Type: "string"}); err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	return node
}

func sessionDoc(id, user string) bson.D {
	return bson.D{{Key: "_id_", Value: id}, {Key: "User", Value: user}}
}

// TestMemoryDatabaseDocumentsLiveInTheVolatileStore pins the routing end to end: a document of a
// memory database is read back, and its volatile store holds bytes that the durable one does not.
func TestMemoryDatabaseDocumentsLiveInTheVolatileStore(t *testing.T) {
	node := openMemoryNode(t, 0)
	ctx := context.Background()
	usedBefore := node.mem.UsedBytes()
	for _, id := range []string{"s1", "s2", "s3"} {
		if _, err := node.Insert(ctx, "cache", "Session", sessionDoc(id, "ada")); err != nil {
			t.Fatalf("insert %s: %v", id, err)
		}
	}
	doc, err := node.Get(ctx, "cache", "Session", "s2")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got := u30iString(t, doc, "User"); got != "ada" {
		t.Fatalf("User = %q, want ada", got)
	}
	if node.mem.UsedBytes() <= usedBefore {
		t.Fatalf("the volatile store grew from %d to %d bytes across three inserts, want growth", usedBefore, node.mem.UsedBytes())
	}
	// The declaration of the bucket stays durable: the durable store, read directly, holds the
	// documents of no memory database, so a restart empties them and keeps the buckets.
	snapshot := node.kv.NewSnapshot()
	defer snapshot.Discard()
	it := snapshot.NewIterator(storage.IterOptions{Lower: []byte{0}, Upper: []byte{0xFF, 0xFF}})
	defer it.Close()
	for it.Seek(nil); it.Valid(); it.Next() {
		if node.stores.volatileKey(it.Key()) {
			t.Fatalf("the durable store holds key %x, which routes to the volatile store", it.Key())
		}
	}
}

// TestMemoryStoreCommitObserverInvalidatesTheDocumentCache pins that the volatile store tells the
// document cache of its commits: a replaced document is never read from a stale cache entry.
func TestMemoryStoreCommitObserverInvalidatesTheDocumentCache(t *testing.T) {
	node := openMemoryNode(t, 8)
	ctx := context.Background()
	if _, err := node.Insert(ctx, "cache", "Session", sessionDoc("s1", "ada")); err != nil {
		t.Fatal(err)
	}
	for range 3 { // fill the cache
		if _, err := node.Get(ctx, "cache", "Session", "s1"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := node.Upsert(ctx, "cache", "Session", sessionDoc("s1", "grace")); err != nil {
		t.Fatalf("Upsert: %v", err)
	}
	doc, err := node.Get(ctx, "cache", "Session", "s1")
	if err != nil {
		t.Fatal(err)
	}
	if got := u30iString(t, doc, "User"); got != "grace" {
		t.Fatalf("User = %q after the upsert, want grace: the cache served a stale document", got)
	}
}
