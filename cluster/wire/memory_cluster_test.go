package wire

import (
	"context"
	"encoding/binary"
	"net"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/storage"
)

// openMemoryClusterNode opens a one-node cluster (a seedless founder) with a memory database "cache"
// holding the bucket Session. It is the cluster-enabled twin of openMemoryNode: the write path takes the
// Reconciler's advancer here, not LocalAdvancer.
func openMemoryClusterNode(t *testing.T, dir string) *Node {
	t.Helper()
	return openMemoryClusterNodeWith(t, dir, nil)
}

// openMemoryClusterNodeWith is openMemoryClusterNode with a chance to set cluster options before the node opens.
func openMemoryClusterNodeWith(t *testing.T, dir string, set func(*ClusterOptions)) *Node {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	opts := &ClusterOptions{Listener: listener, InsecureTestOnly: true}
	if set != nil {
		set(opts)
	}
	node, err := OpenNode(ctx, NodeConfig{Dir: dir, NodeID: "node-a", Cluster: opts})
	if err != nil {
		_ = listener.Close()
		t.Fatalf("OpenNode: %v", err)
	}
	t.Cleanup(func() { _ = node.Close() })
	return node
}

func createMemoryDatabase(t *testing.T, node *Node) {
	t.Helper()
	ctx := context.Background()
	if _, err := node.CreateDatabaseWithStorage(ctx, "cache", 1, "memory"); err != nil {
		t.Fatalf("creating the memory database: %v", err)
	}
	if _, err := node.CreateBucket(ctx, "cache", "Session", Field{Name: "User", Type: "string"}); err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
}

// TestMemoryDatabaseWriteDoesNotHoldTheLogFloorOnAClusterNode: [Reconciler.advanceLocked took the
// floor hold of a cursor-less pair and released it only on a cursor, so a cluster node's memory
// database pinned the log for every database].
func TestMemoryDatabaseWriteDoesNotHoldTheLogFloorOnAClusterNode(t *testing.T) {
	node := openMemoryClusterNode(t, t.TempDir())
	createMemoryDatabase(t, node)
	insertSessions(t, node, 30)
	if at, held := node.floor.lowest(); held {
		t.Fatalf("the log floor is held at %d after memory writes: %+v", at, node.floor.lowestHold())
	}
}

// TestMemoryDatabaseOnAClusterNodeAcceptsWritesAfterARestart: [the pair record is volatile so it is gone,
// the pair's range still holds the durable _buckets keys, and admitAdvance refuses the write as "range
// holds data" and queues a seed that has no source at RF 1]. The restarted node must take a write to its
// empty memory database with the declarations intact.
func TestMemoryDatabaseOnAClusterNodeAcceptsWritesAfterARestart(t *testing.T) {
	dir := t.TempDir()
	node := openMemoryClusterNode(t, dir)
	createMemoryDatabase(t, node)
	// A document in the slot of the Session declaration, so its pair's key range holds a durable _buckets key.
	enc, err := encodeID("Session")
	if err != nil {
		t.Fatal(err)
	}
	same := collidingIDs(t, storage.SlotOf(storage.PlacementKey("cache", systemBucketName, enc)), 2)
	if _, err := node.Insert(context.Background(), "cache", "Session", sessionDoc(same[0], "ada")); err != nil {
		t.Fatal(err)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	reopened, err := OpenNode(ctx, NodeConfig{Dir: dir, NodeID: "node-a", Cluster: &ClusterOptions{Listener: listener, InsecureTestOnly: true}})
	if err != nil {
		_ = listener.Close()
		t.Fatalf("reopening the cluster node: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if _, err := reopened.bucket(ctx, "cache", "Session"); err != nil {
		t.Fatalf("the declaration did not survive the restart: %v", err)
	}
	var last error
	attempts := 0
	for ; attempts < 50; attempts++ { // the node is leaderless for a moment after a restart
		if _, last = reopened.Insert(ctx, "cache", "Session", sessionDoc(same[1], "ada")); last == nil {
			break
		}
		t.Logf("insert attempt %d: %v", attempts, last)
		time.Sleep(200 * time.Millisecond)
	}
	if last != nil {
		t.Fatalf("the first write after the restart: %v", last)
	}
	var got int64
	for range 50 { // a read waits for the pair's replay
		if got, last = reopened.Count(ctx, CountRequest{Database: "cache", Bucket: "Session"}); last == nil {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if last != nil || got != 1 {
		t.Fatalf("Count = %d, %v, want 1", got, last)
	}
}

// durablePairRecordsOf counts the pair records of database db that sit in the durable store, where a memory
// database's volatile pair records must never be.
func durablePairRecordsOf(t *testing.T, node *Node, db uint64) int {
	t.Helper()
	snap := node.kv.NewSnapshot()
	defer snap.Discard()
	lower := storage.NodeKey(storage.NSSeedState)
	it := snap.NewIterator(storage.IterOptions{Lower: lower, Upper: keyRangeEnd(lower)})
	defer it.Close()
	found := 0
	for it.Seek(nil); it.Valid(); it.Next() {
		key := it.Key()
		if len(key) == len(lower)+10 && binary.BigEndian.Uint64(key[len(lower)+2:]) == db {
			found++
		}
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	return found
}

// TestAMemoryPairRecordIsNeverWrittenToTheDurableStoreByTheBootReplay: [a ClusterTopology.MemoryDatabase miss
// before the cluster state is applied routes the key to the durable store; the boot replay of a memory database's
// _buckets records creates the pair's record then, and it stays on disk as an orphan the merged iterator finds
// and a Get does not].
func TestAMemoryPairRecordIsNeverWrittenToTheDurableStoreByTheBootReplay(t *testing.T) {
	dir := t.TempDir()
	node := openMemoryClusterNode(t, dir)
	createMemoryDatabase(t, node)
	dbID, _ := node.topology.DatabaseID("cache")
	if got := durablePairRecordsOf(t, node, dbID); got != 0 {
		t.Fatalf("%d pair records of the memory database in the durable store before any restart", got)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	knownAtScan := make(chan bool, 1)
	beforeTailScan = func(n *Node) { knownAtScan <- n.topology.MemoryDatabase(dbID) }
	t.Cleanup(func() { beforeTailScan = nil })
	reopened, err := OpenNode(ctx, NodeConfig{Dir: dir, NodeID: "node-a", Cluster: &ClusterOptions{Listener: listener, InsecureTestOnly: true}})
	if err != nil {
		_ = listener.Close()
		t.Fatalf("reopening the cluster node: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if !<-knownAtScan {
		t.Fatalf("the topology does not know the memory database when the boot replay starts: its pair records would be routed to the durable store")
	}
	if got := durablePairRecordsOf(t, reopened, dbID); got != 0 {
		t.Fatalf("%d pair records of the memory database were written to the durable store by the boot replay", got)
	}
}
