package server

import (
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// requestBody encodes a request body for a push built by hand.
func requestBody(t *testing.T, request any) []byte {
	t.Helper()
	encoded, err := bson.Marshal(request)
	if err != nil {
		t.Fatalf("encode %T: %v", request, err)
	}
	return encoded
}

// sourcePosition is receiver's position on source's stream: a push built by
// hand must be above it to be applied.
func sourcePosition(receiver *testNode, source string) uint64 {
	c := receiver.server.core.cluster
	c.appliedMu.Lock()
	defer c.appliedMu.Unlock()
	return c.appliedFrom[source]
}

// TestADropOnANodeThatDoesNotHoldTheDatabaseStillWritesItsTombstones is
// review F-8: a drop that reaches a node holding nothing of its database
// records the dropped generation all the same, so a create of that generation
// arriving after it is ignored.
//
// Guard: G-4's tombstone write placed beside the database's own drop record,
// after Server.DeleteDatabaseCtx's "no database" answer, where it writes
// nothing on exactly the node that needs it.
func TestADropOnANodeThatDoesNotHoldTheDatabaseStillWritesItsTombstones(t *testing.T) {
	tc := newTestCluster(t, 2, 2)
	defer tc.stop()
	receiver := tc.nodes[1]
	const source, database, generation = "test-source", "tenant", int64(4242)
	base := sourcePosition(receiver, source)

	pushToReceiver(t, receiver, source, []ReplEntry{{Seq: base + 1, Op: int32(transport.OpDeleteDB),
		Payload: requestBody(t, DeleteDatabaseRequest{Name: database, Generations: []int64{generation}})}})
	dropped, err := receiver.server.core.generationDropped(database, generation)
	if err != nil || !dropped {
		t.Fatalf("a drop of generation %d on a node without %q left no record of it (%v)", generation, database, err)
	}
	pushToReceiver(t, receiver, source, []ReplEntry{{Seq: base + 2, Op: int32(transport.OpCreateDB),
		Payload: requestBody(t, CreateDatabaseRequest{Name: database, Generation: generation})}})
	if listsDatabase(t, receiver, database) {
		t.Fatalf("a create of a generation the node had seen dropped brought %q back", database)
	}
}

// TestTwoDropsBeforeTheReclaimerRunsMergeTheirGenerations is review F-8's
// silent failure 3: a database is dropped and the expander holds a page of the
// drop's record, converted and not yet written back; the database is then
// re-created with a bucket, dropped again and re-created with another. Once
// released, the expander removes both dropped generations' buckets and keeps
// the third's, and a restart serves exactly that.
//
// Guards: the second drop merging its generations into the record, keyed by
// name, rather than overwriting it; and the expander's write-back not
// overwriting a record a merge changed after it read it
// (Server.advanceDropRecord). Either leaves the second generation's bucket
// catalogued for ever.
func TestTwoDropsBeforeTheReclaimerRunsMergeTheirGenerations(t *testing.T) {
	dataDir := t.TempDir()
	first := startCatalogServerAt(t, dataDir)
	s := first.core
	const database = "tenant"
	reached := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	hold := func(name string) {
		if name == database {
			once.Do(func() {
				close(reached)
				<-release
			})
		}
	}
	expandWriteBackHook.Store(&hold)
	defer expandWriteBackHook.Store(nil)
	var released sync.Once
	defer released.Do(func() { close(release) })

	for round, bucket := range []string{"one", "two", "three"} {
		if resp, err := s.CreateDatabase(database); err != nil || !resp.Success {
			t.Fatalf("round %d: CreateDatabase = %+v, %v", round, resp, err)
		}
		if resp, err := s.CreateBucket(CreateBucketRequest{Database: database, Name: bucket, Type: BucketTypeHash}); err != nil || !resp.Success {
			t.Fatalf("round %d: CreateBucket = %+v, %v", round, resp, err)
		}
		if bucket == "three" {
			break
		}
		if resp, err := s.DeleteDatabase(DeleteDatabaseRequest{Name: database}); err != nil || !resp.Success {
			t.Fatalf("round %d: DeleteDatabase = %+v, %v", round, resp, err)
		}
		if round == 0 {
			s.wakeReclaimer()
			select {
			case <-reached:
			case <-time.After(15 * time.Second):
				t.Fatal("setup: the expander never reached its write-back of the first drop's record")
			}
		}
	}
	record, pending, err := s.pendingDatabaseDrop(database)
	if err != nil || !pending || len(record.Generations) != 2 {
		t.Fatalf("the pending drop record names %v (pending %v, %v); want both dropped generations", record.Generations, pending, err)
	}

	released.Do(func() { close(release) })
	s.wakeReclaimer()
	deadline := time.Now().Add(15 * time.Second)
	for catalogEntriesOf(t, s.kv, database) != 1 {
		if time.Now().After(deadline) {
			record, pending, err := s.pendingDatabaseDrop(database)
			t.Fatalf("the database still has %d catalog entries after the expander ran; want the third generation's alone (drop record %+v pending %v %v)",
				catalogEntriesOf(t, s.kv, database), record, pending, err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	second := restartCatalog(t, first, dataDir)
	buckets, err := second.core.ListBuckets(ListBucketsRequest{Database: database})
	if err != nil {
		t.Fatalf("ListBuckets: %v", err)
	}
	var names []string
	for _, bucket := range buckets.Buckets {
		names = append(names, bucket.Name)
	}
	if !slices.Equal(names, []string{"three"}) {
		t.Fatalf("after a restart %q serves %v; want [three]", database, names)
	}
}
