package wire_test

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	"github.com/hoarddb/hoarddb-bson/bson/primitive"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/store"
)

// manyCluster is three nodes (RF 2 needs three voters), n1 with a 256 MiB memtable and n2 with the
// smallest one a member may run (32 MiB), and database app at RF 2, so every pair has one owner and one
// copy; the tests use documents n1 owns and n2 copies.
func manyCluster(t *testing.T) (*harness.Cluster, context.Context) {
	t.Helper()
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true, RaftTimeout: 400 * time.Millisecond, MemTableMB: map[string]int{"n1": 256, "n2": 32}})
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	t.Cleanup(cancel)
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.CreateDatabaseRF(ctx, "app", 2); err != nil {
		t.Fatal(err)
	}
	c.AwaitConverged(10 * time.Second)
	return c, ctx
}

// manyRetry runs write until the lease and the pairs let it through.
func manyRetry(t *testing.T, c *harness.Cluster, what string, write func() error) {
	t.Helper()
	var last error
	for range 60 {
		if last = write(); last == nil {
			return
		}
		c.AwaitLeases(30 * time.Second)
		time.Sleep(100 * time.Millisecond)
	}
	t.Fatalf("%s: %v", what, last)
}

// ownedBy is a document id of the form prefix+number whose pair n1 owns and n2 copies.
func ownedBy(t *testing.T, c *harness.Cluster, ctx context.Context, bucket, prefix string) string {
	t.Helper()
	for i := range 200 {
		id := fmt.Sprintf("%s%04d", prefix, i)
		owner, copies, err := c.Node("n1").Owner(ctx, "app", bucket, id)
		if err != nil {
			t.Fatal(err)
		}
		if owner == "n1" && slices.Contains(copies, "n2") && !slices.Contains(copies, "n3") {
			return id
		}
	}
	t.Fatal("no id of 200 is owned by n1 and copied by n2")
	return ""
}

// awaitSameKeys waits until n2 holds byte for byte the store field and expiry keys n1 holds, and
// requires that n2's pair is not marked for a replay.
func awaitSameKeys(t *testing.T, c *harness.Cluster, ctx context.Context, target wire.StoreTarget) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		ownerKeys, ownerExpiry, err := c.Node("n1").StoreFieldKeysForTest(ctx, target)
		if err != nil {
			t.Fatal(err)
		}
		copyKeys, copyExpiry, err := c.Node("n2").StoreFieldKeysForTest(ctx, target)
		if err != nil {
			t.Fatal(err)
		}
		if len(ownerKeys) > 0 && maps.Equal(ownerKeys, copyKeys) && maps.Equal(ownerExpiry, copyExpiry) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("after 30 s the copy holds %d keys and %d expiry entries of %s, the owner %d and %d", len(copyKeys), len(copyExpiry), target.Field, len(ownerKeys), len(ownerExpiry))
		}
		time.Sleep(50 * time.Millisecond)
	}
	if replay, err := c.Node("n2").PairReplayNeededForTest(ctx, target.Database, target.Bucket, target.ID); err != nil || replay {
		t.Fatalf("the copy's pair is marked for a replay (%v, %v): it did not apply the shipped record", replay, err)
	}
}

// mustArg returns the arg an encoder made, failing t on its error.
func mustArg(t *testing.T) func(arg []byte, err error) []byte {
	return func(arg []byte, err error) []byte {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return arg
	}
}

func rawOf(t *testing.T, doc bson.D) []byte {
	t.Helper()
	raw, err := bson.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

// TestManyOpAtRF2CopiesHoldTheSameKeys: a push many to an expiring fifoStore with aggregates, a heap
// push many and a put many that replaces, on an RF 2 pair, leave the copy holding the owner's element,
// state, expiry and aggregate keys byte for byte: the copy runs the same fill on the same record
// (GAP-47 §6.1).
func TestManyOpAtRF2CopiesHoldTheSameKeys(t *testing.T) {
	c, ctx := manyCluster(t)
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	fields := []wire.Field{{Name: "Name", Type: "string"}, {Name: "Log", Type: "fifoStore"}, {Name: "Pile", Type: "heapStore"}, {Name: "Book", Type: "hashStore"}}
	aggregates := []wire.AggregateDecl{
		{Store: "Log", Kind: "sum", Field: "n"}, {Store: "Log", Kind: "count by", By: "c"},
		{Store: "Pile", Kind: "sum", Field: "n"}, {Store: "Book", Kind: "sum by", Field: "n", By: "c"},
	}
	manyRetry(t, c, "create bucket Mixed", func() error {
		_, err := leader.CreateBucketDeclared(ctx, "app", "Mixed", wire.ExpireSpec{StorePaths: map[string]string{"Log": "ts"}}, fields, aggregates)
		if err != nil && strings.Contains(err.Error(), "already") {
			return nil
		}
		return err
	})
	id := ownedBy(t, c, ctx, "Mixed", "m")
	owner := c.Node("n1")
	manyRetry(t, c, "insert "+id, func() error {
		_, err := owner.Insert(ctx, "app", "Mixed", bson.D{{Key: "_id_", Value: id}, {Key: "Name", Value: "mixed"}})
		if err != nil && strings.Contains(err.Error(), "already exists") {
			return nil
		}
		return err
	})
	at := time.Now().Add(time.Hour).UnixMilli()
	element := func(i int) []byte {
		return rawOf(t, bson.D{{Key: "n", Value: int64(i)}, {Key: "c", Value: []string{"x", "y", "z"}[i%3]}, {Key: "ts", Value: primitive.DateTime(at + int64(i))}})
	}
	var queue [][]byte
	var heap []store.HeapElement
	var book []store.KeyedElement
	for i := range 40 {
		queue = append(queue, element(i))
		heap = append(heap, store.HeapElement{Priority: int64(i % 5), EntryID: fmt.Sprintf("e%d", i), Element: element(i)})
		book = append(book, store.KeyedElement{Key: fmt.Sprintf("k%02d", i), Element: element(i)})
	}
	target := func(field string) wire.StoreTarget {
		return wire.StoreTarget{Database: "app", Bucket: "Mixed", ID: id, Field: field}
	}
	send := func(field string, verb byte, arg []byte) {
		manyRetry(t, c, fmt.Sprintf("verb %d on %s", verb, field), func() error {
			_, err := owner.SendStoreVerbForTest(ctx, target(field), verb, arg)
			return err
		})
	}
	send("Log", cluster.VerbPushMany, mustArg(t)(wire.ElementsArg(queue)))
	send("Pile", cluster.VerbPushMany, mustArg(t)(wire.HeapElementsArg(heap)))
	send("Book", cluster.VerbPutMany, mustArg(t)(wire.KeyedElementsArg(book[:30])))
	send("Book", cluster.VerbPutMany, mustArg(t)(wire.KeyedElementsArg(book[20:]))) // ten replace
	for _, field := range []string{"Log", "Pile", "Book"} {
		awaitSameKeys(t, c, ctx, target(field))
	}
}

// TestManyOpAtRF2CopyWithTheSmallestMemtableApplies: the owner runs a 256 MiB memtable, whose own batch
// bound is about 40 MB, and its copy the smallest a member may run, about 5 MB. A list whose batch is
// over the cluster-wide room is refused before a position, and the largest list the owner admits (the
// fit R6 names) is applied by the copy too, which is not left marked for a replay. With the owner's own
// bound the whole list would be admitted, and the copy could never commit it (GAP-47 §3, §16 item 7).
func TestManyOpAtRF2CopyWithTheSmallestMemtableApplies(t *testing.T) {
	c, ctx := manyCluster(t)
	if owner, copyBound := c.Node("n1").MaxBatchBytesForTest(), c.Node("n2").MaxBatchBytesForTest(); owner < 8*copyBound/2 || copyBound > 6_000_000 {
		t.Fatalf("the owner's batch bound is %d and the copy's %d, want about 40 MB and 5 MB", owner, copyBound)
	}
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	var aggregates []wire.AggregateDecl
	for p := range 8 {
		aggregates = append(aggregates, wire.AggregateDecl{Store: "Log", Kind: "count by", By: fmt.Sprintf("b%d", p)})
	}
	manyRetry(t, c, "create bucket Wide", func() error {
		_, err := leader.CreateBucketWithAggregates(ctx, "app", "Wide", []wire.Field{{Name: "Name", Type: "string"}, {Name: "Log", Type: "fifoStore"}}, aggregates)
		if err != nil && strings.Contains(err.Error(), "already") {
			return nil
		}
		return err
	})
	id := ownedBy(t, c, ctx, "Wide", strings.Repeat("w", 896))
	owner := c.Node("n1")
	manyRetry(t, c, "insert the wide document", func() error {
		_, err := owner.Insert(ctx, "app", "Wide", bson.D{{Key: "_id_", Value: id}, {Key: "Name", Value: "wide"}})
		if err != nil && strings.Contains(err.Error(), "already exists") {
			return nil
		}
		return err
	})
	elements := make([][]byte, 700)
	for i := range elements {
		var doc bson.D
		for p := range 8 {
			doc = append(doc, bson.E{Key: fmt.Sprintf("b%d", p), Value: fmt.Sprintf("%04d%d", i, p)})
		}
		elements[i] = rawOf(t, doc)
	}
	target := wire.StoreTarget{Database: "app", Bucket: "Wide", ID: id, Field: "Log"}
	var refusal string
	manyRetry(t, c, "the whole list", func() error {
		_, err := owner.SendStoreVerbForTest(ctx, target, cluster.VerbPushMany, mustArg(t)(wire.ElementsArg(elements)))
		if err == nil {
			t.Fatal("the owner admitted a list over the cluster-wide room")
		}
		if strings.Contains(err.Error(), "so that every copy can apply it") {
			refusal = err.Error()
			return nil
		}
		return err
	})
	var fit int
	if _, err := fmt.Sscanf(refusal[strings.LastIndex(refusal, "Send at most ")+len("Send at most "):], "%d", &fit); err != nil || fit < 100 {
		t.Fatalf("R6 names a fit of %d (%v): %s", fit, err, refusal)
	}
	manyRetry(t, c, "the largest admitted list", func() error {
		_, err := owner.SendStoreVerbForTest(ctx, target, cluster.VerbPushMany, mustArg(t)(wire.ElementsArg(elements[:fit])))
		return err
	})
	awaitSameKeys(t, c, ctx, target)
}
