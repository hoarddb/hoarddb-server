package wire

import (
	"context"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

const boundBucket = "Blobs"

// boundNode is a node with bucket Blobs { A, B, C, D, E string } and document d1 holding a short A.
func boundNode(t *testing.T) *Node {
	t.Helper()
	node, _ := u30iFresh(t)
	fields := []Field{{Name: "A", Type: "string"}, {Name: "B", Type: "string"}, {Name: "C", Type: "string"}, {Name: "D", Type: "string"}, {Name: "E", Type: "string"}}
	if _, err := node.CreateBucket(context.Background(), u30iDB, boundBucket, fields...); err != nil {
		t.Fatal(err)
	}
	if _, err := node.Insert(context.Background(), u30iDB, boundBucket, bson.D{{Key: "_id_", Value: "d1"}, {Key: "A", Value: "x"}}); err != nil {
		t.Fatal(err)
	}
	return node
}

// storedDocumentBytes is what the document d1 holds on node, counted from the real values (the bound
// itself sizes a value kept in the value log from Badger's item, which is a few bytes high).
func storedDocumentBytes(t *testing.T, node *Node) int64 {
	t.Helper()
	ref, err := node.bucket(context.Background(), u30iDB, boundBucket)
	if err != nil {
		t.Fatal(err)
	}
	encID, err := encodeID("d1")
	if err != nil {
		t.Fatal(err)
	}
	snapshot := node.kv.NewSnapshot()
	defer snapshot.Discard()
	total := int64(len(encID))
	it := snapshot.NewIterator(storage.DocumentIterOptions(store.DocumentPrefix(ref.slot(encID), ref.dbID, ref.entry.Decl.BucketID, encID)))
	defer it.Close()
	for it.Seek(nil); it.Valid(); it.Next() {
		value, err := it.Value()
		if err != nil {
			t.Fatal(err)
		}
		total += int64(len(value))
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	return total
}

func boundSet(node *Node, field, text string) error {
	_, err := node.Update(context.Background(), UpdateRequest{Database: u30iDB, Bucket: boundBucket, ID: "d1", Set: bson.D{{Key: field, Value: text}}})
	return err
}

// TestUpdateRefusesAResultOverTheDocumentBound (BUG-0962): each write is small and each field is under
// the field limit, but the document they add up to is what a read has to return in one message. The
// update that would cross maxDocumentBytes is refused at the owner with the document unchanged.
func TestUpdateRefusesAResultOverTheDocumentBound(t *testing.T) {
	node := boundNode(t)
	chunk := strings.Repeat("x", 4<<20)
	for _, field := range []string{"A", "B", "C"} {
		if err := boundSet(node, field, chunk); err != nil {
			t.Fatalf("set %s (12 MiB at most is under the bound): %v", field, err)
		}
	}
	before := storedDocumentBytes(t, node)
	for _, field := range []string{"D", "E"} {
		err := boundSet(node, field, chunk)
		u30iCode(t, err, cluster.CodeInvalidArgument)
		for _, want := range []string{"Nothing was changed", "at most", "blobStore"} {
			if !strings.Contains(err.Error(), want) {
				t.Fatalf("the refusal of %s lacks %q: %v", field, want, err)
			}
		}
	}
	if after := storedDocumentBytes(t, node); after != before {
		t.Fatalf("a refused update changed the document from %d to %d bytes", before, after)
	}
	u67StillWritableDoc(t, node)
}

func u67StillWritableDoc(t *testing.T, node *Node) {
	t.Helper()
	if err := boundSet(node, "B", "small"); err != nil {
		t.Fatalf("an update that shrinks the document was refused after the refusals: %v", err)
	}
}

// TestADocumentJustUnderTheBoundIsAcceptedAndJustOverIsRefused: a document 100 bytes under the bound
// takes an update that brings it to the bound, and one 100 bytes over is refused. The bound is
// inclusive; the margin covers the few bytes by which Badger's item size for a value kept in the value
// log is high.
func TestADocumentJustUnderTheBoundIsAcceptedAndJustOverIsRefused(t *testing.T) {
	node := boundNode(t)
	if err := boundSet(node, "B", "y"); err != nil {
		t.Fatal(err)
	}
	room := int64(maxDocumentBytes) - storedDocumentBytes(t, node)
	// B grows from one byte of text to room-100+1, so the document grows by room-100.
	if err := boundSet(node, "B", strings.Repeat("y", int(room)-100+1)); err != nil {
		t.Fatalf("a document 100 bytes under the bound was refused: %v", err)
	}
	if got := storedDocumentBytes(t, node); got > maxDocumentBytes || got < maxDocumentBytes-110 {
		t.Fatalf("the document holds %d bytes, want just under %d", got, int64(maxDocumentBytes))
	}
	err := boundSet(node, "B", strings.Repeat("y", int(room)+100))
	u30iCode(t, err, cluster.CodeInvalidArgument)
}

// TestAnUpdateThatDoesNotGrowAnOverBoundDocumentIsAccepted: a document over the bound can exist on a
// node that wrote it before the bound did. A shrink, an equal-size write and an unset must work so
// an operator can repair it; only growth is refused.
func TestAnUpdateThatDoesNotGrowAnOverBoundDocumentIsAccepted(t *testing.T) {
	node := boundNode(t)
	ctx := context.Background()
	ref, err := node.bucket(ctx, u30iDB, boundBucket)
	if err != nil {
		t.Fatal(err)
	}
	encID, err := encodeID("d1")
	if err != nil {
		t.Fatal(err)
	}
	prefix := store.DocumentPrefix(ref.slot(encID), ref.dbID, ref.entry.Decl.BucketID, encID)
	// Two 9 MiB values written straight into the store stand in for a document written before the bound.
	entryB, _ := entryNamed(ref.table, "B")
	entryC, _ := entryNamed(ref.table, "C")
	batch := node.kv.NewBatch()
	for _, entry := range []uint16{entryB.ID, entryC.ID} {
		if err := batch.Set(store.FieldKey(prefix, entry), append([]byte{0x02}, make([]byte, 9<<20)...)); err != nil {
			t.Fatal(err)
		}
	}
	if err := batch.Commit(true); err != nil {
		t.Fatal(err)
	}
	if over := storedDocumentBytes(t, node); over <= maxDocumentBytes {
		t.Fatalf("the document holds %d bytes and the test needs it over %d", over, int64(maxDocumentBytes))
	}
	u30iCode(t, boundSet(node, "D", "grow"), cluster.CodeInvalidArgument)
	steps := []struct {
		name  string
		write func() error
	}{
		{"a shrink that leaves it over the bound", func() error { return boundSet(node, "B", strings.Repeat("z", 8<<20)) }},
		{"an equal-size write", func() error { return boundSet(node, "B", strings.Repeat("z", 8<<20)) }},
		{"an unset", func() error {
			_, err := node.Update(ctx, UpdateRequest{Database: u30iDB, Bucket: boundBucket, ID: "d1", Unset: []string{"C"}})
			return err
		}},
	}
	for _, step := range steps {
		if err := step.write(); err != nil {
			t.Fatalf("%s was refused on an over-bound document: %v", step.name, err)
		}
	}
	if now := storedDocumentBytes(t, node); now > maxDocumentBytes {
		t.Fatalf("after the repair the document still holds %d bytes", now)
	}
}

// TestAnUpsertThatGrowsAPastTheBoundIsRefused: an upsert over a live document rewrites the fields it
// carries, so it is measured like an update.
func TestAnUpsertThatGrowsAPastTheBoundIsRefused(t *testing.T) {
	node := boundNode(t)
	ctx := context.Background()
	chunk := strings.Repeat("x", 6<<20)
	if err := boundSet(node, "A", chunk); err != nil {
		t.Fatal(err)
	}
	if err := boundSet(node, "B", chunk); err != nil {
		t.Fatal(err)
	}
	before := storedDocumentBytes(t, node)
	_, err := node.Upsert(ctx, u30iDB, boundBucket, bson.D{{Key: "_id_", Value: "d1"}, {Key: "C", Value: chunk}})
	u30iCode(t, err, cluster.CodeInvalidArgument)
	if after := storedDocumentBytes(t, node); after != before {
		t.Fatalf("a refused upsert changed the document from %d to %d bytes", before, after)
	}
	if _, err := node.Upsert(ctx, u30iDB, boundBucket, bson.D{{Key: "_id_", Value: "d1"}, {Key: "A", Value: "short"}}); err != nil {
		t.Fatalf("an upsert that shrinks the document was refused: %v", err)
	}
}

// TestTheBatchLimitIsTheClusterBoundNotTheOwnersMemtable (BUG-0956, unit form): an owner whose store
// reports a far larger batch bound still judges by the bound of the smallest memtable a member may run,
// and a store with a smaller bound than that keeps its own.
func TestTheBatchLimitIsTheClusterBoundNotTheOwnersMemtable(t *testing.T) {
	large := &DocumentApplier{kv: batchBoundKV{bound: 40 << 20}}
	if got := large.batchLimit(); got != clusterBatchBytes {
		t.Fatalf("an owner with a 40 MiB batch bound judges by %d, want the cluster bound %d", got, clusterBatchBytes)
	}
	small := &DocumentApplier{kv: batchBoundKV{bound: 1 << 20}}
	if got := small.batchLimit(); got != 1<<20 {
		t.Fatalf("a store with a 1 MiB bound judges by %d, want its own", got)
	}
	if path := large.insertPath(1, 1, cluster.Op{}); path.Limit != clusterBatchBytes {
		t.Fatalf("the insert path's limit is %d, want the cluster bound", path.Limit)
	}
}

// batchBoundKV is a store that only reports a batch bound.
type batchBoundKV struct {
	storage.KV
	bound int64
}

func (k batchBoundKV) MaxBatchBytes() int64 { return k.bound }
