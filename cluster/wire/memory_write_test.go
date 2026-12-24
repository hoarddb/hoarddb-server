package wire

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// fakeGauge answers one fill, so a test can put the volatile store at its cap without writing a cap's worth.
type fakeGauge struct{ used, capBytes int64 }

func (g fakeGauge) Fill() (used, capBytes int64) { return g.used, g.capBytes }

func insertSessions(t *testing.T, node *Node, count int) {
	t.Helper()
	for i := range count {
		if _, err := node.Insert(context.Background(), "cache", "Session", sessionDoc(fmt.Sprintf("s%d", i), "ada")); err != nil {
			t.Fatalf("insert %d: %v", i, err)
		}
	}
}

// TestMemoryDatabaseWriteAppendsNothingToTheLog: [GUARD append for every database: the fsync the
// feature exists to remove is still there]. LastSequence counts appended entries before their
// fsync, so a write that appended and never synced still moves it.
func TestMemoryDatabaseWriteAppendsNothingToTheLog(t *testing.T) {
	node := openMemoryNode(t, 0)
	lastBefore, syncedBefore := node.wal.LastSequence(), node.wal.SyncedSequence()
	insertSessions(t, node, 20)
	if after := node.wal.LastSequence(); after != lastBefore {
		t.Fatalf("the log grew from %d to %d across 20 memory writes, want no append", lastBefore, after)
	}
	if after := node.wal.SyncedSequence(); after != syncedBefore {
		t.Fatalf("the synced log moved from %d to %d across 20 memory writes", syncedBefore, after)
	}
	if got, err := node.Count(context.Background(), CountRequest{Database: "cache", Bucket: "Session"}); err != nil || got != 20 {
		t.Fatalf("Count = %d, %v, want 20", got, err)
	}
}

// TestMemoryDatabaseBucketDeclarationStillAppends: [GUARD bypass on dbRow.Memory alone: create
// bucket in a memory database is not durable].
func TestMemoryDatabaseBucketDeclarationStillAppends(t *testing.T) {
	node := openMemoryNode(t, 0)
	before := node.wal.LastSequence()
	if _, err := node.CreateBucket(context.Background(), "cache", "Other", Field{Name: "Note", Type: "string"}); err != nil {
		t.Fatal(err)
	}
	if node.wal.LastSequence() == before {
		t.Fatal("a declaration of a memory database was not appended to the durable log")
	}
}

// TestMemoryDatabasePositionsRiseWithoutALog: [GUARD skip p.AppendedSeq: two writes mint the same position].
func TestMemoryDatabasePositionsRiseWithoutALog(t *testing.T) {
	node := openMemoryNode(t, 0)
	ctx := context.Background()
	// The same slot every time: one document id written twice through upsert.
	first, err := node.Upsert(ctx, "cache", "Session", sessionDoc("same", "ada"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := node.Upsert(ctx, "cache", "Session", sessionDoc("same", "grace"))
	if err != nil {
		t.Fatal(err)
	}
	if second.Pos.Epoch == first.Pos.Epoch && second.Pos.Seq <= first.Pos.Seq {
		t.Fatalf("positions %v then %v: the second must be higher", first.Pos, second.Pos)
	}
}

// TestMemoryDatabaseDedupesWithinALife: [GUARD skip the dedupe entry for an unlogged write].
func TestMemoryDatabaseDedupesWithinALife(t *testing.T) {
	node := openMemoryNode(t, 0)
	ctx := context.Background()
	id := [16]byte{9, 9, 9}
	first, err := node.Insert(ctx, "cache", "Session", sessionDoc("d1", "ada"), WithRequestID(id))
	if err != nil || first.Deduped {
		t.Fatalf("first insert: %+v, %v", first, err)
	}
	retry, err := node.Insert(ctx, "cache", "Session", sessionDoc("d1", "ada"), WithRequestID(id))
	if err != nil {
		t.Fatalf("retry: %v", err)
	}
	if !retry.Deduped {
		t.Fatalf("a retry in the same life applied again: %+v", retry)
	}
}

// TestMemoryDatabaseWriteDoesNotHoldTheLogFloor: [GUARD a pair with no log cursor keeps its floor hold
// for ever: a node with one memory database could never reclaim log disk].
func TestMemoryDatabaseWriteDoesNotHoldTheLogFloor(t *testing.T) {
	node := openMemoryNode(t, 0)
	insertSessions(t, node, 30) // many ids, so many slots, so many pairs
	if at, held := node.floor.lowest(); held {
		t.Fatalf("the log floor is held at %d after memory writes: %+v", at, node.floor.lowestHold())
	}
}

// collidingIDs returns count document ids of Session in database cache whose slot is slot, so their
// writes share one pair, and its pending list, with the _buckets document that hashes to the same slot.
func collidingIDs(t *testing.T, slot uint16, count int) []string {
	t.Helper()
	var ids []string
	for i := 0; len(ids) < count; i++ {
		if i > 5_000_000 {
			t.Fatalf("found only %d ids for slot %d", len(ids), slot)
		}
		id := fmt.Sprintf("c%d", i)
		enc, err := encodeID(id)
		if err != nil {
			t.Fatal(err)
		}
		if storage.SlotOf(storage.PlacementKey("cache", "Session", enc)) == slot {
			ids = append(ids, id)
		}
	}
	return ids
}

// TestMemoryDatabaseMixedDeclarationAndDocumentWritesApplyInOrder: a logged _buckets write and unlogged
// document writes of one pair share one pending list, ordered by position. The documents are chosen to
// hash to the slot of the declarations being written, so the lists are really shared; every write must
// finish and every document must be there. [GUARD an unlogged write that does not wait for the flush of
// the logged entries ahead of it cannot apply: it is answered "still pending"].
func TestMemoryDatabaseMixedDeclarationAndDocumentWritesApplyInOrder(t *testing.T) {
	node := openMemoryNode(t, 0)
	ctx := context.Background()
	const buckets, docsPerBucket = 4, 12
	var ids []string
	for i := range buckets {
		enc, err := encodeID(fmt.Sprintf("Extra%d", i))
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, collidingIDs(t, storage.SlotOf(storage.PlacementKey("cache", systemBucketName, enc)), docsPerBucket)...)
	}
	// A slow fsync keeps each logged declaration pending long enough for documents of its pair to queue behind it.
	node.wal.SetFsyncHook(func() { time.Sleep(25 * time.Millisecond) })
	t.Cleanup(func() { node.wal.SetFsyncHook(nil) })
	var wg sync.WaitGroup
	errs := make(chan error, len(ids)+buckets)
	for _, id := range ids {
		wg.Add(1)
		go func() {
			defer wg.Done()
			time.Sleep(time.Duration(len(id)%7) * 6 * time.Millisecond)
			if _, err := node.Insert(ctx, "cache", "Session", sessionDoc(id, "ada")); err != nil {
				errs <- fmt.Errorf("insert %s: %w", id, err)
			}
		}()
	}
	for i := range buckets {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := node.CreateBucket(ctx, "cache", fmt.Sprintf("Extra%d", i), Field{Name: "Note", Type: "string"}); err != nil {
				errs <- fmt.Errorf("create bucket %d: %w", i, err)
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
	if got, err := node.Count(ctx, CountRequest{Database: "cache", Bucket: "Session"}); err != nil || got != int64(len(ids)) {
		t.Fatalf("Count = %d, %v, want %d", got, err, len(ids))
	}
}

func capRefusalText(t *testing.T, err error) string {
	t.Helper()
	var coded *cluster.Error
	if !errors.As(err, &coded) || coded.Code != cluster.CodeUnavailable {
		t.Fatalf("err = %v, want an UNAVAILABLE refusal", err)
	}
	return coded.Message
}

// TestMemoryDatabaseWriteAboveTheCapIsRefused: [GUARD check the cap on every class, or on none].
func TestMemoryDatabaseWriteAboveTheCapIsRefused(t *testing.T) {
	node := openMemoryNode(t, 0)
	ctx := context.Background()
	insertSessions(t, node, 1)
	node.memGauge = fakeGauge{used: 5 << 20, capBytes: 5 << 20}
	_, err := node.Insert(ctx, "cache", "Session", sessionDoc("over", "ada"))
	text := capRefusalText(t, err)
	for _, want := range []string{"storage.memory_cap_mb", "5242880 bytes of its 5242880 byte limit", `database "cache"`, "drop bucket", "A restart empties every memory database", "frees nothing until the store compacts"} {
		if !strings.Contains(text, want) {
			t.Errorf("refusal %q lacks %q", text, want)
		}
	}
	if got, err := node.Count(ctx, CountRequest{Database: "cache", Bucket: "Session"}); err != nil || got != 1 {
		t.Fatalf("a refused write changed the store: Count = %d, %v", got, err)
	}
}

// TestMemoryDatabaseDeleteIsAdmittedAtTheCap: [GUARD the same break from the other side: at the cap nothing could free space].
func TestMemoryDatabaseDeleteIsAdmittedAtTheCap(t *testing.T) {
	node := openMemoryNode(t, 0)
	insertSessions(t, node, 2)
	node.memGauge = fakeGauge{used: 9, capBytes: 9}
	if err := node.Delete(context.Background(), "cache", "Session", "s0"); err != nil {
		t.Fatalf("a delete at the cap must be admitted: %v", err)
	}
}

// TestMemoryDatabaseCapDoesNotRefuseADeclaration: [GUARD check the cap on _buckets: create bucket fails at the cap].
func TestMemoryDatabaseCapDoesNotRefuseADeclaration(t *testing.T) {
	node := openMemoryNode(t, 0)
	node.memGauge = fakeGauge{used: 9, capBytes: 9}
	if _, err := node.CreateBucket(context.Background(), "cache", "Late", Field{Name: "Note", Type: "string"}); err != nil {
		t.Fatalf("a declaration is a durable write and the cap must not refuse it: %v", err)
	}
}

// TestMemoryDatabaseReadAnswersAtTheCap: a read never fails for the cap.
func TestMemoryDatabaseReadAnswersAtTheCap(t *testing.T) {
	node := openMemoryNode(t, 0)
	insertSessions(t, node, 3)
	node.memGauge = fakeGauge{used: 9, capBytes: 9}
	ctx := context.Background()
	if got, err := node.Count(ctx, CountRequest{Database: "cache", Bucket: "Session"}); err != nil || got != 3 {
		t.Fatalf("Count at the cap = %d, %v, want 3", got, err)
	}
	if _, err := node.Get(ctx, "cache", "Session", "s1"); err != nil {
		t.Fatalf("Get at the cap: %v", err)
	}
}

// TestMemoryDatabaseWithNoCapIsNeverRefused: a cap of 0 means none.
func TestMemoryDatabaseWithNoCapIsNeverRefused(t *testing.T) {
	node := openMemoryNode(t, 0)
	node.memGauge = fakeGauge{used: 1 << 40, capBytes: 0}
	insertSessions(t, node, 1)
}

// TestOpAddsBytesTable: [GUARD key on a class and miss the store verb].
func TestOpAddsBytesTable(t *testing.T) {
	verb := func(v byte) cluster.Op {
		return cluster.Op{Class: cluster.OpStoreVerb, Fields: []cluster.FieldOp{{FieldID: 1, Verb: v}}}
	}
	cases := []struct {
		name string
		op   cluster.Op
		want bool
	}{
		{"insert", cluster.Op{Class: cluster.OpInsert}, true},
		{"upsert", cluster.Op{Class: cluster.OpUpsert}, true},
		{"update", cluster.Op{Class: cluster.OpUpdate}, true},
		{"claim", cluster.Op{Class: cluster.OpClaim}, true},
		{"extend", cluster.Op{Class: cluster.OpExtend}, true},
		{"delete", cluster.Op{Class: cluster.OpDelete}, false},
		{"ack", cluster.Op{Class: cluster.OpAck}, false},
		{"release", cluster.Op{Class: cluster.OpRelease}, false},
		{"push", verb(cluster.VerbPush), true},
		{"put", verb(cluster.VerbPut), true},
		{"pop", verb(cluster.VerbPop), false},
		{"take", verb(cluster.VerbTake), false},
		{"store verb with no field", cluster.Op{Class: cluster.OpStoreVerb}, true},
		{"store verb of an unknown kind", verb(99), true},
	}
	for _, c := range cases {
		if got := opAddsBytes(c.op); got != c.want {
			t.Errorf("%s: opAddsBytes = %v, want %v", c.name, got, c.want)
		}
	}
}

// TestDiskDatabaseIsUnchangedByAMemoryNeighbour: [GUARD route a disk write through the bypass].
func TestDiskDatabaseIsUnchangedByAMemoryNeighbour(t *testing.T) {
	advance := func(withNeighbour bool) uint64 {
		node := u30iOpen(t, t.TempDir())
		u30iSchema(t, node)
		if withNeighbour {
			ctx := context.Background()
			if _, err := node.CreateDatabaseWithStorage(ctx, "cache", 1, "memory"); err != nil {
				t.Fatal(err)
			}
			if _, err := node.CreateBucket(ctx, "cache", "Session", Field{Name: "User", Type: "string"}); err != nil {
				t.Fatal(err)
			}
			if _, err := node.Insert(ctx, "cache", "Session", sessionDoc("n", "ada")); err != nil {
				t.Fatal(err)
			}
		}
		before := node.wal.LastSequence()
		for i := range 20 {
			if _, err := node.Insert(context.Background(), u30iDB, "User", u30iUser(fmt.Sprintf("u%d", i), "ada", 30)); err != nil {
				t.Fatal(err)
			}
		}
		return node.wal.LastSequence() - before
	}
	if alone, neighbour := advance(false), advance(true); alone != neighbour || alone == 0 {
		t.Fatalf("20 disk inserts appended %d entries alone and %d beside a memory database, want equal and non-zero", alone, neighbour)
	}
}

// TestMemoryDatabasePipelinedWritesNeverWaitOnTheLog: [GUARD a pipelined RF 1 write that still calls
// SyncThrough: LastSequence and SyncedSequence can pass by accident, a counted fsync cannot]. The
// fsync hook runs in the group-commit leader before every file sync, so zero calls across the writes
// means no write asked the log for a flush.
func TestMemoryDatabasePipelinedWritesNeverWaitOnTheLog(t *testing.T) {
	node := openMemoryNode(t, 0)
	var fsyncs atomic.Int64
	node.wal.SetFsyncHook(func() { fsyncs.Add(1) })
	t.Cleanup(func() { node.wal.SetFsyncHook(nil) })
	insertSessions(t, node, 20)
	if got := fsyncs.Load(); got != 0 {
		t.Fatalf("20 memory writes caused %d log fsyncs, want 0", got)
	}
	if _, err := node.CreateBucket(context.Background(), "cache", "Control", Field{Name: "Note", Type: "string"}); err != nil {
		t.Fatal(err)
	}
	if fsyncs.Load() == 0 {
		t.Fatal("the fsync hook never ran for a declaration: the counter does not see the log's fsyncs, so the zero above proves nothing")
	}
}

// TestRecordCursorKeepsThePairsCursorForAnUnloggedWrite: [GUARD return the write's cursor 0: a memory
// pair that holds a logged _buckets record would lose its cursor and take the floor hold again].
func TestRecordCursorKeepsThePairsCursorForAnUnloggedWrite(t *testing.T) {
	pair := &cluster.Pair{TailCursor: 41}
	if got := recordCursor(true, 0, pair); got != 41 {
		t.Errorf("unlogged write: cursor = %d, want the pair's 41", got)
	}
	if got := recordCursor(false, 57, pair); got != 57 {
		t.Errorf("logged write: cursor = %d, want its own 57", got)
	}
}

// bigDoc is a Blobs document with fields Big0.. each holding size bytes.
func bigDoc(id string, size, fields int) bson.D {
	doc := bson.D{{Key: "_id_", Value: id}}
	for i := range fields {
		doc = append(doc, bson.E{Key: fmt.Sprintf("Big%d", i), Value: strings.Repeat("x", size)})
	}
	return doc
}

// TestMemoryDatabaseOversizedWriteIsRefusedBeforeAPosition: [the volatile store keeps every value in its
// batch, but ValueThreshold said 1 MiB, so a document of several large values passed the size check and
// failed ErrTxnTooBig after taking a position, answered "durable ... retry", and fenced the pair]. Either
// the write is stored or it is refused with nothing written, and the pair takes the next write whichever
// happened.
func TestMemoryDatabaseOversizedWriteIsRefusedBeforeAPosition(t *testing.T) {
	node := openMemoryNode(t, 0)
	ctx := context.Background()
	fields := []Field{}
	for i := range 4 {
		fields = append(fields, Field{Name: fmt.Sprintf("Big%d", i), Type: "string"})
	}
	if _, err := node.CreateBucket(ctx, "cache", "Blobs", fields...); err != nil {
		t.Fatal(err)
	}
	_, err := node.Insert(ctx, "cache", "Blobs", bigDoc("fat", 1500<<10, 4))
	if err != nil {
		if strings.Contains(err.Error(), "durable at pos") || strings.Contains(err.Error(), "ErrTxnTooBig") || strings.Contains(err.Error(), "Txn is too big") {
			t.Fatalf("an oversized memory write took a position and failed in the store: %v", err)
		}
		if !strings.Contains(err.Error(), "Nothing was written") {
			t.Fatalf("refusal %q does not say nothing was written", err)
		}
	}
	// One value past the store's own per-value bound, in a batch that is otherwise small.
	_, err = node.Insert(ctx, "cache", "Blobs", bigDoc("one", 1100<<10, 1))
	if err == nil || !strings.Contains(err.Error(), "Nothing was written") || strings.Contains(err.Error(), "durable at pos") {
		t.Fatalf("one 1.1 MiB value in a memory database: %v, want a refusal that says nothing was written", err)
	}
	// The same pair (same id, so same slot) must still take a small write.
	if _, err := node.Insert(ctx, "cache", "Blobs", bigDoc("fat2", 10, 1)); err != nil {
		t.Fatalf("a small write after the oversized one: %v", err)
	}
	if _, err := node.Upsert(ctx, "cache", "Blobs", bigDoc("fat", 10, 1)); err != nil {
		t.Fatalf("the same id after the oversized write: %v", err)
	}
}

// TestApplyFailureOfAnUnloggedWriteDoesNotClaimADurablePosition: [the text said "durable at pos ... retry to
// read its answer once the pair has recovered" for a memory write, which is false: recovery finds nothing to
// re-apply].
func TestApplyFailureOfAnUnloggedWriteDoesNotClaimADurablePosition(t *testing.T) {
	answer := WriteAnswer{Pos: cluster.Position{Epoch: 1, Seq: 7}, Unlogged: true, ApplyFailure: errors.New("store said no")}
	err := bucketApplyFailureError("cache", "Session", answer)
	if err == nil {
		t.Fatal("no error for a failed apply")
	}
	if text := err.Error(); strings.Contains(text, "durable at") || !strings.Contains(text, "Nothing was written") {
		t.Fatalf("text %q must not claim durability and must say nothing was written", text)
	}
	logged := bucketApplyFailureError("cache", "Session", WriteAnswer{Pos: answer.Pos, ApplyFailure: answer.ApplyFailure})
	if logged == nil || !strings.Contains(logged.Error(), "durable at") {
		t.Fatalf("a logged write's text changed: %v", logged)
	}
}
