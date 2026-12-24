package wire

import (
	"context"
	"fmt"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// bucketNameInSlotOf returns a bucket name whose _buckets declaration of database db lands in the slot of
// the declaration of bucket like, so the two writes share one pair and one position counter.
func bucketNameInSlotOf(t *testing.T, db, like string) string {
	return bucketNameInSlotWithPrefix(t, db, like, "Late")
}

// bucketNameInSlotWithPrefix is bucketNameInSlotOf over names that start with prefix.
func bucketNameInSlotWithPrefix(t *testing.T, db, like, prefix string) string {
	t.Helper()
	slotOf := func(name string) uint16 {
		enc, err := encodeID(name)
		if err != nil {
			t.Fatal(err)
		}
		return storage.SlotOf(storage.PlacementKey(db, systemBucketName, enc))
	}
	want := slotOf(like)
	for i := 0; i < 5_000_000; i++ {
		if name := fmt.Sprintf("%s%d", prefix, i); slotOf(name) == want {
			return name
		}
	}
	t.Fatalf("no bucket name shares the slot of %s", like)
	return ""
}

// loggedPositions returns every record of the node's log as "slot/db" -> the positions it carries, in log order.
func loggedPositions(t *testing.T, node *Node) map[string][]cluster.Position {
	t.Helper()
	got := map[string][]cluster.Position{}
	first, err := node.wal.FirstSequence()
	if err != nil {
		t.Fatal(err)
	}
	replayer := cluster.NewReplayer(node.wal, func(uint16, uint64) cluster.Position { return cluster.Position{} })
	err = replayer.Replay(cluster.Cursor(first), cluster.Position{}, func(rec cluster.WALRecord) error {
		key := fmt.Sprintf("%d/%d", rec.Slot, rec.DB)
		got[key] = append(got[key], rec.Pos)
		return nil
	})
	if err != nil {
		t.Fatalf("reading the log: %v", err)
	}
	return got
}

// TestMemoryDatabasePositionsDoNotRepeatAfterARestartPastTheirRecords: [the memory pair's record is
// volatile, so after a restart its AppendedSeq comes only from replaying its _buckets records; once
// durable writes have moved the boot scan's start above them, nothing raises it and the next
// declaration repeats a position already in the log].
func TestMemoryDatabasePositionsDoNotRepeatAfterARestartPastTheirRecords(t *testing.T) {
	node := openMemoryNode(t, 0)
	ctx := context.Background()
	if _, err := node.CreateDatabaseRF(ctx, "main", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := node.CreateBucket(ctx, "main", "Events", Field{Name: "User", Type: "string"}); err != nil {
		t.Fatal(err)
	}
	node = reopenNode(t, node) // the memory pair's record is gone; its declarations are still in the log
	for i := range 150 {
		if _, err := node.Insert(ctx, "main", "Events", sessionDoc(fmt.Sprintf("e%d", i), "x")); err != nil {
			t.Fatal(err)
		}
	}
	if err := node.kv.Sync(); err != nil {
		t.Fatal(err)
	}
	node = reopenNode(t, node)
	late := bucketNameInSlotOf(t, "cache", "Session")
	if _, err := node.CreateBucket(ctx, "cache", late, Field{Name: "Note", Type: "string"}); err != nil {
		t.Fatal(err)
	}
	for key, positions := range loggedPositions(t, node) {
		seen := map[cluster.Position]bool{}
		for _, pos := range positions {
			if seen[pos] {
				t.Errorf("pair %s: position %v is in the log twice", key, pos)
			}
			seen[pos] = true
		}
	}
	node = reopenNode(t, node)
	for _, name := range []string{"Session", late} {
		if _, err := node.bucket(ctx, "cache", name); err != nil {
			t.Errorf("bucket %s after the restarts: %v", name, err)
		}
	}
}

// TestMemoryDatabaseStaleDropRecordIsNotReappliedOverANewerDeclaration: [a bucket is created and dropped,
// durable writes then push the boot scan's start above both records, and a restart loses the pair's
// record. The next declaration in that slot must take a new position, or the replay reads the old drop
// and the new declaration as one position and the old drop can win].
func TestMemoryDatabaseStaleDropRecordIsNotReappliedOverANewerDeclaration(t *testing.T) {
	node := openMemoryNode(t, 0)
	ctx := context.Background()
	old := bucketNameInSlotOf(t, "cache", "Session")
	if _, err := node.CreateBucket(ctx, "cache", old, Field{Name: "Note", Type: "string"}); err != nil {
		t.Fatal(err)
	}
	if err := node.DropBucket(ctx, "cache", old); err != nil {
		t.Fatal(err)
	}
	node = reopenNode(t, node)
	if _, err := node.CreateDatabaseRF(ctx, "main", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := node.CreateBucket(ctx, "main", "Events", Field{Name: "User", Type: "string"}); err != nil {
		t.Fatal(err)
	}
	for i := range 150 {
		if _, err := node.Insert(ctx, "main", "Events", sessionDoc(fmt.Sprintf("e%d", i), "x")); err != nil {
			t.Fatal(err)
		}
	}
	if err := node.kv.Sync(); err != nil {
		t.Fatal(err)
	}
	node = reopenNode(t, node)
	fresh := bucketNameInSlotWithPrefix(t, "cache", old, "Fresh")
	if _, err := node.CreateBucket(ctx, "cache", fresh, Field{Name: "Note", Type: "string"}); err != nil {
		t.Fatal(err)
	}
	for key, positions := range loggedPositions(t, node) {
		seen := map[cluster.Position]bool{}
		for _, pos := range positions {
			if seen[pos] {
				t.Errorf("pair %s: position %v is in the log twice", key, pos)
			}
			seen[pos] = true
		}
	}
	node = reopenNode(t, node)
	if _, err := node.bucket(ctx, "cache", fresh); err != nil {
		t.Errorf("the newer declaration %s is gone after the restart: %v", fresh, err)
	}
}

// TestMemoryDatabaseDeclarationCutFromTheLogStaysDeclaredAndTakesNewPositions: [the
// newest _buckets record of a memory pair is cut away with its segment, so RaiseMemoryPositions finds no
// record of the pair and its next declaration is minted from position 1 again. That is harmless: the
// declaration lives in the durable store, not only in the log, and the cut record is gone from the log, so no
// position is in the log twice]. A single node, because only a test cuts the log of a single node.
func TestMemoryDatabaseDeclarationCutFromTheLogStaysDeclaredAndTakesNewPositions(t *testing.T) {
	node := openMemoryNode(t, 0)
	ctx := context.Background()
	node.SetLogSegmentBytes(4 << 10) // small segments, so a cut can remove the first ones
	if _, err := node.CreateDatabaseRF(ctx, "main", 1); err != nil {
		t.Fatal(err)
	}
	if _, err := node.CreateBucket(ctx, "main", "Events", Field{Name: "User", Type: "string"}); err != nil {
		t.Fatal(err)
	}
	for i := range 300 {
		if _, err := node.Insert(ctx, "main", "Events", sessionDoc(fmt.Sprintf("e%d", i), "x")); err != nil {
			t.Fatal(err)
		}
	}
	before := loggedPositions(t, node)
	if err := node.TruncateLogBelow(node.wal.SyncedSequence()); err != nil {
		t.Fatal(err)
	}
	after := loggedPositions(t, node)
	cutAway := 0
	for key, positions := range before {
		if len(after[key]) < len(positions) {
			cutAway++
		}
	}
	if cutAway == 0 {
		t.Fatal("SCENARIO NOT REACHED: the cut removed no record of any pair")
	}
	node = reopenNode(t, node)
	late := bucketNameInSlotOf(t, "cache", "Session")
	if _, err := node.CreateBucket(ctx, "cache", late, Field{Name: "Note", Type: "string"}); err != nil {
		t.Fatal(err)
	}
	for key, positions := range loggedPositions(t, node) {
		seen := map[cluster.Position]bool{}
		for _, pos := range positions {
			if seen[pos] {
				t.Errorf("pair %s: position %v is in the log twice", key, pos)
			}
			seen[pos] = true
		}
	}
	node = reopenNode(t, node)
	for _, name := range []string{"Session", late} {
		if _, err := node.bucket(ctx, "cache", name); err != nil {
			t.Errorf("bucket %s after the cut and the restarts: %v", name, err)
		}
	}
}
