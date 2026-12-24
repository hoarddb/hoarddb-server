package wire

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/internal/storeimage"
	"github.com/hoarddb/hoarddb-server/storage"
)

// witnessWALSegments returns the WAL segment paths under dir in name order.
func witnessWALSegments(t *testing.T, dir string) []string {
	t.Helper()
	segments, err := filepath.Glob(filepath.Join(dir, "wal", "wal_*.log"))
	if err != nil {
		t.Fatalf("listing WAL segments under %s: %v", dir, err)
	}
	sort.Strings(segments)
	return segments
}

// insertUsersUntilSegments inserts User documents until the log has want segments, returning
// the number of documents inserted.
func insertUsersUntilSegments(t *testing.T, node *Node, dir string, want int) int {
	t.Helper()
	for i := 0; i < 500; i++ {
		if len(witnessWALSegments(t, dir)) >= want {
			return i
		}
		insertUser(t, node, fmt.Sprintf("segment-fill-%d", i))
	}
	t.Fatalf("SCENARIO NOT REACHED: the log did not reach %d segments in 500 inserts", want)
	return 0
}

// moveHighestWALSegmentOut renames the highest WAL segment under dir into a new temporary
// directory and returns the destination path.
func moveHighestWALSegmentOut(t *testing.T, dir string) string {
	t.Helper()
	segments := witnessWALSegments(t, dir)
	if len(segments) < 2 {
		t.Fatalf("SCENARIO NOT REACHED: the log under %s has %d segments, want at least 2", dir, len(segments))
	}
	last := segments[len(segments)-1]
	aside := filepath.Join(t.TempDir(), filepath.Base(last))
	if err := os.Rename(last, aside); err != nil {
		t.Fatalf("moving the last segment %s out of %s: %v", filepath.Base(last), dir, err)
	}
	return aside
}

// TestRingNodeNeverReusesALogSequenceTheStoreRecorded: a node writes, stops cleanly, the last
// log segment is moved out by hand, and the node restarts. The log ends below the sequence the
// store recorded at its last sync (the witness W), so the log must be moved past W: the next
// sequence is above W, never L+1. Break: remove the FastForward call in Node.open. [Without the
// witness the next sequence is L+1.]
func TestRingNodeNeverReusesALogSequenceTheStoreRecorded(t *testing.T) {
	dir := t.TempDir()
	node := openSingleNode(t, dir, true)
	node.SetLogSegmentBytes(4 << 10)
	insertUsersUntilSegments(t, node, dir, 2)
	if err := node.kv.Sync(); err != nil {
		t.Fatalf("syncing the store: %v", err)
	}
	if err := node.Close(); err != nil {
		t.Fatalf("closing the node: %v", err)
	}
	_, floor := markerOf(t, filepath.Join(dir, "badger"))
	if floor == 0 {
		t.Fatal("SCENARIO NOT REACHED: the sync marker has floor 0")
	}
	witness := floor - 1
	if witness == 0 {
		t.Fatal("SCENARIO NOT REACHED: the store recorded no sequence before the last segment was moved")
	}
	moveHighestWALSegmentOut(t, dir)

	restarted, err := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: dir}))
	if err != nil {
		t.Fatalf("reopening after moving the last segment out: %v", err)
	}
	t.Cleanup(func() { _ = restarted.Close() })
	if got := restarted.wal.LastSequence(); got != witness {
		t.Fatalf("the reopened log ends at sequence %d, want the store's witness %d: sequences the store recorded must be passed over", got, witness)
	}
	insertUser(t, restarted, "after-witness")
	if got := restarted.wal.LastSequence(); got <= witness {
		t.Fatalf("the next log sequence is %d, not above the store's witness %d", got, witness)
	}
}

// TestRingNodeNeverReusesALogSequenceBelowTheWitnessAfterAKill: a kill -9 leaves the store as of
// its last sync and the log with writes made after that sync. The last segment is moved out. The
// next log sequence is above W but reuses the post-sync sequence W+1, which the witness rule
// does not protect. Break: remove the FastForward call in Node.open. [Without the witness
// the next sequence is below W.]
func TestRingNodeNeverReusesALogSequenceBelowTheWitnessAfterAKill(t *testing.T) {
	dir := t.TempDir()
	node := openSingleNode(t, dir, true)
	node.SetLogSegmentBytes(4 << 10)
	insertUsersUntilSegments(t, node, dir, 2)

	var atSync storeimage.Capture
	var witness, postSyncLast uint64
	for attempt := 0; attempt < 20 && witness == 0; attempt++ {
		before := witnessWALSegments(t, dir)
		if len(before) < 2 {
			insertUser(t, node, fmt.Sprintf("kill-fill-%d", attempt))
			continue
		}
		if err := node.kv.Sync(); err != nil {
			t.Fatalf("syncing the store: %v", err)
		}
		_, floor := markerOf(t, filepath.Join(dir, "badger"))
		recorded := floor - 1
		atSync = takeStore(t, dir)
		lastSegment := before[len(before)-1]
		insertUser(t, node, fmt.Sprintf("post-sync-%d", attempt))
		after := witnessWALSegments(t, dir)
		if len(after) != len(before) || after[len(after)-1] != lastSegment {
			continue
		}
		witness = recorded
		postSyncLast = node.wal.LastSequence()
	}
	if witness == 0 {
		t.Fatal("SCENARIO NOT REACHED: no sync followed by a post-sync write stayed in one segment")
	}
	if postSyncLast <= witness {
		t.Fatalf("SCENARIO NOT REACHED: the post-sync write ended at %d, not above the witness %d", postSyncLast, witness)
	}
	if err := node.Close(); err != nil {
		t.Fatalf("closing the node: %v", err)
	}

	image := t.TempDir()
	copyNodeExceptStore(t, dir, image)
	writeStoreImage(t, image, atSync)
	moveHighestWALSegmentOut(t, image)

	restarted, err := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: image}))
	if err != nil {
		t.Fatalf("reopening the kill image after moving the last segment out: %v", err)
	}
	t.Cleanup(func() { _ = restarted.Close() })
	if got := restarted.wal.LastSequence(); got != witness {
		t.Fatalf("the reopened log ends at sequence %d, want the store's witness %d", got, witness)
	}
	insertUser(t, restarted, "after-kill")
	next := restarted.wal.LastSequence()
	if next <= witness {
		t.Fatalf("the next log sequence is %d, not above the store's witness %d", next, witness)
	}
	if next != witness+1 {
		t.Fatalf("the next log sequence is %d, want %d: only the sequences above the witness are given again", next, witness+1)
	}
	if next > postSyncLast {
		t.Fatalf("the next log sequence is %d above the post-sync last %d: the test expects the post-sync sequence above W to be reused", next, postSyncLast)
	}
}

// TestRingNodeRefusesAnAbsurdPairRecordCursor: a store pair record whose cursor is more than
// 2^32 above the log's end refuses the start with a RingStoreRefusal whose text names the fix.
// Break: drop the sanity bound check. [Without the check the node opens.]
func TestRingNodeRefusesAnAbsurdPairRecordCursor(t *testing.T) {
	dir := t.TempDir()
	node := openSingleNode(t, dir, true)
	insertUser(t, node, "absurd-cursor")
	ctx := context.Background()
	dbID, err := node.database(ctx, u30iDB)
	if err != nil {
		t.Fatalf("resolving database %q: %v", u30iDB, err)
	}
	slot := node.slotOf(u30iDB, "User", "absurd-cursor")
	last := node.wal.LastSequence()
	cursor := last + (uint64(1) << 32) + 100

	snapshot := node.kv.NewSnapshot()
	raw, getErr := snapshot.Get(LocalPairRecordKey(slot, dbID))
	snapshot.Discard()
	if getErr != nil {
		t.Fatalf("reading the pair record of slot %d database %d: %v", slot, dbID, getErr)
	}
	if len(raw) != localPairRecordLen {
		t.Fatalf("SCENARIO NOT REACHED: the pair record is %d bytes, want %d", len(raw), localPairRecordLen)
	}
	amended := append([]byte(nil), raw...)
	binary.BigEndian.PutUint64(amended[16:], cursor)
	batch := node.kv.NewBatch()
	if err := batch.Set(LocalPairRecordKey(slot, dbID), amended); err != nil {
		t.Fatalf("staging the absurd pair record: %v", err)
	}
	if err := batch.Commit(true); err != nil {
		t.Fatalf("committing the absurd pair record: %v", err)
	}
	if err := node.Close(); err != nil {
		t.Fatalf("closing the node: %v", err)
	}

	reopened, err := OpenNode(ctx, vouchedTestConfig(t, NodeConfig{Dir: dir}))
	if err == nil {
		_ = reopened.Close()
		t.Fatalf("the node opened with a pair record cursor %d far above the log end %d", cursor, last)
	}
	var refusal *RingStoreRefusal
	if !errors.As(err, &refusal) {
		t.Fatalf("the refusal is %T (%v), want *RingStoreRefusal", err, err)
	}
	requireRingAdvice(t, err.Error(), dir, false, singleNodeRebuildAdvice(dir))
	if refusal.Err == nil {
		t.Fatal("the refusal wraps no cause")
	}
}

// TestRingNodeIgnoresASeedingSeedRecordsCursorForTheWitness: a seeding (not Ready) seed record's
// cursor is not folded into the boot witness W, so it neither fast-forwards the log nor refuses
// the start. Break: fold a seeding record's cursor into highest in LoadLocalPairRecords. [The guard
// is the filter on the highest cursor.]
func TestRingNodeIgnoresASeedingSeedRecordsCursorForTheWitness(t *testing.T) {
	dir := t.TempDir()
	node := openSingleNode(t, dir, true)
	insertUser(t, node, "seeding-base")
	ctx := context.Background()
	dbID, err := node.database(ctx, u30iDB)
	if err != nil {
		t.Fatalf("resolving database %q: %v", u30iDB, err)
	}
	slot := freeSlot(t, node.kv, dbID)
	last := node.wal.LastSequence()
	record := SeedRecord{WALCursor: last + 100}
	record.State = machine.SeedSeeding
	record.Source = "n1"
	encoded, err := EncodeSeedRecord(record)
	if err != nil {
		t.Fatalf("encoding the seeding seed record: %v", err)
	}
	batch := node.kv.NewBatch()
	if err := batch.Set(SeedRecordKey(slot, dbID), encoded); err != nil {
		t.Fatalf("staging the seeding seed record: %v", err)
	}
	if err := batch.Commit(true); err != nil {
		t.Fatalf("committing the seeding seed record: %v", err)
	}
	if err := node.Close(); err != nil {
		t.Fatalf("closing the node: %v", err)
	}

	reopened, err := OpenNode(ctx, vouchedTestConfig(t, NodeConfig{Dir: dir}))
	if err != nil {
		t.Fatalf("the node refused to start on a seeding seed record's cursor: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if got := reopened.wal.LastSequence(); got != last {
		t.Fatalf("the reopened log ends at sequence %d, want %d: a seeding seed record's cursor raised the witness", got, last)
	}
	insertUser(t, reopened, "after-seeding")
	if got := reopened.wal.LastSequence(); got != last+1 {
		t.Fatalf("the next log sequence is %d, want %d", got, last+1)
	}
}

// TestRingNodeDoesNotAppendBetweenOpenLogAndTheBootWitnessCheck: nothing appends between openLog
// and the witness check. A closed node reopens; LastSequence seen at the tail scan seam must
// still be the log's last sequence before the open.
func TestRingNodeDoesNotAppendBetweenOpenLogAndTheBootWitnessCheck(t *testing.T) {
	dir := t.TempDir()
	node := openSingleNode(t, dir, true)
	insertUser(t, node, "before-open")
	insertUser(t, node, "before-close")
	if err := node.kv.Sync(); err != nil {
		t.Fatalf("syncing the store: %v", err)
	}
	last := node.wal.LastSequence()
	if err := node.Close(); err != nil {
		t.Fatalf("closing the node: %v", err)
	}
	var atScan uint64
	sawScan := false
	previous := beforeTailScan
	beforeTailScan = func(n *Node) {
		atScan = n.wal.LastSequence()
		sawScan = true
	}
	t.Cleanup(func() { beforeTailScan = previous })

	reopened, err := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: dir}))
	if err != nil {
		t.Fatalf("reopening the node: %v", err)
	}
	t.Cleanup(func() { _ = reopened.Close() })
	if !sawScan {
		t.Fatal("SCENARIO NOT REACHED: beforeTailScan did not run")
	}
	if atScan != last {
		t.Fatalf("the log moved from sequence %d to %d between openLog and the boot witness check", last, atScan)
	}
	if got := reopened.wal.LastSequence(); got != last {
		t.Fatalf("the reopened log ends at sequence %d, want %d", got, last)
	}
}

// countingWALReader wraps a log and counts every seek and batch read.
type countingWALReader struct {
	inner *storage.WAL
	opens int
	reads int
}

func (c *countingWALReader) OpenCursor(from uint64) (storage.WALCursor, error) {
	c.opens++
	return c.inner.OpenCursor(from)
}

func (c *countingWALReader) ReadBatch(cur storage.WALCursor, upTo uint64, maxBytes int) ([]storage.WALEntry, storage.WALCursor, error) {
	c.reads++
	return c.inner.ReadBatch(cur, upTo, maxBytes)
}

func (c *countingWALReader) SyncedSequence() uint64 { return c.inner.SyncedSequence() }

// TestScanBootAboveTheLogEndAfterASkipScansNothing is the first half: after a FastForward skip,
// ScanBoot with its start above the log's last sequence scans nothing and does not error.
// [This half held before the boot witness; the test pins it against it.]
func TestScanBootAboveTheLogEndAfterASkipScansNothing(t *testing.T) {
	dir := t.TempDir()
	node := openSingleNode(t, dir, true)
	insertUser(t, node, "skip-u1")
	insertUser(t, node, "skip-u2")
	lastEntry := node.wal.LastSequence()
	if moved, err := node.wal.FastForward(lastEntry + 5); err != nil || !moved {
		t.Fatalf("FastForward(%d) = %v, %v, want moved", lastEntry+5, moved, err)
	}
	start := node.wal.LastSequence() + 1
	if start <= lastEntry {
		t.Fatalf("SCENARIO NOT REACHED: the skip did not move the log's end above %d", lastEntry)
	}
	log := &countingWALReader{inner: node.wal}
	scanner := NewTailScanner(log, node.writer, func(slot uint16, db uint64) cluster.Position {
		return node.pairs.Snapshot(slot, db).AppliedPos
	})
	deferrals := newReplayDeferrals(nil, node.own.Defer)
	if err := scanner.ScanBoot(context.Background(), start, 0, deferrals); err != nil {
		t.Fatalf("ScanBoot from %d above the log's end %d after a skip = %v, want nil", start, node.wal.LastSequence(), err)
	}
	if log.opens != 0 || log.reads != 0 {
		t.Fatalf("ScanBoot above the log's end opened %d cursor(s) and read %d batch(es), want no scan", log.opens, log.reads)
	}
	if waiting, _, _ := deferrals.stopped(); len(waiting) != 0 {
		t.Fatalf("ScanBoot above the log's end deferred %d pair(s), want none", len(waiting))
	}
}
