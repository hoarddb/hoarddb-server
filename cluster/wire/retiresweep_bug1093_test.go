package wire

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// bug1093Slots is how many held slots the dropped bucket has records in. A one-node cluster holds
// every slot (storage.SlotCount); a few hundred show the same shape in a few milliseconds.
const bug1093Slots = 300

// bug1093SeekKV records the lower bound of every iterator opened through it, so a test can tell a
// scan that starts at the head of the record range from one that resumes where the last stopped.
type bug1093SeekKV struct {
	storage.KV
	mu     sync.Mutex
	lowers [][]byte
}

func (k *bug1093SeekKV) NewSnapshot() storage.KVSnapshot {
	return &bug1093SeekSnapshot{KVSnapshot: k.KV.NewSnapshot(), kv: k}
}

type bug1093SeekSnapshot struct {
	storage.KVSnapshot
	kv *bug1093SeekKV
}

func (s *bug1093SeekSnapshot) NewIterator(opts storage.IterOptions) storage.KVIterator {
	s.kv.mu.Lock()
	s.kv.lowers = append(s.kv.lowers, bytes.Clone(opts.Lower))
	s.kv.mu.Unlock()
	return s.KVSnapshot.NewIterator(opts)
}

// bug1093Rig is a u43 rig with one dropped bucket's 'b' record in each of bug1093Slots held
// slots and a swept hook that frees nothing, the shape a one-node cluster's drop leaves.
func bug1093Rig(t *testing.T) *u43Rig {
	t.Helper()
	rig := newU43Rig(t)
	rig.sweep.setOnSwept(func(context.Context, uint64, uint64) error { return nil })
	var keys [][]byte
	for slot := uint16(0); slot < bug1093Slots; slot++ {
		rig.pairs.With(slot, u43DB, func(*cluster.Pair) {})
		keys = append(keys, BucketRecord{Slot: slot, DBID: u43DB, BucketID: u43Bucket}.Key())
	}
	rig.put(keys...)
	// The declaration is gone: the bucket was dropped.
	rig.decls.mu.Lock()
	delete(rig.decls.decls, "Person")
	rig.decls.mu.Unlock()
	return rig
}

// TestBucketSweepDoesNotRescanFromTheHeadPerRecord: finishing each 'b' record asks whether
// another record names the same bucket. That read must resume where the last one stopped. Before
// the fix every one of the bug1093Slots records started at the head of the range and walked every
// marker left by the records already swept, so a drop on a one-node cluster (8192 records) spent
// minutes there and the node's Stop waited for it (BUG-1093).
func TestBucketSweepDoesNotRescanFromTheHeadPerRecord(t *testing.T) {
	rig := bug1093Rig(t)
	seen := &bug1093SeekKV{KV: rig.kv}
	rig.sweep.deps.KV = seen
	if err := rig.sweep.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	head := storage.NodeKey(storage.NSReclaim, []byte{reclaimBucketKind})
	atHead := 0
	for _, lower := range seen.lowers {
		if bytes.Equal(lower, head) {
			atHead++
		}
	}
	if atHead > 3 {
		t.Fatalf("%d of %d iterators over the 'b' records started at the head of the range, want at most 3", atHead, len(seen.lowers))
	}
}

// TestBucketSweepStopsWhenCancelled: a cancelled context ends a lap before it reads or works
// another record, so closing the sweep never waits for a drop's whole backlog.
func TestBucketSweepStopsWhenCancelled(t *testing.T) {
	rig := bug1093Rig(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := rig.sweep.Drain(ctx)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("Drain on a cancelled context returned %v, want context.Canceled", err)
	}
	if !rig.has(BucketRecord{Slot: 0, DBID: u43DB, BucketID: u43Bucket}.Key()) {
		t.Fatal("a cancelled lap worked a record")
	}
}

// bug1093FailingKV fails the first commit that deletes failKey, as a store that cannot take
// the delete of one 'b' record would.
type bug1093FailingKV struct {
	storage.KV
	failKey []byte
	failed  bool
}

func (k *bug1093FailingKV) NewBatch() storage.KVBatch {
	return &bug1093FailingBatch{KVBatch: k.KV.NewBatch(), kv: k}
}

type bug1093FailingBatch struct {
	storage.KVBatch
	kv     *bug1093FailingKV
	doomed bool
}

func (b *bug1093FailingBatch) Delete(key []byte) error {
	if bytes.Equal(key, b.kv.failKey) {
		b.doomed = true
	}
	return b.KVBatch.Delete(key)
}

func (b *bug1093FailingBatch) Commit(sync bool) error {
	if b.doomed && !b.kv.failed {
		b.kv.failed = true
		return errors.New("the store refused the delete of a sweep record")
	}
	return b.KVBatch.Commit(sync)
}

func (r *u43Rig) bucketRecordCount() int {
	r.t.Helper()
	count := 0
	for _, key := range r.all() {
		if _, err := DecodeBucketKey(key); err == nil {
			count++
		}
	}
	return count
}

// TestBucketNameIsFreedOnlyWhenEveryRecordIsSwept: a record whose delete fails keeps its 'b' record
// and the lap goes on, so the later records must not take the failed one for swept: the hook that
// frees the name runs once, and only after the failed record has succeeded.
func TestBucketNameIsFreedOnlyWhenEveryRecordIsSwept(t *testing.T) {
	rig := bug1093Rig(t)
	var freed int
	rig.sweep.setOnSwept(func(context.Context, uint64, uint64) error {
		freed++
		return nil
	})
	failing := &bug1093FailingKV{KV: rig.kv, failKey: BucketRecord{Slot: 4, DBID: u43DB, BucketID: u43Bucket}.Key()}
	rig.sweep.deps.KV = failing

	if err := rig.sweep.Drain(context.Background()); err == nil {
		t.Fatal("the first lap reported no error, want the failed record's")
	}
	if freed != 0 {
		t.Fatalf("the name was freed %d time(s) while a record of the bucket was still unswept", freed)
	}
	if left := rig.bucketRecordCount(); left == 0 {
		t.Fatal("the failed record is gone")
	}
	if err := rig.sweep.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if freed != 1 || rig.bucketRecordCount() != 0 {
		t.Fatalf("after the second lap the name was freed %d time(s) with %d record(s) left, want 1 and 0", freed, rig.bucketRecordCount())
	}
}

// TestNoResumePointOutlivesTheBucketsRecords: the last record of a bucket can go without a read for
// other records (its pair is no longer held here), and the resume point kept for the bucket goes
// with it, so the map holds only buckets with records left.
func TestNoResumePointOutlivesTheBucketsRecords(t *testing.T) {
	rig := newU43Rig(t)
	rig.sweep.setOnSwept(func(context.Context, uint64, uint64) error { return nil })
	var keys [][]byte
	for slot := uint16(0); slot < 4; slot++ {
		if slot < 3 { // the last slot's pair is not held
			rig.pairs.With(slot, u43DB, func(*cluster.Pair) {})
		}
		keys = append(keys, BucketRecord{Slot: slot, DBID: u43DB, BucketID: u43Bucket}.Key())
	}
	rig.put(keys...)
	rig.decls.mu.Lock()
	delete(rig.decls.decls, "Person")
	rig.decls.mu.Unlock()
	if err := rig.sweep.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if left := rig.bucketRecordCount(); left != 0 {
		t.Fatalf("%d record(s) left", left)
	}
	rig.sweep.mu.Lock()
	defer rig.sweep.mu.Unlock()
	if len(rig.sweep.otherFrom) != 0 {
		t.Fatalf("%d resume point(s) kept for buckets with no record", len(rig.sweep.otherFrom))
	}
}

// TestADroppedBucketReusedByNameKeepsSeparateScopes: a bucket dropped, created again under a new
// id and dropped again has its own records and its own resume point; neither frees the other's name.
func TestADroppedBucketReusedByNameKeepsSeparateScopes(t *testing.T) {
	rig := bug1093Rig(t)
	freed := map[uint64]int{}
	rig.sweep.setOnSwept(func(_ context.Context, _ uint64, bucketID uint64) error {
		freed[bucketID]++
		return nil
	})
	var keys [][]byte
	for slot := uint16(0); slot < 20; slot++ {
		keys = append(keys, BucketRecord{Slot: slot, DBID: u43DB, BucketID: u43Other}.Key())
	}
	rig.put(keys...)
	if err := rig.sweep.Drain(context.Background()); err != nil {
		t.Fatal(err)
	}
	if freed[u43Bucket] != 1 || freed[u43Other] != 1 || len(freed) != 2 {
		t.Fatalf("names freed per bucket: %v, want each of the two once", freed)
	}
	rig.sweep.mu.Lock()
	defer rig.sweep.mu.Unlock()
	if len(rig.sweep.otherFrom) != 0 {
		t.Fatalf("%d resume point(s) left", len(rig.sweep.otherFrom))
	}
}
