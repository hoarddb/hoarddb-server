package server

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// Claim/ack build step 16: ownership changes, snapshots, replay and the budget
// on unequal members (claim-ack-spec 4.4, 6.2 to 6.5, 11.1). The delivery keys
// travel because they are keys of the bucket's range, and the ten delivery
// fields because they are fields of store.BucketState.

// TestAckOfALeaseOfAnotherBucketIsUnknown is the recreated row (CA-21): a
// bucket dropped and created again under its name has a new incarnation, so a
// lease id of the old one answers unknown, even when a header under that id
// is planted in the new range. Guard: skip the tag check in the store's lease
// lookup.
func TestAckOfALeaseOfAnotherBucketIsUnknown(t *testing.T) {
	s, _ := leaseServer(t)
	old := claimOf(t, s, "fifo", 1, 30_000)
	if resp, err := s.DeleteBucket(DeleteBucketRequest{Database: "app", Name: "fifo"}); err != nil || !resp.Success {
		t.Fatalf("drop: %+v, %v", resp, err)
	}
	createTestBucket(t, s, "app", "fifo", BucketTypeFIFO)
	pushPeekEntries(t, s, "fifo", 2, "")
	current := claimOf(t, s, "fifo", 1, 30_000)

	handle, err := s.resolveBucket("app", "fifo")
	if err != nil {
		t.Fatalf("resolving the recreated bucket: %v", err)
	}
	slot, databaseID, id := handle.slot, handle.databaseID, handle.id.Load()
	headerOf := func(lease string) []byte {
		return storage.Key(slot, databaseID, id, storage.NSDelivery, []byte{'h'}, leaseBytesOf(t, lease))
	}
	snap := s.kv.NewSnapshot()
	header, err := snap.Get(headerOf(current.LeaseID))
	snap.Discard()
	if err != nil {
		t.Fatalf("setup: reading the live lease's header: %v", err)
	}
	batch := s.kv.NewBatch()
	if err := batch.Set(headerOf(old.LeaseID), header); err != nil {
		t.Fatalf("planting: %v", err)
	}
	if err := batch.Commit(false); err != nil {
		t.Fatalf("planting: %v", err)
	}

	answer, err := s.AckCtx(context.Background(), LeaseRequest{Database: "app", Bucket: "fifo", LeaseID: old.LeaseID})
	if err != nil || answer.Success || answer.LeaseState != string(store.LeaseUnknown) {
		t.Errorf("an ack of the dropped incarnation's lease answered %+v, %v; want unknown", answer, err)
	}
	if pending := bucketStateOf(t, s, "app", "fifo").Pending; pending != 1 {
		t.Errorf("after the unknown ack the recreated bucket holds %d claimed entries, want the live lease's 1", pending)
	}
}
