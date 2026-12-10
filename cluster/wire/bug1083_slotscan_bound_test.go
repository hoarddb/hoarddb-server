package wire

import (
	"context"
	"encoding/binary"
	"fmt"
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// visitSnapshot totals the stored versions every iterator it opens has touched.
type visitSnapshot struct {
	storage.KVSnapshot
	visits *int64
}

func (s visitSnapshot) NewIterator(opts storage.IterOptions) storage.KVIterator {
	return visitIterator{KVIterator: s.KVSnapshot.NewIterator(opts), visits: s.visits}
}

type visitIterator struct {
	storage.KVIterator
	visits *int64
}

func (i visitIterator) Close() {
	*i.visits += i.Visits()
	i.KVIterator.Close()
}

// TestSlotScanDoesNotWalkDeletedKeysPastTheSlot: a slot with nothing live for the bucket must
// end its Seek at the end of the bucket's range in that slot. It must not step over the deleted
// keys that follow until some later live key (BUG-1083).
func TestSlotScanDoesNotWalkDeletedKeysPastTheSlot(t *testing.T) {
	const dead = 500
	fx := newFixture(t)
	// The scanned bucket holds two documents in one slot and one in a later slot.
	live := [][]byte{
		store.DocumentPrefix(3, testDB, testBucket, encodeDocID(t, "a")),
		store.DocumentPrefix(3, testDB, testBucket, encodeDocID(t, "b")),
		store.DocumentPrefix(60, testDB, testBucket, encodeDocID(t, "c")),
	}
	// Keys deleted below: node records past every slot, and another bucket's documents that sort
	// right after the scanned bucket inside one of the scanned slots.
	var doomed [][]byte
	for i := range dead {
		doomed = append(doomed,
			storage.NodeKey(storage.NSReclaim, binary.BigEndian.AppendUint32(nil, uint32(i))),
			store.DocumentPrefix(60, testDB, testBucket+1, encodeDocID(t, fmt.Sprintf("gone-%d", i))))
	}
	batch := fx.kv.NewBatch()
	for _, key := range append(slices.Clone(live), doomed...) {
		if err := batch.Set(key, []byte{0x02, 2, 0, 0, 0, 'x', 0}); err != nil {
			t.Fatal(err)
		}
	}
	if err := batch.Commit(false); err != nil {
		t.Fatal(err)
	}
	removal := fx.kv.NewBatch()
	for _, key := range doomed {
		if err := removal.Delete(key); err != nil {
			t.Fatal(err)
		}
	}
	if err := removal.Commit(false); err != nil {
		t.Fatal(err)
	}

	var mask cluster.SlotMask
	for slot := range uint16(100) {
		mask.Set(slot)
	}
	snapshot := fx.kv.NewSnapshot()
	defer snapshot.Discard()
	plan := scanPlan{db: testDB, bucketID: testBucket, mask: mask}
	var visits int64
	// next reads the one document after the resume position, as a one-document list page does.
	next := func(slot uint16, after []byte) (found []scannedDoc) {
		t.Helper()
		err := NewSlotScanner(SlotScannerConfig{}).walk(context.Background(), visitSnapshot{snapshot, &visits}, plan, slot, after,
			func(doc scannedDoc) (bool, error) {
				found = append(found, doc)
				return false, nil
			})
		if err != nil {
			t.Fatalf("walking from slot %d: %v", slot, err)
		}
		return found
	}
	var listed []string
	for found := next(0, nil); len(found) > 0 && len(listed) <= len(live); {
		listed = append(listed, fmt.Sprintf("%d/%x", found[0].slot, found[0].encID))
		found = next(found[0].slot, found[0].encID)
	}
	want := []string{
		fmt.Sprintf("3/%x", encodeDocID(t, "a")),
		fmt.Sprintf("3/%x", encodeDocID(t, "b")),
		fmt.Sprintf("60/%x", encodeDocID(t, "c")),
	}
	if !slices.Equal(listed, want) {
		t.Fatalf("paged walk listed %v, want %v", listed, want)
	}
	// Four pages, each touching at most the bucket's own three keys.
	if limit := int64(4 * len(live)); visits > limit {
		t.Errorf("the walk touched %d stored versions, want at most %d: it stepped over deleted keys outside the slots it read", visits, limit)
	}
}
