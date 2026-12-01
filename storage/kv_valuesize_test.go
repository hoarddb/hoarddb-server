package storage_test

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/storage"
)

// TestAnIteratorSizesAValueWithoutCopyingIt: ValueSize agrees with the length of Value for an inline
// value, a value kept in the value log (within the few bytes of its entry header, never low), a value
// only an overlay holds, and an empty one.
func TestAnIteratorSizesAValueWithoutCopyingIt(t *testing.T) {
	kv := openOverlayStore(t)
	sizes := map[string]int{"k0": 0, "k1": 10, "k2": 4 << 10, "k3": 3 << 20}
	batch := kv.NewBatch()
	for key, size := range sizes {
		if err := batch.Set([]byte(key), make([]byte, size)); err != nil {
			t.Fatal(err)
		}
	}
	if err := batch.Commit(true); err != nil {
		t.Fatal(err)
	}
	check := func(view storage.KVSnapshot, want map[string]int) {
		t.Helper()
		it := view.NewIterator(storage.IterOptions{})
		defer it.Close()
		sizer, ok := it.(storage.ValueSizer)
		if !ok {
			t.Fatal("the Badger iterator does not size a value")
		}
		seen := 0
		for it.Seek(nil); it.Valid(); it.Next() {
			size, err := sizer.ValueSize()
			if err != nil {
				t.Fatal(err)
			}
			key := string(it.Key())
			if diff := size - int64(want[key]); diff < 0 || diff > 32 {
				t.Fatalf("%s: ValueSize %d for a value of %d bytes", key, size, want[key])
			}
			seen++
		}
		if seen != len(want) {
			t.Fatalf("walked %d keys, want %d", seen, len(want))
		}
	}
	snapshot := kv.NewSnapshot()
	defer snapshot.Discard()
	check(snapshot, sizes)

	overlay := kv.NewOverlay()
	defer overlay.Discard()
	if err := overlay.Set([]byte("k4"), make([]byte, 77)); err != nil {
		t.Fatal(err)
	}
	withPending := map[string]int{"k4": 77}
	for key, size := range sizes {
		withPending[key] = size
	}
	check(overlay, withPending)
}
