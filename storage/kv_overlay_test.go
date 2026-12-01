package storage_test

import (
	"bytes"
	"errors"
	"fmt"
	"math/rand"
	"sort"
	"testing"

	"github.com/hoarddb/hoarddb-server/storage"
)

func openOverlayStore(t *testing.T) *storage.BadgerKV {
	t.Helper()
	kv, err := storage.OpenBadgerKV(t.TempDir(), storage.BadgerTuning{MemTableMB: 32}, nil)
	if err != nil {
		t.Fatalf("opening the Badger store: %v", err)
	}
	t.Cleanup(func() {
		if err := kv.Close(); err != nil {
			t.Errorf("closing the Badger store: %v", err)
		}
	})
	return kv
}

// overlayModel is what a view should read: a key is absent when it has no entry.
type overlayModel map[string]string

func (m overlayModel) sorted(lower, upper []byte, reverse bool) []string {
	var keys []string
	for key := range m {
		if lower != nil && bytes.Compare([]byte(key), lower) < 0 {
			continue
		}
		if upper != nil && bytes.Compare([]byte(key), upper) >= 0 {
			continue
		}
		keys = append(keys, key)
	}
	sort.Strings(keys)
	if reverse {
		for i, j := 0, len(keys)-1; i < j; i, j = i+1, j-1 {
			keys[i], keys[j] = keys[j], keys[i]
		}
	}
	return keys
}

// requireReads fails unless view reads exactly model: every key of the key space by Get, and a forward and a
// reverse walk over the whole range and over [lower, upper).
func requireReads(t *testing.T, what string, view storage.KVSnapshot, model overlayModel, keySpace []string, lower, upper []byte) {
	t.Helper()
	for _, key := range keySpace {
		stored, err := view.Get([]byte(key))
		want, held := model[key]
		switch {
		case !held && !errors.Is(err, storage.ErrKeyNotFound):
			t.Fatalf("%s: Get(%s) = %q, %v, want not found", what, key, stored, err)
		case held && (err != nil || string(stored) != want):
			t.Fatalf("%s: Get(%s) = %q, %v, want %q", what, key, stored, err, want)
		}
	}
	for _, bounds := range [][2][]byte{{nil, nil}, {lower, upper}} {
		for _, reverse := range []bool{false, true} {
			iter := view.NewIterator(storage.IterOptions{Lower: bounds[0], Upper: bounds[1], Reverse: reverse})
			var walked []string
			for iter.Seek(nil); iter.Valid(); iter.Next() {
				key := string(iter.Key())
				stored, err := iter.Value()
				if err != nil || string(stored) != model[key] {
					iter.Close()
					t.Fatalf("%s: the walk (reverse %t) reads %s = %q, %v, want %q", what, reverse, key, stored, err, model[key])
				}
				walked = append(walked, key)
			}
			err := iter.Err()
			iter.Close()
			if err != nil {
				t.Fatalf("%s: the walk (reverse %t) ended on %v", what, reverse, err)
			}
			if want := model.sorted(bounds[0], bounds[1], reverse); fmt.Sprint(walked) != fmt.Sprint(want) {
				t.Fatalf("%s: the walk of [%s, %s) (reverse %t) visits %v, want %v", what, bounds[0], bounds[1], reverse, walked, want)
			}
		}
	}
}

// TestOverlayReadsTheStoreWithItsWritesOnTop: for random stores and random writes laid over them, an overlay
// reads what a map holding the committed keys with the laid writes applied in order holds: by Get, and by
// forward and reverse walks with and without bounds, after every write. A key the store committed in the
// batch right before the overlay opened is covered, because that is the case where the store's newest version
// and the laid write carry the same Badger version. The store itself never changes.
func TestOverlayReadsTheStoreWithItsWritesOnTop(t *testing.T) {
	kv := openOverlayStore(t)
	var keySpace []string
	for i := range 24 {
		keySpace = append(keySpace, fmt.Sprintf("k%02d", i))
	}
	rng := rand.New(rand.NewSource(20261111))
	committed := overlayModel{}
	for round := range 40 {
		// Two commits, so some keys have older versions and the second commit is the newest version of others.
		for commit := range 2 {
			batch := kv.NewBatch()
			for range 1 + rng.Intn(6) {
				key := keySpace[rng.Intn(len(keySpace))]
				if rng.Intn(4) == 0 {
					if err := batch.Delete([]byte(key)); err != nil {
						t.Fatal(err)
					}
					delete(committed, key)
					continue
				}
				value := fmt.Sprintf("c%d-%d-%d", round, commit, rng.Intn(1000))
				if err := batch.Set([]byte(key), []byte(value)); err != nil {
					t.Fatal(err)
				}
				committed[key] = value
			}
			if err := batch.Commit(false); err != nil {
				t.Fatal(err)
			}
		}
		lower, upper := []byte(keySpace[rng.Intn(12)]), []byte(keySpace[12+rng.Intn(12)])
		overlay := kv.NewOverlay()
		model := overlayModel{}
		for key, value := range committed {
			model[key] = value
		}
		requireReads(t, fmt.Sprintf("round %d, nothing laid", round), overlay, model, keySpace, lower, upper)
		for write := range 1 + rng.Intn(10) {
			key := keySpace[rng.Intn(len(keySpace))]
			if rng.Intn(3) == 0 {
				if err := overlay.Delete([]byte(key)); err != nil {
					t.Fatal(err)
				}
				delete(model, key)
			} else {
				value := fmt.Sprintf("o%d-%d", round, write)
				if err := overlay.Set([]byte(key), []byte(value)); err != nil {
					t.Fatal(err)
				}
				model[key] = value
			}
			requireReads(t, fmt.Sprintf("round %d, write %d laid", round, write), overlay, model, keySpace, lower, upper)
		}
		overlay.Discard()
		snapshot := kv.NewSnapshot()
		requireReads(t, fmt.Sprintf("round %d, the store after the overlay", round), snapshot, committed, keySpace, lower, upper)
		snapshot.Discard()
	}
}

// TestOverlayIsFixedWhenItOpens: a batch committed after an overlay opened is not read through it, as with a
// snapshot, and the overlay's own writes still are.
func TestOverlayIsFixedWhenItOpens(t *testing.T) {
	kv := openOverlayStore(t)
	commit := func(key, value string) {
		t.Helper()
		batch := kv.NewBatch()
		if err := batch.Set([]byte(key), []byte(value)); err != nil {
			t.Fatal(err)
		}
		if err := batch.Commit(false); err != nil {
			t.Fatal(err)
		}
	}
	commit("a", "1")
	overlay := kv.NewOverlay()
	defer overlay.Discard()
	if err := overlay.Set([]byte("b"), []byte("laid")); err != nil {
		t.Fatal(err)
	}
	commit("a", "2")
	commit("c", "3")
	requireReads(t, "an overlay opened before two commits", overlay, overlayModel{"a": "1", "b": "laid"}, []string{"a", "b", "c"}, []byte("a"), []byte("c"))
}

// TestOverlayOfAClosedStoreSaysSo: a closed store hands out an overlay whose every call names the closed
// store, as its batch and snapshot do.
func TestOverlayOfAClosedStoreSaysSo(t *testing.T) {
	kv, err := storage.OpenBadgerKV(t.TempDir(), storage.BadgerTuning{MemTableMB: 32}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := kv.Close(); err != nil {
		t.Fatal(err)
	}
	overlay := kv.NewOverlay()
	defer overlay.Discard()
	if err := overlay.Set([]byte("a"), []byte("1")); !errors.Is(err, storage.ErrStoreClosed) {
		t.Fatalf("Set on a closed store's overlay = %v, want ErrStoreClosed", err)
	}
	if err := overlay.Delete([]byte("a")); !errors.Is(err, storage.ErrStoreClosed) {
		t.Fatalf("Delete on a closed store's overlay = %v, want ErrStoreClosed", err)
	}
	if _, err := overlay.Get([]byte("a")); !errors.Is(err, storage.ErrStoreClosed) {
		t.Fatalf("Get on a closed store's overlay = %v, want ErrStoreClosed", err)
	}
}
