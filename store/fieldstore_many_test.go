package store

import (
	"fmt"
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-server/storage"
)

// manyStore is one document's store fields on a Badger store, written the way the ring apply writes
// them: one snapshot, one batch, a throwaway bucket state (cluster/wire DocumentApplier.fillVerb).
type manyStore struct {
	t  *testing.T
	kv storage.KV
}

func newManyStore(t *testing.T) *manyStore {
	t.Helper()
	kv, err := storage.OpenBadgerKV(t.TempDir(), storage.BadgerTuning{MemTableMB: 32}, nil)
	if err != nil {
		t.Fatalf("opening the store: %v", err)
	}
	t.Cleanup(func() { _ = kv.Close() })
	return &manyStore{t: t, kv: kv}
}

func (m *manyStore) ref(fieldID uint16, engine FieldEngine) FieldRef {
	m.t.Helper()
	owner, err := FieldOwnerPrefix(fieldTestSlot, 1, fieldTestID, "doc")
	if err != nil {
		m.t.Fatal(err)
	}
	return FieldRef{Owner: owner, FieldID: fieldID, Engine: engine}
}

// write runs op over one snapshot into one batch and commits it when op succeeds.
func (m *manyStore) write(op func(w FieldWrite) error) error {
	snap := m.kv.NewSnapshot()
	defer snap.Discard()
	batch := m.kv.NewBatch()
	defer batch.Discard()
	var discarded BucketState
	if err := op(FieldWrite{Snap: snap, State: &discarded, Batch: batch}); err != nil {
		return err
	}
	return batch.Commit(false)
}

func (m *manyStore) must(op func(w FieldWrite) error) {
	m.t.Helper()
	if err := m.write(op); err != nil {
		m.t.Fatal(err)
	}
}

// popAll pops one element per batch until the store is empty and returns their numbers.
func (m *manyStore) popAll(ref FieldRef) []int {
	m.t.Helper()
	var numbers []int
	for {
		var popped FieldEntry
		var found bool
		m.must(func(w FieldWrite) error {
			var err error
			popped, found, err = FieldPop(w, ref)
			return err
		})
		if !found {
			return numbers
		}
		numbers = append(numbers, entryNumber(m.t, popped.Value))
	}
}

func (m *manyStore) length(ref FieldRef) uint64 {
	m.t.Helper()
	snap := m.kv.NewSnapshot()
	defer snap.Discard()
	n, err := FieldLen(snap, ref)
	if err != nil {
		m.t.Fatal(err)
	}
	return n
}

func (m *manyStore) get(ref FieldRef, key string) int {
	m.t.Helper()
	snap := m.kv.NewSnapshot()
	defer snap.Discard()
	element, found, err := FieldGet(snap, ref, key)
	if err != nil || !found {
		m.t.Fatalf("get %q: found %v, %v", key, found, err)
	}
	return entryNumber(m.t, element)
}

func manyEntries(t *testing.T, numbers ...int) [][]byte {
	elements := make([][]byte, len(numbers))
	for i, n := range numbers {
		elements[i] = queueEntry(t, n)
	}
	return elements
}

// TestFieldPushManyTakesConsecutivePositions: a push many takes the positions n single pushes
// would, in list order, so a fifo pops the list first to last and a lifo last to first (GAP-47 §4.2).
func TestFieldPushManyTakesConsecutivePositions(t *testing.T) {
	for _, engine := range []FieldEngine{FieldFIFO, FieldLIFO} {
		m := newManyStore(t)
		ref := m.ref(3, engine)
		m.must(func(w FieldWrite) error {
			_, err := FieldPush(w, ref, queueEntry(t, 0))
			return err
		})
		var first uint64
		m.must(func(w FieldWrite) error {
			var err error
			first, err = FieldPushMany(w, ref, manyEntries(t, 1, 2, 3, 4, 5))
			return err
		})
		if first != 1 {
			t.Errorf("%v: the push many's first position is %d, want 1", engine, first)
		}
		if got := m.length(ref); got != 6 {
			t.Errorf("%v: the store counts %d elements, want 6", engine, got)
		}
		want := []int{0, 1, 2, 3, 4, 5}
		if engine == FieldLIFO {
			slices.Reverse(want)
		}
		if got := m.popAll(ref); !slices.Equal(got, want) {
			t.Errorf("%v: pops give %v, want %v", engine, got, want)
		}
	}
}

// TestLIFOPushManyAfterPopKeepsTheTail: push 0, 1, 2; pop (2); push many [10, 11]; the pops give
// 11, 10, 1, 0 and the store is empty. A pop leaves Tail at the popped position minus one and Next
// alone, so Tail += n would leave Tail at 3, strand 11 at position 4 and fence the pair with
// ErrFieldCursorLost (the review's probe, B1); Tail = max(Tail, first+n-1) keeps it.
func TestLIFOPushManyAfterPopKeepsTheTail(t *testing.T) {
	m := newManyStore(t)
	ref := m.ref(3, FieldLIFO)
	for n := range 3 {
		m.must(func(w FieldWrite) error {
			_, err := FieldPush(w, ref, queueEntry(t, n))
			return err
		})
	}
	var popped FieldEntry
	m.must(func(w FieldWrite) error {
		var err error
		popped, _, err = FieldPop(w, ref)
		return err
	})
	if got := entryNumber(t, popped.Value); got != 2 {
		t.Fatalf("the first pop gave %d, want 2", got)
	}
	m.must(func(w FieldWrite) error {
		_, err := FieldPushMany(w, ref, manyEntries(t, 10, 11))
		return err
	})
	var numbers []int
	for range 5 {
		var entry FieldEntry
		var found bool
		if err := m.write(func(w FieldWrite) error {
			var err error
			entry, found, err = FieldPop(w, ref)
			return err
		}); err != nil {
			t.Fatalf("pop after %v: %v", numbers, err)
		}
		if !found {
			break
		}
		numbers = append(numbers, entryNumber(t, entry.Value))
	}
	if want := []int{11, 10, 1, 0}; !slices.Equal(numbers, want) {
		t.Fatalf("pops after the push many give %v, want %v", numbers, want)
	}
	if got := m.length(ref); got != 0 {
		t.Fatalf("the store counts %d elements after every pop, want 0", got)
	}
}

// TestFieldPutManyCountsEveryNewKey: over a store of 3 keys, a put many of 5 new keys and the 3
// present ones leaves 8, with the 3 replaced. A loop of FieldPut over the one snapshot of an apply
// counts from the same state each time and ends low with no error, which is the trap the many form
// exists for (GAP-47 §16 item 1); the test shows the trap too, so a "simplified" FieldPutMany that
// loops is caught.
func TestFieldPutManyCountsEveryNewKey(t *testing.T) {
	m := newManyStore(t)
	for _, engine := range []FieldEngine{FieldHash, FieldBTree} {
		ref := m.ref(uint16(4+engine), engine)
		m.must(func(w FieldWrite) error {
			return FieldPutMany(w, ref, []KeyedElement{{"a", queueEntry(t, 1)}, {"b", queueEntry(t, 2)}, {"c", queueEntry(t, 3)}})
		})
		var list []KeyedElement
		for i, key := range []string{"d", "a", "e", "f", "b", "g", "c", "h"} {
			list = append(list, KeyedElement{Key: key, Element: queueEntry(t, 100+i)})
		}
		m.must(func(w FieldWrite) error { return FieldPutMany(w, ref, list) })
		if got := m.length(ref); got != 8 {
			t.Errorf("%v: after 5 new and 3 replaced keys over 3 the store counts %d, want 8", engine, got)
		}
		if got := m.get(ref, "a"); got != 101 {
			t.Errorf("%v: key a holds %d, want the put many's 101", engine, got)
		}

		trap := m.ref(uint16(20+engine), engine)
		m.must(func(w FieldWrite) error {
			for _, element := range list {
				if err := FieldPut(w, trap, element.Key, element.Element); err != nil {
					return err
				}
			}
			return nil
		})
		if got := m.length(trap); got == 8 {
			t.Errorf("%v: a loop of FieldPut over one snapshot counted 8; the trap this test documents is gone, so check why", engine)
		}
	}
}

// TestFieldHeapPushManyReplacesSamePair: an entry at a stored (p, e) is replaced and not counted;
// the same entry id at another priority is another element (GAP-47 §4.3, §4.4).
func TestFieldHeapPushManyReplacesSamePair(t *testing.T) {
	m := newManyStore(t)
	ref := m.ref(6, FieldHeap)
	m.must(func(w FieldWrite) error { return FieldHeapPush(w, ref, 5, "a", queueEntry(t, 1)) })
	m.must(func(w FieldWrite) error {
		return FieldHeapPushMany(w, ref, []HeapElement{{5, "a", queueEntry(t, 2)}, {9, "b", queueEntry(t, 3)}, {1, "a", queueEntry(t, 4)}})
	})
	if got := m.length(ref); got != 3 {
		t.Fatalf("the heap counts %d, want 3: (5, a) replaced, (9, b) and (1, a) added", got)
	}
	if got := m.popAll(ref); !slices.Equal(got, []int{3, 2, 4}) {
		t.Fatalf("the heap pops %v, want [3 2 4] (priority 9, then 5 holding the replacement, then 1)", got)
	}
}

// TestFieldManyRefusesARepeatedKey: a list naming one key, or one (p, e), twice is an error and
// writes nothing. The owner refuses it first (R3); the store's error catches a record that
// bypassed the owner, so a replay fails loudly instead of miscounting.
func TestFieldManyRefusesARepeatedKey(t *testing.T) {
	m := newManyStore(t)
	keyed := m.ref(4, FieldHash)
	err := m.write(func(w FieldWrite) error {
		return FieldPutMany(w, keyed, []KeyedElement{{"a", queueEntry(t, 1)}, {"b", queueEntry(t, 2)}, {"a", queueEntry(t, 3)}})
	})
	if err == nil {
		t.Fatal("a put many naming key a twice was written")
	}
	if got := m.length(keyed); got != 0 {
		t.Fatalf("the refused put many left %d elements", got)
	}
	heap := m.ref(6, FieldHeap)
	if err := m.write(func(w FieldWrite) error {
		return FieldHeapPushMany(w, heap, []HeapElement{{1, "a", queueEntry(t, 1)}, {1, "a", queueEntry(t, 2)}})
	}); err == nil {
		t.Fatal("a heap push many naming (1, a) twice was written")
	}
	for _, engine := range []FieldEngine{FieldFIFO, FieldHeap} {
		if err := m.write(func(w FieldWrite) error {
			return FieldPutMany(w, m.ref(8, engine), []KeyedElement{{"a", queueEntry(t, 1)}})
		}); err == nil {
			t.Errorf("a put many on a %v field was written", engine)
		}
	}
	if err := m.write(func(w FieldWrite) error {
		_, err := FieldPushMany(w, m.ref(9, FieldHash), manyEntries(t, 1))
		return err
	}); err == nil {
		t.Error("a push many on a hash field was written")
	}
	if err := m.write(func(w FieldWrite) error {
		_, err := FieldPushMany(w, m.ref(10, FieldFIFO), nil)
		return err
	}); err == nil {
		t.Error("a push many of no element was written")
	}
}

// TestFieldPushManyBatchHoldsOneStateWrite: n elements are n element keys and one state key in the
// batch, not n state writes.
func TestFieldPushManyBatchHoldsOneStateWrite(t *testing.T) {
	m := newManyStore(t)
	ref := m.ref(3, FieldFIFO)
	snap := m.kv.NewSnapshot()
	defer snap.Discard()
	counted := &setCountingBatch{KVBatch: m.kv.NewBatch()}
	defer counted.Discard()
	var discarded BucketState
	if _, err := FieldPushMany(FieldWrite{Snap: snap, State: &discarded, Batch: counted}, ref, manyEntries(t, 1, 2, 3, 4)); err != nil {
		t.Fatal(err)
	}
	if counted.sets != 5 {
		t.Fatalf("a push many of 4 wrote %d keys, want 4 elements and 1 state", counted.sets)
	}
}

type setCountingBatch struct {
	storage.KVBatch
	sets int
}

func (b *setCountingBatch) Set(key, value []byte) error {
	b.sets++
	if err := b.KVBatch.Set(key, value); err != nil {
		return fmt.Errorf("setting a key: %w", err)
	}
	return nil
}
