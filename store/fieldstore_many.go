package store

import (
	"errors"
	"fmt"
	"math"

	"github.com/hoarddb/hoarddb-server/storage"
)

// HeapElement is one entry of a heap push many: the element stored under (Priority, EntryID), as a
// single heap push stores it.
type HeapElement struct {
	Priority int64
	EntryID  string
	Element  []byte
}

// KeyedElement is one entry of a put many: the element stored under Key in a hashStore or
// btreeStore, as a single put stores it.
type KeyedElement struct {
	Key     string
	Element []byte
}

// FieldPushMany appends elements, in order, to a fifo or lifo instance and returns the position
// the first took: element i takes first+i, the positions len(elements) single pushes would take.
// The instance state is read once from the snapshot and saved once, because the snapshot never
// shows the batch's own writes: single pushes over one snapshot would all take the same position.
// The cursors merge forward as QueueStore.pushEntries' do, Tail included: a lifo pop leaves Tail
// at the popped position minus one and Next alone, so Tail moved by n instead of to the last
// position would strand the newest elements (GAP-47 §5.4).
func FieldPushMany(w FieldWrite, ref FieldRef, elements [][]byte) (uint64, error) {
	callReclaimVerbHook("field push")
	if ref.Engine != FieldFIFO && ref.Engine != FieldLIFO {
		return 0, wrongEngine("push without a priority", ref)
	}
	if len(elements) == 0 {
		return 0, errors.New("a push carries no element; the owner refuses an empty list before a position")
	}
	prefix := ref.StorePrefix()
	stateKey := FieldStateKey(prefix)
	state, existed, err := loadFieldState(w.Snap, stateKey)
	if err != nil {
		return 0, err
	}
	first := state.Next
	for i, element := range elements {
		position := first + uint64(i)
		key := FieldElementKey(prefix, storage.NSQueue, PositionRemainder(position))
		if err := w.Batch.Set(key, element); err != nil {
			return 0, fmt.Errorf("writing a field-store element of %d bytes at position %d: %w", len(element), position, err)
		}
		w.State.LogicalBytes += int64(len(key) + len(element))
	}
	last := first + uint64(len(elements)) - 1
	state.Next = max(state.Next, last+1)
	state.Tail = max(state.Tail, last)
	state.Count += uint64(len(elements))
	return first, w.saveFieldState(stateKey, state, existed)
}

// FieldHeapPushMany stores each entry at its (Priority, EntryID), as FieldHeapPush does: an entry
// stored there is overwritten and not counted again. The state is read and saved once. A list that
// names one (priority, entry id) twice is an error, since both would be judged against the one
// snapshot; the owner refuses such a list before a position, so meeting it here means a record
// that bypassed the owner.
func FieldHeapPushMany(w FieldWrite, ref FieldRef, entries []HeapElement) error {
	callReclaimVerbHook("field heap push")
	if ref.Engine != FieldHeap {
		return wrongEngine("push with a priority", ref)
	}
	keys := make([][]byte, len(entries))
	elements := make([][]byte, len(entries))
	for i, entry := range entries {
		// Refused for a field as for a heap bucket (store/heap.go:preparePush):
		// one priority range for every heap.
		if entry.Priority == math.MinInt64 {
			return fmt.Errorf("priority must be in range [%d, %d], got %d", math.MinInt64+1, math.MaxInt64, entry.Priority)
		}
		remainder, err := HeapRemainder(entry.Priority, entry.EntryID)
		if err != nil {
			return err
		}
		keys[i], elements[i] = FieldElementKey(ref.StorePrefix(), storage.NSQueue, remainder), entry.Element
	}
	return w.putElements(ref, keys, elements)
}

// FieldPutMany upserts each element under its key in a hash or btree instance, as FieldPut does:
// the count grows by the keys that were absent. The state is read and saved once. A key named
// twice is an error, for the reason FieldHeapPushMany gives.
func FieldPutMany(w FieldWrite, ref FieldRef, elements []KeyedElement) error {
	if ref.Engine.ordered() || ref.Engine == FieldBlob {
		return wrongEngine("put", ref)
	}
	keys := make([][]byte, len(elements))
	values := make([][]byte, len(elements))
	for i, element := range elements {
		remainder, err := KeyedRemainder(element.Key)
		if err != nil {
			return err
		}
		keys[i], values[i] = FieldElementKey(ref.StorePrefix(), storage.NSDocuments, remainder), element.Element
	}
	return w.putElements(ref, keys, values)
}

// putElements writes each keys[i] → elements[i] as an upsert, reading the previous element of
// each from the snapshot, and maintains the count with one state read and one state write.
func (w FieldWrite) putElements(ref FieldRef, keys, elements [][]byte) error {
	if len(keys) == 0 {
		return errors.New("a put carries no element; the owner refuses an empty list before a position")
	}
	// A single put, the common case, cannot repeat a key and needs no map.
	if len(keys) > 1 {
		seen := make(map[string]int, len(keys))
		for i, key := range keys {
			if earlier, repeated := seen[string(key)]; repeated {
				return fmt.Errorf("elements %d and %d of one write name the same %s element; the owner refuses such a list before a position", earlier, i, ref.Engine)
			}
			seen[string(key)] = i
		}
	}
	stateKey := FieldStateKey(ref.StorePrefix())
	state, existed, err := loadFieldState(w.Snap, stateKey)
	if err != nil {
		return err
	}
	for i, key := range keys {
		element := elements[i]
		previous, err := w.Snap.Get(key)
		switch {
		case errors.Is(err, storage.ErrKeyNotFound):
			state.Count++
			w.State.LogicalBytes += int64(len(key) + len(element))
		case err != nil:
			return fmt.Errorf("reading field-store element: %w", err)
		default:
			w.State.LogicalBytes += int64(len(element) - len(previous))
		}
		if err := w.Batch.Set(key, element); err != nil {
			return fmt.Errorf("writing field-store element: %w", err)
		}
	}
	return w.saveFieldState(stateKey, state, existed)
}
