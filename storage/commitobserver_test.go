package storage_test

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cespare/xxhash/v2"

	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// observedEvent is one call a recordingObserver saw.
type observedEvent struct {
	kind string
	keys []storage.CommitKey
}

// recordingObserver records every call in order; onBegin and onEnd, when set, run inside
// BeginCommit and EndCommit.
type recordingObserver struct {
	mu      sync.Mutex
	events  []observedEvent
	onBegin func()
	onEnd   func()
	onDrop  func(kind string)
}

func (o *recordingObserver) record(kind string, keys []storage.CommitKey) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.events = append(o.events, observedEvent{kind: kind, keys: slices.Clone(keys)})
}

func (o *recordingObserver) BeginCommit(keys []storage.CommitKey) {
	o.record("begin", keys)
	if o.onBegin != nil {
		o.onBegin()
	}
}

func (o *recordingObserver) EndCommit(keys []storage.CommitKey) {
	if o.onEnd != nil {
		o.onEnd()
	}
	o.record("end", keys)
}

func (o *recordingObserver) BeginDrop() {
	o.record("beginDrop", nil)
	if o.onDrop != nil {
		o.onDrop("beginDrop")
	}
}

func (o *recordingObserver) EndDrop() {
	if o.onDrop != nil {
		o.onDrop("endDrop")
	}
	o.record("endDrop", nil)
}

// kinds is the kind of every recorded event, in order.
func (o *recordingObserver) kinds() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	kinds := make([]string, 0, len(o.events))
	for _, event := range o.events {
		kinds = append(kinds, event.kind)
	}
	return kinds
}

func (o *recordingObserver) reset() {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.events = nil
}

// openObservedStore opens a store at dir with a recording observer attached.
func openObservedStore(t *testing.T, dir string) (*storage.BadgerKV, *recordingObserver) {
	t.Helper()
	kv, err := storage.OpenBadgerKV(dir, storage.BadgerTuning{MemTableMB: 32}, nil)
	if err != nil {
		t.Fatalf("OpenBadgerKV: %v", err)
	}
	observer := &recordingObserver{}
	kv.SetCommitObserver(observer)
	return kv, observer
}

// observedDocHeader is the header key of document name in a fixed bucket.
func observedDocHeader(t testing.TB, name string) []byte {
	t.Helper()
	encID, err := store.EncodeComponent(name)
	if err != nil {
		t.Fatalf("encoding %q: %v", name, err)
	}
	return store.DocumentPrefix(7, 3, 11, encID)
}

// observedStorePrefix is the prefix of store field fieldID of document name in the same bucket.
func observedStorePrefix(t testing.TB, name string, fieldID uint16) []byte {
	t.Helper()
	encID, err := store.EncodeComponent(name)
	if err != nil {
		t.Fatalf("encoding %q: %v", name, err)
	}
	return store.StorePrefix(7, 3, 11, encID, fieldID)
}

// expectedIdentity is the identity hash computed here, independently of the code under test:
// xxHash64 of the 18-byte scope and the encoded _id_, the namespace byte left out.
func expectedIdentity(t testing.TB, name string) uint64 {
	t.Helper()
	encID, err := store.EncodeComponent(name)
	if err != nil {
		t.Fatalf("encoding %q: %v", name, err)
	}
	return xxhash.Sum64(append(storage.Scope(7, 3, 11), encID...))
}

func visible(t *testing.T, kv storage.KV, key []byte) bool {
	t.Helper()
	snapshot := kv.NewSnapshot()
	defer snapshot.Discard()
	_, err := snapshot.Get(key)
	if err != nil && !errors.Is(err, storage.ErrKeyNotFound) {
		t.Errorf("reading %x: %v", key, err)
	}
	return err == nil
}

// TestCommitObserverBracketsEveryCommit: the observer hears of a batch before any snapshot can
// see it and again once it is visible, with one identity per document and namespace in the
// order written, and nothing for a node record.
// Against: BeginCommit dropped or called after Badger commits; EndCommit before the commit;
// a store key without Store set; a node record given an identity; repeats not left out.
func TestCommitObserverBracketsEveryCommit(t *testing.T) {
	kv, observer := openObservedStore(t, t.TempDir())
	t.Cleanup(func() { logStoreClose(t, kv.Close()) })

	header := observedDocHeader(t, "user-1")
	stateKey := store.FieldStateKey(observedStorePrefix(t, "user-1", 9))
	otherHeader := observedDocHeader(t, "user-2")
	var visibleAtBegin, visibleAtEnd bool
	observer.onBegin = func() { visibleAtBegin = visible(t, kv, header) }
	observer.onEnd = func() { visibleAtEnd = visible(t, kv, header) }

	batch := kv.NewBatch()
	for _, write := range []func() error{
		func() error { return batch.Set(header, []byte{0x02, 'x'}) },
		func() error { return batch.Set(store.FieldKey(header, 2), []byte{0x10, 1, 0, 0, 0}) },
		func() error { return batch.Set(store.FieldKey(header, 3), []byte{0x10, 2, 0, 0, 0}) },
		func() error { return batch.Set(stateKey, []byte{1}) },
		func() error { return batch.Set(storage.NodeKey(storage.NSCatalog, []byte("node record")), []byte{1}) },
		func() error { return batch.Delete(otherHeader) },
	} {
		if err := write(); err != nil {
			t.Fatalf("building the batch: %v", err)
		}
	}
	if err := batch.Commit(false); err != nil {
		t.Fatalf("Commit: %v", err)
	}

	if got := observer.kinds(); !slices.Equal(got, []string{"begin", "end"}) {
		t.Fatalf("the observer saw %v, want [begin end]", got)
	}
	if visibleAtBegin {
		t.Error("the batch was visible to a new snapshot when BeginCommit ran; a cache could fill the old version after its removal")
	}
	if !visibleAtEnd {
		t.Error("the batch was not visible to a new snapshot when EndCommit ran; a fill after the end could store the old version")
	}
	user1 := expectedIdentity(t, "user-1")
	want := []storage.CommitKey{{Hash: user1}, {Hash: user1, Store: true}, {Hash: expectedIdentity(t, "user-2")}}
	for _, event := range observer.events {
		if !slices.Equal(event.keys, want) {
			t.Errorf("%s got keys %+v, want %+v", event.kind, event.keys, want)
		}
	}
}

// TestCommitObserverEndsAFailedCommit: every commit that reached BeginCommit ends its bracket,
// whether Badger refused it, panicked inside it, or committed and then failed to sync; a commit
// refused before it reaches Badger calls neither.
// Against: EndCommit not deferred (the panic case); an early refusal that begins a bracket.
func TestCommitObserverEndsAFailedCommit(t *testing.T) {
	header := observedDocHeader(t, "user-1")
	commitOne := func(kv storage.KV, sync bool) error {
		batch := kv.NewBatch()
		if err := batch.Set(header, []byte{0x02, 'x'}); err != nil {
			return err
		}
		return batch.Commit(sync)
	}

	t.Run("Badger refuses the commit", func(t *testing.T) {
		kv, observer := openObservedStore(t, t.TempDir())
		t.Cleanup(func() { logStoreClose(t, kv.Close()) })
		batch := kv.NewBatch()
		if err := batch.Set(header, []byte{0x02, 'x'}); err != nil {
			t.Fatal(err)
		}
		storage.DiscardBatchTransaction(batch)
		if err := batch.Commit(false); err == nil {
			t.Fatal("a commit of a discarded transaction succeeded; the test needs a refused one")
		}
		if got := observer.kinds(); !slices.Equal(got, []string{"begin", "end"}) {
			t.Errorf("a commit Badger refused gave the observer %v, want [begin end]", got)
		}
	})

	t.Run("a panic inside the commit", func(t *testing.T) {
		kv, observer := openObservedStore(t, t.TempDir())
		t.Cleanup(func() { logStoreClose(t, kv.Close()) })
		restore := storage.SetCommitHook(func() { panic("an assertion inside Badger's commit") })
		func() {
			defer func() {
				if recovered := recover(); recovered == nil {
					t.Error("the commit hook did not panic")
				}
			}()
			_ = commitOne(kv, false) // it panics; there is no error to see
		}()
		restore()
		if got := observer.kinds(); !slices.Equal(got, []string{"begin", "end"}) {
			t.Errorf("a commit that panicked gave the observer %v, want [begin end]: an unended bracket refuses fills for good", got)
		}
	})

	t.Run("the sync fails after the commit", func(t *testing.T) {
		kv, observer := openObservedStore(t, t.TempDir())
		t.Cleanup(func() { logStoreClose(t, kv.Close()) })
		storage.FailBadgerSync(kv, errors.New("an injected disk error"))
		if err := commitOne(kv, true); !errors.Is(err, storage.ErrCommittedNotSynced) {
			t.Fatalf("Commit(true) = %v, want ErrCommittedNotSynced", err)
		}
		if got := observer.kinds(); !slices.Equal(got, []string{"begin", "end"}) {
			t.Errorf("a committed batch whose sync failed gave the observer %v, want [begin end]", got)
		}
		observer.reset()
		if err := commitOne(kv, false); err == nil {
			t.Fatal("a commit on a poisoned store succeeded")
		}
		if got := observer.kinds(); len(got) != 0 {
			t.Errorf("a commit refused on a poisoned store gave the observer %v, want nothing", got)
		}
	})

	t.Run("early refusals call neither", func(t *testing.T) {
		kv, observer := openObservedStore(t, t.TempDir())
		sticky := kv.NewBatch()
		if err := sticky.Set(header, []byte{0x02, 'x'}); err != nil {
			t.Fatal(err)
		}
		if err := sticky.Set(bytes.Repeat([]byte{0x01}, storage.MaxKeyBytes+1), []byte{1}); err == nil {
			t.Fatal("an oversized key was accepted")
		}
		if err := sticky.Commit(false); err == nil {
			t.Error("a batch with a sticky refusal committed")
		}
		closing := kv.NewBatch()
		if err := closing.Set(header, []byte{0x02, 'x'}); err != nil {
			t.Fatal(err)
		}
		if err := kv.Close(); err != nil {
			t.Fatal(err)
		}
		if err := closing.Commit(false); !errors.Is(err, storage.ErrStoreClosed) {
			t.Errorf("a commit after Close = %v, want ErrStoreClosed", err)
		}
		if got := observer.kinds(); len(got) != 0 {
			t.Errorf("early refusals gave the observer %v, want nothing", got)
		}
	})

	t.Run("a store whose directory is gone", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "store")
		kv, observer := openObservedStore(t, dir)
		// Close cannot remove the lock file of a moved directory; that failure is not under test.
		t.Cleanup(func() { t.Logf("closing the moved store: %v", kv.Close()) })
		if err := os.Rename(dir, dir+".moved"); err != nil {
			t.Fatal(err)
		}
		// Longer than the interval at which a commit re-checks its directory.
		time.Sleep(400 * time.Millisecond)
		if err := commitOne(kv, false); err == nil {
			t.Fatal("a commit to a moved store directory succeeded")
		}
		if got := observer.kinds(); len(got) != 0 {
			t.Errorf("a commit refused for a gone directory gave the observer %v, want nothing", got)
		}
	})
}

// TestDocumentIdentityJoinsDocumentAndStoreKeys: every key of one document, in both of its
// namespaces and at every store depth, has the one identity the reader hashes from the header
// key; a key that belongs to no document has none.
// Against: hashing the namespace byte (the two namespaces split); a store key without Store;
// identity for a bucket-level key; reading past the encoded _id_.
func TestDocumentIdentityJoinsDocumentAndStoreKeys(t *testing.T) {
	header := observedDocHeader(t, "user-1")
	want := expectedIdentity(t, "user-1")
	outer := observedStorePrefix(t, "user-1", 9)
	nested := store.FieldStorePrefix(store.FieldElementAnchor(outer, store.PositionRemainder(4)), 12)
	for name, tc := range map[string]struct {
		key   []byte
		store bool
	}{
		"header":         {header, false},
		"scalar":         {store.FieldKey(header, 5), false},
		"store state":    {store.FieldStateKey(outer), true},
		"store element":  {store.FieldElementKey(outer, storage.NSQueue, store.PositionRemainder(4)), true},
		"store delivery": {store.FieldElementKey(outer, storage.NSDelivery, []byte{1, 2}), true},
		"nested state":   {store.FieldStateKey(nested), true},
		"nested element": {store.FieldElementKey(nested, storage.NSQueue, store.PositionRemainder(1)), true},
	} {
		got, ok := storage.DocumentIdentity(tc.key)
		if !ok || got.Hash != want || got.Store != tc.store {
			t.Errorf("%s key %x: identity %+v ok=%v, want hash %x store=%v", name, tc.key, got, ok, want, tc.store)
		}
	}
	if got, _ := storage.DocumentIdentity(observedDocHeader(t, "user-10")); got.Hash == want {
		t.Error("user-1 and user-10 share an identity")
	}
	for name, key := range map[string][]byte{
		"node record":            storage.NodeKey(storage.NSCatalog, []byte("x")),
		"bucket delivery":        storage.Key(7, 3, 11, storage.NSDelivery, []byte{1}),
		"dedupe":                 storage.Key(7, 3, 11, storage.NSDedupe, make([]byte, 17)),
		"store owner, no field":  storage.Key(7, 3, 11, storage.NSFieldStore, header[storage.ScopeNamespaceLen:]),
		"bare bucket documents":  storage.Key(7, 3, 11, storage.NSDocuments),
		"index":                  storage.Key(7, 3, 11, storage.NSIndex, header[storage.ScopeNamespaceLen:]),
		"node slot document key": storage.Key(storage.NodeRecordSlot, 3, 11, storage.NSDocuments, header[storage.ScopeNamespaceLen:]),
	} {
		if got, ok := storage.DocumentIdentity(key); ok {
			t.Errorf("%s key %x has a document identity %+v", name, key, got)
		}
	}
}

// TestDropPrefixesBracketsObserver: a drop begins before any key goes and ends after.
// Against: a drop the observer does not hear of, which lets a fill that read before the drop
// land after it.
func TestDropPrefixesBracketsObserver(t *testing.T) {
	kv, observer := openObservedStore(t, t.TempDir())
	t.Cleanup(func() { logStoreClose(t, kv.Close()) })
	header := observedDocHeader(t, "user-1")
	batch := kv.NewBatch()
	if err := batch.Set(header, []byte{0x02, 'x'}); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(false); err != nil {
		t.Fatal(err)
	}
	observer.reset()
	seen := map[string]bool{}
	observer.onDrop = func(kind string) { seen[kind] = visible(t, kv, header) }
	if err := kv.DropPrefixes([][]byte{storage.Scope(7, 3, 11)}); err != nil {
		t.Fatalf("DropPrefixes: %v", err)
	}
	if got := observer.kinds(); !slices.Equal(got, []string{"beginDrop", "endDrop"}) {
		t.Fatalf("a drop gave the observer %v, want [beginDrop endDrop]", got)
	}
	if !seen["beginDrop"] || seen["endDrop"] {
		t.Errorf("the key was visible at BeginDrop=%v and at EndDrop=%v, want true then false", seen["beginDrop"], seen["endDrop"])
	}
}

// batchAllocsBeforeObserver is what a three-key batch commit allocated on next 00b21f9f0,
// before the observer existed (testing.AllocsPerRun, 2000 runs; measured 70 or 71).
const batchAllocsBeforeObserver = 71

// TestBatchWithoutObserverAllocatesAsBefore: with no observer set, a batch costs what it did
// before the observer existed.
// Against: collecting identities, or any per-key work, when no cache is attached.
func TestBatchWithoutObserverAllocatesAsBefore(t *testing.T) {
	kv, err := storage.OpenBadgerKV(t.TempDir(), storage.BadgerTuning{MemTableMB: 32}, nil)
	if err != nil {
		t.Fatalf("OpenBadgerKV: %v", err)
	}
	t.Cleanup(func() { logStoreClose(t, kv.Close()) })
	header := observedDocHeader(t, "doc-1")
	keys := [][]byte{header, store.FieldKey(header, 2), store.FieldKey(header, 3)}
	payload := make([]byte, 64)
	allocs := testing.AllocsPerRun(2000, func() {
		batch := kv.NewBatch()
		for _, key := range keys {
			if err := batch.Set(key, payload); err != nil {
				t.Fatal(err)
			}
		}
		if err := batch.Commit(false); err != nil {
			t.Fatal(err)
		}
	})
	if allocs > batchAllocsBeforeObserver {
		t.Errorf("a three-key batch commit without an observer allocates %v times, more than the %d it did before the observer", allocs, batchAllocsBeforeObserver)
	}
}

func logStoreClose(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Errorf("closing the store: %v", err)
	}
}
