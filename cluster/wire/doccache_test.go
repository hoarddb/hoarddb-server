package wire

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// docCacheTestBudget is a budget at the configuration's minimum, 8 MB.
const docCacheTestBudget = 8 << 20

// testDocKey is the header key of document name in a fixed bucket, as Reader.load builds it.
func testDocKey(t testing.TB, name string) []byte {
	t.Helper()
	encID, err := store.EncodeComponent(name)
	if err != nil {
		t.Fatalf("encoding %q: %v", name, err)
	}
	return storage.Key(5, 7, 9, storage.NSDocuments, encID)
}

// commitKeyOf is the identity a commit of key carries.
func commitKeyOf(t testing.TB, key []byte, isStore bool) storage.CommitKey {
	t.Helper()
	identity, ok := storage.DocumentIdentity(key)
	if !ok {
		t.Fatalf("key %x has no document identity", key)
	}
	identity.Store = isStore
	return identity
}

// int32Stored is a stored int32 scalar: the BSON type byte, then the value.
func int32Stored(n int32) []byte {
	return binary.LittleEndian.AppendUint32([]byte{0x10}, uint32(n))
}

// testCachedDocument is a document with a header, scalars 2 and 3 holding version, and, when
// stores is not nil, those captured store records.
func testCachedDocument(key []byte, version int32, stores []storeRecord) cachedDocument {
	return cachedDocument{
		key:      key,
		header:   []byte{0x02, 4, 0, 0, 0, 'd', 'o', 'c', 0},
		fields:   []scannedField{{id: 2, stored: int32Stored(version)}, {id: 3, stored: int32Stored(version + 1000)}},
		stores:   stores,
		captured: stores != nil,
	}
}

// fillNow looks key up for its token and fills doc under it.
func fillNow(t *testing.T, cache *docCache, doc cachedDocument) {
	t.Helper()
	_, _, token := cache.lookup(doc.key, nil)
	if !cache.fill(token, doc) {
		t.Fatalf("a fill under a fresh token with no commit in flight was refused")
	}
}

// cachedVersion is the version scalar 2 of a hit holds.
func cachedVersion(t *testing.T, view docView) int32 {
	t.Helper()
	stored, ok := view.scalar(2)
	if !ok || len(stored) != 5 {
		t.Fatalf("the hit has no scalar 2 (%x, %v)", stored, ok)
	}
	return int32(binary.LittleEndian.Uint32(stored[1:]))
}

// TestDocCacheFillRefusedAfterCommit: a reader that took its token before a commit ended
// cannot fill after it; its walk may have read the version before the commit.
// Against: EndCommit that does not bump seq.
func TestDocCacheFillRefusedAfterCommit(t *testing.T) {
	cache := newDocCache(docCacheTestBudget)
	key := testDocKey(t, "user-1")
	_, hit, token := cache.lookup(key, nil)
	if hit {
		t.Fatal("an empty cache hit")
	}
	commit := []storage.CommitKey{commitKeyOf(t, key, false)}
	cache.BeginCommit(commit)
	cache.EndCommit(commit)
	if cache.fill(token, testCachedDocument(key, 1, nil)) {
		t.Fatal("a fill under a token taken before a commit ended was accepted; it can hold the pre-commit version for good")
	}
	if _, hit, _ := cache.lookup(key, nil); hit {
		t.Fatal("the refused fill left an entry")
	}
	if got := cache.stats().fillsRefused; got != 1 {
		t.Errorf("fills refused = %d, want 1", got)
	}
}

// TestDocCacheFillRefusedDuringCommit: no fill lands while a commit of its shard is in flight,
// even under a token taken after the commit began.
// Against: fill without the inflight == 0 check.
func TestDocCacheFillRefusedDuringCommit(t *testing.T) {
	cache := newDocCache(docCacheTestBudget)
	key := testDocKey(t, "user-1")
	commit := []storage.CommitKey{commitKeyOf(t, key, false)}
	cache.BeginCommit(commit)
	_, _, token := cache.lookup(key, nil)
	if cache.fill(token, testCachedDocument(key, 1, nil)) {
		t.Fatal("a fill was accepted while a commit of the document was in flight; its snapshot may predate the commit")
	}
	cache.EndCommit(commit)
	_, _, token = cache.lookup(key, nil)
	if !cache.fill(token, testCachedDocument(key, 2, nil)) {
		t.Fatal("a fill after the commit ended, under a fresh token, was refused")
	}
}

// TestDocCacheHoldsNoEntryDuringCommit: the entry is gone from the moment the commit begins,
// before the commit is visible, so no read in the commit's window is answered from the old
// version once the new one can be read from the store.
// Against: removing entries at EndCommit instead of BeginCommit.
func TestDocCacheHoldsNoEntryDuringCommit(t *testing.T) {
	cache := newDocCache(docCacheTestBudget)
	key := testDocKey(t, "user-1")
	fillNow(t, cache, testCachedDocument(key, 1, nil))
	commit := []storage.CommitKey{commitKeyOf(t, key, false)}
	cache.BeginCommit(commit)
	if _, hit, _ := cache.lookup(key, nil); hit {
		t.Fatal("the entry was still served after BeginCommit; a reader can go backwards once the commit is visible")
	}
	cache.EndCommit(commit)
	if got := cache.stats().invalidations; got != 1 {
		t.Errorf("invalidations = %d, want 1", got)
	}
}

// TestDocCacheStoreKeyDowngrades: a commit of a store key drops the entry's store records, so
// an unprojected read misses, and keeps the rest, so a projected read still hits.
// Against: a store key treated as a no-op.
func TestDocCacheStoreKeyDowngrades(t *testing.T) {
	cache := newDocCache(docCacheTestBudget)
	key := testDocKey(t, "user-1")
	fillNow(t, cache, testCachedDocument(key, 1, []storeRecord{{id: 5, present: true, count: 3}}))
	if _, hit, _ := cache.lookup(key, []uint16{5}); !hit {
		t.Fatal("a full entry did not answer an unprojected read")
	}
	commit := []storage.CommitKey{commitKeyOf(t, key, true)}
	cache.BeginCommit(commit)
	cache.EndCommit(commit)
	if _, hit, _ := cache.lookup(key, []uint16{5}); hit {
		t.Fatal("an unprojected read hit after a store commit; it would print the store's count before the commit")
	}
	if _, hit, _ := cache.lookup(key, nil); !hit {
		t.Fatal("a projected read missed after a store commit, which cannot change the scalars")
	}
	if got := cache.stats(); got.downgrades != 1 || got.invalidations != 0 {
		t.Errorf("downgrades = %d, invalidations = %d, want 1 and 0", got.downgrades, got.invalidations)
	}
}

// TestDocCacheStoreKeyKeepsScalars: the projected hit after a store commit is the scalars that
// were filled.
// Against: a store key treated as a removal (every test still passes, the hits are lost).
func TestDocCacheStoreKeyKeepsScalars(t *testing.T) {
	cache := newDocCache(docCacheTestBudget)
	key := testDocKey(t, "user-1")
	fillNow(t, cache, testCachedDocument(key, 41, []storeRecord{{id: 5, present: true, count: 3}}))
	commit := []storage.CommitKey{commitKeyOf(t, key, true)}
	cache.BeginCommit(commit)
	cache.EndCommit(commit)
	view, hit, _ := cache.lookup(key, nil)
	if !hit {
		t.Fatal("a projected read missed after a store commit; a store key must downgrade, not remove")
	}
	if got := cachedVersion(t, view); got != 41 {
		t.Errorf("scalar 2 after the downgrade = %d, want 41", got)
	}
	if !bytes.Equal(view.header(), testCachedDocument(key, 41, nil).header) {
		t.Errorf("the header changed on a downgrade: %x", view.header())
	}
}

// TestDocCacheFillRefusedAcrossADrop: a drop empties every shard and refuses, on every shard,
// a fill whose token predates the drop's end.
// Against: EndDrop without the seq bump; a drop that empties without raising inflight.
func TestDocCacheFillRefusedAcrossADrop(t *testing.T) {
	cache := newDocCache(docCacheTestBudget)
	keys := make([][]byte, 0, 4*docCacheShards)
	shards := map[int]bool{}
	for i := 0; len(shards) < docCacheShards; i++ {
		key := testDocKey(t, fmt.Sprintf("user-%d", i))
		keys = append(keys, key)
		shards[cache.shardIndex(commitKeyOf(t, key, false).Hash)] = true
	}
	tokens := make([]uint64, len(keys))
	for i, key := range keys {
		_, _, tokens[i] = cache.lookup(key, nil)
	}
	fillNow(t, cache, testCachedDocument(testDocKey(t, "filled"), 1, nil))
	cache.BeginDrop()
	if _, hit, _ := cache.lookup(testDocKey(t, "filled"), nil); hit {
		t.Fatal("an entry survived BeginDrop")
	}
	_, _, during := cache.lookup(keys[0], nil)
	if cache.fill(during, testCachedDocument(keys[0], 1, nil)) {
		t.Fatal("a fill was accepted while a drop was in flight")
	}
	cache.EndDrop()
	for i, key := range keys {
		if cache.fill(tokens[i], testCachedDocument(key, 1, nil)) {
			t.Fatalf("a fill under a token taken before the drop was accepted after it (shard %d)", cache.shardIndex(commitKeyOf(t, key, false).Hash))
		}
	}
}

// TestDocCacheUnprojectedNeedsEveryStoreField: an entry answers an unprojected read only when
// it captured every store field of the admitted table.
// Against: skipping the captured-set check (an alter that adds a store field hides it).
func TestDocCacheUnprojectedNeedsEveryStoreField(t *testing.T) {
	cache := newDocCache(docCacheTestBudget)
	key := testDocKey(t, "user-1")
	fillNow(t, cache, testCachedDocument(key, 1, []storeRecord{{id: 3, present: true, count: 2}}))
	if _, hit, _ := cache.lookup(key, []uint16{3, 5}); hit {
		t.Fatal("an entry capturing store {3} answered a read whose table has stores {3, 5}")
	}
	if _, hit, _ := cache.lookup(key, []uint16{3}); !hit {
		t.Fatal("an entry capturing store {3} missed a read whose table has store {3}")
	}
	if _, hit, _ := cache.lookup(key, nil); !hit {
		t.Fatal("a full entry missed a projected read")
	}
	projected := testDocKey(t, "user-2")
	fillNow(t, cache, testCachedDocument(projected, 1, nil))
	if _, hit, _ := cache.lookup(projected, []uint16{3}); hit {
		t.Fatal("an entry that captured no store answered an unprojected read")
	}
	if _, hit, _ := cache.lookup(projected, []uint16{}); !hit {
		t.Fatal("an unprojected read of a table with no store field needs no store record, and missed")
	}
}

// TestDocCacheKeepsAbsentApartFromEmpty: a store field never written and one popped to empty
// come back as what they were: absent, and present with count 0.
// Against: storing an absent store field as count 0, which prints "(0 elements)" for a store
// that never held one.
func TestDocCacheKeepsAbsentApartFromEmpty(t *testing.T) {
	cache := newDocCache(docCacheTestBudget)
	key := testDocKey(t, "user-1")
	records := []storeRecord{{id: 4, present: false}, {id: 5, present: true, count: 0}, {id: 6, present: true, count: 1 << 40}}
	fillNow(t, cache, testCachedDocument(key, 1, records))
	view, hit, _ := cache.lookup(key, []uint16{4, 5, 6})
	if !hit {
		t.Fatal("the full entry missed")
	}
	for _, want := range records {
		count, present, captured := view.storeState(want.id)
		if !captured || present != want.present || count != want.count {
			t.Errorf("store %d = count %d present %v captured %v, want count %d present %v", want.id, count, present, captured, want.count, want.present)
		}
	}
	if _, _, captured := view.storeState(7); captured {
		t.Error("store 7 was never captured and reads as captured")
	}
}

// TestDocCacheHashCollisionIsAMiss: two documents whose hashes meet never answer for each other.
// Against: skipping the full-key compare on a hit.
func TestDocCacheHashCollisionIsAMiss(t *testing.T) {
	cache := newDocCache(docCacheTestBudget)
	cache.hash = func([]byte) (uint64, bool) { return 42, true }
	a, b := testDocKey(t, "user-a"), testDocKey(t, "user-b")
	fillNow(t, cache, testCachedDocument(a, 1, nil))
	if _, hit, _ := cache.lookup(b, nil); hit {
		t.Fatal("document b was answered with document a's entry: their hashes collide and the keys differ")
	}
	view, hit, _ := cache.lookup(a, nil)
	if !hit || !bytes.Equal(view.key(), a) {
		t.Fatal("document a stopped hitting after a colliding lookup")
	}
}

// TestDocCacheBudgetRespected: charged bytes never pass the budget, over a keyspace far larger.
// Against: a fill that does not charge, or eviction that does not run.
func TestDocCacheBudgetRespected(t *testing.T) {
	cache := newDocCache(docCacheTestBudget)
	doc := testCachedDocument(testDocKey(t, "user-00000000"), 1, nil)
	doc.fields = append(doc.fields, scannedField{id: 4, stored: append([]byte{0x05}, bytes.Repeat([]byte{0xAB}, 2000)...)})
	charge := int64(len(encodeCachedDocument(doc))) + docCacheEntryOverhead
	keyspace := 10 * docCacheTestBudget / charge
	for i := int64(0); i < keyspace; i++ {
		doc.key = testDocKey(t, fmt.Sprintf("user-%08d", i)) // one width, so one charge
		fillNow(t, cache, doc)
		if got := cache.stats(); got.bytes > docCacheTestBudget || got.bytes <= 0 {
			t.Fatalf("after %d fills %d bytes are charged against a budget of %d", i+1, got.bytes, docCacheTestBudget)
		}
	}
	got := cache.stats()
	if got.evictions == 0 || got.entries == 0 {
		t.Fatalf("a keyspace ten times the budget evicted %d entries and keeps %d", got.evictions, got.entries)
	}
	if got.bytes != got.entries*charge {
		t.Errorf("%d bytes are charged for %d entries of %d", got.bytes, got.entries, charge)
	}
}

// TestDocCacheOversizeEntrySkipped: an entry over 32 KiB is not cached; one of exactly 32 KiB is.
// Against: a missing or off-by-one entry cap.
func TestDocCacheOversizeEntrySkipped(t *testing.T) {
	cache := newDocCache(docCacheTestBudget)
	sized := func(key []byte, size int) cachedDocument {
		doc := testCachedDocument(key, 1, nil)
		doc.fields = append(doc.fields, scannedField{id: 4})
		// The value's length prefix grows with the value, so converge on the size.
		pad := 0
		for range 4 {
			doc.fields[2].stored = append([]byte{0x05}, bytes.Repeat([]byte{0xCD}, pad)...)
			diff := size - len(encodeCachedDocument(doc))
			if diff == 0 {
				return doc
			}
			pad += diff
		}
		t.Fatalf("could not build an entry of %d bytes", size)
		return cachedDocument{}
	}
	atCap, overCap := testDocKey(t, "at-cap"), testDocKey(t, "over-cap")
	_, _, token := cache.lookup(atCap, nil)
	if !cache.fill(token, sized(atCap, docCacheEntryCap)) {
		t.Error("an entry of exactly 32 KiB was not cached")
	}
	_, _, token = cache.lookup(overCap, nil)
	if cache.fill(token, sized(overCap, docCacheEntryCap+1)) {
		t.Error("an entry of 32 KiB plus one byte was cached")
	}
	if _, hit, _ := cache.lookup(overCap, nil); hit {
		t.Error("the oversize entry hits")
	}
}

// TestDocCacheHitCopiesNothingOut: a downgrade leaves a view taken before it readable and
// unchanged; the buffer is never written after a fill.
// Against: a downgrade that rewrites the buffer while a reader builds from it.
func TestDocCacheHitCopiesNothingOut(t *testing.T) {
	cache := newDocCache(docCacheTestBudget)
	key := testDocKey(t, "user-1")
	fillNow(t, cache, testCachedDocument(key, 7, []storeRecord{{id: 5, present: true, count: 3}}))
	before, _, _ := cache.lookup(key, []uint16{5})
	snapshot := slices.Clone(before.buf)
	commit := []storage.CommitKey{commitKeyOf(t, key, true)}
	cache.BeginCommit(commit)
	cache.EndCommit(commit)
	if !bytes.Equal(before.buf, snapshot) {
		t.Fatal("a downgrade changed the bytes of a view taken before it")
	}
	if count, present, captured := before.storeState(5); !captured || !present || count != 3 {
		t.Errorf("the earlier view's store record reads %d %v %v", count, present, captured)
	}
}

// cacheModelDoc is the model's state of one document: its scalar version (0: absent), and its
// store's count with whether the store was ever written.
type cacheModelDoc struct {
	version      int32
	storeCount   uint64
	storeWritten bool
}

// cacheModelStore is a KV that keeps the contract the cache relies on: a commit is bracketed by
// BeginCommit and EndCommit and becomes visible between them, all at once; a read sees one
// instant. A failed commit is bracketed and changes nothing; a drop removes every document.
// Versions only grow, also across a drop, so "never backwards" is checkable throughout.
type cacheModelStore struct {
	mu       sync.Mutex
	docs     []cacheModelDoc
	versions []int32 // the last version handed out per document; a drop does not reset it
	cache    *docCache
	keys     [][]byte
	acked    []atomic.Int64 // the version last acknowledged per document
}

func (m *cacheModelStore) read(doc int) cacheModelDoc {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.docs[doc]
}

func (m *cacheModelStore) commit(t *testing.T, doc int, isStore, fails bool) {
	keys := []storage.CommitKey{commitKeyOf(t, m.keys[doc], isStore)}
	m.cache.BeginCommit(keys)
	defer m.cache.EndCommit(keys)
	if fails {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	state := &m.docs[doc]
	if isStore {
		if state.version != 0 {
			state.storeCount++
			state.storeWritten = true
		}
		return
	}
	if state.version == 0 {
		// A document written again after a drop starts with its stores never written.
		state.storeCount, state.storeWritten = 0, false
	}
	m.versions[doc]++
	state.version = m.versions[doc]
	// Acknowledged while the bracket is still open, the commit visible: a read that starts
	// now must see it, which tests the window between visibility and EndCommit.
	m.acked[doc].Store(int64(state.version))
}

func (m *cacheModelStore) drop() {
	m.cache.BeginDrop()
	defer m.cache.EndDrop()
	m.mu.Lock()
	defer m.mu.Unlock()
	for i := range m.docs {
		m.docs[i] = cacheModelDoc{}
	}
}

// cachedOf is the entry a walk of state builds; an unprojected walk captures store 5.
func (m *cacheModelStore) cachedOf(doc int, state cacheModelDoc, unprojected bool) cachedDocument {
	var records []storeRecord
	if unprojected {
		records = []storeRecord{{id: 5, present: state.storeWritten, count: state.storeCount}}
	}
	return testCachedDocument(m.keys[doc], state.version, records)
}

// TestDocCacheAgainstModel: seeded random interleavings of reads, fills, document and store
// commits, failed commits and drops from several goroutines. Every answer is checked against
// the model: a read never trails a commit acknowledged before it began, never goes backwards
// for its reader, and once every writer has stopped every entry equals the store.
func TestDocCacheAgainstModel(t *testing.T) {
	const docs, writers, readers, rounds = 24, 3, 6, 6000
	cache := newDocCache(docCacheTestBudget)
	model := &cacheModelStore{docs: make([]cacheModelDoc, docs), versions: make([]int32, docs), cache: cache, keys: make([][]byte, docs), acked: make([]atomic.Int64, docs)}
	for i := range model.keys {
		model.keys[i] = testDocKey(t, fmt.Sprintf("doc-%d", i))
	}
	var hits atomic.Int64
	var wg sync.WaitGroup
	for writer := range writers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			random := rand.New(rand.NewPCG(uint64(writer), 0x5eed))
			for range rounds {
				doc := random.IntN(docs)
				switch roll := random.IntN(100); {
				case roll < 50:
					model.commit(t, doc, false, false)
				case roll < 85:
					model.commit(t, doc, true, false)
				case roll < 99:
					model.commit(t, doc, random.IntN(2) == 0, true)
				default:
					model.drop()
				}
			}
		}()
	}
	for reader := range readers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			random := rand.New(rand.NewPCG(uint64(reader), 0xfeed))
			seen := make([]int32, docs)
			for range rounds * 2 {
				doc := random.IntN(docs)
				unprojected := random.IntN(2) == 0
				var need []uint16
				if unprojected {
					need = []uint16{5}
				}
				floor := int32(model.acked[doc].Load())
				view, hit, token := cache.lookup(model.keys[doc], need)
				var version int32
				if hit {
					hits.Add(1)
					version = cachedVersion(t, view)
				} else {
					state := model.read(doc)
					version = state.version
					if state.version != 0 {
						cache.fill(token, model.cachedOf(doc, state, unprojected))
					}
				}
				// An absent document is never cached; a version read is never older than one
				// acknowledged before the read began, or than one this reader saw.
				if version != 0 && version < max(floor, seen[doc]) {
					t.Errorf("doc %d: read version %d after version %d was acknowledged and this reader saw %d", doc, version, floor, seen[doc])
				}
				seen[doc] = max(seen[doc], version)
			}
		}()
	}
	wg.Wait()
	if hits.Load() == 0 {
		t.Fatal("no read was ever a hit, so the run proves nothing")
	}
	for doc := range docs {
		state := model.read(doc)
		if view, hit, _ := cache.lookup(model.keys[doc], nil); hit && cachedVersion(t, view) != state.version {
			t.Errorf("at rest doc %d's entry holds version %d, the store %d", doc, cachedVersion(t, view), state.version)
		}
		if view, hit, _ := cache.lookup(model.keys[doc], []uint16{5}); hit {
			count, present, _ := view.storeState(5)
			if count != state.storeCount || present != state.storeWritten {
				t.Errorf("at rest doc %d's store record is %d/%v, the store %d/%v", doc, count, present, state.storeCount, state.storeWritten)
			}
		}
	}
	t.Logf("hits %d, %+v", hits.Load(), cache.stats())
}

// BenchmarkDocCacheObserverCost is what the commit bracket adds to a three-key document write:
// "off" commits with no observer (the default), "on" with a cache attached and empty, "on with
// an entry" with the document cached, so its BeginCommit removes it.
func BenchmarkDocCacheObserverCost(b *testing.B) {
	header := testDocKey(b, "user-1")
	keys := [][]byte{header, store.FieldKey(header, 2), store.FieldKey(header, 3)}
	payload := make([]byte, 64)
	for _, mode := range []string{"off", "on", "on with an entry"} {
		b.Run(mode, func(b *testing.B) {
			kv, err := storage.OpenBadgerKV(b.TempDir(), storage.BadgerTuning{MemTableMB: 32}, nil)
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() {
				if err := kv.Close(); err != nil {
					b.Errorf("closing the store: %v", err)
				}
			})
			var cache *docCache
			if mode != "off" {
				cache = newDocCache(64 << 20)
				kv.SetCommitObserver(cache)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for b.Loop() {
				if mode == "on with an entry" {
					_, _, token := cache.lookup(header, nil)
					cache.fill(token, testCachedDocument(header, 1, nil))
				}
				batch := kv.NewBatch()
				for _, key := range keys {
					if err := batch.Set(key, payload); err != nil {
						b.Fatal(err)
					}
				}
				if err := batch.Commit(false); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkDocCacheBracket is the bracket alone, without Badger: three identity hashes (one
// kept, the repeats left out as the batch does), one BeginCommit and one EndCommit.
func BenchmarkDocCacheBracket(b *testing.B) {
	cache := newDocCache(64 << 20)
	header := testDocKey(b, "user-1")
	keys := [][]byte{header, store.FieldKey(header, 2), store.FieldKey(header, 3)}
	identities := make([]storage.CommitKey, 0, 1)
	b.ReportAllocs()
	for b.Loop() {
		identities = identities[:0]
		for _, key := range keys {
			identity, _ := storage.DocumentIdentity(key)
			if n := len(identities); n == 0 || identities[n-1] != identity {
				identities = append(identities, identity)
			}
		}
		cache.BeginCommit(identities)
		cache.EndCommit(identities)
	}
}

// BenchmarkDocCacheEntryCost measures what one cached document costs the heap over 10^5
// entries of a typical shape (a 9 byte header, three scalars, two store records), against the
// charged bytes, which is the buffer plus docCacheEntryOverhead. The overhead constant is
// set from the heap-B/entry figure less buffer-B/entry (read-cache build doc, S5).
func BenchmarkDocCacheEntryCost(b *testing.B) {
	const entries = 100_000
	var heapPerEntry, bufferPerEntry float64
	for b.Loop() {
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		// A budget no fill reaches: the cost under measure is the entries, not the eviction.
		cache := newDocCache(1 << 40)
		var buffers int64
		for i := range entries {
			key := testDocKey(b, fmt.Sprintf("user-%08d", i))
			doc := cachedDocument{
				key:      key,
				header:   []byte{0x02, 4, 0, 0, 0, 'd', 'o', 'c', 0},
				fields:   []scannedField{{id: 2, stored: int32Stored(int32(i))}, {id: 3, stored: int32Stored(7)}, {id: 4, stored: stringStored("Ada Lovelace")}},
				stores:   []storeRecord{{id: 5, present: true, count: 3}, {id: 6}},
				captured: true,
			}
			_, _, token := cache.lookup(key, nil)
			if !cache.fill(token, doc) {
				b.Fatal("a fill with no commit in flight was refused")
			}
			buffers += int64(len(encodeCachedDocument(doc)))
		}
		runtime.GC()
		runtime.ReadMemStats(&after)
		heapPerEntry = float64(int64(after.HeapAlloc)-int64(before.HeapAlloc)) / entries
		bufferPerEntry = float64(buffers) / entries
		runtime.KeepAlive(cache)
	}
	b.ReportMetric(heapPerEntry, "heap-B/entry")
	b.ReportMetric(bufferPerEntry, "buffer-B/entry")
	b.ReportMetric(heapPerEntry-bufferPerEntry, "overhead-B/entry")
}
