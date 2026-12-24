package wire

import (
	"bytes"
	"strings"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/storage/kvfault"
	"github.com/hoarddb/hoarddb-server/store"
)

// loadFixtureTable declares scalar 2 "V" (int), 3 "Blob" (string) and 4 "Tail" (int).
var loadFixtureTable = machine.FieldTable{NextFieldID: 5, Entries: []machine.FieldEntry{
	{ID: 2, Type: "int", Name: "V"}, {ID: 3, Type: "string", Name: "Blob"}, {ID: 4, Type: "int", Name: "Tail"},
}}

// loadFixtureRequest reads document "doc" of the bucket the fixtures write.
func loadFixtureRequest(t *testing.T, fields ...uint16) (ReadRequest, ReadVerdict) {
	t.Helper()
	encID, err := store.EncodeComponent("doc")
	if err != nil {
		t.Fatal(err)
	}
	req := ReadRequest{Slot: 5, DBID: 7, BucketID: 9, EncID: encID}
	if len(fields) > 0 {
		req.Fields = fields
	}
	return req, ReadVerdict{Table: loadFixtureTable}
}

// stringStored is a stored string scalar: the BSON type byte, the length and the text.
func stringStored(text string) []byte {
	stored := []byte{0x02, byte(len(text) + 1), byte((len(text) + 1) >> 8), byte((len(text) + 1) >> 16), byte((len(text) + 1) >> 24)}
	return append(append(stored, text...), 0x00)
}

// writeLoadDocument commits document "doc" with the given scalars in one batch through kv.
func writeLoadDocument(t *testing.T, kv storage.KV, scalars map[uint16][]byte) {
	t.Helper()
	req, _ := loadFixtureRequest(t)
	headerKey := store.DocumentPrefix(req.Slot, req.DBID, req.BucketID, req.EncID)
	batch := kv.NewBatch()
	defer batch.Discard()
	if err := batch.Set(headerKey, []byte{0x02, 4, 0, 0, 0, 'd', 'o', 'c', 0}); err != nil {
		t.Fatal(err)
	}
	for id, stored := range scalars {
		if err := batch.Set(store.FieldKey(headerKey, id), stored); err != nil {
			t.Fatal(err)
		}
	}
	if err := batch.Commit(false); err != nil {
		t.Fatal(err)
	}
}

// loadedInt is the int32 field name of a loaded body.
func loadedInt(t *testing.T, doc Document, name string) int32 {
	t.Helper()
	value, err := bson.Raw(doc.Body).LookupErr(name)
	if err != nil {
		t.Fatalf("the body %x has no %s: %v", doc.Body, name, err)
	}
	return value.Int32()
}

// openObservedBadger is a Badger in a temporary directory with cache as its commit observer.
func openObservedBadger(t *testing.T, cache *docCache) *storage.BadgerKV {
	t.Helper()
	kv, err := storage.OpenBadgerKV(t.TempDir(), storage.BadgerTuning{MemTableMB: 32}, nil)
	if err != nil {
		t.Fatalf("OpenBadgerKV: %v", err)
	}
	t.Cleanup(func() {
		if err := kv.Close(); err != nil {
			t.Errorf("closing Badger: %v", err)
		}
	})
	kv.SetCommitObserver(cache)
	return kv
}

// snapshotHook is a KV whose NewSnapshot runs afterOpen once, between opening the snapshot and
// returning it: a commit that lands in exactly the window the token must cover.
type snapshotHook struct {
	storage.KV
	once      sync.Once
	afterOpen func()
}

func (h *snapshotHook) NewSnapshot() storage.KVSnapshot {
	snapshot := h.KV.NewSnapshot()
	h.once.Do(h.afterOpen)
	return snapshot
}

// TestLoadTakesTheTokenBeforeTheSnapshot: a commit that lands after a read opened its snapshot
// and before it filled must keep the stale version out of the cache. The token is taken before
// the snapshot opens, so the commit moves the shard's seq and the fill is refused; a token taken
// after the snapshot would be current and the old version would be cached with nothing to
// remove it.
func TestLoadTakesTheTokenBeforeTheSnapshot(t *testing.T) {
	cache := newDocCache(docCacheTestBudget)
	badger := openObservedBadger(t, cache)
	writeLoadDocument(t, badger, map[uint16][]byte{2: int32Stored(1)})
	hooked := &snapshotHook{KV: badger, afterOpen: func() {
		writeLoadDocument(t, badger, map[uint16][]byte{2: int32Stored(2)})
	}}
	reader := &Reader{cfg: ReaderConfig{KV: hooked, DocCache: cache}}
	req, admitted := loadFixtureRequest(t)

	first, found, err := reader.load(req, admitted, nil)
	if err != nil || !found {
		t.Fatalf("the first load answered found=%v err=%v", found, err)
	}
	if got := loadedInt(t, first, "V"); got != 1 {
		t.Fatalf("the first load read V=%d, want the version its snapshot held, 1", got)
	}
	second, found, err := reader.load(req, admitted, nil)
	if err != nil || !found {
		t.Fatalf("the second load answered found=%v err=%v", found, err)
	}
	if got := loadedInt(t, second, "V"); got != 2 {
		t.Fatalf("the second load read V=%d, want 2: the first load cached the version from before the commit", got)
	}
}

// TestHitReturnsNoCachedBytes: a caller may overwrite everything a Document carries; the next
// hit is unchanged, because nothing in a Document aliases the cache's buffer.
func TestHitReturnsNoCachedBytes(t *testing.T) {
	cache := newDocCache(docCacheTestBudget)
	badger := openObservedBadger(t, cache)
	writeLoadDocument(t, badger, map[uint16][]byte{2: int32Stored(41), 3: stringStored("blob")})
	reader := &Reader{cfg: ReaderConfig{KV: badger, DocCache: cache}}
	req, admitted := loadFixtureRequest(t)

	if _, found, err := reader.load(req, admitted, nil); err != nil || !found {
		t.Fatalf("the filling load answered found=%v err=%v", found, err)
	}
	hit, found, err := reader.load(req, admitted, nil)
	if err != nil || !found {
		t.Fatalf("the hit answered found=%v err=%v", found, err)
	}
	wantBody, wantEncID := bytes.Clone(hit.Body), bytes.Clone(hit.EncID)
	for i := range hit.Body {
		hit.Body[i] = 0xFF
	}
	for i := range hit.EncID {
		hit.EncID[i] = 0xFF
	}
	again, found, err := reader.load(req, admitted, nil)
	if err != nil || !found {
		t.Fatalf("the load after the overwrite answered found=%v err=%v", found, err)
	}
	if !bytes.Equal(again.Body, wantBody) || !bytes.Equal(again.EncID, wantEncID) {
		t.Fatalf("a later hit changed after the caller overwrote an earlier reply:\nbody %x want %x\nid %x want %x", again.Body, wantBody, again.EncID, wantEncID)
	}
	if hits := cache.stats().hits; hits != 2 {
		t.Fatalf("%d hits, want 2: the loads after the first were not served from the cache", hits)
	}
}

// TestProjectedMissOfOversizeDocumentWalksAsToday: filling needs every scalar, but a projected
// read never pays for that with its answer. A value the projection does not return that is
// unreadable does not fail the read, and a document past the entry cap is read as today: the
// reply equals the cache-off reply, nothing is filled, and the values after the cap are not
// fetched at all.
func TestProjectedMissOfOversizeDocumentWalksAsToday(t *testing.T) {
	oversize := stringStored(strings.Repeat("x", docCacheEntryCap+8<<10))
	cases := []struct {
		name        string
		scalars     map[uint16][]byte
		failRead    uint16 // a scalar whose next read fails
		unreadAfter bool   // the failing key must still be armed after the read: it was never fetched
		wantEntries int64
	}{
		{name: "an unreadable value the projection skips", scalars: map[uint16][]byte{2: int32Stored(7), 3: stringStored("small"), 4: int32Stored(9)}, failRead: 3, wantEntries: 0},
		{name: "a document over the cap", scalars: map[uint16][]byte{2: int32Stored(7), 3: oversize, 4: int32Stored(9)}, wantEntries: 0},
		{name: "values after the cap are not fetched", scalars: map[uint16][]byte{2: int32Stored(7), 3: oversize, 4: int32Stored(9)}, failRead: 4, unreadAfter: true, wantEntries: 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			faulty := kvfault.New()
			writeLoadDocument(t, faulty, c.scalars)
			req, admitted := loadFixtureRequest(t, 2)
			headerKey := store.DocumentPrefix(req.Slot, req.DBID, req.BucketID, req.EncID)
			plain := &Reader{cfg: ReaderConfig{KV: faulty}}
			want, found, err := plain.load(req, admitted, nil)
			if err != nil || !found {
				t.Fatalf("the cache-off read answered found=%v err=%v", found, err)
			}
			cache := newDocCache(docCacheTestBudget)
			cached := &Reader{cfg: ReaderConfig{KV: faulty, DocCache: cache}}
			failKey := store.FieldKey(headerKey, c.failRead)
			if c.failRead != 0 {
				faulty.FailNextReadOf(failKey)
			}
			got, found, err := cached.load(req, admitted, nil)
			if err != nil || !found {
				t.Fatalf("the cached read answered found=%v err=%v: collecting for the cache failed a read the cache-off path answers", found, err)
			}
			if !bytes.Equal(got.Body, want.Body) {
				t.Fatalf("the cached reply %x differs from the cache-off reply %x", got.Body, want.Body)
			}
			if entries := cache.stats().entries; entries != c.wantEntries {
				t.Fatalf("%d entries, want %d", entries, c.wantEntries)
			}
			if c.unreadAfter {
				snapshot := faulty.NewSnapshot()
				defer snapshot.Discard()
				if _, err := snapshot.Get(failKey); err == nil {
					t.Fatal("the value after the cap was read by the walk: collection did not stop at the cap")
				}
			}
		})
	}
}
