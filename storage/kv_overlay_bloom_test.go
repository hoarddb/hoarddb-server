package storage_test

import (
	"bytes"
	"testing"

	"github.com/hoarddb/hoarddb-server/storage"
)

// overlayDocument is every key and value a document read through the overlay yields.
func overlayDocument(t *testing.T, view storage.KVOverlay, doc []byte) []bloomPair {
	t.Helper()
	it := view.NewIterator(storage.DocumentIterOptions(doc))
	defer it.Close()
	var pairs []bloomPair
	for it.Seek(doc); it.Valid(); it.Next() {
		value, err := it.Value()
		if err != nil {
			t.Fatalf("reading the value of %x: %v", it.Key(), err)
		}
		pairs = append(pairs, bloomPair{key: bytes.Clone(it.Key()), value: value})
	}
	if err := it.Err(); err != nil {
		t.Fatalf("walking document %x: %v", doc, err)
	}
	return pairs
}

func requireOverlayDocument(t *testing.T, what string, got, want []bloomPair) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("%s: the overlay yields %d keys, want %d: %v", what, len(got), len(want), got)
	}
	for i := range want {
		if !bytes.Equal(got[i].key, want[i].key) || !bytes.Equal(got[i].value, want[i].value) {
			t.Fatalf("%s: key %d is %x=%q, want %x=%q", what, i, got[i].key, got[i].value, want[i].key, want[i].value)
		}
	}
}

// TestAFilteredDocumentReadOfAnOverlaySeesItsWrites: the overlay predates the prefix bloom, and
// the same-document group commit reads a pending document through it with the document read's
// bloom-filtered iterator. A table whose filter does not hold the document is left out of that
// read, but the overlay's own writes are not in any table: they must be yielded whatever the
// filter says, and an overlay delete must hide a key a table still holds.
// Against: Txn.NewIterator leaving the pending-writes iterator out when BloomPrefix is set.
func TestAFilteredDocumentReadOfAnOverlaySeesItsWrites(t *testing.T) {
	store := openBloomStore(t, storage.OpenBadgerKVNoCompaction)
	id := func(letter byte) []byte { return []byte{storage.TagString, letter, 0x00, 0x00} }
	document := func(letter byte) []byte { return storage.Key(3, 7, 9, storage.NSDocuments, id(letter)) }
	held, fresh := document('a'), document('m')
	// One table, holding documents a and z: its key range covers m and its filter does not hold
	// it, so a filtered read of m leaves it out.
	store.apply([]bloomPair{{held, []byte("a-header")}, {fieldKeyOf(held, 2), []byte("a-field")}, {document('z'), []byte("z-header")}})
	store.flush()
	if tables := store.kv.TableCount(); tables != 1 {
		t.Fatalf("the store holds %d tables, want 1", tables)
	}

	view := store.kv.NewOverlay()
	defer view.Discard()
	for _, write := range []bloomPair{
		{fresh, []byte("m-header")}, {fieldKeyOf(fresh, 2), []byte("m-field")}, {fieldKeyOf(held, 3), []byte("a-new")},
	} {
		if err := view.Set(write.key, write.value); err != nil {
			t.Fatalf("laying %x over the view: %v", write.key, err)
		}
	}
	if err := view.Delete(fieldKeyOf(held, 2)); err != nil {
		t.Fatalf("laying a delete over the view: %v", err)
	}

	before := store.kv.PrefixBloomStats().Document.Skipped
	requireOverlayDocument(t, "document m, which no table holds", overlayDocument(t, view, fresh),
		[]bloomPair{{fresh, []byte("m-header")}, {fieldKeyOf(fresh, 2), []byte("m-field")}})
	if skipped := store.kv.PrefixBloomStats().Document.Skipped - before; skipped == 0 {
		t.Fatal("SCENARIO NOT REACHED: the filtered read of document m left no table out")
	}
	requireOverlayDocument(t, "document a, with a field laid over and one deleted", overlayDocument(t, view, held),
		[]bloomPair{{held, []byte("a-header")}, {fieldKeyOf(held, 3), []byte("a-new")}})
}
