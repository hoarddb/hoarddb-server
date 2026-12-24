package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// storeSetFixture is a StoreSet over two real stores in which database 7 is the memory database.
func storeSetFixture(t *testing.T) (set *StoreSet, durable *storage.BadgerKV, volatile *storage.MemoryKV) {
	t.Helper()
	var err error
	durable, err = storage.OpenBadgerKV(t.TempDir(), storage.BadgerTuning{MemTableMB: 32}, nil)
	if err != nil {
		t.Fatalf("opening the durable store: %v", err)
	}
	volatile, err = storage.OpenMemoryKV(storage.BadgerTuning{MemTableMB: 32}, 0)
	if err != nil {
		t.Fatalf("opening the volatile store: %v", err)
	}
	set = NewStoreSet(durable, volatile)
	set.Bind(func(db uint64) bool { return db == 7 }, func() bool { return true })
	t.Cleanup(func() {
		if err := set.Close(); err != nil {
			t.Errorf("closing the store set: %v", err)
		}
	})
	return set, durable, volatile
}

func memoryDocumentKey(db, bucket uint64, id string) []byte {
	return storage.Key(3, db, bucket, storage.NSDocuments, []byte(id))
}

func TestStoreForRoutesByDatabaseAndBucket(t *testing.T) {
	set, durable, volatile := storeSetFixture(t)
	if got := set.storeFor(7, 42); got != storage.KV(volatile) {
		t.Fatal("a user bucket of the memory database must route to the volatile store")
	}
	if got := set.storeFor(7, machine.SystemBucketID); got != storage.KV(durable) {
		t.Fatal("the _buckets bucket of a memory database must stay durable")
	}
	if got := set.storeFor(8, 42); got != storage.KV(durable) {
		t.Fatal("a disk database must route to the durable store")
	}
	cases := []struct {
		name string
		key  []byte
		want storage.KV
	}{
		{"memory document", memoryDocumentKey(7, 42, "x"), volatile},
		{"memory declaration", storage.Key(3, 7, machine.SystemBucketID, storage.NSDocuments), durable},
		{"memory pair record", LocalPairRecordKey(3, 7), volatile},
		{"disk pair record", LocalPairRecordKey(3, 8), durable},
		{"reclaim record", storage.NodeKey(storage.NSReclaim, []byte{1}), durable},
	}
	for _, c := range cases {
		if got := set.keyStore(c.key); got != c.want {
			t.Errorf("%s routed to the wrong store", c.name)
		}
	}
}

func TestBucketsBucketIDEqualsTheSystemBucketID(t *testing.T) {
	if store.BucketsBucketID != machine.SystemBucketID {
		t.Fatalf("store.BucketsBucketID = %#x, machine.SystemBucketID = %#x: the router compares with the second", store.BucketsBucketID, machine.SystemBucketID)
	}
}

func expiryKeyOf(db uint64) []byte {
	var rest [18]byte
	binary.BigEndian.PutUint64(rest[0:8], 1000) // at
	binary.BigEndian.PutUint16(rest[8:10], 3)   // slot
	binary.BigEndian.PutUint64(rest[10:18], db)
	return storage.NodeKey(storage.NSExpiry, rest[:])
}

func TestNodeKeyDatabaseReadsTheNamespacesThatEmbedADatabase(t *testing.T) {
	if db, ok := nodeKeyDatabase(LocalPairRecordKey(3, 7)); !ok || db != 7 {
		t.Fatalf("seed-state key: db = %d, ok = %v, want 7", db, ok)
	}
	if db, ok := nodeKeyDatabase(expiryKeyOf(9)); !ok || db != 9 {
		t.Fatalf("expiry key: db = %d, ok = %v, want 9", db, ok)
	}
	// A reclaim record embeds a scope after its kind byte, but it is a control record that stays durable.
	reclaim := storage.NodeKey(storage.NSReclaim, []byte{1}, storage.Scope(3, 7, 42))
	if db, ok := nodeKeyDatabase(reclaim); ok {
		t.Fatalf("reclaim key read as database %d, want not a database key", db)
	}
	if _, ok := nodeKeyDatabase(storage.NodeKey(storage.NSSeedState, []byte{1})); ok {
		t.Fatal("a truncated seed-state key must not read as a database")
	}
}

func TestStoreSetRoutesTheExpiryKeyByDatabase(t *testing.T) {
	set, durable, volatile := storeSetFixture(t)
	if set.keyStore(expiryKeyOf(7)) != storage.KV(volatile) {
		t.Fatal("an expiry entry of a memory database must live in the volatile store with its document")
	}
	if set.keyStore(expiryKeyOf(8)) != storage.KV(durable) {
		t.Fatal("an expiry entry of a disk database must stay durable")
	}
}

func TestStoreSetFallsThroughWithNoMemoryDatabase(t *testing.T) {
	set, _, _ := storeSetFixture(t)
	if _, routed := set.NewBatch().(*routedBatch); !routed {
		t.Fatal("with a memory database the batch must be a routedBatch")
	}
	set.Bind(func(uint64) bool { return false }, func() bool { return false })
	batch := set.NewBatch()
	defer batch.Discard()
	if _, routed := batch.(*routedBatch); routed {
		t.Fatal("a disk-only node must not allocate a router per write")
	}
}

func putKeys(t *testing.T, set *StoreSet, keys ...[]byte) {
	t.Helper()
	batch := set.NewBatch()
	for _, key := range keys {
		if err := batch.Set(key, []byte("v")); err != nil {
			t.Fatalf("Set: %v", err)
		}
	}
	if err := batch.Commit(true); err != nil {
		t.Fatalf("Commit: %v", err)
	}
}

func TestRoutedBatchCommitsDurableThenVolatile(t *testing.T) {
	set, durable, volatile := storeSetFixture(t)
	doc := memoryDocumentKey(7, 42, "x")
	decl := storage.Key(3, 7, machine.SystemBucketID, storage.NSDocuments, []byte("b"))
	putKeys(t, set, doc, decl)
	if got, err := volatile.NewSnapshot().Get(doc); err != nil || string(got) != "v" {
		t.Fatalf("the document is not in the volatile store: %q, %v", got, err)
	}
	if _, err := durable.NewSnapshot().Get(doc); !errors.Is(err, storage.ErrKeyNotFound) {
		t.Fatalf("the document reached the durable store: %v", err)
	}
	if got, err := durable.NewSnapshot().Get(decl); err != nil || string(got) != "v" {
		t.Fatalf("the declaration is not in the durable store: %q, %v", got, err)
	}
	// Durable first: a durable commit that fails must leave the volatile store untouched.
	failing := set.NewBatch()
	if err := failing.Set(memoryDocumentKey(7, 42, "y"), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := failing.Set(storage.Key(3, 7, machine.SystemBucketID, storage.NSDocuments, []byte("c")), []byte("v")); err != nil {
		t.Fatal(err)
	}
	if err := durable.Close(); err != nil {
		t.Fatal(err)
	}
	if err := failing.Commit(true); err == nil {
		t.Fatal("a commit into a closed durable store must fail")
	}
	if _, err := volatile.NewSnapshot().Get(memoryDocumentKey(7, 42, "y")); !errors.Is(err, storage.ErrKeyNotFound) {
		t.Fatalf("the volatile half was committed after the durable half failed: %v", err)
	}
}

func TestStoreSetIteratorMergesBothStoresInKeyOrder(t *testing.T) {
	set, _, _ := storeSetFixture(t)
	decl := storage.Key(3, 7, machine.SystemBucketID, storage.NSDocuments, []byte("b"))
	docA := memoryDocumentKey(7, 42, "a")
	docB := memoryDocumentKey(7, 43, "b")
	putKeys(t, set, decl, docA, docB, LocalPairRecordKey(3, 7))
	pair := storage.PairPrefix(3, 7)
	snapshot := set.NewSnapshot()
	defer snapshot.Discard()
	it := snapshot.NewIterator(storage.IterOptions{Lower: pair, Upper: storage.PrefixEnd(pair)})
	defer it.Close()
	var got [][]byte
	for it.Seek(nil); it.Valid(); it.Next() {
		got = append(got, append([]byte(nil), it.Key()...))
	}
	if err := it.Err(); err != nil {
		t.Fatal(err)
	}
	want := [][]byte{docA, docB, decl} // buckets 42 and 43 sort before the system bucket id 0xFF..FF
	if len(got) != len(want) {
		t.Fatalf("walked %d keys, want %d (declaration and both documents)", len(got), len(want))
	}
	for i := range want {
		if !bytes.Equal(got[i], want[i]) {
			t.Fatalf("key %d = %x, want %x", i, got[i], want[i])
		}
	}
	reverse := snapshot.NewIterator(storage.IterOptions{Lower: pair, Upper: storage.PrefixEnd(pair), Reverse: true})
	defer reverse.Close()
	reverse.Seek(nil)
	if !reverse.Valid() || !bytes.Equal(reverse.Key(), decl) {
		t.Fatal("a reverse walk must start at the highest key of either store")
	}
}

func TestStoreSetIsAVersionReporter(t *testing.T) {
	set, _, _ := storeSetFixture(t)
	before := set.CommitVersion()
	putKeys(t, set, memoryDocumentKey(7, 42, "x"))
	afterVolatile := set.CommitVersion()
	putKeys(t, set, storage.Key(3, 7, machine.SystemBucketID, storage.NSDocuments, []byte("b")))
	if before >= afterVolatile || afterVolatile >= set.CommitVersion() {
		t.Fatalf("CommitVersion must rise with a commit to either store: %d, %d, %d", before, afterVolatile, set.CommitVersion())
	}
	var _ storage.VersionReporter = set
}
