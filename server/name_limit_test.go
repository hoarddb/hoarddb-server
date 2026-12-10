package server

import (
	"bytes"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/transport"
)

// nameOfBytes returns a name of exactly total bytes that starts with prefix.
func nameOfBytes(prefix string, total int) string {
	return prefix + strings.Repeat("n", total-len(prefix))
}

// TestCreateBucketRefusesANamePairOverTheLimit proves a database or bucket
// name over 255 bytes is refused before anything is written, with a message
// that names the limit and the length without echoing the whole name.
func TestCreateBucketRefusesANamePairOverTheLimit(t *testing.T) {
	for _, tt := range []struct {
		name         string
		database     string
		bucket       string
		wantContains []string
	}{
		{"bucket one byte over", "app", nameOfBytes("post-", 256), []string{"255", "256 bytes", "bucket name"}},
		{"bucket 300 bytes", "app", nameOfBytes("post-", 300), []string{"255", "300 bytes", "bucket name"}},
		{"bucket 64,000 bytes", "app", nameOfBytes("post-", 64000), []string{"255", "64,000 bytes", "bucket name"}},
		{"database one byte over", nameOfBytes("db-", 256), "users", []string{"255", "256 bytes", "database name"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			s := newTestServer(t)
			resp, err := s.CreateBucket(CreateBucketRequest{Database: tt.database, Name: tt.bucket, Type: BucketTypeHash})
			if err != nil {
				t.Fatalf("CreateBucket: %v", err)
			}
			if resp.Success {
				t.Fatal("a create over the name limit was accepted")
			}
			if len(resp.Message) >= 1024 {
				t.Errorf("the refusal is %d bytes; it must stay under 1 KiB however long the names are", len(resp.Message))
			}
			for _, want := range tt.wantContains {
				if !strings.Contains(resp.Message, want) {
					t.Errorf("the refusal does not contain %q: %s", want, resp.Message)
				}
			}
			if _, catalogued, err := s.readCatalogEntry(tt.database, tt.bucket); err != nil || catalogued {
				t.Errorf("a refused create left a catalog entry (%v, %v)", catalogued, err)
			}
		})
	}
}

// TestCreateDatabaseRefusesANameOverTheLimit proves the database create
// itself refuses a name over the limit and accepts one at it.
func TestCreateDatabaseRefusesANameOverTheLimit(t *testing.T) {
	s := newTestServer(t)
	refused, err := s.CreateDatabase(nameOfBytes("db-", maxNameBytes+1))
	if err != nil {
		t.Fatalf("CreateDatabase: %v", err)
	}
	if refused.Success || !strings.Contains(refused.Message, "255") || !strings.Contains(refused.Message, "256 bytes") {
		t.Errorf("a database name of 256 bytes was not refused with the limit named: %+v", refused)
	}
	accepted, err := s.CreateDatabase(nameOfBytes("db-", maxNameBytes))
	if err != nil || !accepted.Success {
		t.Errorf("a database name of 255 bytes was refused: %+v, %v", accepted, err)
	}
}

// TestOverLongNameLeavesNoGhost proves a name too long for a store key is
// refused before the commit: the commit used to fail in the store with a raw
// key dump and leave an empty struct behind.
func TestOverLongNameLeavesNoGhost(t *testing.T) {
	s := newTestServer(t)
	createDatabaseIn(t, s, "app")
	attachedBefore := s.bucketsAttached.Load()
	longBucket := nameOfBytes("post-", 65100)

	resp, err := s.CreateBucket(CreateBucketRequest{Database: "app", Name: longBucket, Type: BucketTypeHash})
	if err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	if resp.Success || !strings.Contains(resp.Message, "255") {
		t.Fatalf("the create was not refused with the limit named: success=%v, message of %d bytes starting %.120q", resp.Success, len(resp.Message), resp.Message)
	}
	if ghost := s.serverDataAccessor().getDB("app").getBucket(longBucket); ghost != nil {
		t.Error("a refused create left a bucket struct behind")
	}
	listing, err := s.ListBuckets(ListBucketsRequest{Database: "app"})
	if err != nil {
		t.Fatalf("ListBuckets: %v", err)
	}
	if len(listing.Buckets) != 0 {
		t.Errorf("ListBuckets = %+v, want none", listing.Buckets)
	}
	if attached := s.bucketsAttached.Load(); attached != attachedBefore {
		t.Errorf("bucketsAttached = %d, want %d", attached, attachedBefore)
	}
}

// TestCreateBucketAcceptsAPairAtTheLimit is the guard for the other side: two
// names of exactly 255 bytes are created, served and still there after a
// restart. Break it by making the check refuse at the limit.
func TestCreateBucketAcceptsAPairAtTheLimit(t *testing.T) {
	dataDir := t.TempDir()
	server := startCatalogServerAt(t, dataDir)
	database, bucket := nameOfBytes("db-", maxNameBytes), nameOfBytes("bk-", maxNameBytes)

	// Whole: a spread bucket's name stops at 250 bytes (TestSpreadBucketNameCappedAt250Bytes).
	resp, err := server.core.CreateBucket(CreateBucketRequest{Database: database, Name: bucket, Type: BucketTypeHash,
		Options: map[string]interface{}{"placement": placementWhole}})
	if err != nil || !resp.Success {
		t.Fatalf("a create at the limit: %+v, %v", resp, err)
	}
	if got := viewOf(t, server.core, database, bucket); !got.catalogued || !got.open || !got.listed {
		t.Fatalf("a create at the limit is not served: %+v", got)
	}
	assertSameAfterRestart(t, server, dataDir, database, bucket)
}

// TestEveryNameBearingKeyFitsAtTheNameLimit builds every key that carries a
// database or bucket name at the longest allowed pair and asserts the store
// would take it. The store refuses a key over 65,000 bytes
// (third_party/badger/txn.go:Txn.modify); the replication keys are longer
// than the catalog key, so they set the bound.
func TestEveryNameBearingKeyFitsAtTheNameLimit(t *testing.T) {
	const storeKeyLimit = 65000
	database, bucket := nameOfBytes("db-", maxNameBytes), nameOfBytes("bk-", maxNameBytes)
	source := strings.Repeat("s", 512)

	keys := map[string][]byte{
		"catalogKey":       catalogKey(database, bucket),
		"placementMarkKey": placementMarkKey(placementOf(database, bucket)),
		"seededKey":        seededKey(source, database, bucket),
		"legacySeededKey":  legacySeededKey(source, bucket),
		"tombstoneKey":     tombstoneKey(database, 1),
		"databaseDropKey":  databaseDropKey(database),
	}
	for name, key := range keys {
		if len(key) > storeKeyLimit {
			t.Errorf("%s is %d bytes at the name limit; the store refuses over %d", name, len(key), storeKeyLimit)
		}
	}
}

// TestBadgerKeyLimitIsWhatTheNameLimitAssumes guards the 65,000-byte figure
// the name limit's headroom is derived from: against the real node store, a
// key of exactly that size commits and one byte more does not. It fails if the
// patched Badger in third_party/badger changes the limit.
func TestBadgerKeyLimitIsWhatTheNameLimitAssumes(t *testing.T) {
	s := newTestServer(t)
	commit := func(keyBytes int) error {
		key := storage.NodeKey(storage.NSReplication, bytes.Repeat([]byte{'z'}, keyBytes-11))
		batch := s.kv.NewBatch()
		defer batch.Discard()
		if err := batch.Set(key, []byte("v")); err != nil {
			return err
		}
		return batch.Commit(false)
	}
	if err := commit(65000); err != nil {
		t.Fatalf("a key of 65,000 bytes was refused: %v", err)
	}
	if err := commit(65001); err == nil {
		t.Fatal("a key of 65,001 bytes was accepted; the name limit's derivation is out of date")
	}
	cleanup := s.kv.NewBatch()
	if err := cleanup.Delete(storage.NodeKey(storage.NSReplication, bytes.Repeat([]byte{'z'}, 65000-11))); err != nil {
		t.Fatalf("deleting the probe key: %v", err)
	}
	if err := cleanup.Commit(false); err != nil {
		t.Fatalf("committing the probe key's delete: %v", err)
	}
}

// TestRingAdminCreateDatabaseUnsafeNameIsNotLogged is the ring-mode port of
// TestClusteredCreateDatabaseUnsafeNameIsNotLogged (legacy inventory §3.4, item 2, BUG-0379). The
// refusal itself is already asserted over RING_ADMIN by
// cluster/wire.TestU76TheWireRefusesWhatTheLegacyDoorRefuses; what this port adds is the half that
// mattered in BUG-0379: an unsafe name stops the create before anything reaches the Raft log, so no
// member logs or applies a command that is refused on arrival. The valid create at the end is the
// control: it proves the index the test reads does move for a create that is proposed.
//
// Break: move the name check after the propose (or delete it); the refused names answer RING_REPLY
// or the index grows, and the test goes red.
func TestRingAdminCreateDatabaseUnsafeNameIsNotLogged(t *testing.T) {
	qs, client := ringMemberWithRoot(t, t.TempDir(), ringClusterPeerPort(t), true)
	t.Cleanup(func() { _ = qs.Stop() })
	// The NUL case is absent here: wire.EncodeRingAdmin refuses a control character on the client,
	// so the server never sees that name and there is no proposal to measure.
	for _, name := range []string{"_system", "a/b", "..", `x\y`} {
		before := qs.ringNode.RaftLastIndex()
		if frame := ringAdminFrame(t, client, wire.RingAdminRequest{Cmd: wire.AdminCreateDatabase, Name: name}); frame.Opcode != transport.OpError {
			t.Fatalf("create_database named %q was answered %s, want an error", name, frame.Opcode)
		}
		if logged := qs.ringNode.RaftLastIndex(); logged != before {
			t.Errorf("the Raft log moved from %d to %d for a refused create_database named %q", before, logged, name)
		}
	}
	before := qs.ringNode.RaftLastIndex()
	ringAdmin(t, client, wire.RingAdminRequest{Cmd: wire.AdminCreateDatabase, Name: "shop"})
	if logged := qs.ringNode.RaftLastIndex(); logged <= before {
		t.Fatalf("a valid create_database left the Raft log at %d (it was %d): the reads above prove nothing", logged, before)
	}
}
