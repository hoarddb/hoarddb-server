package server

import (
	"math"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/storage"
)

// The generation fields are int64 in every struct that carries one; a uint64
// would fail to encode above MaxInt64 (review F-3). These fail to compile if
// a field's type changes.
var (
	_ int64   = CreateDatabaseRequest{}.Generation
	_ []int64 = CreateDatabaseRequest{}.DroppedGenerations
	_ []int64 = DeleteDatabaseRequest{}.Generations
	_ int64   = CreateBucketRequest{}.DatabaseGeneration
	_ []int64 = CreateBucketRequest{}.DroppedGenerations
	_ []int64 = MigrateStartRequest{}.DroppedGenerations
	_ int64   = MigrateStartResponse{}.DatabaseGeneration
	_ []int64 = MigrateStartResponse{}.DroppedGenerations
	_ int64   = catalogEntry{}.DatabaseGeneration
	_ []int64 = databaseMarker{}.Generations
	_ []int64 = databaseDropRecord{}.Generations
	_ []int64 = DatabaseTombstones{}.Generations
)

// TestGenerationsRoundTripAtTheirBounds draws 10,000 generations through the
// minting function. Each is in [1, MaxInt64] and survives a round trip through
// the module's BSON codec inside every real struct that carries one.
//
// Guard: rev 1's uint64 generation minted from 64 bits. Half of all such values
// exceed MaxInt64 and the encoder refuses them ("overflows int64"), so 10,000
// draws fail with probability 1 − 2⁻¹⁰⁰⁰⁰ (rev 3, A-5).
func TestGenerationsRoundTripAtTheirBounds(t *testing.T) {
	for i := 0; i < 10000; i++ {
		generation, err := mintGeneration()
		if err != nil {
			t.Fatalf("mint %d: %v", i, err)
		}
		// An int64 cannot exceed MaxInt64; a negative one is a 64-bit draw
		// that was not masked to 63 bits.
		if generation < 1 {
			t.Fatalf("mint %d: generation %d is outside [1, MaxInt64]", i, generation)
		}
		set := []int64{generation, 1, math.MaxInt64}
		bsonRoundTrip(t, CreateDatabaseRequest{Name: "app", Generation: generation, DroppedGenerations: set})
		bsonRoundTrip(t, DeleteDatabaseRequest{Name: "app", Generations: set})
		bsonRoundTrip(t, CreateBucketRequest{Database: "app", Name: "b", DatabaseGeneration: generation, DroppedGenerations: set})
		bsonRoundTrip(t, MigrateStartRequest{Database: "app", Bucket: "b", DroppedGenerations: set})
		bsonRoundTrip(t, MigrateStartResponse{Ok: true, DatabaseGeneration: generation, DroppedGenerations: set})
		bsonRoundTrip(t, ReplPushResponse{Success: true, DroppedGenerations: []DatabaseTombstones{{Database: "app", Generations: set}}})
		bsonRoundTrip(t, databaseMarker{Generations: set})
		bsonRoundTrip(t, databaseDropRecord{Database: "app", Generations: set})
		bsonRoundTrip(t, tombstoneRecord{DroppedSeq: generation})
		entry := catalogEntry{ID: 1, DatabaseGeneration: generation}
		encoded, err := encodeCatalogEntry(entry)
		if err != nil {
			t.Fatalf("encode a catalog entry with generation %d: %v", generation, err)
		}
		var decoded catalogEntry
		if err := bson.Unmarshal(encoded, &decoded); err != nil || decoded.DatabaseGeneration != generation {
			t.Fatalf("a catalog entry with generation %d decodes as %d (%v)", generation, decoded.DatabaseGeneration, err)
		}
	}
}

// bsonRoundTrip marshals value with the module's codec and requires it back equal.
func bsonRoundTrip[T any](t *testing.T, value T) {
	t.Helper()
	encoded, err := bson.Marshal(value)
	if err != nil {
		t.Fatalf("encode %T: %v", value, err)
	}
	var decoded T
	if err := bson.Unmarshal(encoded, &decoded); err != nil {
		t.Fatalf("decode %T: %v", value, err)
	}
	again, err := bson.Marshal(decoded)
	if err != nil {
		t.Fatalf("re-encode %T: %v", value, err)
	}
	if string(again) != string(encoded) {
		t.Fatalf("%T does not survive a round trip: %x became %x", value, encoded, again)
	}
}

// TestALegacyGenerationIsDerivedFromTheNameAlone: every node derives the same
// non-zero generation for a database that predates generations, and two names
// derive two values.
func TestALegacyGenerationIsDerivedFromTheNameAlone(t *testing.T) {
	first, again, other := legacyGeneration("app"), legacyGeneration("app"), legacyGeneration("tenant")
	if first != again || first < 1 || first == other {
		t.Fatalf("legacy generations: app %d and %d, tenant %d; want one non-zero value per name", first, again, other)
	}
}

// heldBucketGeneration is the generation of the copy of database/bucket a
// node serves, or 0.
func heldBucketGeneration(node *testNode, database, bucket string) int64 {
	db := node.server.core.serverDataAccessor().getDB(database)
	if db == nil {
		return 0
	}
	held := db.getBucket(bucket)
	if held == nil || held.id.Load() == 0 {
		return 0
	}
	return held.generation.Load()
}

// TestADroppedGenerationRecordIsNeverReadAsAPosition: the replication
// namespace holds dropped generations beside the stream's positions. A start
// over a store that holds one loads its positions and is not refused, and the
// key decoder tells a dropped generation apart before it reads a source.
//
// Guard: the narrowed start scan. Scanning the whole namespace hands a 'g' key
// to the position decoder, which refuses an unknown kind and stops the start.
func TestADroppedGenerationRecordIsNeverReadAsAPosition(t *testing.T) {
	tc := newTestCluster(t, 2, 2)
	defer tc.stop()
	core := tc.nodes[1].server.core
	encoded, err := bson.Marshal(tombstoneRecord{DroppedSeq: 7})
	if err != nil {
		t.Fatalf("encode a dropped generation: %v", err)
	}
	batch := core.kv.NewBatch()
	if err := batch.Set(tombstoneKey("app", 99), encoded); err != nil {
		t.Fatalf("write a dropped generation: %v", err)
	}
	if err := batch.Commit(true); err != nil {
		t.Fatalf("commit a dropped generation: %v", err)
	}
	batch.Discard()
	if _, err := decodeReplicationKey(tombstoneKey("app", 99)); err == nil {
		t.Fatal("the position decoder read a dropped generation's key as a position")
	}

	restarted := tc.restartNode(1)
	if err := restarted.server.core.cluster.loadStoredPositions(); err != nil {
		t.Fatalf("loading positions beside a dropped generation: %v", err)
	}
	dropped, err := restarted.server.core.droppedGenerations("app")
	if err != nil || len(dropped) != 1 || dropped[0] != 99 {
		t.Fatalf("after a restart the dropped generations of app are %v (%v); want [99]", dropped, err)
	}
	if prefix := tombstonePrefix("app"); len(prefix) != len(storage.NodeKey(storage.NSReplication))+1+1+len("app") {
		t.Fatalf("a dropped generation's prefix is %d bytes; want namespace, kind, length and name", len(prefix))
	}
}
