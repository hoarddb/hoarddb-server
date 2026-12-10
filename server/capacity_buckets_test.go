package server

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/config"
	"github.com/hoarddb/hoarddb-server/storage"
)

const familyBuckets = "hoarddb_node_buckets"

// TestBucketCounterPredicate (build doc BT-12) pins the counter's two writers
// directly: an attach counts only the 0 → id move of a record, and a close
// counts only the false → true move of a record with an id. Together they
// keep "records with an id that are not closed". An attach of a closed record
// cannot happen: every attach checks, under the record's lock, that its
// record is current (heldRecord.current), and a drop closes only under it.
func TestBucketCounterPredicate(t *testing.T) {
	s := newTestServerWith(t, func(cfg *config.Config) { enableClusterForTest(t, cfg) })
	if resp, err := s.CreateDatabase("app"); err != nil || !resp.Success {
		t.Fatalf("creating the database: %+v, %v", resp, err)
	}
	db := s.serverDataAccessor().getDB("app")
	attach := func(rec *bucketRec, id uint64) {
		t.Helper()
		rec.mu.Lock()
		defer rec.mu.Unlock()
		handle := s.handleLocked("app", heldRecord{rec: rec, epoch: rec.epoch.Load()})
		if err := s.attachSharedEngineLocked(handle, 7, id); err != nil {
			t.Fatalf("attachSharedEngineLocked: %v", err)
		}
	}
	counted := func() int64 { return s.bucketsAttached.Load() }

	start := counted()
	fresh := claimForTest(t, db, "fresh", BucketTypeHash)
	attach(fresh, 900_001)
	if got := counted() - start; got != 1 {
		t.Fatalf("(1) attaching a fresh record moved the counter by %d, want 1", got)
	}
	if !closeRecordForTest(s, fresh) {
		t.Fatal("(2) closing an attached record reported it unattached")
	}
	if closeRecordForTest(s, fresh) {
		t.Fatal("(3) closing the same record again reported it attached")
	}
	if closeRecordForTest(s, claimForTest(t, db, "never", BucketTypeHash)) {
		t.Fatal("(4) closing a record that was never attached reported it attached")
	}
}

// bucketsGauge takes a sample on s's running sampler and reads
// hoarddb_node_buckets.
func bucketsGauge(t *testing.T, s *Server) float64 {
	t.Helper()
	s.capacity.sampleNow()
	value, ok := seriesValue(gatherCapacity(t, s), familyBuckets, "", "")
	if !ok {
		t.Fatal("hoarddb_node_buckets is absent after a sample")
	}
	return value
}

// TestNodeBucketsGaugeFollowsAttachAndDrop (spec T-2) follows the gauge
// through creates, a bucket drop, a database drop and a restart. The bucket
// whose attach fails at load is made with the encryption refusal in
// prepareBucketLocked: a blob bucket's catalog entry on a node at
// mode=require, which refuses blob buckets, so the reload leaves it out of
// the registry with its entry kept.
func TestNodeBucketsGaugeFollowsAttachAndDrop(t *testing.T) {
	dataDir := t.TempDir()
	cfg := sealedClusterConfig(t, dataDir, makeKeyFile(t, t.TempDir(), 0x51), "require")
	start := func() *Service {
		t.Helper()
		qs, err := NewService(cfg, quietLogger())
		if err != nil {
			t.Fatalf("NewService: %v", err)
		}
		if err := qs.LoadCatalog(); err != nil {
			t.Fatalf("LoadCatalog: %v", err)
		}
		return qs
	}
	qs := start()
	s := qs.core
	waitFirstSample(t, s.capacity)
	expect := func(when string, want float64) {
		t.Helper()
		if got := bucketsGauge(t, s); got != want {
			t.Fatalf("%s: hoarddb_node_buckets = %v, want %v", when, got, want)
		}
	}

	for _, name := range []string{"a", "b", "c"} {
		createTestBucket(t, s, "app", name, BucketTypeHash)
	}
	expect("after creating 3 buckets", 3)
	if resp, err := s.DeleteBucket(DeleteBucketRequest{Database: "app", Name: "a"}); err != nil || !resp.Success {
		t.Fatalf("drop bucket: %+v, %v", resp, err)
	}
	expect("after dropping 1", 2)
	createTestBucket(t, s, "other", "x", BucketTypeHash)
	expect("after creating a bucket in a second database", 3)
	if resp, err := s.DeleteDatabase(DeleteDatabaseRequest{Name: "app"}); err != nil || !resp.Success {
		t.Fatalf("drop database: %+v, %v", resp, err)
	}
	expect("after dropping the database that held 2", 1)

	writeUnattachableEntry(t, s, "other", "y")
	if err := qs.Stop(); err != nil {
		t.Fatalf("Stop: %v", err)
	}

	qs = start()
	t.Cleanup(func() { _ = qs.Stop() })
	s = qs.core
	waitFirstSample(t, s.capacity)
	if s.bucketStoreOpen("other", "y") {
		t.Fatal("precondition: the bucket with an unknown store engine attached; the load failure did not happen")
	}
	_, entries, err := s.readCatalog(nil)
	if err != nil || len(entries) != 2 {
		t.Fatalf("precondition: the catalog holds %d entries (%v), want x and y", len(entries), err)
	}
	expect("after a restart with one of 2 catalogued buckets failing to attach", 1)
}

// writeUnattachableEntry catalogues a hash bucket in s's store whose recorded
// store field names an engine this server does not have, so attaching it is
// refused at the next start: the way a catalog written by a build with another
// engine set would look.
func writeUnattachableEntry(t *testing.T, s *Server, database, bucket string) {
	t.Helper()
	entry := catalogEntry{
		ID: 900_100, Slot: int32(storage.SlotOf(storage.PlacementKey(database, bucket, nil))), Type: BucketTypeHash, CreatedAt: time.Now().UTC(),
		// whole: a hash entry with no placement stops the load (B6).
		Placement: placementWhole,
		Stores:    []catalogStore{{Name: "Extra", ID: 1, Engine: "nosuchengine"}}, NextStoreID: 2,
	}
	encoded, err := bson.Marshal(entry)
	if err != nil {
		t.Fatalf("encode the catalog entry: %v", err)
	}
	batch := s.kv.NewBatch()
	if err := batch.Set(catalogKey(database, bucket), encoded); err != nil {
		t.Fatalf("set the catalog entry: %v", err)
	}
	if err := batch.Commit(true); err != nil {
		t.Fatalf("commit the catalog entry: %v", err)
	}
}

// walkAttachedBuckets counts the registry's buckets with a non-zero id, under
// the house lock order: data.mu, then db.mu, then b.mu.
func walkAttachedBuckets(s *Server) int64 {
	data := s.serverDataAccessor()
	data.mu.RLock()
	defer data.mu.RUnlock()
	var attached int64
	for _, db := range data.dbs {
		db.mu.RLock()
		db.table.each(func(_ string, held heldRecord) {
			held.rec.mu.RLock()
			if held.rec.id.Load() != 0 {
				attached++
			}
			held.rec.mu.RUnlock()
		})
		db.mu.RUnlock()
	}
	return attached
}

// TestRingNodeBucketsGaugeReconcilesWithRegistry is the ring-mode port of
// TestNodeBucketsGaugeReconcilesWithRegistry (legacy inventory §3.4, item 1). A cluster member
// holds no legacy bucket records of its own: its buckets are the cluster's, so the ring commands
// below must leave the attached-bucket counter and the gauge it publishes alone, and a record
// attached the way LoadCatalog attaches one must move both together. The counter, the gauge and
// the registry walk must agree after every step, through a create, a read and a drop. There is no
// restart leg: a ring node re-attaches nothing from its own catalog into this registry, so the
// legacy reload clause has no subject here.
//
// The walk is the oracle, never a constant, so the test keeps its meaning if a ring member ever
// attaches its own buckets. Break: publish the gauge from any other source (the ring catalog's
// bucket count, say); the last check goes red.
func TestRingNodeBucketsGaugeReconcilesWithRegistry(t *testing.T) {
	qs, client := ringMemberWithRoot(t, t.TempDir(), ringClusterPeerPort(t), true)
	t.Cleanup(func() { _ = qs.Stop() })
	s := qs.core
	waitFirstSample(t, s.capacity)
	check := func(step string) {
		t.Helper()
		walked := walkAttachedBuckets(s)
		if counted := s.bucketsAttached.Load(); counted != walked {
			t.Fatalf("after %s: the counter holds %d, the registry walk counts %d", step, counted, walked)
		}
		if gauge := bucketsGauge(t, s); gauge != float64(walked) {
			t.Fatalf("after %s: hoarddb_node_buckets = %v, the registry walk counts %d", step, gauge, walked)
		}
	}
	check("start")

	if created := ringAdmin(t, client, wire.RingAdminRequest{Cmd: wire.AdminCreateDatabase, Name: "recon"}); created.Cmd != wire.AdminCreateDatabase {
		t.Fatalf("create_database answered %q", created.Cmd)
	}
	rng := rand.New(rand.NewPCG(20261205, 1))
	live := map[string]wire.ClientBucket{}
	var order []string
	createdBuckets, reads, drops := 0, 0, 0
	for step := range 12 {
		roll := rng.IntN(100)
		switch {
		case len(order) == 0 || roll < 40:
			name := fmt.Sprintf("b%03d", step)
			created := ringAdmin(t, client, wire.RingAdminRequest{Cmd: wire.AdminCreateBucket, Database: "recon", Name: name,
				Fields: []wire.RingAdminField{{Name: "Name", Type: "string"}}})
			header := wire.ClientBucket{BucketID: created.BucketID, DeclVersion: created.DeclVersion,
				SchemaVersionSeen: created.SchemaVersionSeen, FieldIDs: map[string]uint16{}}
			for _, field := range created.Fields {
				header.FieldIDs[field.Name] = field.ID
			}
			live[name], order = header, append(order, name)
			createdBuckets++
			check(fmt.Sprintf("step %d: create %s", step, name))
		case roll < 80:
			name := order[rng.IntN(len(order))]
			header := live[name]
			id := fmt.Sprintf("doc-%03d", step)
			insert := ringHeader(header, cluster.OpInsert, id)
			insert.IDValue = ringTyped(id)
			insert.Fields = []cluster.FieldOp{{FieldID: header.FieldIDs["Name"], Value: ringTyped("Ada")}}
			if reply := ringKeyed(t, client, wire.RingKeyedRequest{Op: insert}); reply.WriteOutcome != "applied" {
				t.Fatalf("step %d: insert into %s answered %+v", step, name, reply)
			}
			read := wire.RingRead{Class: wire.RingClassGet, BucketID: header.BucketID, DeclVersion: header.DeclVersion,
				SchemaVersionSeen: header.SchemaVersionSeen, EncID: insert.EncID}
			if got := ringKeyed(t, client, wire.RingKeyedRequest{Read: &read}); got.Found == nil || !*got.Found {
				t.Fatalf("step %d: get from %s answered %+v", step, name, got)
			}
			reads++
			check(fmt.Sprintf("step %d: read %s", step, name))
		default:
			name := order[rng.IntN(len(order))]
			ringAdmin(t, client, wire.RingAdminRequest{Cmd: wire.AdminDropBucket, Database: "recon", Bucket: name, Confirm: name})
			delete(live, name)
			for i, candidate := range order {
				if candidate == name {
					order = append(order[:i], order[i+1:]...)
					break
				}
			}
			drops++
			check(fmt.Sprintf("step %d: drop %s", step, name))
		}
	}
	// The sequence must exercise the paths it claims to, or the checks above prove nothing about
	// the attach, the read view and the detach paths it was written for.
	if createdBuckets == 0 || reads == 0 || drops == 0 {
		t.Fatalf("the sequence created %d buckets, read %d times and dropped %d; it must do all three", createdBuckets, reads, drops)
	}
	t.Logf("the sequence created %d buckets, read %d times and dropped %d on a ring node", createdBuckets, reads, drops)

	// A record attached in the legacy registry, the way LoadCatalog attaches one: the gauge must
	// follow it, or the metric no longer measures what it says it does.
	db := s.serverDataAccessor().getOrCreateDB("recon")
	rec := claimForTest(t, db, "registry-probe", BucketTypeHash)
	rec.mu.Lock()
	handle := s.handleLocked("recon", heldRecord{rec: rec, epoch: rec.epoch.Load()})
	attachErr := s.attachSharedEngineLocked(handle, 7, 900_001)
	rec.mu.Unlock()
	if attachErr != nil {
		t.Fatalf("attaching a record in the registry: %v", attachErr)
	}
	if walked := walkAttachedBuckets(s); walked != 1 {
		t.Fatalf("the registry walk counts %d after one attach, want 1", walked)
	}
	check("a record attached in the registry")
}
