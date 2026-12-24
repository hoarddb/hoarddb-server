package wire_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// idsOwnedByOthers returns n document ids whose pair another member than the entry node owns.
func idsOwnedByOthers(t *testing.T, rig bug1180Rig, n int) []string {
	t.Helper()
	var ids []string
	for i := 0; len(ids) < n && i < 2000; i++ {
		id := fmt.Sprintf("aud%d", i)
		enc, err := store.EncodeComponent(id)
		if err != nil {
			t.Fatal(err)
		}
		slot := storage.SlotOf(storage.PlacementKey(bug1180DB, rig.bucket, enc))
		if owner, ok := rig.leader.OwnerOfSlot(slot, rig.dbID); ok && owner != rig.leaderID {
			ids = append(ids, id)
		}
	}
	return ids
}

// Audit rows for BUG-1183 (readgate.go and slotscan.go): a read or scan that names a field an
// acknowledged alter added, served by an owner whose cached declaration is older than its published
// version, must not be refused as not declared.
func TestBug1183ReadsOnAStaleOwnerAfterAcknowledgedAlters(t *testing.T) {
	rig := newBug1180Rig(t)
	c, ctx := rig.c, context.Background()
	ids := idsOwnedByOthers(t, rig, 8)
	for _, id := range ids {
		if _, err := rig.leader.Insert(ctx, bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "x"}}); err != nil {
			t.Fatalf("seeding %s: %v", id, err)
		}
	}
	refused := 0
	for round := range 10 {
		c.AwaitConverged(20 * time.Second)
		field := fmt.Sprintf("Rd%04dq", round)
		if err := rig.addField(ctx, rig.leader, field); err != nil {
			t.Fatalf("alter: %v", err)
		}
		c.AwaitConverged(20 * time.Second)
		for _, id := range ids {
			if _, err := rig.leader.GetFields(ctx, bug1180DB, rig.bucket, id, []string{field}); fieldRefused(err) {
				refused++
				t.Logf("round %d: get %s: %v", round, id, err)
			}
		}
		if _, err := rig.leader.List(ctx, bug1180DB, rig.bucket, bson.D{{Key: field, Value: "v"}}, 5); fieldRefused(err) {
			refused++
			t.Logf("round %d: list: %v", round, err)
		}
		if _, err := rig.leader.Count(ctx, wire.CountRequest{Database: bug1180DB, Bucket: rig.bucket, Filter: bson.D{{Key: field, Value: "v"}}}); fieldRefused(err) {
			refused++
			t.Logf("round %d: count: %v", round, err)
		}
	}
	if refused > 0 {
		t.Fatalf("%d reads or scans were refused as not declared after an acknowledged alter", refused)
	}
}

// Audit row for node_expiry.go: every member that holds the bucket's declaration judges the expiry
// sweep by the expiry in force once an acknowledged `set expire at` and `drop expire` are published.
func TestBug1183ExpiryTableOnEveryMemberAfterAcknowledgedAlters(t *testing.T) {
	rig := newBug1180Rig(t)
	c, ctx := rig.c, context.Background()
	for _, id := range idsOwnedByOthers(t, rig, 8) {
		if _, err := rig.leader.Insert(ctx, bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "x"}}); err != nil {
			t.Fatalf("seeding %s: %v", id, err)
		}
	}
	if _, err := rig.leader.AlterBucket(ctx, bug1180DB, rig.bucket, wire.AlterChange{Add: []wire.FieldEntry{{Name: "At", Type: "datetime"}}}); err != nil {
		t.Fatalf("adding the datetime field: %v", err)
	}
	if _, err := rig.leader.AlterBucket(ctx, bug1180DB, rig.bucket, wire.AlterChange{SetExpire: "At"}); err != nil {
		t.Fatalf("set expire: %v", err)
	}
	c.AwaitConverged(20 * time.Second)
	time.Sleep(time.Second)
	wrong := 0
	for _, id := range c.IDs() {
		table, known := c.Node(id).ExpiryTableForTest(rig.dbID, rig.bucketID)
		if known && table.BucketField == 0 {
			wrong++
			t.Logf("%s holds the declaration and judges the sweep by no expiry after an acknowledged set expire", id)
		}
	}
	if wrong > 0 {
		t.Fatalf("%d members hold a declaration older than the published expiry", wrong)
	}
}

// A copy that serves no client holds the declaration it fetched once; the record the owner ships
// under a later version must not wait the copy's schemaWait and then be refused.
func TestBug1183ACopyWithAnOlderEntryAcceptsARecordOfTheCurrentVersion(t *testing.T) {
	rig := newBug1180Rig(t)
	c, ctx := rig.c, context.Background()
	for _, id := range idsOwnedByOthers(t, rig, 8) {
		if _, err := rig.leader.Insert(ctx, bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "x"}}); err != nil {
			t.Fatalf("seeding %s: %v", id, err)
		}
	}
	for round := range 3 {
		if err := rig.addField(ctx, rig.leader, fmt.Sprintf("Cp%04dq", round)); err != nil {
			t.Fatalf("alter: %v", err)
		}
	}
	c.AwaitConverged(20 * time.Second)
	time.Sleep(time.Second)
	version := rig.leader.State().Databases[0].SchemaVersion
	slow := 0
	for _, id := range c.IDs() {
		began := time.Now()
		err := c.Node(id).SchemaReady(rig.dbID, cluster.Op{BucketID: rig.bucketID, DeclVersion: version})
		if took := time.Since(began); err != nil || took > 500*time.Millisecond {
			slow++
			t.Logf("%s: SchemaReady for version %d took %s: %v", id, version, took.Round(time.Millisecond), err)
		}
	}
	if slow > 0 {
		t.Fatalf("%d members refused or held a record of the version they had published", slow)
	}
}

// A copy reads a stale entry once, not on every poll of its wait: a record of a version the cluster
// has not reached costs one refetch, not one per 20 ms for the whole schemaWait.
func TestBug1183ACopyReadsAStaleEntryOnceWhileItWaits(t *testing.T) {
	rig := newBug1180Rig(t)
	c, ctx := rig.c, context.Background()
	for _, id := range idsOwnedByOthers(t, rig, 8) {
		if _, err := rig.leader.Insert(ctx, bug1180DB, rig.bucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "x"}}); err != nil {
			t.Fatalf("seeding %s: %v", id, err)
		}
	}
	for round := range 2 {
		if err := rig.addField(ctx, rig.leader, fmt.Sprintf("On%04dq", round)); err != nil {
			t.Fatalf("alter: %v", err)
		}
	}
	c.AwaitConverged(20 * time.Second)
	time.Sleep(time.Second)
	ahead := rig.leader.State().Databases[0].SchemaVersion + 100
	for _, id := range c.IDs() {
		node := c.Node(id)
		before := node.DeclFetchesForTest()
		if err := node.SchemaReady(rig.dbID, cluster.Op{BucketID: rig.bucketID, DeclVersion: ahead}); err == nil {
			t.Fatalf("%s accepted a record of version %d that does not exist", id, ahead)
		}
		if reads := node.DeclFetchesForTest() - before; reads > 4 {
			t.Fatalf("%s read the declaration %d times while it waited, want at most one refetch (4 keyed reads)", id, reads)
		}
	}
}
