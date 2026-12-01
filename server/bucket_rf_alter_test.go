package server

import (
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// The factor alter's tests (bucket-replication-rev8-spec §14.1, §14.2; build
// doc bucket-replication-g1g2-build.md §5). Most send the alter through the
// cluster's handler with no session, as a member's forwarded frame reaches it;
// TestAlterBucketRequiresDBAdmin sends it as a client's session does.

// TestAlterBucketRequestWireNames pins every key of the factor alter's request
// (spec §3.2): each field set, so a missing tag shows as a lowercased Go name,
// and no `type` key, because a store-type conversion is an opcode of its own.
func TestAlterBucketRequestWireNames(t *testing.T) {
	got := encodedKeys(t, AlterBucketRequest{Database: "app", Name: "Sessions", ReplicationFactor: 5, PreviousFactor: 3, Epoch: 12, Generation: 4})
	want := []string{"database", "name", "replication_factor", "previous_factor", "epoch", "generation"}
	if !slices.Equal(got, want) {
		t.Fatalf("AlterBucketRequest encodes as %v, want %v", got, want)
	}
	encoded, err := bson.Marshal(AlterBucketRequest{Database: "app", Name: "Sessions", ReplicationFactor: 5, PreviousFactor: 3})
	if err != nil {
		t.Fatalf("marshalling AlterBucketRequest: %v", err)
	}
	if factor, ok := bson.Raw(encoded).Lookup("replication_factor").Int32OK(); !ok || factor != 5 {
		t.Fatalf("replication_factor on the wire = %v, want int32 5", bson.Raw(encoded).Lookup("replication_factor"))
	}
}

// TestAlterBucketResponseWireNames pins the answer's keys (spec §4.2): the
// pending and releasing lists are omitted when empty.
func TestAlterBucketResponseWireNames(t *testing.T) {
	full := encodedKeys(t, AlterBucketResponse{Success: true, Message: "m", ReplicationFactor: 5, PreviousFactor: 3,
		Pending: []string{"node-d"}, Releasing: []string{"node-c"}})
	if want := []string{"success", "message", "replication_factor", "previous_factor", "pending", "releasing"}; !slices.Equal(full, want) {
		t.Fatalf("AlterBucketResponse encodes as %v, want %v", full, want)
	}
	bare := encodedKeys(t, AlterBucketResponse{Success: true, Message: "m", ReplicationFactor: 3, PreviousFactor: 3})
	if want := []string{"success", "message", "replication_factor", "previous_factor"}; !slices.Equal(bare, want) {
		t.Fatalf("AlterBucketResponse with nothing pending or releasing encodes as %v, want %v", bare, want)
	}
}

// TestAlterBucketIsPlacedByItsBucketName is T-169's placement row: the alter
// names its bucket under "name", as the other bucket DDL does, and a frame
// read under "bucket" would place it nowhere — routed as database DDL, or run
// on whichever node the client reached.
func TestAlterBucketIsPlacedByItsBucketName(t *testing.T) {
	payload, err := bson.Marshal(AlterBucketRequest{Database: "app", Name: "Sessions", ReplicationFactor: 3})
	if err != nil {
		t.Fatalf("marshalling the alter: %v", err)
	}
	bucket, database := decodeFrameMeta(payload).scope(transport.OpAlterBucket)
	if bucket != "Sessions" || database != "app" {
		t.Fatalf("the alter is scoped to bucket %q in database %q, want Sessions in app", bucket, database)
	}
}

// TestAMemberAdvertisesBucketRFAlter: a build advertises bucket_rf_alter, and
// a three-node cluster's gossip carries it from every member to every other
// (spec §4.4, §11.2: advertised from G3, in the commit that adds the alter's
// authorization row).
func TestAMemberAdvertisesBucketRFAlter(t *testing.T) {
	if !containsString(clusterFeatures(), featureBucketRFAlter) {
		t.Fatalf("clusterFeatures() = %v, which lacks %q", clusterFeatures(), featureBucketRFAlter)
	}
	tc := newTestCluster(t, 3, 1)
	defer tc.stop()
	waitForAlterFeature(t, tc)
}
