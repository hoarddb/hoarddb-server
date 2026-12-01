package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// The addressees of an entry are decided by the factor the entry was placed at,
// never by the registry as it stands when the entry is looked at again
// (verifier D-1). These tests recreate the case that showed the difference: a
// drop that catch-up had to deliver after a name was re-created at another
// factor.

// TestStampingADropAddsTwentyOneBytesAndAnOlderReaderIgnoresThem pins the wire
// and log change of stamping every drop: one BSON int32 element named
// previous_factor (1 type byte, 16 name bytes with the NUL, 4 value bytes), so
// the payload of a drop grows by exactly 21 bytes whatever the names (37 to 58
// for a drop of a one-letter bucket in a five-letter database, 39 to 60 here).
// A reader that predates the field decodes the same drop, because BSON
// decoding ignores an element it has no field for.
func TestStampingADropAddsTwentyOneBytesAndAnOlderReaderIgnoresThem(t *testing.T) {
	c := &Cluster{rf: 1, bucketFactors: map[placementKey]int32{}}
	plain := mustMarshal(t, DeleteBucketRequest{Database: "app", Name: "users"})
	stamped, placedAt, err := c.stampDrop(ReplEntry{Op: int32(transport.OpDeleteBucket), Bucket: "users", Payload: plain}, placementOf("app", "users"))
	if err != nil {
		t.Fatal(err)
	}
	if placedAt != 1 || len(stamped.Payload)-len(plain) != 21 {
		t.Fatalf("placed at %d; payload %d -> %d bytes, want placed at 1 and 21 bytes more", placedAt, len(plain), len(stamped.Payload))
	}
	var older struct {
		Database string `bson:"database"`
		Name     string `bson:"name"`
	}
	if err := bson.Unmarshal(stamped.Payload, &older); err != nil || older.Database != "app" || older.Name != "users" {
		t.Fatalf("a reader without the field decodes the stamped drop as %+v (%v)", older, err)
	}
}
