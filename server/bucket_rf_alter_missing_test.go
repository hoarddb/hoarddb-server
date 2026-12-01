package server

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// BUG-0685: an alter of a bucket that exists nowhere is NOT_FOUND with the
// standard missing-bucket text, at the bucket's owner and through any other
// node. It was UNAVAILABLE ("has no local copy"), the class a driver retries.

// TestAnAlterOnAStandaloneNodeIsRefusedInBand pins the answer a standalone
// node gives an alter that asks for a second copy: success false with the
// words that name the fix, whether or not the bucket exists, because the shape
// of the node is judged before the bucket is looked up.
func TestAnAlterOnAStandaloneNodeIsRefusedInBand(t *testing.T) {
	s := newTestServer(t)
	if created, err := s.CreateDatabase(testDatabase); err != nil || !created.Success {
		t.Fatalf("creating the database: %+v, %v", created, err)
	}
	if created, err := s.CreateBucket(CreateBucketRequest{Database: testDatabase, Name: "Sessions", Type: BucketTypeHash}); err != nil || !created.Success {
		t.Fatalf("creating the bucket: %+v, %v", created, err)
	}
	for _, bucket := range []string{"Sessions", "Nobody"} {
		payload, err := bson.Marshal(AlterBucketRequest{Database: testDatabase, Name: bucket, ReplicationFactor: 2})
		if err != nil {
			t.Fatalf("encoding the alter: %v", err)
		}
		frame, err := s.fencedDispatch(context.Background(), transport.NewFrame(transport.OpAlterBucket, payload))
		if err != nil {
			t.Fatalf("dispatching the alter of %q: %v", bucket, err)
		}
		requireAlterWords(t, alterRefusalBody(t, frame), `cannot be raised to replication_factor 2`, "running standalone",
			"then run the alter once 'nodes' shows the members")
	}
}
