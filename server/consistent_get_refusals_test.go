package server

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestConsistentGetOnAMissingBucketMatchesGet is BUG-0469 item 4: a GET of a
// bucket (or database) that does not exist is an ERROR frame, NOT_FOUND, with
// the "Run 'show buckets ...'" advice; a consistent get answered it in band as
// found:false, which a driver that tests `found` reads as a missing key.
func TestConsistentGetOnAMissingBucketMatchesGet(t *testing.T) {
	s := newTestServer(t)
	createTestBucket(t, s, "app", "users", BucketTypeHash)
	cases := []struct{ name, database, bucket string }{
		{"missing bucket", "app", "nobody"},
		{"missing database", "nodb", "users"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := s.dispatch(context.Background(), requestFrame(t, transport.OpGet,
				FindRequest{Database: tc.database, Bucket: tc.bucket, Key: "k"}))
			if err != nil {
				t.Fatalf("dispatching GET: %v", err)
			}
			want := decodeErrorFrame(t, got, "GET of a "+tc.name)

			reply, err := s.dispatch(context.Background(), requestFrame(t, transport.OpConsistentGet,
				ConsistentGetRequest{Database: tc.database, Bucket: tc.bucket, Key: "k"}))
			if err != nil {
				t.Fatalf("dispatching CONSISTENT_GET: %v", err)
			}
			if reply.Opcode != transport.OpError {
				t.Fatalf("consistent get of a %s answered in band as %s, want the ERROR frame GET answers", tc.name, reply.Opcode)
			}
			refusal := decodeErrorFrame(t, reply, "consistent get of a "+tc.name)
			if refusal.Code != want.Code || refusal.Message != want.Message {
				t.Errorf("consistent get refused with code %d %q, GET with code %d %q", refusal.Code, refusal.Message, want.Code, want.Message)
			}
		})
	}
}
