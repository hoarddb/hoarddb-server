package server

import (
	"context"
	"errors"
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

// TestNotFoundRefusalNeedsEveryHolderToSayNotFound pins the rule for holders
// that disagree: only a read in which every holder answered "not found" is
// refused as not found. One that holds the bucket, one that did not answer, or
// a holder from before the flag (a plain error) is a divergence or an unknown
// the comparison still has to judge.
func TestNotFoundRefusalNeedsEveryHolderToSayNotFound(t *testing.T) {
	missing := &sentencedError{message: "bucket not found", cause: ErrBucketNotFound}
	cases := []struct {
		name  string
		reads map[string]holderRead
		want  bool
	}{
		{"all not found", map[string]holderRead{"a": {err: missing}, "b": {err: missing}}, true},
		{"one holds the bucket", map[string]holderRead{"a": {err: missing}, "b": {}}, false},
		{"one did not answer", map[string]holderRead{"a": {err: missing}, "b": {err: errors.New("dial: refused")}}, false},
		{"holder from before the flag", map[string]holderRead{"a": {err: errors.New("bucket not found")}}, false},
		{"no holders", map[string]holderRead{}, false},
	}
	for _, tcase := range cases {
		t.Run(tcase.name, func(t *testing.T) {
			refusal := consistentRead{reads: tcase.reads}.notFoundRefusal()
			if (refusal != nil) != tcase.want {
				t.Fatalf("notFoundRefusal() = %v, want a refusal: %v", refusal, tcase.want)
			}
		})
	}
}
