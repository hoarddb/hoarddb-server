package server

import (
	"testing"
)

// Regression: a materialise that fails between reserving its id and committing
// its catalog batch leaves keys and payload files under an id no catalog entry
// names. These tests drive materializeRange directly on the fault store, with
// no reclaim goroutine, and run the reclaimer lap by lap.

func createBlobBucket(t *testing.T, s *Server, name string) {
	t.Helper()
	if resp, err := s.CreateBucket(CreateBucketRequest{Database: "app", Name: name, Type: BucketTypeBlob}); err != nil || !resp.Success {
		t.Fatalf("create %s: %+v, %v", name, resp, err)
	}
}
