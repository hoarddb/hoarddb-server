package server

import (
	"context"
	"testing"
)

// BUG-0480: a consistent get's put repair is bounded by the version the read
// saw, evaluated in the apply on every copy, as the delete repair is.

// TestASparedRepairPutIsAnsweredAndLeavesTheKey: a put bounded at the stored
// version is answered Success, says the document is newer, and leaves the
// key's value and version; one bounded above it writes the key. A key with no
// version side-key, or none at all, is version 0, below any bound. Guard: let
// a bound equal to the stored version write (the newer value is overwritten).
func TestASparedRepairPutIsAnsweredAndLeavesTheKey(t *testing.T) {
	s := benchServer(t)
	if _, err := s.CreateDatabase("app"); err != nil {
		t.Fatal(err)
	}
	const v = uint64(1)<<44 | 9
	put := func(b boundedBucket, key, title string, bound uint64) *InsertResponse {
		t.Helper()
		resp, err := s.InsertCtx(context.Background(), InsertRequest{Database: "app", Bucket: b.name, Key: key,
			Data: map[string]interface{}{"title": title}, Admitted: true, RepairBound: bound})
		if err != nil || !resp.Success {
			t.Fatalf("%s: the bounded put of %s was answered %+v, %v", b.name, key, resp, err)
		}
		return resp
	}
	for _, bucketType := range []BucketType{BucketTypeHash, BucketTypeBTree} {
		b := newBoundedBucket(t, s, bucketType)
		b.write(t, "k", v)
		if resp := put(b, "k", "repair", v); resp.Message != "document is newer than the repair; left in place" {
			t.Errorf("%s: a put bounded at the stored version was answered %q", bucketType, resp.Message)
		}
		found, data, held, err := s.versionedFind("app", b.name, "k")
		if err != nil || !found || held != v || docField(t, data, "title") != "k" {
			t.Errorf("%s: the spared put changed k (found=%v version=%d, %v)", bucketType, found, held, err)
		}
		put(b, "k", "repair", v+1)
		if _, data, _, err := s.versionedFind("app", b.name, "k"); err != nil || docField(t, data, "title") != "repair" {
			t.Errorf("%s: a put bounded above the stored version did not write k (%v)", bucketType, err)
		}
		b.write(t, "unstamped", 0)
		put(b, "unstamped", "repair", 1)
		put(b, "absent", "repair", 1)
		for _, key := range []string{"unstamped", "absent"} {
			if found, data, _, err := s.versionedFind("app", b.name, key); err != nil || !found || docField(t, data, "title") != "repair" {
				t.Errorf("%s: a put bounded at 1 did not write %s, a key at version 0 (found=%v, %v)", bucketType, key, found, err)
			}
		}
	}
}

// BUG-0603: a delete removes the version side-key BUG-0480's bound compares
// with, so the owner decides before it logs a repair put: inside the bucket's
// fence, taken exclusively, it reads its own log after the position the read
// saw and drops the repair when a put or delete of the key is there, or when
// the log no longer reaches back that far.
