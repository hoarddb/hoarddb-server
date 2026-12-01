package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/store"
)

// Dispatch 9, step 9.1: a term and a position in the bucket's state document
// (T-114, T-115, T-116; A-9.1).

// lineageOf reads a node's own state document for a bucket.
func lineageOf(t *testing.T, s *Server, database, bucket string) store.BucketState {
	t.Helper()
	st, err := s.bucketStateNamed(database, bucket)
	if err != nil {
		t.Fatalf("reading the state of %s.%s: %v", database, bucket, err)
	}
	return st
}

// TestACreatesTermTravelsAsTerm pins the wire name of a create's first term
// (A-9.1), and that a create without one — logged before this build — carries
// no such element.
func TestACreatesTermTravelsAsTerm(t *testing.T) {
	encoded, err := bson.Marshal(CreateBucketRequest{Database: "app", Name: "b", Type: BucketTypeHash, Term: 3})
	if err != nil {
		t.Fatalf("encoding a create: %v", err)
	}
	if term, ok := bson.Raw(encoded).Lookup("term").AsInt64OK(); !ok || term != 3 {
		t.Fatalf("a create in term 3 carries term %v (present %v): %v", term, ok, bson.Raw(encoded))
	}
	encoded, err = bson.Marshal(CreateBucketRequest{Database: "app", Name: "b", Type: BucketTypeHash})
	if err != nil {
		t.Fatalf("encoding a create: %v", err)
	}
	if _, err := bson.Raw(encoded).LookupErr("term"); err == nil {
		t.Fatalf("a create with no term encodes a term element: %v", bson.Raw(encoded))
	}
}
