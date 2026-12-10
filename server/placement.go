package server

import (
	"github.com/hoarddb/hoarddb-server/storage"
)

// placementKey is what the ring places a bucket by: the frozen encoding of
// (database, bucket) from storage.PlacementKey, so two same-named buckets in
// different databases land independently. It is a struct rather
// than a named string so that a bare bucket name — how placement was keyed
// before, and how the defect survived — cannot be passed where a key is
// wanted, not even as an untyped string constant.
type placementKey struct {
	encoded string
}

// placementOf is the placement key of a user bucket.
func placementOf(database, bucket string) placementKey {
	return placementKey{encoded: string(storage.PlacementKey(database, bucket, nil))}
}
