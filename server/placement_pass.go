package server

import (
	"fmt"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/storage"
)

// The placement pass (replication spec §20.8.2, build doc step 9.5).
//
// After a node adopts an epoch, it compares the previous ring with the new one
// for every bucket it holds — the walk the sweep already makes — and records,
// for the buckets whose placement changed for it and for no others, two marks:
//
//	'h' ‖ storage.PlacementKey(database, bucket)  →  {moved, outside}
//
// moved: the bucket's owner at this epoch is not its owner at the previous
// one. outside: this node was in the bucket's set and no longer is. A mark is
// never overwritten by a later pass; dispatch 10 clears them. The record 'h'
// with no suffix holds the epoch the last pass finished for, so a node that
// stopped in the middle of one runs it again at its next start. At rest, with
// nothing unsettled, there is no mark at all. The marks are also held in
// memory (Cluster.unsettled), loaded at start by one prefix scan.

const (
	placementRecordKind byte = 'h'
)

// placementMarks is the value of an 'h' record: the epoch each mark was set
// at, 0 when unset.
type placementMarks struct {
	Moved   uint64 `bson:"moved,omitempty"`
	Outside uint64 `bson:"outside,omitempty"`
}

// placementMarkKey is the key of a bucket's marks.
func placementMarkKey(key placementKey) []byte {
	return storage.NodeKey(storage.NSReplication, []byte{placementRecordKind}, []byte(key.encoded))
}

// putPlacementMarks puts a bucket's marks into b.
func putPlacementMarks(b storage.KVBatch, key placementKey, marks placementMarks) error {
	encoded, err := bson.Marshal(marks)
	if err != nil {
		return fmt.Errorf("encoding placement marks: %w", err)
	}
	if err := b.Set(placementMarkKey(key), encoded); err != nil {
		return fmt.Errorf("writing placement marks: %w", err)
	}
	return nil
}
