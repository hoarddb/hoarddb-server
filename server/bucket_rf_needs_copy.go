package server

import (
	"github.com/hoarddb/hoarddb-server/storage"
)

// The member's needs-a-copy record of the factor alter
// (bucket-replication-rev8-spec §3.3, §5.3 rows 4 and 5, §7.2). A member an
// increase newly places that holds nothing of the bucket learns nothing
// durable from the alter but this one record: no catalog entry, no record of
// the bucket, no registry entry. It lives only while the copy is pending, and
// is deleted by the batch that lands the copy, by the bucket's drop, by a
// database drop of its generation, and by a later alter that does not place
// this node. The pending-copy worker (bucket_rf_worker.go) makes the copy
// with auto-rebalance on; with it off, an operator's migrate does.

// needsCopyKey is the key of the bucket placed by key's record: the kind
// byte 'n', then the placement key, which starts with the database.
func needsCopyKey(key placementKey) []byte {
	return storage.NodeKey(storage.NSReplication, []byte{storage.NeedsCopyRecordKind}, []byte(key.encoded))
}
