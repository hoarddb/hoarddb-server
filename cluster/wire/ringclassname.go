package wire

import "github.com/hoarddb/hoarddb-server/cluster"

// ringOperationClasses lists the classes a ring operation is admitted as, in one fixed order:
// the nine writes, then the nine reads. These are exactly the classes DecodeRingKeyed accepts
// and admitIn admits, so a verb label built from them is a closed set of 18. The admin,
// membership and user classes of RingClasses never reach admitIn and are deliberately absent:
// a series that is zero for the process's life says less than no series.
var ringOperationClasses = []RingClass{
	cluster.OpInsert, cluster.OpUpdate, cluster.OpUpsert, cluster.OpDelete, cluster.OpStoreVerb,
	cluster.OpClaim, cluster.OpAck, cluster.OpRelease, cluster.OpExtend,
	RingClassGet, RingClassGetFields, RingClassPeek, RingClassStoreList, RingClassStoreCount,
	RingClassLeaseGet, RingClassStoreGet, RingClassNearest, RingClassAggregate,
}

// ringClassNames is the name of every class admitIn admits, the label value an operator reads
// on hoarddb_ring_operations_total{verb}. There is no other name for a class in the tree:
// RingClasses returns values only and ringClassPhrase formats human phrases ("an update (class
// 0x02)") for one refusal, which is not a label.
var ringClassNames = map[RingClass]string{
	cluster.OpInsert:    "insert",
	cluster.OpUpdate:    "update",
	cluster.OpUpsert:    "upsert",
	cluster.OpDelete:    "delete",
	cluster.OpStoreVerb: "store_verb",
	cluster.OpClaim:     "claim",
	cluster.OpAck:       "ack",
	cluster.OpRelease:   "release",
	cluster.OpExtend:    "extend",
	RingClassGet:        "get",
	RingClassGetFields:  "get_fields",
	RingClassPeek:       "peek",
	RingClassStoreList:  "store_list",
	RingClassStoreCount: "store_count",
	RingClassLeaseGet:   "lease_get",
	RingClassStoreGet:   "store_get",
	RingClassNearest:    "nearest",
	RingClassAggregate:  "aggregate",
}

// RingClassName is the name of an operation class, the label value of
// hoarddb_ring_operations_total{verb}: "insert", "get", "store_list" and so on. It returns ""
// for a class admitIn does not admit (an admin, membership or user class), so a caller that
// counts by class cannot widen the label set with one.
func RingClassName(class RingClass) string {
	return ringClassNames[class]
}

// RingOperationsClasses returns the classes admitIn admits, in the order ringOperationClasses
// lists them: the nine writes and the nine reads. The caller gets its own copy.
func RingOperationsClasses() []RingClass {
	return append([]RingClass(nil), ringOperationClasses...)
}
