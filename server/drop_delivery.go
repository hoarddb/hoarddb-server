package server

import (
	"github.com/hoarddb/hoarddb-server/ring"
)

// The set an entry is delivered to.
//
// An entry is addressed to the replica set of the bucket it is about, at the
// factor the bucket had when the entry was placed. That is a fact about the
// entry, and it must never be recomputed from the registry as it stands when
// the entry is looked at again: a drop forgets the factor as it applies, and the
// name can be re-created at another one before a replica that was down comes
// back. Three call sites once decided this separately (the owner's live
// delivery, catch-up's filter, retention's bookkeeping) and disagreed exactly
// there (verifier D-1). deliverySet is the one function the two that remain
// call: retention no longer keeps drops of its own, because its bound is every
// member's cursor (spec §19.3.9).
//
//	create        the factor the create declares, else the node default
//	drop          previous_factor, stamped by the owner before it logs the drop
//	              (every drop, an inheriting bucket's included); a drop logged
//	              before stamping existed, the node default
//	alter         the larger of previous_factor and replication_factor, both
//	              stamped by the owner before it logs the alter: the union of
//	              the sets before and after the change
//	anything else the bucket's factor now: nothing but a create, a drop and
//	              an alter changes it
//
// The owner is the same node at every factor (the ring's prefix property), so
// the owner of an entry does not depend on any of this.

// nodeListed reports whether nodes names nodeID.
func nodeListed(nodes []ring.Node, nodeID string) bool {
	for _, node := range nodes {
		if node.ID == nodeID {
			return true
		}
	}
	return false
}
