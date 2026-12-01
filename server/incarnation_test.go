package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/ring"
)

// Dispatch 10a, step 10a.4 (R8-A): a bucket's incarnation is minted once —
// by the owner before the append in a cluster, by createLineage on a node with
// no cluster — and every copy's state document carries that one number.

// ringWith is a ring of the given node addresses at factor rf, as every
// member derives it from the same member list.
func ringWith(t *testing.T, rf int, addrs ...string) *ring.Ring {
	t.Helper()
	placed := ring.New(rf)
	for _, addr := range addrs {
		if err := placed.AddNode(ring.Node{ID: addr, Addr: addr}); err != nil {
			t.Fatalf("setup: building a ring of %v: %v", addrs, err)
		}
	}
	return placed
}
