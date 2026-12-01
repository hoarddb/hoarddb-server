package server

import (
	"fmt"
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-server/ring"
)

// The membership change wired across real nodes: T1 to T4 of the
// one-set-per-epoch spec, the opposite case of T1, and the proposer's and
// acceptor's rules against real acceptors.

// ringNodeAt is a member whose identity is its address.
func ringNodeAt(addr string) ring.Node {
	return ring.Node{ID: addr, Addr: addr}
}

// ringOfAddrs builds the placement ring of a member set given by address.
func ringOfAddrs(t *testing.T, rf int, addrs []string) *ring.Ring {
	t.Helper()
	placement := ring.New(rf)
	for _, addr := range addrs {
		if err := placement.AddNode(ring.Node{ID: addr, Addr: addr}); err != nil {
			t.Fatalf("building a ring of %v: %v", addrs, err)
		}
	}
	return placement
}

// addrsWithout is addrs less the ones named, in order.
func addrsWithout(addrs []string, without ...string) []string {
	var kept []string
	for _, addr := range addrs {
		if !slices.Contains(without, addr) {
			kept = append(kept, addr)
		}
	}
	return kept
}

// strayOwnedNames chooses up to three bucket names that node 4 owns on the
// ring without node 5 and does not own on the ring without node 2. also, when
// set, is a further condition.
func strayOwnedNames(t *testing.T, addrs []string, rf int, also func(name string) bool) []string {
	t.Helper()
	n2, n4, n5 := addrs[1], addrs[3], addrs[4]
	committedRing := ringOfAddrs(t, rf, addrsWithout(addrs, n2))
	strayRing := ringOfAddrs(t, rf, addrsWithout(addrs, n5))
	var names []string
	for index := 0; index < 20000 && len(names) < 3; index++ {
		name := fmt.Sprintf("stray%05d", index)
		if ownerOnRing(t, strayRing, name) == n4 && ownerOnRing(t, committedRing, name) != n4 && (also == nil || also(name)) {
			names = append(names, name)
		}
	}
	return names
}

// ownerOnRing is the owner of bucket name of the test database on placement.
func ownerOnRing(t *testing.T, placement *ring.Ring, name string) string {
	t.Helper()
	owner, err := placement.Owner(placementOf(testDatabase, name).encoded)
	if err != nil {
		t.Fatalf("placing %s: %v", name, err)
	}
	return owner.ID
}

// strayLoss is the placement TestAStrayTermNeverSupersedesAnAcknowledgedWrite
// needs: its bucket names and the fabricated node whose join takes them from
// node 5.
type strayLoss struct {
	names      []string
	fabricated string
}

// strayLossPlacement chooses the names of strayOwnedNames that node 5 owns on
// the first ring of addrs and on the ring without node 2, and another node
// owns once a fabricated node joins; it returns that fabricated node too.
// Which names qualify depends on the addresses, so it tries several
// fabricated nodes, drawn from nextFabricated; found is false when none
// qualifies.
func strayLossPlacement(t *testing.T, addrs []string, rf int, nextFabricated func() string) (loss strayLoss, found bool) {
	t.Helper()
	n2, n5 := addrs[1], addrs[4]
	firstRing := ringOfAddrs(t, rf, addrs)
	committedRing := ringOfAddrs(t, rf, addrsWithout(addrs, n2))
	for attempt := 0; attempt < 128; attempt++ {
		fabricated := nextFabricated()
		joinedRing := ringOfAddrs(t, rf, append(addrsWithout(addrs, n2), fabricated))
		names := strayOwnedNames(t, addrs, rf, func(name string) bool {
			return ownerOnRing(t, firstRing, name) == n5 && ownerOnRing(t, committedRing, name) == n5 &&
				ownerOnRing(t, joinedRing, name) != n5
		})
		if len(names) > 0 {
			return strayLoss{names: names, fabricated: fabricated}, true
		}
	}
	return strayLoss{}, false
}
