package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/ring"
)

// The membership history, and ownership judged since the entry was logged.

// ringOfIDs is the placement ring at factor 3 of the given member ids.
func ringOfIDs(t *testing.T, ids ...string) *ring.Ring {
	t.Helper()
	placement := ring.New(3)
	for _, id := range ids {
		if err := placement.AddNode(ring.Node{ID: id, Addr: id}); err != nil {
			t.Fatalf("building a ring: %v", err)
		}
	}
	return placement
}
