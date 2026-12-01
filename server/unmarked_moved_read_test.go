package server

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/store"
)

// BUG-0513: the owner's read gate looked only at the placement marks, so a
// bucket that moved to this node with no mark was served for reads from a copy
// this node had not taken over, which can lack a write the previous owner
// acknowledged. The gate now also reads the copy's lineage, as the write gate
// does, without the bucket's lock.

// TestTheCacheOpenedRuleMatchesTheDocumentRule: the cache keeps the term, the
// opened flag and whether the position is zero, and cacheIsOpened must answer
// as copyIsOpened does from the document for every combination (BUG-0566).
func TestTheCacheOpenedRuleMatchesTheDocumentRule(t *testing.T) {
	tc := newTestCluster(t, 3, 3)
	defer tc.stop()
	c := clusterOf(tc, 0)
	key := placementOf(testDatabase, testBucket)
	for _, arm := range []struct {
		name    string
		term    uint64
		opened  bool
		through uint64
	}{
		{"term 0, position 0, unopened", 0, false, 0},
		{"term 0, position set, unopened", 0, false, 7},
		{"term set, position 0, unopened", 3, false, 0},
		{"opened", 0, true, 0},
		{"opened with term and position", 3, true, 5},
	} {
		flags := lineageKnown
		if arm.opened {
			flags |= lineageOpened
		}
		if arm.through == 0 {
			flags |= lineagePositionZero
		}
		st := store.BucketState{Term: arm.term, Opened: arm.opened, Through: arm.through}
		want := !c.copyIsOpened(key, st, placementMarks{})
		if got := !c.cacheIsOpened(key, arm.term, flags, placementMarks{}); got != want {
			t.Errorf("%s: the cache says awaits=%v, the document says awaits=%v", arm.name, got, want)
		}
	}
}
