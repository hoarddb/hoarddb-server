package server

import (
	"testing"
)

// Dispatch 9, step 9.6: the question (T-136).

// TestAnUpgradedCopyCountsAsOpenedOnItsUnmovedOwner is SA-9.4: a copy with no
// lineage — a bucket from before this build, until its first write — counts
// as opened on the ring's owner, unless it is marked moved.
func TestAnUpgradedCopyCountsAsOpenedOnItsUnmovedOwner(t *testing.T) {
	s, _, c, _ := newReplicaOnFaultStore(t)
	key := placementOf("app", "held")
	st := lineageOf(t, s, "app", "held")
	if st.Term != 0 || st.Through != 0 || st.Opened {
		t.Fatalf("test setup: a bucket created on a node that coordinates for itself has a lineage: %+v", st)
	}
	if !c.copyIsOpened(key, st, placementMarks{}) {
		t.Error("the ring owner's copy of a bucket with no lineage and no mark does not count as opened")
	}
	if c.copyIsOpened(key, st, placementMarks{Moved: 2}) {
		t.Error("a copy with no lineage that is marked moved counts as opened")
	}
}
