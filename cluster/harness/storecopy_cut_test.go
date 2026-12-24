package harness_test

import (
	"errors"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestALiveStoreKillIsNotTakenBeforeACutThatRunsAfterTheCopy (BUG-1237): the live copy of a store is what a kill -9
// at the copy instant leaves, and a kill -9 stops the node there. The harness kill is not instant: the node keeps
// serving until it is closed, so its retention pass can sync the store (advancing the marker of the live directory,
// which is then thrown away) and remove log segments after the copy. Restarting on the older copy then finds a
// marker that needs log the cut removed, which no real crash can leave. The kill must not put such a copy in place.
func TestALiveStoreKillIsNotTakenBeforeACutThatRunsAfterTheCopy(t *testing.T) {
	c := cutSetup(t, harness.Options{}, 2)
	node := c.IDs()[0]
	c.SmallLogSegments(node, 1024)
	cutOwnedSolo(t, c, node, "before", 80)

	var cut bool
	restore := harness.SetAfterLiveCopyHookForTest(func(id string) {
		// Writes after the copy move the log past the marker the copy holds.
		cutOwnedSolo(t, c, id, "after", 80)
		cutAwaitRemoved(t, c, id, "after the live copy of its store")
		cut = true
	})
	defer restore()
	err := c.TryKillKeepingLiveStore(node)
	restore()
	if !cut {
		t.Fatal("SCENARIO NOT REACHED: the hook did not run")
	}
	if !errors.Is(err, harness.ErrLiveCopyOutdated) {
		t.Fatalf("the kill kept a store copy older than the log's cut, or failed otherwise: %v", err)
	}
	// The store the close wrote matches the log the cut left: the node opens on both.
	c.Restart(node)
}
