package harness_test

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// firstTouchPairs is how many distinct (slot, database) pairs the BUG-0959 test reads one after
// the other. With the ids drawn from 8192 slots they land on separate pairs.
const firstTouchPairs = 40

// firstTouchBudget is the time the whole serial read may take once the restart hold's stop bound
// has passed. A first touch that waits for the next supervisor tick costs a heartbeat (100 ms at
// the harness defaults), so 40 of them take at least 4 s; a first touch that settles at once
// costs a round trip to the copy, a few milliseconds, so 40 fit well under this bound even
// under -race.
const firstTouchBudget = 2 * time.Second

// TestARestartedOwnerOpensEachFirstTouchedPairWithoutWaitingForATick is BUG-0959's failing test.
// After a restart a read of a pair opens its restart hold at the first touch (BUG-0743). The
// stop bound is long past by then, so the hold needs only the copies' positions; it used to
// wait for the supervisor's next tick to ask for them, which made a reader that touches one new
// pair after another see a read per heartbeat (about 10 a second) until every pair it needs had
// been touched once.
func TestARestartedOwnerOpensEachFirstTouchedPairWithoutWaitingForATick(t *testing.T) {
	c := proofSetup(t, harness.Options{NoDetection: true})
	_, owner, copyNode, _ := proofID(t, c, "bug0959")
	ids := proofIDsOwnedBy(t, c, owner, copyNode, "bug0959-doc", firstTouchPairs+1)
	for _, id := range ids {
		proofInsert(t, c, owner, id, "kept")
	}
	c.Kill(owner)
	c.Restart(owner)
	// The first read pays the stop bound (2.1 s at the defaults) and the catch-up; it is the
	// warm-up, and the pairs after it are the measurement.
	c.Await("the first read at the restarted owner to be served", quorumFailoverBudget, func() bool {
		_, err := c.Node(owner).Get(proofCtx(t), proofDB, proofBucket, ids[0])
		return err == nil
	})
	began := time.Now()
	for _, id := range ids[1:] {
		if _, err := c.Node(owner).Get(proofCtx(t), proofDB, proofBucket, id); err != nil {
			t.Fatalf("reading %s at the restarted owner %s: %v", id, owner, err)
		}
	}
	took := time.Since(began)
	t.Logf("%d first reads of distinct pairs took %s (%s each)", firstTouchPairs, took, took/firstTouchPairs)
	if took > firstTouchBudget {
		t.Fatalf("%d first reads of distinct pairs at the restarted owner took %s (%s each), over %s: each waits for a supervisor tick after the stop bound has passed",
			firstTouchPairs, took, took/firstTouchPairs, firstTouchBudget)
	}
}
