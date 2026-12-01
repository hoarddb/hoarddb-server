package server

import (
	"context"
	"testing"
	"time"
)

// Replication dispatch 10b (build doc §7): the new owner of a bucket takes it
// over before it serves. These are the tests of step 10b.1 — rev 7's step 10.1
// with A-10.10's corrections — and each is committed with the step that turns
// it green.

// takeOverWait bounds how long a test waits for a take-over to finish: the
// fallback asks a removed node with a three-second deadline, and a whole copy
// is one pull.
const takeOverWait = 60 * time.Second

// holdsWithin polls cond for up to limit and reports whether it held.
func holdsWithin(limit time.Duration, cond func() bool) bool {
	deadline := time.Now().Add(limit)
	for !cond() {
		if time.Now().After(deadline) {
			return false
		}
		time.Sleep(50 * time.Millisecond)
	}
	return true
}

// TestTakeOverRoundStopsAtCancelledContext cancels the round's context during
// the first of three owned buckets and checks that the round reads no later
// bucket's copy, and leaves each of them pending so a restart finds it still
// unsettled.
func TestTakeOverRoundStopsAtCancelledContext(t *testing.T) {
	tc := newTestCluster(t, 1, 1)
	defer tc.stop()
	cluster := clusterOf(tc, 0)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var owned []roundItem
	for _, name := range []string{"first", "second", "third"} {
		owned = append(owned, roundItem{held: heldBucket{database: testDatabase, bucket: name}, key: placementOf(testDatabase, name)})
	}
	var reads []string
	hook := func(nodeID, database, bucket string) {
		reads = append(reads, bucket)
		cancel()
	}
	takeOverBeforeReadHook.Store(&hook)
	t.Cleanup(func() { takeOverBeforeReadHook.Store(nil) })

	outcomes := make(map[heldBucket]copyOutcome)
	cluster.takeOverOwned(ctx, owned, outcomes, nil)

	if len(reads) != 1 || reads[0] != "first" {
		t.Errorf("the round read the copies of %v after its context was cancelled; want only [first]", reads)
	}
	for _, later := range owned[1:] {
		if outcome, noted := outcomes[later.held]; !noted || outcome != copyPending {
			t.Errorf("bucket %q left by a cancelled round has outcome %v (noted %v); want pending", later.held.bucket, outcome, noted)
		}
	}
}
