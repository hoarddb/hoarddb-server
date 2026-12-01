package server

import (
	"testing"
	"time"
)

// The shared bound (on-demand pull build doc step 3; spec §6.1, R5, F-1,
// F-2, R-1, R-4): one wait per bucket per take-over, created by the first
// waiting read under takeOver.mu and removed when the take-over ends.

// boundOf is c's stored bound for key, if any.
func boundOf(c *Cluster, key placementKey) (waitBound, bool) {
	c.takeOver.mu.Lock()
	defer c.takeOver.mu.Unlock()
	bound, stored := c.takeOver.bounds[key]
	return bound, stored
}

// TestASecondTakeOverGetsAFreshBound is F-2 and R-4: take-over 1 of a name
// ends in takeOverRound's copySettled default arm — this node is neither its
// owner nor in its set — which leaves no bound; and a read of a later epoch
// never waits on a bound of an earlier one. Guards: the default arm's delete,
// and the epoch in the bound.
func TestASecondTakeOverGetsAFreshBound(t *testing.T) {
	tc := newTestCluster(t, 3, 1)
	defer tc.stop()
	c := clusterOf(tc, 0)
	bucket := bucketNamed(t, "elsewhere", func(name string) bool {
		owner, err := c.Owner(placementOf(testDatabase, name))
		return err == nil && owner.ID != c.self.ID
	})
	key, epoch := placementOf(testDatabase, bucket), c.Epoch()
	spent := time.Now().Add(onDemandWait)
	c.takeOver.mu.Lock()
	c.takeOver.bounds[key] = waitBound{until: spent, epoch: epoch}
	c.takeOver.mu.Unlock()
	c.wakeTakeOver(testDatabase, bucket)
	if !eventually(func() bool { _, stored := boundOf(c, key); return !stored }) {
		t.Errorf("take-over 1 ended in the default arm and left its bound behind")
	}

	// A bound of epoch 1 that something left behind is not take-over 2's.
	c.takeOver.mu.Lock()
	c.takeOver.bounds[key] = waitBound{until: spent, epoch: epoch}
	c.takeOver.mu.Unlock()
	time.Sleep(10 * time.Millisecond)
	until := c.readBound(key, epoch+1)
	if !until.After(spent) {
		t.Errorf("a read at epoch %d waits until take-over 1's bound %s, want a fresh one", epoch+1, spent)
	}
	if bound, _ := boundOf(c, key); bound.epoch != epoch+1 {
		t.Errorf("the stored bound is of epoch %d, want %d", bound.epoch, epoch+1)
	}
}
