package harness_test

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestAHeldNodeAppliesNothingUntilReleased is the apply-lag injector: a held node's committed state
// stays where it was while the others apply new commits, its Raft log still takes them (they commit
// without it holding them back), and it catches up once released. Fewer than ten commits are made
// while it is held: HoldApply's godoc gives the limit.
func TestAHeldNodeAppliesNothingUntilReleased(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true, NoProbes: true})
	leader := c.AwaitLeader(10 * time.Second)
	c.AwaitConverged(10 * time.Second)
	var held string
	for _, id := range c.IDs() {
		if id != leader {
			held = id
			break
		}
	}
	release := c.HoldApply(held)
	frozen := c.AppliedSeq(held)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for step := range int64(3) {
		if err := c.Node(leader).SetSetting(ctx, "dead_ms", 600_000+step); err != nil {
			t.Fatalf("commit %d while %s is held: %v", step, held, err)
		}
	}
	moved := c.AppliedSeq(leader)
	if moved <= frozen {
		t.Fatalf("the leader's state_seq is %d, not past the held node's %d after three commits", moved, frozen)
	}
	// sleep-lint:allow a fixed window in which the held node must NOT apply: the check is that nothing happens
	time.Sleep(200 * time.Millisecond)
	if got := c.AppliedSeq(held); got != frozen {
		t.Fatalf("held node %s applied state_seq %d while held at %d", held, got, frozen)
	}
	release()
	release() // idempotent
	c.Await("the released node to catch up", 10*time.Second, func() bool { return c.AppliedSeq(held) >= moved })
}
