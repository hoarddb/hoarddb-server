package harness_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// bug1201LeaseBound is how long, after the stalled node has been made leader, the two healthy
// nodes get to hold a lease again without the hold being released: the stall handover's own wait
// (five refused rounds and a cooldown) plus the successor's election and first grants, with slack
// for a loaded host.
const bug1201LeaseBound = 15 * time.Second

// TestBug1201AStalledLeaderDoesNotLeaveTheRingWithoutLeases: a voter whose state machine is held
// is made leader after a command it did not apply. It grants no lease, and leadership must then
// move to a voter that can, so both healthy nodes hold a lease again while the hold is still in
// force.
func TestBug1201AStalledLeaderDoesNotLeaveTheRingWithoutLeases(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true, NoProbes: true, CaptureLog: true})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	first := c.AwaitLeader(10 * time.Second)
	if err := c.Node(first).SetSetting(ctx, "heartbeat_ms", renewalHeartbeatMs); err != nil {
		t.Fatalf("committing heartbeat_ms %d: %v", renewalHeartbeatMs, err)
	}
	c.AwaitConverged(10 * time.Second)
	c.AwaitLeases(30 * time.Second)

	var stalled string
	var healthy []string
	for _, id := range c.IDs() {
		if id != first && stalled == "" {
			stalled = id
			continue
		}
		healthy = append(healthy, id)
	}
	release := c.HoldApply(stalled)
	defer release()
	if err := c.Node(first).SetSetting(ctx, "dead_ms", 600_002); err != nil {
		t.Fatalf("committing a command the held node does not apply: %v", err)
	}
	c.MoveLeader(stalled)
	movedAt := time.Now()
	// Leases granted before the move run out step_down_ms later (plus a round in flight); only a
	// lease held after that was granted since the move.
	time.Sleep(renewalStepDown + 2*renewalHeartbeatMs*time.Millisecond) // sleep-lint:allow the old leases must run out first; the test then observes

	c.Await(fmt.Sprintf("both healthy nodes %v to hold a lease within %v of %s leading, hold still on", healthy, bug1201LeaseBound, stalled),
		bug1201LeaseBound, func() bool {
			for _, id := range healthy {
				if !c.Node(id).LeaseValid() {
					return false
				}
			}
			return true
		})
	var leader string
	for _, id := range c.Running() {
		if c.Node(id).IsLeader() {
			leader = id
		}
	}
	t.Logf("%s was made leader while held; both healthy nodes held a lease %v later; leader now %q; log: %q",
		stalled, time.Since(movedAt).Round(time.Millisecond), leader, c.LogLines())
	if c.Node(stalled).IsLeader() {
		t.Fatalf("%s, still held, leads while the healthy nodes hold leases", stalled)
	}
}
