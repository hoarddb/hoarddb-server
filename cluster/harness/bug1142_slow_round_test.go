package harness_test

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestAFollowerKeepsItsLeaseThroughARoundOfThreeAndAHalfHeartbeats is BUG-1142. Every LEASE_REQ the
// follower writes is delayed by three and a half heartbeats, so each renewal round runs past the
// tick-gap bound (three heartbeats). The renewer must keep ticking on the lease clock while the
// round is in flight: a slow peer is not a pause of this process, and the grant's own round trip
// already shortens the lease it gives. The follower keeps its lease and writes no lapse line. A
// renewer whose next tick waits for the round lapses on cause=tick_gap after the first slow round.
func TestAFollowerKeepsItsLeaseThroughARoundOfThreeAndAHalfHeartbeats(t *testing.T) {
	c := renewalClusterWith(t, harness.Options{NoDetection: true, NoProbes: true, CaptureLog: true})
	leader := c.AwaitLeader(10 * time.Second)
	follower := otherThan(c, leader)
	node := c.Node(follower)

	slowRound := renewalTickGap + renewalHeartbeatMs*time.Millisecond/2
	c.DelayChannel(follower, leader, transport.ChannelControl, slowRound)
	defer c.DelayChannel(follower, leader, transport.ChannelControl, 0)

	// Six slow rounds; the first starts at most one heartbeat after the delay is set.
	watchFor := 6*slowRound + renewalTickGap
	until := time.Now().Add(watchFor)
	invalid := 0
	for time.Now().Before(until) {
		if !node.LeaseValid() {
			invalid++
		}
		time.Sleep(10 * time.Millisecond) // sleep-lint:allow the sampling interval of a fixed observation window, not a wait for a condition
	}
	c.DelayChannel(follower, leader, transport.ChannelControl, 0)
	if line := findLapseLine(c, follower, "cause=tick_gap"); line != "" {
		t.Errorf("follower %s lapsed on the tick gap while its rounds took %v (bound %v): %s", follower, slowRound, renewalTickGap, line)
	}
	if invalid > 0 {
		t.Errorf("follower %s reported no valid lease at %d samples during %v of %v rounds", follower, invalid, watchFor, slowRound)
	}
}
