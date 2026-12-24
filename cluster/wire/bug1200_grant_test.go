package wire_test

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestBug1200ALaggingLeaderGrantsNoLease: the leader's state machine is held, and so is a follower's,
// when a member-state change that moves the epoch commits; the third member applies it. A leader that
// has not applied what the cluster committed grants no lease on its older epoch, to the held follower
// or to itself, so both leases lapse within step_down_ms; once the hold ends, both renew again.
func TestBug1200ALaggingLeaderGrantsNoLease(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true, NoProbes: true, RaftTimeout: time.Second, NoStallHandOver: true})
	leaderID := c.AwaitLeader(10 * time.Second)
	c.AwaitLeases(30 * time.Second)
	var held, free string
	for _, id := range c.IDs() {
		switch {
		case id == leaderID:
		case held == "":
			held = id
		default:
			free = id
		}
	}
	leader := c.Node(leaderID)
	term := leader.RaftTerm()
	epoch := c.Node(free).State().Epoch
	releaseLeader := c.HoldApply(leaderID)
	defer releaseLeader()
	releaseHeld := c.HoldApply(held)
	defer releaseHeld()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	committed := make(chan error, 1)
	go func() { committed <- leader.SetMemberStateForTest(ctx, free, "down") }()
	c.Await(free+" to apply the epoch move", 10*time.Second, func() bool { return c.Node(free).State().Epoch > epoch })
	if got := leader.State().Epoch; got != epoch {
		t.Fatalf("PRECONDITION NOT REACHED: the held leader applied epoch %d", got)
	}
	movedAt := time.Now()
	// sleep-lint:allow a fixed window, longer than step_down_ms (2 s), in which no grant may be given
	time.Sleep(3 * time.Second)
	c.AssertLeadershipHeld(leaderID, term)
	for _, id := range []string{leaderID, held} {
		for _, renewal := range c.Renewals(id) {
			if renewal.Seen.After(movedAt.Add(100 * time.Millisecond)) {
				t.Fatalf("%s's lease was renewed (%+v) by a leader that had not applied the epoch the cluster committed", id, renewal.LeaseRenewal)
			}
		}
	}
	if leader.LeaseValid() || c.Node(held).LeaseValid() {
		t.Fatalf("a lease is still valid 3 s after the epoch moved: leader %v, held follower %v", leader.LeaseValid(), c.Node(held).LeaseValid())
	}

	releaseLeader()
	releaseHeld()
	if err := <-committed; err != nil {
		t.Fatalf("the member-state change: %v", err)
	}
	c.Await("the leader to renew its own lease once it applied", 10*time.Second, func() bool {
		for _, renewal := range c.Renewals(leaderID) {
			if renewal.Own && renewal.Seen.After(movedAt) {
				return true
			}
		}
		return false
	})
}
