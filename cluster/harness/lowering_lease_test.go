package harness_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// The lease-path rules seen from a running ring: a
// lease's length comes from the lease settings the supervisor last noted, not from the state the
// state machine applied (the stamp, G2 and G2-self), and a new leader grants nothing before it has
// applied its term's barrier.

const (
	// loweringRaisedStepDown and loweringLoweredStepDown are the step_down_ms values the tests
	// raise to and then lower to: a lease of the old length outlives a new one by three seconds.
	loweringRaisedStepDown  = 4000
	loweringLoweredStepDown = 1000
	// loweringWindow is how long the tests watch a node whose lease settings lag a lowering.
	loweringWindow = 1500 * time.Millisecond
	// g2RefusalText is the start of the G2 refusal a follower reports when its round is refused.
	g2RefusalText = "behind the lowering of step_down_ms or heartbeat_ms at state_seq"
)

// loweringCluster forms three voters with no failure detection and step_down_ms raised to
// loweringRaisedStepDown, noted by every node's supervisor. Its tests hold applies or supervisors and
// depend on who leads, so the Raft timeout is 1 s and a held leader does not hand over.
func loweringCluster(t *testing.T) (c *harness.Cluster, leader string) {
	t.Helper()
	c = harness.NewCluster(t, 3, harness.Options{NoDetection: true, NoProbes: true, RaftTimeout: time.Second, NoStallHandOver: true})
	leader = c.AwaitLeader(10 * time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := c.Node(leader).SetSetting(ctx, "step_down_ms", loweringRaisedStepDown); err != nil {
		t.Fatalf("raising step_down_ms to %d: %v", loweringRaisedStepDown, err)
	}
	raised := c.AppliedSeq(leader)
	c.Await(fmt.Sprintf("every node to note the raise at state_seq %d", raised), 10*time.Second, func() bool {
		for _, id := range c.IDs() {
			if c.Node(id).LeaseSettingsSeq() < raised {
				return false
			}
		}
		return true
	})
	c.AwaitLeases(30 * time.Second)
	return c, leader
}

// oldLengthRenewals is every renewal of node id seen since since whose lease has the length from
// before the lowering at s and whose grantor had read a state at or after s: the renewals G2 and
// G2-self govern. A grant from a leader that had not applied s is legitimate, and the anchor
// covers it, so it is not counted.
func oldLengthRenewals(c *harness.Cluster, id string, since time.Time, s int64) []harness.Renewal {
	var old []harness.Renewal
	for _, renewal := range c.Renewals(id) {
		if renewal.Seen.Before(since) || renewal.GrantStateSeq < s {
			continue
		}
		if renewal.StepDown > loweringLoweredStepDown*time.Millisecond {
			old = append(old, renewal)
		}
	}
	return old
}

// TestALeaseIsNotRenewedOnSettingsTheSupervisorHasNotNoted: a renewal uses the settings the
// supervisor noted. Node O's supervisor is held at a gate after a step's noteState; only then is
// step_down_ms lowered 4000 to 1000, so O's state machine applies the lowering while its lease
// settings stay at 4000. Follower O: no grant of the old length reaches O, and the G2 refusal is
// reported. Leader O: O's own rounds renew nothing of the old length (G2-self). Once the gate
// opens, O renews at 1000.
func TestALeaseIsNotRenewedOnSettingsTheSupervisorHasNotNoted(t *testing.T) {
	for _, role := range []struct {
		name   string
		leader bool
	}{{"follower O", false}, {"leader O", true}} {
		t.Run(role.name, func(t *testing.T) {
			c, leader := loweringCluster(t)
			o := leader
			if !role.leader {
				for _, id := range c.IDs() {
					if id != leader {
						o = id
						break
					}
				}
			}
			c.WatchErrors(g2RefusalText)
			entered, release := c.GateSupervisor(o)
			defer release()
			select {
			case <-entered:
			case <-time.After(10 * time.Second):
				t.Fatalf("%s's supervisor did not reach the gate within 10 s", o)
			}
			lowerAt := time.Now()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			if err := c.Node(leader).SetSetting(ctx, "step_down_ms", loweringLoweredStepDown); err != nil {
				t.Fatalf("lowering step_down_ms to %d: %v", loweringLoweredStepDown, err)
			}
			s := c.Node(leader).State().PriorStopBoundSeq
			if s == 0 {
				t.Fatal("precondition not met: the lowering left no PriorStopBoundSeq in the leader's state")
			}
			c.Await(fmt.Sprintf("%s's state machine to apply the lowering at %d", o, s), 10*time.Second, func() bool { return c.AppliedSeq(o) >= s })
			if applied, settings := c.AppliedSeq(o), c.Node(o).LeaseSettingsSeq(); applied < s || settings >= s {
				t.Fatalf("precondition not met: %s applied state_seq %d and its lease settings are at %d; want applied >= %d > settings", o, applied, settings, s)
			}
			// sleep-lint:allow a fixed window in which the gated supervisor must NOT move the settings
			time.Sleep(loweringWindow)
			if settings := c.Node(o).LeaseSettingsSeq(); settings >= s {
				t.Fatalf("precondition not met: %s's lease settings moved to %d with its supervisor gated", o, settings)
			}
			if old := oldLengthRenewals(c, o, lowerAt, s); len(old) > 0 {
				t.Fatalf("%s accepted %d renewals of the old length after the lowering at %d while its lease settings were behind it; first %+v", o, len(old), s, old[0])
			}
			if !role.leader && c.ErrorsSeen(g2RefusalText) == 0 {
				t.Errorf("follower %s's rounds were not refused with the G2 text %q", o, g2RefusalText)
			}

			release()
			c.Await(fmt.Sprintf("%s to renew at step_down_ms %d", o, loweringLoweredStepDown), 10*time.Second, func() bool {
				for _, renewal := range c.Renewals(o) {
					if renewal.SettingsSeq >= s && renewal.StepDown == loweringLoweredStepDown*time.Millisecond {
						return true
					}
				}
				return false
			})
		})
	}
}

// TestALeaderGrantsNoLeaseBeforeItsTermBarrierIsApplied: a leader grants a lease, and renews its
// own, only once it has applied its term's barrier, so a leader that grants has applied every
// lowering committed before its term. Both followers' state machines are held, one command is
// committed that they log and cannot apply, the leader is killed, and whichever follower is
// elected cannot apply its barrier: no node renews until the holds are released, and then both do.
func TestALeaderGrantsNoLeaseBeforeItsTermBarrierIsApplied(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true, NoProbes: true, RaftTimeout: time.Second, NoStallHandOver: true})
	old := c.AwaitLeader(10 * time.Second)
	c.AwaitLeases(30 * time.Second)
	var survivors []string
	var releases []func()
	for _, id := range c.IDs() {
		if id != old {
			survivors = append(survivors, id)
			releases = append(releases, c.HoldApply(id))
		}
	}
	defer func() {
		for _, release := range releases {
			release()
		}
	}()
	// A command the survivors log but cannot apply: the barrier of the next term waits behind it.
	// With nothing unapplied the barrier would apply at once, held or not.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := c.Node(old).SetSetting(ctx, "dead_ms", 600_001); err != nil {
		t.Fatalf("committing a command the held survivors cannot apply: %v", err)
	}
	c.Kill(old)
	elected := c.AwaitLeader(10 * time.Second)
	electedAt := time.Now()
	term := c.Node(elected).RaftTerm()
	// sleep-lint:allow a fixed window in which a survivor must NOT renew: the check is that nothing happens
	time.Sleep(time.Second)
	c.AssertLeadershipHeld(elected, term)
	for _, id := range survivors {
		for _, renewal := range c.Renewals(id) {
			if renewal.Seen.After(electedAt) {
				t.Fatalf("%s renewed its lease (%+v) after %s was elected with its term's barrier unapplied", id, renewal.LeaseRenewal, elected)
			}
		}
	}
	for _, release := range releases {
		release()
	}
	for _, id := range survivors {
		c.Await(id+" to renew once the barrier applies", 10*time.Second, func() bool {
			for _, renewal := range c.Renewals(id) {
				if renewal.Seen.After(electedAt) {
					return true
				}
			}
			return false
		})
	}
}
