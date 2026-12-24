package harness_test

import (
	"context"
	"fmt"
	"testing"
	"time"
)

// Three lowering schedules that H2a and H2b do not run (a restart inside the window stays with
// its unit tests). Each names the rule that makes it pass and goes red when that rule is
// removed.

// TestALeaderElectedBeforeApplyingALoweringRenewsNoLeaseOfTheOldLength is schedule (a), G1's safety
// purpose: the leadership changes after a lowering commits and before the new leader applies it.
// O's state machine is held from before the lowering, so its lease settings stay at 4000 and its
// applied state shows no lowering. The leader L applies the lowering and N, anchored by L's grants,
// counts its window from them. L then stops and hands leadership to O. O's barrier cannot apply, so
// G1 keeps it from renewing anything; without G1, O's own rounds would pass G2-self (its applied
// state shows no lowering) and renew leases of the old length after N's window began to run out.
// [BREAK: remove G1 from control's grant and the renewer's own round]
func TestALeaderElectedBeforeApplyingALoweringRenewsNoLeaseOfTheOldLength(t *testing.T) {
	c, leader := loweringCluster(t)
	// The handover tries the voters in configuration order, which is creation order: O is the first
	// follower, so L hands leadership to it.
	var o, n string
	for _, id := range c.IDs() {
		switch {
		case id == leader:
		case o == "":
			o = id
		default:
			n = id
		}
	}
	releaseO := c.HoldApply(o)
	defer releaseO()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := c.Node(leader).SetSetting(ctx, "step_down_ms", loweringLoweredStepDown); err != nil {
		t.Fatalf("lowering step_down_ms to %d: %v", loweringLoweredStepDown, err)
	}
	s := c.Node(leader).State().PriorStopBoundSeq
	if s == 0 {
		t.Fatal("precondition not met: the lowering left no PriorStopBoundSeq in the leader's state")
	}
	c.Await(fmt.Sprintf("%s to be granted a lease by a leader that applied the lowering at %d", n, s), 10*time.Second, func() bool {
		for _, renewal := range c.Renewals(n) {
			if !renewal.Own && renewal.GrantStateSeq >= s {
				return true
			}
		}
		return false
	})
	if applied := c.AppliedSeq(o); applied >= s {
		t.Fatalf("precondition not met: held %s applied state_seq %d, at or after the lowering at %d", o, applied, s)
	}

	handedAt := time.Now()
	c.Stop(leader)
	if elected := c.AwaitLeader(10 * time.Second); elected != o {
		t.Fatalf("precondition not met: %s stopped and %s was elected, not %s, the follower whose state machine is held", leader, elected, o)
	}
	term := c.Node(o).RaftTerm()
	time.Sleep(loweringWindow) // sleep-lint:allow the window in which O leads with the lowering unapplied
	c.AssertLeadershipHeld(o, term)
	for _, renewal := range c.Renewals(o) {
		if renewal.Seen.After(handedAt) && renewal.StepDown > loweringLoweredStepDown*time.Millisecond {
			t.Fatalf("%s, elected with the lowering at %d logged and not applied, renewed a lease of %v (%+v)", o, s, renewal.StepDown, renewal.LeaseRenewal)
		}
	}

	releaseO()
	c.Await(fmt.Sprintf("%s to renew at step_down_ms %d once it applies", o, loweringLoweredStepDown), 10*time.Second, func() bool {
		for _, renewal := range c.Renewals(o) {
			if renewal.Seen.After(handedAt) && renewal.StepDown == loweringLoweredStepDown*time.Millisecond {
				return true
			}
		}
		return false
	})
}

// h2OwnerLeadsDownAfter is when the leading O is committed down in schedule (b): after N's window,
// which runs B_old (4100 ms) from O's apply at t0 + 2000, has ended.
const h2OwnerLeadsDownAfter = 6300 * time.Millisecond

// TestAnOwnerThatLeadsAndAppliesTheLoweringLateRenewsNoOldLeaseOnItsOwnRounds is schedule (b): the
// owner O is the leader, so no grant reaches it and its own rounds carry the safety (G2-self), with
// N's window anchored by O's grants once O applies the lowering. O's state machine is held until
// t0 + 2000 and its supervisor gated until t0 + 4000, so for two seconds O has applied the lowering
// while its lease settings are still at 4000. G2-self refuses O's own rounds then; without it O would
// renew leases of the old length until t0 + 4000, which outlive N's first serve after O is committed
// down at t0 + 6300.
// [BREAK: remove G2-self from the renewer's own round]
func TestAnOwnerThatLeadsAndAppliesTheLoweringLateRenewsNoOldLeaseOnItsOwnRounds(t *testing.T) {
	w := h2SetupOwnedBy(t, true)
	releaseO := w.c.HoldApply(w.o)
	defer releaseO()
	before := w.c.AppliedSeq(w.n)
	lowered := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		lowered <- w.c.Node(w.o).SetSetting(ctx, "step_down_ms", h2Lowered)
	}()
	w.c.Await(w.n+" to apply the lowering", 20*time.Second, func() bool {
		return w.c.Node(w.n).State().Settings.StepDownMs == h2Lowered
	})
	t0 := time.Now()
	if s := w.c.Node(w.n).State().PriorStopBoundSeq; s <= before {
		t.Fatalf("precondition not met: N's lowering history is at %d, not after %d", s, before)
	}
	time.Sleep(time.Until(t0.Add(2 * time.Second))) // sleep-lint:allow O applies the lowering at t0 + 2000, the scenario's schedule
	entered, releaseGate := w.c.GateSupervisor(w.o)
	defer releaseGate()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatalf("%s's supervisor did not reach the gate within 10 s", w.o)
	}
	releaseO()
	if err := <-lowered; err != nil {
		t.Fatalf("lowering step_down_ms to %d through the held leader: %v", h2Lowered, err)
	}
	time.Sleep(time.Until(t0.Add(4 * time.Second))) // sleep-lint:allow O's lease settings lag its apply until t0 + 4000, the scenario's schedule
	if settings, applied := w.c.Node(w.o).LeaseSettingsSeq(), w.c.AppliedSeq(w.o); settings >= applied {
		t.Fatalf("precondition not met: %s's lease settings are at %d with its supervisor gated, applied %d", w.o, settings, applied)
	}
	releaseGate()
	// O is committed down in firstServe, which may move leadership off it; the held phase is over here.
	w.c.AssertLeadershipHeld(w.leader, w.term)
	served := w.firstServe(t, t0.Add(h2OwnerLeadsDownAfter))
	w.check(t, t0, served)
}

// h2QuickDownAfter is when O is committed down in schedule (d): at once, so only the window's bound
// keeps N from serving inside O's last lease of the old length.
const h2QuickDownAfter = 200 * time.Millisecond

// TestTwoQuickLoweringsKeepTheFirstOnesBound is schedule (d): step_down_ms is lowered 4000 to 2500
// and at once to 1000 while O applies late, so the lowered window moves from the first lowering's
// seq to the second's while the first is still open. The second window must keep the first's bound
// (B 4100), not the 2600 the settings held between the two: O was last renewed for 4000 ms before
// the leader applied the first lowering, and N, holding O's slot from O's down commit at t0 + 200,
// must not serve inside that lease.
// The larger bound is kept in two places, and either alone covers this schedule: the live window
// (rememberLowering holds the next window at stopBound) and the state's history (noteStopBound keeps
// the max in PriorStopBoundMs, which adoptStopBoundHistory holds). Removing one leaves it green.
// [BREAK: hold the second window with max(epochBound, stateBound) in rememberLowering, and keep only
// the latest bound in noteStopBound]
func TestTwoQuickLoweringsKeepTheFirstOnesBound(t *testing.T) {
	w := h2Setup(t)
	releaseO := w.c.HoldApply(w.o)
	defer releaseO()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, stepDown := range []int64{2500, h2Lowered} {
		if err := w.c.Node(w.leader).SetSetting(ctx, "step_down_ms", stepDown); err != nil {
			t.Fatalf("lowering step_down_ms to %d: %v", stepDown, err)
		}
	}
	s := w.c.Node(w.leader).State().PriorStopBoundSeq
	if s == 0 {
		t.Fatal("precondition not met: the lowerings left no PriorStopBoundSeq")
	}
	t0 := w.awaitLowered(t, s)
	served := w.firstServe(t, t0.Add(h2QuickDownAfter))
	w.c.AssertLeadershipHeld(w.leader, w.term)
	releaseO()
	w.check(t, t0, served)
}
