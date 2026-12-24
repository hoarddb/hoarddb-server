package harness_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestReplaceStandInLogCutBelowCatchUpStartReseedsOrServes: at one copy, the member that owns a slot while
// another is joining cuts its log past the slot's records. The returned owner's catch-up is answered
// LOG_BELOW_HORIZON, the pair is reset, and no copy is left to seed it from. The owner must seed the pair
// from the member its catch-up chose (the stand-in, a retired holder with an intact range) and serve the
// window's last write, not reset and queue a seed with no source for ever (BUG-1195).
// [BREAK: drop the entry lookup from seedSources]
func TestReplaceStandInLogCutBelowCatchUpStartReseedsOrServes(t *testing.T) {
	cutJoinLayout(t, 1, horizonReseedLeg(false))
}

// TestReplaceStandInRestartedAfterItRetiredStillSeedsTheOwner is the same scenario with the stand-in
// restarted after it retired the slot and before the owner's seed. Its range is whole, and the record it
// reloads must still say so, or it refuses every pull (reason 4) and nothing serves the slot (BUG-1198).
// [BREAK: drop the RestoreRetiredIntact call from reconcileSlotFrom]
func TestReplaceStandInRestartedAfterItRetiredStillSeedsTheOwner(t *testing.T) {
	cutJoinLayout(t, 1, horizonReseedLeg(true))
}

// horizonReseedLeg is the horizon reset of BUG-1195 as a cutJoinLayout leg. restartStandIn restarts the
// stand-in once it has retired the slot, while the victim cannot pull from it yet.
func horizonReseedLeg(restartStandIn bool) func(t *testing.T, c *harness.Cluster, victim string) {
	return func(t *testing.T, c *harness.Cluster, victim string) {
		w := cutOpenJoinWindow(t, c, victim)
		third := ""
		for _, id := range w.others {
			if id != w.standIn {
				third = id
			}
		}
		if third == "" {
			t.Fatalf("SCENARIO NOT REACHED: no member besides %s and %s to ask for positions", victim, w.standIn)
		}

		ctx := proofCtx(t)
		standInPos, err := c.Node(third).PositionOn(ctx, w.standIn, w.slot, w.db)
		if err != nil {
			t.Fatalf("asking %s for its position of slot %d: %v", w.standIn, w.slot, err)
		}
		victimPos, err := c.Node(third).PositionOn(ctx, victim, w.slot, w.db)
		if err != nil {
			t.Fatalf("asking %s for its position of slot %d: %v", victim, w.slot, err)
		}
		if !victimPos.AppliedPos.Less(standInPos.AppliedPos) {
			t.Fatalf("SCENARIO NOT REACHED: %s is at %s for slot %d, not behind %s at %s", victim, victimPos.AppliedPos, w.slot, w.standIn, standInPos.AppliedPos)
		}

		for _, node := range w.others {
			c.DropChannel(victim, node, transport.ChannelData, 1<<20)
		}
		c.ActivateWhileSeedingMoves(victim, replaceSeedStall, replaceSeedCeiling)
		c.Await(w.standIn+" to hold the slots it hands to "+victim, 30*time.Second, func() bool {
			counts := c.Node(w.standIn).HandoffHoldCounts(w.db)
			return counts.Held-counts.Awaiting > 0
		})

		report, err := c.Node(w.standIn).LogRetention()
		if err != nil {
			t.Fatalf("reading the log figures of %s: %v", w.standIn, err)
		}
		// One past the tail leaves only the segment still being written.
		if err := c.TruncateLogBelow(w.standIn, report.LastSequence+1); err != nil {
			t.Fatalf("cutting the log of %s: %v", w.standIn, err)
		}
		report, err = c.Node(w.standIn).LogRetention()
		if err != nil {
			t.Fatalf("reading the log figures of %s after the cut: %v", w.standIn, err)
		}
		if report.Retained.FirstSequence <= standInPos.AppliedCursor {
			t.Fatalf("SCENARIO NOT REACHED: the log of %s starts at %d, at or below its record of slot %d at %d", w.standIn, report.Retained.FirstSequence, w.slot, standInPos.AppliedCursor)
		}
		// The victim applies the activation's epoch a moment after Activate returns.
		// sleep-lint:allow polls with a deadline for the victim to apply an epoch the harness cannot signal
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(50 * time.Millisecond) {
			owner, known := c.Node(victim).OwnerOfSlot(w.slot, w.db)
			if known && owner == victim {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("SCENARIO NOT REACHED: %s sees the owner of slot %d as %q (known %v), want itself", victim, w.slot, owner, known)
			}
		}

		// keepStandIn runs at every look of the waits below. Without a restart it does nothing.
		keepStandIn := func() {}
		if restartStandIn {
			restartRetiredStandIn(t, c, w)
			keepStandIn = func() { activateIfDown(t, c, w.standIn) }
		}

		// Every pull of the victim has ended (its activation needed that), so any seed byte it applies from
		// here on is the reset slot's, and only the stand-in has that slot's range.
		seededBefore := c.Node(victim).SeedCounts().BytesTotal
		c.WatchErrors("before HANDOFF_READY")
		for _, node := range w.others {
			c.DropChannel(victim, node, transport.ChannelData, 0)
		}
		c.Await("the horizon reset to be reported on "+victim, 2*time.Minute, func() bool {
			keepStandIn()
			return c.ErrorsSeen("before HANDOFF_READY") >= 1
		})

		c.Await("the window's last write to read back through "+victim, replaceSeedStall, func() bool {
			keepStandIn()
			readCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			doc, err := c.Node(victim).Get(readCtx, cutJoinDatabase, replaceBucket, w.handed)
			if err != nil {
				t.Logf("not yet: reading %s through %s: %v", w.handed, victim, err)
				return false
			}
			name, _ := bson.Raw(doc.Body).Lookup("name").StringValueOK()
			return name == "Grace"
		})
		if seededAfter := c.Node(victim).SeedCounts().BytesTotal; seededAfter <= seededBefore {
			t.Fatalf("%s served the write without pulling a seed of slot %d (seed bytes %d before, %d after): the seed did not come from %s, the member the catch-up chose", victim, w.slot, seededBefore, seededAfter, w.standIn)
		}
	}
}

// restartRetiredStandIn waits for the stand-in to retire the slot it handed over, then kills and restarts
// it. The cluster must run version 8, the level from which a retired record keeps its whole-range bit.
func restartRetiredStandIn(t *testing.T, c *harness.Cluster, w cutJoinWindow) {
	t.Helper()
	if version := c.Node(w.standIn).State().ClusterVersion; version < 8 {
		t.Fatalf("SCENARIO NOT REACHED: the cluster runs version %d, want 8 or later", version)
	}
	c.Await(fmt.Sprintf("%s to retire slot %d", w.standIn, w.slot), 2*time.Minute, func() bool {
		return c.Node(w.standIn).SlotRecordState(w.slot, w.db) == machine.SlotRetired
	})
	c.Kill(w.standIn)
	c.Restart(w.standIn)
	c.Await(w.standIn+" to be committed active after its restart", time.Minute, func() bool {
		return activateIfDown(t, c, w.standIn)
	})
	if state := c.Node(w.standIn).SlotRecordState(w.slot, w.db); state != machine.SlotRetired {
		t.Fatalf("SCENARIO NOT REACHED: after its restart %s holds slot %d as %v, want retired", w.standIn, w.slot, state)
	}
}

// activateIfDown makes the restarted stand-in's activation ask for it and reports whether the leader
// holds it active. The fast detector can commit a restarted node down at any moment of the waits that
// follow its restart, not only before Restart returns. A server that is back asks the leader to activate
// it; this harness holds that ask (Options.JoinerActivation is off, and setting it would also activate
// the victim before the window write), so every wait after the restart calls this. A stand-in left down
// is a holder the victim's handoff waits for, which stalls the test, not the product.
func activateIfDown(t *testing.T, c *harness.Cluster, standIn string) bool {
	t.Helper()
	leader := ""
	for _, id := range c.Running() {
		if c.Node(id).IsLeader() {
			leader = id
			break
		}
	}
	if leader == "" {
		return false
	}
	state := c.Node(leader).State()
	if !memberIs(state, standIn, cluster.MemberDown) {
		return memberIs(state, standIn, cluster.MemberActive)
	}
	activateCtx, cancelActivate := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelActivate()
	if err := c.Node(leader).Activate(activateCtx, standIn); err != nil {
		t.Logf("asking %s to activate the restarted stand-in %s: %v (asked again)", leader, standIn, err)
	}
	return false
}
