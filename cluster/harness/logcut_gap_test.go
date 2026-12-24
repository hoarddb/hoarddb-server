package harness_test

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// cutStandInOf is the member that owns slot at one copy while victim is joining: the first of the table
// ranked without victim, as the joining member is not ranked.
func cutStandInOf(t *testing.T, c *harness.Cluster, reader, victim string, slot uint16) string {
	t.Helper()
	state := c.Node(reader).State()
	var members []cluster.Member
	for _, member := range state.Members {
		if member.ID != victim {
			members = append(members, member)
		}
	}
	state.Members = members
	copies := cluster.BuildTable(state).Copies(slot, 1)
	if len(copies) == 0 {
		t.Fatalf("SCENARIO NOT REACHED: slot %d has no owner without %s", slot, victim)
	}
	return copies[0].ID
}

// TestAJoinThatCompletesBeforeTheSampleStopsTheCut is that gap end to end. At one copy the attempt of the
// member that stands in for a joining one passes its cheap refusals and stalls; in that time the join is
// committed, the joiner seeds, a write of a slot it takes over goes through the stand-in, the joiner is
// activated and a later epoch ends the stand-in's hold. The record of that write is in the stand-in's log
// only, below the cut point, and the joiner has not read it (its reads of the other members are dropped).
// Only the stand-in's record of the slot it gave away says so, and only the checks before the first
// removal can read it now. [BREAK: the checks before the first removal read only the member-down, moving
// and handover rules]
func TestAJoinThatCompletesBeforeTheSampleStopsTheCut(t *testing.T) {
	cutJoinLayout(t, 1, func(t *testing.T, c *harness.Cluster, victim string) {
		db := uint64(c.Node(victim).State().Databases[0].ID)
		reader := otherRunning(t, c, victim)
		handed, rollers := "", map[string][]string{}
		for i := 0; i < 20_000; i++ {
			id := fmt.Sprintf("gap-%d", i)
			owner, _, err := c.Node(reader).Owner(proofCtx(t), cutJoinDatabase, replaceBucket, id)
			if err != nil {
				t.Fatalf("placing %s: %v", id, err)
			}
			switch {
			case owner != victim:
				if len(rollers[owner]) < 120 {
					rollers[owner] = append(rollers[owner], id)
				}
			case handed == "":
				handed = id
			}
		}
		slot, err := wire.PlacementOf(cutJoinDatabase, replaceBucket, handed)
		if err != nil {
			t.Fatalf("placing %s: %v", handed, err)
		}
		standIn := cutStandInOf(t, c, reader, victim, slot)
		third := otherRunning(t, c, victim, standIn)

		// A member down does not refuse a cut at one copy, so the stand-in's attempt passes its cheap
		// refusals with the future joiner down and every other member settled.
		wipeAndAwaitDown(t, c, victim)
		park := cutParkAt(t, standIn, "checked")
		running := park.startParked(t, c, "checked", victim)

		cutReplace(t, c, victim)
		c.AwaitWhileSeedingMoves(victim+" to have pulled every slot it will hold", replaceSeedStall, replaceSeedCeiling, func() bool {
			counts := c.Node(victim).SeedCounts()
			return counts.Seeding == 0 && counts.Ready > 0 && c.Node(victim).SeedingPairs() == 0
		})
		c.AwaitLeases(30 * time.Second)
		if owner, _, err := c.Node(reader).Owner(proofCtx(t), cutJoinDatabase, replaceBucket, handed); err != nil || owner != standIn {
			t.Fatalf("SCENARIO NOT REACHED: while %s is joining slot %d is owned by %q, want %s: %v", victim, slot, owner, standIn, err)
		}
		w := cutJoinWindow{c: c, victim: victim, others: []string{standIn, third}, handed: handed, standIn: standIn, slot: slot, db: db}
		// Small segments for the window's writes only: a log that rotates every kilobyte while thousands of
		// seed bits are committed slows the seeding until the leader loses its lease.
		for _, id := range w.others {
			c.SmallLogSegments(id, 1024)
		}
		w.write(t, handed, "Ada")
		w.write(t, handed, "Grace")
		report, err := c.Node(standIn).LogRetention()
		if err != nil {
			t.Fatal(err)
		}
		written := report.LastSequence
		for _, node := range w.others {
			for _, id := range rollers[node] {
				w.write(t, id, "Ada")
			}
			c.SmallLogSegments(node, cutLogSegmentBytes)
		}

		// The joiner reads nothing of the others' logs from here until the test lets it.
		for _, node := range w.others {
			c.DropChannel(victim, node, transport.ChannelData, 1<<20)
			c.DropChannel(victim, node, transport.ChannelSeed, 1<<20)
		}
		c.ActivateWhileSeedingMoves(victim, replaceSeedStall, replaceSeedCeiling)
		c.Await(standIn+" to hold the slots it hands over", 30*time.Second, func() bool { return cutSending(c, standIn, db) > 0 })
		// The epoch that ends the hold without moving the slot again: the third member committed down.
		c.Kill(third)
		c.Await(standIn+" to read "+third+" down", time.Minute, func() bool {
			row, _ := memberOf(c.Node(standIn).State(), third)
			return row.State == cluster.MemberDown
		})
		c.Await("the holds of "+standIn+" to end at the epoch that commits "+third+" down", 30*time.Second, func() bool { return cutSending(c, standIn, db) == 0 })

		if caught := c.Node(victim).HandoffHoldCounts(db).CaughtUp; caught != 0 {
			t.Fatalf("SCENARIO NOT REACHED: %s has caught up on %d slots, want none while it reads nothing of %s", victim, caught, standIn)
		}
		if state := c.Node(standIn).SlotRecordState(slot, db); state == machine.SlotAbsent {
			t.Fatalf("SCENARIO NOT REACHED: %s has no record of slot %d left", standIn, slot)
		}
		report, err = c.Node(standIn).LogRetention()
		if err != nil {
			t.Fatal(err)
		}
		below, _ := report.Retained.RemovableThrough(written - 1)
		upTo, _ := report.Retained.RemovableThrough(report.LastSequence - 1)
		if upTo <= below {
			t.Fatalf("SCENARIO NOT REACHED: the segment that holds log sequence %d is not closed (%d removable below it, %d below %d)", written, below, upTo, report.LastSequence)
		}
		before := cutLogFiles(t, c, standIn)

		park.free("checked")
		outcome := running.result(t)
		if outcome.Removed != 0 {
			t.Fatalf("the stand-in %s removed %d segments, from log sequence %d on kept (the write of %s is at or below %d and %s has not read it): %q",
				standIn, outcome.Removed, outcome.CutAt, handed, written, victim, outcome.Refusal)
		}
		cutRequireRefused(t, c, standIn, before, outcome, "on "+standIn+" with a record of slot it gave to "+victim+" that "+victim+" has not read", "log cut: not run. ", "'status seeding'")
		// Rule 5 names the first slot it finds: the given-away record, or a record still settling after the epochs.
		if !strings.Contains(outcome.Refusal, "This node still has a record of slot ") && !strings.Contains(outcome.Refusal, "more slots are not ready") && !strings.Contains(outcome.Refusal, fmt.Sprintf("Slot %d of database %s is ", slot, cutJoinDatabase)) {
			t.Fatalf("the refusal is %q, want the given-away rule's or the not-ready rule's sentence", outcome.Refusal)
		}

		// The joiner reads the stand-in's log again; once the slot is retired and gone, the cut runs and
		// the window's last write reads back through the new owner, also after it restarts.
		for _, node := range w.others {
			c.DropChannel(victim, node, transport.ChannelData, 0)
			c.DropChannel(victim, node, transport.ChannelSeed, 0)
		}
		c.Restart(third)
		last := ""
		c.Await("the cut on "+standIn+" to run once its slot has moved", 5*time.Minute, func() bool {
			// The third member was committed down; a record whose gate waits on it retires once it is back.
			if !activateIfDown(t, c, third) {
				return false
			}
			outcome := c.AttemptLogCut(standIn)
			if outcome.Refusal != last {
				last = outcome.Refusal
				t.Logf("not yet: %s", last)
			}
			return outcome.Removed > 0
		})
		cutReadsGrace(t, c, victim, handed)
		c.Kill(victim)
		c.Restart(victim)
		// A harness cluster does not ask for a returning member back (Options.JoinerActivation): the
		// restarted joiner stays committed down, holds every pair it had as the sending side of a handoff
		// to the members that took them over, and serves none until it is active again (BUG-1231).
		c.Await(victim+" to be active again after its restart", 2*time.Minute, func() bool { return activateIfDown(t, c, victim) })
		cutReadsGrace(t, c, victim, handed)
	})
}

// cutReadsGrace waits until id reads back through node with the name Grace.
func cutReadsGrace(t *testing.T, c *harness.Cluster, node, id string) {
	t.Helper()
	c.Await(id+" to read back through "+node, 2*time.Minute, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		doc, err := c.Node(node).Get(ctx, cutJoinDatabase, replaceBucket, id)
		if err != nil {
			t.Logf("not yet: reading %s through %s: %v", id, node, err)
			return false
		}
		name, _ := bson.Raw(doc.Body).Lookup("name").StringValueOK()
		return name == "Grace"
	})
}
