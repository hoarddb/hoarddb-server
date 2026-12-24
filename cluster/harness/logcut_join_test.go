package harness_test

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// cutJoinWindow is a cluster in the window a joining member opens: the member has pulled every slot it
// will hold from the stores of the members standing in for it, and the stand-ins have acknowledged
// writes of those slots since. Those writes are in no store the joining member read: it gets them at
// its activation, from the stand-ins' logs.
type cutJoinWindow struct {
	c       *harness.Cluster
	victim  string   // the member that is joining
	others  []string // the members standing in for it
	handed  string   // an id of a slot the victim owns once it is active, written twice in the window
	standIn string   // the member that owns that slot during the window
	slot    uint16
	db      uint64
}

const cutJoinDatabase = "solo"

// cutOpenJoinWindow replaces victim on an empty directory in a cluster whose database keeps rf copies,
// waits until it has pulled its slots, and writes the window's records: two of one slot the victim will
// own, and enough of the other members' own slots that each of their logs has several segments after them.
func cutOpenJoinWindow(t *testing.T, c *harness.Cluster, victim string) cutJoinWindow {
	t.Helper()
	w := cutJoinWindow{c: c, victim: victim, db: uint64(c.Node(victim).State().Databases[0].ID)}
	other := otherRunning(t, c, victim)
	rollers := map[string][]string{}
	for i := 0; i < 20_000; i++ {
		id := fmt.Sprintf("join-%d", i)
		owner, _, err := c.Node(other).Owner(proofCtx(t), cutJoinDatabase, replaceBucket, id)
		if err != nil {
			t.Fatalf("placing %s: %v", id, err)
		}
		switch {
		case owner != victim:
			if len(rollers[owner]) < 120 {
				rollers[owner] = append(rollers[owner], id)
			}
		case w.handed == "":
			w.handed = id
		}
	}
	slot, err := wire.PlacementOf(cutJoinDatabase, replaceBucket, w.handed)
	if err != nil {
		t.Fatalf("placing %s: %v", w.handed, err)
	}
	w.slot = slot

	c.Await(victim+" to report its pairs", 30*time.Second, func() bool {
		for _, row := range c.Node(c.AwaitLeader(10 * time.Second)).State().SeedBitmaps {
			if row.Node == victim && uint64(row.DBID) == w.db {
				return true
			}
		}
		return false
	})
	wipeAndAwaitDown(t, c, victim)
	if _, err := c.Membership(c.AwaitLeader(10*time.Second)).ReplaceNode(replaceCtx(t), victim, c.Addr(victim), c.KeyID(victim), true); err != nil {
		t.Fatalf("replace-node %s --accept-loss: %v", victim, err)
	}
	c.AwaitWhileSeedingMoves(victim+" to have pulled every slot it will hold", replaceSeedStall, replaceSeedCeiling, func() bool {
		counts := c.Node(victim).SeedCounts()
		return counts.Seeding == 0 && counts.Ready > 0 && c.Node(victim).SeedingPairs() == 0
	})
	c.AwaitLeases(30 * time.Second)
	w.standIn, _, err = c.Node(other).Owner(proofCtx(t), cutJoinDatabase, replaceBucket, w.handed)
	if err != nil || w.standIn == victim {
		t.Fatalf("SCENARIO NOT REACHED: while %s is joining its slot is owned by %q: %v", victim, w.standIn, err)
	}
	for _, id := range c.Running() {
		if id != victim {
			w.others = append(w.others, id)
			c.SmallLogSegments(id, 1024)
		}
	}
	w.write(t, w.handed, "Ada")
	w.write(t, w.handed, "Grace")
	for _, node := range w.others {
		for _, id := range rollers[node] {
			w.write(t, id, "Ada")
		}
	}
	if row, _ := memberOf(c.Node(c.AwaitLeader(10*time.Second)).State(), victim); row.State != cluster.MemberJoining {
		t.Fatalf("SCENARIO NOT REACHED: %s is %v after the window's writes, want joining", victim, row.State)
	}
	if state := c.Node(victim).SlotRecordState(w.slot, w.db); state != machine.SlotReady {
		t.Fatalf("SCENARIO NOT REACHED: the joining %s holds slot %d as %v, want a ready record it pulled before the window's writes", victim, w.slot, state)
	}
	return w
}

// write upserts id through its owner of the moment, retrying while the cluster settles.
func (w cutJoinWindow) write(t *testing.T, id, name string) {
	t.Helper()
	bug0834Retry(t, "writing "+id+" through its owner", func(ctx context.Context) error {
		owner, _, err := w.c.Node(w.others[0]).Owner(ctx, cutJoinDatabase, replaceBucket, id)
		if err != nil {
			return err
		}
		_, err = w.c.Node(owner).Upsert(ctx, cutJoinDatabase, replaceBucket, docOf(id, name))
		return err
	})
}

// cutJoining is the sentence of a cut that found member joining.
func cutJoining(member string) string {
	return "log cut: not run. Node " + member + " is joining"
}

// cutJoinLayout runs leg on the first of eight cluster layouts in which a follower holds none of the
// bucket's declaration documents, so the follower can be wiped and replaced.
func cutJoinLayout(t *testing.T, rf int, leg func(t *testing.T, c *harness.Cluster, victim string)) {
	t.Helper()
	const attempts = 8
	for attempt := 1; attempt <= attempts; attempt++ {
		ran := false
		t.Run(fmt.Sprintf("layout%d", attempt), func(t *testing.T) {
			c := harness.NewCluster(t, 3, harness.Options{FastDetection: true, WCTimeout: 5 * time.Second})
			replaceSeed(t, c, cutJoinDatabase, rf, 40)
			victim, ok := bug0934Victim(t, c, cutJoinDatabase)
			if !ok {
				t.Skip("no follower is free of the bucket's declaration documents in this layout")
			}
			ran = true
			leg(t, c, victim)
		})
		if ran {
			return
		}
	}
	t.Fatalf("none of %d cluster layouts had a follower free of the bucket's declaration documents", attempts)
}

// TestACutWaitsWhileAMemberIsJoining: a member that is joining is in no copy set, so the walk asks it
// nothing, and at one copy the walk asks nobody. It still holds ready records of the slots it will own,
// pulled from the stand-ins' stores, and what the stand-ins acknowledged since reaches it only from
// their logs when it is activated. A stand-in that cut its log in that window left the member with a
// slot it could not bring level. So no node cuts while a member is joining, at any replication factor,
// and the refusal is one of those read from memory. Once the member is active it is no longer joining,
// and the stand-ins hold the slots they hand over to it: no node cuts while it is handing a slot over
// either. When the slots have moved the same cut runs, and the window's last write reads
// back through the member.
// [BREAK: drop the joining member from the cheap refusals] [BREAK: drop the slots being handed over]
func TestACutWaitsWhileAMemberIsJoining(t *testing.T) {
	for _, rf := range []int{1, 2} {
		t.Run(fmt.Sprintf("replication factor %d", rf), func(t *testing.T) {
			cutJoinLayout(t, rf, func(t *testing.T, c *harness.Cluster, victim string) {
				w := cutOpenJoinWindow(t, c, victim)
				var stages []string
				restore := wire.SetLogCutHookForTest(func(id, stage string) { stages = append(stages, id+" "+stage) })
				defer restore()
				for _, node := range w.others {
					before := cutLogFiles(t, c, node)
					outcome := c.AttemptLogCut(node)
					cutRequireRefused(t, c, node, before, outcome, "on "+node+" with "+victim+" joining and holding ready records", cutJoining(victim), "It runs by itself when "+victim+" is active and its slots have moved", "'nodes'")
				}
				restore()
				if len(stages) != 0 {
					t.Fatalf("the attempts with %s joining sampled the pairs (stages %v): the refusal must be one of those read from memory", victim, stages)
				}

				// The member is active and cannot yet read the other members' logs: the slot it takes over is
				// held on both sides, and the stand-in still does not cut.
				for _, node := range w.others {
					c.DropChannel(victim, node, transport.ChannelData, 1<<20)
				}
				c.ActivateWhileSeedingMoves(victim, replaceSeedStall, replaceSeedCeiling)
				c.Await(w.standIn+" to hold the slots "+victim+" takes over from it", 30*time.Second, func() bool {
					return c.Node(w.standIn).HandoffHoldCounts(w.db).Held > 0
				})
				before := cutLogFiles(t, c, w.standIn)
				restore = wire.SetLogCutHookForTest(func(id, stage string) { stages = append(stages, id+" "+stage) })
				defer restore()
				outcome := c.AttemptLogCut(w.standIn)
				restore()
				if len(stages) != 0 {
					t.Fatalf("the attempt with slots being handed over sampled the pairs (stages %v): the refusal must be one of those read from memory", stages)
				}
				if held := c.Node(w.standIn).HandoffHoldCounts(w.db).Held; held == 0 {
					t.Fatalf("SCENARIO NOT REACHED: %s holds no slot for a change of owner after its attempt, while %s cannot reach the other members' logs", w.standIn, victim)
				}
				cutRequireRefused(t, c, w.standIn, before, outcome, "on "+w.standIn+" while "+victim+" has not caught up to the slots it took over",
					"This node is handing ", " of database "+cutJoinDatabase+" to node "+victim, "and a slot's new owner is brought level from this node's log", "It runs by itself when the slots have been handed over", "'nodes'")
				for _, node := range w.others {
					c.DropChannel(victim, node, transport.ChannelData, 0)
				}

				for _, node := range w.others {
					var outcome wire.LogCutOutcome
					c.AwaitWhileSeedingMoves("the cut on "+node+" to run once "+victim+" is active", replaceSeedStall, replaceSeedCeiling, func() bool {
						outcome = c.AttemptLogCut(node)
						return outcome.Removed > 0
					})
				}
				c.Await("the window's last write to read back through "+victim, 2*time.Minute, func() bool {
					ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					doc, err := c.Node(victim).Get(ctx, cutJoinDatabase, replaceBucket, w.handed)
					if err != nil {
						t.Logf("not yet: reading %s through %s: %v", w.handed, victim, err)
						return false
					}
					name, _ := bson.Raw(doc.Body).Lookup("name").StringValueOK()
					if name != "Grace" {
						t.Logf("not yet: %s reads back through %s with the name %q", w.handed, victim, name)
					}
					return name == "Grace"
				})
			})
		})
	}
}

// TestAMemberThatStartsJoiningAfterTheWalkStopsTheCut: the members are read again immediately before the
// first removal. A member whose replacement was committed after the cheap refusals passed is joining
// by then, and nothing is removed. [BREAK: drop the joining member from the checks before the first removal]
func TestAMemberThatStartsJoiningAfterTheWalkStopsTheCut(t *testing.T) {
	cutJoinLayout(t, 1, func(t *testing.T, c *harness.Cluster, victim string) {
		node := otherRunning(t, c, victim)
		c.SmallLogSegments(node, 1024)
		wipeAndAwaitDown(t, c, victim)
		own := 0
		for i := 0; own < 120 && i < 20_000; i++ {
			id := fmt.Sprintf("late-%d", i)
			owner, _, err := c.Node(node).Owner(proofCtx(t), cutJoinDatabase, replaceBucket, id)
			if err != nil || owner != node {
				continue
			}
			bug0834Retry(t, "writing "+id, func(ctx context.Context) error {
				_, err := c.Node(node).Upsert(ctx, cutJoinDatabase, replaceBucket, docOf(id, "Ada"))
				return err
			})
			own++
		}
		before := cutLogFiles(t, c, node)

		var stages []string
		restore := wire.SetLogCutHookForTest(func(id, stage string) {
			if id != node {
				return
			}
			stages = append(stages, stage)
			if stage != "walked" {
				return
			}
			if _, err := c.Membership(c.AwaitLeader(10*time.Second)).ReplaceNode(replaceCtx(t), victim, c.Addr(victim), c.KeyID(victim), true); err != nil {
				t.Errorf("replace-node %s --accept-loss: %v", victim, err)
			}
			c.Await(node+" to have applied that "+victim+" is joining", 30*time.Second, func() bool {
				row, _ := memberOf(c.Node(node).State(), victim)
				return row.State == cluster.MemberJoining
			})
		})
		defer restore()
		outcome := c.AttemptLogCut(node)
		restore()
		if !slices.Contains(stages, "walked") {
			t.Fatalf("SCENARIO NOT REACHED: the attempt stopped before the walk passed (stages %v): %s", stages, outcome.Refusal)
		}
		cutRequireRefused(t, c, node, before, outcome, "with "+victim+" joining since the walk", cutJoining(victim))
	})
}

// TestACutWaitsWhileTheNodeKeepsARecordOfASlotItGaveAway: the hold on a slot a node hands over ends at the
// next ring epoch, whatever that epoch is about, and not when the new owner is level. Here a third member
// is committed down right after the activation: the stand-in's holds end, the pass that retires its record
// of the slot has not run, and the new owner has read nothing of its log. The record is what says the
// slot was this node's and is not any more, so a node that keeps a ready record of a slot whose copy set
// it is not in does not cut, and once the pass has run the record's state refuses instead. [BREAK: pass over a ready record of a slot outside this node's copy set]
func TestACutWaitsWhileTheNodeKeepsARecordOfASlotItGaveAway(t *testing.T) {
	const attempts = 8
	for attempt := 1; attempt <= attempts; attempt++ {
		ran := false
		t.Run(fmt.Sprintf("layout%d", attempt), func(t *testing.T) {
			var parked atomic.Pointer[string]
			release := make(chan struct{})
			letGo := sync.OnceFunc(func() { close(release) })
			defer letGo()
			c := harness.NewCluster(t, 3, harness.Options{FastDetection: true, WCTimeout: 5 * time.Second,
				// The stand-in's seeding driver is parked, so its record of the slot stays ready.
				BeforeSeedPass: func(ctx context.Context, id string, _ uint64) {
					if node := parked.Load(); node == nil || *node != id {
						return
					}
					select {
					case <-release:
					case <-ctx.Done():
					}
				}})
			replaceSeed(t, c, cutJoinDatabase, 1, 40)
			victim, ok := bug0934Victim(t, c, cutJoinDatabase)
			if !ok {
				t.Skip("no follower is free of the bucket's declaration documents in this layout")
			}
			ran = true
			w := cutOpenJoinWindow(t, c, victim)
			sending := func() int {
				counts := c.Node(w.standIn).HandoffHoldCounts(w.db)
				return counts.Held - counts.Awaiting
			}
			for _, node := range w.others {
				c.DropChannel(victim, node, transport.ChannelData, 1<<20)
				c.DropChannel(victim, node, transport.ChannelSeed, 1<<20)
			}
			parked.Store(&w.standIn)
			c.ActivateWhileSeedingMoves(victim, replaceSeedStall, replaceSeedCeiling)
			c.Await(w.standIn+" to hold the slots it hands over", 30*time.Second, func() bool { return sending() > 0 })

			third := w.others[0]
			if third == w.standIn {
				third = w.others[1]
			}
			c.Kill(third)
			c.Await(w.standIn+" to read "+third+" down", time.Minute, func() bool {
				row, _ := memberOf(c.Node(w.standIn).State(), third)
				return row.State == cluster.MemberDown
			})
			c.Await("the holds of "+w.standIn+" to end at the epoch that commits "+third+" down", 30*time.Second, func() bool { return sending() == 0 })
			if state := c.Node(w.standIn).SlotRecordState(w.slot, w.db); state != machine.SlotReady {
				t.Fatalf("SCENARIO NOT REACHED: the record of slot %d on %s is %v, want ready while its seeding driver is parked", w.slot, w.standIn, state)
			}

			before := cutLogFiles(t, c, w.standIn)
			var stages []string
			restore := wire.SetLogCutHookForTest(func(id, stage string) { stages = append(stages, id+" "+stage) })
			defer restore()
			outcome := c.AttemptLogCut(w.standIn)
			restore()
			if held := sending(); held != 0 {
				t.Fatalf("SCENARIO NOT REACHED: %s holds %d slots it hands over after its attempt, want the attempt judged with none", w.standIn, held)
			}
			cutRequireRefused(t, c, w.standIn, before, outcome, "on "+w.standIn+" with no hold and a ready record of a slot it gave to "+victim,
				"log cut: not run. This node still has a record of slot ", " of database "+cutJoinDatabase+", which belongs to node "+victim+" now", "'status seeding'")
			if len(stages) != 0 {
				t.Fatalf("the attempt sampled the pairs (stages %v): the refusal must be one of those read from memory", stages)
			}

			// The pass runs and the record leaves ready while the new owner still has read nothing: the cut
			// stays refused, now on the record's state. No read is judged here: the member that is down
			// holds the bucket's declaration.
			letGo()
			c.Await("the record of the slot on "+w.standIn+" to leave ready", time.Minute, func() bool {
				return c.Node(w.standIn).SlotRecordState(w.slot, w.db) != machine.SlotReady
			})
			outcome = c.AttemptLogCut(w.standIn)
			state := c.Node(w.standIn).SlotRecordState(w.slot, w.db)
			if caught := c.Node(victim).HandoffHoldCounts(w.db).CaughtUp; caught != 0 || state == machine.SlotAbsent {
				t.Fatalf("SCENARIO NOT REACHED: after the pass %s has caught up on %d slots and the record on %s is %v, want none caught up and a record", victim, caught, w.standIn, state)
			}
			cutRequireRefused(t, c, w.standIn, before, outcome, "on "+w.standIn+" once its record of the slot is "+fmt.Sprint(state)+" and "+victim+" has read nothing",
				"log cut: not run. Slot ", " on this node", "'status seeding'")
		})
		if ran {
			return
		}
	}
	t.Fatalf("none of %d cluster layouts had a follower free of the bucket's declaration documents", attempts)
}
