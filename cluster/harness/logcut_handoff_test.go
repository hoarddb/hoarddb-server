package harness_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestAnArmedCutKeepsARecordAHandoffCatchUpDidNotApply is the first condition of the quiet rule on a
// database that keeps ONE copy. Nobody is asked about such a database, so the quiet rule alone decides what its
// slots may lose. A slot of it still takes records through the copy path when it is handed over and
// its new holder catches up from the previous one, and a record appended there whose apply fails
// fences the pair without raising its appended position.
//
// Three nodes, a database at replication factor 1. A member is wiped and replaced; while it is
// joining, another member stands in for its slots and acknowledges two writes of one slot. At the
// activation the slot moves back and the returned member catches up from the stand-in: the first
// record applies, the second is appended to its log and its apply fails. Then the returned member
// cuts its log, and restarts.
// [BREAK: drop condition 1 of the quiet rule]
func TestAnArmedCutKeepsARecordAHandoffCatchUpDidNotApply(t *testing.T) {
	const attempts = 8
	for attempt := 1; attempt <= attempts; attempt++ {
		ran := false
		t.Run(fmt.Sprintf("layout%d", attempt), func(t *testing.T) {
			fault := cutInstallAdvanceFault(t)
			// No JoinerActivation: the replaced member stays joining until the test activates it.
			c := harness.NewCluster(t, 3, harness.Options{FastDetection: true, WCTimeout: 5 * time.Second})
			replaceSeed(t, c, "solo", 1, 40)
			victim, ok := bug0934Victim(t, c, "solo")
			if !ok {
				t.Skip("no follower is free of the bucket's declaration documents in this layout")
			}
			ran = true
			cutHandoffLeg(t, c, fault, victim)
		})
		if ran {
			return
		}
	}
	t.Fatalf("none of %d cluster layouts had a follower free of the bucket's declaration documents", attempts)
}

// cutHandoff is the state the handoff leg leaves: the returned member holds the slot of handed with its
// second record appended and not applied.
type cutHandoff struct {
	handed, standIn string
	fillers, later  []string
	slot            uint16
	db              uint64
	positionOn      func(node string) cluster.Position
}

func cutHandoffLeg(t *testing.T, c *harness.Cluster, fault *cutAdvanceFault, victim string) {
	t.Helper()
	h := cutHandoffWindow(t, c, fault, victim, 1024)
	outcome := c.AttemptLogCut(victim)
	if outcome.Refusal != "" {
		t.Fatalf("SCENARIO NOT REACHED: the cut on %s was refused, so it says nothing about the quiet rule: %s", victim, outcome.Refusal)
	}
	cutRequireHeldBy(t, outcome, h.slot, h.db, "on "+victim+" after a handoff catch-up whose apply failed")
	t.Logf("the cut on %s removed %d segments below log sequence %d, held by %+v", victim, outcome.Removed, outcome.CutAt, outcome.Holders)

	// The member restarts and applies the record it kept, from its own log: the stand-in holds the
	// slot no longer, so a record removed here would have been in no log at all.
	applied, written := h.positionOn(victim), h.positionOn(h.standIn)
	if !applied.Less(written) {
		t.Fatalf("SCENARIO NOT REACHED: %s holds the handed-over slot at %s and the stand-in %s at %s, want the second record unapplied", victim, applied, h.standIn, written)
	}
	fault.disarm()
	c.Kill(victim)
	c.Restart(victim)
	c.Await("the restarted "+victim+" to have applied the record its log kept", time.Minute, func() bool { return h.positionOn(victim) == written })
}

// cutHandoffWindow runs the handoff leg up to the cut: a database "solo" at one copy, victim wiped and
// replaced, two writes of one of its slots through a stand-in while it joins, its activation, and the
// catch-up whose second record is appended on victim and fails its apply. victim's log rotates every
// segmentBytes from the window's writes on: at a size below one record each record has a segment of its
// own, so the records the catch-up applies before the fenced pair's lie in segments a cut can remove.
func cutHandoffWindow(t *testing.T, c *harness.Cluster, fault *cutAdvanceFault, victim string, segmentBytes int64) cutHandoff {
	t.Helper()
	const database = "solo"
	db := cutDatabaseID(t, c, victim, database)
	other := otherRunning(t, c, victim)
	ownedBy := func(id string) string {
		owner, _, err := c.Node(other).Owner(proofCtx(t), database, replaceBucket, id)
		if err != nil {
			t.Fatalf("placing %s: %v", id, err)
		}
		return owner
	}
	slotOf := func(id string) uint16 {
		slot, err := wire.PlacementOf(database, replaceBucket, id)
		if err != nil {
			t.Fatalf("placing %s: %v", id, err)
		}
		return slot
	}
	// The ids the returned member owns again after its activation: the one whose second record fails,
	// and fillers in other slots.
	var handed string
	var fillers, later []string
	for i := 0; len(later) < 80; i++ {
		if i > 20_000 {
			t.Fatalf("SCENARIO NOT REACHED: found %d ids in slots %s owns", len(fillers)+len(later), victim)
		}
		id := fmt.Sprintf("hand-%d", i)
		switch {
		case ownedBy(id) != victim:
		case handed == "":
			handed = id
		case slotOf(id) == slotOf(handed):
		case len(fillers) < 20:
			fillers = append(fillers, id)
		default:
			later = append(later, id)
		}
	}
	slot := slotOf(handed)

	c.Await(victim+" to report its pairs", 30*time.Second, func() bool {
		for _, row := range c.Node(c.AwaitLeader(10 * time.Second)).State().SeedBitmaps {
			if row.Node == victim && uint64(row.DBID) == db {
				return true
			}
		}
		return false
	})
	wipeAndAwaitDown(t, c, victim)
	if _, err := c.Membership(c.AwaitLeader(10*time.Second)).ReplaceNode(replaceCtx(t), victim, c.Addr(victim), c.KeyID(victim), true); err != nil {
		t.Fatalf("replace-node %s --accept-loss: %v", victim, err)
	}
	if row, _ := memberOf(c.Node(c.AwaitLeader(10*time.Second)).State(), victim); row.State != cluster.MemberJoining {
		t.Fatalf("SCENARIO NOT REACHED: %s is %v right after the replace, want joining", victim, row.State)
	}
	// The replaced member pulls its slots from the stand-ins' stores. The window writes come after
	// that, so they reach it only through the catch-up of the handoff. Its log keeps the default segment
	// size until then: a log that rotates every kilobyte while thousands of seed bits are committed stalls
	// the seeding until the leader loses its lease.
	c.AwaitWhileSeedingMoves(victim+" to have pulled every slot it will hold", replaceSeedStall, replaceSeedCeiling, func() bool {
		counts := c.Node(victim).SeedCounts()
		return counts.Seeding == 0 && counts.Ready > 0 && c.Node(victim).SeedingPairs() == 0
	})
	c.AwaitLeases(30 * time.Second)
	c.SmallLogSegments(victim, segmentBytes)
	write := func(id, name string) {
		t.Helper()
		bug0834Retry(t, "writing "+id+" through its owner", func(ctx context.Context) error {
			owner, _, err := c.Node(other).Owner(ctx, database, replaceBucket, id)
			if err != nil {
				return err
			}
			_, err = c.Node(owner).Upsert(ctx, database, replaceBucket, docOf(id, name))
			return err
		})
	}
	for _, id := range fillers[:10] {
		write(id, "Ada")
	}
	standIn, _, err := c.Node(other).Owner(proofCtx(t), database, replaceBucket, handed)
	if err != nil || standIn == victim {
		t.Fatalf("SCENARIO NOT REACHED: while %s is joining its slot is owned by %q: %v", victim, standIn, err)
	}
	write(handed, "Ada")
	write(handed, "Grace")
	for _, id := range fillers[10:] {
		write(id, "Ada")
	}
	if row, _ := memberOf(c.Node(c.AwaitLeader(10*time.Second)).State(), victim); row.State != cluster.MemberJoining {
		t.Fatalf("SCENARIO NOT REACHED: %s left joining during the window (%v)", victim, row.State)
	}

	// At the activation the slot moves back. The first record of the catch-up applies, every later
	// step of the pair fails after its record was appended.
	fault.arm(slot, db, 1)
	c.ActivateWhileSeedingMoves(victim, replaceSeedStall, replaceSeedCeiling)
	c.AwaitConverged(20 * time.Second)
	c.AwaitLeases(30 * time.Second)
	c.Await("the handoff's catch-up on "+victim+" to append the second record and fail its apply", time.Minute, func() bool { return fault.failed.Load() > 0 })
	// Writes of the member's other slots, so the unapplied record is not in its log's last segment.
	for _, id := range later {
		write(id, "Ada")
	}

	positionOn := func(node string) cluster.Position {
		position, err := c.Node(node).PairPosition(proofCtx(t), database, replaceBucket, handed)
		if err != nil {
			t.Fatalf("reading the position of %s on %s: %v", handed, node, err)
		}
		return position
	}
	return cutHandoff{handed: handed, standIn: standIn, fillers: fillers, later: later, slot: slot, db: db, positionOn: positionOn}
}
