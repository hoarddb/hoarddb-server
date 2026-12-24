package harness_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/transport"
)

// BUG-0842 and the BUG-0834 remainder: the promotion rule (Handoff.holdersOf) asks a member
// outside a copy set only while its committed SEEDED bit is set. A copy that serves and is
// counted for writes before its bit commits, and is then dropped by an activation, is never
// asked: the owner killed before the joiner catches up takes the acknowledged writes with it.
// These tests hold one copy's seed reports (Node.HoldSeedReports), which stretches the two
// seconds between a copy turning ready and its bit committing to as long as the test needs.

// bug0842HasBit reports whether node's committed SEEDED bit for slot of db is set in state.
func bug0842HasBit(state cluster.ClusterState, node string, db uint64, slot uint16) bool {
	for _, row := range state.SeedBitmaps {
		if row.Node == node && row.DBID == int64(db) {
			on, err := machine.Bit(row.Bits, slot)
			return err == nil && on
		}
	}
	return false
}

// bug0842Activated is state with joiner ranked: the table its activation commits.
func bug0842Activated(state cluster.ClusterState, joiner string) cluster.ClusterState {
	after := state
	after.Members = slices.Clone(state.Members)
	for i := range after.Members {
		if after.Members[i].ID == joiner {
			after.Members[i].State = cluster.MemberActive
		}
	}
	return after
}

// bug0842JoinerReported is true when the joiner has a committed bit for every pair of db it
// will hold at its activation: the joiner's own half of the gate, read from committed state.
func bug0842JoinerReported(state cluster.ClusterState, joiner string, db uint64, rf int) bool {
	table := cluster.BuildTable(bug0842Activated(state, joiner))
	for slot := range uint16(storage.SlotCount) {
		if slices.ContainsFunc(table.Copies(slot, rf), func(m cluster.Member) bool { return m.ID == joiner }) &&
			!bug0842HasBit(state, joiner, db, slot) {
			return false
		}
	}
	return true
}

// bug0842TryActivate asks the leader to activate joiner once, retrying only a leader change or
// a STATE_MOVED refusal, and returns nil or the gate's refusal (ErrStillSeeding).
func bug0842TryActivate(t *testing.T, c *harness.Cluster, joiner string) error {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		err := c.Node(c.AwaitLeader(30*time.Second)).Activate(ctx, joiner)
		cancel()
		if err == nil || errors.Is(err, wire.ErrStillSeeding) {
			return err
		}
		if !t3MovedRefusal(err) && !strings.Contains(err.Error(), "lead") || time.Now().After(deadline) {
			t.Fatalf("activating %s: %v", joiner, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

// bug0842RequireNamed fails the test unless the refusal names member, the database and a slot.
func bug0842RequireNamed(t *testing.T, err error, member string) {
	t.Helper()
	for _, want := range []string{member, fmt.Sprintf("database %q", bug0834DB), "slot "} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("the activation refusal does not say %q: %v", want, err)
		}
	}
}

// bug0842KillOwnerAtCommit kills the owner the moment the activation has committed, waits for
// the survivors to move past the activation's epoch, and audits the pushes through the joiner.
func bug0842KillOwnerAtCommit(t *testing.T, w *bug0834World) {
	t.Helper()
	activationEpoch := w.c.Node(w.c.AwaitLeader(30 * time.Second)).State().Epoch
	w.requireJoinerBehind(t, "at the activation commit")
	w.c.Kill(w.owner)
	w.c.Await("the survivors to commit the owner down (an epoch past the activation's)", 60*time.Second, func() bool {
		for _, id := range w.c.Running() {
			if w.c.Node(id).State().Epoch <= activationEpoch {
				return false
			}
		}
		return true
	})
	w.c.AwaitLeader(30 * time.Second)
	w.c.AwaitLeases(30 * time.Second)
	w.auditServed(t, 60*time.Second)
}

// bug0842Write inserts w.id and pushes bug0834Pushes items through the owner, and records the
// owner's position.
func bug0842Write(t *testing.T, w *bug0834World) {
	t.Helper()
	bug0834Retry(t, "inserting the document", func(ctx context.Context) error {
		_, err := w.c.Node(w.owner).Insert(ctx, bug0834DB, bug0834Bucket, bson.D{{Key: "_id_", Value: w.id}, {Key: "Name", Value: w.id}})
		return err
	})
	for i := 1; i <= bug0834Pushes; i++ {
		item := fmt.Sprintf("p%d", i)
		bug0834Retry(t, "pushing "+item, func(ctx context.Context) error {
			return w.c.Node(w.owner).Push(ctx, w.pushRequest(item))
		})
		w.acked = append(w.acked, item)
	}
	pos, _, err := w.c.Node(w.owner).PairDump(w.slot, w.dbID)
	if err != nil {
		t.Fatalf("reading the owner's pair: %v", err)
	}
	w.ownerPos = pos
}

// bug0842CreateBucket creates the bucket the pushes go to.
func bug0842CreateBucket(t *testing.T, c *harness.Cluster) {
	t.Helper()
	bug0834Retry(t, "creating the bucket", func(ctx context.Context) error {
		_, err := c.Node(c.AwaitLeader(30*time.Second)).CreateBucket(ctx, bug0834DB, bug0834Bucket,
			wire.Field{Name: "Name", Type: "string"}, wire.Field{Name: "Queue", Type: "fifoStore"})
		return err
	})
}

// bug0842PickID finds a document id whose slot passes keep, and returns it with its slot.
func bug0842PickID(t *testing.T, keep func(slot uint16) bool) (string, uint16) {
	t.Helper()
	for i := range 1_000_000 {
		candidate := fmt.Sprintf("d-%d", i)
		slot, err := wire.PlacementOf(bug0834DB, bug0834Bucket, candidate)
		if err != nil {
			t.Fatal(err)
		}
		if keep(slot) {
			return candidate, slot
		}
	}
	t.Fatal("no document id of a million lands on a slot the construction needs")
	return "", 0
}

// TestAnOwnerKilledAtTheActivationCommitKeepsEveryAcknowledgedWrite (BUG-0842 path 1, the
// BUG-0834 remainder): the copy the activation drops, n2, holds its seed reports, so its bits
// stay clear while it serves and is counted for the pushes. On the tree before the fix the
// activation drops it, the owner is killed at the commit, nobody asks n2, and the joiner
// opens the pair below the pushes. With the fix the activation is refused, naming n2, until
// n2 reports; then the same kill loses nothing, because n2 is asked. [BREAK: in
// droppedCopyGap, skip every member (return no gap)]
func TestAnOwnerKilledAtTheActivationCommitKeepsEveryAcknowledgedWrite(t *testing.T) {
	const held = "n2"
	c := harness.NewCluster(t, 3, harness.Options{Late: 1, FastDetection: true, WCTimeout: 5 * time.Second})
	bug0834CommitHoldDeadMs(t, c)
	c.Node(held).HoldSeedReports(true)
	w := &bug0834World{c: c, oldCopy: held}
	bug0834Retry(t, "creating the database", func(ctx context.Context) error {
		var err error
		w.dbID, err = c.Node(c.AwaitLeader(30*time.Second)).CreateDatabaseRF(ctx, bug0834DB, bug0834RF)
		return err
	})
	c.AwaitConverged(30 * time.Second)
	w.joiner = c.AddNode()
	c.AwaitWhileSeedingMoves("the joiner to report every pair it will hold", 90*time.Second, 5*time.Minute, func() bool {
		return bug0842JoinerReported(c.Node(c.AwaitLeader(30*time.Second)).State(), w.joiner, w.dbID, bug0834RF)
	})
	before := c.AwaitConverged(30 * time.Second)
	tableBefore, tableAfter := cluster.BuildTable(before), cluster.BuildTable(bug0842Activated(before, w.joiner))
	bug0842CreateBucket(t, c)
	w.id, w.slot = bug0842PickID(t, func(slot uint16) bool {
		ownerBefore, _ := tableBefore.Owner(slot, bug0834RF)
		ownerAfter, _ := tableAfter.Owner(slot, bug0834RF)
		copiesBefore := bug0834MemberIDs(tableBefore.Copies(slot, bug0834RF))
		copiesAfter := bug0834MemberIDs(tableAfter.Copies(slot, bug0834RF))
		return ownerBefore.ID == ownerAfter.ID && ownerBefore.ID != held && slices.Contains(copiesBefore, held) &&
			!slices.Contains(copiesAfter, held) && slices.Contains(copiesAfter, w.joiner)
	})
	owner, _ := tableBefore.Owner(w.slot, bug0834RF)
	w.owner = owner.ID
	if bug0842HasBit(before, held, w.dbID, w.slot) {
		t.Fatalf("the construction failed: %s holds its seed reports, yet its bit for slot %d is committed", held, w.slot)
	}
	t.Logf("slot %d: owner %s before and after the activation; %s, its other copy, is dropped with its bit clear", w.slot, w.owner, held)
	bug0842Write(t, w)
	c.DelayChannel(w.owner, w.joiner, transport.ChannelData, bug0834DataDelay)

	refusal := bug0842TryActivate(t, c, w.joiner)
	if refusal != nil {
		t.Logf("the activation was refused while %s holds its reports: %v", held, refusal)
		bug0842RequireNamed(t, refusal, held)
		c.Node(held).HoldSeedReports(false)
		c.ActivateWhileSeedingMoves(w.joiner, 90*time.Second, 240*time.Second)
	}
	activated := c.Node(c.AwaitLeader(30 * time.Second)).State()
	heldBit := bug0842HasBit(activated, held, w.dbID, w.slot)
	t.Logf("activated: %s's bit for slot %d committed at the activation: %v", held, w.slot, heldBit)
	// BUG-1194: the killed owner is owed (it may hold writes nobody else read), so the joiner holds the pair
	// until dead_ms has run; the audit checks that hold, then the served pushes.
	w.requireJoinerBehind(t, "at the activation commit")
	w.killOwnerAndAuditTheHold(t, activated.Epoch)
	if !heldBit {
		t.Fatalf("BUG-0842: the activation dropped %s from slot %d while its bit was clear", held, w.slot)
	}
}

// TestAJoinWaitsForAGainerSeedingAfterADeathAndNamesIt (BUG-0842 path 1 by another route, and the
// gate's liveness): a member is declared dead, so the active members that gain its pairs seed them
// inside their copy sets, serve them, and are counted for writes before their bits commit; a
// joiner that activates in that interval drops such a gainer unseen. The gainer's reports are
// held, which stretches that interval. The activation is refused, naming the gainer, the database
// and a slot, instead of hanging silently; once the gainer reports, the join completes, and the
// owner killed at the activation commit loses nothing. (The first construction also paused the
// gainer's seed with dropped replies; that stalled the joiner's own seeding on one of two VM runs,
// so the pause is gone and the hold alone keeps the gainer's bit clear.) [BREAK: in
// droppedCopyGap, skip every member (return no gap)]
func TestAJoinWaitsForAGainerSeedingAfterADeathAndNamesIt(t *testing.T) {
	c := harness.NewCluster(t, 4, harness.Options{Late: 1, FastDetection: true, WCTimeout: 5 * time.Second})
	w := &bug0834World{c: c}
	bug0834Retry(t, "creating the database", func(ctx context.Context) error {
		var err error
		w.dbID, err = c.Node(c.AwaitLeader(30*time.Second)).CreateDatabaseRF(ctx, bug0834DB, bug0834RF)
		return err
	})
	bug0834Retry(t, "committing a short dead_ms", func(ctx context.Context) error {
		return c.Node(c.AwaitLeader(30*time.Second)).SetSetting(ctx, "dead_ms", 3000)
	})
	bug0842CreateBucket(t, c)
	c.AwaitConverged(30 * time.Second)
	w.joiner = c.AddNode()
	c.AwaitWhileSeedingMoves("the joiner to report every pair it will hold", 90*time.Second, 5*time.Minute, func() bool {
		return bug0842JoinerReported(c.Node(c.AwaitLeader(30*time.Second)).State(), w.joiner, w.dbID, bug0834RF)
	})

	// The member that dies is not the leader; the gainer is a member that gains one of its
	// pairs, as a copy beside an owner that stays, and that the joiner's activation then drops.
	alive := c.AwaitConverged(30 * time.Second)
	leader := c.AwaitLeader(30 * time.Second)
	var dead, gainer string
	for _, candidate := range []string{"n4", "n3", "n2", "n1"} {
		if candidate == leader || dead != "" {
			continue
		}
		dying := alive
		dying.Members = slices.Clone(alive.Members)
		for i := range dying.Members {
			if dying.Members[i].ID == candidate {
				dying.Members[i].State = cluster.MemberDead
			}
		}
		tableAlive, tableDead := cluster.BuildTable(alive), cluster.BuildTable(dying)
		tableJoined := cluster.BuildTable(bug0842Activated(dying, w.joiner))
		for slot := range uint16(storage.SlotCount) {
			aliveCopies := bug0834MemberIDs(tableAlive.Copies(slot, bug0834RF))
			deadCopies := bug0834MemberIDs(tableDead.Copies(slot, bug0834RF))
			joinedCopies := bug0834MemberIDs(tableJoined.Copies(slot, bug0834RF))
			ownerDead, _ := tableDead.Owner(slot, bug0834RF)
			ownerJoined, _ := tableJoined.Owner(slot, bug0834RF)
			if !slices.Contains(aliveCopies, candidate) || ownerDead.ID != ownerJoined.ID {
				continue
			}
			for _, id := range deadCopies {
				if id != ownerDead.ID && !slices.Contains(aliveCopies, id) && !slices.Contains(joinedCopies, id) && slices.Contains(joinedCopies, w.joiner) {
					dead, gainer, w.owner, w.slot = candidate, id, ownerDead.ID, slot
				}
			}
			if dead != "" {
				break
			}
		}
	}
	if dead == "" {
		t.Fatal("no member whose death makes a gainer that the joiner's activation drops")
	}
	w.oldCopy = gainer
	w.id, _ = bug0842PickID(t, func(slot uint16) bool { return slot == w.slot })
	t.Logf("slot %d: %s dies, %s gains it beside the owner %s, and %s's activation drops %s", w.slot, dead, gainer, w.owner, w.joiner, gainer)

	// Hold the gainer's reports, then let the member die: the gainer seeds the slot inside its
	// copy set, turns ready and serves it, and its bit stays clear.
	c.Node(gainer).HoldSeedReports(true)
	c.Kill(dead)
	c.Await("the survivors to commit "+dead+" dead", 90*time.Second, func() bool {
		for _, id := range c.Running() {
			if !bug0834MemberIs(c.Node(id).State(), dead, cluster.MemberDead) {
				return false
			}
		}
		return true
	})
	c.AwaitWhileSeedingMoves("the gainer to finish seeding the slot and the joiner to report every pair it will hold after the death", 90*time.Second, 5*time.Minute, func() bool {
		return c.Node(gainer).SlotRecordState(w.slot, w.dbID) == machine.SlotReady &&
			bug0842JoinerReported(c.Node(c.AwaitLeader(30*time.Second)).State(), w.joiner, w.dbID, bug0834RF)
	})
	if bug0842HasBit(c.Node(c.AwaitLeader(30*time.Second)).State(), gainer, w.dbID, w.slot) {
		t.Fatalf("the construction failed: %s holds its reports, yet its bit for slot %d is committed", gainer, w.slot)
	}
	bug0842Write(t, w)
	c.DelayChannel(w.owner, w.joiner, transport.ChannelData, bug0834DataDelay)
	refusal := bug0842TryActivate(t, c, w.joiner)
	if refusal != nil {
		t.Logf("with %s ready and its reports held: %v", gainer, refusal)
		bug0842RequireNamed(t, refusal, gainer)
		c.Node(gainer).HoldSeedReports(false)
		c.ActivateWhileSeedingMoves(w.joiner, 90*time.Second, 240*time.Second)
	}
	activated := c.Node(c.AwaitLeader(30 * time.Second)).State()
	gainerBit := bug0842HasBit(activated, gainer, w.dbID, w.slot)
	t.Logf("activated: %s's bit for slot %d committed at the activation: %v", gainer, w.slot, gainerBit)
	bug0842KillOwnerAtCommit(t, w)
	if !gainerBit {
		t.Fatalf("BUG-0842: the activation dropped %s from slot %d while its bit was clear", gainer, w.slot)
	}
}
