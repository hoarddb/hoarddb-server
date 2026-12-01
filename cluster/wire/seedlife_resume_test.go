package wire_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/transport"
)

// TestARelayedSeededOfTheLifeAResumeClearedIsRefused: a member replaced and then wiped again while
// joining is resumed by a repeated replace-node, which clears its bits. A seed report stamped with the
// incarnation the row held before the resume, relayed to the leader after it, is refused CONFLICT and
// sets nothing, because the resume moved the row to the incarnation of the restarted process. The
// bits of a report at the new incarnation are accepted.
// [BREAK: commit the resume's clear without the incarnation move.]
func TestARelayedSeededOfTheLifeAResumeClearedIsRefused(t *testing.T) {
	const database, slot = "seedresume", 11
	c := harness.NewCluster(t, 3, harness.Options{FastDetection: true, WCTimeout: 5 * time.Second, HoldSeedReports: true})
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()
	leader := c.AwaitLeader(10 * time.Second)
	id, err := c.Node(leader).CreateDatabaseRF(ctx, database, 2)
	if err != nil {
		t.Fatalf("creating the database the reports name: %v", err)
	}
	dbID := int64(id)
	victim := ""
	for _, node := range c.Running() {
		if node != leader {
			victim = node
			break
		}
	}
	c.AwaitConverged(10 * time.Second)

	wipe := func() {
		c.WipeRing(victim)
		c.RestartUnsynced(victim)
		c.Node(victim).HoldSeedReports(true)
	}
	replace := func() {
		var err error
		for range 5 { // the statement says to run it again when a leader change cuts it part-way
			replaceCtx, stop := context.WithTimeout(ctx, 70*time.Second)
			_, err = c.Membership(c.AwaitLeader(10*time.Second)).ReplaceNode(replaceCtx, victim, c.Addr(victim), c.KeyID(victim), true)
			stop()
			if err == nil || !strings.Contains(err.Error(), "again to finish it") {
				break
			}
			time.Sleep(time.Second)
		}
		if err != nil {
			t.Fatalf("replace-node %s: %v", victim, err)
		}
	}
	wipe()
	c.Await(victim+" to be down", 30*time.Second, func() bool {
		row, _ := seedLifeRow(c.Node(c.AwaitLeader(10*time.Second)).State(), victim)
		return row.State == cluster.MemberDown || row.State == cluster.MemberDead
	})
	replace()
	var life cluster.Member
	c.Await(victim+" to be joining", 30*time.Second, func() bool {
		life, _ = seedLifeRow(c.Node(c.AwaitLeader(10*time.Second)).State(), victim)
		return life.State == cluster.MemberJoining
	})
	c.AwaitConverged(10 * time.Second) // every member has applied the replace and the admission, so the leader takes the joiner's connection
	// The first life reports a pair, and the node is wiped again while it is joining.
	if got := seedLifeRelay(t, c, victim, c.AwaitLeader(10*time.Second), 21, cluster.CommandSeeded, seedLifeBody(victim, life.Incarnation, dbID, slot)); got.Status != transport.RelayApplied {
		t.Fatalf("a report of the joiner's own life answered %+v, want APPLIED", got)
	}
	old := seedLifeBody(victim, life.Incarnation, dbID, slot)
	wipe()
	replace() // a resumed replace: the row is joining, the node holds no Raft state

	leader = c.AwaitLeader(10 * time.Second)
	resumed := c.AwaitConverged(10 * time.Second)
	now, _ := seedLifeRow(resumed, victim)
	if now.Incarnation <= life.Incarnation {
		t.Fatalf("the resumed replace left %s at incarnation %d, not newer than %d", victim, now.Incarnation, life.Incarnation)
	}
	if seedLifeHolds(resumed, victim, dbID, slot) {
		t.Fatalf("the resumed replace left %s holding bit %d", victim, slot)
	}
	got := seedLifeRelay(t, c, victim, leader, 22, cluster.CommandSeeded, old)
	if got.Status != transport.RelayRefused || cluster.Code(got.Code) != cluster.CodeConflict {
		t.Fatalf("a report of incarnation %d, delivered at %d, answered %+v, want a CONFLICT refusal", life.Incarnation, now.Incarnation, got)
	}
	if seedLifeHolds(c.AwaitConverged(10*time.Second), victim, dbID, slot) {
		t.Fatalf("the report of the cleared life set %s's bit %d again", victim, slot)
	}
	if got := seedLifeRelay(t, c, victim, leader, 23, cluster.CommandSeeded, seedLifeBody(victim, now.Incarnation, dbID, slot)); got.Status != transport.RelayApplied {
		t.Fatalf("a report at the new incarnation answered %+v, want APPLIED", got)
	}
}
