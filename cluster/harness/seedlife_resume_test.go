package harness_test

import (
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/transport"
)

// replaceUntilDone runs replace-node through replaceOnceReported and, when the statement says it
// stopped part-way and is to be run again (a leader change in the middle of the Raft re-entry), runs it
// again, as its own message tells the operator to.
func replaceUntilDone(t *testing.T, c *harness.Cluster, victim string) {
	t.Helper()
	var err error
	for range 5 {
		awaitStableLeader(t, c)
		if _, err = replaceOnceReported(t, c, otherRunning(t, c, victim), victim); err == nil || !strings.Contains(err.Error(), "again to finish it") {
			break
		}
		time.Sleep(time.Second)
	}
	if err != nil {
		t.Fatalf("replace-node %s: %v", victim, err)
	}
}

// TestATwiceWipedJoinerIsNotActivatedByAReportOfTheLifeTheResumeCleared: a replaced member loses its
// ring directory again while it is still joining, and replace-node is run again (a resumed replace).
// The resume clears the bits the first life reported, and a report built for that life and delivered
// after the clear says the wiped member holds every pair. The resume moves the row to the incarnation
// of the process that answered, so the report names a life the row no longer has and is refused; had
// it passed, the activation gate, which counts only those bits, would activate a member holding
// nothing. The member's own reports are held, so only the late report could open the gate.
// [BREAK: commit the resume's clear without the incarnation move, as it was before.]
func TestATwiceWipedJoinerIsNotActivatedByAReportOfTheLifeTheResumeCleared(t *testing.T) {
	const database = "resumegap"
	profile := maps.Clone(harness.P0)
	profile["dead_ms"] = 60000
	c := harness.NewCluster(t, 3, harness.Options{Timings: profile, JoinerActivation: true, WCTimeout: 5 * time.Second})
	replaceSeed(t, c, database, 2, 12)
	victim := followerOf(t, c)
	var dbID int64
	for _, row := range c.Node(c.AwaitLeader(10 * time.Second)).State().Databases {
		if row.Name == database {
			dbID = row.ID
		}
	}
	if dbID == 0 {
		t.Fatalf("database %q is not committed", database)
	}
	wipeAndAwaitDown(t, c, victim)
	c.Node(victim).HoldSeedReports(true)
	replaceUntilDone(t, c, victim)
	life := awaitRowIn(t, c, victim, 30*time.Second, cluster.MemberJoining)
	stale := lateSeedBody(victim, life.Incarnation, dbID) // what that life would report: every pair held

	// The node loses its directory again while joining (the detector never marks a joining row down).
	c.WipeRing(victim)
	c.RestartUnsynced(victim)
	c.Node(victim).HoldSeedReports(true)
	replaceUntilDone(t, c, victim)
	after, _ := memberOf(c.Node(c.AwaitLeader(10*time.Second)).State(), victim)
	if after.Incarnation <= life.Incarnation {
		t.Fatalf("the resumed replace left %s at incarnation %d, not newer than the %d whose bits it cleared", victim, after.Incarnation, life.Incarnation)
	}
	leader := c.AwaitLeader(10 * time.Second)
	c.AwaitConverged(10 * time.Second)
	got := relayCall(t, c, victim, leader, transport.ChannelControl, relayMessage(t, 71, cluster.CommandSeeded, stale))
	if got.Status != transport.RelayRefused || cluster.Code(got.Code) != cluster.CodeConflict {
		// Not fatal: the watch below shows what the accepted report did to the member.
		t.Errorf("a SEEDED of the life the resume cleared answered %+v, want REFUSED CONFLICT", got)
	}
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		member, _ := memberOf(c.Node(c.AwaitLeader(10*time.Second)).State(), victim)
		if member.State != cluster.MemberJoining {
			t.Fatalf("GAP: the twice-wiped %s is %s after a report of the life the resume cleared", victim, member.State)
		}
	}
}
