package harness_test

import (
	"maps"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestAReplacedJoinerIsNotCommittedDeadByTheStaleDownTimer pins BUG-0936: a node replaced while
// down is joining, and the stage-2 timer started by the down row it was replaced from must not
// commit it dead while it seeds. The timing is fixed by dead_ms (8 s): the unfixed build commits
// dead about dead_ms after the down commit, every run, so a 20 s watch of the joining row after
// the replace is long enough to see it.
func TestAReplacedJoinerIsNotCommittedDeadByTheStaleDownTimer(t *testing.T) {
	profile := maps.Clone(harness.P0)
	profile["dead_ms"] = 8000
	c := harness.NewCluster(t, 3, harness.Options{Timings: profile, JoinerActivation: true, WCTimeout: 5 * time.Second})
	replaceSeed(t, c, "stale", 2, 12)
	victim := followerOf(t, c)
	before := wipeAndAwaitDown(t, c, victim)
	if before.State != cluster.MemberDown {
		t.Fatalf("%s is %s; the test needs it down (replaced before dead_ms)", victim, before.State)
	}
	downAt := time.Now()
	// Keep the replaced node joining: its bits are never reported, so it is never activated.
	c.Node(victim).HoldSeedReports(true)
	if _, err := replaceOnceReported(t, c, otherRunning(t, c, victim), victim); err != nil {
		t.Fatalf("replace-node %s: %v", victim, err)
	}
	awaitRowIn(t, c, victim, 30*time.Second, cluster.MemberJoining)
	sinceDown := time.Since(downAt)
	t.Logf("%s joining %s after its down commit", victim, sinceDown.Round(time.Millisecond))
	if sinceDown >= time.Duration(profile["dead_ms"])*time.Millisecond {
		// The down row's own timer legitimately commits dead past dead_ms, so the watch below
		// would see a member that was never at risk and pass for the wrong reason.
		t.Skipf("inconclusive: the replace landed %s after the down commit, past dead_ms %dms; rerun on a quieter host", sinceDown.Round(time.Millisecond), profile["dead_ms"])
	}
	for deadline := time.Now().Add(20 * time.Second); time.Now().Before(deadline); time.Sleep(200 * time.Millisecond) {
		row, _ := memberOf(c.Node(c.AwaitLeader(10*time.Second)).State(), victim)
		if row.State == cluster.MemberDead {
			t.Fatalf("the replaced %s, joining (seeding, reports held), was committed dead %s after its down commit: the stage-2 timer of the down row it was replaced from fired on the joining row",
				victim, time.Since(downAt).Round(time.Millisecond))
		}
	}
	c.Node(victim).HoldSeedReports(false)
	c.AwaitActiveWhileSeedingMoves(victim, replaceSeedStall, replaceSeedCeiling)
}
