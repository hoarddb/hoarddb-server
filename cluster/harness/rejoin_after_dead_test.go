package harness_test

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestADeadMemberRestartedOnItsOwnDirectoryStaysDeadAndHoldsNoLease pins the contract a drain-on-stop
// review read as a hang: a member partitioned past dead_ms is committed dead (the stage-2 commit,
// supervisor setMemberDead), and a stop, heal and restart on the same directory does not bring it
// back. The dead state is terminal until replace-node commits the row joining again
// (Raft.admit deadMemberRefusal; applyRegister takes a higher incarnation only from dead), so the
// restarted node holds no lease and the harness's own wait for one (AwaitLeases) gives up by design.
// The way back is TestAReAdmittedDeadMemberReseedsAndDoesNotCatchUp. This test is the deterministic
// form of the reviewer's seeded step; it passes on next, so no bug is filed.
func TestADeadMemberRestartedOnItsOwnDirectoryStaysDeadAndHoldsNoLease(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{Timings: deadSoon()})
	victim := followerOf(t, c)
	var others []string
	for _, id := range c.IDs() {
		if id != victim {
			others = append(others, id)
		}
	}
	c.Partition([]string{victim}, others)
	awaitRowIn(t, c, victim, 40*time.Second, cluster.MemberDead)
	c.Stop(victim)
	c.Heal()
	c.RestartUnsynced(victim)
	// sleep-lint:allow the test asserts an absence: several dead_ms and many heartbeats pass, and a lease that was going to be granted has been
	time.Sleep(3 * time.Second)
	row, _ := memberOf(c.Node(c.AwaitLeader(10*time.Second)).State(), victim)
	if row.State != cluster.MemberDead {
		t.Fatalf("%s is %s after the restart on its own directory; the dead state is terminal until replace-node", victim, row.State)
	}
	if c.Node(victim).LeaseValid() {
		t.Fatalf("%s, committed dead, holds a valid lease after the restart", victim)
	}
	c.AwaitLeasesOn(others, 30*time.Second)
}
