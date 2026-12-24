package harness_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// bug1048NoHolds says whether no running node holds a pair of database db in a barrier.
func bug1048NoHolds(c *harness.Cluster, db uint64) bool {
	for _, id := range c.Running() {
		if c.Node(id).HandoffHoldCounts(db).Held != 0 {
			return false
		}
	}
	return true
}

// TestBUG1048ARestartedMemberDoesNotHoldPairsForAMoveItsPeerBootedPast (BUG-1048): a member that
// restarts replays the epochs committed since its Raft snapshot, so it holds the pairs of an old
// move as the old owner (sending) and repeats HANDOFF_REQ at every Tick until the new owner answers.
// A new owner that booted from a snapshot at the later epoch fed no barrier for the move and dropped
// every REQ, so the old owner held about a thousand pairs for as long as the cluster stayed at that
// epoch, and the copy catch-up of those pairs waited behind the holds (seen in an upgrade run: 1,377
// pairs, 18 minutes, no run failed). Three nodes hold one RF 2 database. A follower is killed,
// committed down, written to the survivors and restarted until it is active again; it takes a Raft
// snapshot and restarts at once, so it boots at the epoch that returned it; then the third node
// restarts. Every pair the third node held on replay must be released.
func TestBUG1048ARestartedMemberDoesNotHoldPairsForAMoveItsPeerBootedPast(t *testing.T) {
	c := proofSetup(t, harness.Options{JoinerActivation: true, WCTimeout: 5 * time.Second})
	bug0754AwaitPlaced(t, c)
	leaderID := c.AwaitLeader(10 * time.Second)
	returned, replaying := "", ""
	for _, id := range c.IDs() {
		switch {
		case id == leaderID:
		case returned == "":
			returned = id
		default:
			replaying = id
		}
	}
	db := uint64(c.Node(leaderID).State().Databases[0].ID)

	c.Kill(returned)
	h3AwaitMember(t, c, leaderID, returned, cluster.MemberDown, 30*time.Second)
	c.Await("the survivors to agree on the state and hold a lease", 30*time.Second, func() bool {
		first, second := c.Node(leaderID).State(), c.Node(replaying).State()
		return first.StateSeq == second.StateSeq && c.Node(leaderID).LeaseValid() && c.Node(replaying).LeaseValid()
	})
	for i := range 2000 {
		bug0754InsertThrough(t, c, leaderID, fmt.Sprintf("w1048-%d", i))
	}
	c.Restart(returned)
	c.Await(returned+" committed active at every node", 60*time.Second, func() bool {
		for _, running := range c.Running() {
			for _, member := range c.Node(running).State().Members {
				if member.ID == returned && member.State != cluster.MemberActive {
					return false
				}
			}
		}
		return true
	})
	c.Await("the move back to "+returned+" to end its holds", 5*time.Minute, func() bool { return bug1048NoHolds(c, db) })

	if err := c.Node(returned).TakeRaftSnapshot(); err != nil {
		t.Fatalf("taking a Raft snapshot on %s: %v", returned, err)
	}
	c.Stop(returned)
	c.RestartUnsynced(returned)
	c.AwaitConverged(30 * time.Second)
	c.Await("no holds after "+returned+" booted from its snapshot", 5*time.Minute, func() bool { return bug1048NoHolds(c, db) })

	c.Stop(replaying)
	c.RestartUnsynced(replaying)
	// The hold counts at a failure say how many pairs the replay held and whether they are sending
	// (Held without Awaiting), which the wait's own message cannot carry.
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		for _, id := range c.Running() {
			t.Logf("%s holds of database %d at the end: %+v", id, db, c.Node(id).HandoffHoldCounts(db))
		}
	})
	c.AwaitConverged(30 * time.Second)
	c.Await(replaying+" to release every pair it held on replay", 90*time.Second, func() bool { return bug1048NoHolds(c, db) })
}
