package harness_test

import (
	"slices"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestAuditFix01ARemovedLeaderHoldsNoRaftConnectionOnASurvivor: a stalled member that holds
// Raft connections on the survivors is removed; once the removal commits no survivor holds one.
func TestAuditFix01ARemovedLeaderHoldsNoRaftConnectionOnASurvivor(t *testing.T) {
	c := harness.NewCluster(t, 5, harness.Options{Timings: deadSoon(), Voters: 5, WCTimeout: 5 * time.Second})
	victim := c.AwaitLeader(10 * time.Second)
	survivors := slices.DeleteFunc(slices.Clone(c.Running()), func(id string) bool { return id == victim })

	c.Await("a survivor to hold a Raft connection from "+victim+" before the removal", 30*time.Second, func() bool {
		for _, id := range survivors {
			if c.Node(id).RaftInboundFrom(victim) > 0 {
				return true
			}
		}
		return false
	})
	c.Stall(victim, true)
	awaitRowIn(t, c, victim, removeDeadWait, cluster.MemberDead)
	entry := otherRunning(t, c, victim)
	var removeErr error
	c.Await("remove-node "+victim+" to commit", 60*time.Second, func() bool {
		_, removeErr = c.Membership(entry).RemoveNode(replaceCtx(t), victim, false)
		return removeErr == nil
	})
	for _, id := range survivors {
		c.Await(id+" to hold no Raft connection from the removed "+victim, 15*time.Second, func() bool {
			return c.Node(id).RaftInboundFrom(victim) == 0
		})
	}
}
