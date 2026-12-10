package harness_test

import (
	"slices"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// removeUndoCluster is five voters at replication factor 2 with one follower down: the cluster a
// removal's voter margin and one-change rules are asked about.
func removeUndoCluster(t *testing.T, late int) (c *harness.Cluster, leader, victim string) {
	t.Helper()
	c = harness.NewCluster(t, 5, harness.Options{Timings: deadSoon(), Voters: 5, Late: late, WCTimeout: 5 * time.Second})
	replaceSeed(t, c, "undo", 2, 6)
	leader = c.AwaitLeader(10 * time.Second)
	victim = followerOf(t, c)
	c.Kill(victim)
	awaitRowIn(t, c, victim, removeDeadWait, cluster.MemberDead)
	c.Await("the survivors to hold every pair at factor 2", removeDeadWait, func() bool {
		state := c.Node(c.AwaitLeader(10 * time.Second)).State()
		ready, total := cluster.CopiesReady(state, state.Databases[0])
		return total > 0 && ready == total
	})
	return c, leader, victim
}

// requireVoteBack checks that the refused removal left the cluster as it was: the victim is a
// configured voter again, its row is still down or dead, and the voters are the ones before.
func requireVoteBack(t *testing.T, c *harness.Cluster, leader, victim string, votersBefore []string) {
	t.Helper()
	if configured, err := c.Node(leader).RaftConfigured(victim); err != nil || !configured {
		t.Fatalf("after the refusal %s is not in the leader's Raft configuration (%v, %v)", victim, configured, err)
	}
	c.Await(victim+" to hold its vote again", removeDeadWait, func() bool {
		return slices.Contains(c.Node(c.AwaitLeader(10*time.Second)).State().Voters, victim)
	})
	state := c.Node(c.AwaitLeader(10 * time.Second)).State()
	if row, ok := memberOf(state, victim); !ok || (row.State != cluster.MemberDown && row.State != cluster.MemberDead) {
		t.Fatalf("the row of %s is %+v (present %v), want it down or dead", victim, row, ok)
	}
	if !slices.Equal(state.Voters, votersBefore) {
		t.Fatalf("the voters are %v after the refusal, want the %v before the statement", state.Voters, votersBefore)
	}
}

// TestAVoterMarginRefusalAfterTheVoteWasTakenPutsTheVoteBack: [a removal that met the voter margin
// when it began takes the vote; two other voters then leave the vote, so the last check finds the
// removal would leave 2 voters under a database at 2 copies. The refusal is the margin's, it says
// the vote was put back, and the member is a voter again: the cluster is not left with fewer voters
// than the check that allowed the statement counted on]. BREAK: leave the vote out after a margin
// refusal.
func TestAVoterMarginRefusalAfterTheVoteWasTakenPutsTheVoteBack(t *testing.T) {
	c, leader, victim := removeUndoCluster(t, 0)
	drop := slices.DeleteFunc(slices.Clone(c.Running()), func(id string) bool { return id == leader })[:2]
	wire.RemoveVoteTakenHook = func(id string) {
		if id != victim {
			return
		}
		for _, other := range drop {
			if err := c.Node(leader).DropVoterForTest(other); err != nil {
				t.Errorf("dropping the vote of %s: %v", other, err)
			}
		}
	}
	t.Cleanup(func() { wire.RemoveVoteTakenHook = nil })

	_, err := c.Membership(leader).RemoveNode(replaceCtx(t), victim, false)
	requireRefusal(t, err, cluster.CodeInvalidArgument, "cannot remove "+victim, "would leave 2 voters", "vote was taken and has been put back")
	wire.RemoveVoteTakenHook = nil
	votersNow := c.Node(leader).State().Voters
	for _, id := range drop {
		if slices.Contains(votersNow, id) {
			t.Fatalf("the test's own drop of %s did not happen: the margin was never at risk", id)
		}
	}
	if !slices.Contains(votersNow, victim) {
		c.Await(victim+" to hold its vote again", removeDeadWait, func() bool {
			return slices.Contains(c.Node(c.AwaitLeader(10*time.Second)).State().Voters, victim)
		})
	}
	if configured, cerr := c.Node(c.AwaitLeader(10 * time.Second)).RaftConfigured(victim); cerr != nil || !configured {
		t.Fatalf("after the refusal %s is not in the Raft configuration (%v, %v)", victim, configured, cerr)
	}
	if row, ok := memberOf(c.Node(c.AwaitLeader(10*time.Second)).State(), victim); !ok || (row.State != cluster.MemberDown && row.State != cluster.MemberDead) {
		t.Fatalf("the row of %s is %+v (present %v), want it down or dead", victim, row, ok)
	}
}

// TestAJoinThatStartsAfterTheVoteWasTakenRefusesTheRemovalAndPutsTheVoteBack: [one membership
// change runs at a time while data moves: a node registers (joining) between the vote and the last
// check, the removal is refused with the one-change text, says the vote was put back, and the
// victim votes again]. BREAK: leave the vote out after a one-change refusal.
func TestAJoinThatStartsAfterTheVoteWasTakenRefusesTheRemovalAndPutsTheVoteBack(t *testing.T) {
	c, leader, victim := removeUndoCluster(t, 1)
	votersBefore := slices.Clone(c.Node(leader).State().Voters)
	joiner := c.OpenJoiner()
	wire.RemoveVoteTakenHook = func(id string) {
		if id != victim {
			return
		}
		if err := c.Node(leader).JoinRegisterOnly(replaceCtx(t), joiner, c.Addr(joiner)); err != nil {
			t.Errorf("registering %s: %v", joiner, err)
		}
	}
	t.Cleanup(func() { wire.RemoveVoteTakenHook = nil })

	_, err := c.Membership(leader).RemoveNode(replaceCtx(t), victim, false)
	requireRefusal(t, err, cluster.CodeInvalidArgument, "cannot remove "+victim, joiner+" is joining", "one membership change runs at a time", "vote was taken and has been put back")
	wire.RemoveVoteTakenHook = nil
	requireVoteBack(t, c, leader, victim, votersBefore)
}
