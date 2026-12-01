package harness_test

// Regression tests for the review of the vote rule (J-3): when the leader may promote a member that
// holds no vote, and what the promotion may cost. The promotion that waited for an activation is due
// only while the voter count is odd and one more fits under cluster.voters, which is the condition
// under which a joiner's vote was deferred; it needs a live candidate; and finding out that nothing is
// due must not append to the Raft log.

import (
	"context"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// joinWithoutAVote joins one node to a cluster of three voters with cluster.voters 3: it is a data
// member with no vote, active at once because the cluster holds no data.
func joinWithoutAVote(t *testing.T) (*harness.Cluster, string) {
	t.Helper()
	c := joinCluster(t, 3, 1, nil)
	joiner := c.OpenJoiner()
	awaitStableLeader(t, c)
	mustJoin(t, c, c.IDs()[0], joiner)
	state := c.Node(c.AwaitLeader(10 * time.Second)).State()
	member, _ := memberOf(state, joiner)
	if member.State != cluster.MemberActive || slices.Contains(state.Voters, joiner) {
		t.Fatalf("setup: %s is %+v, voters %v, want an active member with no vote", joiner, member, state.Voters)
	}
	return c, joiner
}

// requireNoVoteFor fails when joiner is a voter at any time within window.
func requireNoVoteFor(t *testing.T, c *harness.Cluster, joiner string, window time.Duration, why string) {
	t.Helper()
	for deadline := time.Now().Add(window); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		if voters := c.Node(c.AwaitLeader(10 * time.Second)).State().Voters; slices.Contains(voters, joiner) {
			t.Fatalf("%s was given a vote %s: voters %v", joiner, why, voters)
		}
	}
}

// awaitVote waits until joiner is a committed voter.
func awaitVote(t *testing.T, c *harness.Cluster, joiner string, why string) {
	t.Helper()
	c.Await(joiner+" to be given its vote "+why, 60*time.Second, func() bool {
		return slices.Contains(c.Node(c.AwaitLeader(10*time.Second)).State().Voters, joiner)
	})
}

// TestAFreedSeatGivesAnActiveMemberItsVote: three voters of three and a data member with no vote, then
// a seat is freed (as a leave or a half-done replace-node does). Parity decides a vote only at
// admission (owner ruling, after the second review): an active member with no vote is given one
// whenever a seat is free under cluster.voters, whatever the count, so the freed seat goes to it
// without 'promote'. The cap is never passed. [BREAK: keep the odd-count test in promoteIfDue]
func TestAFreedSeatGivesAnActiveMemberItsVote(t *testing.T) {
	c, joiner := joinWithoutAVote(t)
	leader := c.AwaitLeader(10 * time.Second)
	var freed string
	for _, id := range []string{"n1", "n2", "n3"} {
		if id != leader {
			freed = id
			break
		}
	}
	c.Kill(freed)
	if err := c.Node(c.AwaitLeader(30 * time.Second)).DropVoterForTest(freed); err != nil {
		t.Fatal(err)
	}
	awaitVote(t, c, joiner, "when a seat was freed")
	time.Sleep(3 * time.Second)
	if voters := c.Node(c.AwaitLeader(10 * time.Second)).State().Voters; len(voters) != 3 || slices.Contains(voters, freed) {
		t.Fatalf("voters are %v, want the two survivors and %s (cluster.voters is 3)", voters, joiner)
	}
}

// TestARaisedVoterCapGivesOneMemberItsVoteOnce: three voters of three and a data member with no vote,
// then cluster.voters is raised to 5 by a rolling restart. A seat is free, so the leader gives the member
// its vote, once: four voters, not five. The docs say so.
func TestARaisedVoterCapGivesOneMemberItsVoteOnce(t *testing.T) {
	c, joiner := joinWithoutAVote(t)
	c.SetVoters(5)
	for _, id := range []string{"n1", "n2", "n3"} {
		c.Kill(id)
		c.Restart(id)
		awaitStableLeader(t, c)
	}
	awaitVote(t, c, joiner, "after the cap was raised")
	time.Sleep(3 * time.Second)
	if voters := c.Node(c.AwaitLeader(10 * time.Second)).State().Voters; len(voters) != 4 {
		t.Fatalf("voters are %v, want the three founders and %s", voters, joiner)
	}
}

// TestAPromotionLostWithTheLeaderIsRecoveredByTheNextLeader: cluster.voters 5, three voters, the
// joiner's vote waits and the promotion fails, then the leader dies. The next leader derives from the
// committed state alone that a vote is due (an odd count with a seat to spare) and gives it.
// [BREAK: delete the retry in the supervisor step]
func TestAPromotionLostWithTheLeaderIsRecoveredByTheNextLeader(t *testing.T) {
	c := joinCluster(t, 3, 1, func(o *harness.Options) { o.Voters = 5 })
	joiner := c.OpenJoiner()
	awaitStableLeader(t, c)
	c.FailPromotions(1 << 20)
	mustJoin(t, c, c.IDs()[0], joiner)
	state := c.Node(c.AwaitLeader(10 * time.Second)).State()
	if member, _ := memberOf(state, joiner); member.State != cluster.MemberActive || slices.Contains(state.Voters, joiner) {
		t.Fatalf("setup: %+v voters %v, want an active member with no vote", member, state.Voters)
	}
	c.Kill(c.AwaitLeader(10 * time.Second))
	c.FailPromotions(0)
	awaitVote(t, c, joiner, "by the next leader")
}

// TestTheActivationGivesTheVoteWithoutTheRetry: three voters of five on a cluster that holds data, the
// leader's retry held. The joiner's own activation, through activateOnLeader, gives it the vote.
// [BREAK: remove promoteActiveJoiner from activateOnLeader]
func TestTheActivationGivesTheVoteWithoutTheRetry(t *testing.T) {
	var usedPct atomic.Int32
	usedPct.Store(95)
	c, _ := joinDataClusterOf(t, 3, 2, func(o *harness.Options) {
		holdSources(5, &usedPct)(o)
		o.HoldPromotionRetry = true
	})
	joiner := c.OpenJoiner()
	awaitStableLeader(t, c)
	joinStatementOn(t, c, c.IDs()[0], joiner)
	if voters := c.Node(c.AwaitLeader(10 * time.Second)).State().Voters; slices.Contains(voters, joiner) {
		t.Fatalf("%s votes while it seeds: voters %v", joiner, voters)
	}
	usedPct.Store(0)
	awaitActiveAndRetired(t, c, joiner)
	awaitVote(t, c, joiner, "by its activation alone")
}

// TestAnIdleLeaderAppendsNothingForAMemberWithoutAVote: three voters of three and a data member with
// no vote, nothing happening. The leader looks for a promotion that is due every heartbeat, and that
// look must not write to the Raft log (a barrier is an fsynced, replicated entry): it was 99 entries
// in 10 s. [BREAK: count the voters with a barrier before the predicate]
func TestAnIdleLeaderAppendsNothingForAMemberWithoutAVote(t *testing.T) {
	c, _ := joinWithoutAVote(t)
	time.Sleep(3 * time.Second)
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	before := leader.RaftLastIndex()
	time.Sleep(10 * time.Second)
	if grown := leader.RaftLastIndex() - before; grown > 5 {
		t.Fatalf("an idle leader appended %d Raft entries in 10 s with a member that has no vote", grown)
	}
}

// TestADeadJoinerIsNotGivenAVote: three voters of five, the joiner's promotion fails, the joiner is
// killed, and the promotion is allowed again. AddVoter counts a voter for quorum at once, so voting a
// dead node in would leave four voters with one dead: it is not promoted, and the cluster still takes
// a database with one founder down. [BREAK: skip the liveness ask in promotionDue]
func TestADeadJoinerIsNotGivenAVote(t *testing.T) {
	c := joinCluster(t, 3, 1, func(o *harness.Options) { o.Voters = 5 })
	joiner := c.OpenJoiner()
	awaitStableLeader(t, c)
	c.FailPromotions(1 << 20)
	mustJoin(t, c, c.IDs()[0], joiner)
	c.Kill(joiner)
	c.FailPromotions(0)
	requireNoVoteFor(t, c, joiner, 6*time.Second, "although it is dead")
	leader := c.AwaitLeader(10 * time.Second)
	for _, id := range []string{"n1", "n2", "n3"} {
		if id != leader {
			c.Kill(id)
			break
		}
	}
	var last error
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(250 * time.Millisecond) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		last = nil
		for _, id := range c.Running() {
			if c.Node(id).IsLeader() {
				_, last = c.Node(id).CreateDatabaseRF(ctx, "afterkill", 1)
			}
		}
		cancel()
		if last == nil {
			return
		}
	}
	t.Fatalf("with one founder down and a dead joiner, create database: %v", last)
}

// TestADeadSecondNodeIsNotGivenAVoteByAOneNodeCluster: the same at one voter, where a vote for a dead
// second node would stop the only voter taking writes. [BREAK: skip the liveness ask in promotionDue]
func TestADeadSecondNodeIsNotGivenAVoteByAOneNodeCluster(t *testing.T) {
	c := joinCluster(t, 1, 1, nil)
	joiner := c.OpenJoiner()
	c.FailPromotions(1 << 20)
	mustJoin(t, c, "n1", joiner)
	c.Kill(joiner)
	c.FailPromotions(0)
	requireNoVoteFor(t, c, joiner, 6*time.Second, "although it is dead")
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if _, err := c.Node("n1").CreateDatabaseRF(ctx, "after", 1); err != nil {
		t.Fatalf("the one voter takes no write with its second node dead: %v", err)
	}
}

// TestTheStatementSaysWhenAnActiveJoinerStillWaitsForItsVote: the line follows the row. An active
// joiner whose promotion failed is not 'joining'. [BREAK: pick the line from the free seat alone]
func TestTheStatementSaysWhenAnActiveJoinerStillWaitsForItsVote(t *testing.T) {
	c := joinCluster(t, 1, 1, nil)
	joiner := c.OpenJoiner()
	c.FailPromotions(1 << 20)
	line := mustJoin(t, c, "n1", joiner).Result
	if strings.Contains(line, "joining") || !strings.Contains(line, "active") || !strings.Contains(line, "its vote") {
		t.Fatalf("the line for an active joiner that has no vote yet is %q", line)
	}
}

// TestTheLeadersRetryEndsWithItsNode: a promotion that keeps failing is retried every step; the node
// still stops promptly. The retry takes its node's context.
func TestTheLeadersRetryEndsWithItsNode(t *testing.T) {
	c := joinCluster(t, 3, 1, func(o *harness.Options) { o.Voters = 5 })
	joiner := c.OpenJoiner()
	awaitStableLeader(t, c)
	c.FailPromotions(1 << 20)
	mustJoin(t, c, c.IDs()[0], joiner)
	time.Sleep(2 * time.Second)
	began := time.Now()
	c.Kill(c.AwaitLeader(10 * time.Second))
	if took := time.Since(began); took > 8*time.Second {
		t.Fatalf("stopping the leader took %s with a promotion retrying", took)
	}
}

// TestAWitnessJoiningAfterAWaitingVoteDoesNotStrandIt: three voters of five, data member n4 active with
// its vote waiting (the promotion fails), then a witness joins and votes at once, which changes the
// count's parity. Parity decides only at admission, so n4 still gets its vote when promotions work
// again: five voters, the cap. [BREAK: keep the odd-count test in promoteIfDue]
func TestAWitnessJoiningAfterAWaitingVoteDoesNotStrandIt(t *testing.T) {
	c := joinCluster(t, 3, 2, func(o *harness.Options) {
		o.Voters = 5
		o.Witnesses = []string{"n5"}
	})
	joiner := c.OpenJoiner()
	awaitStableLeader(t, c)
	c.FailPromotions(1 << 20)
	mustJoin(t, c, c.IDs()[0], joiner)
	witness := c.OpenJoiner()
	if _, err := joinAt(t, c, "n1", witness, true); err != nil {
		t.Fatalf("witness join: %v", err)
	}
	c.FailPromotions(0)
	awaitVote(t, c, joiner, "after the witness changed the parity")
	if voters := c.Node(c.AwaitLeader(10 * time.Second)).State().Voters; len(voters) != 5 {
		t.Fatalf("voters are %v, want five, the cap", voters)
	}
}

// TestASecondJoinAfterAFailedPromotionStrandsNeitherVote: one voter of three, the first joiner's promotion
// fails, a second node joins (its vote waits too), then promotions work. Both end as voters: three,
// the cap. [BREAK: keep the odd-count test in promoteIfDue]
func TestASecondJoinAfterAFailedPromotionStrandsNeitherVote(t *testing.T) {
	c := joinCluster(t, 1, 2, nil)
	first, second := c.OpenJoiner(), c.OpenJoiner()
	c.FailPromotions(1 << 20)
	mustJoin(t, c, "n1", first)
	mustJoin(t, c, "n1", second)
	c.FailPromotions(0)
	awaitVote(t, c, first, "after the second join")
	awaitVote(t, c, second, "after the second join")
	if voters := c.Node(c.AwaitLeader(10 * time.Second)).State().Voters; len(voters) != 3 {
		t.Fatalf("voters are %v, want three, the cap", voters)
	}
}

// TestAnIdleLeaderAppendsNothingForADeadActiveMember: three voters of five, an active member with no
// vote that is then killed, failure detection off. A seat is free, so the leader looks at it every
// step; the look asks the member first and only then counts with a barrier, so a dead one costs no
// Raft entries. The liveness-first order and the retry's 5 s backoff each keep the count low alone, so
// the break removes both. [BREAK: barrier before the liveness ask in promoteIfDue, and no promotionSilent skip]
func TestAnIdleLeaderAppendsNothingForADeadActiveMember(t *testing.T) {
	c := joinCluster(t, 3, 1, func(o *harness.Options) { o.Voters = 5 })
	joiner := c.OpenJoiner()
	awaitStableLeader(t, c)
	c.FailPromotions(1 << 20)
	mustJoin(t, c, c.IDs()[0], joiner)
	c.Kill(joiner)
	c.FailPromotions(0)
	time.Sleep(3 * time.Second)
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	before := leader.RaftLastIndex()
	time.Sleep(10 * time.Second)
	if grown := leader.RaftLastIndex() - before; grown > 5 {
		t.Fatalf("an idle leader appended %d Raft entries in 10 s for a dead member with no vote", grown)
	}
}
