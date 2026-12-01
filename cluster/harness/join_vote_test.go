package harness_test

// The vote rule of a join (the join-with-data build doc, ruling 4 and J-3), at statement level.
// Every test enters the join statement an operator enters, on a cluster that holds data, with the
// sources held at a full disk so the joiner stays joining for as long as the test looks at its vote:
//
//	voters before   cluster.voters   the joiner votes
//	1               3                after its activation (promoting it now would make 2)
//	2               3                on admission (makes 3)
//	3               5                after its activation (promoting it now would make 4)
//	4               5                on admission (makes 5)
//	3               3                never: the seats are full, it is a data member with no vote
//	any             any, witness     on admission (it holds no data, so there is nothing to wait for)
//	any, replace    any              on admission (a replaced voter must not dip the count)
//
// The rows for one and two voters cannot hold data: create database at replication factor 2 needs three
// voters and a join is refused at replication factor 1, so those two joins are on an empty cluster and
// the joiner is active inside the statement. They are told apart from a vote on admission by the
// harness's promotion failure (Cluster.FailPromotions), which only the promotion that waited for the
// activation passes through: a joiner promoted on admission never meets it.
//
// Run on a VM disk: scripts/vm-run.sh --heavy -- go test -count=1 -run 'TestAJoinerOn|TestAWitnessJoiner|TestAReplacedVoter|TestAFailedPromotion' ./cluster/harness

import (
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// voteRow is one row of the table above.
type voteRow struct {
	founders, voters int
	// voteWhileSeeding is whether the joiner votes before it is active; voteAfter is whether it votes
	// once it is.
	voteWhileSeeding, voteAfter bool
}

// holdSources is the Options mutation that makes every source refuse a pull for a full disk until the
// returned counter is set to 0.
func holdSources(voters int, usedPct *atomic.Int32) func(*harness.Options) {
	return func(o *harness.Options) {
		o.Late = 1
		o.Voters = voters
		o.Seed.DiskHighWaterPct = 85
		o.Seed.DiskUsedPct = func() (int, error) { return int(usedPct.Load()), nil }
	}
}

// requireVoteRule joins one data node to a cluster of row.founders voters and checks the joiner's vote
// while it seeds (the leader's committed voters) and after it is active.
func requireVoteRule(t *testing.T, row voteRow) {
	t.Helper()
	var usedPct atomic.Int32
	usedPct.Store(95)
	c, ids := joinDataClusterOf(t, row.founders, 2, holdSources(row.voters, &usedPct))
	joiner := c.OpenJoiner()
	awaitStableLeader(t, c)
	out := joinStatementOn(t, c, c.IDs()[0], joiner)
	state := c.Node(c.AwaitLeader(30 * time.Second)).State()
	member, registered := memberOf(state, joiner)
	if !registered || member.State != cluster.MemberJoining {
		t.Fatalf("after the statement %s is %+v (registered %v), want a joining member: the test would prove nothing", joiner, member, registered)
	}
	if got := slices.Contains(state.Voters, joiner); got != row.voteWhileSeeding {
		t.Fatalf("%d voters of %d, %s joining: it votes = %v, want %v (voters %v). The statement said: %s",
			row.founders, row.voters, joiner, got, row.voteWhileSeeding, state.Voters, out.Result)
	}
	if !row.voteWhileSeeding && row.founders < row.voters && !strings.Contains(out.Result, "votes once it is active") {
		t.Errorf("the line does not say when %s will vote:\n%s", joiner, out.Result)
	}
	usedPct.Store(0)
	awaitActiveAndRetired(t, c, joiner)
	if row.voteAfter {
		c.Await(joiner+" to vote after its activation", 60*time.Second, func() bool {
			return slices.Contains(c.Node(c.AwaitLeader(10*time.Second)).State().Voters, joiner)
		})
	} else {
		// Past the retry's cadence: a node the seats have no room for is never promoted.
		time.Sleep(2 * time.Second)
		if voters := c.Node(c.AwaitLeader(10 * time.Second)).State().Voters; slices.Contains(voters, joiner) {
			t.Fatalf("%s votes after its activation although cluster.voters is %d: voters %v", joiner, row.voters, voters)
		}
	}
	if held := t3Compare(t, c, joiner, ids); held == 0 {
		t.Fatalf("%s holds none of the documents after its join", joiner)
	}
}

// joinOnEmptyCluster joins one node to a cluster of founders voters (cluster.voters 3) with no database,
// with one promotion made to fail, and returns the cluster, the joiner and the joiner's committed row
// when the statement returned.
func joinOnEmptyCluster(t *testing.T, founders int) (*harness.Cluster, string, cluster.ClusterState) {
	t.Helper()
	c := joinCluster(t, founders, 1, nil)
	joiner := c.OpenJoiner()
	awaitStableLeader(t, c)
	c.FailPromotions(1)
	out := mustJoin(t, c, c.IDs()[0], joiner)
	t.Logf("the statement answered: %s", out.Result)
	return c, joiner, c.Node(c.AwaitLeader(30 * time.Second)).State()
}

// TestAJoinerThatWouldMakeTheVotersEvenHasNoVoteUntilItIsActive: one voter takes a second node. A vote
// on admission would make two voters, and the founder would stop taking writes if the joiner died
// while it seeds (a cluster that holds data cannot be one voter, so the join here is on an empty one:
// the joiner is active inside the statement, and the promotion that waited for it is the one the test
// fails). Active and not yet a voter when the statement returns, then promoted by the leader's retry.
// [BREAK: promote in completeJoin without the parity test]
func TestAJoinerThatWouldMakeTheVotersEvenHasNoVoteUntilItIsActive(t *testing.T) {
	c, joiner, state := joinOnEmptyCluster(t, 1)
	member, _ := memberOf(state, joiner)
	if slices.Contains(state.Voters, joiner) || member.State != cluster.MemberActive {
		t.Fatalf("1 voter of 3, %s joined: row %+v, voters %v: want it active and not yet a voter (its promotion waits for its activation)", joiner, member, state.Voters)
	}
	c.Await(joiner+" to be promoted by the leader's retry", 60*time.Second, func() bool {
		return slices.Contains(c.Node(c.AwaitLeader(10*time.Second)).State().Voters, joiner)
	})
	if left := c.PromotionFailuresLeft(); left != 0 {
		t.Fatalf("%d planned promotion failures never happened", left)
	}
}

// TestAJoinerThatMakesTheVotersOddVotesOnAdmission: two voters take a third, which makes three, and
// three survive one failure during the seed. A vote on admission never meets the planned promotion
// failure, which is how it differs from a vote that waited. [BREAK: defer every joiner's vote]
func TestAJoinerThatMakesTheVotersOddVotesOnAdmission(t *testing.T) {
	c, joiner, state := joinOnEmptyCluster(t, 2)
	if !slices.Contains(state.Voters, joiner) {
		t.Fatalf("2 voters of 3, %s joined: voters %v, want it to vote when the statement returns", joiner, state.Voters)
	}
	if left := c.PromotionFailuresLeft(); left != 1 {
		t.Fatalf("the joiner's promotion met the post-activation path (%d failures left, want 1): its vote waited", left)
	}
}

// TestAJoinerOnThreeVotersOfFiveHasNoVoteUntilItIsActive: three of five seats are taken, and a fourth
// voter would make the count even. [BREAK: promote in completeJoin without the parity test]
func TestAJoinerOnThreeVotersOfFiveHasNoVoteUntilItIsActive(t *testing.T) {
	requireVoteRule(t, voteRow{founders: 3, voters: 5, voteWhileSeeding: false, voteAfter: true})
}

// TestAJoinerOnFourVotersOfFiveVotesOnAdmission: the fifth voter makes the count odd.
// [BREAK: defer every joiner's vote]
func TestAJoinerOnFourVotersOfFiveVotesOnAdmission(t *testing.T) {
	requireVoteRule(t, voteRow{founders: 4, voters: 5, voteWhileSeeding: true, voteAfter: true})
}

// TestAJoinerOnAClusterWhoseSeatsAreFullIsADataMemberWithNoVote: three voters of three. The joiner is
// active and holds its pairs and never votes, and the leader's retry does not promote it past the cap.
// [BREAK: promote without the cap in promoteIfDue: PromoteWithin(id, 0)]
func TestAJoinerOnAClusterWhoseSeatsAreFullIsADataMemberWithNoVote(t *testing.T) {
	requireVoteRule(t, voteRow{founders: 3, voters: 3, voteWhileSeeding: false, voteAfter: false})
}

// TestAWitnessJoinerVotesOnAdmissionWhateverTheCount: a witness holds no documents, so there is
// nothing to wait for: it is active and votes at once, even where a data node would wait (three voters
// of five). [BREAK: apply the parity test to a witness]
func TestAWitnessJoinerVotesOnAdmissionWhateverTheCount(t *testing.T) {
	var usedPct atomic.Int32
	usedPct.Store(95)
	c, _ := joinDataClusterOf(t, 3, 2, func(o *harness.Options) {
		holdSources(5, &usedPct)(o)
		o.Witnesses = []string{"n4"}
	})
	joiner := c.OpenJoiner()
	awaitStableLeader(t, c)
	if out, err := joinAt(t, c, "n1", joiner, true); err != nil || !strings.Contains(out.Result, "as a witness") {
		t.Fatalf("the witness join answered %q, %v", out.Result, err)
	}
	state := c.Node(c.AwaitLeader(30 * time.Second)).State()
	member, _ := memberOf(state, joiner)
	if !member.Witness || member.State != cluster.MemberActive || !slices.Contains(state.Voters, joiner) {
		t.Fatalf("the witness row is %+v, voters %v: want an active witness that votes", member, state.Voters)
	}
}

// TestAReplacedVoterIsPromotedAtOnce: four voters of five, one of them loses its ring directory and is
// replaced. Its vote comes back with the statement, while it still seeds, although three plus one is
// an even count: replace-node of a voter must not leave the cluster a vote short for the length of a
// seed (admission D-4). [BREAK: apply the parity test to replace-node]
func TestAReplacedVoterIsPromotedAtOnce(t *testing.T) {
	var usedPct atomic.Int32
	usedPct.Store(0)
	c, _ := joinDataClusterOf(t, 4, 2, func(o *harness.Options) {
		holdSources(5, &usedPct)(o)
		o.Late = 0
	})
	victim := followerOf(t, c)
	wipeAndAwaitDown(t, c, victim)
	usedPct.Store(95)
	entry := otherRunning(t, c, victim, c.AwaitLeader(10*time.Second))
	if _, err := replaceOnceReported(t, c, entry, victim); err != nil {
		t.Fatalf("replace-node %s: %v", victim, err)
	}
	state := c.Node(c.AwaitLeader(30 * time.Second)).State()
	member, _ := memberOf(state, victim)
	if member.State != cluster.MemberJoining {
		t.Fatalf("after the statement %s is %s, want joining: the test would prove nothing", victim, member.State)
	}
	if !slices.Contains(state.Voters, victim) {
		t.Fatalf("the replaced voter %s has no vote while it seeds: voters %v", victim, state.Voters)
	}
	usedPct.Store(0)
	c.AwaitActiveWhileSeedingMoves(victim, replaceSeedStall, replaceSeedCeiling)
}

// TestAFailedPromotionAfterActivationIsRetriedByTheLeader: three voters of five, the joiner's vote
// waits for its activation, and the promotion that follows is refused once (as PromoteWithin is on an
// ordinary slow disk). The joiner is active and holds its pairs, and the leader promotes it on its own
// without 'promote <node>'. [BREAK: delete the leader's retry in the supervisor step]
func TestAFailedPromotionAfterActivationIsRetriedByTheLeader(t *testing.T) {
	var usedPct atomic.Int32
	usedPct.Store(95)
	c, _ := joinDataClusterOf(t, 3, 2, holdSources(5, &usedPct))
	joiner := c.OpenJoiner()
	awaitStableLeader(t, c)
	c.FailPromotions(1)
	joinStatementOn(t, c, joinFollower(t, c), joiner)
	usedPct.Store(0)
	awaitActiveAndRetired(t, c, joiner)
	c.Await(joiner+" to be promoted by the leader's retry", 60*time.Second, func() bool {
		return slices.Contains(c.Node(c.AwaitLeader(10*time.Second)).State().Voters, joiner)
	})
	if left := c.PromotionFailuresLeft(); left != 0 {
		t.Fatalf("%d of the planned promotion failures never happened, so the promotion was not retried: the test proves nothing", left)
	}
}
