package wire

import (
	"slices"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// factsMember is a data member that votes, in state.
func factsMember(id string, state cluster.MemberState) cluster.Member {
	return cluster.Member{ID: id, Incarnation: 1, DataAddr: id + ".example:4433", State: state, Suffrage: "voter"}
}

// factsState is three data members that all vote, n2 in state second, and one database at rf.
func factsState(second cluster.MemberState, rf int32) cluster.MembershipView {
	return cluster.MembershipView{
		Voters:    []string{"n1", "n2", "n3"},
		Members:   []cluster.Member{factsMember("n1", cluster.MemberActive), factsMember("n2", second), factsMember("n3", cluster.MemberActive)},
		Databases: []cluster.Database{{ID: 1, Name: "app", RF: rf}},
	}
}

// factsCaveat is the sentence that says what the margin is counted on (review finding F4).
const factsCaveat = "The margin counts voters (a write needs a majority of them and is never refused for want of copies) at the last committed state: " +
	"a failure after it is not counted, and none can be committed once a majority of the voters is unreachable."

// TestStatusNamesActualAndDeclaredRFAndTheCommand: [admission spec S1, section 4.10: at three nodes
// and replication factor 3 with one member down, the status line states the voters and how many are
// alive, the declared factor, the copy set and how many of it are in sync, that one more failure
// stops writes, and the exact statement that brings the member back, with the voter count while
// that statement runs. A dead member leaves the ranking, so the copy set is two; a healthy cluster names no
// repair. Every line says the margin counts voters at the last committed state: a second failure
// cannot be committed without a majority, so the line cannot be read as the live count (review
// finding F4)]. BREAK: print the voter count as the alive count.
func TestStatusNamesActualAndDeclaredRFAndTheCommand(t *testing.T) {
	down := MembershipFacts(factsState(cluster.MemberDown, 3))
	for _, want := range []string{
		"3 voters, 2 alive. Declared RF 3, copy set 3, in sync 2. One more failure stops writes.",
		factsCaveat,
		"n2 is down",
		"'replace-node n2 --with n2@n2.example:4433 --key-id <key id>'",
		"the statement takes it out of the vote and promotes it again before it answers: 2 voters, 2 alive in between, so a failure in between stops commits until a voter returns; it votes while it reseeds",
		"'join <node>@<host:port>'",
	} {
		if !strings.Contains(down, want) {
			t.Errorf("with n2 down the facts lack %q:\n%s", want, down)
		}
	}
	dead := MembershipFacts(factsState(cluster.MemberDead, 3))
	for _, want := range []string{"3 voters, 2 alive. Declared RF 3, copy set 2, in sync 2. One more failure stops writes.", factsCaveat, "n2 is dead", "'replace-node n2 --with n2@n2.example:4433 --key-id <key id>'", "the statement takes it out of the vote and promotes it again before it answers: 2 voters, 2 alive in between, so a failure in between stops commits until a voter returns; it votes while it reseeds"} {
		if !strings.Contains(dead, want) {
			t.Errorf("with n2 dead the facts lack %q:\n%s", want, dead)
		}
	}
	healthy := MembershipFacts(factsState(cluster.MemberActive, 3))
	if want := "3 voters, 3 alive. Declared RF 3, copy set 3, in sync 3. Writes continue through 1 more failure. " + factsCaveat; healthy != want {
		t.Errorf("a healthy cluster's facts are %q, want %q", healthy, want)
	}
	if got := MembershipFacts(cluster.MembershipView{}); got != "" {
		t.Errorf("a node that holds no cluster state reports %q, want nothing", got)
	}
}

// TestTheMembershipFactsCountAWitnessAsAVoteAndNeverAsACopy: [admission spec Q4: a witness votes and
// is not ranked, so it is in the voter count and outside the copy set, and the line says so].
func TestTheMembershipFactsCountAWitnessAsAVoteAndNeverAsACopy(t *testing.T) {
	state := factsState(cluster.MemberActive, 3)
	state.Members[2].Witness = true
	got := MembershipFacts(state)
	for _, want := range []string{"3 voters, 3 alive. Declared RF 3, copy set 2, in sync 2.", "1 witness votes and holds no copy."} {
		if !strings.Contains(got, want) {
			t.Errorf("with n3 a witness the facts lack %q:\n%s", want, got)
		}
	}
}

// TestTheVoteDipOfAReplaceIsCountedFromTheVotersThatAreAlive: [admission review finding F4, as the
// verifier corrected it: replace-node takes the member out of the Raft configuration and promotes
// it again inside the one statement (Raft.ReenterAsJoiner, then Raft.PromoteWithin in
// Node.completeJoin), so the voter count is one lower only between those two steps and the member
// votes for the whole of its reseed. The line states the voters and the alive count of that moment
// and draws the consequence from them: five voters with one lost keep committing through one more
// failure; with two lost, a failure in between stops commits; a lost member that does not vote
// changes no voter count]. Red while the line says the member does not vote while it reseeds.
func TestTheVoteDipOfAReplaceIsCountedFromTheVotersThatAreAlive(t *testing.T) {
	five := func(lost ...string) cluster.MembershipView {
		view := cluster.MembershipView{Databases: []cluster.Database{{ID: 1, Name: "app", RF: 3}}}
		for _, id := range []string{"n1", "n2", "n3", "n4", "n5"} {
			state := cluster.MemberActive
			if slices.Contains(lost, id) {
				state = cluster.MemberDown
			}
			view.Members = append(view.Members, factsMember(id, state))
			view.Voters = append(view.Voters, id)
		}
		return view
	}
	one := MembershipFacts(five("n4"))
	if want := "promotes it again before it answers: 4 voters, 4 alive in between, and commits continue through 1 more failure; it votes while it reseeds"; !strings.Contains(one, want) {
		t.Errorf("five voters with n4 down lack %q:\n%s", want, one)
	}
	two := MembershipFacts(five("n4", "n5"))
	if want := "promotes it again before it answers: 4 voters, 3 alive in between, so a failure in between stops commits until a voter returns; it votes while it reseeds"; strings.Count(two, want) != 2 {
		t.Errorf("five voters with n4 and n5 down say %q %d times, want it for each of the two:\n%s", want, strings.Count(two, want), two)
	}
	for _, facts := range []string{one, two} {
		if strings.Contains(facts, "does not vote") {
			t.Errorf("the line says a replaced member does not vote while it reseeds, and it is promoted before the statement answers:\n%s", facts)
		}
	}
	nonvoter := five("n5")
	nonvoter.Voters = nonvoter.Voters[:4]
	if got := MembershipFacts(nonvoter); strings.Contains(got, "out of the vote") || !strings.Contains(got, "n5 is down") {
		t.Errorf("a lost member that is not a voter is described as leaving the vote, or not at all:\n%s", got)
	}
}

// TestAJoiningMemberThatVotesIsAVoterAndNotYetACopy: [the state the facts are read in for the whole
// of a same-id reseed: replace-node has answered, the row is joining and the member is a voter
// again. It is counted as a voter and as alive, it is outside the copy set until it holds its
// pairs, and the line says both and how to follow it. A joining member that holds no vote (a join
// that found the voter slots taken, or a replace cut between its two Raft steps) is said not to
// vote]. Red while the line says nothing of a joining member.
func TestAJoiningMemberThatVotesIsAVoterAndNotYetACopy(t *testing.T) {
	voting := MembershipFacts(factsState(cluster.MemberJoining, 3))
	for _, want := range []string{
		"3 voters, 3 alive. Declared RF 3, copy set 2, in sync 2. Writes continue through 1 more failure.",
		"n2 is joining: it votes, and it is a copy once it holds the pairs it owns. Run 'status seeding' on n2 to follow it.",
	} {
		if !strings.Contains(voting, want) {
			t.Errorf("with n2 joining and a voter the facts lack %q:\n%s", want, voting)
		}
	}
	if strings.Contains(voting, "replace-node") || strings.Contains(voting, "does not vote") {
		t.Errorf("a joining voter is told to be replaced, or said not to vote:\n%s", voting)
	}
	waiting := factsState(cluster.MemberJoining, 3)
	waiting.Voters = []string{"n1", "n3"}
	got := MembershipFacts(waiting)
	for _, want := range []string{
		"2 voters, 2 alive. Declared RF 3, copy set 2, in sync 2. One more failure stops writes.",
		"n2 is joining: it does not vote, and it is a copy once it holds the pairs it owns. Run 'status seeding' on n2 to follow it.",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("with n2 joining and no voter the facts lack %q:\n%s", want, got)
		}
	}
}

// TestAMinorityOfVotersAliveIsStatedAndNotCalledAStop: [the facts' last margin branch: fewer than a
// majority of the voters alive in the committed state. The state machine commits it (n2 dead, then
// n3 down, is three accepted commands), but only a majority of the Raft configuration can commit
// anything, so the commit that marked the last voter down was acknowledged by a voter whose row
// already said down or dead: one that runs on, which a dead voter may (it keeps its vote until a
// removal). The leader's lease round counts the same configuration, so writes are not stopped in
// the state this branch is first reached in. The line states the count and what writes then
// depend on, and the replace clause does not promise a stop either]. Red while the line says
// "Writes are stopped".
func TestAMinorityOfVotersAliveIsStatedAndNotCalledAStop(t *testing.T) {
	state := factsState(cluster.MemberDead, 3)
	state.Members[2].State = cluster.MemberDown
	got := MembershipFacts(state)
	for _, want := range []string{
		"3 voters, 1 alive. Declared RF 3, copy set 2, in sync 1. Fewer than 2 of the 3 voters are alive in the committed state: writes continue only while a voter marked down or dead still answers the leader.",
		"n2 is dead",
		"n3 is down",
		"2 voters, 1 alive in between, so nothing commits then unless a voter marked down or dead still answers",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("with n2 dead and n3 down the facts lack %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "Writes are stopped") || strings.Contains(got, "stay stopped") {
		t.Errorf("the line calls writes or commits stopped from the committed rows alone, and a voter marked down or dead may still answer:\n%s", got)
	}
}

// TestTheJoiningSentenceCountsThePairsReady: a joiner that has pairs to pull says how many are ready,
// on any member's facts; a joiner with nothing to pull (an empty cluster) keeps the plain sentence.
// [BREAK: ignore the count in membershipFactsWith]
func TestTheJoiningSentenceCountsThePairsReady(t *testing.T) {
	state := factsState(cluster.MemberJoining, 3)
	counted := membershipFactsWith(state, func(id string) joinerGap { return joinerGap{Missing: 3, Total: 10} })
	if want := "n2 is joining: it votes, and it is a copy once it holds the pairs it owns (7 of 10 pairs ready). Run 'status seeding' on n2 to follow it."; !strings.Contains(counted, want) {
		t.Errorf("the facts lack %q:\n%s", want, counted)
	}
	empty := membershipFactsWith(state, func(id string) joinerGap { return joinerGap{} })
	if strings.Contains(empty, "pairs ready") {
		t.Errorf("a joiner with no pairs to pull is given a count:\n%s", empty)
	}
}

// TestTheJoinersCountIsComputedOncePerStateSeq: the health probe asks on every call, and the count
// walks every slot of every database, so it is read once for each state_seq and joiner.
// [BREAK: drop the seq comparison in joinerProgressCache.read]
func TestTheJoinersCountIsComputedOncePerStateSeq(t *testing.T) {
	var cache joinerProgressCache
	reads := 0
	compute := func() joinerGap { reads++; return joinerGap{Total: reads} }
	for range 3 {
		cache.read(7, "n2", compute)
	}
	if reads != 1 {
		t.Fatalf("%d computations at one state_seq, want 1", reads)
	}
	cache.read(7, "n3", compute)
	if reads != 2 {
		t.Fatalf("a second joiner at the same state_seq shares n2's count: %d computations, want 2", reads)
	}
	if got := cache.read(8, "n2", compute); got.Total != 3 {
		t.Fatalf("a later state_seq answered %+v, want a fresh count", got)
	}
}
