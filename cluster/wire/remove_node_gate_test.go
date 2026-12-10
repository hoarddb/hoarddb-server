package wire

import (
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestRemoveNodeRefusesWhileAnotherMemberIsLeaving: [one membership change at a time while data
// moves: a member that is leaving (nothing sets it at run time, so the state is built with the
// state command) refuses the removal of a down member, with the one-change text, the leaving
// member's name and the status that follows it. Nothing is committed and the vote is untouched. A
// target that is itself leaving is refused for its own state (CONFLICT), not for another's]. BREAK:
// drop the leaving state from the one-change check.
func TestRemoveNodeRefusesWhileAnotherMemberIsLeaving(t *testing.T) {
	st := removeFixture(t, []string{"n1", "n2", "n3", "n4", "n5"}, 4, 2, removeAllBits)
	setState(t, &st, "n4", "down")
	setState(t, &st, "n5", "leaving")
	voters := slices.Clone(st.Voters)
	seq := st.StateSeq
	_, err := removeGate(st, "n4", false)
	removeRefused(t, err, cluster.CodeInvalidArgument, "cannot remove n4", "n5 is leaving", "one membership change runs at a time", "Nothing was changed", "'status seeding'", "'remove-node n4'")
	if st.StateSeq != seq || !slices.Equal(st.Voters, voters) {
		t.Fatalf("the gate changed the state: seq %d to %d, voters %v to %v", seq, st.StateSeq, voters, st.Voters)
	}

	_, err = removeGate(st, "n5", false)
	removeRefused(t, err, cluster.CodeConflict, "cannot remove n5: it is leaving", "down or dead")
}

// TestAJoinAtTheRemovedIncarnationIsRefusedForItsIncarnation: [a node that answers the identity ask
// of a removed id with an incarnation that is not newer than the removed row's is no new life: the
// refusal names both numbers, says nothing was changed and tells the operator to start the node on
// an empty ring directory]. BREAK: register it anyway.
func TestAJoinAtTheRemovedIncarnationIsRefusedForItsIncarnation(t *testing.T) {
	err := joinStaleIncarnation("n4", "n4:1", 3, 3)
	removeRefused(t, err, cluster.CodeConflict, "cannot join n4@n4:1", "incarnation 3", "not newer than the 3", "Nothing was changed", "empty ring directory", "--key-id")
}

// TestAJoinAtALoopbackAddressIgnoresARemovedMembersRemoteAddress: [the loopback check compares the
// address with the members' machines; a removed member is no machine of the cluster, so its remote
// address no longer blocks a loopback join, while a member still in the cluster does]. BREAK: count
// removed rows in the check.
func TestAJoinAtALoopbackAddressIgnoresARemovedMembersRemoteAddress(t *testing.T) {
	st := removeFixture(t, []string{"n1", "n2", "n3"}, 3, 2, removeAllBits)
	for i := range st.Members {
		st.Members[i].DataAddr = "192.0.2." + string(rune('1'+i)) + ":4433"
	}
	if err := checkJoinAddress("n4", "127.0.0.1:4433", st); err == nil {
		t.Fatal("a loopback join beside remote members was accepted")
	}
	for i := range st.Members {
		st.Members[i].State = cluster.MemberRemoved
	}
	if err := checkJoinAddress("n4", "127.0.0.1:4433", st); err != nil {
		t.Fatalf("removed members still block the loopback join: %v", err)
	}
}
