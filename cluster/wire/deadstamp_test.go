package wire

import (
	"testing"

	"github.com/hoarddb/hoarddb-bson/x/bsonx/bsoncore"

	"github.com/hoarddb/hoarddb-server/cluster"
)

func deadStampMembers(state cluster.MemberState) []cluster.Member {
	return []cluster.Member{{ID: "n1", State: cluster.MemberActive}, {ID: "n2", State: state, Incarnation: 7}}
}

// TestADeadProposalIsBuiltFromTheDownRowAndOnlyFromIt pins BUG-0936: one read of the members
// yields either a command stamped expect_state=down with the down row's incarnation, or no
// command at all, so a row that moved on can never be stamped as the state it now has.
func TestADeadProposalIsBuiltFromTheDownRowAndOnlyFromIt(t *testing.T) {
	body, ok := deadCommandBody(deadStampMembers(cluster.MemberDown), "n2")
	if !ok {
		t.Fatal("a down row produced no dead command")
	}
	doc := bsoncore.Document(body)
	if got, _ := doc.Lookup("state").StringValueOK(); got != "dead" {
		t.Errorf("state = %q, want dead", got)
	}
	if got, _ := doc.Lookup("expect_state").StringValueOK(); got != "down" {
		t.Errorf("expect_state = %q, want down", got)
	}
	if got, _ := doc.Lookup("incarnation").AsInt64OK(); got != 7 {
		t.Errorf("incarnation = %d, want 7", got)
	}
	for _, state := range []cluster.MemberState{cluster.MemberJoining, cluster.MemberActive, cluster.MemberDead, cluster.MemberRemoved} {
		if _, ok := deadCommandBody(deadStampMembers(state), "n2"); ok {
			t.Errorf("a %s row produced a dead command", state)
		}
	}
	if _, ok := deadCommandBody(deadStampMembers(cluster.MemberDown), "n9"); ok {
		t.Error("an unknown member produced a dead command")
	}
}
