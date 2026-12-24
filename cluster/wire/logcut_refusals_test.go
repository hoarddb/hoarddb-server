package wire

import (
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestNoCutWhileAMemberIsJoiningOrLeaving: the member that takes a slot over is brought level from the log
// of the member that held it, when a member joins and when one leaves. The refusal names the lowest such
// member and says what ends the wait for its state. [BREAK: pass over a member that is leaving]
func TestNoCutWhileAMemberIsJoiningOrLeaving(t *testing.T) {
	member := func(id string, state cluster.MemberState) cluster.Member { return cluster.Member{ID: id, State: state} }
	for _, tc := range []struct {
		name    string
		members []cluster.Member
		want    []string
	}{
		{"every member settled", []cluster.Member{member("a", cluster.MemberActive), member("b", cluster.MemberDown), member("c", cluster.MemberDead)}, nil},
		{"one leaving", []cluster.Member{member("a", cluster.MemberActive), member("b", cluster.MemberLeaving)},
			[]string{"log cut: not run. Node b is leaving", "It runs by itself when b has left", "'nodes'"}},
		{"one joining", []cluster.Member{member("a", cluster.MemberActive), member("b", cluster.MemberJoining)},
			[]string{"log cut: not run. Node b is joining", "It runs by itself when b is active and its slots have moved", "'nodes'"}},
		{"the lowest of two is named, with its own state", []cluster.Member{member("c", cluster.MemberJoining), member("b", cluster.MemberLeaving), member("a", cluster.MemberActive)},
			[]string{"log cut: not run. Node b is leaving"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			refusal := memberMovingRefusal(cluster.ClusterState{Members: tc.members})
			if len(tc.want) == 0 && refusal != "" {
				t.Fatalf("the refusal is %q, want none", refusal)
			}
			for _, part := range tc.want {
				if !strings.Contains(refusal, part) {
					t.Fatalf("the refusal is %q, want it to contain %q", refusal, part)
				}
			}
		})
	}
}

// TestTheHandoverRefusalNamesASlotAndWhoTakesIt: the sentence for slots being handed over names one slot,
// its database and the member that takes it, as the other refusals do. A node that is itself committed
// down has no new owner to wait for, and its sentence does not speak of one.
func TestTheHandoverRefusalNamesASlotAndWhoTakesIt(t *testing.T) {
	for _, tc := range []struct {
		name    string
		change  ownerChange
		want    []string
		without []string
	}{
		{"one slot", ownerChange{self: "a", sending: 1, slot: 7, database: "app", newOwner: "b"},
			[]string{"log cut: not run. This node is handing 1 slot over (slot 7 of database app to node b), and a slot's new owner is brought level from this node's log.", "It runs by itself when the slots have been handed over; 'nodes'"}, nil},
		{"several slots", ownerChange{self: "a", sending: 3, slot: 7, database: "app", newOwner: "b"},
			[]string{"This node is handing 3 slots over (slot 7 of database app to node b among them)"}, nil},
		{"no owner to name", ownerChange{self: "a", sending: 1, slot: 7, database: "app"},
			[]string{"This node is handing 1 slot over (slot 7 of database app)"}, []string{"to node"}},
		{"this node is committed down", ownerChange{self: "a", selfDown: true, sending: 2, slot: 7, database: "app", newOwner: "b"},
			[]string{"log cut: not run. This node is committed down", "2 slots", "slot 7 of database app", "It runs by itself once this node is active", "'nodes'"},
			[]string{"new owner", "handing", "caught up"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			text := ownerChangeText(tc.change)
			for _, part := range tc.want {
				if !strings.Contains(text, part) {
					t.Fatalf("the refusal is %q, want it to contain %q", text, part)
				}
			}
			for _, part := range tc.without {
				if strings.Contains(text, part) {
					t.Fatalf("the refusal is %q, want it without %q", text, part)
				}
			}
		})
	}
}
