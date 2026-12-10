package wire

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
)

func bug1046Node(catchUp *cluster.CatchUp) *RingAdminNode {
	return &RingAdminNode{NodeID: "node-a", Version: "devel", MemberState: "active", Members: 3, Voters: 3, Epoch: 4,
		Leader: "node-b", DefaultRF: 1, Serving: ServingOK, StateRange: "1-4", ClusterVersion: 4, PasswordKey: PasswordKeyHeld,
		CatchUp: catchUp, Host: &RingAdminHost{CPUs: 4}}
}

// TestBUG1046DescribeNodeCarriesCatchUp: catch_up round-trips with every member written (0 and
// false are answers), sits between password_key and host, and a reply without it keeps the bytes
// it had before the member existed, which is what the drivers' frozen vector rows pin.
func TestBUG1046DescribeNodeCarriesCatchUp(t *testing.T) {
	for _, catchUp := range []*cluster.CatchUp{{PairsBehind: 5383, Held: 2, Seeding: 1, Checked: true}, {Checked: true}, {}} {
		reply := RingAdminReply{Cmd: AdminDescribeNode, Node: bug1046Node(catchUp)}
		raw, err := EncodeRingAdminReply(reply)
		if err != nil {
			t.Fatalf("%+v: %v", catchUp, err)
		}
		got, err := DecodeRingAdminReply(raw)
		if err != nil || !reflect.DeepEqual(got, reply) {
			t.Fatalf("round trip of %+v gave %+v (catch_up %+v), %v", catchUp, got.Node, got.Node.CatchUp, err)
		}
		var members bson.D
		if err := bson.Unmarshal(raw, &members); err != nil {
			t.Fatal(err)
		}
		var order []string
		for _, member := range members {
			order = append(order, member.Key)
			if member.Key != "catch_up" {
				continue
			}
			want := bson.D{{Key: "pairs_behind", Value: catchUp.PairsBehind}, {Key: "held", Value: catchUp.Held},
				{Key: "seeding", Value: catchUp.Seeding}, {Key: "checked", Value: catchUp.Checked}}
			if !reflect.DeepEqual(member.Value, want) {
				t.Fatalf("catch_up of %+v is written as %v, want %v", catchUp, member.Value, want)
			}
		}
		if tail := strings.Join(order[len(order)-3:], ","); tail != "password_key,catch_up,host" {
			t.Fatalf("the reply ends %s; catch_up goes between password_key and host", tail)
		}
	}
	withMember, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminDescribeNode, Node: bug1046Node(&cluster.CatchUp{Checked: true})})
	if err != nil {
		t.Fatal(err)
	}
	without, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminDescribeNode, Node: bug1046Node(nil)})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(without, []byte("catch_up")) || len(without) >= len(withMember) {
		t.Fatalf("a node with no catch-up state to report still writes the member: %d bytes against %d with it", len(without), len(withMember))
	}
}

// TestBUG1046DescribeNodeRefusesANegativeCatchUpCount: a count below 0 is not an answer, in either
// direction, and the refusal names the member.
func TestBUG1046DescribeNodeRefusesANegativeCatchUpCount(t *testing.T) {
	for _, catchUp := range []cluster.CatchUp{{PairsBehind: -1}, {Held: -1}, {Seeding: -1}} {
		_, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminDescribeNode, Node: bug1046Node(&catchUp)})
		if err == nil || !strings.Contains(err.Error(), "catch_up with pairs_behind") || !strings.Contains(err.Error(), "each 0 or more") {
			t.Fatalf("%+v was not refused by name: %v", catchUp, err)
		}
	}
}
