package wire

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"
	ringwire "github.com/hoarddb/hoarddb-wire"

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

// TestDescribeNodeCarriesTheWaitingCatchUpMembers: waiting, waiting_for and waiting_left_ms are
// present only while waiting is above 0. They are written as top-level members of describe_node,
// after catch_up and before host, because the pinned driver decodes catch_up strictly and skips
// only unknown top-level members. The wire catch_up.held includes the waiting pairs so a reader
// that drops the top-level members still sees them held.
func TestDescribeNodeCarriesTheWaitingCatchUpMembers(t *testing.T) {
	waiting := cluster.CatchUp{PairsBehind: 5, Held: 2, Seeding: 1, Checked: true, Waiting: 1357, WaitingFor: "n1", WaitingLeftMS: 520000}
	reply := RingAdminReply{Cmd: AdminDescribeNode, Node: bug1046Node(&waiting)}
	raw, err := EncodeRingAdminReply(reply)
	if err != nil {
		t.Fatalf("encoding waiting catch_up: %v", err)
	}
	got, err := DecodeRingAdminReply(raw)
	if err != nil || !reflect.DeepEqual(got, reply) {
		t.Fatalf("round trip of waiting catch_up gave %+v (catch_up %+v), %v", got.Node, got.Node.CatchUp, err)
	}
	var members bson.D
	if err := bson.Unmarshal(raw, &members); err != nil {
		t.Fatal(err)
	}
	var order []string
	for _, member := range members {
		order = append(order, member.Key)
		if member.Key == "catch_up" {
			want := bson.D{{Key: "pairs_behind", Value: int64(5)}, {Key: "held", Value: int64(2 + 1357)}, {Key: "seeding", Value: int64(1)},
				{Key: "checked", Value: true}}
			if !reflect.DeepEqual(member.Value, want) {
				t.Fatalf("catch_up is written as %v, want %v (held includes the waiting pairs for a reader that drops them)", member.Value, want)
			}
		}
	}
	if tail := strings.Join(order[len(order)-5:], ","); tail != "catch_up,waiting,waiting_for,waiting_left_ms,host" {
		t.Fatalf("the reply ends %s; the waiting members go between catch_up and host", tail)
	}
	for key, want := range map[string]any{"waiting": int64(1357), "waiting_for": "n1", "waiting_left_ms": int64(520000)} {
		found := false
		for _, member := range members {
			if member.Key == key {
				found = reflect.DeepEqual(member.Value, want)
			}
		}
		if !found {
			t.Fatalf("top-level %s is not %v: %v", key, want, members)
		}
	}
	quiet, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminDescribeNode, Node: bug1046Node(&cluster.CatchUp{Checked: true})})
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(quiet, []byte("waiting")) {
		t.Fatalf("a node with nothing waiting still writes a waiting member: %s", quiet)
	}
	for _, bad := range []cluster.CatchUp{{Waiting: -1}, {Waiting: 1, WaitingFor: "n1", WaitingLeftMS: -1}, {Waiting: 1, WaitingLeftMS: 1}, {Waiting: 1, WaitingLeftMS: 1, WaitingFor: "n1", Held: -1}} {
		if _, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminDescribeNode, Node: bug1046Node(&bad)}); err == nil {
			t.Errorf("%+v was not refused", bad)
		}
	}
}

// TestDescribeNodeRefusesWaitingMembersWithoutCatchUpNamingRealMembers: a reply that carries
// waiting members and no catch_up is refused with a fix that names the real wire members.
func TestDescribeNodeRefusesWaitingMembersWithoutCatchUpNamingRealMembers(t *testing.T) {
	waiting := int64(1)
	_, err := adminNodeOf(adminNodeReplyDoc{Cmd: AdminDescribeNode, NodeID: "node-a", Waiting: &waiting})
	if err == nil {
		t.Fatal("a describe_node reply with waiting and no catch_up was accepted")
	}
	if strings.Contains(err.Error(), "catch_up_held") {
		t.Fatalf("the refusal names a field that is not on the wire: %v", err)
	}
	for _, member := range []string{"waiting", "waiting_for", "waiting_left_ms", "catch_up"} {
		if !strings.Contains(err.Error(), member) {
			t.Fatalf("the refusal does not name %s: %v", member, err)
		}
	}
}

// TestDescribeNodeCarriesPerMemberWaitsWhenSeveralMembersAreDown: when pairs wait for more than
// one down member, describe_node carries waiting_members after waiting_left_ms and before host,
// one entry per member with its pair count and time left, and the pinned driver still reads the
// reply because the extra top-level member is skipped.
func TestDescribeNodeCarriesPerMemberWaitsWhenSeveralMembersAreDown(t *testing.T) {
	waiting := cluster.CatchUp{Held: 1, Checked: true, Waiting: 2, WaitingFor: "n2", WaitingLeftMS: 300000,
		WaitingMembers: []cluster.WaitingMember{
			{Member: "n2", Pairs: 1, LeftMS: 300000},
			{Member: "n1", Pairs: 1, LeftMS: 600000},
		}}
	reply := RingAdminReply{Cmd: AdminDescribeNode, Node: bug1046Node(&waiting)}
	raw, err := EncodeRingAdminReply(reply)
	if err != nil {
		t.Fatalf("encoding per-member waits: %v", err)
	}
	got, err := DecodeRingAdminReply(raw)
	if err != nil || !reflect.DeepEqual(got, reply) {
		t.Fatalf("round trip of per-member waits gave %+v (catch_up %+v), %v", got.Node, got.Node.CatchUp, err)
	}
	var members bson.D
	if err := bson.Unmarshal(raw, &members); err != nil {
		t.Fatal(err)
	}
	var order []string
	for _, member := range members {
		order = append(order, member.Key)
	}
	if tail := strings.Join(order[len(order)-6:], ","); tail != "catch_up,waiting,waiting_for,waiting_left_ms,waiting_members,host" {
		t.Fatalf("the reply ends %s; waiting_members goes between waiting_left_ms and host", tail)
	}
	if _, err := ringwire.DecodeRingAdminReply(raw); err != nil {
		t.Fatalf("the pinned driver refuses a reply with per-member waits: %v", err)
	}
	for _, bad := range []cluster.CatchUp{
		{Checked: true, Waiting: 2, WaitingFor: "n2", WaitingMembers: []cluster.WaitingMember{{Member: "", Pairs: 1}}},
		{Checked: true, Waiting: 2, WaitingFor: "n2", WaitingMembers: []cluster.WaitingMember{{Member: "n2", Pairs: 0}}},
		{Checked: true, Waiting: 2, WaitingFor: "n2", WaitingMembers: []cluster.WaitingMember{{Member: "n2", Pairs: 1, LeftMS: -1}}},
		{Checked: true, WaitingMembers: []cluster.WaitingMember{{Member: "n2", Pairs: 1}}},
	} {
		if _, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminDescribeNode, Node: bug1046Node(&bad)}); err == nil {
			t.Errorf("%+v was not refused", bad)
		}
	}
}

// swappingBootClock publishes a second hold snapshot on the first BootNow call, so a torn read
// across the snapshot loads shows up deterministically.
type swappingBootClock struct {
	now   time.Duration
	fired bool
	swap  func()
}

func (c *swappingBootClock) BootNow() time.Duration {
	if !c.fired {
		c.fired = true
		c.swap()
	}
	return c.now
}

// TestDescribeNodeWaitingStateComesFromOneHoldSnapshot: describe_node derives held, waiting,
// member, time left and per-member waits from one hold snapshot. A Tick publishing another
// snapshot while describe_node reads must not mix the counts and members of the two.
func TestDescribeNodeWaitingStateComesFromOneHoldSnapshot(t *testing.T) {
	snapA := &holdSnapshot{awaiting: 10, waiting: 3,
		waits: []holdWait{{member: "P", pairs: 2, until: 520 * time.Second}, {member: "R", pairs: 1, until: 600 * time.Second}}}
	snapB := &holdSnapshot{awaiting: 20, waiting: 5,
		waits: []holdWait{{member: "Q", pairs: 3, until: 300 * time.Second}, {member: "S", pairs: 2, until: 400 * time.Second}}}
	clock := &swappingBootClock{}
	handoff := &Handoff{cfg: HandoffConfig{Clock: clock}}
	handoff.awaitingHolds.publish(snapA)
	clock.swap = func() { handoff.awaitingHolds.publish(snapB) }
	node := &Node{cfg: NodeConfig{NodeID: "V"}, handoff: handoff, cl: &clusterParts{catchUps: &catchUpQueue{}}}
	state := node.catchUpState()
	if state == nil {
		t.Fatal("describe_node has no catch_up state for the waiting node")
	}
	if state.Held != 7 || state.Waiting != 3 || state.WaitingFor != "P" || state.WaitingLeftMS != 520000 {
		t.Fatalf("catch_up = held %d, waiting %d for %q with %d ms left; want held 7, waiting 3 for P with 520000 ms left",
			state.Held, state.Waiting, state.WaitingFor, state.WaitingLeftMS)
	}
	wantWaits := []cluster.WaitingMember{{Member: "P", Pairs: 2, LeftMS: 520000}, {Member: "R", Pairs: 1, LeftMS: 600000}}
	if !reflect.DeepEqual(state.WaitingMembers, wantWaits) {
		t.Fatalf("waiting_members = %+v, want %+v", state.WaitingMembers, wantWaits)
	}
}

// TestDescribeNodeWaitingReplyDecodesThroughTheReleasedDriver: the pinned Go driver skips a
// top-level member it does not know, but checks catch_up strictly. A waiting reply must therefore
// decode through the pinned driver, and its catch_up.held must still count the waiting pairs so a
// reader that dropped the top-level members does not read the node as caught up.
func TestDescribeNodeWaitingReplyDecodesThroughTheReleasedDriver(t *testing.T) {
	waiting := cluster.CatchUp{Held: 2, Checked: true, Waiting: 1357, WaitingFor: "n1", WaitingLeftMS: 520000}
	raw, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminDescribeNode, Node: bug1046Node(&waiting)})
	if err != nil {
		t.Fatal(err)
	}
	got, err := ringwire.DecodeRingAdminReply(raw)
	if err != nil {
		t.Fatalf("the pinned driver refuses a waiting describe_node reply: %v", err)
	}
	if got.Node == nil || got.Node.CatchUp == nil {
		t.Fatalf("the pinned driver read a waiting reply without catch_up: %+v", got)
	}
	if got.Node.CatchUp.Held < waiting.Waiting {
		t.Fatalf("the pinned driver read held %d for a node waiting on %d pairs: an old reader would call it caught up", got.Node.CatchUp.Held, waiting.Waiting)
	}
	if got.Node.CatchUp.Checked != true || got.Node.CatchUp.PairsBehind != 0 || got.Node.CatchUp.Seeding != 0 {
		t.Fatalf("the pinned driver read %+v", got.Node.CatchUp)
	}
	quiet, err := EncodeRingAdminReply(RingAdminReply{Cmd: AdminDescribeNode, Node: bug1046Node(&cluster.CatchUp{Checked: true})})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ringwire.DecodeRingAdminReply(quiet); err != nil {
		t.Fatalf("the pinned driver refuses a quiet describe_node reply: %v", err)
	}
}
