package transport

import (
	"reflect"
	"testing"
)

// TestMembershipRelayCarriesAcceptLossForRemoveNode: a remove_node forwarded to the leader
// carries accept_loss, like replace_node, so a follower's --accept-loss reaches the one node that
// decides; join, promote and leave still refuse it. BREAK: leave the rule at "only replace_node", so a follower's --accept-loss never
// reaches the leader.
func TestMembershipRelayCarriesAcceptLossForRemoveNode(t *testing.T) {
	msg := MembershipRelay{Cmd: MembershipRemoveNode, AcceptLoss: true, NodeID: "n2"}
	raw, err := EncodeControl(Envelope{Epoch: 3, StateSeq: 4}, msg)
	if err != nil {
		t.Fatalf("a remove_node with accept_loss does not encode: %v", err)
	}
	_, got, err := DecodeControl(raw)
	if err != nil || !reflect.DeepEqual(got, msg) {
		t.Fatalf("decoded %+v, %v; want %+v", got, err, msg)
	}
	for _, cmd := range []byte{MembershipJoin, MembershipPromote, MembershipLeave} {
		bad := MembershipRelay{Cmd: cmd, AcceptLoss: true, NodeID: "n2", DataAddr: "h:1"}
		if cmd != MembershipJoin {
			bad.DataAddr = ""
		}
		if _, err := EncodeControl(Envelope{Epoch: 3, StateSeq: 4}, bad); err == nil {
			t.Errorf("command %d with accept_loss encoded, want a refusal", cmd)
		}
	}
}
