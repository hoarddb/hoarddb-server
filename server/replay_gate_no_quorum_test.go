package server

import (
	"context"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/transport"
)

// TestARestartedMemberWithoutAQuorumNamesTheMissingLeader (BUG-1064): a member restarted with the
// other members down cannot elect a leader, so its log never finishes applying and the replay gate
// holds every client frame. The refusal must say there is no leader, how many voters the cluster
// has, and the command that shows which members are down; the replay text it used to print says
// the node is replaying and that a retry in a few seconds works, which is false while no leader
// can be elected. Break: leave the gate's replay text as the only refusal.
func TestARestartedMemberWithoutAQuorumNamesTheMissingLeader(t *testing.T) {
	refusal := gateRefusal(t, &replayGate{
		ready:  func() bool { return false },
		leader: func() string { return "" },
		voters: func() int { return 3 },
	})
	if refusal.Code != int(transport.ErrUnavailable) {
		t.Fatalf("the refusal's code is %d, want UNAVAILABLE (%d): %q", refusal.Code, transport.ErrUnavailable, refusal.Message)
	}
	if !strings.Contains(refusal.Message, "no leader") {
		t.Errorf("the refusal does not say there is no leader: %q", refusal.Message)
	}
	if !strings.Contains(refusal.Message, "3 voters") {
		t.Errorf("the refusal does not say how many voters the cluster has: %q", refusal.Message)
	}
	if !strings.Contains(refusal.Message, "'nodes'") {
		t.Errorf("the refusal names no command that shows which members are down: %q", refusal.Message)
	}
	if containsReplaying(refusal.Message) {
		t.Errorf("a member without a leader still answers the replay text: %q", refusal.Message)
	}
}

// TestAMemberReplayingWithALeaderStillSaysItIsReplaying (BUG-1064): a leader is known, so the
// log is replaying and will finish; the gate must keep the text that says so, because a retry in
// a few seconds is the right advice. Break: answer the no-leader text whenever the gate is shut.
func TestAMemberReplayingWithALeaderStillSaysItIsReplaying(t *testing.T) {
	refusal := gateRefusal(t, &replayGate{
		ready:  func() bool { return false },
		leader: func() string { return "node-a" },
		voters: func() int { return 3 },
	})
	if !containsReplaying(refusal.Message) {
		t.Errorf("a member replaying its log with a leader no longer says so: %q", refusal.Message)
	}
	if strings.Contains(refusal.Message, "no leader") {
		t.Errorf("a member replaying its log with a leader answers the no-leader text: %q", refusal.Message)
	}
}

// gateRefusal sends one ring read through the gate and returns the refusal's fields.
func gateRefusal(t *testing.T, gate *replayGate) ErrorResponse {
	t.Helper()
	reached := false
	gate.next = func(context.Context, *transport.Frame) (*transport.Frame, error) {
		reached = true
		return nil, nil
	}
	reply, err := gate.handle(context.Background(), transport.NewFrame(transport.OpRingList, nil))
	if err != nil {
		t.Fatal(err)
	}
	if reached {
		t.Fatal("a client frame reached the handler while the replay gate was shut")
	}
	if reply.Opcode != transport.OpError {
		t.Fatalf("the gate answered opcode %s, want %s", reply.Opcode, transport.OpError)
	}
	var refusal ErrorResponse
	if err := bson.Unmarshal(reply.Payload, &refusal); err != nil {
		t.Fatalf("decoding the refusal: %v", err)
	}
	return refusal
}
