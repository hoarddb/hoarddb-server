package control

import (
	"strings"
	"testing"
)

// TestALeaderGrantsNoLeaseToAMemberBehindALowering is G2. A LEASE_REQ carries the state_seq of the
// lease settings its round runs on (the stamp). A leader whose applied state remembers a lowering of
// the stop bound at state_seq s
// refuses a request stamped below s, whose lease would be of the length before the lowering, and
// stamps the grant's reply envelope with the state_seq of the state it read. The leader keeps the
// highest stamp each member sent in its term, for the clear (Stage A0b).
func TestALeaderGrantsNoLeaseToAMemberBehindALowering(t *testing.T) {
	tc := newCluster(t, "b", "a", "b")
	leader, follower := tc.nodes["b"], tc.nodes["a"].control
	leader.applied.Store(40)
	leader.lowered.Store(30)

	behind := leaseConfig
	behind.StateSeq = 29
	_, _, err := follower.AskLeaseRound(testCtx(t), behind, follower.cfg.Clock.BootNow())
	if err == nil {
		t.Fatal("a LEASE_REQ stamped at state_seq 29 was granted by a leader that applied a lowering at 30")
	}
	want := "a's lease settings are at state_seq 29, behind the lowering of step_down_ms or heartbeat_ms at state_seq 30, so it gets no lease until it has noted that state; it refuses writes by itself meanwhile"
	if !strings.Contains(err.Error(), want) {
		t.Fatalf("the refusal reads %q, want it to contain %q", err, want)
	}

	noted := leaseConfig
	noted.StateSeq = 30
	grant, round, err := follower.AskLeaseRound(testCtx(t), noted, follower.cfg.Clock.BootNow())
	if err != nil {
		t.Fatalf("a LEASE_REQ stamped at the lowering's state_seq: %v", err)
	}
	if grant.Epoch != 5 || round.GrantStateSeq != 40 {
		t.Fatalf("the grant: epoch %d, reply state_seq %d; want epoch 5 and the leader's applied 40", grant.Epoch, round.GrantStateSeq)
	}
	if got := leader.control.StampedStateSeq("a"); got != 30 {
		t.Fatalf("the leader kept stamp %d for a, want the highest it was sent, 30", got)
	}

	leader.lowered.Store(0)
	unstamped := leaseConfig
	if _, _, err := follower.AskLeaseRound(testCtx(t), unstamped, follower.cfg.Clock.BootNow()); err != nil {
		t.Fatalf("with no lowering remembered, a request stamped 0 was refused: %v", err)
	}
	if got := leader.control.StampedStateSeq("a"); got != 30 {
		t.Fatalf("a lower stamp moved the kept one to %d, want it to stay 30", got)
	}
	leader.term.Store(3)
	if _, _, err := follower.AskLeaseRound(testCtx(t), unstamped, follower.cfg.Clock.BootNow()); err != nil {
		t.Fatal(err)
	}
	if got := leader.control.StampedStateSeq("a"); got != 0 {
		t.Fatalf("after a term change the kept stamp is %d, want 0, the only one sent in the new term", got)
	}
}
