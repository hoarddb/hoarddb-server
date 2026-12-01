package harness_test

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestThreeVotersLeaderDownFifteenSecondsUnderLoadLosesNoAck is the shape of the join rig's
// kill-leader leg without the join: three voters, RF 2, writers entering through a follower on a
// fresh id each time (so the writes spread over many slots), the leader killed, restarted 15 s
// later, and every acknowledged write must be readable on every node afterwards. The leader owns
// about a third of the pairs, so the survivors order the writes to them at the new epoch with one
// copy, and the leader takes them back at its return.
func TestThreeVotersLeaderDownFifteenSecondsUnderLoadLosesNoAck(t *testing.T) {
	h3Gate(t)
	finds := newH3Findings(t, "leader-down-15s")
	defer finds.conclude()
	c := h3Setup(t, harness.P1, harness.Options{JoinerActivation: true})
	leader := c.AwaitLeader(10 * time.Second)
	entry := ""
	for _, id := range c.IDs() {
		if id != leader {
			entry = id
			break
		}
	}
	l := h3Ledger(t, "s0-0")
	stream := newH3Stream(c, l, entry)
	stream.start(6, 1)
	time.Sleep(3 * time.Second)
	l.Fault("kill the leader " + leader)
	c.Kill(leader)
	time.Sleep(15 * time.Second)
	l.Fault("restart " + leader)
	c.Restart(leader)
	if !h3MemberIs(c, entry, leader, cluster.MemberActive, 30*time.Second) {
		t.Fatalf("%s was restarted and is not active 30 s later", leader)
	}
	time.Sleep(15 * time.Second)
	stream.finish()
	if acks := len(l.Acks()); acks < 200 {
		t.Fatalf("the writers got only %d acknowledgements in the run: it judged too little", acks)
	}
	h3Check(t, c, l, nil, finds, map[string]h3Known{harness.InvRefusalsAreNamed: h3UncodedForwardKnown})
}
