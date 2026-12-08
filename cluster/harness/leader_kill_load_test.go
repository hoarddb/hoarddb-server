package harness_test

import (
	"maps"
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
	// The leader stays down for 15 s. P1 commits a member dead 3 s after it was committed down,
	// and a dead member is refused its lease for good: it returns by replace-node on an empty
	// directory, never by a restart on its own. The join rig this row copies runs with the
	// product's dead_ms of ten minutes, so the row keeps P1's other timings and a dead_ms the
	// outage stays well under (BUG-0995: at P1's own dead_ms the restart could never pass).
	profile := maps.Clone(harness.P1)
	profile["dead_ms"] = 120000
	c := h3Setup(t, profile, harness.Options{JoinerActivation: true})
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
	if h3MemberIs(c, entry, leader, cluster.MemberDead, 100*time.Millisecond) {
		t.Fatalf("%s was committed dead while it was down: the row restarts it on its own directory, which a dead member cannot return on; raise the profile's dead_ms above the outage", leader)
	}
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
