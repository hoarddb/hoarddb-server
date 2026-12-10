package harness_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/transport"
)

// bug1088Stall is how late the leader's Raft writes reach the followers. A process under -race
// stops every goroutine for 50 to 80 ms whenever the race runtime maps more shadow memory for a
// grown heap (an mmap of over a gigabyte, measured with strace), and all five harness nodes live
// in that process: it is a delay of this size on every Raft write at once.
const bug1088Stall = 70 * time.Millisecond

// TestTheLeaderOfFiveVotersKeepsItsLeaderThroughAShortStallAfterAKill: [BUG-1088: five voters, one
// follower killed, then every Raft write of the leader delayed 70 ms for two seconds, the stall a
// -race process takes when its heap grows. Four of five voters answer the whole time, so no
// survivor may lose its leader. The harness lease (half of 150 ms) was shorter than the stall plus
// a heartbeat interval, so the leader stepped down "failed to contact quorum of nodes"].
// BREAK: make the harness leader lease shorter than a tolerable stall again.
func TestTheLeaderOfFiveVotersKeepsItsLeaderThroughAShortStallAfterAKill(t *testing.T) {
	c := harness.NewCluster(t, 5, harness.Options{Timings: deadSoon(), Voters: 5})
	leader := c.AwaitLeader(10 * time.Second)
	victim := followerOf(t, c)
	c.Kill(victim)
	for _, id := range c.Running() {
		if id != leader {
			c.DelayChannel(leader, id, transport.ChannelRaft, bug1088Stall)
		}
	}
	var lost []string
	// sleep-lint:allow the sample interval across the window the injected stall lasts; nothing to wait on
	for end := time.Now().Add(2 * time.Second); time.Now().Before(end); time.Sleep(10 * time.Millisecond) {
		for _, id := range c.Running() {
			if got := c.Node(id).LeaderID(); got != leader {
				lost = append(lost, fmt.Sprintf("%s sees %q", id, got))
			}
		}
	}
	if len(lost) > 0 {
		t.Fatalf("the leader %s lost its leadership with four of five voters answering, %d times: %v", leader, len(lost), lost[:min(len(lost), 6)])
	}
}
