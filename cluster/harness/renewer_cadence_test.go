package harness_test

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The renewer's cadence, end to end: a lease round between two and three heartbeats long keeps the
// node serving. They run at heartbeat_ms 250 (renewalCluster), so a 600 ms round sits between two
// heartbeats (500 ms) and three (750 ms). The renewer ticks while a round is in flight, so what a
// long round risks is the lease's expiry: a lease counts step_down_ms (2 s) from its round's start
// and the next round starts as this one ends, so rounds of 600 ms renew it with 800 ms to spare,
// and rounds of a second or more let it run out. They are integration evidence on a loaded VM; the
// renewer's unit tests are the deterministic proof.

const (
	// slowRound is how long the tests make one lease round: about 600 ms.
	slowRound = 600 * time.Millisecond
	// slowLeaderAnswer is the delay that makes a leader's own round up to about slowRound long: half
	// of it. A leader's check counts only the answers to requests sent since the check began, and a
	// follower is sent one heartbeat at a time, so a check that begins while a heartbeat is on its
	// way waits for that answer and then for the next one's: up to two delays.
	slowLeaderAnswer = slowRound / 2
	// slowRoundWatch is how long every sample must find the lease valid.
	slowRoundWatch = 4 * time.Second
)

// leaseHoldsFor samples node's lease every 10 ms for d and fails at the first sample that finds it
// not valid.
func leaseHoldsFor(t *testing.T, c *harness.Cluster, id string, d time.Duration, what string) {
	t.Helper()
	deadline := time.Now().Add(d)
	for sample := 0; time.Now().Before(deadline); sample++ {
		if !c.Node(id).LeaseValid() {
			t.Fatalf("sample %d: %s stopped serving while %s (background: %v)", sample, id, what, c.BackgroundErrors())
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// TestASlowFollowerLeaseRoundDoesNotStopItServing: every LEASE_REQ the follower writes to the
// leader is delayed 600 ms, so each of its rounds takes between two and three heartbeats. Its lease
// must hold at every sample: the next round starts as the slow one ends, so renewals are about
// 600 ms apart.
//
// The seed reporter is held (HoldSeedReports): its relay calls share the follower's control
// connection with the lease request, and the delay above would hold each relay for 600 ms too, so
// a LEASE_REQ queued behind one would wait its turn (about 600 ms) before its own 600 ms and the
// round would take about 1.2 s. That turn wait is a separate matter, and this test measures the
// renewer's cadence, not it.
func TestASlowFollowerLeaseRoundDoesNotStopItServing(t *testing.T) {
	c := renewalClusterWith(t, harness.Options{NoDetection: true, NoProbes: true, HoldSeedReports: true})
	leader := c.AwaitLeader(10 * time.Second)
	follower := otherThan(c, leader)
	c.DelayChannel(follower, leader, transport.ChannelControl, slowRound)
	leaseHoldsFor(t, c, follower, slowRoundWatch, "its lease rounds took about 600 ms")
}

// h3RaftTimeout keeps the cluster from electing while every Raft write of the leader is delayed
// 300 ms: a follower hears from the leader about every 600 to 900 ms, and the leader's lease of the
// library (half of this) still sees its followers' answers in time.
const h3RaftTimeout = 3 * time.Second

// TestASlowLeaderQuorumRoundDoesNotStopItServing: every Raft write from the leader to both
// followers is delayed 300 ms, so its VerifyLeader, and with it its own lease round, takes up to
// about 600 ms: one answer when the check's own heartbeat leaves at once, two when it begins behind
// one already on its way (slowLeaderAnswer). The fault layer delays only the dialer's writes and
// the leader dials its followers, so the leader's side is delayed; a response travels on the same
// connection. The Raft timeout is raised so the delay elects no one; the test fails if the leader
// changes.
//
// The delay was 600 ms until 2026-12-23, from when a check was one answer long. Since a check
// counts only answers to requests sent after it began, that delay makes rounds of up to 1.2 s,
// which outlast half of step_down_ms, and the lease ran out in about one run in five on a host
// that was not starved, by the phase the check happened to begin in (BUG-1331 records the
// measurements, and that a leader whose voters answer that late does stop serving).
func TestASlowLeaderQuorumRoundDoesNotStopItServing(t *testing.T) {
	c := renewalClusterWith(t, harness.Options{NoDetection: true, NoProbes: true, RaftTimeout: h3RaftTimeout})
	leader := c.AwaitLeader(10 * time.Second)
	for _, id := range c.IDs() {
		if id != leader {
			c.DelayChannel(leader, id, transport.ChannelRaft, slowLeaderAnswer)
		}
	}
	leaseHoldsFor(t, c, leader, slowRoundWatch, "its own quorum rounds took up to about 600 ms")
	if now := c.AwaitLeader(10 * time.Second); now != leader {
		t.Fatalf("the leader changed from %s to %s under the delay: raise h3RaftTimeout, the test proves nothing with an election", leader, now)
	}
}

// otherThan returns a member of c that is not id.
func otherThan(c *harness.Cluster, id string) string {
	for _, other := range c.IDs() {
		if other != id {
			return other
		}
	}
	return ""
}
