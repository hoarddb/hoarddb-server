package harness_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestARepeatedJoinAfterARefusedRegistrationIsNotRefusedAsStrayState: [BUG-0971: a join adds the
// newcomer to the Raft configuration first, and the leader sends it the cluster's state; the member
// row commits second. A registration refused after the first step (a leader change, STATE_MOVED three
// times) left a node that holds this cluster's Raft state and has no row, and the repeat of the join
// was refused as "holds Raft state of this cluster but has no row in it" and told the operator to
// move the data directory aside, although this cluster had sent that state a moment before]. The
// first registration fails on purpose once the joiner names this cluster; the repeat must finish the
// join. Red while runJoin judges a cut join's node as a stranger's.
func TestARepeatedJoinAfterARefusedRegistrationIsNotRefusedAsStrayState(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{Late: 1, Voters: 3, NoDetection: true})
	c.AwaitConverged(30 * time.Second)
	joiner := c.OpenJoiner()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	leader := c.AwaitLeader(10 * time.Second)

	c.FailRegistrations(1)
	_, err := c.Membership(leader).Join(ctx, joiner, c.Addr(joiner), c.KeyID(joiner), false)
	if err == nil || !strings.Contains(err.Error(), "failed on purpose") {
		t.Fatalf("SCENARIO NOT REACHED: the first join of %s should fail at its registration, got: %v", joiner, err)
	}
	if _, member := memberOf(c.Node(leader).State(), joiner); member {
		t.Fatalf("SCENARIO NOT REACHED: the refused registration committed a row for %s", joiner)
	}
	if c.Node(joiner).State().ClusterID == ([16]byte{}) {
		t.Fatalf("SCENARIO NOT REACHED: %s holds no state of this cluster, so the repeat is not the case under test", joiner)
	}

	if _, err := c.Membership(leader).Join(ctx, joiner, c.Addr(joiner), c.KeyID(joiner), false); err != nil {
		t.Fatalf("the repeated join of %s, which this cluster had sent its state, was refused: %v", joiner, err)
	}
	if _, member := memberOf(c.Node(leader).State(), joiner); !member {
		t.Fatalf("the repeated join of %s completed with no row", joiner)
	}
}

// TestARepeatedJoinByAnotherKeyAfterACutJoinIsStillRefused: [BUG-0971 review: the vouch for a cut
// join is held to the key the first attempt saw, so another machine on the same address, which
// holds the old log but has a key this leader never saw, is not vouched for]. The joiner is cut at
// its registration, restarted on its own Raft directory with a fresh key, and the join repeated
// with the new key id: the refusal of a node that holds state and has no row must stand (it names no cluster after
// the restart, so the text is the sibling refusal's).
func TestARepeatedJoinByAnotherKeyAfterACutJoinIsStillRefused(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{Late: 1, Voters: 3, NoDetection: true})
	c.AwaitConverged(30 * time.Second)
	joiner := c.OpenJoiner()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	leader := c.AwaitLeader(10 * time.Second)

	c.FailRegistrations(1)
	_, err := c.Membership(leader).Join(ctx, joiner, c.Addr(joiner), c.KeyID(joiner), false)
	if err == nil || !strings.Contains(err.Error(), "failed on purpose") {
		t.Fatalf("SCENARIO NOT REACHED: the first join of %s should fail at its registration, got: %v", joiner, err)
	}
	if c.Node(joiner).State().ClusterID == ([16]byte{}) {
		t.Fatalf("SCENARIO NOT REACHED: %s holds no state of this cluster", joiner)
	}
	oldKey := c.KeyID(joiner)
	c.Kill(joiner)
	c.NewKey(joiner)
	c.RestartUnsynced(joiner)
	if c.KeyID(joiner) == oldKey {
		t.Fatalf("SCENARIO NOT REACHED: %s kept its key", joiner)
	}

	_, err = c.Membership(leader).Join(ctx, joiner, c.Addr(joiner), c.KeyID(joiner), false)
	if err == nil {
		t.Fatalf("a join of %s by a key this leader never saw, on the old log, was not refused", joiner)
	}
	// The restarted node has applied nothing, so it holds state and names no cluster: the same
	// guard (identityHoldsStateWithoutRow's sibling) refuses it, with its own text.
	if !strings.Contains(err.Error(), "holds Raft state") {
		t.Fatalf("the refusal is not the one for a node that holds state and has no row: %v", err)
	}
	if _, member := memberOf(c.Node(leader).State(), joiner); member {
		t.Fatalf("the refused join committed a row for %s", joiner)
	}
}
