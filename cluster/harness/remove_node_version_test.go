package harness_test

import (
	"slices"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestRemoveNodeIsRefusedWhileTheClusterRunsVersionSeven: [a removal commits a signed ledger entry
// that a member of the release before reads as an unknown field, so it is refused until the
// cluster is finalized to the version that carries it. Here the cluster runs 7: every member
// declares {7, 7}, a dead member is down, and then one member is rolled to a build that supports 8
// while the others stay on 7 (a mixed cluster); the statement is refused both times, names the
// finalize and the status that shows who is ready, and the row and the vote are untouched].
// BREAK: drop the cluster-version check from the leader's removal.
func TestRemoveNodeIsRefusedWhileTheClusterRunsVersionSeven(t *testing.T) {
	const level = 7
	seven := cluster.StateRange{Min: level, Max: level, Writes: level}
	ranges := map[string]cluster.StateRange{}
	for _, id := range []string{"n1", "n2", "n3", "n4", "n5"} {
		ranges[id] = seven
	}
	c := harness.NewCluster(t, 5, harness.Options{FastDetection: true, Voters: 5, StateRanges: ranges, WCTimeout: 5 * time.Second})
	leader := c.AwaitLeader(10 * time.Second)
	if got := c.Node(leader).State().ClusterVersion; got != level {
		t.Fatalf("the cluster runs version %d, want %d for the test", got, level)
	}
	victim := followerOf(t, c)
	c.Kill(victim)
	awaitRowIn(t, c, victim, removeDeadWait, cluster.MemberDown, cluster.MemberDead)
	voters := slices.Clone(c.Node(leader).State().Voters)

	refused := func(when string) {
		t.Helper()
		_, err := c.Membership(leader).RemoveNode(replaceCtx(t), victim, false)
		requireRefusal(t, err, cluster.CodeInvalidArgument, "cannot remove "+victim, "version 7", "finalize to 8", "status upgrade", "Finalize before the next release", "Nothing was changed")
		state := c.Node(leader).State()
		if row, ok := memberOf(state, victim); !ok || row.State == cluster.MemberRemoved {
			t.Fatalf("%s: the row of %s is %+v (present %v), want it untouched", when, victim, row, ok)
		}
		if !slices.Equal(state.Voters, voters) {
			t.Fatalf("%s: the voters moved from %v to %v", when, voters, state.Voters)
		}
	}
	refused("on a cluster of members that declare version 7")

	rolled := otherRunning(t, c, victim, leader)
	c.Kill(rolled)
	c.SetStateRange(rolled, cluster.StateRange{Min: level, Max: level + 1, Writes: level})
	c.Restart(rolled)
	refused("with one member rolled to a build that supports 8")
}
