package harness_test

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestAFreshNewerNodeTakesTheClustersFormatUntilFinalize: the join leg of a mixed format. First
// case: a fresh stand-in for the next release ({7, 8, 7}) joins three nodes of this build at
// version 7, pulls its pairs and serves; its FORMAT is 15 and its
// CLUSTER_VERSION 7, and restarted as this build on the same directory it opens and reads every
// acknowledged write. This case is green on the base by accident: the persona is this build and
// writes this build's constant; it stays as the regression guard that a fresh directory is
// f(Min), not f(Max). Second case: a fresh {7, 8, 8} node that bootstraps alone applies its own
// BOOTSTRAP at 8 and ends with markers 8 and 16. Against: a fresh directory marked f(Max), and no
// raise on the BOOTSTRAP.
func TestAFreshNewerNodeTakesTheClustersFormatUntilFinalize(t *testing.T) {
	t.Run("joins a cluster at 7", func(t *testing.T) {
		const joiner = "n4"
		c, acked := t3Cluster(t, 2, 24, harness.Options{StateRanges: map[string]cluster.StateRange{joiner: nextReleaseRange()}})
		if added := c.AddNode(); added != joiner {
			t.Fatalf("the harness added %s, want %s", added, joiner)
		}
		c.ActivateWhileSeedingMoves(joiner, quorumSeedingStall, quorumSeedingBudget)
		c.AwaitConverged(60 * time.Second)
		c.AwaitLeases(30 * time.Second)
		if held := t3Compare(t, c, joiner, acked); held == 0 {
			t.Fatalf("SCENARIO NOT REACHED: the joiner %s holds none of the %d documents", joiner, len(acked))
		}
		acked = append(acked, rollingWrites(t, c, joiner, "joined", 8)...)
		want := rollingMarkers{format: "hoarddb ring format 15\n", clusterVersion: "hoarddb cluster version 7\n"}
		if got := readRollingMarkers(t, c.DataDir(joiner)); got != want {
			t.Fatalf("the fresh stand-in's markers are %+v, want %+v", got, want)
		}
		c.Kill(joiner)
		c.SetStateRange(joiner, cluster.BuildStateRange())
		c.Restart(joiner)
		c.AwaitConverged(60 * time.Second)
		c.AwaitLeases(30 * time.Second)
		requireActiveMember(t, c, joiner)
		rollingReadEverywhere(t, c, acked)
	})
	t.Run("bootstraps alone at 8", func(t *testing.T) {
		c := harness.NewCluster(t, 1, harness.Options{StateRanges: map[string]cluster.StateRange{"n1": {Min: cluster.StateLevel, Max: cluster.StateLevel + 1, Writes: cluster.StateLevel + 1}}})
		c.AwaitLeader(10 * time.Second)
		c.Await("n1 at version 8", 30*time.Second, func() bool { return c.Node("n1").State().ClusterVersion == cluster.StateLevel+1 })
		want := rollingMarkers{format: "hoarddb ring format 16\n", clusterVersion: "hoarddb cluster version 8\n"}
		c.Await("n1's markers at 8 and 16", 30*time.Second, func() bool { return readRollingMarkers(t, c.DataDir("n1")) == want })
	})
}
