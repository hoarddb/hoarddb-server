package harness_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestAFreshNewerNodeTakesTheClustersFormatUntilFinalize: the join leg of a mixed format. L is the
// build's state level and F(L) its ring format. First
// case: a fresh stand-in for the next release ({L, L+1, L}) joins three nodes of this build at
// version L, pulls its pairs and serves; its FORMAT is F(L) and its
// CLUSTER_VERSION L, and restarted as this build on the same directory it opens and reads every
// acknowledged write. This case is green on the base by accident: the persona is this build and
// writes this build's constant; it stays as the regression guard that a fresh directory is
// f(Min), not f(Max). Second case: a fresh {L, L+1, L+1} node that bootstraps alone applies its own
// BOOTSTRAP at L+1 and ends with markers L+1 and F(L)+1. Against: a fresh directory marked f(Max), and no
// raise on the BOOTSTRAP.
func TestAFreshNewerNodeTakesTheClustersFormatUntilFinalize(t *testing.T) {
	t.Run("joins a cluster at the build's level", func(t *testing.T) {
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
		own, _ := wire.RingFormatOfLevel(cluster.StateLevel)
		want := rollingMarkers{format: fmt.Sprintf("hoarddb ring format %d\n", own), clusterVersion: fmt.Sprintf("hoarddb cluster version %d\n", cluster.StateLevel)}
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
	t.Run("bootstraps alone one level above the build", func(t *testing.T) {
		c := harness.NewCluster(t, 1, harness.Options{StateRanges: map[string]cluster.StateRange{"n1": {Min: cluster.StateLevel, Max: cluster.StateLevel + 1, Writes: cluster.StateLevel + 1}}})
		c.AwaitLeader(10 * time.Second)
		c.Await("n1 one version above the build", 30*time.Second, func() bool { return c.Node("n1").State().ClusterVersion == cluster.StateLevel+1 })
		own, _ := wire.RingFormatOfLevel(cluster.StateLevel)
		want := rollingMarkers{format: fmt.Sprintf("hoarddb ring format %d\n", own+1), clusterVersion: fmt.Sprintf("hoarddb cluster version %d\n", cluster.StateLevel+1)}
		c.Await("n1's markers one level above the build", 30*time.Second, func() bool { return readRollingMarkers(t, c.DataDir("n1")) == want })
	})
}
