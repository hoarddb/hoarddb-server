package harness_test

import (
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestARegistrationCarriesTheJoinersRangeNotTheLeaders (cluster-version spec 4.2, finding M3; the
// guard RU-2 removed with TestAJoinCarriesTheJoinersRangeIntoTheRegistration): a leader that runs
// 1 to 2 holds a cluster at version 1; a joiner that runs 1 only contains version 1, so the identity
// ask admits it. A finalize to 2 commits between that ask and REGISTER_MEMBER (AfterJoinerAdded). The
// registration carries the joiner's own range, so the state machine refuses it with text F8 and no
// member row exists. Against: REGISTER_MEMBER filled from the leader's range (Raft.RegisterJoiner's
// zero fallback, which `Range: identity.Range` in wire.Node.runJoin prevents): it registers a joining
// member that can never run version 2.
func TestARegistrationCarriesTheJoinersRangeNotTheLeaders(t *testing.T) {
	armed := make(chan struct{})
	var c *harness.Cluster
	c = joinCluster(t, 1, 1, func(o *harness.Options) {
		o.StateRanges = map[string]cluster.StateRange{"n1": {Min: 1, Max: 1, Writes: 1}, "n2": {Min: 1, Max: 1, Writes: 1}}
		o.AfterJoinerAdded = func(string) {
			select {
			case <-armed:
				if err := c.Node("n1").ProposeClusterVersion(1, 2); err != nil {
					t.Errorf("the finalize inside the join: %v", err)
				}
			default:
			}
		}
	})
	c.Kill("n1")
	c.SetStateRange("n1", cluster.StateRange{Min: 1, Max: 2, Writes: 1})
	c.Restart("n1")
	c.AwaitLeader(30 * time.Second)
	if got := c.Node("n1").State().ClusterVersion; got != 1 {
		t.Fatalf("SCENARIO NOT REACHED: the cluster is at version %d, want 1", got)
	}
	close(armed)
	joiner := c.OpenJoiner()
	_, err := joinAt(t, c, "n1", joiner, false)
	want := "the cluster moved to version 2 while the join was checked"
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("a joiner that runs version 1 only, the cluster moving to 2 before its registration: %v (want it to say %q)", err, want)
	}
	if _, ok := memberOf(c.Node("n1").State(), joiner); ok {
		t.Fatal("the refused registration left a member row")
	}
}
