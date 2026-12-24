package harness_test

import (
	"slices"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestBUG1015AwaitLeasesOnWaitsOnlyOnTheNamedNodes (BUG-1015): a node a test has partitioned
// away keeps running but cannot reach the leader to renew its lease, so the wait over every
// running node can never be met while it is cut off. AwaitLeasesOn waits only on the nodes the
// test names: here the two that still form a majority, with the cut-off node still running.
func TestBUG1015AwaitLeasesOnWaitsOnlyOnTheNamedNodes(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{FastDetection: true, WCTimeout: 5 * time.Second})
	leader := c.AwaitLeader(10 * time.Second)
	var served []string
	var cut string
	for _, id := range c.IDs() {
		if id == leader || cut != "" {
			served = append(served, id)
		} else {
			cut = id
		}
	}
	if cut == "" || len(served) != 2 {
		t.Fatalf("split of %v around leader %s: served %v cut %q, want two serving nodes and one cut off", c.IDs(), leader, served, cut)
	}
	c.Partition(served, []string{cut})
	c.Await("the cut-off node is committed down", 30*time.Second, func() bool {
		for _, member := range c.Node(leader).State().Members {
			if member.ID == cut && (member.State == cluster.MemberDown || member.State == cluster.MemberDead) {
				return true
			}
		}
		return false
	})
	if !slices.Contains(c.Running(), cut) {
		t.Fatalf("the cut-off node %s is not running; the wait would not be exercised", cut)
	}
	leader = c.AwaitLeader(10 * time.Second)
	if err := c.Node(leader).SetSetting(proofCtx(t), "probe_failures", 1000); err != nil {
		t.Fatalf("setting probe_failures: %v", err)
	}
	// The cut-off node is running and cannot hold a valid lease; the wait must look only at the
	// two named nodes and return.
	c.AwaitLeasesOn(served, 20*time.Second)
}
