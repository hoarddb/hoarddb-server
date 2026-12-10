package harness_test

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestALoneNodeKeepsItsDataAcrossAStop (A1a-9, passes before and after: a cluster of one is what a
// cluster-off node already was, so this pins what the zero-config start relies on): one node takes
// a write and is stopped cleanly, the way SIGTERM stops a server. The stop returns at once,
// because there is no other voter to hand leadership to, and the reopened node elects itself and
// still holds the write.
func TestALoneNodeKeepsItsDataAcrossAStop(t *testing.T) {
	c := harness.NewCluster(t, 1, harness.Options{})
	lone := c.AwaitLeader(10 * time.Second)
	node := c.Node(lone)
	if _, err := node.CreateDatabaseRF(proofCtx(t), proofDB, 1); err != nil {
		t.Fatalf("creating the database: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	if err := proofCreateBucket(t, c, node); err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	c.AwaitLeases(30 * time.Second)
	if _, err := node.Insert(proofCtx(t), proofDB, proofBucket, bson.D{{Key: "_id_", Value: "ada"}, {Key: "name", Value: "Ada"}}); err != nil {
		t.Fatalf("writing before the stop: %v", err)
	}

	began := time.Now()
	c.Stop(lone)
	if took := time.Since(began); took > 5*time.Second {
		t.Errorf("stopping a lone node took %s, want it at once: there is no other voter to hand leadership to", took.Round(time.Millisecond))
	}
	c.Restart(lone)
	if got := c.AwaitLeader(10 * time.Second); got != lone {
		t.Fatalf("after the restart the leader is %q, want the lone node %q to elect itself", got, lone)
	}
	if _, err := c.Node(lone).Get(proofCtx(t), proofDB, proofBucket, "ada"); err != nil {
		t.Fatalf("reading the write after the restart: %v", err)
	}
}
