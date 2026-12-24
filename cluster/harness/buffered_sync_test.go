package harness_test

import (
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

const syncDB, syncBucket = "load", "Box"

// TestAKillAfterSyncDatabaseLosesNoAnsweredWrite: three nodes, a buffered database loaded through every
// node, sync_database through another, then each node killed in turn and restarted, and every id
// answered before the sync is read back through a node that did not write it. The sync must have reached
// every member (synced_nodes 3), which is what a kill of any one of them relies on. Against: a sync that
// answers without asking the peers, one that counts only itself, and a restart that forgets an answered
// write. (The harness kill is a process death, not a power cut: it keeps the page cache, so the loss a
// missing fsync causes is for a test that runs kill -9 on real machines to show.)
func TestAKillAfterSyncDatabaseLosesNoAnsweredWrite(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true})
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.CreateDatabaseWithOptions(proofCtx(t), wire.CreateDatabaseRequest{Name: syncDB, RF: 1, Durability: cluster.DurabilityWordBuffered}); err != nil {
		t.Fatalf("creating the buffered database: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	var bucketErr error
	for range 20 {
		c.AwaitLeases(30 * time.Second)
		if _, bucketErr = leader.CreateBucket(proofCtx(t), syncDB, syncBucket, wire.Field{Name: "name", Type: "string"}); !harness.IsTransientRefusal(bucketErr) {
			break
		}
	}
	if bucketErr != nil {
		t.Fatalf("creating the bucket: %v", bucketErr)
	}
	c.AwaitLeases(30 * time.Second)

	ids := c.IDs()
	var answered []string
	for i := range 60 {
		id := fmt.Sprintf("load-%03d", i)
		var last error
		for range 20 {
			_, last = c.Node(ids[i%len(ids)]).Insert(proofCtx(t), syncDB, syncBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "Ada " + id}})
			if last == nil || !harness.IsTransientRefusal(last) {
				break
			}
			c.AwaitLeases(30 * time.Second)
		}
		if last != nil {
			t.Fatalf("insert of %s: %v", id, last)
		}
		answered = append(answered, id)
	}
	synced, err := c.Node(ids[1]).SyncDatabase(proofCtx(t), syncDB)
	if err != nil {
		t.Fatalf("sync_database: %v", err)
	}
	if synced.SyncedNodes != len(ids) {
		t.Fatalf("sync_database confirmed %d nodes, want %d", synced.SyncedNodes, len(ids))
	}
	for _, victim := range ids {
		c.Kill(victim)
		c.Restart(victim)
	}
	c.AwaitLeases(60 * time.Second)
	reader := c.Node(ids[0])
	for _, id := range answered {
		var last error
		for range 20 {
			last = harness.RetryThroughDeclarationHold(func() error {
				_, err := reader.Get(proofCtx(t), syncDB, syncBucket, id)
				return err
			})
			if last == nil || !harness.IsTransientRefusal(last) {
				break
			}
			c.AwaitLeases(30 * time.Second)
		}
		if last != nil {
			t.Errorf("%s was answered before sync_database and cannot be read after every node was killed and restarted: %v", id, last)
		}
	}
}
