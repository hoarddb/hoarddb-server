package harness_test

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestSlotMoveOfAMemoryDatabaseIsRefused: [a memory database's document writes are unlogged, so a slot move
// that seeds a pair at a cut and then catches up from the log has nothing to prove the next record follows. The
// engine never starts that move: activating a joiner is refused while any database keeps one copy, and a memory
// database always does]. The refusal names the memory database and its way out, the joiner stays joining and
// every document is still served. [BREAK: memoryDatabases returns nil: the refusal loses the memory database's
// name and the dump advice.]
func TestSlotMoveOfAMemoryDatabaseIsRefused(t *testing.T) {
	opts := harness.Options{Late: 1, NoDetection: true, Seed: wire.SeedOptions{SlotsInFlight: 8, ChunkEntries: 2}}
	c := harness.NewCluster(t, 3, opts)
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	ctx := proofCtx(t)
	if _, err := leader.CreateDatabaseWithStorage(ctx, "cache", 1, "memory"); err != nil {
		t.Fatalf("creating the memory database: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	var bucketErr error
	for range 20 {
		c.AwaitLeases(30 * time.Second)
		if _, bucketErr = leader.CreateBucket(ctx, "cache", "Session", wire.Field{Name: "User", Type: "string"}); !harness.IsTransientRefusal(bucketErr) {
			break
		}
	}
	if bucketErr != nil {
		t.Fatalf("creating the bucket: %v", bucketErr)
	}
	c.AwaitLeases(30 * time.Second)
	ids := make([]string, 40)
	for i := range ids {
		ids[i] = fmt.Sprintf("s%03d", i)
		var last error
		for range 20 {
			_, last = c.Node("n1").Insert(ctx, "cache", "Session", bson.D{{Key: "_id_", Value: ids[i]}, {Key: "User", Value: "ada"}})
			if last == nil || !harness.IsTransientRefusal(last) {
				break
			}
			c.AwaitLeases(30 * time.Second)
		}
		if last != nil {
			t.Fatalf("insert %s: %v", ids[i], last)
		}
	}
	added := c.AddNode()
	err := c.Node(c.AwaitLeader(10*time.Second)).Activate(ctx, added)
	if err == nil {
		t.Fatalf("activating %s moved slots of an RF 1 memory database: the seed of an unlogged pair cannot prove its catch-up", added)
	}
	for _, want := range []string{"memory database cache", "cannot hand the only copy of a slot", "Nothing was changed", "hoarddb dump"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("refusal %q lacks %q", err, want)
		}
	}
	for _, member := range c.Node("n1").State().Members {
		if member.ID == added && member.State != cluster.MemberJoining {
			t.Errorf("%s is %s after the refused activation, want joining", added, member.State)
		}
	}
	for _, id := range ids {
		if _, err := c.Node("n1").Get(ctx, "cache", "Session", id); err != nil {
			t.Errorf("read of %s after the refused activation: %v", id, err)
		}
	}
}
