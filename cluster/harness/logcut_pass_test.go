package harness_test

import (
	"fmt"
	"regexp"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

var passSegmentName = regexp.MustCompile(`^wal_\d+\.log$`)

// passSegmentNames lists the segment files of a node's log, the spare not included.
func passSegmentNames(t *testing.T, c *harness.Cluster, id string) []string {
	t.Helper()
	var names []string
	for _, name := range cutLogFiles(t, c, id) {
		if passSegmentName.MatchString(name) {
			names = append(names, name)
		}
	}
	return names
}

// TestASingleMemberDropsToItsTailAfterABulkLoad is the field observation of BUG-0829 as a test: one member
// loads many segments into one bucket, and with no age window the automatic pass takes the log down to its
// last segments within two retention ticks, with every loaded document still readable after a restart. [BREAK:
// never start the pass from the tick]
func TestASingleMemberDropsToItsTailAfterABulkLoad(t *testing.T) {
	const tick = 200 * time.Millisecond
	c := harness.NewCluster(t, 1, harness.Options{RetentionCheck: tick, LogPolicy: &wire.LogPolicy{Window: 0, MaxBytes: 1 << 40}})
	node := c.IDs()[0]
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.CreateDatabaseRF(proofCtx(t), proofDB, 1); err != nil {
		t.Fatalf("creating the database: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	if err := proofCreateBucket(t, c, leader); err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	c.AwaitLeases(30 * time.Second)
	c.SmallLogSegments(node, 2048)

	const documents = 400
	for i := range documents {
		proofInsert(t, c, node, fmt.Sprintf("bulk-%d", i), "Ada")
	}
	c.Await("the log to drop to its tail", 30*time.Second, func() bool { return len(passSegmentNames(t, c, node)) <= 2 })
	// The segment number only rises: a first remaining segment numbered 6 or more proves the load made that
	// many and the pass removed them, not that the load never made them.
	names := passSegmentNames(t, c, node)
	var firstIndex int
	if _, err := fmt.Sscanf(names[0], "wal_%d.log", &firstIndex); err != nil || firstIndex < 6 {
		t.Fatalf("SCENARIO NOT REACHED: the oldest remaining segment is %s, want a number of 6 or more (the load made few segments)", names[0])
	}

	c.Stop(node)
	c.Restart(node)
	c.AwaitLeases(30 * time.Second)
	for i := range documents {
		if !proofRead(t, c, node, fmt.Sprintf("bulk-%d", i)) {
			t.Fatalf("bulk-%d does not read back after the pass and a restart", i)
		}
	}
}
