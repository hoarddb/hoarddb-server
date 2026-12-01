package harness_test

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestBUG0972BootSweepMeasurement is the fix note's build step 2.4, a measurement and not a gate:
// it runs only with HOARDDB_TEST_BUG0972_SWEEP=1. Three nodes hold HOARDDB_TEST_MANY_DBS (default
// 25) RF 2 databases; a follower is restarted, and the test logs how long its copy catch-up queue
// takes to offer and finish the boot sweep (every ready copy pair it does not own, offered once
// because the current mark is memory-only), the queue's peak, and the restart hold's position
// batches (BUG-0973) beside the listing time. It then restarts the follower again with the third
// node stalled (silent, never committed down: no failure detection) for silentFor, logs what the
// four workers did meanwhile, lets the node answer again and logs how long the queue then takes to
// empty.
func TestBUG0972BootSweepMeasurement(t *testing.T) {
	if os.Getenv("HOARDDB_TEST_BUG0972_SWEEP") != "1" {
		t.Skip("a measurement: set HOARDDB_TEST_BUG0972_SWEEP=1")
	}
	const rf, silentFor = 2, 20 * time.Second
	count := manyDBsCount(t)
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true})
	leaderID := c.AwaitLeader(10 * time.Second)
	leader := c.Node(leaderID)
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Minute)
	defer cancel()
	names := make([]string, count)
	for i := range names {
		names[i] = fmt.Sprintf("sweep%02d", i)
		if err := proofRetryTransient(c, func() error { _, err := leader.CreateDatabaseRF(ctx, names[i], rf); return err }); err != nil {
			t.Fatalf("creating database %s: %v", names[i], err)
		}
	}
	c.AwaitConverged(30 * time.Second)
	for _, name := range names {
		if err := proofRetryTransient(c, func() error {
			_, err := leader.CreateBucket(ctx, name, proofBucket, wire.Field{Name: "name", Type: "string"})
			return err
		}); err != nil {
			t.Fatalf("creating the bucket in %s: %v", name, err)
		}
	}
	c.AwaitLeases(30 * time.Second)
	follower, third := "", ""
	for _, id := range c.IDs() {
		switch {
		case id == leaderID:
		case follower == "":
			follower = id
		default:
			third = id
		}
	}
	state := leader.State()
	dbIDs := map[string]uint64{}
	for _, db := range state.Databases {
		dbIDs[db.Name] = uint64(db.ID)
	}
	table := cluster.BuildTable(state)
	copyPairs := 0
	for slot := range uint16(8192) {
		owner, _ := table.Owner(slot, rf)
		for _, member := range table.Copies(slot, rf) {
			if member.ID == follower && owner.ID != follower {
				copyPairs += count
			}
		}
	}
	t.Logf("BUG-0972 sweep: %d RF %d databases, follower %s holds %d ready copy pairs it does not own", count, rf, follower, copyPairs)

	run := manyDBsRun{t: t, c: c, ctx: ctx, follower: follower, names: names, dbIDs: dbIDs}
	c.Await("every copy of every database seeded", 10*time.Minute, seededAll(c, rf*count*8192))
	c.AwaitLeases(30 * time.Second)
	took, batches, where := run.restartAndList()
	listed := time.Now()
	node := c.Node(follower)
	drained := awaitSweep(t, node, copyPairs/2, 10*time.Minute)
	t.Logf("BUG-0972 sweep, healthy restart: listing of %d databases served %s after the restart; position batches %+v; %s",
		count, took.Round(time.Millisecond), batches, where)
	t.Logf("BUG-0972 sweep, healthy restart: the queue emptied %s after the restart (%s after the listing); stats %+v",
		(took + drained.at.Sub(listed)).Round(time.Millisecond), drained.at.Sub(listed).Round(time.Millisecond), drained.stats)

	// The silent peer: third stops answering with its connections open, and nothing commits it down.
	c.Await("every copy of every database seeded", 10*time.Minute, seededAll(c, rf*count*8192))
	// The stall starts right after the restart, which waits for every running node's lease and so
	// cannot run with a node stalled; the sweep takes minutes, so nearly all of it meets the stall.
	c.Kill(follower)
	c.Restart(follower)
	c.Stall(third, true)
	began := time.Now()
	node = c.Node(follower)
	t.Logf("BUG-0972 sweep, %s stalled once the follower restarted: %+v", third, node.CatchUpQueueStats())
	var silent wire.CatchUpQueueStats
	for time.Since(began) < silentFor {
		time.Sleep(time.Second)
		silent = node.CatchUpQueueStats()
		t.Logf("BUG-0972 sweep, %s silent, %s after the restart: %+v", third, time.Since(began).Round(time.Second), silent)
	}
	c.Stall(third, false)
	answered := time.Now()
	after := awaitSweep(t, node, 0, 10*time.Minute)
	t.Logf("BUG-0972 sweep, silent peer: over %s with %s silent the workers started %d runs, %d failed, peak %d running, %d pairs queued; after it answered again the queue emptied in %s; stats %+v",
		silentFor, third, silent.Started, silent.Failed, silent.PeakRunning, silent.Queued, after.at.Sub(answered).Round(time.Millisecond), after.stats)
}

type sweepEnd struct {
	at    time.Time
	stats wire.CatchUpQueueStats
}

// awaitSweep waits until the node's queue has taken at least offered pairs and holds none, logging
// its counters every 5 s.
func awaitSweep(t *testing.T, node *wire.Node, offered int, bound time.Duration) sweepEnd {
	t.Helper()
	began, logged := time.Now(), time.Now()
	for {
		stats := node.CatchUpQueueStats()
		if stats.Queued == 0 && stats.Offered >= uint64(offered) && stats.Offered > 0 {
			return sweepEnd{at: time.Now(), stats: stats}
		}
		if time.Since(logged) >= 5*time.Second {
			logged = time.Now()
			t.Logf("BUG-0972 sweep: %s: %+v", time.Since(began).Round(time.Second), stats)
		}
		if time.Since(began) > bound {
			t.Fatalf("the catch-up queue did not empty in %s: %+v", bound, stats)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
