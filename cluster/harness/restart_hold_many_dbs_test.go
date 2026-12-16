package harness_test

import (
	"context"
	"fmt"
	"math/bits"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// manyDBsListingBound is how long a restarted follower may take to serve a listing of every one
// of manyDBsCount databases. The proof each held pair needs is bounded (step_down_ms + heartbeat_ms
// plus a catch-up); what grew with the databases was the round trips to prove them. With every copy
// seeded before the restart, on one VM: next 28 to 34 s, this build 16.6 to 16.9 s (about 21 s when
// some batches came back late). The rest of this build's time is spent after the proof, on the last
// database (its listing is admitted and runs out of its attempt before the scan; cause not found).
const manyDBsListingBound = 25 * time.Second

// manyDBsCount is how many RF 3 databases the test makes: every pair a listing touches on the
// restarted node is held, about 2,700 per database. HOARDDB_TEST_MANY_DBS overrides it for a
// measurement; under the race detector the default is 4, enough to batch every database and peer.
func manyDBsCount(t *testing.T) int {
	if raw := os.Getenv("HOARDDB_TEST_MANY_DBS"); raw != "" {
		count, err := strconv.Atoi(raw)
		if err != nil || count < 1 {
			t.Fatalf("HOARDDB_TEST_MANY_DBS=%q is not a count", raw)
		}
		return count
	}
	if raceEnabled {
		return 4
	}
	return 25
}

// manyDBsAttempts is how many restarts the test tries before it gives up on a vacuous one.
const manyDBsAttempts = 3

// TestARestartedFollowerServesTheListingsOfManyDatabasesSoon is BUG-0973's acceptance shape: a
// 3-node ring with many RF 3 databases, one follower restarted, and a listing of every database
// through it (the CLI's 'use' runs one). Each listing needs every pair the node owns proved, and
// each proof asked every other copy for its position one pair at a time, so the time grew with
// pairs x peers round trips.
//
// A restart that sends no position batch exercised no hold, and its time measures nothing (review
// N4): the follower is restarted again, up to manyDBsAttempts times, and the test fails only when
// every attempt is vacuous or a real one exceeds the bound. Each attempt's counts are logged.
// HOARDDB_TEST_MANY_DBS sets the database count and HOARDDB_TEST_MANY_DBS_DELAY a delay added to
// every write on the follower's data channel, for a measurement.
func TestARestartedFollowerServesTheListingsOfManyDatabasesSoon(t *testing.T) {
	if testing.Short() {
		t.Skip("makes a dozen databases and restarts a node")
	}
	count := manyDBsCount(t)
	// No failure detection: under -race a kill and restart outlasts failover_ms, the detector commits
	// the follower down (epoch 3 to 4), its slots fail over to the other two, and the returned
	// follower owns nothing, so every listing through it was served in 6 to 8 s with no batch sent
	// and nothing proved (10 of 10 runs, each restart). This test is about the hold of a restarted
	// follower that is still a member, the field's case, not about a failover.
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true})
	leaderID := c.AwaitLeader(10 * time.Second)
	leader := c.Node(leaderID)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Minute)
	defer cancel()
	names := make([]string, count)
	for i := range names {
		names[i] = fmt.Sprintf("many%02d", i)
		if err := proofRetryTransient(c, func() error { _, err := leader.CreateDatabaseRF(ctx, names[i], 3); return err }); err != nil {
			t.Fatalf("creating database %s: %v", names[i], err)
		}
	}
	c.AwaitConverged(30 * time.Second)
	for _, name := range names {
		// BUG-1135: a bucket create can come back UNAVAILABLE with an outcome its refusal calls safe to
		// repeat; ledgerRetrySetup sends again on it, as on the transient refusals.
		if err := ledgerRetrySetup(c, func() error {
			_, err := leader.CreateBucket(ctx, name, proofBucket, wire.Field{Name: "name", Type: "string"})
			return err
		}); err != nil {
			t.Fatalf("creating the bucket in %s: %v", name, err)
		}
	}
	c.AwaitLeases(30 * time.Second)
	follower := ""
	for _, id := range c.IDs() {
		if id != leaderID {
			follower = id
			break
		}
	}
	var delay time.Duration
	if raw := os.Getenv("HOARDDB_TEST_MANY_DBS_DELAY"); raw != "" {
		var err error
		if delay, err = time.ParseDuration(raw); err != nil {
			t.Fatalf("HOARDDB_TEST_MANY_DBS_DELAY=%q: %v", raw, err)
		}
	}
	for _, id := range c.IDs() {
		if id != follower && delay > 0 {
			c.DelayChannel(follower, id, transport.ChannelData, delay)
		}
	}
	dbIDs := map[string]uint64{}
	for _, db := range leader.State().Databases {
		dbIDs[db.Name] = uint64(db.ID)
	}
	run := manyDBsRun{t: t, c: c, ctx: ctx, follower: follower, names: names, dbIDs: dbIDs}
	for attempt := 1; attempt <= manyDBsAttempts; attempt++ {
		// Restart only once every copy is seeded: a follower restarted while its copies still seed has
		// nothing to prove for them, and its listing then waits on the seed, not on the hold this test
		// measures (one run waited 60 s on a copy "still seeding").
		// BUG-1135: the seeding of 25 RF 3 databases ran past a fixed 5 min on a test VM; the wait is
		// bounded by the seeding moving, as a joiner's is.
		c.AwaitWhileSeedingMoves("every copy of every database seeded", replaceSeedStall, replaceSeedCeiling, seededAll(c, len(c.IDs())*count*8192))
		c.AwaitLeases(30 * time.Second)
		took, stats, state := run.restartAndList()
		t.Logf("BUG-0973 measurement, attempt %d: %d databases served a listing through the restarted follower %s %s after it was restarted; position batches %+v; %s",
			attempt, count, follower, took.Round(time.Millisecond), stats, state)
		if stats.Sent == 0 {
			continue // vacuous: no hold was proved on this restart
		}
		if raceEnabled {
			t.Logf("under the race detector the time is not held to the %s bound", manyDBsListingBound)
			return
		}
		if took > manyDBsListingBound {
			t.Fatalf("the restarted follower served a listing of all %d databases only %s after its restart, want under %s: its held pairs are proved round trip by round trip (position batches %+v: a late batch sends its pairs back to one query each)",
				count, took.Round(time.Millisecond), manyDBsListingBound, stats)
		}
		return
	}
	t.Fatalf("none of %d restarts of the follower sent a position batch, so the restart hold was never exercised and no time was measured", manyDBsAttempts)
}

// seededAll reports whether no node has pairs queued for a pull and the leader has committed want
// SEEDED bits.
func seededAll(c *harness.Cluster, want int) func() bool {
	return func() bool {
		for _, id := range c.Running() {
			if c.Node(id).SeedingPairs() > 0 {
				return false
			}
		}
		seeded := 0
		for _, row := range c.Node(c.AwaitLeader(30 * time.Second)).State().SeedBitmaps {
			for _, octet := range row.Bits {
				seeded += bits.OnesCount8(octet)
			}
		}
		return seeded == want
	}
}

// manyDBsRun restarts the follower and lists every database through it.
type manyDBsRun struct {
	t        *testing.T
	c        *harness.Cluster
	ctx      context.Context
	follower string
	names    []string
	dbIDs    map[string]uint64
}

// restartAndList kills and restarts the follower, lists every database through it until each
// serves, and returns the time from the restart, the follower's batch counts and its member state
// as the leader saw it at the end (to explain a vacuous attempt).
func (r manyDBsRun) restartAndList() (time.Duration, wire.HandoffBatchStats, string) {
	t, c := r.t, r.c
	epochBefore := c.Node(c.AwaitLeader(30 * time.Second)).State().Epoch
	c.Kill(r.follower)
	began := time.Now()
	c.Restart(r.follower)
	node := c.Node(r.follower)
	served := make([]bool, len(r.names))
	left := len(r.names)
	var last error
	logged := time.Now()
	for left > 0 {
		if time.Since(logged) >= 5*time.Second {
			logged = time.Now()
			waiting := ""
			for i, name := range r.names {
				if !served[i] {
					waiting = fmt.Sprintf("; %s held %+v", name, node.HandoffHoldCounts(r.dbIDs[name]))
					break
				}
			}
			t.Logf("%s after the restart: %d of %d databases served; position batches %+v%s; last refusal: %.200v",
				time.Since(began).Round(time.Second), len(r.names)-left, len(r.names), node.HandoffBatchStats(), waiting, last)
		}
		for i, name := range r.names {
			if served[i] {
				continue
			}
			attempt, stop := context.WithTimeout(r.ctx, 2*time.Second)
			_, err := node.ListPage(attempt, wire.ListPageRequest{Database: name, Bucket: proofBucket})
			stop()
			if err == nil {
				served[i] = true
				left--
				continue
			}
			last = err
		}
		if took := time.Since(began); left > 0 && took > 3*manyDBsListingBound {
			t.Fatalf("%d of %d databases still refuse a listing through the restarted follower %s after %s; the last refusal: %v", left, len(r.names), r.follower, took, last)
		}
	}
	took := time.Since(began)
	state := "no leader"
	if leaderID := c.AwaitLeader(30 * time.Second); leaderID != "" {
		current := c.Node(leaderID).State()
		state = fmt.Sprintf("epoch %d before the kill and %d after the listings, leader %s", epochBefore, current.Epoch, leaderID)
		for _, m := range current.Members {
			if m.ID == r.follower {
				state += fmt.Sprintf(", follower %s", m.State)
			}
		}
	}
	return took, node.HandoffBatchStats(), state
}
