package harness_test

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// passesOverDistinct is the BUG-1071 check: a seeding driver that runs one pass per state_seq
// never ran more passes than the distinct state_seq values counted for it.
func passesOverDistinct(passes, distinct int64) bool {
	return passes > 0 && passes <= distinct
}

// TestSeedPassCountIsExactWhereSamplingMisses: the BeforeSeedPass hook hands the test the
// state_seq every pass judges, so the count of distinct values is exact however seldom anyone
// else looks. The same seeding is watched by a sampler of the joiner's state_seq that looks only
// twice (after AddNode returns and after the joiner is seeded): the slowest form of the poller
// the test used before BUG-1071, which misses every value committed between its looks. The
// sampled count fails the check; the hook count passes it.
// [BREAK: revert b4e29eb22 so BeforeSeedPass carries no state_seq; the count must then come
// from sampling, which this schedule defeats]
func TestSeedPassCountIsExactWhereSamplingMisses(t *testing.T) {
	var (
		mu     sync.Mutex
		judged = map[string]map[uint64]struct{}{}
	)
	c, _ := t3Cluster(t, 2, 6, harness.Options{
		Seed: wire.SeedOptions{SlotsInFlight: 8},
		BeforeSeedPass: func(_ context.Context, id string, stateSeq uint64) {
			mu.Lock()
			defer mu.Unlock()
			if judged[id] == nil {
				judged[id] = map[uint64]struct{}{}
			}
			judged[id][stateSeq] = struct{}{}
		},
	})
	added := c.AddNode()
	node := c.Node(added)
	sampled := map[int64]struct{}{node.State().StateSeq: {}}

	leader := c.Node(c.AwaitLeader(10 * time.Second))
	c.AwaitWhileSeedingMoves("the joiner to be seeded", 2*time.Minute, 5*time.Minute, func() bool { return leader.CheckSeeded(proofCtx(t), added) == nil })
	sampled[node.State().StateSeq] = struct{}{}

	passes := node.SeedPasses()
	mu.Lock()
	exact := int64(len(judged[added]))
	mu.Unlock()
	sparse := int64(len(sampled))
	t.Logf("%d passes; hook counted %d distinct state_seq values, sampler %d", passes, exact, sparse)

	if passesOverDistinct(passes, sparse) {
		t.Fatalf("the two-look sampler saw %d values for %d passes: the schedule did not defeat sampling, so this test proves nothing", sparse, passes)
	}
	if !passesOverDistinct(passes, exact) {
		t.Fatalf("the joiner ran %d reconcile passes over %d distinct state_seq values judged by its passes", passes, exact)
	}
}
