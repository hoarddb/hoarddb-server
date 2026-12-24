package harness_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// passKillAtFirstRemoval waits until the automatic pass on node has removed one segment, kills the node while
// the pass is held there, and restarts it. The pass is let go once the kill has begun, as in
// cutKillAtFirstRemoval; unlike it, no sentinel exists, so nothing but the tick starts the pass.
func passKillAtFirstRemoval(t *testing.T, c *harness.Cluster, node string) {
	t.Helper()
	reached, release := make(chan struct{}), make(chan struct{})
	var once, freed sync.Once
	free := func() { freed.Do(func() { close(release) }) }
	restore := wire.SetLogCutHookForTest(func(id, stage string) {
		if id != node || stage != "removed" {
			return
		}
		parked := false
		once.Do(func() { parked = true; close(reached) })
		if parked {
			<-release
		}
	})
	defer restore()
	defer free()
	select {
	case <-reached:
	case <-time.After(3 * time.Minute):
		t.Fatalf("SCENARIO NOT REACHED: the automatic pass on %s removed no segment within 3 minutes", node)
	}
	stopping := c.Node(node).StoppingForTest()
	killed := make(chan struct{})
	go func() {
		defer close(killed)
		c.Kill(node)
	}()
	<-stopping
	free()
	<-killed
	restore()
	if err := c.TryRestart(node); err != nil {
		t.Fatalf("%s refused to open on the log its pass left after a kill inside the pass: %v", node, err)
	}
	c.AwaitConverged(time.Minute)
	c.AwaitLeader(time.Minute)
	c.AwaitLeases(time.Minute)
}

// TestAKillInsideThePassLosesNoAcknowledgedWrite (BUG-0829, the pass arm): the automatic pass, started by the
// retention tick with no sentinel, killed after its first removal on a member that keeps a copy of a database
// at two copies, leaves a prefix-cut log the node opens on; every acknowledged write reads back and a later
// pass removes more. [BREAK: remove the boot clamp]
func TestAKillInsideThePassLosesNoAcknowledgedWrite(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{
		FastDetection: true, WCTimeout: 5 * time.Second, RetentionCheck: 200 * time.Millisecond,
		LogPolicy: &wire.LogPolicy{Window: 0, MaxBytes: 1 << 40},
	})
	c.AwaitLeader(time.Minute)
	c.AwaitLeases(time.Minute)
	const database = "pair"
	victim := c.IDs()[0]
	for _, id := range c.IDs() {
		c.SmallLogSegments(id, 1024)
	}
	ids := cutKillSeed(t, c, database, 2, 80)
	passKillAtFirstRemoval(t, c, victim)

	want := map[string]string{}
	for _, id := range ids {
		want[id] = "Ada " + id
	}
	cutRequireNamed(t, c, victim, database, want)

	// A later pass finishes: a restart forgets the small segments, so they are set again, and more writes make
	// segments the pass can remove; the oldest segment's number rises.
	c.SmallLogSegments(victim, 1024)
	before := passSegmentNames(t, c, victim)
	for i := range 40 {
		id := fmt.Sprintf("late-%d", i)
		bug0834Retry(t, "writing "+id, func(ctx context.Context) error {
			owner, _, err := c.Node(victim).Owner(ctx, database, replaceBucket, id)
			if err != nil {
				return err
			}
			_, err = c.Node(owner).Upsert(ctx, database, replaceBucket, docOf(id, "Grace"))
			return err
		})
		want[id] = "Grace"
	}
	c.Await("a later pass on "+victim+" to remove its oldest segment", 2*time.Minute, func() bool {
		for _, id := range c.Running() {
			activateIfDown(t, c, id)
		}
		now := passSegmentNames(t, c, victim)
		return len(before) > 0 && len(now) > 0 && now[0] != before[0]
	})
	cutRequireNamed(t, c, victim, database, want)
}
