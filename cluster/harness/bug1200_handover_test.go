package harness_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestBug1200AStalledLeaderHandsOverAndWritesResume: the leader's state machine is held and a
// command commits, so the leader no longer covers what the cluster committed and grants no lease.
// It hands leadership to another voter, which grants, and an insert on slots the old leader does
// not hold is acknowledged within 5 s of the hold, with the old leader still held.
func TestBug1200AStalledLeaderHandsOverAndWritesResume(t *testing.T) {
	c := proofSetup(t, harness.Options{NoDetection: true, NoProbes: true})
	old := c.AwaitLeader(10 * time.Second)
	probe := c.Node(old)
	var docID string
	for i := 0; docID == "" && i < 5000; i++ {
		id := fmt.Sprintf("stall-%d", i)
		owner, copies, err := probe.Owner(proofCtx(t), proofDB, proofBucket, id)
		if err != nil {
			t.Fatalf("placing %s: %v", id, err)
		}
		if owner != old && !slices.Contains(copies, old) {
			docID = id
		}
	}
	if docID == "" {
		t.Fatalf("PRECONDITION NOT REACHED: no document is placed off %s", old)
	}
	release := c.HoldApply(old)
	defer release()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	committed := make(chan error, 1)
	go func() { committed <- probe.SetSetting(ctx, "dead_ms", 600_001) }()
	heldAt := time.Now()

	var successor string
	c.Await("another node to lead", 5*time.Second, func() bool {
		for _, id := range c.Running() {
			if id != old && c.Node(id).IsLeader() {
				successor = id
				return true
			}
		}
		return false
	})
	var last error
	for time.Since(heldAt) < 5*time.Second {
		attempt, cancelAttempt := context.WithTimeout(ctx, time.Second)
		_, last = c.Node(successor).Insert(attempt, proofDB, proofBucket, bson.D{{Key: "_id_", Value: docID}, {Key: "name", Value: "after the handover"}})
		cancelAttempt()
		if last == nil {
			break
		}
		time.Sleep(50 * time.Millisecond) // sleep-lint:allow write cadence while the successor's leases come up, bounded by the 5 s the test allows
	}
	if last != nil {
		t.Fatalf("no insert through %s was acknowledged within 5 s of %s's hold: %v (background: %v)", successor, old, last, c.BackgroundErrors())
	}
	t.Logf("%s held at %s; %s leads and an insert was acknowledged %v later", old, heldAt.Format(time.StampMilli), successor, time.Since(heldAt).Round(time.Millisecond))
	if c.Node(old).IsLeader() {
		t.Fatalf("%s, still held, leads again", old)
	}
	release()
	if err := <-committed; err != nil {
		t.Logf("the command committed through the held leader answered: %v", err)
	}
}
