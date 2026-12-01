package harness_test

// A member restarted while another member is being replaced must come back active and serve its own
// slots without help (the activation-stall family). The harness holds every joiner's and every down
// member's activation ask unless the test sets Options.JoinerActivation: a test that does not set it
// shows a restarted member that is committed down and never asks, which is the harness's hold and not
// the product (BUG-0966 was first filed from such a test).

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// awaitOwnedWrite writes through the owner lookup until a document whose owner is want is
// acknowledged, and fails after within.
func awaitOwnedWrite(t *testing.T, c *harness.Cluster, via, database, want string, within time.Duration) {
	t.Helper()
	var last error
	for deadline := time.Now().Add(within); time.Now().Before(deadline); time.Sleep(500 * time.Millisecond) {
		for attempt := range 20 {
			id := fmt.Sprintf("own-%d-%d", time.Now().UnixNano(), attempt)
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			owner, _, err := c.Node(via).Owner(ctx, database, replaceBucket, id)
			if err != nil || owner != want {
				cancel()
				last = err
				continue
			}
			_, err = c.Node(owner).Insert(ctx, database, replaceBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "w"}})
			cancel()
			if err == nil {
				return
			}
			last = err
			break
		}
	}
	t.Fatalf("no write to a slot %s owns was acknowledged within %v (last error: %v)", want, within, last)
}

// TestReplaceAtRF1ASurvivorRestartedInTheWindowReturnsToActive restarts a survivor, once the leader and
// once a follower, while the replaced member is still joining. The survivor is committed down while it
// is away, asks to be activated when it is back (Options.JoinerActivation lets it) and serves its slots.
func TestReplaceAtRF1ASurvivorRestartedInTheWindowReturnsToActive(t *testing.T) {
	for _, which := range []string{"follower", "leader"} {
		t.Run(which, func(t *testing.T) {
			c := harness.NewCluster(t, 3, harness.Options{FastDetection: true, JoinerActivation: true, WCTimeout: 5 * time.Second})
			replaceSeed(t, c, "solo", 1, 40)
			leader := c.AwaitLeader(10 * time.Second)
			victim := otherRunning(t, c, leader)
			survivor := otherRunning(t, c, leader, victim)
			target := survivor
			if which == "leader" {
				target = leader
			}
			wipeAndAwaitDown(t, c, victim)
			if _, err := c.Membership(c.AwaitLeader(10*time.Second)).ReplaceNode(replaceCtx(t), victim, c.Addr(victim), c.KeyID(victim), true); err != nil {
				t.Fatalf("replacing %s: %v", victim, err)
			}
			// RestartUnsynced does not wait for the cluster to converge: the survivor is back while the
			// replace is still in flight, the window this test is about.
			c.Kill(target)
			c.RestartUnsynced(target)
			via := otherRunning(t, c, target, victim)
			c.Await(target+" to be committed active again", 60*time.Second, func() bool {
				row, found := memberOf(c.Node(via).State(), target)
				return found && row.State == cluster.MemberActive
			})
			awaitOwnedWrite(t, c, via, "solo", target, 60*time.Second)
		})
	}
}
