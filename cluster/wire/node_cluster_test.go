package wire_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// boolSetter is the setter BUG-0951 asks for (fix 1). The tests reach it through this interface so
// they compile on a tree that lacks it and fail at the assertion that says so.
type boolSetter interface {
	SetBoolSetting(ctx context.Context, key string, on bool) error
}

func boolSetterOf(t *testing.T, node *wire.Node) boolSetter {
	t.Helper()
	setter, ok := any(node).(boolSetter)
	if !ok {
		t.Fatal("wire.Node has no SetBoolSetting(ctx, key string, on bool) error: nothing can commit cluster.stale_reads (BUG-0951)")
	}
	return setter
}

// awaitStaleReads waits until every member of c has applied stale_reads == want.
func awaitStaleReads(t *testing.T, c *harness.Cluster, want bool) {
	t.Helper()
	c.Await("every member to apply stale_reads", 10*time.Second, func() bool {
		for _, id := range c.IDs() {
			if c.Node(id).State().Settings.StaleReads != want {
				return false
			}
		}
		return true
	})
}

// TestSetBoolSettingRoundTrip (BUG-0951 acceptance 1 and 2): on a three-node cluster
// SetBoolSetting commits stale_reads from a follower (relayed to the leader), every member applies it,
// and false turns it back off. A node whose view of the setting is behind proposes with the value it
// sees as expect_value, so its flip is refused and the committed value stands: two concurrent flips
// are not a lost update. [BREAK: the setter drops expect_value, so the stale flip applies]
func TestSetBoolSettingRoundTrip(t *testing.T) {
	c := harness.NewCluster(t, 3, harness.Options{})
	leaderID := c.AwaitLeader(10 * time.Second)
	c.AwaitConverged(10 * time.Second)
	var followers []string
	for _, id := range c.IDs() {
		if id != leaderID {
			followers = append(followers, id)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := boolSetterOf(t, c.Node(followers[0])).SetBoolSetting(ctx, "stale_reads", true); err != nil {
		t.Fatalf("turning stale_reads on from follower %s: %v", followers[0], err)
	}
	awaitStaleReads(t, c, true)
	if err := boolSetterOf(t, c.Node(followers[0])).SetBoolSetting(ctx, "stale_reads", false); err != nil {
		t.Fatalf("turning stale_reads off from follower %s: %v", followers[0], err)
	}
	awaitStaleReads(t, c, false)

	// The lagging follower applies nothing while held, so it still reads stale_reads off after the
	// leader commits it on; its own flip to off carries expect_value false and must be refused.
	lagging := followers[1]
	release := c.HoldApply(lagging)
	defer release()
	if err := boolSetterOf(t, c.Node(leaderID)).SetBoolSetting(ctx, "stale_reads", true); err != nil {
		t.Fatalf("turning stale_reads on at the leader: %v", err)
	}
	c.Await("the leader to apply stale_reads on", 10*time.Second, func() bool { return c.Node(leaderID).State().Settings.StaleReads })
	if c.Node(lagging).State().Settings.StaleReads {
		t.Fatalf("PRECONDITION NOT REACHED: the held follower %s applied stale_reads on", lagging)
	}
	staleCtx, staleCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer staleCancel()
	staleErr := boolSetterOf(t, c.Node(lagging)).SetBoolSetting(staleCtx, "stale_reads", false)
	release()
	converged := c.AwaitConverged(10 * time.Second)
	if !converged.Settings.StaleReads {
		t.Fatalf("a flip proposed from a stale view (the node saw off, the cluster held on) was applied: stale_reads is now off (setter error %v); the setter must send expect_value", staleErr)
	}
	var refusal *cluster.Error
	if !errors.As(staleErr, &refusal) || refusal.Code != cluster.CodeConflict {
		t.Fatalf("the flip from a stale view returned %v, want the state machine's CONFLICT", staleErr)
	}
}

// TestSetSettingStillRefusesABooleanKeyAsInteger (BUG-0951 acceptance 2): the two setters
// keep to their own kind of key. The millisecond setter proposes stale_reads as an int64 and the state
// machine refuses it as not a boolean; the boolean setter refuses a key that is not boolean
// (probe_failures, a count) or not a setting at all, and names the one boolean key. Every refused
// call leaves the committed values as they were. The first half alone passes before SetBoolSetting
// exists; the second half is what makes this test fail without the fix.
// [BREAK: SetBoolSetting proposes any key, so probe_failures is sent as a boolean]
func TestSetSettingStillRefusesABooleanKeyAsInteger(t *testing.T) {
	c := harness.NewCluster(t, 1, harness.Options{})
	node := c.Node(c.AwaitLeader(10 * time.Second))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	err := node.SetSetting(ctx, "stale_reads", 0)
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeInvalidArgument || !strings.Contains(refusal.Message, "boolean") {
		t.Fatalf("SetSetting(stale_reads, 0) returned %v, want the state machine's INVALID_ARGUMENT for a value that is not a boolean", err)
	}
	if node.State().Settings.StaleReads {
		t.Fatal("a refused integer turned stale_reads on")
	}

	probesBefore, _ := node.State().Settings.Value("probe_failures")
	for _, key := range []string{"probe_failures", "no_such_setting"} {
		err := boolSetterOf(t, node).SetBoolSetting(ctx, key, true)
		var refusal *cluster.Error
		if !errors.As(err, &refusal) || refusal.Code != cluster.CodeInvalidArgument || !strings.Contains(refusal.Message, "stale_reads") {
			t.Fatalf("SetBoolSetting(%s, true) returned %v, want INVALID_ARGUMENT naming stale_reads, the one boolean setting", key, err)
		}
	}
	if probesAfter, _ := node.State().Settings.Value("probe_failures"); probesAfter != probesBefore {
		t.Fatalf("a refused boolean changed probe_failures from %v to %v", probesBefore, probesAfter)
	}
}
