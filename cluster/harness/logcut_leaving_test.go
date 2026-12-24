package harness_test

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestACutWaitsWhileAMemberIsLeaving (BUG-0829): a member that is leaving hands its slots to members
// that are brought level from the logs of the members that hold them now, so no node cuts while one is
// leaving. No verb makes a member leaving today; the state is committed by hand, so that a leave verb
// added later meets a refusal that has a test. [BREAK: drop MemberLeaving from memberMovingRefusal]
func TestACutWaitsWhileAMemberIsLeaving(t *testing.T) {
	c := proofSetup(t, harness.Options{WCTimeout: 5 * time.Second})
	cutCreateSolo(t, c)
	node := c.AwaitLeader(10 * time.Second)
	leaving := otherRunning(t, c, node)
	c.SmallLogSegments(node, 1024)
	cutOwnedSolo(t, c, node, "leave", 80)
	before := cutLogFiles(t, c, node)

	setState := func(state string) {
		t.Helper()
		if err := c.ProposeAsLeader(30*time.Second, func(ctx context.Context, leader *wire.Node) error {
			return leader.SetMemberStateForTest(ctx, leaving, state)
		}); err != nil {
			t.Fatalf("committing %s %s: %v", leaving, state, err)
		}
		want := cluster.MemberLeaving
		if state == "active" {
			want = cluster.MemberActive
		}
		c.Await(node+" to apply that "+leaving+" is "+state, 30*time.Second, func() bool {
			row, _ := memberOf(c.Node(node).State(), leaving)
			return row.State == want
		})
	}
	setState("leaving")
	outcome := c.AttemptLogCut(node)
	cutRequireRefused(t, c, node, before, outcome, "with "+leaving+" leaving",
		"log cut: not run. Node "+leaving+" is leaving, and the members that take its slots over are brought level from the logs of the members that hold them now",
		"It runs by itself when "+leaving+" has left; 'nodes' shows each member's state.")

	setState("active")
	cutAwaitRemoved(t, c, node, "once "+leaving+" is active again")
}
