package harness_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// cutAwaitSettledRefusal waits until node's cheap refusals answer something other than "has not
// finished applying cluster epoch": that sentence is rule 2, ahead of the member rules, and is true for a
// moment after every epoch that a test commits. A test that wants the sentence of a later rule reads it
// only once the node has applied the epoch.
func cutAwaitSettledRefusal(t *testing.T, c *harness.Cluster, node string) {
	t.Helper()
	c.Await(node+" to have applied the epoch it was just told of", 30*time.Second, func() bool {
		report, err := c.Node(node).LogRetention()
		return err == nil && !strings.Contains(report.Refusal, "has not finished applying cluster epoch")
	})
}

// TestTheLateCheckReadsTheMembersAgain (BUG-1232): between the store sync and the first removal a member
// is committed down, or starts to leave, and the attempt removes nothing and says the sentence of that
// rule. It is the discriminating test of the late check's member-down and moving rules: the member is
// alive and committed by hand, so no kill or detector decides it, and the state changes after the last
// stage that the walk and the sample could have seen it.
// [BREAK: the checks before the first removal leave out the member-down and moving rules]
func TestTheLateCheckReadsTheMembersAgain(t *testing.T) {
	for _, arm := range []struct {
		name, state string
		want        func(member string) []string
	}{
		{"down", "down", func(member string) []string { return []string{cutMemberDown(member)} }},
		{"leaving", "leaving", func(member string) []string {
			return []string{"log cut: not run. Node " + member + " is leaving, and the members that take its slots over are brought level from the logs of the members that hold them now"}
		}},
	} {
		t.Run(arm.name, func(t *testing.T) {
			c := proofSetup(t, harness.Options{WCTimeout: 5 * time.Second})
			cutCreateSolo(t, c)
			ids := c.IDs()
			node, member := ids[0], ids[1]
			c.SmallLogSegments(node, 1024)
			cutOwnedSolo(t, c, node, "before", 80)
			// A replicated slot this node holds, so that the member-down rule has a pair to apply to.
			proofInsert(t, c, node, proofIDsOwnedBy(t, c, node, member, "late", 1)[0], "Ada")
			cutOwnedSolo(t, c, node, "after", 80)
			before := cutLogFiles(t, c, node)

			var stages []string
			restore := wire.SetLogCutHookForTest(func(id, stage string) {
				if id != node {
					return
				}
				stages = append(stages, stage)
				if stage != "synced" {
					return
				}
				if err := c.ProposeAsLeader(30*time.Second, func(ctx context.Context, leader *wire.Node) error {
					return leader.SetMemberStateForTest(ctx, member, arm.state)
				}); err != nil {
					t.Errorf("committing %s %s: %v", member, arm.state, err)
					return
				}
				cutAwaitSettledRefusal(t, c, node)
			})
			defer restore()
			outcome := c.AttemptLogCut(node)
			restore()
			if !strings.Contains(strings.Join(stages, " "), "synced") {
				t.Fatalf("SCENARIO NOT REACHED: the attempt did not pass the store sync (stages %v): %s", stages, outcome.Refusal)
			}
			cutRequireRefused(t, c, node, before, outcome, "with "+member+" "+arm.state+" after the store sync", arm.want(member)...)
		})
	}
}
