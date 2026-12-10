package harness_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// The RU-4 acceptance tests through the harness (RU-4 acceptance tests).
// The personas are this build with a declared range, as in ru2_rolling_test.go: {L, L+1} stands in
// for the next release and {L, L} for a build that has not been upgraded. The entry node is a
// follower, so a finalize is relayed to the leader and the leader's readiness check runs again.

// ru4Cluster is three nodes of this build; the ids it returns are the leader and a follower.
func ru4Cluster(t *testing.T) (c *harness.Cluster, entry string) {
	t.Helper()
	c = harness.NewCluster(t, 3, harness.Options{NoDetection: true})
	leader := c.AwaitLeader(30 * time.Second)
	for _, id := range c.IDs() {
		if id != leader {
			return c, id
		}
	}
	t.Fatal("SCENARIO NOT REACHED: a cluster of three nodes has no follower")
	return nil, ""
}

// ru4Upgrade restarts node id on the next release's range and waits for the cluster to settle.
func ru4Upgrade(t *testing.T, c *harness.Cluster, id string) {
	t.Helper()
	level := cluster.StateLevel
	c.Kill(id)
	c.SetStateRange(id, cluster.StateRange{Min: level, Max: level + 1, Writes: level})
	c.Restart(id)
	c.AwaitLeader(30 * time.Second)
	c.AwaitConverged(30 * time.Second)
}

// ru4Versions is the cluster version each running node holds.
func ru4Versions(c *harness.Cluster) map[string]uint8 {
	versions := map[string]uint8{}
	for _, id := range c.Running() {
		versions[id] = c.Node(id).State().ClusterVersion
	}
	return versions
}

// TestFinalizeMovesTheClusterOnlyWhenEveryMemberCanRunIt (H1, D4 and D5; B1, B2, B4 and B10): two
// nodes are upgraded and one is not. 'status upgrade' on a follower names the old one first and
// counts two of three ready. A finalize run on a follower is refused with text F1 naming the old
// node, and no node's version moves. Once the third node is upgraded the same finalize commits, every
// node reports the new version, and a second finalize to it, and one above every build, meet F4 and
// F5. Against: the stubs (no readiness, no refusal, nothing committed).
func TestFinalizeMovesTheClusterOnlyWhenEveryMemberCanRunIt(t *testing.T) {
	level := cluster.StateLevel
	c, entry := ru4Cluster(t)
	var old string
	for _, id := range c.IDs() {
		if id != entry && old == "" {
			old = id
		}
	}
	for _, id := range c.IDs() {
		if id != old {
			ru4Upgrade(t, c, id)
		}
	}
	entry = firstOther(c, old, c.AwaitLeader(30*time.Second))

	report, err := c.Node(entry).UpgradeStatus(proofCtx(t))
	if err != nil {
		t.Fatalf("status upgrade: %v", err)
	}
	if report.ClusterVersion != level || report.Next != level+1 || report.Ready != 2 || report.Total != 3 || len(report.Rows) != 3 || report.Rows[0].ID != old || report.Rows[0].Ready {
		t.Fatalf("the report is %+v, want version %d, next %d, 2 of 3 ready and %s first, not ready", report, level, level+1, old)
	}

	_, err = c.Node(entry).Finalize(proofCtx(t), level+1)
	if err == nil {
		t.Fatalf("a finalize to %d was committed while %s runs versions %d to %d", level+1, old, level, level)
	}
	target := fmt.Sprintf("%d", level+1)
	for _, want := range []string{"cannot finalize to version " + target + ": node " + old, fmt.Sprintf("supports cluster versions %d to %d", cluster.MinStateLevel(), level), "'finalize to " + target + "' again"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal %q does not say %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "Exit code") {
		t.Errorf("the refusal ends in a node's stop line: %q", err)
	}
	for id, version := range ru4Versions(c) {
		if version != level {
			t.Errorf("after a refused finalize %s holds version %d, want %d", id, version, level)
		}
	}

	ru4Upgrade(t, c, old)
	entry = firstOther(c, "", c.AwaitLeader(30*time.Second))
	outcome, err := c.Node(entry).Finalize(proofCtx(t), level+1)
	if err != nil {
		t.Fatalf("a finalize to %d with every member able to run it: %v", level+1, err)
	}
	if !strings.Contains(outcome.Result, "version "+target) {
		t.Errorf("the result line %q does not name version %s", outcome.Result, target)
	}
	c.Await("every node at the new version", 30*time.Second, func() bool {
		for _, version := range ru4Versions(c) {
			if version != level+1 {
				return false
			}
		}
		return true
	})

	_, err = c.Node(entry).Finalize(proofCtx(t), level+1)
	if err == nil || !strings.Contains(err.Error(), fmt.Sprintf("the cluster already runs version %d; nothing to finalize.", level+1)) {
		t.Errorf("a second finalize to the same version answered %v, want F4", err)
	}
	_, err = c.Node(entry).Finalize(proofCtx(t), level+2)
	// Every member runs up to level+1, which is the version the cluster now runs, so F5's third text
	// applies (ru4-note.md section 3: no member runs a build above the version). The text "the highest
	// version every member can run is <m>" is for a cluster whose members can still go higher.
	if want := fmt.Sprintf("the cluster runs version %d, and no member runs a build above version %d, so there is nothing to finalize.", level+1, level+1); err == nil || !strings.Contains(err.Error(), want) {
		t.Errorf("a finalize above every build answered %v, want F5 (%q)", err, want)
	}
}

// firstOther is the first node id that is neither skip nor leader, so an entry is a follower.
func firstOther(c *harness.Cluster, skip, leader string) string {
	for _, id := range c.IDs() {
		if id != skip && id != leader {
			return id
		}
	}
	return leader
}

// TestFinalizeWaitsForAMemberThatDoesNotAnswer (H2, D4 and D5; B2 and B9): two nodes are upgraded
// and the third is stopped. A finalize is refused with text F2 naming the stopped node, nothing
// moves, and 'status upgrade' lists the stopped node first as not answered while counting only the
// answers of that moment. Against: a silent member counted as ready, or skipped.
func TestFinalizeWaitsForAMemberThatDoesNotAnswer(t *testing.T) {
	level := cluster.StateLevel
	c, _ := ru4Cluster(t)
	stopped := c.IDs()[2]
	for _, id := range c.IDs() {
		if id != stopped {
			ru4Upgrade(t, c, id)
		}
	}
	c.Kill(stopped)
	c.AwaitLeader(30 * time.Second)
	entry := firstOther(c, stopped, c.AwaitLeader(30*time.Second))

	_, err := c.Node(entry).Finalize(proofCtx(t), level+1)
	if err == nil {
		t.Fatalf("a finalize committed while %s did not answer", stopped)
	}
	for _, want := range []string{fmt.Sprintf("cannot finalize to version %d: node %s did not answer (", level+1, stopped),
		fmt.Sprintf("If it is gone for good, bring it back under its own id with 'replace-node %s --with %s@<addr>'.", stopped, stopped)} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal %q does not say %q", err, want)
		}
	}
	for id, version := range ru4Versions(c) {
		if version != level {
			t.Errorf("after a refused finalize %s holds version %d, want %d", id, version, level)
		}
	}

	report, err := c.Node(entry).UpgradeStatus(proofCtx(t))
	if err != nil {
		t.Fatalf("status upgrade: %v", err)
	}
	if report.Ready != 2 || report.Total != 3 || report.Common != 0 || len(report.Rows) != 3 || report.Rows[0].ID != stopped || report.Rows[0].Answered ||
		!strings.HasPrefix(report.Rows[0].Reason, "did not answer (") {
		t.Errorf("the report is %+v, want 2 of 3 ready, no common version and %s first as not answered", report, stopped)
	}
}

// ru4Liar is a readiness ask that says every member can run every version: the entry node's own
// check made wrong, so only the leader's check of a relayed finalize can stop it.
func ru4Liar(_ context.Context, member cluster.Member) cluster.MemberReadiness {
	level := cluster.StateLevel
	return cluster.MemberReadiness{ID: member.ID, Answered: true, Build: "liar", Range: cluster.StateRange{Min: level, Max: level + 1, Writes: level}}
}

// TestARelayedFinalizeTheLeaderCannotRunKeepsItsTypeAndNamesTheLeader (H3, review finding 1; B14
// through the relay): the leader is the one node that is not upgraded and the entry node, a follower
// whose own check is made wrong, relays the finalize. The leader's dry run meets refusal 3 as a
// typed error; relayReply sends only its words. The operator must read F1 naming the leader (not
// the entry node), with no node's stop line ("Exit code 70"), and nothing moves. Against: a refusal
// that loses its type on the relay (a plain conflict with the stop line), or one worded for the
// entry node.
func TestARelayedFinalizeTheLeaderCannotRunKeepsItsTypeAndNamesTheLeader(t *testing.T) {
	level := cluster.StateLevel
	c, _ := ru4Cluster(t)
	leader := c.AwaitLeader(30 * time.Second)
	for _, id := range c.IDs() {
		if id != leader {
			ru4Upgrade(t, c, id)
		}
	}
	leader = c.AwaitLeader(30 * time.Second)
	entry := firstOther(c, "", leader)
	if entry == leader {
		t.Fatal("SCENARIO NOT REACHED: the entry node is the leader, so nothing is relayed")
	}
	c.Node(entry).SetReadinessAsk(ru4Liar)

	_, err := c.Node(entry).Finalize(proofCtx(t), level+1)
	if err == nil {
		t.Fatalf("a finalize to %d committed while the leader %s runs versions %d to %d", level+1, leader, level, level)
	}
	for _, want := range []string{fmt.Sprintf("cannot finalize to version %d: node %s runs", level+1, leader), fmt.Sprintf("supports cluster versions %d to %d", cluster.MinStateLevel(), level)} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal %q does not say %q", err, want)
		}
	}
	if strings.Contains(err.Error(), "Exit code") {
		t.Errorf("the relayed refusal ends in a node's stop line: %q", err)
	}
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeClusterMismatch {
		t.Errorf("the relayed refusal is %T %v, want a *cluster.Error with code CLUSTER_MISMATCH", err, err)
	}
	for id, version := range ru4Versions(c) {
		if version != level {
			t.Errorf("after a refused finalize %s holds version %d, want %d", id, version, level)
		}
	}
}

// TestTheLeaderChecksReadinessAgainBeforeItAppendsARelayedFinalize (H4, review finding 5, D5): the
// leader and one follower are upgraded, the other follower is not, and the entry node's own check is
// made wrong (it says every member is ready). The leader's dry run passes (it can run the target and
// the members are unchanged), so only its own readiness ask can see the old member. The finalize is
// refused with F1 naming the old member and nothing is appended: every node keeps its version, and
// the old member is not stopped. Against: a leader that never re-checks (it commits, and the old
// member meets the entry at apply and stops).
func TestTheLeaderChecksReadinessAgainBeforeItAppendsARelayedFinalize(t *testing.T) {
	level := cluster.StateLevel
	c, _ := ru4Cluster(t)
	// The roles are chosen after the upgrades, because an upgrade restarts a node and moves the
	// leadership. The old node is n3; the upgraded set is the other two.
	ids := c.IDs()
	old, upgraded := ids[2], ids[:2]
	for _, id := range upgraded {
		ru4Upgrade(t, c, id)
	}
	var entry string
	for attempt := 0; entry == "" && attempt < 8; attempt++ {
		leader := c.AwaitLeader(30 * time.Second)
		if leader != old {
			for _, id := range upgraded {
				if id != leader {
					entry = id
				}
			}
			continue
		}
		// The old node leads. Restart it on the same range so it comes back a follower, and look again.
		c.Kill(old)
		c.Restart(old)
		c.AwaitLeader(30 * time.Second)
		c.AwaitConverged(30 * time.Second)
	}
	if entry == "" {
		t.Fatalf("SCENARIO NOT REACHED: %s, the node that was not upgraded, led the cluster after 8 restarts, so no upgraded follower could enter the finalize", old)
	}
	c.Node(entry).SetReadinessAsk(ru4Liar)

	_, err := c.Node(entry).Finalize(proofCtx(t), level+1)
	if err == nil {
		t.Fatalf("a finalize to %d committed while %s runs versions %d to %d: the leader did not check readiness again", level+1, old, level, level)
	}
	if want := fmt.Sprintf("cannot finalize to version %d: node %s ", level+1, old); !strings.Contains(err.Error(), want) {
		t.Errorf("the refusal %q does not say %q", err, want)
	}
	for id, version := range ru4Versions(c) {
		if version != level {
			t.Errorf("after a refused finalize %s holds version %d, want %d", id, version, level)
		}
	}
	if running := c.Running(); len(running) != 3 {
		t.Errorf("%d nodes are running after the refused finalize, want 3: a member stopped at an entry that should not have been appended", len(running))
	}
}

// TestAWitnessMayRelayAFinalize (H5, owner question 1): the entry node is a witness. A witness holds
// no data and takes no client logins but is a committed member, and the recommendation is that any
// member may relay a finalize once the leader has re-run readiness. Every node is upgraded, the
// witness enters the finalize, and it commits. Against: a relay set limited to voters or to data
// nodes.
func TestAWitnessMayRelayAFinalize(t *testing.T) {
	level := cluster.StateLevel
	c := harness.NewCluster(t, 3, harness.Options{NoDetection: true, Witnesses: []string{"n3"}})
	c.AwaitLeader(30 * time.Second)
	for _, id := range c.IDs() {
		ru4Upgrade(t, c, id)
	}
	leader := c.AwaitLeader(30 * time.Second)
	witness := c.IDs()[2]
	if witness == leader {
		t.Fatalf("SCENARIO NOT REACHED: the witness %s is the leader, so its finalize is not relayed (a witness holds no leadership)", witness)
	}
	outcome, err := c.Node(witness).Finalize(proofCtx(t), level+1)
	if err != nil {
		t.Fatalf("a finalize entered on the witness %s: %v", witness, err)
	}
	if want := fmt.Sprintf("version %d", level+1); !strings.Contains(outcome.Result, want) {
		t.Errorf("the result line %q does not name %s", outcome.Result, want)
	}
}

// TestAFinalizeDoesNotWaitOnARemovedMember: a dead member is taken out with remove-node, the
// survivors are upgraded and a finalize entered on a follower commits. The removed row stays in
// the state as a tombstone; it is not asked what it can run, 'status upgrade' does not count it,
// and the applier takes the plan that lists it (the remove-node note's D17 and the RU-4 note's D4).
// Against: a readiness set that asks every committed row (the finalize stops on the removed member),
// or an applier that compares the removed row with the listed members.
func TestAFinalizeDoesNotWaitOnARemovedMember(t *testing.T) {
	level := cluster.StateLevel
	c := harness.NewCluster(t, 5, harness.Options{Timings: deadSoon(), Voters: 5, WCTimeout: 5 * time.Second})
	leader := c.AwaitLeader(30 * time.Second)
	victim := followerOf(t, c)
	c.Kill(victim)
	awaitRowIn(t, c, victim, removeDeadWait, cluster.MemberDead)
	if _, err := removeUntilNotCopying(t, c, otherRunning(t, c, victim, leader), victim, false); err != nil {
		t.Fatalf("remove-node %s: %v", victim, err)
	}
	if row, ok := memberOf(c.Node(c.AwaitLeader(30*time.Second)).State(), victim); !ok || row.State != cluster.MemberRemoved {
		t.Fatalf("the row of %s is %+v (present %v), want it kept and removed", victim, row, ok)
	}
	for _, id := range c.Running() {
		ru4Upgrade(t, c, id)
	}

	entry := firstOther(c, victim, c.AwaitLeader(30*time.Second))
	report, err := c.Node(entry).UpgradeStatus(proofCtx(t))
	if err != nil {
		t.Fatalf("status upgrade: %v", err)
	}
	if report.Total != 4 || report.Ready != 4 || len(report.Rows) != 4 {
		t.Errorf("the report is %+v, want 4 of 4 members (the removed %s is not one of them)", report, victim)
	}
	for _, row := range report.Rows {
		if row.ID == victim {
			t.Errorf("the report shows the removed member %s: %+v", victim, row)
		}
	}
	if _, err := c.Node(entry).Finalize(proofCtx(t), level+1); err != nil {
		t.Fatalf("a finalize with a removed member in the state: %v", err)
	}
	c.Await("every running node at the new version", 30*time.Second, func() bool {
		for _, version := range ru4Versions(c) {
			if version != level+1 {
				return false
			}
		}
		return true
	})
	if row, ok := memberOf(c.Node(entry).State(), victim); !ok || row.State != cluster.MemberRemoved {
		t.Errorf("after the finalize the row of %s is %+v (present %v), want the tombstone kept", victim, row, ok)
	}
}
