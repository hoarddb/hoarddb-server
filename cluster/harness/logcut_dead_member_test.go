package harness_test

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestThePassRunsAfterAMemberIsCommittedDead (BUG-0829): three nodes, one database at two copies, dead_ms
// short, small segments and the automatic pass on every node. A member is killed and left down: while the
// cluster only has it committed down, a pass on a survivor refuses with the member-down sentence (asserted).
// Once the leader commits it dead the survivors move its slots and, when they settle, a pass on each survivor
// removes segments (asserted). Then replace-node brings the member back as a new incarnation: passes refuse
// while it joins, and afterwards every acknowledged write reads back, every node opens after a restart and the
// replaced member holds its copies.
//
// Dropping the open-seed rule from cheapRefusal stayed green in three layouts: no pass reached its removals
// while a seed was open, because every refusal of a joining member holds the pass until the seed closes. So
// the test guards the dead-member path and has no mutation of its own.
func TestThePassRunsAfterAMemberIsCommittedDead(t *testing.T) {
	const database = "dead"
	c := harness.NewCluster(t, 3, harness.Options{
		Timings: harness.P1, JoinerActivation: true, WCTimeout: 5 * time.Second,
		RetentionCheck: 200 * time.Millisecond, LogSegmentBytes: 2048,
		LogPolicy: &wire.LogPolicy{Window: 0, MaxBytes: 1 << 40},
	})
	c.AwaitLeader(time.Minute)
	c.AwaitLeases(time.Minute)
	ids := replaceSeed(t, c, database, 2, 60)
	victim := followerOf(t, c)
	survivors := func() []string {
		var out []string
		for _, id := range c.Running() {
			if id != victim {
				out = append(out, id)
			}
		}
		return out
	}

	c.Kill(victim)
	// While the victim is only committed down, an attempt on a survivor names it. The cluster commits it dead
	// dead_ms (3 s) later, so the poll is short; an attempt that sees neither is a layout this test cannot judge.
	sawDown := false
	deadline := time.Now().Add(20 * time.Second)
	for !sawDown && time.Now().Before(deadline) {
		for _, id := range survivors() {
			if refusal := c.AttemptLogCut(id).Refusal; strings.Contains(refusal, victim+" is down") {
				t.Logf("the attempt on %s while %s is down: %s", id, victim, refusal)
				sawDown = true
				break
			}
		}
		if row, ok := memberOf(c.Node(c.AwaitLeader(10*time.Second)).State(), victim); ok && row.State == cluster.MemberDead {
			break
		}
		time.Sleep(50 * time.Millisecond) // sleep-lint:allow polls for the refusal inside the loop; the dead row and the refusal decide
	}
	if !sawDown {
		t.Fatalf("SCENARIO NOT REACHED: no attempt on a survivor refused with %q while %s was committed down", victim+" is down", victim)
	}

	awaitRowIn(t, c, victim, time.Minute, cluster.MemberDead)
	// The survivors take its slots over and, once settled, their passes remove segments. More writes make
	// segments to remove; the oldest segment's number rising on each survivor is a removal.
	before := map[string]string{}
	for _, id := range survivors() {
		if names := passSegmentNames(t, c, id); len(names) > 0 {
			before[id] = names[0]
		}
	}
	for i := range 40 {
		id := fmt.Sprintf("late-%d", i)
		replaceInsert(t, c, database, id)
		ids = append(ids, id)
	}
	for _, id := range survivors() {
		c.Await("a pass on "+id+" to remove a segment after "+victim+" was committed dead", 2*time.Minute, func() bool {
			names := passSegmentNames(t, c, id)
			return len(names) > 0 && names[0] != before[id]
		})
	}

	// replace-node: the dead member comes back on an empty ring directory as a new incarnation.
	c.WipeRing(victim)
	c.RestartUnsynced(victim)
	entry := otherRunning(t, c, victim, c.AwaitLeader(10*time.Second))
	if _, err := replaceOnceReported(t, c, entry, victim); err != nil {
		t.Fatalf("replace-node %s at %s: %v", victim, c.Addr(victim), err)
	}
	refusedWhileJoining := false
	for _, id := range survivors() {
		if refusal := c.AttemptLogCut(id).Refusal; refusal != "" {
			t.Logf("the attempt on %s while %s joins: %s", id, victim, refusal)
			refusedWhileJoining = true
		}
	}
	c.AwaitActiveWhileSeedingMoves(victim, replaceSeedStall, replaceSeedCeiling)
	if !refusedWhileJoining {
		t.Logf("no attempt was refused in the instant checked while %s joined; the replacement was seeding between two ticks", victim)
	}
	c.Await(victim+" to vote again", 30*time.Second, func() bool {
		return slices.Contains(c.Node(c.AwaitLeader(10*time.Second)).State().Voters, victim)
	})

	held := requireCopiesHeld(t, c, database, victim, ids)
	if held == 0 {
		t.Fatalf("none of the %d documents has a copy on %s; the test proves nothing", len(ids), victim)
	}
	for _, id := range c.IDs() {
		c.Stop(id)
		c.Restart(id)
		c.AwaitLeader(time.Minute)
	}
	c.AwaitLeases(time.Minute)
	want := map[string]string{}
	for _, id := range ids {
		want[id] = "Ada " + id
	}
	cutRequireNamed(t, c, c.IDs()[0], database, want)
}
