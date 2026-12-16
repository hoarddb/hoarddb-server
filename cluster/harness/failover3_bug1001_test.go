package harness_test

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// TestThreeVotersALiveOwnerCommittedDownTakesOnlyItsShortAcks is BUG-1001 made deterministic.
// n3 is killed, so n1 orders n3's pairs with n2 as their new copy; n2's log fails, so n1 answers
// applied_degraded with 1 of 2 copies. n1 is then cut off, never killed, while n3 returns: the
// others commit n1 down and n3 opens the pairs without it, which is the ring's rule for a
// member committed down, and what the applied_degraded text told the client. After the heal the
// writes are on n1 only and no read finds them. The member watch must put exactly those ids in
// the declared loss set, and the write acknowledged by two copies before the faults must read.
// [BREAK: h3Check with a nil loss set, the test's state before the fix]
func TestThreeVotersALiveOwnerCommittedDownTakesOnlyItsShortAcks(t *testing.T) {
	h3Gate(t)
	// P1 commits a member dead 3 s after its down commit, and a dead member is refused for good.
	// n3 is down from its kill through the partition until its restart answers, which takes
	// 3 s and more on a loaded host: n2, elected at the partition, then commits n3 dead, n3 can
	// neither vote nor report n1, so n1 is never committed down and n3 never active (BUG-1149,
	// the BUG-0995 class). The row is about a down owner, never a dead one: dead_ms stays far
	// above the outage.
	profile := maps.Clone(harness.P1)
	profile["dead_ms"] = 120000
	c := h3Setup(t, profile, harness.Options{JoinerActivation: true, WCTimeout: 300 * time.Millisecond})
	ids := h3Owned(t, c, "n3", 13, "b1001", "n2")
	probe, ids := ids[0], ids[1:]
	l := h3Ledger(t, probe)
	h3Preack(t, l, c, "n1", "w-before", []string{probe})
	watch := harness.WatchMembers(c)
	defer watch.Stop()

	l.Fault("kill n3")
	c.Kill("n3")
	h3AwaitMember(t, c, "n1", "n3", cluster.MemberDown, 10*time.Second)
	c.AwaitLeases(30 * time.Second)
	l.Fault("fail-disk n2")
	c.FailDisk("n2", true)
	var short []string
	for _, id := range ids {
		got, err := h3Write(l, c, "n1", "w-short", id, 3*time.Second)
		if err == nil && got.Outcome == machine.OutcomeAppliedDegraded && got.CopiesConfirmed == 1 && got.ServedBy == "n1" {
			short = append(short, id)
		}
		if len(short) == 3 {
			break
		}
	}
	if len(short) == 0 {
		t.Fatalf("n1 gave no applied_degraded/1 answer for a pair of the dead n3 while n2's log failed: the row judged nothing")
	}

	l.Fault("partition n1 | [n2 n3], heal n2's disk, restart n3")
	c.Partition([]string{"n1"}, []string{"n2", "n3"})
	c.FailDisk("n2", false)
	c.RestartUnsynced("n3")
	h3AwaitMember(t, c, "n2", "n1", cluster.MemberDown, 20*time.Second)
	h3AwaitMember(t, c, "n2", "n3", cluster.MemberActive, 20*time.Second)
	// A pair opens at its first use: read each id through n3 until n3 serves the pair.
	for _, id := range short {
		c.Await("n3 to serve the pair of "+id+" without n1", 20*time.Second, func() bool {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			_, err := c.Node("n3").Get(ctx, proofDB, proofBucket, id)
			return err == nil || h3Code(err) == cluster.CodeNotFound
		})
	}

	l.Fault("heal")
	c.Heal()
	c.AwaitConverged(30 * time.Second)
	for _, id := range c.IDs() {
		if !h3MemberIs(c, "n2", id, cluster.MemberActive, 10*time.Second) {
			t.Fatalf("%s is not active 10 s after the heal", id)
		}
	}
	c.AwaitLeases(30 * time.Second)
	watch.Stop()

	downOfN1 := false
	for _, down := range watch.Downs() {
		downOfN1 = downOfN1 || down.Node == "n1"
	}
	if !downOfN1 {
		t.Errorf("the watch recorded %v and no down commit of n1, which n2 saw down", watch.Downs())
	}
	lost := watch.LostWithADownOwner(l.Acks(), harness.P1.StopBound(), harness.DefaultSettle)
	for _, id := range short {
		if _, declared := lost[id]; !declared {
			t.Errorf("%s was acknowledged applied_degraded/1 by n1 before n1 was committed down, and is not in the declared loss set %v", id, lost)
		}
	}
	if reason, declared := lost[probe]; declared {
		t.Errorf("%s was acknowledged by two copies and is in the declared loss set: %s", probe, reason)
	}
	h3Check(t, c, l, lost, nil, nil)
}
