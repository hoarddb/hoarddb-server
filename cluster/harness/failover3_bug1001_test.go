package harness_test

import (
	"context"
	"maps"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestThreeVotersALiveOwnerCommittedDownKeepsItsShortAcks is BUG-1001 made deterministic, under the
// rule of BUG-1194. n3 is killed, so n1 orders n3's pairs with n2 as their new copy; n2's log fails,
// so n1 answers applied_degraded with 1 of 2 copies. n1 is then cut off, never killed, while n3
// returns and the others commit n1 down. Before BUG-1194 n3 opened the pairs without n1 at once and
// the short writes were declared lost. The rule of BUG-1194, at every RF: an owed holder that is
// down holds the slot up to dead_ms, so n3 refuses the pairs, never answering NOT_FOUND, until n1 is
// back after the heal, then serves every short write with its acknowledged value. [BREAK:
// Handoff.target opens a pair whose owed down member it waits for (drop the waitOwed check)]
func TestThreeVotersALiveOwnerCommittedDownKeepsItsShortAcks(t *testing.T) {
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

	// n3 waits only for a member whose committed SEEDED bit says it holds the pair. A write
	// acknowledged before n1's first report commits is a loss the contract accepts, and not what
	// this row judges, so the partition waits for the bits.
	c.Await("n1's SEEDED bit for every short write to be committed on n2", 30*time.Second, func() bool {
		state := c.Node("n2").State()
		for _, id := range short {
			slot, err := wire.PlacementOf(proofDB, proofBucket, id)
			if err != nil {
				t.Fatal(err)
			}
			if !bug0842HasBit(state, "n1", owedDatabaseID(t, state), slot) {
				return false
			}
		}
		return true
	})

	l.Fault("partition n1 | [n2 n3], heal n2's disk, restart n3")
	c.Partition([]string{"n1"}, []string{"n2", "n3"})
	c.FailDisk("n2", false)
	c.RestartUnsynced("n3")
	h3AwaitMember(t, c, "n2", "n1", cluster.MemberDown, 20*time.Second)
	downAt := time.Now()
	h3AwaitMember(t, c, "n2", "n3", cluster.MemberActive, 20*time.Second)
	// BUG-1194: n1 ordered the short writes and is owed, so n3 holds their pairs while n1 is down
	// and dead_ms has not run. A read is refused, never NOT_FOUND, for a span well inside dead_ms:
	// every look Await takes reads each short write, and the wait ends when the span has run.
	holdUntil := time.Now().Add(5 * time.Second)
	c.Await("n3 to keep refusing the short writes for 5 s while n1 is down", 30*time.Second, func() bool {
		for _, id := range short {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			_, err := c.Node("n3").Get(ctx, proofDB, proofBucket, id)
			cancel()
			if err == nil {
				t.Fatalf("BUG-1194: n3 served %s %.1fs after n1 was committed down, before dead_ms (%d ms), while n1 may hold its acknowledged write", id, time.Since(downAt).Seconds(), profile["dead_ms"])
			}
			if h3Code(err) == cluster.CodeNotFound {
				t.Fatalf("DATA LOSS: n3 answered NOT_FOUND for %s, acknowledged applied_degraded by n1, while n1 is down: %v", id, err)
			}
		}
		return time.Now().After(holdUntil)
	})
	t.Logf("n3 refused the short writes for %.1fs after n1 was committed down (dead_ms %d ms)", time.Since(downAt).Seconds(), profile["dead_ms"])

	l.Fault("heal")
	c.Heal()
	// Under the hold n3 serves the pairs only once n1 has answered, so after the heal it refuses
	// until n1 is committed active again, which under -race alone took over 3 s: longer than
	// I5's one-fault bound timed from the heal, which encoded the old rule (n3 already served
	// at the heal). The return of n1 is what the hold waits on, so I5's bound is timed from it:
	// once n1 is back, n3 must serve within the same bound as after any fault is lifted.
	h3AwaitMember(t, c, "n3", "n1", cluster.MemberActive, 60*time.Second)
	t.Logf("n3 saw n1 committed active again %.1fs after n1 was committed down", time.Since(downAt).Seconds())
	l.Fault("n1 committed active again: the member n3's hold waits for is back (not an injected fault)")
	// n1 is back before dead_ms: it answers n3, and every short write is served with its value.
	for _, id := range short {
		h3ReadServed(t, l, c, "n3", "r-short", id, 60*time.Second)
	}
	t.Logf("n3 served every short write %.1fs after n1 was committed down, after the heal (dead_ms %d ms)", time.Since(downAt).Seconds(), profile["dead_ms"])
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
	lost := watch.LostWithADownOwner(l.Acks(), profile, harness.DefaultSettle)
	// n1 came back inside dead_ms, so the hold kept these writes and the loss rule may not excuse
	// them: the ledger check below then demands each one with its acknowledged value.
	for _, id := range short {
		if reason, declared := lost[id]; declared {
			t.Errorf("%s was kept by the hold and is in the declared loss set: %s", id, reason)
		}
	}
	if reason, declared := lost[probe]; declared {
		t.Errorf("%s was acknowledged by two copies and is in the declared loss set: %s", probe, reason)
	}
	h3Check(t, c, l, lost, nil, nil)
}
