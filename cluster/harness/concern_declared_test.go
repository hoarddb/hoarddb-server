package harness_test

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// What a write concern is measured against on the ring (admission spec 3.4 and 4.12, read against
// the ring's write path: cluster/wire:Writer.conclude and cluster/machine:Answer). The level is
// counted against the database's declared replication factor, never against the copies in sync. A
// write that cannot reach it is stored on its owner and answered as a success with write_outcome
// applied_degraded and the copies that hold it, after replication.wc_timeout_ms; it is not refused.
// These tests pin that contract. They change no code: every one is green before and after.

const (
	declaredDB     = "declared"
	declaredBucket = "Doc"
	// declaredWait is replication.wc_timeout_ms for these tests: long enough to tell a wait from an
	// immediate answer, short enough to run four of them.
	declaredWait = time.Second
)

// declaredSetup forms nodes voters with one database at rf and one bucket, with detection and
// probes off so a killed member stays in every copy set and only the wait can end a write.
func declaredSetup(t *testing.T, nodes, rf int) *harness.Cluster {
	t.Helper()
	c := harness.NewCluster(t, nodes, harness.Options{NoDetection: true, NoProbes: true, WCTimeout: declaredWait})
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.CreateDatabaseRF(proofCtx(t), declaredDB, rf); err != nil {
		t.Fatalf("creating the RF %d database: %v", rf, err)
	}
	c.AwaitConverged(10 * time.Second)
	if _, err := leader.CreateBucket(proofCtx(t), declaredDB, declaredBucket, wire.Field{Name: "name", Type: "string"}); err != nil {
		t.Fatalf("creating the bucket: %v", err)
	}
	c.AwaitLeases(30 * time.Second)
	return c
}

// declaredID returns an id of the bucket with its owner and its other copies, after every member
// has resolved the bucket (one warm write through each), so a later write waits on copies only.
func declaredID(t *testing.T, c *harness.Cluster, seed string) (id, owner string, copies []string) {
	t.Helper()
	for i, via := range c.IDs() {
		declaredInsert(t, c, via, fmt.Sprintf("%s-warm-%d", seed, i))
	}
	id = seed + "-doc"
	owner, all, err := c.Node(c.IDs()[0]).Owner(proofCtx(t), declaredDB, declaredBucket, id)
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range all {
		if name != owner {
			copies = append(copies, name)
		}
	}
	return id, owner, copies
}

// declaredIDsLike returns count more ids placed as the one declaredID returned: owned by owner, with
// exactly copies as the other copies, so one failure means the same for each of them.
func declaredIDsLike(t *testing.T, c *harness.Cluster, seed, owner string, copies []string, count int) []string {
	t.Helper()
	var ids []string
	for i := 0; len(ids) < count; i++ {
		if i == 5000 {
			t.Fatalf("only %d of %d ids among 5000 are owned by %s with copies %v", len(ids), count, owner, copies)
		}
		id := fmt.Sprintf("%s-like-%d", seed, i)
		got, all, err := c.Node(owner).Owner(proofCtx(t), declaredDB, declaredBucket, id)
		if err != nil {
			t.Fatal(err)
		}
		if got != owner || len(all) != len(copies)+1 || slices.ContainsFunc(copies, func(name string) bool { return !slices.Contains(all, name) }) {
			continue
		}
		ids = append(ids, id)
	}
	return ids
}

// declaredInsert inserts id through via and returns the answer and how long it took.
func declaredInsert(t *testing.T, c *harness.Cluster, via, id string, options ...wire.WriteOption) (wire.Inserted, time.Duration) {
	t.Helper()
	var got wire.Inserted
	var took time.Duration
	err := proofRetryTransient(c, func() (insertErr error) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		began := time.Now()
		got, insertErr = c.Node(via).Insert(ctx, declaredDB, declaredBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: "ada"}}, options...)
		took = time.Since(began)
		return insertErr
	})
	if err != nil {
		t.Fatalf("insert of %s through %s: %v (background: %v)", id, via, err, c.BackgroundErrors())
	}
	return got, took
}

// requireStoredOn checks that node holds id, which is what "the write is stored" means.
func requireStoredOn(t *testing.T, c *harness.Cluster, node, id string) {
	t.Helper()
	if _, found, err := c.Node(node).LocalDocument(proofCtx(t), declaredDB, declaredBucket, id); err != nil || !found {
		t.Fatalf("%s does not hold %s after acknowledging it: found %v, err %v", node, id, found, err)
	}
	// A node that just lost two peers may refuse one read while its lease is renewed.
	read := func() error {
		_, err := c.Node(node).Get(proofCtx(t), declaredDB, declaredBucket, id)
		return err
	}
	if err := proofRetryTransient(c, read); err != nil {
		t.Fatalf("%s does not read %s back after acknowledging it: %v", node, id, err)
	}
}

// TestAMajorityWriteShortfallIsStoredAndSaysHowManyCopiesHoldIt: [admission spec 3.4, the row
// "declared 3, one live copy", as the ring answers it (the spec names this test
// TestAMajorityWriteShortfallIsATimeoutThatSaysTheWriteIsStored; the ring's answer is a success
// with applied_degraded, not TIMEOUT). At replication factor 3 with both other copies of a document
// gone, a write at the default concern is stored on its owner, answered applied_degraded with
// copies_confirmed 1, and reads back; a majority is two of the declared three, not one of the one
// in sync]. BREAK: compute the target from the copies that answer (levelTarget of 1).
func TestAMajorityWriteShortfallIsStoredAndSaysHowManyCopiesHoldIt(t *testing.T) {
	c := declaredSetup(t, 5, 3)
	id, owner, copies := declaredID(t, c, "short")
	if len(copies) != 2 {
		t.Fatalf("%s has copies %v besides its owner; replication factor 3 gives two", id, copies)
	}
	for _, copyNode := range copies {
		c.Kill(copyNode)
	}
	got, _ := declaredInsert(t, c, owner, id)
	if got.Outcome != machine.OutcomeAppliedDegraded || got.CopiesConfirmed != 1 {
		t.Fatalf("a default write with one of three declared copies answered %v/%d, want applied_degraded/1", got.Outcome, got.CopiesConfirmed)
	}
	requireStoredOn(t, c, owner, id)
}

// TestAnAllWriteNeedsTheWholeCopySet: [admission spec 3.4, the `all` row: at replication factor 3
// with one copy gone, `all` means the three declared copies, so it is answered applied_degraded
// with two; a majority write on the same cluster is met by the two and answered applied]. BREAK:
// let `all` mean the copies that answer.
func TestAnAllWriteNeedsTheWholeCopySet(t *testing.T) {
	c := declaredSetup(t, 3, 3)
	id, owner, copies := declaredID(t, c, "all")
	c.Kill(copies[0])
	all, _ := declaredInsert(t, c, owner, id, wire.WithConcern(machine.ConcernAll))
	if all.Outcome != machine.OutcomeAppliedDegraded || all.CopiesConfirmed != 2 {
		t.Fatalf("an `all` write with two of three declared copies answered %v/%d, want applied_degraded/2", all.Outcome, all.CopiesConfirmed)
	}
	requireStoredOn(t, c, owner, id)
	like := declaredIDsLike(t, c, "all", owner, copies, 1)
	majority, took := declaredInsert(t, c, owner, like[0], wire.WithConcern(machine.ConcernMajority))
	if majority.Outcome != machine.OutcomeApplied || majority.CopiesConfirmed < 2 {
		t.Fatalf("a majority write with two of three declared copies answered %v/%d, want applied with 2", majority.Outcome, majority.CopiesConfirmed)
	}
	if took >= declaredWait {
		t.Fatalf("a majority write that two copies confirm took %s, the whole concern wait (%s)", took, declaredWait)
	}
}

// TestTheConcernBudgetIsBounded: [admission spec section 9, S1b: the answer to a write that cannot
// reach its level arrives when replication.wc_timeout_ms ends, not at once and not much later. The
// upper bound leaves room for a loaded machine; the lower bound shows the owner did wait. The copy
// is stalled, not killed: a copy whose connection is refused is suspect at once and ends the wait
// early, which is the other half of the bound and is why the other tests of this file are quick].
func TestTheConcernBudgetIsBounded(t *testing.T) {
	c := declaredSetup(t, 3, 3)
	id, owner, copies := declaredID(t, c, "budget")
	c.Stall(copies[0], true)
	defer c.Stall(copies[0], false)
	got, took := declaredInsert(t, c, owner, id, wire.WithConcern(machine.ConcernAll))
	if got.Outcome != machine.OutcomeAppliedDegraded {
		t.Fatalf("an `all` write with a copy gone answered %v, want applied_degraded", got.Outcome)
	}
	if took < declaredWait*8/10 || took > declaredWait+5*time.Second {
		t.Fatalf("the degraded answer took %s; the concern wait is %s, so it is due just after it", took, declaredWait)
	}
}

// TestARF2ClusterTakesDegradedWritesOnOneFailure: [admission spec 4.12, the replication factor 2
// consequence, as the ring behaves (the spec names this test TestARF2ClusterLosesWritesOnOneFailure
// and expects TIMEOUT; the owner's ruling on the default is open again because its premise was the
// earlier replicated mode). With one of the two copies gone a write is still taken: at the default
// concern, at an explicit majority and at `all` it is stored on the owner and answered
// applied_degraded with one copy, and at concern one it is answered applied. The default at
// replication factor 2 is majority]. BREAK: make the default concern one at replication factor 2
// (the default answer becomes applied).
func TestARF2ClusterTakesDegradedWritesOnOneFailure(t *testing.T) {
	c := declaredSetup(t, 3, 2)
	_, owner, copies := declaredID(t, c, "two")
	if len(copies) != 1 {
		t.Fatalf("replication factor 2 gives one copy besides the owner, got %v", copies)
	}
	ids := declaredIDsLike(t, c, "two", owner, copies, 4)
	c.Kill(copies[0])
	for i, level := range []machine.Concern{0, machine.ConcernMajority, machine.ConcernAll} {
		var options []wire.WriteOption
		name := "default"
		if level != 0 {
			options, name = []wire.WriteOption{wire.WithConcern(level)}, map[machine.Concern]string{machine.ConcernMajority: "majority", machine.ConcernAll: "all"}[level]
		}
		got, _ := declaredInsert(t, c, owner, ids[i], options...)
		if got.Outcome != machine.OutcomeAppliedDegraded || got.CopiesConfirmed != 1 {
			t.Errorf("a write at concern %s with one of two copies answered %v/%d, want applied_degraded/1", name, got.Outcome, got.CopiesConfirmed)
		}
		requireStoredOn(t, c, owner, ids[i])
	}
	one, took := declaredInsert(t, c, owner, ids[3], wire.WithConcern(machine.ConcernOne))
	if one.Outcome != machine.OutcomeApplied || one.CopiesConfirmed != 1 {
		t.Errorf("a concern-one write with one of two copies answered %v/%d, want applied/1", one.Outcome, one.CopiesConfirmed)
	}
	if took >= declaredWait {
		t.Errorf("a concern-one write took %s, the whole concern wait (%s)", took, declaredWait)
	}
}
