package wire_test

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// BUG-1180: the owner of a bucket's declaration builds an alter's or a drop's rewrite only on cluster
// state it has applied. Each test asserts its precondition first (PRECONDITION NOT REACHED), then that
// no rewrite was ordered on a stale schema version and that the acknowledged field is still stored.

// requireStateRefusal fails unless err is the UNAVAILABLE refusal of a node that has not applied the
// cluster's committed state.
func requireStateRefusal(t *testing.T, err error, node string) {
	t.Helper()
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeUnavailable {
		t.Fatalf("want an UNAVAILABLE refusal from a node that has not applied the cluster's state, got %v", err)
	}
	for _, want := range []string{node, "state_seq", "wrote nothing"} {
		if !strings.Contains(refusal.Message, want) {
			t.Fatalf("the refusal does not say %q: %s", want, refusal.Message)
		}
	}
}

// holdTheFirstAlterBeneath holds the owner's apply (and the coordinator's when both), acknowledges a
// first alter through the leader, and returns the schema versions the owner and the cluster are at and
// the term the rig's leader leads, for the test's AssertLeadershipHeld.
func holdTheFirstAlterBeneath(t *testing.T, rig bug1180Rig, both bool) (stale, committed int64, term uint64) {
	t.Helper()
	c, ctx := rig.c, context.Background()
	owner := c.Node(rig.owner)
	releaseOwner := c.HoldApply(rig.owner)
	t.Cleanup(releaseOwner)
	if both {
		releaseCoordinator := c.HoldApply(rig.coordinator)
		t.Cleanup(releaseCoordinator)
	}
	stale = owner.State().Databases[0].SchemaVersion
	term = rig.leader.RaftTerm()
	c.AssertLeadershipHeld(rig.leaderID, term)
	bug1180Retry(t, c, "the first alter", func() error { return rig.addField(ctx, rig.leader, "Email") })
	committed = rig.leader.State().Databases[0].SchemaVersion
	if got := owner.State().Databases[0].SchemaVersion; got != stale || got >= committed {
		t.Fatalf("PRECONDITION NOT REACHED: owner at schema_version %d, leader %d", got, committed)
	}
	return stale, committed, term
}

// Alters one after the other, nothing injected. Each second alter is asked of the owner follower right
// after the first was acknowledged through the leader, while the owner's apply is still catching up.
func TestBug1180SequentialAltersKeepEveryAcknowledgedField(t *testing.T) {
	rig := newBug1180Rig(t)
	c, ctx := rig.c, context.Background()
	for i := range 40 {
		c.AwaitConverged(20 * time.Second)
		first, second := fmt.Sprintf("Em%04dq", i), fmt.Sprintf("Ph%04dq", i)
		if err := rig.addField(ctx, rig.leader, first); err != nil {
			t.Fatalf("iteration %d: the first alter was refused: %v", i, err)
		}
		if err := rig.addField(ctx, c.Node(rig.owner), second); err != nil {
			t.Fatalf("iteration %d: the second alter was refused: %v", i, err)
		}
		c.AwaitConverged(20 * time.Second)
		_, entries := rig.declaration(t)
		for _, field := range []string{first, second} {
			if !bug1180PairHolds(entries, field) {
				t.Fatalf("iteration %d: field %q was acknowledged and is missing from the declaration on %s", i, field, rig.owner)
			}
		}
	}
}

// The no-injection reproducer: two alters of one bucket through different members, 7 to 30 ms apart.
// Overlaps shorter than that are BUG-1181's (two alters whose sections run within the owner's apply lag
// of each other) and are not asked here, so the delay has a floor.
func TestBug1180OverlappingAltersKeepEveryAcknowledgedField(t *testing.T) {
	rig := newBug1180Rig(t)
	c, ctx := rig.c, context.Background()
	iterations := 20
	rng := rand.New(rand.NewSource(1180))
	losses := 0
	for i := range iterations {
		c.AwaitConverged(20 * time.Second)
		first, second := fmt.Sprintf("Em%04dq", i), fmt.Sprintf("Ph%04dq", i)
		delay := 7*time.Millisecond + time.Duration(rng.Intn(23000))*time.Microsecond
		var wg sync.WaitGroup
		var firstErr, secondErr error
		wg.Add(2)
		go func() {
			defer wg.Done()
			attempt, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			firstErr = rig.addField(attempt, rig.leader, first)
		}()
		go func() {
			defer wg.Done()
			time.Sleep(delay)
			attempt, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			secondErr = rig.addField(attempt, c.Node(rig.owner), second)
		}()
		wg.Wait()
		c.AwaitConverged(20 * time.Second)
		_, entries := rig.declaration(t)
		if (firstErr == nil && !bug1180PairHolds(entries, first)) || (secondErr == nil && !bug1180PairHolds(entries, second)) {
			losses++
			t.Logf("LOSS iteration %d, delay %s: first err=%v stored=%v; second err=%v stored=%v", i, delay, firstErr, bug1180PairHolds(entries, first), secondErr, bug1180PairHolds(entries, second))
		}
	}
	if losses > 0 {
		t.Fatalf("an acknowledged alter's field is missing in %d of %d iterations with no injected hold", losses, iterations)
	}
}

// The owner never restarted and is live; its apply lags. A second alter asked of the owner itself (no
// forward, no admission fence) must not replace the first alter's committed table.
func TestBug1180LaggingOwnerRefusesAnAlterAskedOfIt(t *testing.T) {
	rig := newBug1180Rig(t)
	owner := rig.c.Node(rig.owner)
	stale, committed, term := holdTheFirstAlterBeneath(t, rig, false)
	before, _ := rig.declaration(t)
	attempt, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	err := rig.addField(attempt, owner, "Phone")
	after, entries := rig.declaration(t)
	rig.c.AssertLeadershipHeld(rig.leaderID, term)
	t.Logf("alter at the lagging owner (schema_version %d, cluster %d): %v; pair %+v -> %+v", stale, committed, err, before, after)
	if after.Seq != before.Seq || !bug1180PairHolds(entries, "Email") {
		t.Fatalf("a live owner whose apply lags ordered %d rewrite(s) on schema_version %d (cluster at %d); Email kept: %v", after.Seq-before.Seq, stale, committed, bug1180PairHolds(entries, "Email"))
	}
	if bug1180PairHolds(entries, "Phone") {
		t.Fatalf("Phone was stored by an owner that had not applied the cluster's state")
	}
	requireStateRefusal(t, err, rig.owner)
}

// The coordinator's apply lags too, so the alter is forwarded to a lagging owner by a lagging
// coordinator. Neither may order the rewrite.
func TestBug1180LaggingCoordinatorAndOwnerRefuseAForwardedAlter(t *testing.T) {
	rig := newBug1180Rig(t)
	stale, committed, term := holdTheFirstAlterBeneath(t, rig, true)
	before, _ := rig.declaration(t)
	attempt, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	err := rig.addField(attempt, rig.c.Node(rig.coordinator), "Phone")
	after, entries := rig.declaration(t)
	rig.c.AssertLeadershipHeld(rig.leaderID, term)
	t.Logf("alter through the lagging coordinator (owner schema_version %d, cluster %d): %v; pair %+v -> %+v", stale, committed, err, before, after)
	if after.Seq != before.Seq || !bug1180PairHolds(entries, "Email") {
		t.Fatalf("the owner ordered %d rewrite(s) of the declaration on schema_version %d (cluster at %d); Email kept: %v", after.Seq-before.Seq, stale, committed, bug1180PairHolds(entries, "Email"))
	}
	if bug1180PairHolds(entries, "Phone") {
		t.Fatalf("Phone was stored by an owner that had not applied the cluster's state")
	}
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeUnavailable {
		t.Fatalf("want an UNAVAILABLE refusal, got %v", err)
	}
}

// The declaration owner restarted and has not loaded its state; the alter comes through the
// coordinator. No rewrite is ordered and the first alter's field is still stored.
func TestBug1180RestartedOwnerNotLoadedOrdersNoAlterRewrite(t *testing.T) {
	rig := restartOwnerBelowFirstAlter(t)
	owner := rig.c.Node(rig.owner)
	before, _ := rig.declaration(t)
	attempt, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := rig.addField(attempt, rig.c.Node(rig.coordinator), "Phone")
	after, entries := rig.declaration(t)
	rig.c.AssertLeadershipHeld(rig.leaderID, rig.term)
	if owner.StateLoaded() {
		t.Fatalf("PRECONDITION NOT REACHED: %s loaded its state during the probe", rig.owner)
	}
	t.Logf("alter through %s: %v; pair %+v -> %+v", rig.coordinator, err, before, after)
	if after.Seq != before.Seq || !bug1180PairHolds(entries, "Email") || bug1180PairHolds(entries, "Phone") {
		t.Fatalf("%s ordered %d rewrite(s) while its state was not loaded (cluster at schema_version %d); Email kept: %v, Phone stored: %v", rig.owner, after.Seq-before.Seq, rig.committed, bug1180PairHolds(entries, "Email"), bug1180PairHolds(entries, "Phone"))
	}
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeUnavailable {
		t.Fatalf("want an UNAVAILABLE refusal, got %v", err)
	}
}

// The drop's marker step delivered straight to the unloaded owner, as a forwarding member would. The
// owner answers a refusal reply, not applied, and writes nothing.
func TestBug1180UnloadedOwnerRefusesAForwardedDropMarker(t *testing.T) {
	rig := restartOwnerBelowFirstAlter(t)
	owner := rig.c.Node(rig.owner)
	before, _ := rig.declaration(t)
	attempt, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	answer, err := owner.ServeForwardRewriteForTest(attempt, bug1180DB, rig.bucket, rig.bucketID, wire.RewriteDropMarker)
	after, entries := rig.declaration(t)
	rig.c.AssertLeadershipHeld(rig.leaderID, rig.term)
	t.Logf("drop marker straight to %s: outcome %v err=%v; pair %+v -> %+v", rig.owner, answer.Outcome, err, before, after)
	if after.Seq != before.Seq || bug1180PairHolds(entries, machine.StateDropping) || !bug1180PairHolds(entries, "Email") {
		t.Fatalf("the unloaded owner %s ordered %d write(s) of a drop marker; dropping stored: %v, Email kept: %v", rig.owner, after.Seq-before.Seq, bug1180PairHolds(entries, machine.StateDropping), bug1180PairHolds(entries, "Email"))
	}
	if err == nil {
		t.Fatalf("want a refusal reply, got the answer %v", answer.Outcome)
	}
	if strings.Contains(err.Error(), "not a reply") {
		t.Fatalf("the refusal left the data channel as an error and not as a refusal reply: %v", err)
	}
	requireStateRefusal(t, err, rig.owner)
	if word := wire.OutcomeOfForTest(err); word != wire.WriteNotApplied {
		t.Fatalf("the refusal carries write_outcome %q, want %q", word, wire.WriteNotApplied)
	}
}

// An alter's pending-table step delivered straight to a live owner whose apply lags. Pins the wait to
// the closure's factory: an owner whose guard sits anywhere later still builds the stale table.
func TestBug1180LaggingOwnerRefusesAForwardedAlterStep(t *testing.T) {
	rig := newBug1180Rig(t)
	owner := rig.c.Node(rig.owner)
	stale, committed, term := holdTheFirstAlterBeneath(t, rig, false)
	before, _ := rig.declaration(t)
	attempt, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	change := wire.AlterChange{Add: []wire.FieldEntry{{Name: "Phone", Type: "string"}}}
	answer, err := owner.ServeForwardRewriteForTest(attempt, bug1180DB, rig.bucket, rig.bucketID, wire.RewriteAlterPending, change)
	after, entries := rig.declaration(t)
	rig.c.AssertLeadershipHeld(rig.leaderID, term)
	t.Logf("alter step straight to %s (schema_version %d, cluster %d): outcome %v err=%v; pair %+v -> %+v", rig.owner, stale, committed, answer.Outcome, err, before, after)
	if after.Seq != before.Seq || !bug1180PairHolds(entries, "Email") || bug1180PairHolds(entries, "Phone") {
		t.Fatalf("the lagging owner %s ordered %d write(s) of an alter step; Email kept: %v, Phone stored: %v", rig.owner, after.Seq-before.Seq, bug1180PairHolds(entries, "Email"), bug1180PairHolds(entries, "Phone"))
	}
	if err == nil {
		t.Fatalf("want a refusal reply, got the answer %v", answer.Outcome)
	}
	if strings.Contains(err.Error(), "not a reply") {
		t.Fatalf("the refusal left the data channel as an error and not as a refusal reply: %v", err)
	}
	requireStateRefusal(t, err, rig.owner)
	if word := wire.OutcomeOfForTest(err); word != wire.WriteNotApplied {
		t.Fatalf("the refusal carries write_outcome %q, want %q", word, wire.WriteNotApplied)
	}
}

// A drop through a coordinator, the restart ring: no marker is written and the declaration stays active.
func TestBug1180DropThroughAStaleCoordinatorOrdersNoMarker(t *testing.T) {
	rig := restartOwnerBelowFirstAlter(t)
	owner := rig.c.Node(rig.owner)
	before, _ := rig.declaration(t)
	attempt, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	err := rig.c.Node(rig.coordinator).DropBucket(attempt, bug1180DB, rig.bucket)
	after, entries := rig.declaration(t)
	rig.c.AssertLeadershipHeld(rig.leaderID, rig.term)
	if owner.StateLoaded() {
		t.Fatalf("PRECONDITION NOT REACHED: %s loaded its state during the probe", rig.owner)
	}
	t.Logf("drop through %s: %v; pair %+v -> %+v", rig.coordinator, err, before, after)
	if after.Seq != before.Seq || bug1180PairHolds(entries, machine.StateDropping) || !bug1180PairHolds(entries, machine.StateActive) || !bug1180PairHolds(entries, "Email") {
		t.Fatalf("%s ordered %d write(s) of a drop while its state was not loaded; dropping stored: %v, Email kept: %v", rig.owner, after.Seq-before.Seq, bug1180PairHolds(entries, machine.StateDropping), bug1180PairHolds(entries, "Email"))
	}
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeUnavailable {
		t.Fatalf("want an UNAVAILABLE refusal, got %v", err)
	}
}

// On a settled ring one alter and one drop succeed and the guard stays cheap. A guarded step is at most two
// rounds, and a statement sent to a leader whose declaration owner is another member has two guarded steps
// (its own and the owner's), so four rounds bound each statement. It bounds rounds, not time.
func TestBug1180SettledRingAlterAndDropCostFewRounds(t *testing.T) {
	rig := newBug1180Rig(t)
	c, ctx := rig.c, context.Background()
	rounds := func() (total uint64) {
		for _, id := range c.IDs() {
			total += c.Node(id).ReadIndexRoundsForTest()
		}
		return total
	}
	const perStatement = 4
	c.AwaitConverged(20 * time.Second)
	before := rounds()
	if err := rig.addField(ctx, rig.leader, "Email"); err != nil {
		t.Fatalf("alter on a settled ring: %v", err)
	}
	alterRounds := rounds() - before
	c.AwaitConverged(20 * time.Second)
	before = rounds()
	if err := rig.leader.DropBucket(ctx, bug1180DB, rig.bucket); err != nil {
		t.Fatalf("drop on a settled ring: %v", err)
	}
	dropRounds := rounds() - before
	t.Logf("read-index rounds: alter %d, drop %d", alterRounds, dropRounds)
	if alterRounds > perStatement || dropRounds > perStatement {
		t.Fatalf("alter took %d rounds and drop %d, want at most %d each", alterRounds, dropRounds, perStatement)
	}
}

// An up-to-date coordinator forwards a real FORWARD_REWRITE to an owner whose apply lags. The owner's own
// wait refuses an alter and a drop after about 2 s, not applied, writing nothing and keeping Email.
func TestBug1180FreshCoordinatorForwardsToALaggingOwnerAndIsRefused(t *testing.T) {
	rig := newBug1180Rig(t)
	stale, committed, term := holdTheFirstAlterBeneath(t, rig, false)
	coordinator := rig.c.Node(rig.coordinator)
	rig.c.Await("the coordinator to apply the first alter", 10*time.Second, func() bool {
		return coordinator.State().Databases[0].SchemaVersion == committed
	})
	if got := rig.c.Node(rig.owner).State().Databases[0].SchemaVersion; got != stale {
		t.Fatalf("PRECONDITION NOT REACHED: owner at schema_version %d, want the stale %d", got, stale)
	}
	attempt, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	before, _ := rig.declaration(t)
	for _, step := range []struct {
		name string
		run  func() error
	}{
		{"alter", func() error { return rig.addField(attempt, coordinator, "Phone") }},
		{"drop", func() error { return coordinator.DropBucket(attempt, bug1180DB, rig.bucket) }},
	} {
		began := time.Now()
		err := step.run()
		took := time.Since(began)
		after, entries := rig.declaration(t)
		rig.c.AssertLeadershipHeld(rig.leaderID, term)
		t.Logf("%s through the fresh coordinator %s to the lagging owner %s: %v after %s; pair %+v -> %+v", step.name, rig.coordinator, rig.owner, err, took.Round(time.Millisecond), before, after)
		if after.Seq != before.Seq || !bug1180PairHolds(entries, "Email") || bug1180PairHolds(entries, "Phone") || bug1180PairHolds(entries, machine.StateDropping) {
			t.Fatalf("%s: the lagging owner %s ordered %d write(s); Email kept: %v", step.name, rig.owner, after.Seq-before.Seq, bug1180PairHolds(entries, "Email"))
		}
		requireStateRefusal(t, err, rig.owner)
		if word := wire.OutcomeOfForTest(err); word != wire.WriteNotApplied {
			t.Fatalf("%s: write_outcome %q, want %q", step.name, word, wire.WriteNotApplied)
		}
		if took < time.Second || took > 15*time.Second {
			t.Fatalf("%s: refused after %s, want about the 2 s bound of the owner's wait", step.name, took)
		}
	}
}

// BUG-1200: the leader commits an entry before its own state machine applies it, so a follower can
// apply an acknowledged schema bump while the leader's state is still below it. Here the coordinator
// leads with its apply held, and so does the declaration owner's; the bump adding Email is sent from
// the third member, which applies it. A drop through the coordinator must not build its marker on the
// state before that bump: the pair's position does not move, Email stays stored and nothing is marked
// dropping.
func TestBug1200ANodeBehindAnAckedBumpOrdersNoDropMarker(t *testing.T) {
	rig := newBug1180Rig(t)
	c := rig.c
	third := c.Node(rig.leaderID)
	coordinator := c.Node(rig.coordinator)
	c.MoveLeader(rig.coordinator)
	term := coordinator.RaftTerm()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c.AwaitLeases(30 * time.Second)
	if _, err := coordinator.UsersReadIndex(ctx); err != nil {
		t.Fatalf("PRECONDITION NOT REACHED: the coordinator's first read index as leader: %v", err)
	}
	stale := coordinator.State().Databases[0].SchemaVersion
	releaseCoordinator := c.HoldApply(rig.coordinator)
	t.Cleanup(releaseCoordinator)
	releaseOwner := c.HoldApply(rig.owner)
	t.Cleanup(releaseOwner)

	alterCtx, cancelAlter := context.WithTimeout(ctx, 8*time.Second)
	defer cancelAlter()
	alterErr := rig.addField(alterCtx, third, "Email")
	c.Await(rig.leaderID+" to apply the bump adding Email", 20*time.Second, func() bool {
		return third.State().Databases[0].SchemaVersion > stale
	})
	before, entries := rig.declaration(t)
	if !bug1180PairHolds(entries, "Email") {
		t.Fatalf("PRECONDITION NOT REACHED: the alter through %s (%v) left no Email in the declaration pair %+v", rig.leaderID, alterErr, before)
	}
	if got := coordinator.State().Databases[0].SchemaVersion; got != stale {
		t.Fatalf("PRECONDITION NOT REACHED: the held coordinator applied schema_version %d, not the stale %d", got, stale)
	}

	dropCtx, cancelDrop := context.WithTimeout(ctx, 10*time.Second)
	defer cancelDrop()
	err := coordinator.DropBucket(dropCtx, bug1180DB, rig.bucket)
	after, entries := rig.declaration(t)
	c.AssertLeadershipHeld(rig.coordinator, term)
	t.Logf("alter through %s: %v; drop through the held leader %s: %v; pair %+v -> %+v", rig.leaderID, alterErr, rig.coordinator, err, before, after)
	if after != before || !bug1180PairHolds(entries, "Email") || bug1180PairHolds(entries, machine.StateDropping) {
		t.Fatalf("a drop through a leader behind the acknowledged bump moved the pair %+v -> %+v; Email kept: %v, dropping stored: %v",
			before, after, bug1180PairHolds(entries, "Email"), bug1180PairHolds(entries, machine.StateDropping))
	}
	if err == nil {
		t.Fatal("the drop through a leader behind the acknowledged bump succeeded")
	}
}
