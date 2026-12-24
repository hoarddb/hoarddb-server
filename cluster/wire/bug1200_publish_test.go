package wire_test

import (
	"context"
	"testing"
	"time"
)

// TestBug1200APublishBlockedOnAPairLockRefusesTheReadIndex: the leader's state machine publishes a
// schema bump over the pair locks it holds, so a pair lock held across the bump stops the leader's
// apply. A read index taken then must end inside its caller's bound with a refusal, not wait on the
// lock; once the lock is let go the bump applies and the read index answers.
// Proven by a break by hand: with both the caller's wait on the shared round and the round's wait
// for the state machine ignoring their contexts, the read index does not return within 10 s.
func TestBug1200APublishBlockedOnAPairLockRefusesTheReadIndex(t *testing.T) {
	rig := newBug1180Rig(t)
	c, leader := rig.c, rig.leader
	term := leader.RaftTerm()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	c.AwaitLeases(30 * time.Second)
	if _, err := leader.UsersReadIndex(ctx); err != nil {
		t.Fatalf("PRECONDITION NOT REACHED: the leader's first read index: %v", err)
	}
	stale := leader.State().Databases[0].SchemaVersion
	// Not the declaration pair: the alter writes that one before its bump commits. Any other pair of
	// the database the leader holds stops the bump's publication.
	releasePair := leader.HoldPairLockForTest((rig.declSlot+1)%8192, rig.dbID)
	t.Cleanup(releasePair)
	altered := make(chan error, 1)
	coordinator := c.Node(rig.coordinator)
	go func() {
		attempt, cancelAttempt := context.WithTimeout(ctx, 30*time.Second)
		defer cancelAttempt()
		altered <- rig.addField(attempt, coordinator, "Email")
	}()
	c.Await(rig.coordinator+" to apply the bump adding Email", 20*time.Second, func() bool {
		return coordinator.State().Databases[0].SchemaVersion > stale
	})
	if leader.AppliedCommittedForTest() {
		t.Fatal("PRECONDITION NOT REACHED: the leader applied everything committed; its apply is not held behind the pair lock")
	}

	type readIndexAnswer struct {
		seq  int64
		err  error
		took time.Duration
	}
	answered := make(chan readIndexAnswer, 1)
	go func() {
		bounded, cancelBounded := context.WithTimeout(ctx, 2*time.Second)
		defer cancelBounded()
		began := time.Now()
		seq, err := leader.UsersReadIndex(bounded)
		answered <- readIndexAnswer{seq: seq, err: err, took: time.Since(began)}
	}()
	var answer readIndexAnswer
	select {
	case answer = <-answered:
	case <-time.After(10 * time.Second):
		releasePair()
		t.Fatal("a read index bounded at 2 s had not returned after 10 s while the leader's apply was held behind a pair lock")
	}
	c.AssertLeadershipHeld(rig.leaderID, term)
	if answer.err == nil {
		t.Fatalf("the read index answered %d while the leader's apply was held behind a pair lock", answer.seq)
	}
	if answer.took > 5*time.Second {
		t.Fatalf("the read index was refused only after %v, want inside its 2 s bound (%v)", answer.took, answer.err)
	}
	releasePair()
	// The leader refused its own lease rounds while held, so until its next round confirms a majority
	// it answers NO_QUORUM (quorumAgeHeartbeats): the read index is asked until a round has run.
	c.Await("the leader's read index to answer once the pair lock was let go", 10*time.Second, func() bool {
		_, err := leader.UsersReadIndex(ctx)
		return err == nil
	})
	if err := <-altered; err != nil {
		t.Logf("the alter answered: %v", err)
	}
}
