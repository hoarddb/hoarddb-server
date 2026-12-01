package server

import (
	"context"
	"errors"
	"testing"
	"time"
)

// The outcome cache (on-demand pull build doc step 4; spec §4.1, §4.2, R-2,
// F-6, R2-7): a take-over's finding about a name nobody here holds answers the
// reads of it, so a loop reading a missing name does not ask every member on
// every read.

// migrateWaiter starts c.awaitOwnCopy for bucket and returns its answer once
// it has taken its start time.
func migrateWaiter(c *Cluster, bucket string) <-chan error {
	answer := make(chan error, 1)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		answer <- c.awaitOwnCopy(ctx, placementOf(testDatabase, bucket), testDatabase, bucket)
	}()
	time.Sleep(200 * time.Millisecond)
	return answer
}

// TestTheWindowCloseClearKeepsALeaveGatedEntry is F-6: a migrate gave leave
// and its take-over found nothing; the window closes before the migrate polls.
// The clear keeps that finding, and the migrate is answered
// ErrMigrateBucketNotFound, not its hand-off refusal at its deadline. Guard:
// the clear skips leave entries.
func TestTheWindowCloseClearKeepsALeaveGatedEntry(t *testing.T) {
	const writeConcern = 3 * time.Second
	tc := newTestClusterTuned(t, 3, 2, nil, func(_ int, c *Cluster) { c.wcTimeout = writeConcern })
	defer tc.stop()
	owner := clusterOf(tc, 0)
	answer := migrateWaiter(owner, "leavegated")
	owner.takeOver.mu.Lock()
	owner.takeOver.foundNothing[placementOf(testDatabase, "leavegated")] = foundOutcome{at: time.Now(), epoch: owner.Epoch(), leave: true}
	owner.clearReadOutcomesLocked()
	owner.takeOver.mu.Unlock()
	select {
	case err := <-answer:
		if !errors.Is(err, ErrMigrateBucketNotFound) {
			t.Errorf("the migrate was answered %v; want the take-over's found-nothing answer", err)
		}
	case <-time.After(writeConcern / 2):
		t.Errorf("the migrate did not hear its take-over found nothing within %s: the window's close forgot it", writeConcern/2)
	}
}

// TestAnUnheardEntryNeverAnswersAMigrateNotFound is R-2: a finding that a
// member did not answer, newer than a migrate's start, is not "no member holds
// a live copy": the migrate is never answered ErrMigrateBucketNotFound from
// it. Guard: awaitOwnCopy takes only a leave-gated "nothing".
func TestAnUnheardEntryNeverAnswersAMigrateNotFound(t *testing.T) {
	const writeConcern = 3 * time.Second
	tc := newTestClusterTuned(t, 3, 2, nil, func(_ int, c *Cluster) { c.wcTimeout = writeConcern })
	defer tc.stop()
	owner := clusterOf(tc, 0)
	answer := migrateWaiter(owner, "unheardonly")
	owner.takeOver.mu.Lock()
	owner.takeOver.foundNothing[placementOf(testDatabase, "unheardonly")] = foundOutcome{at: time.Now(), epoch: owner.Epoch(),
		unheard: []string{tc.addrs[2]}}
	owner.takeOver.mu.Unlock()
	select {
	case err := <-answer:
		if errors.Is(err, ErrMigrateBucketNotFound) {
			t.Errorf("a migrate was answered %v from a finding that a member did not answer", err)
		}
	case <-time.After(writeConcern + 10*time.Second):
		t.Errorf("the migrate was never answered")
	}
}
