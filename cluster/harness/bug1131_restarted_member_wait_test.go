package harness_test

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/harness"
)

// TestARestartedMemberOfThreeAnswersWhenItsStateArrivesNotAtTheCap (BUG-1131): a member of a
// three-member ring is restarted while it cannot hear the others, so it has applied none of its log
// and knows neither the database nor that it has peers. A read through it waits; once the member can
// hear the leader and applies the state, the read is answered. It must not go on waiting for the
// member to be elected leader, which a member of three that follows never is: that wait ends only at
// the catch-up cap, set to 60 s here so the two cannot be mistaken.
// [BREAK: Node.ownLogUnapplied waits for leadership whenever the member list reads empty at entry]
func TestARestartedMemberOfThreeAnswersWhenItsStateArrivesNotAtTheCap(t *testing.T) {
	const catchUpCap = 60 * time.Second
	c := proofSetup(t, harness.Options{NoDetection: true, ForwardCatchUpCap: catchUpCap})
	leader := c.AwaitLeader(10 * time.Second)
	restarted := ""
	for _, id := range c.IDs() {
		if id != leader {
			restarted = id
			break
		}
	}
	c.Stop(restarted)
	c.Pause(restarted)
	c.RestartUnsynced(restarted)
	if members := c.Node(restarted).State().Members; len(members) != 0 {
		t.Fatalf("setup: %s, restarted where it hears nobody, already applied a state of %d members: the test needs it unapplied", restarted, len(members))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*catchUpCap)
	defer cancel()
	answered := make(chan error, 1)
	began := time.Now()
	go func() {
		_, _, err := c.Node(restarted).LocalDocument(ctx, proofDB, proofBucket, "nobody")
		answered <- err
	}()
	// The read has nothing to answer with while the member hears nobody. Seeing it still waiting
	// also puts it inside its wait before the state arrives, which is the case under test.
	select {
	case err := <-answered:
		t.Fatalf("setup: the read through %s was answered (%v) while the member had applied nothing", restarted, err)
	case <-time.After(300 * time.Millisecond):
	}
	c.Heal()
	select {
	case err := <-answered:
		if err != nil {
			t.Errorf("the read through %s after its state arrived: %v", restarted, err)
		}
		t.Logf("the read was answered %s after it was sent", time.Since(began).Round(time.Millisecond))
	case <-time.After(catchUpCap / 2):
		t.Errorf("the read through %s was not answered %s after the member could hear the leader again: it waits out the %s cap instead of for its state",
			restarted, catchUpCap/2, catchUpCap)
	}
}
