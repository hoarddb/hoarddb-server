package harness_test

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
	"github.com/hoarddb/hoarddb-server/transport"
)

// laggingMemberCluster forms three members and delays everything the leader sends one
// follower on the Raft channel by lag, so that follower applies each commit lag after the
// others. It returns the cluster, the member that creates (a node that is neither the leader
// nor the laggard) and the laggard.
func laggingMemberCluster(t *testing.T, lag time.Duration) (c *harness.Cluster, creator, laggard *wire.Node) {
	t.Helper()
	c = harness.NewCluster(t, 3, harness.Options{NoDetection: true})
	leaderID := c.AwaitLeader(10 * time.Second)
	c.AwaitConverged(10 * time.Second)
	c.AwaitLeases(30 * time.Second)
	var followers []string
	for _, id := range c.IDs() {
		if id != leaderID {
			followers = append(followers, id)
		}
	}
	c.DelayChannel(leaderID, followers[1], transport.ChannelRaft, lag)
	return c, c.Node(followers[0]), c.Node(followers[1])
}

// TestCreateBucketOnALaggingMemberWaitsForTheDatabase (BUG-0964): a create database answered
// success through one member, then a create bucket through a member that has not applied that
// commit yet, was told 'database not found' and to create the database again. The member now
// asks the leader what it has applied and waits to reach it before it says not found.
// [BREAK: Node.database answers NOT_FOUND from the local view at once]
func TestCreateBucketOnALaggingMemberWaitsForTheDatabase(t *testing.T) {
	const lag = 400 * time.Millisecond
	c, creator, laggard := laggingMemberCluster(t, lag)
	for round := range 3 {
		db := fmt.Sprintf("lag%d", round)
		if _, err := creator.CreateDatabaseRF(proofCtx(t), db, 1); err != nil {
			t.Fatalf("creating database %s: %v", db, err)
		}
		err := proofRetryTransient(c, func() error {
			_, createErr := laggard.CreateBucket(proofCtx(t), db, "B0", wire.Field{Name: "name", Type: "string"})
			return createErr
		})
		if err != nil {
			t.Fatalf("round %d: a create database through one member succeeded, and create bucket through a member %s behind it failed: %v", round, lag, err)
		}
		// The delay is added to every Raft write one after another, so commits queue behind it:
		// let the member drain before the next round, which tests one lag and not the backlog.
		c.AwaitConverged(60 * time.Second)
	}
}

// TestADatabaseThatDoesNotExistIsStillNotFoundAtOnce: the wait is for a member that is behind
// the leader, so a name nobody created, asked of a member that has applied everything the leader
// has, answers NOT_FOUND without waiting out the catch-up cap.
func TestADatabaseThatDoesNotExistIsStillNotFoundAtOnce(t *testing.T) {
	_, _, laggard := laggingMemberCluster(t, 400*time.Millisecond)
	began := time.Now()
	_, err := laggard.CreateBucket(proofCtx(t), "never_created", "B0", wire.Field{Name: "name", Type: "string"})
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeNotFound {
		t.Fatalf("a database nobody created gave %v, want NOT_FOUND", err)
	}
	if took := time.Since(began); took > 2500*time.Millisecond {
		t.Fatalf("NOT_FOUND for a database nobody created took %v, want under 2.5 s", took)
	}
}

// TestAMemberTooFarBehindSaysUnavailableAndNeverNotFound: when the member is still behind the
// leader after the catch-up cap (a 4 s lag against the 2 s cap), it cannot know whether the
// database exists, so a create that succeeded elsewhere is never answered 'not found': the
// refusal is UNAVAILABLE and says to run the statement again.
// [BREAK: answer NOT_FOUND when the wait ends behind]
func TestAMemberTooFarBehindSaysUnavailableAndNeverNotFound(t *testing.T) {
	_, creator, laggard := laggingMemberCluster(t, 4*time.Second)
	if _, err := creator.CreateDatabaseRF(proofCtx(t), "toofar", 1); err != nil {
		t.Fatalf("creating database toofar: %v", err)
	}
	_, err := laggard.CreateBucket(proofCtx(t), "toofar", "B0", wire.Field{Name: "name", Type: "string"})
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeUnavailable {
		t.Fatalf("a member 4 s behind answered %v, want UNAVAILABLE (and never NOT_FOUND)", err)
	}
}

// TestANameNobodyCreatedIsRefusedWithinTheCatchUpCapWhenThePeersAreSilent: the probe phase has ONE
// deadline, the catch-up cap, however many members are silent. Every other member is stalled (a
// black-holed leader and four peers that take a request and never answer; a read from them blocks
// until its deadline), and a database nobody created is still answered NOT_FOUND inside the cap and
// a little over, not after 5 s for the leader and a second for each other member in turn.
// [BREAK: ask the leader with relayCallTimeout and each member for a second with no overall deadline]
func TestANameNobodyCreatedIsRefusedWithinTheCatchUpCapWhenThePeersAreSilent(t *testing.T) {
	c := harness.NewCluster(t, 5, harness.Options{NoDetection: true})
	leaderID := c.AwaitLeader(10 * time.Second)
	c.AwaitConverged(10 * time.Second)
	c.AwaitLeases(30 * time.Second)
	var asker string
	for _, id := range c.IDs() {
		if id != leaderID {
			asker = id
			break
		}
	}
	for _, id := range c.IDs() {
		if id != asker {
			c.Stall(id, true)
			// A stalled member's reads block until it is released, and closing the cluster
			// waits for them, so release every one before the cluster's own cleanup runs.
			t.Cleanup(func() { c.Stall(id, false) })
		}
	}
	began := time.Now()
	_, err := c.Node(asker).CreateBucket(proofCtx(t), "never_created", "B0", wire.Field{Name: "name", Type: "string"})
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeNotFound {
		t.Fatalf("a database nobody created gave %v, want NOT_FOUND", err)
	}
	if took := time.Since(began); took > 2500*time.Millisecond {
		t.Fatalf("NOT_FOUND took %v with silent peers, want within the 2 s cap plus 0.5 s", took)
	}
}
