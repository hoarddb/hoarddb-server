package harness_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// BUG-0933: the RF 1 join refusal (J-1) lived only in the join statement, so a data member left
// joining by a join cut short on an empty cluster was activated over a database created at
// replication factor 1 afterwards, and every slot that moved to it stopped answering. The refusal
// now sits in the activation gate, which every path that ranks a member passes.

// bug0933Docs is how many documents a test writes: enough that some of them land on slots the
// joiner would take (17 to 19 of 40 did in the PoC).
const bug0933Docs = 40

// bug0933StaleJoiner registers a joiner on a cluster of founders with no database (the state a join
// cut short after its registration leaves), then creates proofDB at rf and writes bug0933Docs
// documents through n1.
func bug0933StaleJoiner(t *testing.T, founders, rf int, opts harness.Options) (*harness.Cluster, string, []string) {
	t.Helper()
	opts.Late, opts.NoDetection = 1, true
	c := harness.NewCluster(t, founders, opts)
	joiner := c.OpenJoiner()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	if err := c.Node(c.AwaitLeader(10*time.Second)).JoinRegisterOnly(ctx, joiner, c.Addr(joiner)); err != nil {
		t.Fatalf("registering %s on the empty cluster: %v", joiner, err)
	}
	if _, err := c.Node(c.AwaitLeader(10*time.Second)).CreateDatabaseRF(ctx, proofDB, rf); err != nil {
		t.Fatalf("creating the RF %d database: %v", rf, err)
	}
	return c, joiner, bug0933Fill(t, c)
}

// bug0933Fill creates proofBucket in proofDB and writes bug0933Docs documents into it through n1.
func bug0933Fill(t *testing.T, c *harness.Cluster) []string {
	t.Helper()
	var bucketErr error
	for range 20 {
		c.AwaitLeases(30 * time.Second)
		if _, bucketErr = c.Node(c.AwaitLeader(10*time.Second)).CreateBucket(proofCtx(t), proofDB, proofBucket, wire.Field{Name: "name", Type: "string"}); !harness.IsTransientRefusal(bucketErr) {
			break
		}
	}
	if bucketErr != nil {
		t.Fatalf("creating the bucket: %v", bucketErr)
	}
	c.AwaitLeases(30 * time.Second)
	ids := make([]string, bug0933Docs)
	for i := range ids {
		ids[i] = fmt.Sprintf("doc-%03d", i)
		t3InsertWithRetry(t, c, ids[i])
	}
	return ids
}

// bug0933ActivateOnce asks the leader's gate to activate id until it answers something other than
// ErrStillSeeding (the joiner pulling its pairs), and returns that answer.
func bug0933ActivateOnce(t *testing.T, c *harness.Cluster, id string) error {
	t.Helper()
	deadline := time.Now().Add(90 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		err := c.Node(c.AwaitLeader(10*time.Second)).Activate(ctx, id)
		cancel()
		if !errors.Is(err, wire.ErrStillSeeding) || time.Now().After(deadline) {
			return err
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// requireRF1ActivationRefusal checks the refusal names the member and each RF 1 database, says
// nothing changed, and names the fix the build has: 'alter database', never a claim that it is
// missing (BUG-1035).
func requireRF1ActivationRefusal(t *testing.T, err error, joiner string, databases ...string) {
	t.Helper()
	if err == nil {
		t.Fatalf("%s was activated with an RF 1 database present", joiner)
	}
	if strings.Contains(err.Error(), "is not available in this build yet") {
		t.Errorf("the refusal says the 'alter database' it names is not available in this build:\n%s", err)
	}
	words := []string{"cannot activate " + joiner, "replication factor 1", "Nothing was changed", joiner + " stays joining",
		"'alter database " + databases[0] + " { replication_factor: 2 }'", "later build"}
	for _, database := range databases {
		words = append(words, `"`+database+`"`)
	}
	requireRefusal(t, err, cluster.CodeInvalidArgument, words...)
}

// requireJoining checks the leader's committed row of id is joining.
func requireJoining(t *testing.T, c *harness.Cluster, id string) {
	t.Helper()
	row, ok := memberOf(c.Node(c.AwaitLeader(10*time.Second)).State(), id)
	if !ok || row.State != cluster.MemberJoining {
		t.Fatalf("%s's row is %+v (found %v), want it still joining", id, row, ok)
	}
}

// requireReadable reads every id of proofBucket through n1 and fails naming the first that does
// not answer. A read that fails is retried for up to 30 s in all: a forwarded read can find its
// owner's connection in backoff right after a restart or an activation, which passes, while a slot
// whose handoff never finishes (the defect) answers the same refusal for good.
func requireReadable(t *testing.T, c *harness.Cluster, ids []string) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	unreadable, first := 0, ""
	for _, id := range ids {
		for {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			_, err := c.Node("n1").Get(ctx, proofDB, proofBucket, id)
			cancel()
			if err == nil {
				break
			}
			if time.Now().After(deadline) {
				if unreadable == 0 {
					first = fmt.Sprintf("%s: %v", id, err)
				}
				unreadable++
				break
			}
			time.Sleep(250 * time.Millisecond)
		}
	}
	if unreadable > 0 {
		t.Fatalf("%d of %d acknowledged documents are unreadable after 30 s (first %s)", unreadable, len(ids), first)
	}
}

// TestAStaleJoinerIsNotActivatedOverAnRF1Database: [GUARD BUG-0933: a data member left joining
// before a database at replication factor 1 existed is refused by the activation gate itself,
// INVALID_ARGUMENT naming it and the database, and stays joining; every acknowledged document stays
// readable]. Red on next ac3b7e9c6: the gate activates it and about half the documents stop
// answering. [BREAK: drop the RF 1 check from activationRefusal]
func TestAStaleJoinerIsNotActivatedOverAnRF1Database(t *testing.T) {
	c, joiner, ids := bug0933StaleJoiner(t, 1, 1, harness.Options{})
	requireRF1ActivationRefusal(t, bug0933ActivateOnce(t, c, joiner), joiner, proofDB)
	requireJoining(t, c, joiner)
	requireReadable(t, c, ids)
}

// TestAJoinerHeldByAnRF1DatabaseDoesNotAskAndActivatesOnceItHasTwoCopies: [GUARD BUG-0933, the
// joiner's own ask: a joiner held by the RF 1 refusal does not send its ask every 500 ms and reports
// the refusal once; a restart does not activate it; once the database has two copies it is
// activated by its own ask with no other step, and every document is readable]. [BREAK: drop the
// RF 1 check from askActivation (it then asks and reports every 500 ms)]
func TestAJoinerHeldByAnRF1DatabaseDoesNotAskAndActivatesOnceItHasTwoCopies(t *testing.T) {
	// Three founders: alter database to replication factor 2 needs three voters.
	c, joiner, ids := bug0933StaleJoiner(t, 3, 1, harness.Options{JoinerActivation: true, Voters: 3})
	held := func() int {
		count := 0
		for _, line := range c.BackgroundErrors() {
			if strings.Contains(line, "cannot activate "+joiner) && strings.Contains(line, "replication factor 1") {
				count++
			}
		}
		return count
	}
	c.Await(joiner+" to report that the RF 1 database holds its activation", 60*time.Second, func() bool { return held() >= 1 })
	time.Sleep(5 * time.Second) // ten ask periods
	requireJoining(t, c, joiner)
	// One ask is allowed: the joiner applies its registration before the create database and finds
	// nothing to pull, so it may ask once before it knows of the database; the leader's refusal then
	// holds it, and it never asks again.
	asksAfterHold := c.Node(joiner).ActivationAsks()
	if asksAfterHold > 1 {
		t.Errorf("%s asked to be activated %d times while the RF 1 database holds it, want at most one (before it applied the database)", joiner, asksAfterHold)
	}
	if got := held(); got != 1 {
		t.Errorf("the refusal was reported %d times in about 5 s, want once", got)
	}
	requireReadable(t, c, ids)

	c.Kill(joiner)
	c.Restart(joiner)
	time.Sleep(5 * time.Second)
	requireJoining(t, c, joiner)
	if got := held(); got > 2 {
		t.Errorf("the refusal was reported %d times after one restart, want at most twice", got)
	}

	// The raise is the way out, and a joiner that holds nothing does not block it (a joining member
	// with a committed bit would). The bits of the founders' pairs may still be committing, which
	// the raise refuses for, so it is retried while that is the answer.
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	var raiseErr error
	c.Await("the raise to "+proofDB+" to be accepted", 60*time.Second, func() bool {
		_, raiseErr = c.Node(c.AwaitLeader(10*time.Second)).AlterDatabaseRF(ctx, proofDB, 2)
		var refusal *cluster.Error
		return raiseErr == nil || !errors.As(raiseErr, &refusal) || refusal.Code != cluster.CodeUnavailable || !strings.Contains(refusal.Message, "still copying")
	})
	if raiseErr != nil {
		t.Fatalf("giving %s a second copy: %v", proofDB, raiseErr)
	}
	c.AwaitActiveWhileSeedingMoves(joiner, 90*time.Second, 240*time.Second)
	c.AwaitConverged(20 * time.Second)
	c.AwaitLeases(30 * time.Second)
	requireReadable(t, c, ids)
}

// TestAnRF1DatabaseCreateIsRefusedWhileAJoinerSeeds: [GUARD BUG-0933: a database at replication
// factor 1 cannot be created while a joining member already holds pairs, so no RF 1 database
// exists to hold the joiner's activation; the refusal names the member, says nothing was created
// and gives the fix, the joiner then activates, every document stays readable, and the same
// create succeeds once the join has finished]. [BREAK: drop CheckCreateRF1 from the create path
// (the create is accepted and the joiner is then held by the activation refusal)]
func TestAnRF1DatabaseCreateIsRefusedWhileAJoinerSeeds(t *testing.T) {
	c, joiner, ids := bug0933StaleJoiner(t, 3, 2, harness.Options{Voters: 3})
	// The joiner pulls on its own; until its first pair is reported the create is accepted (it holds
	// nothing a refusal would protect), and from then on it is refused. Wait for the report so the
	// run does not depend on which side of it the create lands.
	c.Await(joiner+" to report a pair of "+proofDB, 90*time.Second, func() bool {
		return joinerHoldsPairs(c, joiner)
	})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	const solo = "solo"
	_, err := c.Node(c.AwaitLeader(10*time.Second)).CreateDatabaseRF(ctx, solo, 1)
	requireRefusal(t, err, cluster.CodeUnavailable, `database "`+solo+`" was not created`, joiner+" is joining", "replication factor 1",
		"Nothing was created", "create database "+solo+" { replication_factor: 2 }")
	for _, database := range c.Node(c.AwaitLeader(10 * time.Second)).State().Databases {
		if database.Name == solo {
			t.Fatalf("the refused create left database %q in the committed state", solo)
		}
	}
	requireJoining(t, c, joiner)
	requireReadable(t, c, ids)

	c.ActivateWhileSeedingMoves(joiner, 90*time.Second, 240*time.Second)
	c.AwaitConverged(20 * time.Second)
	c.AwaitLeases(30 * time.Second)
	// A fresh context: the activation above takes longer than the first one's 60 s.
	laterCtx, laterCancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer laterCancel()
	if _, err := c.Node(c.AwaitLeader(10*time.Second)).CreateDatabaseRF(laterCtx, solo, 1); err != nil {
		t.Fatalf("creating the RF 1 database after %s was activated: %v", joiner, err)
	}
	requireReadable(t, c, ids)
}

// TestAStaleJoinerIsActivatedWhenEveryDatabaseHasTwoCopies is the negative twin: with only a
// database at replication factor 2 the same stale joiner is activated and serves.
func TestAStaleJoinerIsActivatedWhenEveryDatabaseHasTwoCopies(t *testing.T) {
	c, joiner, ids := bug0933StaleJoiner(t, 3, 2, harness.Options{Voters: 3})
	c.ActivateWhileSeedingMoves(joiner, 90*time.Second, 240*time.Second)
	c.AwaitConverged(20 * time.Second)
	c.AwaitLeases(30 * time.Second)
	requireReadable(t, c, ids)
}

// TestAStaleWitnessIsActivatedOverAnRF1Database: [GUARD BUG-0933: a witness holds no slot, so a
// database at replication factor 1 does not hold its activation]. [BREAK: apply the RF 1 check to
// a witness]
func TestAStaleWitnessIsActivatedOverAnRF1Database(t *testing.T) {
	c := harness.NewCluster(t, 1, harness.Options{Late: 1, NoDetection: true, Witnesses: []string{"n2"}})
	witness := c.OpenJoiner()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if err := leader.JoinRegisterOnly(ctx, witness, c.Addr(witness)); err != nil {
		t.Fatalf("registering the witness %s: %v", witness, err)
	}
	if row, _ := memberOf(leader.State(), witness); !row.Witness {
		t.Fatalf("%s registered as %+v, want a witness", witness, row)
	}
	if _, err := leader.CreateDatabaseRF(ctx, proofDB, 1); err != nil {
		t.Fatal(err)
	}
	if err := bug0933ActivateOnce(t, c, witness); err != nil {
		t.Fatalf("activating the witness %s with an RF 1 database present: %v", witness, err)
	}
	if row, _ := memberOf(c.Node(c.AwaitLeader(10*time.Second)).State(), witness); row.State != cluster.MemberActive {
		t.Fatalf("the witness %s is %v, want active", witness, row.State)
	}
}

// TestALeaderChangeDoesNotActivateAJoinerTheRF1DatabaseHolds: [GUARD BUG-0933: the refusal is
// the committed state's, so a new leader refuses the same joiner; it stays joining across the
// change and every document is readable once the old leader is back].
func TestALeaderChangeDoesNotActivateAJoinerTheRF1DatabaseHolds(t *testing.T) {
	c, joiner, ids := bug0933StaleJoiner(t, 3, 1, harness.Options{JoinerActivation: true, Voters: 3})
	c.Await(joiner+" to be held by the RF 1 refusal", 60*time.Second, func() bool {
		for _, line := range c.BackgroundErrors() {
			if strings.Contains(line, "cannot activate "+joiner) {
				return true
			}
		}
		return false
	})
	old := c.AwaitLeader(10 * time.Second)
	c.Kill(old)
	c.Await("a new leader", 30*time.Second, func() bool {
		for _, id := range c.Running() {
			if id != old && id != joiner && c.Node(id).IsLeader() {
				return true
			}
		}
		return false
	})
	time.Sleep(5 * time.Second) // ten ask periods under the new leader
	requireJoining(t, c, joiner)
	requireRF1ActivationRefusal(t, bug0933ActivateOnce(t, c, joiner), joiner, proofDB)
	c.Restart(old)
	c.AwaitConverged(20 * time.Second)
	c.AwaitLeases(30 * time.Second)
	requireJoining(t, c, joiner)
	requireReadable(t, c, ids)
}

// joinerHoldsPairs reports whether the leader's committed state holds a SEEDED bit of id for a database
// at replication factor 2 or more, which is what makes the create of an RF 1 database refuse.
func joinerHoldsPairs(c *harness.Cluster, id string) bool {
	state := c.Node(c.AwaitLeader(10 * time.Second)).State()
	for _, row := range state.SeedBitmaps {
		if row.Node != id {
			continue
		}
		for _, database := range state.Databases {
			if database.ID == row.DBID && database.RF >= 2 && slices.ContainsFunc(row.Bits, func(b byte) bool { return b != 0 }) {
				return true
			}
		}
	}
	return false
}
