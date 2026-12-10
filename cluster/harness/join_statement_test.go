package harness_test

// Statement-level tests of "join on a cluster that holds data" (the join-with-data build doc
// section 6, J-0 step 2 and J-2). Every test joins through Cluster.Membership(id).Join, the statement an
// operator enters, with Options.JoinerActivation so the joiner asks for its own activation. None goes
// through Node.JoinRegisterOnly: that path skips gate J1 and promotes and activates by hand, so a test
// built on it proves nothing about the statement (section 10, item 1).
//
// Before J-2 every test here failed at the join with the J1 text ('this cluster holds database ... does
// not seed a joining node's slots'): that failure was the red run, recorded in the J-2 commit message.
//
// Every wait is bounded by progress (Cluster.AwaitWhileSeedingMoves), never by a fixed time, and every
// seeding wait prints PullStatus detail through the helper's failure text. Run them on a VM disk:
// scripts/vm-run.sh --heavy -- go test -count=1 -run 'TestAJoin|TestAFourth|TestAOneNode|TestTwoJoiners|TestAJoiner|TestASource|TestTheLeader|TestWrites' ./cluster/harness
// tmpfs hides the retirement cost (three syncs per pair) and the dev host's disk is above the 85 percent
// seed high-water mark, where a pull pauses and the test looks hung.

import (
	"errors"
	"fmt"
	"os"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

const joinStatementDocs = 40

// joinDataCluster forms three voters holding an RF database of joinStatementDocs documents plus one
// late identity, with the joiner opened and not joined. A disk high-water mark of 100 keeps the pull
// from pausing on a host whose disk is above the product's 85 percent default.
func joinDataCluster(t *testing.T, rf int, extra func(*harness.Options)) (*harness.Cluster, []string) {
	t.Helper()
	return joinDataClusterOf(t, 3, rf, extra)
}

// joinDataClusterOf is joinDataCluster with size founding voters, for the vote-rule rows that start
// from one, two or four voters.
func joinDataClusterOf(t *testing.T, size, rf int, extra func(*harness.Options)) (*harness.Cluster, []string) {
	t.Helper()
	opts := harness.Options{FastDetection: true, JoinerActivation: true, WCTimeout: 5 * time.Second,
		Seed: wire.SeedOptions{SlotsInFlight: 8, DiskHighWaterPct: 100}}
	if extra != nil {
		extra(&opts)
	}
	// cluster.voters is 3 by default in the product: with three voters a fourth node joins without a vote.
	// Left at the harness's own default a joiner is promoted while it seeds, which makes the voter count
	// even and puts a node with no data into the quorum (the J-3 hazard, pinned by
	// TestAJoinerThatWouldMakeTheVotersEvenIsNotPromotedBeforeItIsActive).
	if opts.Voters == 0 {
		opts.Voters = 3
	}
	// t3Cluster fixes Late at 1; this builder is its body with Late left as the caller set it.
	if opts.Late == 0 {
		opts.Late = 1
	}
	opts.NoDetection = true
	c := harness.NewCluster(t, size, opts)
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	if _, err := leader.CreateDatabaseRF(proofCtx(t), proofDB, rf); err != nil {
		t.Fatalf("creating the RF=%d database: %v", rf, err)
	}
	c.AwaitConverged(10 * time.Second)
	var bucketErr error
	for range 20 {
		c.AwaitLeases(30 * time.Second)
		if _, bucketErr = leader.CreateBucket(proofCtx(t), proofDB, proofBucket, wire.Field{Name: "name", Type: "string"}); !harness.IsTransientRefusal(bucketErr) {
			break
		}
	}
	if bucketErr != nil {
		t.Fatalf("creating the bucket: %v", bucketErr)
	}
	c.AwaitLeases(30 * time.Second)
	ids := make([]string, joinStatementDocs)
	for i := range ids {
		ids[i] = fmt.Sprintf("doc-%03d", i)
		t3InsertWithRetry(t, c, ids[i])
	}
	return c, ids
}

// joinStatementOn enters 'join <id>' on entry. It fails the test with the refusal text when the
// statement is refused, which on next is the J1 text.
func joinStatementOn(t *testing.T, c *harness.Cluster, entry, joiner string) wire.MembershipOutcome {
	t.Helper()
	var out wire.MembershipOutcome
	var err error
	// A refusal that only says leadership is moving is settled by entering the statement again.
	for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(250 * time.Millisecond) {
		out, err = c.Membership(entry).Join(askCtx(t), joiner, c.Addr(joiner), c.KeyID(joiner), false)
		if err == nil || !noLeaderRefusal(err) || time.Now().After(deadline) {
			break
		}
	}
	if err != nil {
		var refusal *cluster.Error
		if errors.As(err, &refusal) && strings.Contains(refusal.Message, "this cluster holds database") {
			t.Fatalf("the join statement on a cluster that holds data was refused by J1: %v", err)
		}
		t.Fatalf("the join statement of %s at %s: %v", joiner, entry, err)
	}
	return out
}

// followerOf returns a member that is not the leader.
func joinFollower(t *testing.T, c *harness.Cluster) string {
	t.Helper()
	leader := c.AwaitLeader(10 * time.Second)
	for _, id := range c.IDs() {
		if id != leader {
			return id
		}
	}
	t.Fatal("no follower")
	return ""
}

// awaitActiveAndRetired waits, bounded by seeding progress, until id is active and no member that left
// a pair's copy set still has a record or keys for it.
func awaitActiveAndRetired(t *testing.T, c *harness.Cluster, id string) {
	t.Helper()
	// A seeding wait that gives up says why: the joiner's pull rows grouped by state, source and
	// the last reason, so a stall is read from the failure and not guessed.
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		dbs := c.Node("n1").State().Databases
		if len(dbs) == 0 {
			return
		}
		reasons := map[string]int{}
		for slot := range uint16(8192) {
			if status, ok := c.Node(id).SeedStatus(slot, uint64(dbs[0].ID)); ok {
				reasons[fmt.Sprintf("%s via %q: %s", status.State, status.Source, status.Detail)]++
			}
		}
		for reason, count := range reasons {
			t.Logf("%s's pull of %d pairs: %s", id, count, reason)
		}
	})
	c.AwaitActiveWhileSeedingMoves(id, 90*time.Second, 300*time.Second)
	awaitRetired(t, c)
}

// awaitRetired waits, bounded by progress, until no member that left a pair's copy set still has a
// record for it, under the table of the leader's committed state now.
func awaitRetired(t *testing.T, c *harness.Cluster) {
	t.Helper()
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	dbID := leader.State().Databases[0].ID
	rf := int(leader.State().Databases[0].RF)
	nodes := c.IDs()
	abitsAwait(t, "every departed copy retired", 120*time.Second, func() string {
		table := cluster.BuildTable(leader.State())
		for slot := range uint16(8192) {
			inSet := map[string]bool{}
			for _, member := range table.Copies(slot, rf) {
				inSet[member.ID] = true
			}
			for _, node := range nodes {
				if !inSet[node] && c.Node(node).SlotRecordState(slot, uint64(dbID)) != machine.SlotAbsent {
					why := "no status row"
					for _, row := range c.Node(node).SeedingView().Status() {
						if row.Slot == int(slot) {
							why = fmt.Sprintf("status %s: %s", row.State, row.Refusal)
						}
					}
					return fmt.Sprintf("%s still has a record for slot %d, which left its copy set (%s)", node, slot, why)
				}
			}
		}
		return ""
	})
}

// TestAJoinStatementOnAClusterHoldingDataSeedsThenActivates: RF 2, three nodes plus one. After the
// statement the joiner seeds, is activated at its own ask, and serves every document it holds.
// [BREAK: restore a J1 check in runJoin]
func TestAJoinStatementOnAClusterHoldingDataSeedsThenActivates(t *testing.T) {
	c, ids := joinDataCluster(t, 2, func(o *harness.Options) { o.Late = 1 })
	joiner := c.OpenJoiner()
	joinStatementOn(t, c, joinFollower(t, c), joiner)
	awaitActiveAndRetired(t, c, joiner)
	if held := t3Compare(t, c, joiner, ids); held == 0 {
		t.Fatalf("%s holds none of the %d documents after its join", joiner, len(ids))
	}
}

// startJoinWriter inserts a document through n1 every 20 ms until the returned stop is called, which
// returns the ids that were acknowledged. A refused insert is not an acknowledgement.
func startJoinWriter(t *testing.T, c *harness.Cluster) (stop func() []string) {
	t.Helper()
	var (
		lock  sync.Mutex
		acked []string
		quit  = make(chan struct{})
		done  sync.WaitGroup
	)
	done.Add(1)
	go func() {
		defer done.Done()
		for next := 0; ; next++ {
			select {
			case <-quit:
				return
			default:
			}
			id := fmt.Sprintf("live-%04d", next)
			if _, err := c.Node("n1").Insert(proofCtx(t), proofDB, proofBucket, bson.D{{Key: "_id_", Value: id}, {Key: "name", Value: id}}); err == nil {
				lock.Lock()
				acked = append(acked, id)
				lock.Unlock()
			}
			time.Sleep(20 * time.Millisecond)
		}
	}()
	return func() []string {
		close(quit)
		done.Wait()
		lock.Lock()
		defer lock.Unlock()
		return slices.Clone(acked)
	}
}

// requireReadableThroughEveryMember reads every id through every running member, retrying a transient
// refusal, and fails for each one that cannot be read: documents the joiner does not hold are read
// through it too, where they are served by their owner.
func requireReadableThroughEveryMember(t *testing.T, c *harness.Cluster, ids []string) {
	t.Helper()
	c.AwaitLeases(30 * time.Second)
	for _, id := range ids {
		for _, node := range c.Running() {
			var err error
			for try := 0; try < 5; try++ {
				if _, err = c.Node(node).Get(proofCtx(t), proofDB, proofBucket, id); err == nil || !harness.IsTransientRefusal(err) {
					break
				}
				c.AwaitLeases(20 * time.Second)
			}
			if err != nil {
				t.Errorf("%s is not readable through %s: %v", id, node, err)
			}
		}
	}
}

// TestWritesAcknowledgedDuringAJoinAreAllReadableAfterIt: a writer runs from before the statement
// until after retirement, and a member that is not the writer's entry is killed the moment the
// leader's row of the joiner turns active (the window of the activation commit) and restarted. Every
// acknowledged write, and every preloaded document, reads back through every member.
// [BREAK: in the primary's activation gate or the handoff, the kill is what exposes an acknowledged
// write that only the old owner held; J-1's tests hold that guard]
func TestWritesAcknowledgedDuringAJoinAreAllReadableAfterIt(t *testing.T) {
	c, ids := joinDataCluster(t, 2, func(o *harness.Options) { o.Late = 1 })
	joiner := c.OpenJoiner()
	stop := startJoinWriter(t, c)
	joinStatementOn(t, c, joinFollower(t, c), joiner)
	c.AwaitActiveWhileSeedingMoves(joiner, 90*time.Second, 300*time.Second)
	victim := "n2"
	t.Logf("the leader's row of %s is active: killing %s at the activation", joiner, victim)
	c.Kill(victim)
	c.Restart(victim)
	awaitActiveAndRetired(t, c, joiner)
	acked := stop()
	if len(acked) == 0 {
		t.Fatal("the writer was never acknowledged")
	}
	requireReadableThroughEveryMember(t, c, append(acked, ids...))
}

// TestAFourthNodeJoinsWithoutAVoteAndHoldsItsPairs: with three voters the joiner is a member that
// does not vote and still holds its pairs once active.
func TestAFourthNodeJoinsWithoutAVoteAndHoldsItsPairs(t *testing.T) {
	c, ids := joinDataCluster(t, 2, func(o *harness.Options) { o.Late = 1; o.Voters = 3 })
	joiner := c.OpenJoiner()
	out := joinStatementOn(t, c, joinFollower(t, c), joiner)
	if !strings.Contains(out.Result, "not a voter") {
		t.Fatalf("the statement's line does not say the joiner has no vote: %q", out.Result)
	}
	awaitActiveAndRetired(t, c, joiner)
	for _, voter := range c.Node("n1").State().Voters {
		if voter == joiner {
			t.Fatalf("%s is a voter of a cluster that already had its 3", joiner)
		}
	}
	if held := t3Compare(t, c, joiner, ids); held == 0 {
		t.Fatalf("%s holds none of the %d documents", joiner, len(ids))
	}
}

// TestAJoinOnAClusterHoldingDataIsAcceptedAndTheLineSaysWhatItWillHold: the statement the J1 gate
// refused. It registers the node, answers joining, and says how many pairs the joiner will hold, how
// to follow it and that there is no cancel. [BREAK: restore a database check in Node.runJoin]
func TestAJoinOnAClusterHoldingDataIsAcceptedAndTheLineSaysWhatItWillHold(t *testing.T) {
	c, _ := joinDataCluster(t, 2, func(o *harness.Options) {
		o.Late = 1
		o.Seed.DiskHighWaterPct = 85
		o.Seed.DiskUsedPct = func() (int, error) { return 95, nil }
	})
	joiner := c.OpenJoiner()
	out := joinStatementOn(t, c, joinFollower(t, c), joiner)
	for _, text := range []string{"Added " + joiner + "@", ": joining", " It will hold ", " pairs (0 ready now)",
		"'status seeding' on " + joiner, "no cancel"} {
		if !strings.Contains(out.Result, text) {
			t.Errorf("the statement's line lacks %q:\n%s", text, out.Result)
		}
	}
	row, registered := memberOf(c.Node("n1").State(), joiner)
	if !registered || row.State != cluster.MemberJoining {
		t.Fatalf("after the statement %s is %+v, want a joining member", joiner, row)
	}
}

// TestEveryMembersFactsCountTheJoinersPairsReady: the progress count is on any member, read from the
// committed bits on demand. The sources refuse for a full disk, so the joiner stays at zero ready and
// the count is the same on every member. [BREAK: pass a nil progress in Node.MembershipFacts]
func TestEveryMembersFactsCountTheJoinersPairsReady(t *testing.T) {
	c, _ := joinDataCluster(t, 2, func(o *harness.Options) {
		o.Late = 1
		o.Seed.DiskHighWaterPct = 85
		o.Seed.DiskUsedPct = func() (int, error) { return 95, nil }
	})
	joiner := c.OpenJoiner()
	joinStatementOn(t, c, joinFollower(t, c), joiner)
	for _, node := range []string{"n1", "n2", "n3"} {
		c.Await(node+" to say how many pairs "+joiner+" has ready", 20*time.Second, func() bool {
			facts := c.Node(node).MembershipFacts()
			return strings.Contains(facts, joiner+" is joining:") && strings.Contains(facts, " (0 of ") && strings.Contains(facts, " pairs ready). Run 'status seeding' on "+joiner)
		})
	}
}

// TestTheFactsOfAClusterWithManyDatabasesCountAJoinersPairs: the health answer carries the count at
// 31 databases too, and the count is about half of each database's slots at RF 2 (a fourth node).
// The allocation bound (no state copy, no placement work per database) is
// TestTheActivationCountCostsNothingPerDatabaseInAllocations in cluster/wire.
func TestTheFactsOfAClusterWithManyDatabasesCountAJoinersPairs(t *testing.T) {
	c, _ := joinDataCluster(t, 2, func(o *harness.Options) {
		o.Late = 1
		o.Seed.DiskHighWaterPct = 85
		o.Seed.DiskUsedPct = func() (int, error) { return 95, nil }
	})
	leader := c.Node(c.AwaitLeader(10 * time.Second))
	for i := range 30 {
		if _, err := leader.CreateDatabaseRF(proofCtx(t), fmt.Sprintf("extra%d", i), 2); err != nil {
			t.Fatalf("creating database extra%d: %v", i, err)
		}
	}
	c.AwaitConverged(30 * time.Second)
	joiner := c.OpenJoiner()
	joinStatementOn(t, c, joinFollower(t, c), joiner)
	pairs := regexp.MustCompile(`\(\d+ of (\d+) pairs ready\)`)
	c.Await("the facts of n1 to count the joiner's pairs", 30*time.Second, func() bool {
		found := pairs.FindStringSubmatch(c.Node("n1").MembershipFacts())
		if found == nil {
			return false
		}
		total, _ := strconv.Atoi(found[1])
		if total < 31*3000 || total > 31*5200 {
			t.Fatalf("the facts count %d pairs for a fourth node at RF 2 over 31 databases, want about 31 x 4,096", total)
		}
		return true
	})
}

// TestAJoinerThatWouldMakeTheVotersEvenIsNotPromotedBeforeItIsActive pins a hazard that J-3 removed.
// Before the vote rule, with cluster.voters 5 and three voters, the join promotes the node on admission (completeJoin ->
// PromoteWithin), so while it still pulls its pairs the cluster has four voters, a majority of three,
// and a member with no data in the quorum. Evidence from -race under CPU starvation (taskset on two
// cores plus four spinning processes): voters [n1 n2 n3 n4] with n4 joining, the old members naming
// n4 their leader while n4 named none, and a seed that did not finish in five minutes. The rule of
// ruling 4: no vote on admission when it makes the count even; it votes once active.
// [BREAK: promote in completeJoin without the parity test]
func TestAJoinerThatWouldMakeTheVotersEvenIsNotPromotedBeforeItIsActive(t *testing.T) {
	var usedPct atomic.Int32
	usedPct.Store(95)
	c, _ := joinDataCluster(t, 2, func(o *harness.Options) {
		o.Late = 1
		o.Voters = 5
		o.Seed.DiskHighWaterPct = 85
		o.Seed.DiskUsedPct = func() (int, error) { return int(usedPct.Load()), nil }
	})
	joiner := c.OpenJoiner()
	awaitStableLeader(t, c)
	joinStatementOn(t, c, joinFollower(t, c), joiner)
	state := c.Node(c.AwaitLeader(30 * time.Second)).State()
	row, _ := memberOf(state, joiner)
	if row.State == cluster.MemberJoining && slices.Contains(state.Voters, joiner) && len(state.Voters)%2 == 0 {
		t.Fatalf("%s votes while it still seeds: voters %v is an even count with a member that holds no data in it", joiner, state.Voters)
	}
}

// TestAJoinRepeatedWhileItSeedsAnswersTheSameRowAndCommitsNothing: the statement entered again while the
// joiner seeds is answered from the row and commits nothing: the joiner's row, the voters and the
// epoch are the same after each repeat, and the joiner is still joining (the sources refuse for a full
// disk until the test lifts it). After the lift it activates and holds its documents.
// [BREAK: in Node.runJoin's known-joining-row path, call n.setMemberState(ctx, id, "active") before finishJoin]
func TestAJoinRepeatedWhileItSeedsAnswersTheSameRowAndCommitsNothing(t *testing.T) {
	var usedPct atomic.Int32
	usedPct.Store(95)
	c, ids := joinDataCluster(t, 2, func(o *harness.Options) {
		o.Late = 1
		o.Seed.DiskHighWaterPct = 85
		o.Seed.DiskUsedPct = func() (int, error) { return int(usedPct.Load()), nil }
	})
	joiner := c.OpenJoiner()
	entry := joinFollower(t, c)
	first := joinStatementOn(t, c, entry, joiner)
	before := c.Node("n1").State()
	rowBefore, _ := memberOf(before, joiner)
	for range 2 {
		again := joinStatementOn(t, c, entry, joiner)
		if !strings.HasPrefix(again.Result, "Added "+joiner+"@") || again.Epoch != first.Epoch || again.StateSeq != first.StateSeq {
			t.Fatalf("the repeat answered %+v, the first %+v", again, first)
		}
		after := c.Node("n1").State()
		row, registered := memberOf(after, joiner)
		// The vote is the one field allowed to move, and only toward voter: a repeat may complete a
		// promotion a cut-short first statement left (completeJoin repeats each step, by design), and
		// the entry follower may have applied the first statement's promotion after the first read.
		moved := row
		moved.Suffrage = rowBefore.Suffrage
		if row.Suffrage != rowBefore.Suffrage && (rowBefore.Suffrage != "nonvoter" || row.Suffrage != "voter") {
			t.Fatalf("a repeat moved the vote of %s from %q to %q", joiner, rowBefore.Suffrage, row.Suffrage)
		}
		if !registered || row.State != cluster.MemberJoining || !reflect.DeepEqual(moved, rowBefore) {
			t.Fatalf("after a repeat the row of %s is %+v (registered %v), was %+v: the repeat changed it", joiner, row, registered, rowBefore)
		}
		if after.Epoch != before.Epoch || !slices.Equal(after.Voters, before.Voters) {
			t.Fatalf("a repeat moved the epoch from %d to %d or the voters from %v to %v", before.Epoch, after.Epoch, before.Voters, after.Voters)
		}
	}
	usedPct.Store(0)
	awaitActiveAndRetired(t, c, joiner)
	if held := t3Compare(t, c, joiner, ids); held == 0 {
		t.Fatalf("%s holds none of the documents after its repeated join", joiner)
	}
}

// TestASecondJoinWhileTheFirstSeedsIsRefusedAndAcceptedAfter: one join runs at
// a time while data moves. With the first joiner held in its seed (the sources read a full disk), the
// second node's statement is refused with the seeding node named, its ready count and the commands
// to follow it and to retry, and registers nothing; the first node's own statement repeated is still
// answered. Once the first is active and retired the second is accepted, and both hold their
// documents. [BREAK: skip joinRefusedWhileAnotherSeeds in Node.runJoin]
func TestASecondJoinWhileTheFirstSeedsIsRefusedAndAcceptedAfter(t *testing.T) {
	var usedPct atomic.Int32
	usedPct.Store(95)
	c, ids := joinDataCluster(t, 2, func(o *harness.Options) {
		o.Late = 2
		o.Seed.DiskHighWaterPct = 85
		o.Seed.DiskUsedPct = func() (int, error) { return int(usedPct.Load()), nil }
	})
	first, second := c.OpenJoiner(), c.OpenJoiner()
	entry := joinFollower(t, c)
	t.Cleanup(func() {
		if t.Failed() {
			logQuorum(t, c, "at the failure")
		}
	})
	awaitStableLeader(t, c)
	joinStatementOn(t, c, entry, first)
	logQuorum(t, c, "after the first join")
	awaitStableLeader(t, c)
	var err error
	for deadline := time.Now().Add(60 * time.Second); ; time.Sleep(250 * time.Millisecond) {
		_, err = c.Membership(entry).Join(askCtx(t), second, c.Addr(second), c.KeyID(second), false)
		if err == nil || !noLeaderRefusal(err) || time.Now().After(deadline) {
			break
		}
	}
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeInvalidArgument {
		t.Fatalf("a second join while %s seeds: %v, want a refusal", first, err)
	}
	for _, text := range []string{"cannot join " + second + "@", first + " is still seeding", " of its ", " pairs ready", "Nothing was changed",
		"'status seeding' on " + first, "when " + first + " is active run 'join " + second + "@<host:port> --key-id <key id>' again"} {
		if !strings.Contains(refusal.Message, text) {
			t.Errorf("the refusal lacks %q:\n%s", text, refusal.Message)
		}
	}
	if _, registered := memberOf(c.Node("n1").State(), second); registered {
		t.Fatalf("the refused join registered %s", second)
	}
	if again := joinStatementOn(t, c, entry, first); !strings.HasPrefix(again.Result, "Added "+first+"@") {
		t.Fatalf("the first node's own statement repeated answered %q", again.Result)
	}
	usedPct.Store(0)
	awaitActiveAndRetired(t, c, first)
	joinStatementOn(t, c, entry, second)
	awaitActiveAndRetired(t, c, second)
	for _, joiner := range []string{first, second} {
		if held := t3Compare(t, c, joiner, ids); held == 0 {
			t.Errorf("%s holds none of the %d documents", joiner, len(ids))
		}
	}
	requireReadableThroughEveryMember(t, c, ids)
}

// TestTwoJoinersSeedingWithAWriterRetireEveryDepartedCopy is the failing test of BUG-0943, which the
// join statement no longer reaches (a second join is refused while the first seeds). It runs only
// when HOARDDB_HARNESS_BUG0943 is set, and only on a build with the refusal taken out, so it stays a
// probe until the bug is fixed: in roughly three runs in five a retired copy waits more
// than two minutes for a joiner to "confirm it holds this slot", even after the writer has stopped.
func TestTwoJoinersSeedingWithAWriterRetireEveryDepartedCopy(t *testing.T) {
	if os.Getenv("HOARDDB_HARNESS_BUG0943") == "" {
		t.Skip("probe for BUG-0943: set HOARDDB_HARNESS_BUG0943=1 on a build without the one-join-at-a-time refusal")
	}
	c, ids := joinDataCluster(t, 2, func(o *harness.Options) { o.Late = 2 })
	first, second := c.OpenJoiner(), c.OpenJoiner()
	entry := joinFollower(t, c)
	stop := startJoinWriter(t, c)
	joinStatementOn(t, c, entry, first)
	joinStatementOn(t, c, entry, second)
	c.AwaitActiveWhileSeedingMoves(first, 90*time.Second, 300*time.Second)
	c.AwaitActiveWhileSeedingMoves(second, 90*time.Second, 300*time.Second)
	acked := stop()
	awaitRetired(t, c)
	for _, joiner := range []string{first, second} {
		if held := t3Compare(t, c, joiner, ids); held == 0 {
			t.Errorf("%s holds none of the %d documents", joiner, len(ids))
		}
	}
	requireReadableThroughEveryMember(t, c, append(acked, ids...))
}

// TestAJoinerKilledMidSeedFinishesAfterItsRestart: kill -9 of the joiner once it has pulled bytes.
func TestAJoinerKilledMidSeedFinishesAfterItsRestart(t *testing.T) {
	c, ids := joinDataCluster(t, 2, func(o *harness.Options) { o.Late = 1; o.Seed.ChunkEntries = 2 })
	joiner := c.OpenJoiner()
	joinStatementOn(t, c, joinFollower(t, c), joiner)
	c.Await("the joiner to have seeded something", 60*time.Second, func() bool { return c.Node(joiner).SeedCounts().BytesTotal > 0 })
	c.Kill(joiner)
	c.Restart(joiner)
	awaitActiveAndRetired(t, c, joiner)
	if held := t3Compare(t, c, joiner, ids); held == 0 {
		t.Fatalf("%s holds none of the documents after its restart", joiner)
	}
}

// TestASourceKilledMidSeedDoesNotStopTheJoin: kill -9 of an owner the joiner pulls from.
//
// The killed member is also a receiver (a join moves pairs between the old members too), and a
// killed receiver's pins on a source stay for replication.seed_resume_hold_seconds (300 by default)
// so that it can resume. With replication.incoming_seeds_max pins (4) taken by the dead receiver, a
// source used to answer SEED_BUSY to the joiner for that long. It now gives the place idle the
// longest to the joiner once its holder has been silent for 15 s (BUG-0942 part 2), so the test
// runs at the default hold: with the old wait it stalled past the harness's bound.
func TestASourceKilledMidSeedDoesNotStopTheJoin(t *testing.T) {
	c, ids := joinDataCluster(t, 2, func(o *harness.Options) {
		o.Late = 1
		o.Seed.ChunkEntries = 2
	})
	joiner := c.OpenJoiner()
	entry := joinFollower(t, c)
	joinStatementOn(t, c, entry, joiner)
	source := ""
	for _, id := range c.IDs() {
		if id != entry && id != joiner && id != c.AwaitLeader(10*time.Second) {
			source = id
		}
	}
	c.Kill(source)
	c.Restart(source)
	awaitActiveAndRetired(t, c, joiner)
	t3Compare(t, c, joiner, ids)
}

// TestTheLeaderKilledMidJoinDoesNotStopTheJoin: kill -9 of the leader after the statement.
func TestTheLeaderKilledMidJoinDoesNotStopTheJoin(t *testing.T) {
	c, ids := joinDataCluster(t, 2, func(o *harness.Options) { o.Late = 1 })
	joiner := c.OpenJoiner()
	entry := joinFollower(t, c)
	joinStatementOn(t, c, entry, joiner)
	leader := c.AwaitLeader(10 * time.Second)
	c.Kill(leader)
	c.Restart(leader)
	awaitActiveAndRetired(t, c, joiner)
	t3Compare(t, c, joiner, ids)
}

// TestAJoinerStaysJoiningWhileItsPullsAreRefusedForAFullDisk: with every disk reading 95 percent
// against a high-water mark of 85, the statement is accepted, the joiner's pulls report the
// paused-for-disk reason, and the joiner is not active. UNMET: the plan also asks that the pause be
// visible on any member, not only in the joiner's own 'status seeding'. The reason lives only on the
// pulling node; showing it elsewhere needs committed state or a new wire reply, which J-2 does not
// add, so that half is not tested and not built.
// [BREAK: DiskUsedPct returns 0, so the pulls proceed and no pull reports the disk]
func TestAJoinerStaysJoiningWhileItsPullsAreRefusedForAFullDisk(t *testing.T) {
	c, _ := joinDataCluster(t, 2, func(o *harness.Options) {
		o.Late = 1
		o.Seed.DiskHighWaterPct = 85
		o.Seed.DiskUsedPct = func() (int, error) { return 95, nil }
	})
	joiner := c.OpenJoiner()
	joinStatementOn(t, c, joinFollower(t, c), joiner)
	dbID := uint64(c.Node("n1").State().Databases[0].ID)
	c.Await("a pull of "+joiner+" to report the full disk", 30*time.Second, func() bool {
		for slot := range uint16(8192) {
			if status, ok := c.Node(joiner).SeedStatus(slot, dbID); ok && strings.Contains(status.Detail, "seed_disk_high_water_pct") {
				return true
			}
		}
		return false
	})
	for _, member := range c.Node("n1").State().Members {
		if member.ID == joiner && member.State == cluster.MemberActive {
			t.Fatalf("%s is active although its pulls are paused for a full disk", joiner)
		}
	}
}

// logQuorum prints what each running member believes: its leader, the committed voters and every
// member's state, so a leadership loss is read from the failure and not guessed.
func logQuorum(t *testing.T, c *harness.Cluster, when string) {
	t.Helper()
	for _, id := range c.Running() {
		state := c.Node(id).State()
		rows := make([]string, 0, len(state.Members))
		for _, member := range state.Members {
			rows = append(rows, fmt.Sprintf("%s=%s/%s", member.ID, member.State, member.Suffrage))
		}
		t.Logf("%s: %s sees leader %q, voters %v, members %v, running %v", when, id, c.Node(id).LeaderID(), state.Voters, rows, c.Running())
	}
}

// awaitStableLeader waits until every running member that holds state names the same leader for two seconds, so a
// statement is not entered into an election.
func awaitStableLeader(t *testing.T, c *harness.Cluster) {
	t.Helper()
	var agreed string
	var since time.Time
	c.Await("every running member to name one leader for 2 s", 90*time.Second, func() bool {
		leader := ""
		for _, id := range c.Running() {
			if len(c.Node(id).State().Voters) == 0 {
				continue // a node that holds no cluster state yet (an unjoined or wiped one) names no leader
			}
			seen := c.Node(id).LeaderID()
			if seen == "" || (leader != "" && seen != leader) {
				agreed = ""
				return false
			}
			leader = seen
		}
		if leader != agreed {
			agreed, since = leader, time.Now()
		}
		return time.Since(since) >= 2*time.Second
	})
}

// noLeaderRefusal is a refusal that only says leadership is moving, which a statement entered again
// settles: no leader elected, or the entry's leader is not the leader any more.
func noLeaderRefusal(err error) bool {
	text := err.Error()
	return strings.Contains(text, "no leader is elected") || strings.Contains(text, "could not reach the Raft leader") || strings.Contains(text, "is not the leader")
}

// TestAJoinWhileAReplaceRunsFinishesBoth: a replace-node of a member whose ring directory was lost and
// a join of a new node, started together (the join waits while the replaced member still pulls), both
// become active.
func TestAJoinWhileAReplaceRunsFinishesBoth(t *testing.T) {
	c, ids := joinDataCluster(t, 2, func(o *harness.Options) { o.Late = 1 })
	joiner := c.OpenJoiner()
	replaced := followerOf(t, c)
	t.Cleanup(func() {
		if t.Failed() {
			logQuorum(t, c, "at the failure")
		}
	})
	awaitStableLeader(t, c)
	logQuorum(t, c, "before the wipe")
	wipeAndAwaitDown(t, c, replaced)
	logQuorum(t, c, "after the wipe")
	entry := c.AwaitLeader(10 * time.Second)
	// The other members' seed bits commit in batches; until they have, replace-node refuses with
	// "no copy" and changes nothing, so the statement is repeated.
	c.Await("replace-node of "+replaced+" to be allowed", 60*time.Second, func() bool {
		_, err := c.Membership(entry).ReplaceNode(askCtx(t), replaced, c.Addr(replaced), c.KeyID(replaced), false)
		// "is joining now" is the answer to a repeat of a replace whose first try committed the row
		// and then lost its reply to a leader change: the replace has started.
		if err != nil && strings.Contains(err.Error(), "node \""+replaced+"\" is joining now") {
			return true
		}
		if err != nil && !strings.Contains(err.Error(), "with no copy") && !noLeaderRefusal(err) {
			t.Fatalf("replace-node of %s: %v", replaced, err)
		}
		return err == nil
	})
	awaitStableLeader(t, c)
	logQuorum(t, c, "after the replace statement, leader stable")
	if os.Getenv("HOARDDB_HARNESS_BUG0945") == "" {
		t.Skip("slow (about 5 to 7 minutes under -race: the join waits for the replaced member to re-seed every pair) and sensitive to a starved host: set HOARDDB_HARNESS_BUG0945=1 to run it; it proves a join beside a running replace-node finishes both")
	}
	// The replaced member is a joining row that is still pulling, so the join is refused with the
	// one-at-a-time text naming it until the replaced member has every pair it owns: that takes about
	// five minutes under -race on 4 vCPUs (5,420 pairs), so the wait is bounded by the seeding, not by
	// one fixed time. A fixed 120 s failed on most runs (BUG-0945: the join was refused, correctly,
	// for the whole of the replaced member's seeding).
	c.AwaitWhileSeedingMoves("the join of "+joiner+" to be accepted beside the replace", 90*time.Second, 600*time.Second, func() bool {
		_, err := c.Membership(entry).Join(askCtx(t), joiner, c.Addr(joiner), c.KeyID(joiner), false)
		if err != nil && !strings.Contains(err.Error(), replaced+" is still seeding") && !noLeaderRefusal(err) {
			t.Fatalf("the join of %s beside the replace of %s: %v", joiner, replaced, err)
		}
		return err == nil
	})
	awaitActiveAndRetired(t, c, joiner)
	c.AwaitActiveWhileSeedingMoves(replaced, 90*time.Second, 300*time.Second)
	t3Compare(t, c, joiner, ids)
}
