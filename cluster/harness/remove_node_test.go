package harness_test

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// The remove-node acceptance tests of the harness (the remove-node decisions note, section 9): a
// dead member is taken out and its pairs end up at the factor on the survivors; a sole copy needs
// the operator's word; leave stays refused and says what works.

const removeDeadWait = 90 * time.Second

// removeCopiesAtFactor checks every document of ids has rf copies, none on gone, each holding it.
func removeCopiesAtFactor(t *testing.T, c *harness.Cluster, database, gone string, rf int, ids []string) {
	t.Helper()
	entry := c.Running()[0]
	for _, id := range ids {
		_, copies, err := c.Node(entry).Owner(proofCtx(t), database, replaceBucket, id)
		if err != nil {
			t.Fatal(err)
		}
		if len(copies) != rf || slices.Contains(copies, gone) {
			t.Fatalf("%s has copies %v, want %d of them and none on %s", id, copies, rf, gone)
		}
		for _, holder := range copies {
			if _, found, err := c.Node(holder).LocalDocument(proofCtx(t), database, replaceBucket, id); err != nil || !found {
				t.Fatalf("copy %s lacks %s: found %v err %v", holder, id, found, err)
			}
		}
	}
}

// removeUntilNotCopying runs remove-node at entry until it stops answering "still copying": a
// dead member's pairs are being made on the survivors for a while, and the statement waits for
// that (note D6). It also repeats while the entry node reports no leader, which the refusal itself
// says to do: the leader steps down for a moment about three seconds after a member is killed and
// again after the dead row commits, so a statement entered at a follower can meet a leaderless
// instant. A "could not finish" answer means the vote is already out and the statement says to run
// it again, so that repeats too. It returns the first other answer.
func removeUntilNotCopying(t *testing.T, c *harness.Cluster, entry, victim string, acceptLoss bool) (wire.MembershipOutcome, error) {
	t.Helper()
	var outcome wire.MembershipOutcome
	var err error
	// Await polls every 10 ms; a statement ranks every slot twice, so attempts are paced and the
	// load of waiting does not slow the copy being waited on.
	var next time.Time
	var lastRefusal string
	// BUG-1135: the survivors re-replicate the dead member's pairs first, and under -race that ran
	// at about 36 copies a second and was still moving (16355 of 16384 ready) when a fixed 90 s
	// ran out. The wait is bounded by the seeding moving, as a joiner's is, not by one fixed time.
	c.AwaitWhileSeedingMoves("remove-node to stop answering that data is still copying", replaceSeedStall, replaceSeedCeiling, func() bool {
		if time.Now().Before(next) {
			return false
		}
		next = time.Now().Add(400 * time.Millisecond)
		outcome, err = c.Membership(entry).RemoveNode(replaceCtx(t), victim, acceptLoss)
		var refusal *cluster.Error
		if errors.As(err, &refusal) && (strings.Contains(refusal.Message, "is still copying") || strings.Contains(refusal.Message, "could not reach the Raft leader") || strings.Contains(refusal.Message, "could not finish: ")) {
			if refusal.Message != lastRefusal {
				lastRefusal = refusal.Message
				t.Logf("remove-node %s at %s: %s", victim, entry, refusal.Message)
			}
			return false
		}
		return true
	})
	return outcome, err
}

// TestADeadMemberIsReReplicatedBeforeAnyRemoval: [GUARD note section 3 and the gap note's open
// claim: when a member is committed dead the survivors make its pairs at the factor by
// themselves, so remove-node adds the identity clean-up and the freed vote, not the copying]. Red
// never; it is the evidence the build stands on. BREAK: stop ranking dead members out of the table.
func TestADeadMemberIsReReplicatedBeforeAnyRemoval(t *testing.T) {
	const database = "rr"
	c := harness.NewCluster(t, 5, harness.Options{Timings: deadSoon(), Voters: 5, WCTimeout: 5 * time.Second})
	ids := replaceSeed(t, c, database, 2, 24)
	victim := followerOf(t, c)
	c.Kill(victim)
	awaitRowIn(t, c, victim, removeDeadWait, cluster.MemberDead)
	c.Await("the survivors to hold every pair at factor 2", removeDeadWait, func() bool {
		state := c.Node(c.AwaitLeader(10 * time.Second)).State()
		ready, total := cluster.CopiesReady(state, state.Databases[0])
		return total > 0 && ready == total
	})
	removeCopiesAtFactor(t, c, database, victim, 2, ids)
}

// TestRemovingADeadMemberKeepsItsPairsAtTheFactorOnTheSurvivors: [D3, D4, D13: a voter of five is
// killed and committed dead; remove-node entered on a follower (so the statement is forwarded) waits
// while the survivors are still copying, then commits: the row is removed and kept, the vote is
// gone (four voters), the statement's line says what it did, every pair is at factor 2 on the
// survivors, the cluster takes a write, and a second remove-node answers the same committed result
// with nothing changed]. Red while remove-node answers "is not available yet". BREAK: commit the row
// and leave the vote, or commit the vote and not the row.
func TestRemovingADeadMemberKeepsItsPairsAtTheFactorOnTheSurvivors(t *testing.T) {
	const database = "rm"
	c := harness.NewCluster(t, 5, harness.Options{Timings: deadSoon(), Voters: 5, WCTimeout: 5 * time.Second})
	ids := replaceSeed(t, c, database, 2, 24)
	leader := c.AwaitLeader(10 * time.Second)
	victim := followerOf(t, c)
	c.Kill(victim)
	awaitRowIn(t, c, victim, removeDeadWait, cluster.MemberDead)

	entry := otherRunning(t, c, victim, leader)
	first, err := removeUntilNotCopying(t, c, entry, victim, false)
	if err != nil {
		t.Fatalf("remove-node %s at %s: %v", victim, entry, err)
	}
	if want := "Removed " + victim + " (it was dead; epoch "; !strings.HasPrefix(first.Result, want) || !strings.Contains(first.Result, "'status seeding'") {
		t.Fatalf("the line is %q, want it to start %q and name 'status seeding'", first.Result, want)
	}
	state := c.Node(c.AwaitLeader(10 * time.Second)).State()
	row, ok := memberOf(state, victim)
	if !ok || row.State != cluster.MemberRemoved {
		t.Fatalf("the row of %s is %+v (present %v), want it kept and removed", victim, row, ok)
	}
	if slices.Contains(state.Voters, victim) || len(state.Voters) != 4 {
		t.Fatalf("the voters are %v, want four and not %s", state.Voters, victim)
	}
	// F6: the vote is gone from the Raft configuration, not only from the committed list, and no
	// node keeps a pooled connection to the removed member's address.
	for _, id := range c.Running() {
		if configured, err := c.Node(id).RaftConfigured(victim); err != nil || configured {
			t.Errorf("%s still has %s in its Raft configuration (%v, %v)", id, victim, configured, err)
		}
		c.Await(id+" to drop its connections to "+victim, 30*time.Second, func() bool { return c.Node(id).PooledConnectionsTo(victim) == 0 })
	}
	c.Await("the survivors to hold every pair at factor 2", removeDeadWait, func() bool {
		now := c.Node(c.AwaitLeader(10 * time.Second)).State()
		ready, total := cluster.CopiesReady(now, now.Databases[0])
		return total > 0 && ready == total
	})
	removeCopiesAtFactor(t, c, database, victim, 2, ids)
	replaceInsert(t, c, database, "after-remove")
	removeCopiesAtFactor(t, c, database, victim, 2, []string{"after-remove"})

	again, err := c.Membership(entry).RemoveNode(replaceCtx(t), victim, false)
	if err != nil || !strings.Contains(again.Result, victim+" is already removed") || again.Epoch != first.Epoch {
		t.Fatalf("a second remove-node answered %q at epoch %d, %v; want it already removed at epoch %d", again.Result, again.Epoch, err, first.Epoch)
	}
}

// TestRemovingTheOnlyHolderOfAPairIsRefusedUnlessTheLossIsAccepted: [D8, D2: at factor 1 the dead
// member held the only copy of its pairs; remove-node is refused INVALID_ARGUMENT naming the
// count, the database, the factor, the flag and that nothing was changed, the row stays dead; the
// same statement with accept_loss, entered on a follower so the flag is forwarded, is accepted, the
// row is removed and the line says what was lost]. Red while remove-node answers "is not available
// yet". BREAK: drop the sole-copy check, or ignore the flag.
func TestRemovingTheOnlyHolderOfAPairIsRefusedUnlessTheLossIsAccepted(t *testing.T) {
	const database = "solo"
	c := harness.NewCluster(t, 3, harness.Options{Timings: deadSoon(), WCTimeout: 5 * time.Second})
	replaceSeed(t, c, database, 1, 12)
	leader := c.AwaitLeader(10 * time.Second)
	victim := followerOf(t, c)
	dbID := c.Node(victim).State().Databases[0].ID
	c.Await(victim+" to report the pairs it holds", 30*time.Second, func() bool {
		return slices.ContainsFunc(c.Node(c.AwaitLeader(10*time.Second)).State().SeedBitmaps, func(row cluster.SeedBitmap) bool {
			return row.Node == victim && row.DBID == dbID
		})
	})
	c.Kill(victim)
	before := awaitRowIn(t, c, victim, removeDeadWait, cluster.MemberDead)

	_, err := removeUntilNotCopying(t, c, leader, victim, false)
	requireRefusal(t, err, cluster.CodeInvalidArgument, "remove-node "+victim, "pairs", `database "`+database+`"`, "replication factor 1", "Nothing was changed", "--accept-loss")
	requireRowUnchanged(t, c, before)

	entry := otherRunning(t, c, victim, leader)
	got, err := removeUntilNotCopying(t, c, entry, victim, true)
	if err != nil {
		t.Fatalf("remove-node %s --accept-loss: %v", victim, err)
	}
	if !strings.Contains(got.Result, "It accepted the loss of ") || !strings.Contains(got.Result, "which no active member held") {
		t.Fatalf("the line is %q, want it to say what was lost", got.Result)
	}
	if row, ok := memberOf(c.Node(c.AwaitLeader(10*time.Second)).State(), victim); !ok || row.State != cluster.MemberRemoved {
		t.Fatalf("the row of %s is %+v (present %v), want it removed", victim, row, ok)
	}
}

// TestLeaveStaysRefusedAndNamesRemoveNode: [D12: the leader-side refusal of leave says it is not
// available yet and names the statement that works for a node that is down or dead, with the node
// typed]. Red: the text names join, promote and replace-node only. BREAK: keep the old text.
func TestLeaveStaysRefusedAndNamesRemoveNode(t *testing.T) {
	c := joinCluster(t, 1, 1, nil)
	_, err := c.Membership("n1").Leave(askCtx(t), "n2")
	requireRefusal(t, err, cluster.CodeInvalidArgument, "leave is not available yet", "down or dead", "'remove-node n2'")
}

// TestAMemberThatReturnedBeforeTheVoteIsPutBackByTheSecondCheck: [a down member comes back
// after the first check and before the leader takes its vote (the hook runs before the vote; the
// window after it is TestAJoinThatStartsAfterTheVoteWasTaken...); the statement is refused CONFLICT
// ("it is active"), and the member is a configured, replicated member again and regains its vote,
// instead of an active node the leader no longer replicates to]. Red while remove-node answers "is
// not available yet". BREAK: leave the undo out of the refusal.
func TestAMemberThatReturnedBeforeTheVoteIsPutBackByTheSecondCheck(t *testing.T) {
	c := harness.NewCluster(t, 5, harness.Options{FastDetection: true, Voters: 5, JoinerActivation: true, WCTimeout: 5 * time.Second})
	leader := c.AwaitLeader(10 * time.Second)
	victim := followerOf(t, c)
	c.Kill(victim)
	awaitRowIn(t, c, victim, removeDeadWait, cluster.MemberDown)
	wire.RemoveAfterVoteHook = func(id string) {
		if id != victim {
			return
		}
		c.Restart(victim)
		awaitRowIn(t, c, victim, removeDeadWait, cluster.MemberActive)
	}
	t.Cleanup(func() { wire.RemoveAfterVoteHook = nil })

	_, err := c.Membership(leader).RemoveNode(replaceCtx(t), victim, false)
	requireRefusal(t, err, cluster.CodeConflict, "cannot remove "+victim+": it is active")
	if configured, cerr := c.Node(leader).RaftConfigured(victim); cerr != nil || !configured {
		t.Fatalf("after the refusal %s is not in the leader's Raft configuration (%v, %v)", victim, configured, cerr)
	}
	c.Await(victim+" to vote again", removeDeadWait, func() bool {
		return slices.Contains(c.Node(c.AwaitLeader(10*time.Second)).State().Voters, victim)
	})
}

// TestARemovedMemberRestartedOnItsOldDirectoryIsRefusedAndServesNothing: [F5: the process of a
// member removed while it was dead is started again on its old ring directory; every channel
// refuses it with the removed text, its row stays removed, it is in no configuration, and it takes
// no lease, so it answers no read]. Red while remove-node answers "is not available yet". BREAK:
// admit a removed row on the Raft channel.
func TestARemovedMemberRestartedOnItsOldDirectoryIsRefusedAndServesNothing(t *testing.T) {
	const database = "rs"
	c := harness.NewCluster(t, 5, harness.Options{Timings: deadSoon(), Voters: 5, WCTimeout: 5 * time.Second, CaptureLog: true})
	replaceSeed(t, c, database, 2, 12)
	leader := c.AwaitLeader(10 * time.Second)
	victim := followerOf(t, c)
	c.Kill(victim)
	awaitRowIn(t, c, victim, removeDeadWait, cluster.MemberDead)
	if _, err := removeUntilNotCopying(t, c, otherRunning(t, c, victim, leader), victim, false); err != nil {
		t.Fatalf("remove-node %s: %v", victim, err)
	}
	if err := c.TryRestart(victim); err != nil {
		t.Logf("restarting %s on its old directory: %v", victim, err)
	}
	c.Await("the members to log the removed refusal", 30*time.Second, func() bool {
		return slices.ContainsFunc(c.LogLines(), func(line string) bool { return strings.Contains(line, "was removed from this cluster") })
	})
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if row, ok := memberOf(c.Node(c.AwaitLeader(10*time.Second)).State(), victim); !ok || row.State != cluster.MemberRemoved {
			t.Fatalf("the row of %s is %+v (present %v), want it removed", victim, row, ok)
		}
		if slices.Contains(c.Running(), victim) && c.Node(victim).LeaseValid() {
			t.Fatalf("the removed %s holds a valid lease", victim)
		}
		time.Sleep(250 * time.Millisecond) // sleep-lint:allow the loop watches that a state stays unchanged for a fixed window
	}
	if configured, err := c.Node(c.AwaitLeader(10 * time.Second)).RaftConfigured(victim); err != nil || configured {
		t.Fatalf("the removed %s is in the Raft configuration (%v, %v)", victim, configured, err)
	}
}

// TestARemovedIdJoinsAgainOnAnEmptyDirectory: [D18 and F2: after a removal, the node is started on
// an empty ring directory and 'join <node>@<addr> --key-id <key id>' registers it again under a
// newer incarnation, as the removal's own texts promise; it seeds, becomes active and votes again].
// Red while remove-node answers "is not available yet"; the join half is red on a build that
// answers a removed row with the generic "is a member" line. BREAK: leave runJoin's known-row branch as it is.
func TestARemovedIdJoinsAgainOnAnEmptyDirectory(t *testing.T) {
	const database = "rj"
	c := harness.NewCluster(t, 5, harness.Options{Timings: deadSoon(), Voters: 5, JoinerActivation: true, WCTimeout: 5 * time.Second})
	replaceSeed(t, c, database, 2, 12)
	leader := c.AwaitLeader(10 * time.Second)
	victim := followerOf(t, c)
	c.Kill(victim)
	removed := awaitRowIn(t, c, victim, removeDeadWait, cluster.MemberDead)
	if _, err := removeUntilNotCopying(t, c, otherRunning(t, c, victim, leader), victim, false); err != nil {
		t.Fatalf("remove-node %s: %v", victim, err)
	}
	c.WipeRing(victim)
	c.RestartUnsynced(victim)
	if _, err := c.Membership(leader).Join(replaceCtx(t), victim, c.Addr(victim), c.KeyID(victim), false); err != nil {
		t.Fatalf("join %s after its removal: %v", victim, err)
	}
	c.AwaitActiveWhileSeedingMoves(victim, replaceSeedStall, replaceSeedCeiling)
	row := awaitRowIn(t, c, victim, 30*time.Second, cluster.MemberActive)
	if row.Incarnation <= removed.Incarnation {
		t.Fatalf("the rejoined %s is at incarnation %d, want it above the removed %d", victim, row.Incarnation, removed.Incarnation)
	}
}
