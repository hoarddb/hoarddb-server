package harness_test

import (
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// TestALeaderKilledBetweenTheVoteAndTheRowLeavesARepeatThatFinishesTheRemoval: [the leader that took
// the member out of the Raft configuration dies before it commits the removed row. The new leader,
// after its barrier, finds the member out of the configuration and its row still down or dead,
// never removed and never active; the repeat of the statement on it answers with the removed line,
// the row is removed, the voters lack the member exactly once (the old count less one, the margin
// is not subtracted twice), and every document is still held at the factor on the survivors].
// BREAK: subtract the member from the voter margin twice, or skip taking the vote for a state that
// lists the voter.
func TestALeaderKilledBetweenTheVoteAndTheRowLeavesARepeatThatFinishesTheRemoval(t *testing.T) {
	const database = "fk"
	c := harness.NewCluster(t, 5, harness.Options{Timings: deadSoon(), Voters: 5, WCTimeout: 5 * time.Second})
	ids := replaceSeed(t, c, database, 2, 12)
	leader := c.AwaitLeader(10 * time.Second)
	victim := followerOf(t, c)
	c.Kill(victim)
	awaitRowIn(t, c, victim, removeDeadWait, cluster.MemberDead)
	c.Await("the survivors to hold every pair at factor 2", removeDeadWait, func() bool {
		state := c.Node(c.AwaitLeader(10 * time.Second)).State()
		ready, total := cluster.CopiesReady(state, state.Databases[0])
		return total > 0 && ready == total
	})
	votersBefore := len(c.Node(leader).State().Voters)

	// The leader read before the kill may have stepped down since (the leader flaps for an instant
	// after a member is killed), so the statement runs at the leader of now and the hook kills the
	// node that runs it, which is the one that leads when the vote is taken.
	leader = c.AwaitLeader(10 * time.Second)
	var killed sync.WaitGroup
	var once sync.Once
	wire.RemoveVoteTakenHook = func(id string) {
		if id != victim {
			return
		}
		once.Do(func() {
			leader = c.AwaitLeader(10 * time.Second)
			leaderNode := c.Node(leader)
			killed.Add(1)
			go func() {
				defer killed.Done()
				c.Kill(leader)
			}()
			// The row commit must not win the race with the kill: wait until the dying leader has
			// given up leadership, so its commit fails and the statement ends unfinished.
			c.Await("the dying leader to give up leadership", 10*time.Second, func() bool { return !leaderNode.IsLeader() })
		})
	}
	t.Cleanup(func() { wire.RemoveVoteTakenHook = nil })
	// The statement dies with its leader: whatever it answers, the removal is not finished.
	_, _ = c.Membership(leader).RemoveNode(replaceCtx(t), victim, false)
	killed.Wait()
	wire.RemoveVoteTakenHook = nil

	next := c.AwaitLeader(30 * time.Second)
	if next == leader {
		t.Fatalf("the killed leader %s still leads", leader)
	}
	state := c.Node(next).State()
	if row, ok := memberOf(state, victim); !ok || (row.State != cluster.MemberDown && row.State != cluster.MemberDead) {
		t.Fatalf("on the new leader the row of %s is %+v (present %v), want down or dead: never removed and never active", victim, row, ok)
	}
	if configured, err := c.Node(next).RaftConfigured(victim); err != nil || configured {
		t.Fatalf("the new leader still holds %s in its Raft configuration (%v, %v)", victim, configured, err)
	}
	awaitRowIn(t, c, leader, removeDeadWait, cluster.MemberDead)
	c.Await("the survivors to hold every pair at factor 2 again", removeDeadWait, func() bool {
		state := c.Node(c.AwaitLeader(10 * time.Second)).State()
		ready, total := cluster.CopiesReady(state, state.Databases[0])
		return total > 0 && ready == total
	})

	entry := c.AwaitLeader(10 * time.Second)
	outcome, err := removeUntilNotCopying(t, c, entry, victim, false)
	if err != nil {
		t.Fatalf("the repeat of remove-node %s on %s: %v", victim, entry, err)
	}
	if want := "Removed " + victim + " (it was dead; epoch "; !strings.HasPrefix(outcome.Result, want) {
		t.Fatalf("the repeat answered %q, want it to start %q", outcome.Result, want)
	}
	final := c.Node(c.AwaitLeader(10 * time.Second)).State()
	if row, ok := memberOf(final, victim); !ok || row.State != cluster.MemberRemoved {
		t.Fatalf("the row of %s is %+v (present %v), want it removed", victim, row, ok)
	}
	if slices.Contains(final.Voters, victim) || len(final.Voters) != votersBefore-1 {
		t.Fatalf("the voters are %v, want %d of them (the %d before, less %s once)", final.Voters, votersBefore-1, votersBefore, victim)
	}
	removeCopiesAtFactor(t, c, database, victim, 2, ids)
}

// TestARemovedIdJoinsWithANewKeyAndIsRemovedAgain: [a removed id starts again on an empty directory
// with a new key: a join that names the old key id is refused for it and sends the node nothing;
// the join that names the new one registers it under a higher incarnation, and the ledger believes
// the new key and not the old one; a process of the old, unwiped directory is refused by the
// identity ask and never registered (the stale-incarnation text itself is pinned in the wire
// package, because only a clock stepped back makes a fresh directory no newer); and the
// re-joined member, killed and removed once more, is revoked in the ledger again].
// BREAK: leave the removed row's key in place when the id registers again, or revoke a key only the
// first time a row is removed.
func TestARemovedIdJoinsWithANewKeyAndIsRemovedAgain(t *testing.T) {
	const database = "rk"
	c := harness.NewCluster(t, 5, harness.Options{Timings: deadSoon(), Voters: 5, JoinerActivation: true, WCTimeout: 5 * time.Second})
	replaceSeed(t, c, database, 2, 12)
	leader := c.AwaitLeader(10 * time.Second)
	victim := followerOf(t, c)
	oldKeyID := c.KeyID(victim)
	c.Kill(victim)
	removed := awaitRowIn(t, c, victim, removeDeadWait, cluster.MemberDead)
	if _, err := removeUntilNotCopying(t, c, otherRunning(t, c, victim, leader), victim, false); err != nil {
		t.Fatalf("remove-node %s: %v", victim, err)
	}

	// The old directory started again: the same incarnation, so no new life.
	if err := c.TryRestart(victim); err != nil {
		t.Fatalf("restarting %s on its old directory: %v", victim, err)
	}
	if !slices.Contains(c.Running(), victim) {
		t.Fatalf("%s is not running after its restart on the old directory", victim)
	}
	if _, err := c.Membership(leader).Join(replaceCtx(t), victim, c.Addr(victim), oldKeyID, false); err == nil {
		t.Fatalf("a node on the old, unwiped directory of the removed %s was joined", victim)
	}
	if row, ok := memberOf(c.Node(leader).State(), victim); !ok || row.State != cluster.MemberRemoved {
		t.Fatalf("after the join of the old directory the row of %s is %+v (present %v), want it still removed", victim, row, ok)
	}
	c.Kill(victim)

	c.WipeRing(victim)
	c.NewKey(victim)
	c.RestartUnsynced(victim)
	newKeyID := c.KeyID(victim)
	if newKeyID == oldKeyID {
		t.Fatal("the harness gave the node the key it had")
	}
	_, err := joinAtTheLeader(t, c, victim, oldKeyID)
	requireRefusal(t, err, cluster.CodeInvalidArgument, "cannot join "+victim, oldKeyID, newKeyID)
	if _, err := joinAtTheLeader(t, c, victim, newKeyID); err != nil {
		t.Fatalf("join %s with its new key: %v", victim, err)
	}
	c.AwaitActiveWhileSeedingMoves(victim, replaceSeedStall, replaceSeedCeiling)
	row := awaitRowIn(t, c, victim, 30*time.Second, cluster.MemberActive)
	if row.Incarnation <= removed.Incarnation || cluster.KeyID(row.PublicKey) != newKeyID {
		t.Fatalf("the re-joined row is %+v, want an incarnation above %d and the new key %s", row, removed.Incarnation, newKeyID)
	}
	table, err := cluster.ReplayLedger(c.Node(leader).State().TrustLedger(), c.Node(leader).State().AnchorKeyID())
	if err != nil {
		t.Fatalf("the ledger does not replay: %v", err)
	}
	if got, known := table.Member(victim); !known || got.KeyID() != newKeyID {
		t.Fatalf("the ledger believes %v (known %v) for %s, want the new key %s and not the old %s", got.KeyID(), known, victim, newKeyID, oldKeyID)
	}

	// Removed once more: every node closes its connections again.
	c.AwaitConverged(30 * time.Second)
	c.AwaitLeases(30 * time.Second)
	c.Kill(victim)
	awaitRowIn(t, c, victim, removeDeadWait, cluster.MemberDown, cluster.MemberDead)
	if _, err := removeUntilNotCopying(t, c, otherRunning(t, c, victim, leader), victim, false); err != nil {
		t.Fatalf("the second remove-node %s: %v", victim, err)
	}
	for _, id := range c.Running() {
		c.Await(id+" to hold no pooled connection to the removed "+victim+" the second time", 15*time.Second, func() bool {
			return c.Node(id).PooledConnectionsTo(victim) == 0
		})
	}
	again := c.Node(c.AwaitLeader(10 * time.Second)).State()
	if row, ok := memberOf(again, victim); !ok || row.State != cluster.MemberRemoved {
		t.Fatalf("the row of %s is %+v (present %v) after the second removal, want removed", victim, row, ok)
	}
	revoked, err := cluster.ReplayLedger(again.TrustLedger(), again.AnchorKeyID())
	if err != nil {
		t.Fatalf("the ledger does not replay after the second removal: %v", err)
	}
	if got, known := revoked.Member(victim); known {
		t.Fatalf("the ledger still believes %v for %s after the second removal", got.KeyID(), victim)
	}
}

// joinAtTheLeader runs join for victim at the node that leads now, and again while that node's
// refusal says no leader is reachable: the leader steps down for an instant after a member is
// killed, and the refusal itself asks for a retry.
func joinAtTheLeader(t *testing.T, c *harness.Cluster, victim, keyID string) (wire.MembershipOutcome, error) {
	t.Helper()
	var outcome wire.MembershipOutcome
	var err error
	var next time.Time
	c.Await("the join to be answered with something other than no reachable leader", 30*time.Second, func() bool {
		if time.Now().Before(next) {
			return false
		}
		next = time.Now().Add(200 * time.Millisecond)
		outcome, err = c.Membership(c.AwaitLeader(10*time.Second)).Join(replaceCtx(t), victim, c.Addr(victim), keyID, false)
		var refusal *cluster.Error
		return !errors.As(err, &refusal) || !strings.Contains(refusal.Message, "could not reach the Raft leader")
	})
	return outcome, err
}
