package harness_test

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/harness"
	"github.com/hoarddb/hoarddb-server/cluster/wire"
)

// alterRFCluster forms three voters with a database at replication factor 1 and returns the
// leader and one follower.
func alterRFCluster(t *testing.T, opts harness.Options) (c *harness.Cluster, leader, follower string) {
	t.Helper()
	c = harness.NewCluster(t, 3, opts)
	leader = c.AwaitLeader(10 * time.Second)
	if _, err := c.Node(leader).CreateDatabaseRF(proofCtx(t), proofDB, 1); err != nil {
		t.Fatalf("creating the RF 1 database: %v", err)
	}
	c.AwaitConverged(10 * time.Second)
	for _, id := range c.IDs() {
		if id != leader {
			follower = id
			break
		}
	}
	return c, leader, follower
}

func alterRF(t *testing.T, c *harness.Cluster, id string, rf int) (wire.AlterResult, error) {
	t.Helper()
	return c.Node(id).AlterDatabaseRF(proofCtx(t), proofDB, rf)
}

func databaseRF(c *harness.Cluster, id string) int32 {
	for _, row := range c.Node(id).State().Databases {
		if row.Name == proofDB {
			return row.RF
		}
	}
	return 0
}

func copiesAllReady(state cluster.ClusterState) bool {
	for _, row := range state.Databases {
		if row.Name == proofDB {
			ready, total := cluster.CopiesReady(state, row)
			return ready == total
		}
	}
	return false
}

// TestARaiseSentToAFollowerCommitsAndEveryMemberSeesIt: the raise goes to a follower, the relay
// carries it to the leader, and every member's committed row shows the new factor. A repeat is
// answered Changed=false and commits nothing.
// [BREAK: make the proposal do nothing and return nil: the rows never change]
func TestARaiseSentToAFollowerCommitsAndEveryMemberSeesIt(t *testing.T) {
	c, _, follower := alterRFCluster(t, harness.Options{NoDetection: true})
	var result wire.AlterResult
	var err error
	// The pre-check refuses while the bits of the new database are still being reported (about 2 s).
	c.Await("the raise to be accepted", 60*time.Second, func() bool {
		result, err = alterRF(t, c, follower, 2)
		var refusal *cluster.Error
		return err == nil || !errors.As(err, &refusal) || refusal.Code != cluster.CodeUnavailable
	})
	if err != nil {
		t.Fatalf("the raise through a follower was refused: %v", err)
	}
	if result != (wire.AlterResult{Was: 1, RF: 2, Changed: true}) {
		t.Fatalf("result = %+v, want {Was:1 RF:2 Changed:true}", result)
	}
	for _, id := range c.IDs() {
		c.Await(id+" to show replication factor 2", 20*time.Second, func() bool { return databaseRF(c, id) == 2 })
	}
	seq := c.Node(follower).State().StateSeq
	again, err := alterRF(t, c, follower, 2)
	if err != nil || again != (wire.AlterResult{Was: 2, RF: 2}) {
		t.Fatalf("a repeat gave %+v, %v, want {Was:2 RF:2 Changed:false}", again, err)
	}
	if got := c.Node(follower).State().StateSeq; got != seq {
		t.Fatalf("a repeat moved state_seq from %d to %d", seq, got)
	}
}

// TestARaiseWhileAMemberIsDownIsRefusedAndNothingChanges: with a member marked down the raise is
// refused, from the leader and from a follower, and no member's row changes.
func TestARaiseWhileAMemberIsDownIsRefusedAndNothingChanges(t *testing.T) {
	c, leader, follower := alterRFCluster(t, harness.Options{})
	var third string
	for _, id := range c.IDs() {
		if id != leader && id != follower {
			third = id
		}
	}
	// Let the new database's bits commit, so the member being down is the only thing to refuse for.
	c.Await("the bits of the new database", 60*time.Second, func() bool { return copiesAllReady(c.Node(leader).State()) })
	c.Kill(third)
	c.Await(third+" to be marked down", 60*time.Second, func() bool {
		for _, m := range c.Node(leader).State().Members {
			if m.ID == third && m.State == cluster.MemberDown {
				return true
			}
		}
		return false
	})
	for _, id := range []string{leader, follower} {
		_, err := alterRF(t, c, id, 2)
		var refusal *cluster.Error
		if !errors.As(err, &refusal) || refusal.Code != cluster.CodeUnavailable || !strings.Contains(refusal.Message, third+" is down") {
			t.Fatalf("a raise through %s while %s is down got %v, want the member-is-down refusal", id, third, err)
		}
	}
	for _, id := range []string{leader, follower} {
		if got := databaseRF(c, id); got != 1 {
			t.Fatalf("%s shows replication factor %d after refused raises, want 1", id, got)
		}
	}
}

// staleFollowerGate holds one node's FSM at its committed state: while armed for node, that node's
// apply of a member-state change waits. It is how a follower decides on a state older than the
// leader's.
type staleFollowerGate struct {
	node    atomic.Pointer[string]
	release chan struct{}
}

func (g *staleFollowerGate) hold(id string, kind byte) {
	if held := g.node.Load(); held != nil && *held == id && kind == cluster.CommandSetMemberState {
		<-g.release
	}
}

// TestAStaleFollowersRaiseIsRefusedByTheStateMachineAtApply: a follower that has not yet applied a
// member's going down passes its own pre-check and sends the raise, and the leader's state machine
// refuses it at apply time against the state it holds: nothing changes anywhere.
// [BREAK: delete the CheckAlterRF call in applyAlterDatabase: the raise commits with a member down]
func TestAStaleFollowersRaiseIsRefusedByTheStateMachineAtApply(t *testing.T) {
	gate := &staleFollowerGate{release: make(chan struct{})}
	wire.HoldAppliesForTest(gate.hold)
	t.Cleanup(func() { wire.HoldAppliesForTest(nil) })
	released := false
	release := func() {
		if !released {
			released = true
			close(gate.release)
		}
	}
	c, leader, follower := alterRFCluster(t, harness.Options{})
	// Registered after the cluster's own cleanup, so it runs first: a held node cannot close.
	t.Cleanup(release)
	var third string
	for _, id := range c.IDs() {
		if id != leader && id != follower {
			third = id
		}
	}
	// Let the new database's bits commit, so the pre-check has nothing else to refuse for.
	c.Await("the bits of the new database", 60*time.Second, func() bool {
		return copiesAllReady(c.Node(leader).State())
	})
	gate.node.Store(&follower)
	c.Kill(third)
	c.Await(third+" to be marked down on the leader", 60*time.Second, func() bool {
		for _, m := range c.Node(leader).State().Members {
			if m.ID == third && m.State == cluster.MemberDown {
				return true
			}
		}
		return false
	})
	for _, m := range c.Node(follower).State().Members {
		if m.ID == third && m.State == cluster.MemberDown {
			t.Fatalf("the follower already applied %s going down: the gate did not hold it, so this test proves nothing", third)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	_, err := c.Node(follower).AlterDatabaseRF(ctx, proofDB, 2)
	var refusal *cluster.Error
	if !errors.As(err, &refusal) || refusal.Code != cluster.CodeUnavailable || !strings.Contains(refusal.Message, third+" is down") {
		t.Fatalf("a raise from a follower that had not seen %s go down got %v, want the state machine's member-is-down refusal", third, err)
	}
	if got := databaseRF(c, leader); got != 1 {
		t.Fatalf("the leader shows replication factor %d, want 1: the state machine accepted a raise with a member down", got)
	}
	release()
}
