package wire

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-0987 (and BUG-0763 part 2): a restarted node held every pair at its first use, a pair of a
// database created after the restart included, and a lone member held too, with nobody to prove
// stopped. A create bucket draws a fresh id per attempt, so its reverse-index write lands on a
// fresh pair each time and every attempt met a hold just opened.

// bug0987OldDB and bug0987NewDB are a database that existed before the restart and one created
// after it.
const (
	bug0987OldDB = u33DB
	bug0987NewDB = u33DB + 1
)

// bug0987Restarted is node B of a three-node ring at epoch 1 that restarted: its committed state
// lists bug0987OldDB, the next free id is bug0987NewDB, and the state is loaded (MarkLoaded).
// The two other copies answer at applied. slot is a slot B owns at RF 3.
func bug0987Restarted(t *testing.T, applied cluster.Position) (*u33Node, uint16, cluster.ClusterState) {
	t.Helper()
	state := u33State(1, 3, u33Active("A", "B", "C"), int64(bug0987OldDB))
	state.NextDatabaseID = int64(bug0987NewDB)
	table := cluster.BuildTable(state)
	var slot uint16
	for candidate := range uint16(barrierSlots) {
		if owner, _ := table.Owner(candidate, 3); owner.ID == "B" {
			slot = candidate
			break
		}
	}
	node := newU33Node("B")
	node.h.cfg.Restarted = true
	for _, peer := range []string{"A", "C"} {
		node.link.replies[peer] = PositionReply{State: PositionStateReady, AppliedPos: applied}
	}
	u33SetApplied(node.pairs, slot, bug0987OldDB, applied)
	node.h.OnEpoch(state)
	node.h.MarkLoaded(state.NextDatabaseID)
	return node, slot, state
}

// bug0987Created is state with bug0987NewDB created at the same epoch.
func bug0987Created(state cluster.ClusterState) cluster.ClusterState {
	created := u33State(state.Epoch, 3, state.Members, int64(bug0987OldDB), int64(bug0987NewDB))
	created.StateSeq = state.StateSeq + 1
	created.NextDatabaseID = int64(bug0987NewDB) + 1
	return created
}

// TestRestartHoldSkipsAPairOfADatabaseCreatedAfterBoot: a database whose id is at or above the
// next free id of the state the restarted node had loaded was created after the restart, at an
// epoch the node applied: no former process ordered any of its pairs, so its first touch opens no
// restart hold. A pair of the older database still opens its barrier. [GUARD: skipping the hold
// for every database]
func TestRestartHoldSkipsAPairOfADatabaseCreatedAfterBoot(t *testing.T) {
	node, slot, state := bug0987Restarted(t, cluster.Position{Epoch: 1, Seq: 4})
	node.h.OnEpoch(bug0987Created(state))
	if held, decided := node.h.RestartHold(slot, bug0987NewDB, 3, 1); held || !decided {
		t.Fatalf("a pair of a database created after boot = held %v decided %v, want decided and not held", held, decided)
	}
	if flags := bug0987Flags(node.pairs, slot, bug0987NewDB); flags&flagAwaiting != 0 {
		t.Fatalf("a pair of a database created after boot got flags %05b", flags)
	}
	if held, decided := node.h.RestartHold(slot, bug0987OldDB, 3, 1); !held || !decided {
		t.Fatalf("a pair of the database from before the restart = held %v decided %v, want held", held, decided)
	}
}

// TestRestartHoldKeepsADatabaseItDidNotSeeCreated: a database that first appears in a state whose
// epoch moved from the last one fed (a Raft snapshot install skips the states in between) may have
// had owners this node never saw, so its pairs are restart pairs; so is a database seen before the
// node marked its loaded state. [GUARD: trusting a database across an epoch gap]
func TestRestartHoldKeepsADatabaseItDidNotSeeCreated(t *testing.T) {
	t.Run("across an epoch move", func(t *testing.T) {
		node, slot, state := bug0987Restarted(t, cluster.Position{Epoch: 1, Seq: 4})
		jumped := u33State(3, 3, state.Members, int64(bug0987OldDB), int64(bug0987NewDB))
		jumped.NextDatabaseID = int64(bug0987NewDB) + 1
		node.h.OnEpoch(jumped)
		if held, decided := node.h.RestartHold(slot, bug0987NewDB, 3, 3); !held || !decided {
			t.Fatalf("a database first seen across an epoch move = held %v decided %v, want held", held, decided)
		}
	})
	t.Run("before the loaded state was marked", func(t *testing.T) {
		state := u33State(1, 3, u33Active("A", "B", "C"), int64(bug0987OldDB))
		state.NextDatabaseID = int64(bug0987NewDB)
		node := newU33Node("B")
		node.h.cfg.Restarted = true
		node.h.OnEpoch(state)
		node.h.OnEpoch(bug0987Created(state))
		slot := bug0987OwnedSlot(t, state, "B")
		if held, decided := node.h.RestartHold(slot, bug0987NewDB, 3, 1); !held || !decided {
			t.Fatalf("with no loaded state marked = held %v decided %v, want held", held, decided)
		}
	})
}

// TestARestartHoldOfAnOlderDatabaseStillWaitsForItsStopProof is the guard of the fix: on a node
// with real copies, a pair of a database that existed before the restart keeps its hold until the
// stop bound counted from boot has passed and its copies answered, even when a newer database
// exists. [GUARD: voiding the stop proof]
func TestARestartHoldOfAnOlderDatabaseStillWaitsForItsStopProof(t *testing.T) {
	node, slot, state := bug0987Restarted(t, cluster.Position{Epoch: 1, Seq: 4})
	node.h.OnEpoch(bug0987Created(state))
	if held, _ := node.h.RestartHold(slot, bug0987OldDB, 3, 1); !held {
		t.Fatal("the older database's pair was not held")
	}
	node.clock.set(u33Bound - time.Millisecond)
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if flags := bug0987Flags(node.pairs, slot, bug0987OldDB); flags&flagAwaiting == 0 || flags&flagStopProved != 0 {
		t.Fatalf("flags %05b just before the stop bound, want held and not stop-proved", flags)
	}
	node.link.silent["C"] = true
	node.clock.set(u33Bound)
	if err := node.h.Tick(context.Background()); err == nil {
		t.Fatal("Tick reported no error with a copy silent")
	}
	if flags := bug0987Flags(node.pairs, slot, bug0987OldDB); flags&flagAwaiting == 0 {
		t.Fatalf("flags %05b with a copy silent after the bound, want held", flags)
	}
	delete(node.link.silent, "C")
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if flags := bug0987Flags(node.pairs, slot, bug0987OldDB); flags&flagAwaiting != 0 || flags&flagStopProved == 0 {
		t.Fatalf("flags %05b once the copies answered after the bound, want the hold ended", flags)
	}
}

// TestALoneMemberOpensNoRestartHold: a committed membership of this node alone has no other copy
// and no other owner, so its restart proves nothing and opens no hold. [GUARD: holding a lone
// member]
func TestALoneMemberOpensNoRestartHold(t *testing.T) {
	state := u33State(1, 1, u33Active("B"))
	node := newU33Node("B")
	node.h.cfg.Restarted = true
	node.h.OnEpoch(state)
	if held, decided := node.h.RestartHold(5, u33DB, 1, 1); held || !decided {
		t.Fatalf("RestartHold on a lone member = held %v decided %v, want decided and not held", held, decided)
	}
}

// TestANodeAloneOnlyBecauseItsPeersAreDownStillHolds: lone is the committed membership, not who
// answers. With the two others committed down this node owns every pair, and a pair it may own by
// a move it never saw keeps its hold until the stop bound has passed. [GUARD: taking a node whose
// peers are down for a lone member]
func TestANodeAloneOnlyBecauseItsPeersAreDownStillHolds(t *testing.T) {
	state := u33State(1, 3, []cluster.Member{u33Member("A", cluster.MemberDown), u33Member("B", cluster.MemberActive), u33Member("C", cluster.MemberDown)})
	node := newU33Node("B")
	node.h.cfg.Restarted = true
	node.h.OnEpoch(state)
	slot := bug0987OwnedSlot(t, state, "B")
	if held, decided := node.h.RestartHold(slot, u33DB, 3, 1); !held || !decided {
		t.Fatalf("RestartHold with the peers down = held %v decided %v, want held", held, decided)
	}
	node.clock.set(u33Bound - time.Millisecond)
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if flags := bug0987Flags(node.pairs, slot, u33DB); flags&flagAwaiting == 0 || flags&flagStopProved != 0 {
		t.Fatalf("flags %05b inside the stop bound with the peers down, want held and not stop-proved", flags)
	}
}

// TestTheRestartHoldTextPromisesNoTimeItCannotMeet pins the cause's wording: no fixed number of
// seconds counted from the start (the hold starts at a pair's first use, and a copy that does not
// answer keeps it), and the command that shows the copies.
func TestTheRestartHoldTextPromisesNoTimeItCannotMeet(t *testing.T) {
	for _, banned := range []string{"2.1 s", "few seconds", "from its start"} {
		if strings.Contains(restartHoldCause, banned) {
			t.Fatalf("the restart hold cause says %q: %s", banned, restartHoldCause)
		}
	}
	for _, want := range []string{"proving that its copies have stopped", "first use", "does not answer", "'nodes'"} {
		if !strings.Contains(restartHoldCause, want) {
			t.Fatalf("the restart hold cause lacks %q: %s", want, restartHoldCause)
		}
	}
}

// TestRestartHoldsLogOneOpenAndOneReleaseLine: the restart holds of a wave write one INFO line when
// the first opens and one when the last releases, with the count, whatever the number of pairs.
// No line is per pair, and nothing is counted per bucket.
func TestRestartHoldsLogOneOpenAndOneReleaseLine(t *testing.T) {
	var logged bytes.Buffer
	previous := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&logged, nil)))
	t.Cleanup(func() { slog.SetDefault(previous) })

	node, _, state := bug0987Restarted(t, cluster.Position{})
	table := cluster.BuildTable(state)
	opened := 0
	for slot := range uint16(barrierSlots) {
		if owner, _ := table.Owner(slot, 3); owner.ID != "B" {
			continue
		}
		if held, _ := node.h.RestartHold(slot, bug0987OldDB, 3, 1); held {
			opened++
		}
		if opened == 5 {
			break
		}
	}
	node.clock.set(u33Bound)
	for range 3 {
		if err := node.h.Tick(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	out := logged.String()
	if n := strings.Count(out, "restart holds opened"); n != 1 {
		t.Fatalf("%d open lines for %d holds, want one; log:\n%s", n, opened, out)
	}
	if n := strings.Count(out, "restart holds released"); n != 1 {
		t.Fatalf("%d release lines for %d holds, want one; log:\n%s", n, opened, out)
	}
	if !strings.Contains(out, "pairs=5") || !strings.Contains(out, "level=INFO") {
		t.Fatalf("the release line does not count the 5 pairs at INFO; log:\n%s", out)
	}
}

// bug0987OwnedSlot is a slot id owns at RF 3 in state.
func bug0987OwnedSlot(t *testing.T, state cluster.ClusterState, id string) uint16 {
	t.Helper()
	table := cluster.BuildTable(state)
	for candidate := range uint16(barrierSlots) {
		if owner, _ := table.Owner(candidate, 3); owner.ID == id {
			return candidate
		}
	}
	t.Fatalf("%s owns no slot", id)
	return 0
}

// bug0987Flags is the flags of the pair (slot, db).
func bug0987Flags(pairs *cluster.PairSet, slot uint16, db uint64) uint8 {
	return pairs.Snapshot(slot, db).Flags
}

// TestRestartHoldKeepsADatabaseOfTheFirstStateFed: a database listed in the first state the
// handoff is fed was never seen created, whatever MarkLoaded read before. [GUARD: trusting the
// baseline]
func TestRestartHoldKeepsADatabaseOfTheFirstStateFed(t *testing.T) {
	state := u33State(2, 3, u33Active("A", "B", "C"), int64(bug0987OldDB), int64(bug0987NewDB))
	state.NextDatabaseID = int64(bug0987NewDB) + 1
	node := newU33Node("B")
	node.h.cfg.Restarted = true
	node.h.MarkLoaded(int64(bug0987NewDB))
	node.h.OnEpoch(state)
	if node.h.RestartFree(bug0987NewDB, 2) {
		t.Fatal("a database of the first state fed was taken as created after boot")
	}
	if held, _ := node.h.RestartHold(bug0987OwnedSlot(t, state, "B"), bug0987NewDB, 3, 2); !held {
		t.Fatal("a database of the first state fed opened no restart hold")
	}
}
