package wire

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// resetRig is a new owner B whose catch-up always meets the horizon, with an own copy that is ready when
// ownReady says so, and a third member C a slot can move to.
type resetRig struct {
	node     *u33Node
	catchUp  *resettingCatchUp
	ownReady *atomic.Bool
	key      pairKey
	slot     uint16
	third    cluster.ClusterState
}

func newResetRig(t *testing.T) *resetRig {
	t.Helper()
	first, second := u33State(1, 2, u33Active("A")), u33State(2, 2, u33Active("A", "B"))
	third := u33State(3, 2, u33Active("A", "B", "C"))
	slot := u33Moved(t, first, second, 2, "A", "B")[0]
	for _, candidate := range u33Moved(t, first, second, 2, "A", "B") {
		if owner, _ := cluster.BuildTable(third).Owner(candidate, 2); owner.ID == "C" {
			slot = candidate
			break
		}
	}
	if owner, _ := cluster.BuildTable(third).Owner(slot, 2); owner.ID == "B" {
		t.Skip("no slot moves from B to C in the third state")
	}
	rig := &resetRig{node: newU33Node("B"), catchUp: &resettingCatchUp{}, ownReady: &atomic.Bool{}, slot: slot, key: pairKey{slot, u33DB}, third: third}
	rig.node.h = NewHandoff(HandoffConfig{
		Self: "B", Pairs: rig.node.pairs, Link: rig.node.link, CatchUp: rig.catchUp, Drain: rig.node.drain, Clock: rig.node.clock, Retry: u33Retry,
		Ready: func(uint16, uint64) bool { return rig.ownReady.Load() },
	})
	rig.node.link.replies["A"] = PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 1, Seq: 10}}
	rig.node.h.OnEpoch(first)
	rig.node.h.OnEpoch(second)
	u33Stopped(t, rig.node, "A", 2, slot)
	return rig
}

func (rig *resetRig) advance() error {
	var out handoffOut
	return rig.node.h.advance(context.Background(), rig.key, &out, nil)
}

func (rig *resetRig) reported() bool {
	rig.node.h.mu.Lock()
	defer rig.node.h.mu.Unlock()
	return rig.node.h.pairs[rig.key].resetReported
}

// TestAResetAfterAFinishedSeedIsReportedAgain: the report is once per seed, not once per hold. A reset is
// reported, the seed ends (the own copy is ready), and the next catch-up meets the horizon again because the
// stand-in cut its log further: that is a new failure and is not swallowed (BUG-1195).
// [BREAK: do not clear resetReported when the own copy is ready]
func TestAResetAfterAFinishedSeedIsReportedAgain(t *testing.T) {
	rig := newResetRig(t)
	if err := rig.advance(); !errors.Is(err, ErrResetAndSeed) {
		t.Fatalf("the first reset answered %v, want ErrResetAndSeed", err)
	}
	rig.node.clock.set(rig.node.clock.BootNow() + handoffNotReadyRecheck + 1)
	if err := rig.advance(); err != nil {
		t.Fatalf("a recheck while the seed runs answered %v, want nothing", err)
	}
	rig.ownReady.Store(true)
	rig.node.clock.set(rig.node.clock.BootNow() + handoffNotReadyRecheck + 1)
	if err := rig.advance(); !errors.Is(err, ErrResetAndSeed) {
		t.Fatalf("a reset after the seed finished answered %v, want it reported as ErrResetAndSeed", err)
	}
}

// TestANewHoldReportsItsResetAgain: a move that opens the pair's hold again clears the report flag, so the
// new hold's first reset is not swallowed.
// [BREAK: drop resetReported from the clear in Handoff.feedEpoch]
func TestANewHoldReportsItsResetAgain(t *testing.T) {
	rig := newResetRig(t)
	if err := rig.advance(); !errors.Is(err, ErrResetAndSeed) {
		t.Fatalf("the first reset answered %v, want ErrResetAndSeed", err)
	}
	if !rig.reported() {
		t.Fatal("the first reset left the pair unreported")
	}
	rig.node.h.OnEpoch(rig.third)
	if rig.reported() {
		t.Fatal("the hold opened again by a move still carries the old report flag")
	}
}

// TestAResetOfAPairThatMovedOnTouchesNothing: the catch-up ran for one hold and answers after the pair was
// freed or opened again; its reset belongs to no hold of the pair now and marks nothing.
// [BREAK: drop the entry and gen guard in Handoff.resetCatchUp]
func TestAResetOfAPairThatMovedOnTouchesNothing(t *testing.T) {
	rig := newResetRig(t)
	rig.node.h.mu.Lock()
	planned := rig.node.h.pairs[rig.key]
	staleGen := planned.gen
	planned.gen++
	rig.node.h.mu.Unlock()
	if err := rig.node.h.resetCatchUp(rig.key, planned, staleGen, ErrResetAndSeed); err != nil {
		t.Fatalf("a reset of an older hold answered %v, want nothing", err)
	}
	if rig.reported() {
		t.Fatal("a reset of an older hold marked the current one as reported")
	}
	rig.node.h.mu.Lock()
	delete(rig.node.h.pairs, rig.key)
	rig.node.h.mu.Unlock()
	if err := rig.node.h.resetCatchUp(rig.key, planned, planned.gen, ErrResetAndSeed); err != nil {
		t.Fatalf("a reset of a freed pair answered %v, want nothing", err)
	}
}
