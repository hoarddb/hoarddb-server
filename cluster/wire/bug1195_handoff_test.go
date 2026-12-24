package wire

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// resettingCatchUp is a catch-up that meets the horizon every time: the pair is reset and seeded.
type resettingCatchUp struct {
	mu    sync.Mutex
	calls int
}

func (c *resettingCatchUp) CatchUpKnowing(context.Context, uint16, uint64, PairPositions) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	return ErrResetAndSeed
}

func (c *resettingCatchUp) IsCurrent(uint16, uint64) bool { return false }

func (c *resettingCatchUp) callCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls
}

// TestAHandoffWhoseCatchUpResetThePairReportsOnce: a new owner whose catch-up is answered below the
// horizon has reset its pair and waits for the seed. The first answer is reported; until the seed's recheck
// is due the Ticks ask nothing; at each recheck the catch-up runs again, meets the same answer and reports
// nothing more. The barrier stays awaiting, is never fed a finished catch-up, and the pair is not caught up
// (BUG-1195).
// [BREAK: drop the ownNotReady marking] [BREAK: drop resetReported] [BREAK: fall through to CatchUpDone]
func TestAHandoffWhoseCatchUpResetThePairReportsOnce(t *testing.T) {
	first, second := u33State(1, 2, u33Active("A")), u33State(2, 2, u33Active("A", "B"))
	slots := u33Moved(t, first, second, 2, "A", "B")
	slot := slots[0]
	key := pairKey{slot, u33DB}
	ahead := cluster.Position{Epoch: 1, Seq: 10}

	node := newU33Node("B")
	catchUp := &resettingCatchUp{}
	node.h = NewHandoff(HandoffConfig{
		Self: "B", Pairs: node.pairs, Link: node.link, CatchUp: catchUp, Drain: node.drain, Clock: node.clock, Retry: u33Retry,
		Ready: func(uint16, uint64) bool { return false },
	})
	node.link.replies["A"] = PositionReply{State: PositionStateReady, AppliedPos: ahead}
	node.h.OnEpoch(first)
	node.h.OnEpoch(second)
	u33Stopped(t, node, "A", 2, slot)

	var out handoffOut
	advance := func() error { return node.h.advance(context.Background(), key, &out, nil) }

	err := advance()
	if !errors.Is(err, ErrResetAndSeed) {
		t.Fatalf("the first catch-up of the hold answered %v, want it reported as ErrResetAndSeed", err)
	}
	const callsInsideTheWindow = 3
	for call := range callsInsideTheWindow {
		if err := advance(); err != nil {
			t.Fatalf("call %d inside the recheck window failed with %v, want nothing: the pair waits for its seed", call+1, err)
		}
	}
	if got := catchUp.callCount(); got != 1 {
		t.Fatalf("the catch-up ran %d times inside the recheck window, want the one that reported", got)
	}

	const rechecks = 3
	for recheck := range rechecks {
		node.clock.set(node.clock.BootNow() + handoffNotReadyRecheck + 1)
		if err := advance(); err != nil {
			t.Fatalf("recheck %d reported %v again, want the hold to report once", recheck+1, err)
		}
	}
	if got, want := catchUp.callCount(), 1+rechecks; got != want {
		t.Fatalf("the catch-up ran %d times over the first call and %d rechecks, want %d", got, rechecks, want)
	}

	node.h.mu.Lock()
	defer node.h.mu.Unlock()
	held := node.h.pairs[key]
	if held.barrier.Hold != machine.HoldAwaiting || held.caughtUp {
		t.Fatalf("after the resets the pair is %v with caughtUp %v, want awaiting and not caught up", held.barrier.Hold, held.caughtUp)
	}
	if held.barrier.Target != (cluster.Position{}) {
		t.Fatalf("the barrier holds the target %s: a finished catch-up was fed to it after a reset", held.barrier.Target)
	}
}
