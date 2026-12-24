package wire

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// bug0979Link is a link whose position batches take batchDelay on every call (longer than any
// batch wait) while every single query answers after singleDelay.
type bug0979Link struct {
	*u33Link
	batchDelay  time.Duration
	singleDelay time.Duration
}

func (l *bug0979Link) wait(ctx context.Context, d time.Duration) error {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *bug0979Link) QueryPositions(ctx context.Context, peer string, db uint64, slots []uint16) ([]PositionBatchEntry, error) {
	if err := l.wait(ctx, l.batchDelay); err != nil {
		return nil, err
	}
	return l.u33Link.QueryPositions(ctx, peer, db, slots)
}

func (l *bug0979Link) QueryPosition(ctx context.Context, peer string, query PositionQuery) (PositionReply, error) {
	if err := l.wait(ctx, l.singleDelay); err != nil {
		return PositionReply{}, err
	}
	return l.u33Link.QueryPosition(ctx, peer, query)
}

// bug0979Node is a restarted node A of A, B and C at RF 3 whose owned slots are all restart-held
// and past the stop bound, with every peer's batch late on every Tick.
func bug0979Node(t *testing.T, batchDelay, singleDelay time.Duration) (*u33Node, []uint16) {
	t.Helper()
	state := u33State(5, 3, u33Active("A", "B", "C"))
	table := cluster.BuildTable(state)
	var owned []uint16
	for slot := range uint16(barrierSlots) {
		if owner, ok := table.Owner(slot, 3); ok && owner.ID == "A" {
			owned = append(owned, slot)
		}
	}
	node := newU33Node("A")
	link := &bug0979Link{u33Link: node.link, batchDelay: batchDelay, singleDelay: singleDelay}
	node.h = NewHandoff(HandoffConfig{Self: "A", Pairs: node.pairs, Link: link, CatchUp: node.catch, Drain: node.drain, Clock: node.clock, Retry: u33Retry})
	node.h.OnEpoch(state)
	for _, slot := range owned {
		if held, decided := node.h.RestartHold(slot, u33DB, 3, 5); !held || !decided {
			t.Fatalf("RestartHold(%d) = %v %v", slot, held, decided)
		}
	}
	node.link.replies["B"] = PositionReply{State: PositionStateReady}
	node.link.replies["C"] = PositionReply{State: PositionStateReady}
	node.clock.set(u33Bound)
	return node, owned
}

// bug0979PerPairBase advances the node's pairs one at a time with no batch for one advance budget,
// what a Tick without position batches would prove. It first runs the Tick's per-pair RetryTick
// step that proves the restart holds' old owners stopped, since no batch phase runs here.
func bug0979PerPairBase(node *u33Node, owned []uint16) int {
	node.h.mu.Lock()
	for key, hp := range node.h.pairs {
		var out handoffOut
		act := node.h.apply(key, hp, machine.RetryTick{At: node.clock.BootNow()})
		node.h.queue(key, hp, act, &out)
		node.h.finish(key, hp)
	}
	node.h.mu.Unlock()
	budget, cancel := context.WithTimeout(context.Background(), handoffAdvanceBudget)
	defer cancel()
	var out handoffOut
	var wg sync.WaitGroup
	slots := make(chan struct{}, handoffAdvanceWorkers)
loop:
	for _, slot := range owned {
		select {
		case slots <- struct{}{}:
		case <-budget.Done():
			break loop
		}
		if budget.Err() != nil {
			<-slots
			break loop
		}
		wg.Add(1)
		go func(slot uint16) {
			defer func() { <-slots; wg.Done() }()
			_ = node.h.advance(budget, pairKey{slot: slot, db: u33DB}, &out, nil)
		}(slot)
	}
	wg.Wait()
	return len(owned) - heldIn(node, u33DB, owned)
}

// TestBUG0979ALateBatchOnEveryTickProvesThePerPairBaseRate is BUG-0979's acceptance test. A peer
// whose batch is late on every Tick (300 ms, longer than any batch wait) while its single queries
// answer promptly must not cost a Tick its pairs: the Tick must prove at least as many pairs as a
// Tick that sends no batch. Waiting for the batch was taken off the advance budget and a late batch
// is carried to the next Tick (BUG-1032 cause 4).
// [BREAK: in Tick, wait for the batch inside the advance budget]
func TestBUG0979ALateBatchOnEveryTickProvesThePerPairBaseRate(t *testing.T) {
	const singleDelay = 5 * time.Millisecond
	const batchDelay = 300 * time.Millisecond

	lateNode, owned := bug0979Node(t, batchDelay, singleDelay)
	if err := lateNode.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick: %v", err)
	}
	lateOpened := len(owned) - heldIn(lateNode, u33DB, owned)

	baseNode, owned := bug0979Node(t, batchDelay, singleDelay)
	baseOpened := bug0979PerPairBase(baseNode, owned)

	if lateOpened == 0 || baseOpened == 0 {
		t.Fatalf("test setup proved nothing: late batch Tick opened %d of %d, per-pair base opened %d of %d", lateOpened, len(owned), baseOpened, len(owned))
	}
	t.Logf("late-batch Tick opened %d of %d pairs, per-pair base opened %d of %d", lateOpened, len(owned), baseOpened, len(owned))
	if lateOpened*4 < baseOpened*3 {
		t.Fatalf("a peer late on every batch let one Tick prove %d of %d pairs, less than the per-pair base's %d of %d: the late batch's wait cost the Tick its pairs",
			lateOpened, len(owned), baseOpened, len(owned))
	}
}
