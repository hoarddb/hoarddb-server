package wire

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// slowBatchLink answers a batch after perSlot per slot named (a reply whose cost grows with its
// size: transfer on a slow link, or queueing behind other frames), honouring ctx; single queries
// answer at once.
type slowBatchLink struct {
	*u33Link
	perSlot time.Duration
}

func (l *slowBatchLink) QueryPositions(ctx context.Context, peer string, db uint64, slots []uint16) ([]PositionBatchEntry, error) {
	select {
	case <-time.After(time.Duration(len(slots)) * l.perSlot):
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return l.u33Link.QueryPositions(ctx, peer, db, slots)
}

func slowBatchNode(t *testing.T, perSlot time.Duration) (*u33Node, []uint16) {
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
	link := &slowBatchLink{u33Link: node.link, perSlot: perSlot}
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

// TestABatchThatNeverFitsTheTickStillLetsItsPairsOpen is review R2 (adopted from the reviewer's
// probe): one database, every slot A owns restart-held (about 2,700), B and C ready, and a batch
// costs perSlot per slot named, so at 100 us the batch (~270 ms) never fits the 250 ms budget. With
// no fallback the same oversized batch was planned every Tick and every pair stayed held after ten
// Ticks with no single query sent; the base opened all of them on the first Tick.
// [BREAK: on a late batch, hold its pairs instead of asking the single query]
func TestABatchThatNeverFitsTheTickStillLetsItsPairsOpen(t *testing.T) {
	for _, perSlot := range []time.Duration{50 * time.Microsecond, 100 * time.Microsecond} {
		node, owned := slowBatchNode(t, perSlot)
		var trail []int
		for range 10 {
			_ = node.h.Tick(context.Background())
			trail = append(trail, heldIn(node, u33DB, owned))
		}
		t.Logf("perSlot %s, %d pairs, batch ~%s: held after each of 10 Ticks %v, single queries %d",
			perSlot, len(owned), time.Duration(len(owned))*perSlot, trail, node.link.singleCalls())
		if trail[1] != 0 {
			t.Errorf("perSlot %s: %d of %d pairs still held after two Ticks (held after each: %v)", perSlot, trail[1], len(owned), trail)
		}
	}
}
