package wire

import (
	"context"
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestAHungPeerDoesNotStarveThePairsThatNeverNeedIt is review R1 (adopted from the reviewer's
// probe): five members, RF 3, 100 databases, A restart-holds 20 pairs per database, 10 whose copies
// include B and 10 whose copies do not, and B hangs every batch. B's hung calls held every sender
// slot and every worker for the whole budget, so the batches to C, D and E were never sent: 23 of
// the 1000 pairs that never need B opened after one Tick and 58 after four.
// [BREAK: share one sender semaphore between the peers, or make workers wait on B's batch]
func TestAHungPeerDoesNotStarveThePairsThatNeverNeedIt(t *testing.T) {
	members := u33Active("A", "B", "C", "D", "E")
	var dbs []int64
	for i := range 100 {
		dbs = append(dbs, int64(100+i))
	}
	state := u33State(5, 3, members, dbs...)
	table := cluster.BuildTable(state)
	var withB, withoutB []uint16
	for slot := range uint16(barrierSlots) {
		copies := table.Copies(slot, 3)
		if copies[0].ID != "A" {
			continue
		}
		hasB := slices.ContainsFunc(copies, func(m cluster.Member) bool { return m.ID == "B" })
		if hasB && len(withB) < 10 {
			withB = append(withB, slot)
		} else if !hasB && len(withoutB) < 10 {
			withoutB = append(withoutB, slot)
		}
	}
	node := newU33Node("A")
	node.h.OnEpoch(state)
	for _, id := range dbs {
		for _, slot := range slices.Concat(withB, withoutB) {
			if held, decided := node.h.RestartHold(slot, uint64(id), 3, 5); !held || !decided {
				t.Fatalf("RestartHold(%d, %d) = %v %v", slot, id, held, decided)
			}
		}
	}
	for _, id := range []string{"B", "C", "D", "E"} {
		node.link.replies[id] = PositionReply{State: PositionStateReady}
	}
	node.link.batchHang["B"] = true
	node.clock.set(u33Bound)
	total := len(dbs) * len(withoutB)
	for tick := 1; tick <= 4; tick++ {
		_ = node.h.Tick(context.Background())
		openNoB := 0
		for _, id := range dbs {
			openNoB += len(withoutB) - heldIn(node, uint64(id), withoutB)
		}
		t.Logf("after Tick %d: %d of %d pairs that never need B opened; stats %+v", tick, openNoB, total, node.h.BatchStats())
		if tick == 1 && openNoB != total {
			t.Fatalf("after one Tick only %d of %d pairs that never need B opened: B's hung batches starve them", openNoB, total)
		}
	}
}
