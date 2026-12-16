package wire

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestABatchAnswerIsNotUsedForAPairFreedAndOpenedAgainWithManyPairs is review R3's F1 test (adopted
// from the reviewer's probe): 100 pairs, more than the workers, so it does not depend on which pairs
// a worker read before the batch returned. Inside B's batch, B's answer moves ahead to 6:9, every
// entry is freed by READY and re-created at epoch 7 (its gen starts again) and B proves its stop. No
// pair may open on B's epoch-5 batch answer.
// [BREAK: in positionBatch.answer, drop the check that the entry is the one planned]
func TestABatchAnswerIsNotUsedForAPairFreedAndOpenedAgainWithManyPairs(t *testing.T) {
	state := u33State(5, 3, u33Active("A", "B", "C"))
	table := cluster.BuildTable(state)
	var owned []uint16
	for slot := range uint16(barrierSlots) {
		copies := table.Copies(slot, 3)
		if copies[0].ID == "A" && copies[1].ID == "B" && len(owned) < 100 {
			owned = append(owned, slot)
		}
	}
	node := newU33Node("A")
	link := &hookLink{u33Link: node.link, hookPeer: "B", finished: make(chan struct{})}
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
	ahead := cluster.Position{Epoch: 6, Seq: 9}
	down := []cluster.Member{u33Member("A", cluster.MemberDown), u33Member("B", cluster.MemberActive), u33Member("C", cluster.MemberActive)}
	link.hook = func() {
		node.link.mu.Lock()
		node.link.replies["B"] = PositionReply{State: PositionStateReady, AppliedPos: ahead}
		node.link.mu.Unlock()
		node.h.OnEpoch(u33State(6, 3, down))
		if err := node.h.OnHandoffReady("B", u33Env(kindHandoffReady, 6, u33DB), HandoffReady{ToEpoch: 6, Bitmap: BitmapOfSlots(owned), AppliedPos: cluster.Position{Epoch: 5}}); err != nil {
			t.Errorf("READY from B: %v", err)
		}
		node.h.OnEpoch(u33State(7, 3, u33Active("A", "B", "C")))
		if err := node.h.OnHandoffStopped("B", u33Env(kindHandoffStopped, 7, u33DB), HandoffStopped{ToEpoch: 7, Bitmap: BitmapOfSlots(owned)}); err != nil {
			t.Errorf("STOPPED from B: %v", err)
		}
	}
	tickPastHook(t, node, link)
	opened, wrong := 0, 0
	for _, slot := range owned {
		if target, known := node.h.CachedTarget(slot, u33DB); known && target != ahead {
			wrong++
		}
	}
	opened = len(owned) - heldIn(node, u33DB, owned)
	t.Logf("pairs %d: opened %d, targets behind B's %s: %d, single queries %d", len(owned), opened, ahead, wrong, node.link.singleCalls())
	if wrong > 0 {
		t.Errorf("%d pairs took a target behind B's %s from the epoch-5 batch", wrong, ahead)
	}
	if opened > 0 {
		t.Errorf("%d of %d pairs opened; B holds %s and only a fresh query shows it", opened, len(owned), ahead)
	}
}
