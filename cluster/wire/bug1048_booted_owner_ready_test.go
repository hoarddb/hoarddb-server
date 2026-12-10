package wire

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// bug1048BootedOwner is the new owner B of the move A to B of u33Sending, as a process that booted
// at epoch 2: its handoff saw epoch 2 as its first state, so it fed no barrier for the move and
// holds no entry for the pair (BUG-1048).
func bug1048BootedOwner(t *testing.T, applied cluster.Position) (*u33Node, []uint16) {
	t.Helper()
	first, second := u33State(1, 2, u33Active("A")), u33State(2, 2, u33Active("A", "B"))
	slots := u33Moved(t, first, second, 2, "A", "B")
	node := newU33Node("B")
	for _, slot := range slots {
		u33SetApplied(node.pairs, slot, u33DB, applied)
	}
	node.h.OnEpoch(second)
	return node, slots
}

// TestABootedNewOwnerAnswersTheOldOwnersRepeatedRequestWithReady (BUG-1048): the old owner A restarted
// into epoch 1 and replayed the move to epoch 2, so it holds the pair sending and repeats HANDOFF_REQ
// at every Tick. B booted at epoch 2 and has no entry for the pair, so it dropped every REQ and A
// held the pair for good: a pair A holds as a copy of the new owner waits behind that hold, and the
// catch-up of 1,377 such pairs stood still for 18 minutes on the RU-6 rig. B owns the pair at the
// epoch the REQ names and holds no barrier for it, so its answer is READY at the position it holds,
// which A ends the hold on when it covers what A appended.
func TestABootedNewOwnerAnswersTheOldOwnersRepeatedRequestWithReady(t *testing.T) {
	applied := cluster.Position{Epoch: 1, Seq: 9}
	// A is fed the move after its applied position is set, as a restarted process loads its pairs first.
	first, second := u33State(1, 2, u33Active("A")), u33State(2, 2, u33Active("A", "B"))
	slots := u33Moved(t, first, second, 2, "A", "B")
	oldOwner := newU33Node("A")
	for _, slot := range slots {
		u33SetApplied(oldOwner.pairs, slot, u33DB, applied)
	}
	oldOwner.h.OnEpoch(first)
	oldOwner.h.OnEpoch(second)
	slot := slots[0]
	if flags := u33Flags(oldOwner.pairs, slot); flags&flagSending == 0 {
		t.Fatalf("flags %05b on the old owner after the move, want the sending hold", flags)
	}
	newOwner, _ := bug1048BootedOwner(t, applied)

	if err := oldOwner.h.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	oldOwner.link.mu.Lock()
	requests := append([]u33Req(nil), oldOwner.link.reqs...)
	oldOwner.link.mu.Unlock()
	if len(requests) == 0 {
		t.Fatal("the old owner sent no HANDOFF_REQ for its sending hold")
	}
	for _, request := range requests {
		if err := newOwner.h.OnHandoffReq("A", u33Env(kindHandoffReq, 2, u33DB), request.msg); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, readies := newOwner.link.counts(); readies == 0 {
		t.Fatal("the new owner that booted at the epoch answered no READY to the old owner's HANDOFF_REQ: the old owner's sending hold never ends")
	}
	newOwner.link.mu.Lock()
	answers := append([]u33Rdy(nil), newOwner.link.readies...)
	newOwner.link.mu.Unlock()
	for _, answer := range answers {
		if answer.peer != "A" || answer.msg.ToEpoch != 2 || answer.msg.AppliedPos != applied {
			t.Fatalf("READY to %s for epoch %d at %+v, want to A for epoch 2 at the position B holds, %+v", answer.peer, answer.msg.ToEpoch, answer.msg.AppliedPos, applied)
		}
		if err := oldOwner.h.OnHandoffReady("B", u33Env(kindHandoffReady, 2, u33DB), answer.msg); err != nil {
			t.Fatal(err)
		}
	}
	if flags := u33Flags(oldOwner.pairs, slot); flags&flagSending != 0 {
		t.Fatalf("flags %05b on the old owner after B's READY, want the sending hold ended", flags)
	}

	// The answer opens nothing on B: its restart barrier is still there for the pair's first touch.
	if held, decided := newOwner.h.RestartHold(slot, u33DB, 2, 2); !held || !decided {
		t.Fatalf("RestartHold = held %v decided %v after the READY, want the restart barrier still opened", held, decided)
	}
}

// TestABootedNewOwnerAnswersNoReadyWhereItCannotVouchForTheRequest (BUG-1048, what the answer must
// not do): a REQ for an epoch already passed, one for a pair this node does not own at the epoch it
// names, and one for a pair whose boot replay has not finished get no READY.
func TestABootedNewOwnerAnswersNoReadyWhereItCannotVouchForTheRequest(t *testing.T) {
	applied := cluster.Position{Epoch: 1, Seq: 9}
	cases := []struct {
		name    string
		request func(slot uint16) HandoffReq
		slotOf  func(owned, notOwned []uint16) uint16
		replay  bool
	}{
		{name: "an epoch already passed", request: func(slot uint16) HandoffReq {
			return HandoffReq{FromEpoch: 0, ToEpoch: 1, Bitmap: BitmapOfSlots([]uint16{slot})}
		}, slotOf: func(owned, _ []uint16) uint16 { return owned[0] }},
		{name: "a pair another member owns", request: func(slot uint16) HandoffReq {
			return HandoffReq{FromEpoch: 1, ToEpoch: 2, Bitmap: BitmapOfSlots([]uint16{slot})}
		}, slotOf: func(_, notOwned []uint16) uint16 { return notOwned[0] }},
		{name: "a pair whose boot replay has not finished", request: func(slot uint16) HandoffReq {
			return HandoffReq{FromEpoch: 1, ToEpoch: 2, Bitmap: BitmapOfSlots([]uint16{slot})}
		}, slotOf: func(owned, _ []uint16) uint16 { return owned[0] }, replay: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			first, second := u33State(1, 2, u33Active("A")), u33State(2, 2, u33Active("A", "B"))
			owned := u33Moved(t, first, second, 2, "A", "B")
			table := cluster.BuildTable(second)
			var notOwned []uint16
			for slot := range uint16(barrierSlots) {
				if owner, _ := table.Owner(slot, 2); owner.ID == "A" {
					notOwned = append(notOwned, slot)
				}
			}
			node := newU33Node("B")
			if tc.replay {
				node.h = NewHandoff(HandoffConfig{
					Self: "B", Pairs: node.pairs, Link: node.link, CatchUp: node.catch, Drain: node.drain, Clock: node.clock, Retry: u33Retry,
					Deferred: func(uint16, uint64) bool { return true },
				})
			}
			slot := tc.slotOf(owned, notOwned)
			u33SetApplied(node.pairs, slot, u33DB, applied)
			node.h.OnEpoch(second)
			if err := node.h.OnHandoffReq("A", u33Env(kindHandoffReq, 2, u33DB), tc.request(slot)); err != nil {
				t.Fatal(err)
			}
			if _, _, readies := node.link.counts(); readies != 0 {
				t.Fatalf("%d READY messages answered a HANDOFF_REQ for %s, want none", readies, tc.name)
			}
		})
	}
}

// TestABootedNewOwnersReadyBelowTheOldOwnersTailKeepsItsHold is the data-safety side of the fix
// (BUG-1048 review): a booted new owner vouches for the position it holds, and when that is below
// what the old owner appended, the old owner's sending hold must stay, so a tail only the old owner
// holds is never given up.
func TestABootedNewOwnersReadyBelowTheOldOwnersTailKeepsItsHold(t *testing.T) {
	first, second := u33State(1, 2, u33Active("A")), u33State(2, 2, u33Active("A", "B"))
	slots := u33Moved(t, first, second, 2, "A", "B")
	oldOwner := newU33Node("A")
	for _, s := range slots {
		u33SetApplied(oldOwner.pairs, s, u33DB, cluster.Position{Epoch: 1, Seq: 9})
	}
	oldOwner.h.OnEpoch(first)
	oldOwner.h.OnEpoch(second)
	booted, _ := bug1048BootedOwner(t, cluster.Position{Epoch: 1, Seq: 5})

	if err := oldOwner.h.Tick(context.Background()); err != nil {
		t.Fatalf("the old owner's tick: %v", err)
	}
	oldOwner.link.mu.Lock()
	reqs := append([]u33Req(nil), oldOwner.link.reqs...)
	oldOwner.link.mu.Unlock()
	for _, r := range reqs {
		if err := booted.h.OnHandoffReq("A", u33Env(kindHandoffReq, 2, u33DB), r.msg); err != nil {
			t.Fatalf("the booted owner's answer to a REQ: %v", err)
		}
	}
	booted.link.mu.Lock()
	readies := append([]u33Rdy(nil), booted.link.readies...)
	booted.link.mu.Unlock()
	if len(readies) == 0 {
		t.Fatal("the booted new owner answered no READY; the case below the tail was not reached")
	}
	for _, r := range readies {
		if err := oldOwner.h.OnHandoffReady("B", u33Env(kindHandoffReady, 2, u33DB), r.msg); err != nil {
			t.Fatalf("the old owner's handling of READY at %+v: %v", r.msg.AppliedPos, err)
		}
	}
	if u33Flags(oldOwner.pairs, slots[0])&flagSending == 0 {
		t.Fatalf("a READY at 1:5 ended the old owner's hold over its tail at 1:9: the tail only it holds would be given up")
	}
}
