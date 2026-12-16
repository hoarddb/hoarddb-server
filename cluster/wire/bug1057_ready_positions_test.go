package wire

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// The tests of BUG-1057 part 2: a HANDOFF_READY at
// cluster version 8 carries one position per pair, so the old owner vouches for each pair at the
// position the new owner holds of that pair. They use the rig of bug1057_ready_epoch_test.go; a rig
// built with newBug1057RigAt(t, 8) runs the new form, newBug1057Rig(t) (a nil ClusterVersion) the old.

// bug1057Wrote is the position the old owner appends the write at in every rig.
var bug1057Wrote = cluster.Position{Epoch: testEpoch, Seq: 1}

// bug1057Write runs one write through the rig's old owner with hook inside its concern wait and
// returns the answer, failing the test when the hook never ran.
func bug1057Write(t *testing.T, rig *bug1057Rig, hook func()) machine.Outcome {
	t.Helper()
	ran := false
	rig.repl.whileWaiting = func() {
		ran = true
		hook()
	}
	answer, err := rig.fx.w.Write(context.Background(), rig.fx.request(rig.slot, "d1"))
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	if !ran {
		t.Fatal("the write never waited for its copy, so nothing was tested")
	}
	if answer.Pos != bug1057Wrote {
		t.Fatalf("the write took position %s, want %s", answer.Pos, bug1057Wrote)
	}
	return answer.Outcome
}

// TestAMoveOfSeveralPairsVouchesForEachPairAtItsOwnPosition: two pairs move in one step. The write
// waits on pair A, which the new owner holds through the write's position (it never acknowledged it
// on the stream). Pair B the new owner holds nothing of, short of the old owner's e:9, so a READY of the least position would not cover A. The one READY
// names both pairs: the old owner ends A's hold and latches it at A's own position, so the write is
// applied_degraded. (B's hold ends too from the 2b commit: its position is the one it opened at.)
//
// [BREAK] Handoff.flush sends the old form at version 8 (the least of the positions, 0:0): A's hold
// stays and the answer is unknown.
func TestAMoveOfSeveralPairsVouchesForEachPairAtItsOwnPosition(t *testing.T) {
	rig := newBug1057RigAt(t, 8)
	other := rig.moved[1]
	var first HandoffReady
	outcome := bug1057Write(t, rig, func() {
		u33SetApplied(rig.fx.pairs, other, testDB, cluster.Position{Epoch: testEpoch, Seq: 9})
		u33SetApplied(rig.newOwner.pairs, rig.slot, testDB, bug1057Wrote)
		first = rig.open(t)
		rig.deliver(t, first)
	})
	if got := SlotsOfBitmap(first.Bitmap); len(got) < 2 {
		t.Fatalf("the first READY names %d slots, want every moved pair: the fixture is wrong", len(got))
	}
	if outcome != machine.OutcomeAppliedDegraded {
		t.Fatalf("the old owner answered %q for the write at %s. The new owner holds it, and its READY of %d pairs carried the position %s and %d per-pair positions; want %q",
			outcome, bug1057Wrote, len(SlotsOfBitmap(first.Bitmap)), first.AppliedPos, len(first.Positions), machine.OutcomeAppliedDegraded)
	}
}

// TestAReadyCarriesPositionsInSlotOrderWhateverOrderThePairsFinished: up to 64 advances finish in
// any order, so the pairs reach the sender's step in descending slot order here, at positions that
// do not follow the slot order either. The decoded READY maps each slot to its own position, and the
// old owner latches each at its own.
//
// [BREAK] flush writes the positions in the order the pairs arrived: each slot gets another pair's.
func TestAReadyCarriesPositionsInSlotOrderWhateverOrderThePairsFinished(t *testing.T) {
	rig := newBug1057RigAt(t, 8)
	newEpoch := uint64(rig.after.Epoch)
	slots := rig.moved[:3]
	want := map[uint16]cluster.Position{
		slots[0]: {Epoch: testEpoch, Seq: 5},
		slots[1]: {Epoch: testEpoch, Seq: 2},
		slots[2]: {Epoch: testEpoch, Seq: 9},
	}
	var out handoffOut
	for index := len(slots) - 1; index >= 0; index-- {
		out.addReady(outKey{peer: "n1", db: testDB, to: newEpoch}, slots[index], want[slots[index]])
	}
	node := rig.newOwner
	if err := node.h.flush(context.Background(), &out); err != nil {
		t.Fatalf("flush: %v", err)
	}
	if _, _, readies := node.link.counts(); readies != 1 {
		t.Fatalf("flush sent %d READY, want 1", readies)
	}
	body, err := EncodeHandoffReady(node.link.readies[0].msg)
	if err != nil {
		t.Fatalf("EncodeHandoffReady: %v", err)
	}
	msg, err := DecodeHandoffReady(body)
	if err != nil {
		t.Fatalf("DecodeHandoffReady: %v", err)
	}
	named := SlotsOfBitmap(msg.Bitmap)
	if len(named) != len(slots) || len(msg.Positions) != len(slots) {
		t.Fatalf("the READY names slots %v with positions %v, want %v each at its own position", named, msg.Positions, slots)
	}
	for index, slot := range named {
		if msg.Positions[index] != want[slot] {
			t.Errorf("slot %d carries %s, want its own %s", slot, msg.Positions[index], want[slot])
		}
	}
	rig.oldOwner.OnEpoch(rig.after)
	rig.deliver(t, msg)
	drain := rig.repl.drain
	for _, slot := range slots {
		own := want[slot]
		if !drain.Covered(slot, testDB, own) || drain.Covered(slot, testDB, cluster.Position{Epoch: own.Epoch, Seq: own.Seq + 1}) {
			t.Errorf("slot %d is not latched exactly at its own %s", slot, own)
		}
	}
}

// TestAReadyAtVersion7IsTodaysForm (guard): below version 8, and with no version at all, the sender
// sends one old-form message per (peer, database, toEpoch) carrying the least of the pairs' current
// positions, even when a pair's READY from its barrier entry and a booted owner's answer go to the
// same peer in one step; and the receiver latches nothing for the two pairs it names.
//
// [BREAK] flush sends the new form below version 8, or without a version; and, from the 2b commit,
// the old-form key keeps `opened` apart and sends two messages.
func TestAReadyAtVersion7IsTodaysForm(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version uint8
	}{{"version 7", 7}, {"no version", 0}} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newBug1057RigAt(t, tc.version)
			node, newEpoch := rig.newOwner, uint64(rig.after.Epoch)
			after := cluster.BuildTable(rig.after)
			var booted uint16
			for slot := range uint16(barrierSlots) {
				if before, _ := cluster.BuildTable(rig.before).Owner(slot, 2); before.ID == "n2" {
					if now, _ := after.Owner(slot, 2); now.ID == "n2" {
						booted = slot
						break
					}
				}
			}
			u33SetApplied(node.pairs, booted, testDB, cluster.Position{Epoch: testEpoch, Seq: 3})
			rig.open(t)
			u33SetApplied(node.pairs, rig.slot, testDB, cluster.Position{Epoch: testEpoch, Seq: 9})
			_, _, sent := node.link.counts()
			req := HandoffReq{FromEpoch: uint64(rig.before.Epoch), ToEpoch: newEpoch, Bitmap: BitmapOfSlots([]uint16{rig.slot, booted})}
			if err := node.h.OnHandoffReq("n1", u33Env(kindHandoffReq, newEpoch, testDB), req); err != nil {
				t.Fatalf("OnHandoffReq: %v", err)
			}
			_, _, readies := node.link.counts()
			if readies != sent+1 {
				t.Fatalf("one REQ of a pair with an entry and a booted pair drew %d READY, want 1", readies-sent)
			}
			msg := node.link.readies[readies-1].msg
			least := cluster.Position{Epoch: testEpoch, Seq: 3}
			if msg.Positions != nil || msg.Opened || msg.AppliedPos != least {
				t.Fatalf("the READY is %+v, want the old form at the least current position %s", msg, least)
			}
			body, err := EncodeHandoffReady(msg)
			if err != nil || len(body) != 8+2+len(msg.Bitmap)+positionSize {
				t.Fatalf("the old form encodes to %d bytes, %v, want %d", len(body), err, 8+2+len(msg.Bitmap)+positionSize)
			}
			rig.oldOwner.OnEpoch(rig.after)
			rig.deliver(t, msg)
			for _, slot := range []uint16{rig.slot, booted} {
				if rig.repl.drain.Covered(slot, testDB, cluster.Position{Epoch: testEpoch, Seq: 1}) {
					t.Errorf("a READY of two pairs in the old form latched slot %d", slot)
				}
			}
		})
	}
}

// TestSendingSideLatchesEachPairOfANewFormReadyAtItsOwnPosition is the receiver half of test 5 at
// version 8: the pair whose own position covers its drainTo ends its hold and is latched there; a
// pair below its drainTo stays held; a pair whose position is of a later epoch ends its hold and is
// latched at nothing.
//
// [BREAK] OnHandoffReady keeps part 1's one-slot rule for the new form: no pair is latched.
func TestSendingSideLatchesEachPairOfANewFormReadyAtItsOwnPosition(t *testing.T) {
	first, second := u33State(1, 2, u33Active("A")), u33State(2, 2, u33Active("A", "B"))
	slots := u33Moved(t, first, second, 2, "A", "B")
	slot, other := slots[0], slots[1]
	cases := []struct {
		name                          string
		slotPos, otherPos             cluster.Position
		slotHeld, otherHeld           bool
		wantSlotLatch, wantOtherLatch cluster.Position
		slotLatched, otherLatched     bool
	}{
		{name: "both cover their drain", slotPos: cluster.Position{Epoch: 1, Seq: 7}, otherPos: cluster.Position{Epoch: 1, Seq: 3},
			wantSlotLatch: cluster.Position{Epoch: 1, Seq: 7}, wantOtherLatch: cluster.Position{Epoch: 1, Seq: 3}, slotLatched: true, otherLatched: true},
		{name: "one is below its drain", slotPos: cluster.Position{Epoch: 1, Seq: 5}, otherPos: cluster.Position{Epoch: 1, Seq: 3}, slotHeld: true,
			wantOtherLatch: cluster.Position{Epoch: 1, Seq: 3}, otherLatched: true},
		{name: "one is of a later epoch", slotPos: cluster.Position{Epoch: 2, Seq: 1}, otherPos: cluster.Position{Epoch: 1, Seq: 3},
			wantOtherLatch: cluster.Position{Epoch: 1, Seq: 3}, otherLatched: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			node := newU33Node("A")
			node.h.OnEpoch(first)
			u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 7})
			u33SetApplied(node.pairs, other, u33DB, cluster.Position{Epoch: 1, Seq: 3})
			node.h.OnEpoch(second)
			msg := HandoffReady{ToEpoch: 2, Bitmap: BitmapOfSlots([]uint16{slot, other}), Positions: []cluster.Position{tc.slotPos, tc.otherPos}}
			if err := node.h.OnHandoffReady("B", u33Env(kindHandoffReady, 2, u33DB), msg); err != nil {
				t.Fatalf("OnHandoffReady: %v", err)
			}
			for _, check := range []struct {
				name    string
				slot    uint16
				held    bool
				latched bool
				at      cluster.Position
			}{{"slot", slot, tc.slotHeld, tc.slotLatched, tc.wantSlotLatch}, {"other", other, tc.otherHeld, tc.otherLatched, tc.wantOtherLatch}} {
				if held := node.pairs.Snapshot(check.slot, u33DB).Flags&flagSending != 0; held != check.held {
					t.Errorf("the %s pair is held: %v, want %v", check.name, held, check.held)
				}
				got, latched := node.drain.noted[pairKey{check.slot, u33DB}]
				if latched != check.latched || (latched && got != check.at) {
					t.Errorf("the %s pair is latched: %v at %s, want %v at %s", check.name, latched, got, check.latched, check.at)
				}
			}
		})
	}
}

// TestAReadyOfALaterEpochVouchesForNothingInTheNewForm (F-2; red until the new form is on the wire, a guard after): the scenario of
// TestAReadyOfALaterEpochDoesNotVouchForTheOldOwnersTail with version 8, so the new form is on the
// wire. The new owner opened the pair at 0:0, never held e:1 and ordered at e+1:1. Whichever position
// the old owner is sent for the pair (0:0 opened, or e+1:1 current), it cannot vouch for e:1, so the
// answer is unknown.
//
// It is a guard on the answer in the new form; it has no [BREAK] of its own. The opened READY at 0:0
// ends the hold first, so dropping the latch's epoch check does not turn it red. That mutation is caught
// by TestABootedOwnersReadyEndsTheHoldOnlyWhenItCoversTheDrain,
// TestSendingSideLatchesEachPairOfANewFormReadyAtItsOwnPosition,
// TestAReadyOfALaterEpochDoesNotVouchForTheOldOwnersTail and
// TestOnlyAReadyOfTheDrainedEpochVouchesForAWriteTheNewOwnerHolds.
func TestAReadyOfALaterEpochVouchesForNothingInTheNewForm(t *testing.T) {
	for _, newOwnerWrote := range []bool{false, true} {
		name := "the new owner has ordered nothing yet"
		if newOwnerWrote {
			name = "the new owner has ordered at the new epoch"
		}
		t.Run(name, func(t *testing.T) {
			rig := newBug1057RigAt(t, 8)
			newEpoch := uint64(rig.after.Epoch)
			outcome := bug1057Write(t, rig, func() {
				first := rig.open(t)
				if first.Positions == nil {
					t.Fatalf("the first READY is %+v, want the new form at version 8", first)
				}
				rig.deliver(t, first)
				if newOwnerWrote {
					u33SetApplied(rig.newOwner.pairs, rig.slot, testDB, cluster.Position{Epoch: newEpoch, Seq: 1})
				}
				if rig.sending() {
					rig.askAgain(t)
				}
			})
			if outcome != machine.OutcomeUnknown {
				t.Fatalf("the old owner answered %q for the write at %s, want %q: the new owner never held it", outcome, bug1057Wrote, machine.OutcomeUnknown)
			}
		})
	}
}

// resend is the old owner's next Tick, which repeats HANDOFF_REQ for every pair it still holds, the
// new owner's answer to it (machine row Q4), and that answer delivered to the old owner. It returns the
// READY, or fails when there is none.
func (rig *bug1057Rig) resend(t *testing.T) HandoffReady {
	t.Helper()
	node, newEpoch := rig.newOwner, uint64(rig.after.Epoch)
	reqs, _, _ := rig.oldLink.counts()
	if err := rig.oldOwner.Tick(context.Background()); err != nil {
		t.Fatalf("the old owner's Tick: %v", err)
	}
	after, _, _ := rig.oldLink.counts()
	if after != reqs+1 {
		t.Fatalf("the old owner's Tick sent %d HANDOFF_REQ, want 1", after-reqs)
	}
	_, _, sent := node.link.counts()
	if err := node.h.OnHandoffReq("n1", u33Env(kindHandoffReq, newEpoch, testDB), rig.oldLink.reqs[after-1].msg); err != nil {
		t.Fatalf("the new owner's OnHandoffReq: %v", err)
	}
	_, _, readies := node.link.counts()
	if readies != sent+1 {
		t.Fatalf("the new owner answered the repeated HANDOFF_REQ with %d READY, want 1", readies-sent)
	}
	again := node.link.readies[readies-1].msg
	rig.deliver(t, again)
	return again
}

// positionOf is the position a new-form READY carries for slot.
func positionOf(t *testing.T, ready HandoffReady, slot uint16) cluster.Position {
	t.Helper()
	for index, named := range SlotsOfBitmap(ready.Bitmap) {
		if named == slot && index < len(ready.Positions) {
			return ready.Positions[index]
		}
	}
	t.Fatalf("the READY names no position for slot %d: %d positions", slot, len(ready.Positions))
	return cluster.Position{}
}

// TestAReadySentAgainAfterTheNewOwnerOrderedVouchesForWhatItOpenedWith (BUG-1057 part 2b): the new
// owner holds the write at e:1 and opens at it, but its first READY is lost. It orders at e+1 and the
// old owner asks again. The READY sent again carries the position the pair opened at, marked opened,
// not the current e+1:1, so the old owner vouches for the write.
//
// [BREAK] Handoff.queue sends the current positions with the flag, or without it: the answer is unknown.
func TestAReadySentAgainAfterTheNewOwnerOrderedVouchesForWhatItOpenedWith(t *testing.T) {
	rig := newBug1057RigAt(t, 8)
	newEpoch := uint64(rig.after.Epoch)
	var again HandoffReady
	outcome := bug1057Write(t, rig, func() {
		u33SetApplied(rig.newOwner.pairs, rig.slot, testDB, bug1057Wrote)
		rig.open(t)
		u33SetApplied(rig.newOwner.pairs, rig.slot, testDB, cluster.Position{Epoch: newEpoch, Seq: 1})
		again = rig.resend(t)
	})
	if !again.Opened {
		t.Fatalf("the READY sent again is not marked opened (positions %d)", len(again.Positions))
	}
	if got := positionOf(t, again, rig.slot); got != bug1057Wrote {
		t.Fatalf("the READY sent again carries %s for the write's pair, want %s, where it opened", got, bug1057Wrote)
	}
	if outcome != machine.OutcomeAppliedDegraded {
		t.Fatalf("the old owner answered %q for the write at %s, want %q", outcome, bug1057Wrote, machine.OutcomeAppliedDegraded)
	}
}

// TestADegradedOpeningEndsTheHoldOnTheFirstReadyAndVouchesForNothing (BUG-1057 part 2b): the new owner
// opened without this node's answer and holds nothing of e:1, so it opens at 0:0. Its first READY, marked
// opened, ends the old owner's hold at once; nothing is latched, and the write is unknown.
//
// [BREAK] machine R1 ignores the opened flag: the hold stays until the new owner orders.
func TestADegradedOpeningEndsTheHoldOnTheFirstReadyAndVouchesForNothing(t *testing.T) {
	rig := newBug1057RigAt(t, 8)
	outcome := bug1057Write(t, rig, func() {
		first := rig.open(t)
		if !first.Opened {
			t.Errorf("the first READY is not marked opened")
		}
		rig.deliver(t, first)
		if rig.sending() {
			t.Errorf("the old owner still holds the pair after the first READY, which opened at 0:0")
		}
	})
	if outcome != machine.OutcomeUnknown {
		t.Fatalf("the old owner answered %q for the write at %s, want %q", outcome, bug1057Wrote, machine.OutcomeUnknown)
	}
}

// TestABootedOwnersReadyEndsTheHoldOnlyWhenItCoversTheDrain (guard, BUG-1057 part 2b): a node that
// booted at the new epoch has no barrier entry, so its position is not an opening. Its READY keeps the
// old owner's hold below DrainTo, and a booted answer at the new epoch ends it but vouches for nothing.
//
// [BREAK] answerBootedOwner marks its READY opened: the below-drain case ends the hold.
func TestABootedOwnersReadyEndsTheHoldOnlyWhenItCoversTheDrain(t *testing.T) {
	for _, tc := range []struct {
		name     string
		applied  func(newEpoch uint64) cluster.Position
		wantHold bool
	}{
		{"below the drain", func(uint64) cluster.Position { return cluster.Position{Epoch: testEpoch, Seq: 0} }, true},
		{"at the new epoch", func(newEpoch uint64) cluster.Position { return cluster.Position{Epoch: newEpoch, Seq: 1} }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newBug1057RigAt(t, 8)
			newEpoch := uint64(rig.after.Epoch)
			outcome := bug1057Write(t, rig, func() {
				fx := rig.fx
				fx.topo.mu.Lock()
				fx.topo.table, fx.topo.committed = cluster.BuildTable(rig.after), newEpoch
				fx.topo.mu.Unlock()
				rig.oldOwner.OnEpoch(rig.after)
				if err := rig.oldOwner.Tick(context.Background()); err != nil {
					t.Errorf("the old owner's Tick: %v", err)
				}
				booted := newU33Node("n2")
				booted.h.cfg.ClusterVersion = func() uint8 { return 8 }
				u33SetApplied(booted.pairs, rig.slot, testDB, tc.applied(newEpoch))
				booted.h.OnEpoch(rig.after)
				reqs, _, _ := rig.oldLink.counts()
				for _, sent := range rig.oldLink.reqs[:reqs] {
					if err := booted.h.OnHandoffReq("n1", u33Env(kindHandoffReq, newEpoch, testDB), sent.msg); err != nil {
						t.Errorf("the booted owner's OnHandoffReq: %v", err)
					}
				}
				_, _, readies := booted.link.counts()
				if readies == 0 {
					t.Errorf("the booted owner answered no READY")
				}
				for _, sent := range booted.link.readies[:readies] {
					if sent.msg.Opened {
						t.Errorf("a booted owner's READY is marked opened")
					}
					rig.deliver(t, sent.msg)
				}
				if rig.sending() != tc.wantHold {
					t.Errorf("the old owner holds the pair: %v, want %v", rig.sending(), tc.wantHold)
				}
			})
			if outcome != machine.OutcomeUnknown {
				t.Fatalf("the old owner answered %q for the write at %s, want %q", outcome, bug1057Wrote, machine.OutcomeUnknown)
			}
		})
	}
}

// TestTheNodeHandsItsClusterVersionToTheHandoff is the wiring half of BUG-1057 part 2: the Handoff of a
// node reads the Raft's committed cluster version, so the new READY form turns on at version 8 in a real
// node and not only in a rig. Without it every test passes and the feature is off in production.
//
// [BREAK] leave HandoffConfig.ClusterVersion unset in Node.wire.
func TestTheNodeHandsItsClusterVersionToTheHandoff(t *testing.T) {
	g := newGateNode(t)
	hook := g.node.handoff.cfg.ClusterVersion
	if hook == nil {
		t.Fatal("the node's Handoff has no ClusterVersion: HANDOFF_READY stays in the old form at every cluster version")
	}
	if got, want := hook(), g.node.raft.ClusterVersion(); got != want {
		t.Fatalf("the Handoff reads cluster version %d, the node's Raft says %d", got, want)
	}
}

// readyPair queues the two READYs of one step for one peer: slot 5 from a barrier entry (opened at
// 1:2, now at 1:9) and slot 6 from a booted owner (now at 1:4).
func readyPair(out *handoffOut) {
	key := outKey{peer: "n1", db: testDB, to: 9}
	out.addOpenedReady(key, 5, cluster.Position{Epoch: 1, Seq: 9}, cluster.Position{Epoch: 1, Seq: 2})
	out.addReady(key, 6, cluster.Position{Epoch: 1, Seq: 4})
}

// TestAFlushReadsTheClusterVersionOnce: a version that changes while one flush runs (a finalize applied
// between two reads) must not split the flush across forms. A pair of a barrier entry sent in the new
// form with its flag off would carry its current position, which is not what it opened at.
//
// [BREAK] flush reads the version again for each message.
func TestAFlushReadsTheClusterVersionOnce(t *testing.T) {
	for _, tc := range []struct {
		name      string
		versions  []uint8
		wantForms []bool // new form per message, in send order
	}{
		{"7 then 8 stays the old form", []uint8{7, 8}, []bool{false}},
		{"8 then 7 stays the new form", []uint8{8, 7}, []bool{true, true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := newU33Node("n2")
			var reads int
			node.h.cfg.ClusterVersion = func() uint8 {
				reads++
				return tc.versions[min(reads-1, len(tc.versions)-1)]
			}
			var out handoffOut
			readyPair(&out)
			if err := node.h.flush(context.Background(), &out); err != nil {
				t.Fatalf("flush: %v", err)
			}
			node.link.mu.Lock()
			defer node.link.mu.Unlock()
			if len(node.link.readies) != len(tc.wantForms) {
				t.Fatalf("flush sent %d READY, want %d", len(node.link.readies), len(tc.wantForms))
			}
			for index, sent := range node.link.readies {
				if newForm := sent.msg.Positions != nil; newForm != tc.wantForms[index] {
					t.Fatalf("message %d is the new form: %v, want %v (%+v)", index, newForm, tc.wantForms[index], sent.msg)
				}
			}
		})
	}
}

// TestFlushSendsTheOpenedAndTheBootedReadyInOneOrder: an opened and a booted READY for one peer go out as
// two messages at version 8. Their order is the same every time, the booted one first, because the old
// owner reads its answer to one before the other.
//
// [BREAK] sortedKeys does not compare `opened`.
func TestFlushSendsTheOpenedAndTheBootedReadyInOneOrder(t *testing.T) {
	node := newU33Node("n2")
	node.h.cfg.ClusterVersion = func() uint8 { return 8 }
	const rounds = 100
	for range rounds {
		var out handoffOut
		readyPair(&out)
		if err := node.h.flush(context.Background(), &out); err != nil {
			t.Fatalf("flush: %v", err)
		}
	}
	node.link.mu.Lock()
	defer node.link.mu.Unlock()
	if len(node.link.readies) != 2*rounds {
		t.Fatalf("flush sent %d READY, want %d", len(node.link.readies), 2*rounds)
	}
	for index, sent := range node.link.readies {
		if wantOpened := index%2 == 1; sent.msg.Opened != wantOpened {
			t.Fatalf("message %d is opened: %v, want %v: the order changed between flushes", index, sent.msg.Opened, wantOpened)
		}
	}
}
