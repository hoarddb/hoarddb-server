package wire

import (
	"bytes"
	"context"
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// bug1294State is a committed state of P, V and X at two copies; P is down when downSince is set.
func bug1294State(epoch, liveSince, downSince int64) cluster.ClusterState {
	state := cluster.MemberActive
	if downSince > 0 {
		state = cluster.MemberDown
	}
	committed := owedState(epoch, 2, []cluster.Member{
		owedRow("P", state, 1, liveSince, downSince),
		owedRow("V", cluster.MemberActive, 1, 1, 0),
		owedRow("X", cluster.MemberActive, 1, 1, 0),
	})
	// P holds a committed SEEDED bit for every slot: what it ordered may be on it alone, so V waits for it.
	committed.SeedBitmaps = []cluster.SeedBitmap{{Node: "P", DBID: int64(u33DB), Bits: bytes.Repeat([]byte{0xff}, barrierSlots/8)}}
	return committed
}

// bug1294StandIn is V, which took the pairs of P over when P was committed down and waits for P, then
// gave them back when P came back: V holds each pair sending to P and still has its clock for P. It
// returns the node, its hold facts record and those slots.
func bug1294StandIn(t *testing.T) (*u33Node, *fakeHoldFactsStore, []uint16) {
	t.Helper()
	before, away, back := bug1294State(1, 1, 0), bug1294State(2, 1, 2), bug1294State(3, 3, 0)
	slots := u33Moved(t, before, away, 2, "P", "V")
	node, store := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
	for _, slot := range slots {
		u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 5})
	}
	owedFeed(node, before, away)
	node.clock.set(u33Bound)
	for _, slot := range slots {
		if target, err := node.h.Target(context.Background(), slot, u33DB, 1); err == nil {
			t.Fatalf("precondition: slot %d took target %s while P, which ordered it, is down", slot, target)
		}
	}
	if waits := store.facts.Waits; len(waits) != 1 || waits[0].Member != "P" {
		t.Fatalf("precondition: the record holds the waits %+v, want one for P", waits)
	}
	owedFeed(node, back)
	for _, slot := range slots {
		if flags := u33Flags(node.pairs, slot); flags&flagSending == 0 {
			t.Fatalf("precondition: P is back and slot %d has flags %05b on V, want sending to P", slot, flags)
		}
		if !node.h.EvidenceOnly(slot, u33DB) {
			t.Fatalf("precondition: V answers for slot %d as a ready copy before P's READY", slot)
		}
	}
	return node, store, slots
}

// TestAWaitEndsWhenTheMemberTakesItsPairsBack (BUG-1294): V waited for P, P came back and owns the
// pairs again, and P's READY ended every hold on V. V kept its clock for P until dead_ms: with no
// further epoch nothing judged it again, and V answered "retired" for every ready copy it shares
// with P. A log cut on P refused for that long. The wait ends with the last READY, not the first.
// [BREAK: Handoff.OnHandoffReady does not call endPairWaitsLocked]
func TestAWaitEndsWhenTheMemberTakesItsPairsBack(t *testing.T) {
	node, store, slots := bug1294StandIn(t)
	held := cluster.Position{Epoch: 1, Seq: 5}

	last := slots[len(slots)-1]
	u33Ready(t, node, "P", 3, held, slots[:len(slots)-1]...)
	if !node.h.EvidenceOnly(last, u33DB) {
		t.Fatal("V answers as a ready copy for a pair P has not sent READY for")
	}
	if len(store.facts.Waits) != 1 {
		t.Fatalf("the record holds the waits %+v while a pair still waits for P, want one", store.facts.Waits)
	}

	u33Ready(t, node, "P", 3, held, last)
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick: %v", err)
	}
	for _, slot := range slots {
		if node.h.EvidenceOnly(slot, u33DB) {
			t.Fatalf("P took slot %d back and sent READY, and V still answers for its copy as evidence only", slot)
		}
	}
	if len(store.facts.Waits) != 0 {
		t.Errorf("the record holds the waits %+v after P's last READY, want none", store.facts.Waits)
	}
}

// TestAWaitIsNotEndedByAHoldThatEndsWithoutReady is the data-safety side (BUG-1294): a further epoch
// ends V's sending holds before P sent READY. Nothing says P's writes reached the pair's owner, so V
// keeps the wait and its record stays evidence only.
// [BREAK: end the wait of every pair whose hold is gone, whatever ended it]
func TestAWaitIsNotEndedByAHoldThatEndsWithoutReady(t *testing.T) {
	node, store, slots := bug1294StandIn(t)
	owedFeed(node, bug1294State(4, 3, 0))
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick: %v", err)
	}
	for _, slot := range slots {
		if flags := u33Flags(node.pairs, slot); flags&flagSending != 0 {
			t.Fatalf("precondition: slot %d still has flags %05b after a further epoch, want its sending hold ended", slot, flags)
		}
		if !node.h.EvidenceOnly(slot, u33DB) {
			t.Errorf("no READY came for slot %d and V answers for it as a ready copy", slot)
		}
	}
	if len(store.facts.Waits) != 1 {
		t.Errorf("the record holds the waits %+v, want the one for P kept", store.facts.Waits)
	}
}

// TestAWaitForADownMemberEndsOnlyWithAnOpenedReadyOfAnotherNode (BUG-1294): V waits for P, which is
// still down, and a further epoch gives the pairs to W. A W that booted at that epoch and holds no
// entry answers V's request with a READY that is not marked opened (answerBootedOwner): it has not
// looked for P's writes yet, and it may still ask V. The wait ends when W has opened every pair, not
// before: a V that answers ready would release W without what only P holds.
// [BREAK: end every wait of the pair at any READY that ends its hold]
func TestAWaitForADownMemberEndsOnlyWithAnOpenedReadyOfAnotherNode(t *testing.T) {
	for _, tc := range []struct {
		name   string
		opened bool
		want   int
	}{
		{name: "W holds no entry for the pair", opened: false, want: 1},
		{name: "W opened the pair", opened: true, want: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before, away, joined := bug1294State(1, 1, 0), bug1294State(2, 1, 2), bug1294State(3, 1, 2)
			joined.Members = append(joined.Members, owedRow("W", cluster.MemberActive, 1, 3, 0))
			var slots []uint16
			toW := u33Moved(t, away, joined, 2, "V", "W")
			for _, slot := range u33Moved(t, before, away, 2, "P", "V") {
				if slices.Contains(toW, slot) {
					slots = append(slots, slot)
				}
			}
			if len(slots) == 0 {
				t.Fatal("precondition: no slot goes from P to V to W")
			}
			node, store := owedFactsNode("V", HoldFacts{CoveredEpoch: 1})
			held := cluster.Position{Epoch: 1, Seq: 5}
			for _, slot := range slots {
				u33SetApplied(node.pairs, slot, u33DB, held)
			}
			owedFeed(node, before, away)
			node.clock.set(u33Bound)
			for _, slot := range slots {
				if target, err := node.h.Target(context.Background(), slot, u33DB, 1); err == nil {
					t.Fatalf("precondition: slot %d took target %s while P is down", slot, target)
				}
			}
			owedFeed(node, joined)
			if waits := store.facts.Waits; len(waits) != 1 || waits[0].Member != "P" {
				t.Fatalf("precondition: the record holds the waits %+v, want one for P", waits)
			}

			positions := make([]cluster.Position, len(slots))
			for index := range positions {
				positions[index] = held
			}
			ready := HandoffReady{ToEpoch: 3, Bitmap: BitmapOfSlots(slots), Positions: positions, Opened: tc.opened}
			if err := node.h.OnHandoffReady("W", u33Env(kindHandoffReady, 3, u33DB), ready); err != nil {
				t.Fatalf("OnHandoffReady: %v", err)
			}
			for _, slot := range slots {
				if flags := u33Flags(node.pairs, slot); flags&flagSending != 0 {
					t.Fatalf("precondition: W's READY left slot %d with flags %05b, want its sending hold ended", slot, flags)
				}
			}
			if len(store.facts.Waits) != tc.want {
				t.Errorf("after W's READY the record holds the waits %+v, want %d", store.facts.Waits, tc.want)
			}
		})
	}
}
