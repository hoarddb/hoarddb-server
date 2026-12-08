package wire

import (
	"context"
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-0989: a Raft snapshot install feeds the handoff one state for every state it skipped. The
// pairs it chose to open were those whose rank 1 differs between the two ends of the jump, and a
// database absent from the last state fed was skipped. A pair this node owned, lost and got back
// inside the jump (A to B to A), and a pair of a database created inside it, opened no barrier: the
// write path found them orderable and served this node's own copy, which lacks what the copies
// ordered in between.

// bug0989GapDB is a database created inside the skipped states.
const bug0989GapDB = u33DB + 1

// bug0989Jumped is node A of a three-node ring at RF 3, not restarted, fed epoch 1 with u33DB and
// then epoch 4 with u33DB and bug0989GapDB: epochs 2 and 3 (where the skipped states moved slot
// to B and back) and the create of bug0989GapDB were never fed. own is the write path's ownership,
// which marked (slot, u33DB) orderable at epoch 1, as the first write of that epoch does. slot is
// a slot A owns at both ends.
func bug0989Jumped(t *testing.T) (node *u33Node, own *PairOwnership, slot uint16) {
	t.Helper()
	first := u33State(1, 3, u33Active("A", "B", "C"), int64(u33DB))
	slot = bug0987OwnedSlot(t, first, "A")
	node = newU33Node("A")
	for _, peer := range []string{"B", "C"} {
		// B ordered the pair at epoch 3, which A never applied.
		node.link.replies[peer] = PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 3, Seq: 9}}
	}
	committed := uint64(1)
	own = NewRestartedPairOwnership(node.pairs, PairOwnershipConfig{Settled: func() bool { return node.h.Applied(committed) }})
	node.h.OnEpoch(first)
	u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 4})
	own.Acquire(slot, u33DB)
	if flags := bug0987Flags(node.pairs, slot, u33DB); holdOpen(node.pairs.Snapshot(slot, u33DB), true, cluster.Position{}) {
		t.Fatalf("precondition: the pair is not orderable at epoch 1 (flags %05b)", flags)
	}
	committed = 4
	node.h.OnEpoch(u33State(4, 3, u33Active("A", "B", "C"), int64(u33DB), int64(bug0989GapDB)))
	return node, own, slot
}

// TestEpochGapOpensBarriersForUnseenDatabasesAndRoundTripOwners: after the jump both pairs are in
// an awaiting hold that asks every live copy, so the write path orders nothing on them, and their
// target is the position the copies ordered in the gap, not this node's own tail.
func TestEpochGapOpensBarriersForUnseenDatabasesAndRoundTripOwners(t *testing.T) {
	node, own, slot := bug0989Jumped(t)
	cases := []struct {
		name string
		db   uint64
	}{
		{"a pair whose owner went A to B to A", u33DB},
		{"a pair of a database created inside the gap", bug0989GapDB},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			own.Acquire(slot, tc.db) // the write path's first touch after the install
			pair := node.pairs.Snapshot(slot, tc.db)
			target, _ := node.h.CachedTarget(slot, tc.db)
			if !holdOpen(pair, true, target) {
				t.Fatalf("the write path may order and serve the pair right after the install (flags %05b, applied %s, target %s): it would answer from a copy that lacks what B ordered at epoch 3", pair.Flags, pair.AppliedPos, target)
			}
			node.h.mu.Lock()
			hp := node.h.pairs[pairKey{slot, tc.db}]
			everyCopy := hp != nil && hp.everyCopy
			node.h.mu.Unlock()
			if pair.Flags&flagAwaiting == 0 || !everyCopy {
				t.Fatalf("the pair has no awaiting hold that asks every copy (flags %05b, entry %v, every copy %v)", pair.Flags, hp != nil, everyCopy)
			}
			got, err := node.h.Target(context.Background(), slot, tc.db, 1)
			if err != nil {
				t.Fatalf("Target: %v", err)
			}
			if want := (cluster.Position{Epoch: 3, Seq: 9}); got != want {
				t.Fatalf("target %s, want %s, what the copies ordered in the gap", got, want)
			}
		})
	}
}

// TestAnEpochGapHoldEndsOnceTheCopiesAnsweredAndThePairCaughtUp: the gap's hold is an ordinary
// awaiting hold with no predecessor: the stop bound proves the owners in between stopped, and the
// pair opens once it applied through the copies' position. [GUARD: holding forever]
func TestAnEpochGapHoldEndsOnceTheCopiesAnsweredAndThePairCaughtUp(t *testing.T) {
	node, own, slot := bug0989Jumped(t)
	own.Acquire(slot, u33DB)
	node.clock.set(u33Bound)
	u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 3, Seq: 9})
	bug0926TickEveryPair(node)
	pair := node.pairs.Snapshot(slot, u33DB)
	target, _ := node.h.CachedTarget(slot, u33DB)
	if holdOpen(pair, true, target) {
		t.Fatalf("the pair is still held (flags %05b, target %s) after the bound with every copy answered and the pair caught up", pair.Flags, target)
	}
}

// TestASingleStepEpochMoveOpensNoBarrierForAnUnmovedPair: one epoch at a time, only the pairs whose
// rank 1 moved to or from this node open a barrier; a pair this node owns at both ends gets no
// entry and keeps its flags. [GUARD: O(moved pairs) on an ordinary move]
func TestASingleStepEpochMoveOpensNoBarrierForAnUnmovedPair(t *testing.T) {
	first := u33State(1, 3, u33Active("A", "B", "C"), int64(u33DB))
	second := u33State(2, 3, u33Active("A", "B", "C", "D"), int64(u33DB))
	before, after := cluster.BuildTable(first), cluster.BuildTable(second)
	var kept uint16
	found := false
	for candidate := range uint16(barrierSlots) {
		oldOwner, _ := before.Owner(candidate, 3)
		newOwner, _ := after.Owner(candidate, 3)
		if oldOwner.ID == "A" && newOwner.ID == "A" {
			kept, found = candidate, true
			break
		}
	}
	if !found {
		t.Fatal("no slot A owns at both epochs")
	}
	moved := len(u33Moved(t, first, second, 3, "A", "D"))
	node := newU33Node("A")
	own := NewPairOwnership(node.pairs)
	node.h.OnEpoch(first)
	own.Acquire(kept, u33DB)
	flags := bug0987Flags(node.pairs, kept, u33DB)
	node.h.OnEpoch(second)
	if got := bug0987Flags(node.pairs, kept, u33DB); got != flags {
		t.Fatalf("an unmoved pair's flags went from %05b to %05b on a one-step move", flags, got)
	}
	node.h.mu.Lock()
	entries, keptEntry := len(node.h.pairs), node.h.pairs[pairKey{kept, u33DB}] != nil
	node.h.mu.Unlock()
	if keptEntry || entries != moved {
		t.Fatalf("a one-step move left %d entries (the unmoved pair's among them: %v), want the %d pairs that moved from A to D", entries, keptEntry, moved)
	}
}

// TestAnEpochGapOnALoneMemberReleasesItsHolds: a node left alone across the gap (its peers were
// removed while it lagged) holds its pairs for the stop bound, so a removed owner that may still
// be ordering has stopped, and then opens them: there is no copy left to wait for. [GUARD: a lone
// member holding forever, BUG-0987]
func TestAnEpochGapOnALoneMemberReleasesItsHolds(t *testing.T) {
	first := u33State(1, 3, u33Active("A", "B", "C"), int64(u33DB))
	slot := bug0987OwnedSlot(t, first, "A")
	node := newU33Node("A")
	node.h.OnEpoch(first)
	u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 4})
	NewPairOwnership(node.pairs).Acquire(slot, u33DB)
	node.h.OnEpoch(u33State(4, 3, u33Active("A"), int64(u33DB)))
	node.clock.set(u33Bound)
	bug0926TickEveryPair(node)
	pair := node.pairs.Snapshot(slot, u33DB)
	target, _ := node.h.CachedTarget(slot, u33DB)
	if holdOpen(pair, true, target) {
		t.Fatalf("the lone member still holds the pair (flags %05b, target %s) after the bound", pair.Flags, target)
	}
}

// TestAStepOfOneEpochOpensABarrierForADatabaseTheLastStateLacked: a snapshot that covers a create
// database and one epoch move feeds a state whose epoch is only one past the last fed, so no epoch
// gap shows; the database's absence from the last state is the only sign that its first states were
// skipped. This node owns the pair at both ends, so no owner moved, yet the copies hold writes this
// node never applied: the pair needs the every-copy barrier. [GUARD: BUG-0989 unseen-database term]
func TestAStepOfOneEpochOpensABarrierForADatabaseTheLastStateLacked(t *testing.T) {
	first := u33State(1, 3, u33Active("A", "B", "C"), int64(u33DB))
	slot := bug0987OwnedSlot(t, first, "A")
	node := newU33Node("A")
	node.h.OnEpoch(first)
	node.h.OnEpoch(u33State(2, 3, u33Active("A", "B", "C"), int64(u33DB), int64(bug0989GapDB)))
	node.h.mu.Lock()
	hp := node.h.pairs[pairKey{slot, bug0989GapDB}]
	opened := hp != nil && hp.everyCopy
	node.h.mu.Unlock()
	pair := node.pairs.Snapshot(slot, bug0989GapDB)
	if !opened || pair.Flags&flagAwaiting == 0 {
		t.Fatalf("a database absent from the previous state, one epoch step on, got no every-copy awaiting hold (entry %v, every copy %v, flags %05b)", hp != nil, opened, pair.Flags)
	}
	if kept := node.pairs.Snapshot(slot, u33DB); kept.Flags&flagAwaiting != 0 {
		t.Fatalf("the database the previous state listed got a hold on a one-step move (flags %05b)", kept.Flags)
	}
}

// bug0989CopySetChange is a two-member copy set that differs between the ends of a jump: epoch 1
// has A, B, C, epoch 4 adds D, all active, at RF 2. slot is a slot A owns at both ends whose other
// copy is oldOnly at epoch 1 and newOnly at epoch 4.
func bug0989CopySetChange(t *testing.T) (first, last cluster.ClusterState, slot uint16, oldOnly, newOnly string) {
	t.Helper()
	first = u33State(1, 2, u33Active("A", "B", "C"), int64(u33DB))
	last = u33State(4, 2, u33Active("A", "B", "C", "D"), int64(u33DB))
	before, after := cluster.BuildTable(first), cluster.BuildTable(last)
	other := func(copies []cluster.Member) string {
		for _, member := range copies {
			if member.ID != "A" {
				return member.ID
			}
		}
		return ""
	}
	for candidate := range uint16(barrierSlots) {
		oldOwner, _ := before.Owner(candidate, 2)
		newOwner, _ := after.Owner(candidate, 2)
		if oldOwner.ID != "A" || newOwner.ID != "A" {
			continue
		}
		oldOther, newOther := other(before.Copies(candidate, 2)), other(after.Copies(candidate, 2))
		if oldOther != "" && newOther != "" && oldOther != newOther {
			return first, last, candidate, oldOther, newOther
		}
	}
	t.Fatal("no slot A owns at both ends whose second copy differs")
	return first, last, 0, "", ""
}

// TestAnEpochGapAsksTheCopiesOfBothEndsOfTheJump: a copy that is in the old end's set but not the
// new one's may hold writes the new owner must catch up from, and a copy new at the far end holds
// what was ordered since it joined. The hold's target waits for both, so a silent old-end copy
// keeps the pair held. [GUARD: BUG-0989 union of the two copy sets]
func TestAnEpochGapAsksTheCopiesOfBothEndsOfTheJump(t *testing.T) {
	first, last, slot, oldOnly, newOnly := bug0989CopySetChange(t)
	run := func(silent string) (*u33Node, error) {
		node := newU33Node("A")
		for _, peer := range []string{oldOnly, newOnly} {
			node.link.replies[peer] = PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 3, Seq: 9}}
		}
		node.link.silent[silent] = true
		node.h.OnEpoch(first)
		node.h.OnEpoch(last)
		_, err := node.h.Target(context.Background(), slot, u33DB, 1)
		return node, err
	}
	node, _ := run("")
	node.h.mu.Lock()
	hp := node.h.pairs[pairKey{slot, u33DB}]
	var asked []string
	if hp != nil {
		asked = append(append(asked, hp.oldCopies...), hp.oldDown...)
	}
	node.h.mu.Unlock()
	for _, want := range []string{oldOnly, newOnly} {
		if !slices.Contains(asked, want) {
			t.Fatalf("the hold's copies are %v, missing %s (old-end only: %s, new-end only: %s)", asked, want, oldOnly, newOnly)
		}
	}
	for _, silent := range []string{oldOnly, newOnly} {
		if _, err := run(silent); err == nil {
			t.Fatalf("the target resolved while %s, a copy at one end of the jump, never answered", silent)
		}
	}
}
