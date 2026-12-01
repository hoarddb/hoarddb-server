package wire

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// TestAnOwnedPairThatTheReconcilerResetsIsMarkedReplayedAgain is BUG-0974. A database is created
// and its owner is touched (a 'use', which lists, acquires every owned pair) before the owner's
// reconcile pass for the new database has run. The other copy reconciles first and reports its
// SEEDED bit, so the owner's pass finds its absent pair held elsewhere and queues a seed: a fresh
// attempt installs the zero pair, clearing replayed and stopProved. PairOwnership kept its
// acquired bit, so the next touch returned without looking at the flags and the rank-1 pair
// refused "its log tail has not been replayed since the restart" for good, with no restart.
func TestAnOwnedPairThatTheReconcilerResetsIsMarkedReplayedAgain(t *testing.T) {
	before := threeNodesNoDatabase(t)
	created := threeNodes(t)
	slot := findSlots(t, created).owner
	withBitOf(t, &created, otherCopyOf(t, created, slot), int(slot))

	kv := openKV(t, t.TempDir())
	t.Cleanup(func() { _ = kv.Close() })
	g := newRig(t, kv, before, testSelf, true)
	g.boot(t)
	own := NewPairOwnership(g.pairs)
	g.rec.cfg.PairReset = own.Forget // as Node.newSeedParts wires it
	own.Acquire(slot, reconDB)       // the listing reaches the owner before its pass
	if flags := g.pairs.Snapshot(slot, reconDB).Flags; flags != flagReplayed|flagStopProved {
		t.Fatalf("precondition: the first touch left flags %05b, want replayed and stopProved", flags)
	}

	g.state = created
	if err := g.rec.OnStateSeq(context.Background(), created); err != nil {
		t.Fatalf("OnStateSeq: %v", err)
	}
	wantOneAction(t, g, slot, machine.SlotQueueSeed, 0)

	own.Acquire(slot, reconDB) // the next touch
	pair := g.pairs.Snapshot(slot, reconDB)
	if pair.Flags&flagReplayed == 0 {
		// The owner's read gate answers with the refusal BUG-0974 reports.
		cause := NewReadGate(ReadGateConfig{}).holdCause(pair, true, true, ReadRequest{Slot: slot, DBID: reconDB})
		t.Fatalf("the owner's pair, reset by the reconciler's fresh attempt and touched again, refuses %q with flags %05b and no restart: PairOwnership kept its acquired bit after the pair state was replaced",
			cause, pair.Flags)
	}
}

// TestAResetOfAPairUnderAMoveBarrierKeepsItHeld is the review finding R1 on BUG-0974's fix: a
// fresh attempt on a pair whose move barrier is open (this node is the new owner and the old one is
// not yet proved stopped) installed the zero Pair, the barrier bits with it, and the next touch,
// told to decide the pair afresh, marked it replayed and stop-proved before the Handoff's next step
// put the barrier back. Had the seed finished in that window the new owner would have ordered
// writes with the old owner unproved. The reset keeps the barrier's bits, so the pair stays held.
func TestAResetOfAPairUnderAMoveBarrierKeepsItHeld(t *testing.T) {
	// The Handoff opens the awaiting hold of a move to this node, as syncBarrierFlags writes it.
	pair := resetUnderBarrier(t, func(p *cluster.Pair) {
		p.Flags = (p.Flags | flagAwaiting) &^ flagStopProved
		p.Peer = "n1"
	})
	if !holdOpen(pair, true, cluster.Position{}) {
		t.Fatalf("the reset dropped the open move barrier and the next touch marked the pair orderable (flags %05b): the new owner could order writes before the old owner is proved stopped",
			pair.Flags)
	}
}

// TestAResetOfAPairItIsHandingOffKeepsItsSendingHold is the sending side of the same rule (second
// review F3): a reset of a pair this node is handing to a new owner keeps flagSending with the
// barrier's peer and drain point, so the old owner orders nothing until the handoff ends.
func TestAResetOfAPairItIsHandingOffKeepsItsSendingHold(t *testing.T) {
	pair := resetUnderBarrier(t, func(p *cluster.Pair) {
		p.Flags = (p.Flags | flagSending) &^ flagStopProved
		p.Peer, p.DrainTo = "n1", 41
	})
	if pair.Flags&flagSending == 0 || pair.Peer != "n1" || pair.DrainTo != 41 || !holdOpen(pair, true, cluster.Position{}) {
		t.Fatalf("after the reset the pair has flags %05b, peer %q, drain to %d: want the sending hold kept with peer n1 and drain point 41",
			pair.Flags, pair.Peer, pair.DrainTo)
	}
}

// resetUnderBarrier is BUG-0974's path with a barrier open on the owner's pair: the pair is
// acquired, open sets the barrier's state, the owner's pass resets the pair through a fresh
// attempt, and the pair is touched again before any Handoff step. It returns the pair then.
func resetUnderBarrier(t *testing.T, open func(*cluster.Pair)) cluster.Pair {
	t.Helper()
	before := threeNodesNoDatabase(t)
	created := threeNodes(t)
	slot := findSlots(t, created).owner
	withBitOf(t, &created, otherCopyOf(t, created, slot), int(slot))

	kv := openKV(t, t.TempDir())
	t.Cleanup(func() { _ = kv.Close() })
	g := newRig(t, kv, before, testSelf, true)
	g.boot(t)
	own := NewPairOwnership(g.pairs)
	g.rec.cfg.PairReset = own.Forget // as Node.newSeedParts wires it
	own.Acquire(slot, reconDB)
	g.pairs.With(slot, reconDB, open)

	g.state = created
	if err := g.rec.OnStateSeq(context.Background(), created); err != nil {
		t.Fatalf("OnStateSeq: %v", err)
	}
	wantOneAction(t, g, slot, machine.SlotQueueSeed, 0)
	own.Acquire(slot, reconDB) // a touch before the Handoff's next step
	return g.pairs.Snapshot(slot, reconDB)
}

// TestAnAcquiredPairWhoseStateIsReplacedIsAcquiredAgain is the unit form of BUG-0974: a site that
// replaces an acquired pair's state with the zero Pair tells PairOwnership (Forget), and the next
// Acquire marks the pair again.
func TestAnAcquiredPairWhoseStateIsReplacedIsAcquiredAgain(t *testing.T) {
	pairs := &cluster.PairSet{}
	own := NewPairOwnership(pairs)
	own.Acquire(7, 3)
	pairs.With(7, 3, func(p *cluster.Pair) { *p = cluster.Pair{} })
	own.Forget(7, 3)
	own.Acquire(7, 3)
	if flags := pairs.Snapshot(7, 3).Flags; flags&flagReplayed == 0 {
		t.Fatalf("flags %05b after the state was replaced and acquired again, want replayed", flags)
	}
}

// TestAnAcquiredPairThatIsDroppedIsAcquiredAgain is BUG-0974's other replacement site: a dropped
// pair comes back as the zero Pair, and the drop hook the node registers forgets the acquisition.
func TestAnAcquiredPairThatIsDroppedIsAcquiredAgain(t *testing.T) {
	pairs := &cluster.PairSet{}
	own := NewPairOwnership(pairs)
	pairs.OnDrop(own.Forget) // as Node.wire registers it, beside the dedupe sweeper's
	own.Acquire(7, 3)
	pairs.Drop(7, 3)
	own.Acquire(7, 3)
	if flags := pairs.Snapshot(7, 3).Flags; flags&flagReplayed == 0 {
		t.Fatalf("flags %05b after the pair was dropped and acquired again, want replayed", flags)
	}
}

// TestAResetBetweenAcquiresMarkAndItsBitDoesNotStick is the review finding R2 on BUG-0974's fix:
// Acquire marked the flags under the pair lock and set its bit after it let the lock go, so a reset
// landing in between (a fresh attempt's install and Forget, or a drop) cleared the flags and the
// bit, and Acquire then set the bit again over flags that were gone: the BUG-0974 state back.
func TestAResetBetweenAcquiresMarkAndItsBitDoesNotStick(t *testing.T) {
	pairs := &cluster.PairSet{}
	own := NewPairOwnership(pairs)
	reset := func() {
		afterAcquireMark.Store(nil) // once: the reset lands in the first Acquire only
		pairs.With(7, 3, func(p *cluster.Pair) { *p = cluster.Pair{} })
		own.Forget(7, 3)
	}
	afterAcquireMark.Store(&reset)
	t.Cleanup(func() { afterAcquireMark.Store(nil) })
	own.Acquire(7, 3)
	own.Acquire(7, 3) // the next touch
	if flags := pairs.Snapshot(7, 3).Flags; flags&flagReplayed == 0 {
		t.Fatalf("flags %05b after a reset landed inside Acquire and the pair was touched again, want replayed: Acquire set its bit over the reset", flags)
	}
}

// ownBitSet reports whether own holds its acquired bit for the pair.
func ownBitSet(own *PairOwnership, slot uint16, db uint64) bool {
	loaded, ok := own.db.Load(db)
	return ok && loaded.(*slotBits)[slot/64].Load()&(uint64(1)<<(slot%64)) != 0
}

// setOwnBit sets own's acquired bit for the pair, as an Acquire that decided it does.
func setOwnBit(own *PairOwnership, slot uint16, db uint64) {
	loaded, _ := own.db.LoadOrStore(db, new(slotBits))
	loaded.(*slotBits)[slot/64].Or(uint64(1) << (slot % 64))
}

// TestABuiltNodeForgetsAnAcquisitionOnAResetAndOnADrop is the review finding R3 on BUG-0974's fix:
// the two lines that wire the replacement sites to PairOwnership.Forget on a real node, the
// reconciler's PairReset and the pair set's drop hook, are each covered here.
func TestABuiltNodeForgetsAnAcquisitionOnAResetAndOnADrop(t *testing.T) {
	node := s0OpenClusterNode(t, t.TempDir(), nil)
	const slot, db = uint16(77), uint64(4242) // a database nothing else touches

	t.Run("reset", func(t *testing.T) {
		reset := node.cl.seeding.Load().recon.cfg.PairReset
		if reset == nil {
			t.Fatal("the node's reconciler has no PairReset: a fresh attempt's reset leaves the acquisition in place (BUG-0974)")
		}
		setOwnBit(node.own, slot, db)
		reset(slot, db)
		if ownBitSet(node.own, slot, db) {
			t.Fatal("the node's PairReset did not forget the pair's acquisition in n.own")
		}
	})
	t.Run("drop", func(t *testing.T) {
		node.pairs.With(slot, db, func(p *cluster.Pair) { p.Flags = flagReplayed | flagStopProved })
		setOwnBit(node.own, slot, db)
		node.pairs.Drop(slot, db)
		if ownBitSet(node.own, slot, db) {
			t.Fatal("a drop through the node's pair set did not forget the pair's acquisition in n.own")
		}
	})
}

// TestARestartHeldAcquireDoesNotSetItsBitOverAReset is the second review's F1 on BUG-0974's fix:
// on a restarted node Acquire set its bit after Hold returned held, outside the pair lock. If the
// barrier closed in between (READY: replayed and stop-proved) and a fresh attempt then reset the
// pair (nothing open to keep, so zero flags) and forgot the bit, the bit was set over zero flags:
// the BUG-0974 refusal for good. Hold here plays that whole sequence before it returns.
func TestARestartHeldAcquireDoesNotSetItsBitOverAReset(t *testing.T) {
	pairs := &cluster.PairSet{}
	var own *PairOwnership
	own = NewRestartedPairOwnership(pairs, PairOwnershipConfig{Restarted: true, Hold: func(slot uint16, db uint64) (bool, bool) {
		pairs.With(slot, db, func(p *cluster.Pair) { p.Flags = flagStopProved | flagReplayed }) // READY
		pairs.With(slot, db, func(p *cluster.Pair) {                                            // a fresh attempt's install and its PairReset
			kept := p.Flags & resetKeptFlags
			*p = cluster.Pair{}
			p.Flags = kept
			own.Forget(slot, db)
		})
		return true, true
	}})
	own.Acquire(9, 5)
	own.cfg.Hold = func(uint16, uint64) (bool, bool) { return false, true } // RestartHold after READY: not held
	own.Acquire(9, 5)
	if flags := pairs.Snapshot(9, 5).Flags; flags&flagReplayed == 0 {
		t.Fatalf("flags %05b after a reset landed between Hold and the bit and the pair was touched again, want replayed: the held branch set its bit over the reset", flags)
	}
}
