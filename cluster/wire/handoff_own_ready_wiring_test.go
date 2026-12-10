package wire

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// seedingPairOnARealNode opens a one-voter cluster node, waits for the first reconcile pass to
// write the record of slot 0 of a new database, and puts that pair back to seeding. The Handoff
// it returns is the one Node.wire built, which is the point: a test that builds its own
// Handoff with a fake Ready cannot see a Ready that Node never sets (BUG-1060).
func seedingPairOnARealNode(t *testing.T) (node *Node, slot uint16, db uint64) {
	t.Helper()
	node = bug0754OpenNode(t, false)
	db = s0Schema(t, node)
	deadline := time.Now().Add(10 * time.Second)
	for node.SlotRecordState(slot, db) != machine.SlotReady {
		if time.Now().After(deadline) {
			t.Fatalf("pair (%d, %d) is %v after 10s, want ready before the reseed", slot, db, node.SlotRecordState(slot, db))
		}
		time.Sleep(20 * time.Millisecond)
	}
	if err := node.ReseedPair(slot, db); err != nil {
		t.Fatalf("ReseedPair: %v", err)
	}
	if got := node.SlotRecordState(slot, db); got != machine.SlotSeeding {
		t.Fatalf("pair (%d, %d) is %v after ReseedPair, want seeding", slot, db, got)
	}
	return node, slot, db
}

// TestANodesHandoffDoesNotCountItsOwnSeedingRecordAsAReadyAnswer: the Handoff a real Node builds
// answers its own position query "not ready" for a pair whose record is seeding, so Target counts
// the copy as accounted for and not as an answer. Before BUG-1060 Node left HandoffConfig.Ready
// nil, and the seeding record answered as a ready copy at whatever it held (0:0), which could
// stand in for a copy that held a write a client had been told was applied.
// [BREAK: leave HandoffConfig.Ready unset in Node.wire]
func TestANodesHandoffDoesNotCountItsOwnSeedingRecordAsAReadyAnswer(t *testing.T) {
	node, slot, db := seedingPairOnARealNode(t)

	if node.handoff.cfg.Ready == nil {
		t.Fatal("the Handoff of a clustered node has no Ready: its own seeding record answers its own position query as a ready copy")
	}
	position, counts, err := node.handoff.positionOf(context.Background(), nil, nil, 0, "s0", slot, db)
	if !errors.Is(err, errCopyNotReady) {
		t.Fatalf("positionOf(self) of a seeding pair = %s counts=%v err=%v, want errCopyNotReady", position, counts, err)
	}
}

// TestAHeldPairWhoseOwnRecordIsSeedingOnARealNodeNamesItsOwnCopy: a restarted member whose
// record of one held pair is seeding, with the readiness the real Node wires, says in the hold's
// log line that the pair waits for its own copy. The member is the heldMember of BUG-1048's test
// with the Handoff's Ready taken from the real node's Handoff for a pair that is really seeding
// there. [BREAK: leave HandoffConfig.Ready unset in Node.wire]
func TestAHeldPairWhoseOwnRecordIsSeedingOnARealNodeNamesItsOwnCopy(t *testing.T) {
	node, realSlot, realDB := seedingPairOnARealNode(t)
	member := newHeldMemberReady(t, nil, func(*heldMember) func(uint16, uint64) bool {
		wired := node.handoff.cfg.Ready
		if wired == nil {
			return nil // what Node does before BUG-1060
		}
		return func(uint16, uint64) bool { return wired(realSlot, realDB) }
	})
	slot := member.owned[0]
	tail := u32Pos(u32Epoch, 3)
	for seq := uint64(1); seq <= tail.Seq; seq++ {
		member.source.ownAppend(slot, u32Pos(u32Epoch, seq), cluster.Position{})
	}
	member.link.replies["B"] = PositionReply{State: PositionStateReady, AppliedPos: tail}
	member.link.replies["C"] = PositionReply{State: PositionStateReady, AppliedPos: tail}
	member.rep.ready.Store(false)
	member.restartHold(t, slot)

	for tick := range 3 {
		if err := member.h.Tick(context.Background()); err != nil {
			t.Fatalf("Tick %d: %v", tick+1, err)
		}
	}
	if !member.held(slot) {
		t.Fatal("the pair opened while this node's own record of it was seeding")
	}
	member.h.mu.Lock()
	reason := heldReason(member.h.pairs[pairKey{slot, u32DB}])
	member.h.mu.Unlock()
	if !strings.Contains(reason, "own copy of the pair is not ready yet") {
		t.Fatalf("the hold's log line says the pair waits for %q, want it to name this node's own copy, which is seeding", reason)
	}
}

// u1060Node is a u33Node whose Handoff has an own-copy Ready that says false for every pair, as
// the Ready a real Node wires does for a seeding or retired record.
func u1060Node(id string) *u33Node {
	node := newU33Node(id)
	node.h = NewHandoff(HandoffConfig{
		Self: id, Pairs: node.pairs, Link: node.link, CatchUp: node.catch, Drain: node.drain, Clock: node.clock, Retry: u33Retry,
		Ready: func(uint16, uint64) bool { return false },
	})
	return node
}

// TestAnOwnSeedingCopyDoesNotMakeUpAQuorum: RF 3, the first copy A is down, so the old copies
// are this node B and C, and the quorum needs both. C answers ready and ahead; B's own copy is
// seeding. With the copy counted as ready at 0:0 the two "answers" would form a quorum and the
// pair would open (here on C's position, below nothing, but on {B at 0:0, a lagging C} in
// general); the right outcome is the shortfall hold, naming no target, until B's seed ends.
// [BREAK: ignore Ready in Handoff.positionOf, or leave it unset in Node.wire]
func TestAnOwnSeedingCopyDoesNotMakeUpAQuorum(t *testing.T) {
	slot, states := u5717Slot(t)
	node := u1060Node("B")
	node.h.OnEpoch(states[0])
	node.clock.set(0)
	node.h.OnEpoch(states[1])
	node.link.replies["C"] = PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 1, Seq: 9}}
	node.clock.set(u33Bound)

	if err := node.h.Tick(context.Background()); err == nil {
		t.Fatal("Tick reported no hold: a seeding own copy and one ready peer made up the two answers the quorum needs")
	}
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting == 0 {
		t.Fatalf("the pair opened on a seeding own copy and one peer: flags %05b", flags)
	}
	if target, known := node.h.CachedTarget(slot, u33DB); known {
		t.Fatalf("a target %s was published from one ready answer of the two needed", target)
	}
}

// TestAnOwnRetiredCopysPositionIsNotInTheTargetAndThePairStillOpens: a two-step failover leaves
// this node C the only live copy, with its own record retired at a high position P. The record
// is no ready answer and no evidence: the target is the zero position, not P, and the pair opens
// degraded as a lone survivor does, because the own copy is accounted for.
// [BREAK: ignore Ready in Handoff.positionOf, or leave it unset in Node.wire]
func TestAnOwnRetiredCopysPositionIsNotInTheTargetAndThePairStillOpens(t *testing.T) {
	slot, states := u5717Slot(t)
	high := cluster.Position{Epoch: 1, Seq: 50}
	node := u1060Node("C")
	u33SetApplied(node.pairs, slot, u33DB, high)
	node.h.OnEpoch(states[0])
	node.clock.set(0)
	node.h.OnEpoch(states[1])
	node.h.OnEpoch(states[2])
	node.clock.set(u33Bound)

	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick: %v, want the lone survivor's pair to open", err)
	}
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting != 0 {
		t.Fatalf("the pair is still held: flags %05b", flags)
	}
	target, known := node.h.CachedTarget(slot, u33DB)
	if !known || target != (cluster.Position{}) {
		t.Fatalf("cached target %s known=%v, want the zero position: a not-ready own record is no evidence", target, known)
	}
}
