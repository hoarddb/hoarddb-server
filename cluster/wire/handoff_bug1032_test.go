package wire

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// notReadyHeldMember is a heldMember whose first owned pair has three records on its copies and
// whose own copy takes no record (seeding), held by a restart.
func notReadyHeldMember(t *testing.T) (*heldMember, uint16) {
	t.Helper()
	member := newHeldMember(t, nil)
	slot := member.owned[0]
	tail := u32Pos(u32Epoch, 3)
	for seq := uint64(1); seq <= tail.Seq; seq++ {
		member.source.ownAppend(slot, u32Pos(u32Epoch, seq), cluster.Position{})
	}
	member.link.replies["B"] = PositionReply{State: PositionStateReady, AppliedPos: tail}
	member.link.replies["C"] = PositionReply{State: PositionStateReady, AppliedPos: tail}
	member.rep.ready.Store(false)
	member.restartHold(t, slot)
	return member, slot
}

// TestAHeldPairWhoseOwnCopyIsNotReadyIsNotCaughtUpAgainEveryTick is BUG-1032 cause 3. The catch-up
// of such a pair fetches the records and applies none (Replicator.applyChunk: not applied),
// returns without marking the pair current, and Handoff.advance used to run it again on every
// Tick until the pair's seed ended: the same fetch, answered the same way, from a source that is
// busy with other pairs. It runs once, then waits for the seed (Ready) and is repeated only
// after handoffNotReadyRecheck, in case the source's log has moved past what the seed started from.
// [BREAK: in Handoff.advance, run the catch-up of a pair whose own copy is not ready on every Tick]
func TestAHeldPairWhoseOwnCopyIsNotReadyIsNotCaughtUpAgainEveryTick(t *testing.T) {
	member, slot := notReadyHeldMember(t)

	for tick := range 5 {
		if err := member.h.Tick(context.Background()); err != nil {
			t.Fatalf("Tick %d: %v", tick+1, err)
		}
	}
	if !member.held(slot) {
		t.Fatal("the pair opened while this node's own copy of it was not ready")
	}
	if asked := member.catchUpRequests(); asked != 1 {
		t.Fatalf("%d CATCHUP_REQ in 5 Ticks for one pair whose own copy takes no record, want 1: the first catch-up, then the wait for the seed", asked)
	}

	member.clock.set(u33Bound + handoffNotReadyRecheck)
	if err := member.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick after the recheck interval: %v", err)
	}
	if asked := member.catchUpRequests(); asked != 2 {
		t.Fatalf("%d CATCHUP_REQ after the recheck interval, want 2: a pair that waits for its seed is looked at again, slowly", asked)
	}

	member.rep.ready.Store(true)
	if err := member.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick after the seed ended: %v", err)
	}
	if member.held(slot) {
		t.Fatal("the pair is still held one Tick after its own copy became ready: the wait for the seed must end with the seed, not with the recheck interval")
	}
	if applied := member.pairs.Snapshot(slot, u32DB).AppliedPos; applied != u32Pos(u32Epoch, 3) {
		t.Fatalf("the pair opened at %s, want the 4:3 its copies hold", applied)
	}
}

// TestAKnownAheadCopyIsAskedAgainAndAnUnchangedCopyIsNot is BUG-1032 cause 5 for a pair that is
// behind. The Tick's batch said B is ahead (4:3) and C is where this node is (4:1). The catch-up
// must re-ask B, the copy it may read from, and not C: asking every candidate again for each of
// the pairs a restart is behind on is what bounded the wave at 64 to 128 pairs a Tick.
// [BREAK: in Node.catchUpSource, ask every candidate again once a known copy is ahead]
func TestAKnownAheadCopyIsAskedAgainAndAnUnchangedCopyIsNot(t *testing.T) {
	node, link, slot := knownSourceNode(t)
	u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 4, Seq: 1})
	link.replies["B"], link.replies["C"] = readyAt(4, 5), readyAt(4, 1)
	source, err := node.catchUpSource(slot, u33DB, PairPositions{"B": readyAt(4, 3), "C": readyAt(4, 1)})
	if err != nil || source != "B" {
		t.Fatalf("the source is %q (%v), want B at the 4:5 it holds now", source, err)
	}
	for _, batch := range link.batchCalls() {
		if batch.peer == "C" {
			t.Fatalf("the catch-up asked C again although the batch had it at this node's own position: %v", link.batchCalls())
		}
	}
}

// TestATickAsksNoCopyTwiceForAPairThatIsBehind counts the position asks of a Tick whose pair is
// behind: B holds three records, C holds none. The Tick's batch asks each peer once; the catch-up
// then asks B again (it is ahead and is the source) and never C.
// [BREAK: in Node.catchUpSource, ask every candidate again once a known copy is ahead]
func TestATickAsksNoCopyTwiceForAPairThatIsBehind(t *testing.T) {
	member, slot := notReadyHeldMember(t)
	member.rep.ready.Store(true)
	member.link.replies["C"] = PositionReply{State: PositionStateReady}

	if err := member.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick: %v", err)
	}
	if member.held(slot) {
		t.Fatal("the pair is still held: the test needs it to open through its catch-up from B")
	}
	asksOfC := 0
	for _, batch := range member.link.batchCalls() {
		if batch.peer == "C" {
			asksOfC++
		}
	}
	if asksOfC != 1 {
		t.Fatalf("C was sent %d position batches in one Tick, want 1: the Tick's own", asksOfC)
	}
}
