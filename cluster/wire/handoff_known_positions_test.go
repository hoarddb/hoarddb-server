package wire

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// positionAsks is how many position batches the peers were sent, and how many of them were allowed
// longer than a Tick's own batch call (handoffLateBatchMax): those are the catch-up source's rounds,
// sent by the node's positionCoalescer with linkCallTimeout.
func (l *loadedPeerLink) positionAsks() (all, outsideATick int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, allowed := range l.allowed {
		// A Tick's batch call is bounded by handoffLateBatchMax; the catch-up's own ask by linkCallTimeout, which is longer.
		if allowed > handoffLateBatchMax {
			outsideATick++
		}
	}
	return len(l.allowed), outsideATick
}

// TestARestartedMembersPairsAreReleasedOnTheBatchThatProvedThem is BUG-1049. A restarted member
// holds every pair it owns in a database, about 2,700, and its peers need 150 ms to answer a
// position batch. The Tick's batch brought every copy's position of every pair, the target was
// read from it, and then each pair's catch-up asked the same copies for the same positions again,
// 64 pairs at a time, each ask waiting for a round trip: on a host short of CPU a Tick released 64
// to 128 pairs whatever its batch did. The pairs must be released by the batch that proved them:
// two Ticks here (the first batch is late at the 100 ms wait and runs on, the second Tick takes its
// answer), two batches in all, and no position asked besides.
// [BREAK: in Handoff.advance, hand the catch-up no known positions]
func TestARestartedMembersPairsAreReleasedOnTheBatchThatProvedThem(t *testing.T) {
	var link *loadedPeerLink
	member := newHeldMember(t, func(inner *u33Link) heldMemberLink {
		link = &loadedPeerLink{u33Link: inner, batchNeeds: 150 * time.Millisecond}
		return link
	})
	member.link.replies["B"] = PositionReply{State: PositionStateReady}
	member.link.replies["C"] = PositionReply{State: PositionStateReady}
	member.restartHold(t, member.owned...)

	_ = member.h.Tick(context.Background())
	if stats := member.h.BatchStats(); stats.Late == 0 {
		t.Fatalf("the first Tick's batches, allowed %s when the peers need 150ms, were not counted late: %+v", handoffBatchWait, stats)
	}
	_ = member.h.Tick(context.Background())
	held := 0
	for _, slot := range member.owned {
		if member.held(slot) {
			held++
		}
	}
	if held != 0 {
		t.Fatalf("%d of %d pairs are still held after the second Tick, whose batches answered every one of them", held, len(member.owned))
	}
	all, outside := link.positionAsks()
	if outside != 0 || all != 2 {
		t.Fatalf("releasing %d pairs asked the peers for positions in %d batches, %d of them outside a Tick's own (the catch-up asking again), want 2 and 0: one batch per peer, late at the first Tick and taken back by the second (BUG-1032 cause 4), and every catch-up read its copies' positions from it",
			len(member.owned), all, outside)
	}
	if asked := member.catchUpRequests(); asked != 0 {
		t.Fatalf("%d CATCHUP_REQ were sent although no copy is ahead of this node", asked)
	}
}

// knownSourceNode is J, the owner of a pair whose copies are B and C, as a Node whose catch-up
// source asks through a positionCoalescer over the u33 link, and the pair's slot.
func knownSourceNode(t *testing.T) (*Node, *u33Link, uint16) {
	t.Helper()
	state := u33State(6, 3, u33Active("B", "C", "J"))
	slot := bug0926RankedSlot(t, state, "J", "B", "C")
	node, link := bug0834CatchUpNode(state)
	ctx, cancel := context.WithCancel(context.Background())
	node.cl.ctx = ctx
	node.cl.positions = newPositionCoalescer(ctx, linkCallTimeout, link)
	t.Cleanup(func() {
		cancel()
		node.cl.positions.wait()
	})
	return node, link, slot
}

func readyAt(epoch, seq uint64) PositionReply {
	return PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: epoch, Seq: seq}}
}

// TestKnownPositionsWithNobodyAheadAskNoCopyAgain: the positions the Tick's batch brought for the
// hold say no copy holds more than this node, so the catch-up has no source and asks nobody: that
// is the whole of BUG-1049's saving, 2,759 of the 2,823 catch-ups of the traced restart.
// [BREAK: in Node.catchUpSource, ignore known]
func TestKnownPositionsWithNobodyAheadAskNoCopyAgain(t *testing.T) {
	node, link, slot := knownSourceNode(t)
	u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 4, Seq: 3})
	link.silent["B"], link.silent["C"] = true, true
	source, err := node.catchUpSource(slot, u33DB, PairPositions{"B": readyAt(4, 3), "C": readyAt(4, 2)})
	if !errors.Is(err, ErrNoCatchUpSource) {
		t.Fatalf("with B and C known at or behind this node's 4:3 the source is %q (%v), want ErrNoCatchUpSource", source, err)
	}
	if batches, singles := len(link.batchCalls()), link.singleCalls(); batches != 0 || singles != 0 {
		t.Fatalf("the catch-up asked the copies again (%d batches, %d single queries) although the Tick's batch held both positions", batches, singles)
	}
}

// TestAKnownPositionAheadOfThisCopyIsAskedAgainBeforeASourceIsChosen is BUG-1049's second
// criterion. The batch said B and C are both at 4:3, ahead of this node, and C applied two more
// records before the catch-up ran. A known position may say that nobody is ahead; it never chooses
// the source: every copy is asked again, and the source is C, the furthest now.
// [BREAK: in Node.catchUpSource, return the source the known positions chose]
func TestAKnownPositionAheadOfThisCopyIsAskedAgainBeforeASourceIsChosen(t *testing.T) {
	node, link, slot := knownSourceNode(t)
	u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 4, Seq: 1})
	link.replies["B"], link.replies["C"] = readyAt(4, 3), readyAt(4, 5)
	source, err := node.catchUpSource(slot, u33DB, PairPositions{"B": readyAt(4, 3), "C": readyAt(4, 3)})
	if err != nil || source != "C" {
		t.Fatalf("the source is %q (%v), want C: it moved to 4:5 after the batch answered 4:3 for it, and the batch's answer must not choose B", source, err)
	}
	asked := map[string]bool{}
	for _, batch := range link.batchCalls() {
		asked[batch.peer] = true
	}
	if !asked["B"] || !asked["C"] {
		t.Fatalf("before choosing a source the catch-up asked %v, want both B and C asked again", asked)
	}
}

// TestAKnownPositionDoesNotStandInForACopyThatDidNotAnswer: the batch answered for B only (C's was
// late), so C is asked, and while C is silent the pair has no source and is not taken as current,
// exactly as without the batch (BUG-0926).
func TestAKnownPositionDoesNotStandInForACopyThatDidNotAnswer(t *testing.T) {
	node, link, slot := knownSourceNode(t)
	u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 4, Seq: 3})
	link.silent["C"] = true
	source, err := node.catchUpSource(slot, u33DB, PairPositions{"B": readyAt(4, 3)})
	var silent *catchUpSourceError
	if !errors.As(err, &silent) || errors.Is(err, ErrNoCatchUpSource) {
		t.Fatalf("with C silent and only B known the source is %q (%v), want the refusal that names the silent copy", source, err)
	}
	link.mu.Lock()
	link.silent["C"] = false
	link.replies["C"] = readyAt(4, 3)
	link.mu.Unlock()
	if _, err := node.catchUpSource(slot, u33DB, PairPositions{"B": readyAt(4, 3)}); !errors.Is(err, ErrNoCatchUpSource) {
		t.Fatalf("once C answers 4:3: %v, want ErrNoCatchUpSource", err)
	}
}

// TestABatchAnswerIsHandedToTheCatchUpOnlyForTheHoldItWasAskedFor pins the same-hold rule: a
// position takes part in marking a pair current only if it was asked for the hold entry and gen
// the catch-up runs for. In the first Tick nothing moves, and each pair's catch-up is handed B's
// and C's batch answers. In the second run two further epochs are fed while the batch is out
// (BUG-0973 review R3's F2 schedule): every catch-up that still runs is handed nothing and asks
// for itself, so B's position from before the epochs marks no pair current.
// [BREAK: in positionBatch.positionsOf, drop the check of the planned entry and gen]
func TestABatchAnswerIsHandedToTheCatchUpOnlyForTheHoldItWasAskedFor(t *testing.T) {
	node, owned := batchNode(t, 4)
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick: %v", err)
	}
	node.catch.mu.Lock()
	handed := node.catch.known
	node.catch.mu.Unlock()
	if len(handed) != 2*len(owned) {
		t.Fatalf("%d catch-ups ran for %d held pairs in two databases, want one each", len(handed), 2*len(owned))
	}
	for _, known := range handed {
		if len(known) != 2 || known["B"].State != PositionStateReady || known["C"].State != PositionStateReady {
			t.Fatalf("a catch-up was handed %v, want the batch's ready answers of B and C", known)
		}
	}

	moved, link, movedSlots := hookNodeOf(t, 100)
	down := []cluster.Member{u33Member("A", cluster.MemberDown), u33Member("B", cluster.MemberActive), u33Member("C", cluster.MemberActive)}
	link.hook = func() {
		moved.h.OnEpoch(u33State(6, 3, down))
		moved.h.OnEpoch(u33State(7, 3, u33Active("A", "B", "C")))
		if err := moved.h.OnHandoffStopped("B", u33Env(kindHandoffStopped, 7, u33DB), HandoffStopped{ToEpoch: 7, Bitmap: BitmapOfSlots(movedSlots)}); err != nil {
			t.Errorf("STOPPED from B: %v", err)
		}
	}
	_ = moved.h.Tick(context.Background())
	moved.catch.mu.Lock()
	defer moved.catch.mu.Unlock()
	if len(moved.catch.known) == 0 {
		t.Fatal("no catch-up ran after the epochs moved, so the test proves nothing: the pairs must reach their catch-up through the single queries")
	}
	for _, known := range moved.catch.known {
		if len(known) != 0 {
			t.Fatalf("a catch-up of a hold that two further epochs moved was handed %v from the batch asked before them, want nothing", known)
		}
	}
}

// TestABatchAnswerOfACopyStillReplayingIsNotHandedToTheCatchUp: J owns a pair whose copies are B
// and C. The Tick's batch has B ready at 4:3 and C answering that its boot replay is unfinished,
// which is no position at all. C's entry must not reach the catch-up as a position of 0:0: the
// catch-up asks C itself, and C, whose replay has ended by then and which holds 4:5, is the source.
// [BREAK: in positionBatch.positionsOf, hand over an entry whose state is PositionBatchReplaying]
func TestABatchAnswerOfACopyStillReplayingIsNotHandedToTheCatchUp(t *testing.T) {
	node, link, slot := knownSourceNode(t)
	u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 4, Seq: 3})
	key := pairKey{slot, u33DB}
	hp := &handoffPair{gen: 7}
	plans := map[uint16]plannedPair{slot: {hp: hp, gen: hp.gen}}
	batch := &positionBatch{
		planned: map[pairKey]plannedPair{key: {hp: hp, gen: hp.gen}},
		calls: map[batchPeer]*batchCall{
			{peer: "B", db: u33DB}: {slots: []uint16{slot}, plans: plans, entries: []PositionBatchEntry{{Slot: slot, State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 4, Seq: 3}}}},
			{peer: "C", db: u33DB}: {slots: []uint16{slot}, plans: plans, entries: []PositionBatchEntry{{Slot: slot, State: PositionBatchReplaying}}},
		},
	}
	known := batch.positionsOf(key, hp, hp.gen)
	if _, replaying := known["C"]; replaying || len(known) != 1 || known["B"].AppliedPos != (cluster.Position{Epoch: 4, Seq: 3}) {
		t.Fatalf("the catch-up is handed %v, want B's 4:3 alone: C answered that it is still replaying, which is not a position", known)
	}
	link.replies["B"], link.replies["C"] = readyAt(4, 3), readyAt(4, 5)
	source, err := node.catchUpSource(slot, u33DB, known)
	if err != nil || source != "C" {
		t.Fatalf("the source is %q (%v), want C: it was asked afresh and holds 4:5", source, err)
	}
	askedC := false
	for _, asked := range link.batchCalls() {
		askedC = askedC || asked.peer == "C"
	}
	if !askedC {
		t.Fatal("C, which gave the batch no position, was not asked by the catch-up")
	}
}

// TestACopysCatchUpIsHandedNoKnownPositions: the known positions are the handoff's, for a pair
// this node owns. A node that holds the pair as a copy reads from its owner whatever a batch said,
// so its catch-up chooses its source with no known position, and every candidate is asked.
// [BREAK: in Replicator.CatchUpKnowing, hand known over when the node is not the owner]
func TestACopysCatchUpIsHandedNoKnownPositions(t *testing.T) {
	var handed []PairPositions
	copyNode := newU32Node(t, "B", func(cfg *ReplicatorConfig) {
		cfg.CatchUpSource = func(_ uint16, _ uint64, known PairPositions) (string, error) {
			handed = append(handed, known)
			return "", ErrNoCatchUpSource
		}
	})
	copyNode.ownerID = "A"
	known := PairPositions{"A": readyAt(u32Epoch, 9), "C": readyAt(u32Epoch, 9)}
	if err := copyNode.rep.CatchUpKnowing(context.Background(), 7, u32DB, known); err != nil {
		t.Fatalf("CatchUpKnowing on a copy: %v", err)
	}
	if len(handed) != 1 || handed[0] != nil {
		t.Fatalf("a copy's catch-up chose its source with %v, want one choice with no known position", handed)
	}

	copyNode.ownerID = "B"
	if err := copyNode.rep.CatchUpKnowing(context.Background(), 7, u32DB, known); err != nil {
		t.Fatalf("CatchUpKnowing on the owner: %v", err)
	}
	if len(handed) != 2 || len(handed[1]) != 2 {
		t.Fatalf("the owner's catch-up chose its source with %v, want the two known positions", handed)
	}
}
