package wire

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// loadedPeerLink is a peer on a host short of CPU: it answers a position batch only when the
// caller allows at least batchNeeds for it and otherwise is still working when the caller gives
// up, and it answers no single query before the caller's deadline. It records how long each batch
// was allowed, read from the context, so the test waits on no clock of its own.
type loadedPeerLink struct {
	*u33Link
	batchNeeds time.Duration

	mu      sync.Mutex
	allowed []time.Duration
	singles int
}

func (l *loadedPeerLink) QueryPositions(ctx context.Context, peer string, db uint64, slots []uint16) ([]PositionBatchEntry, error) {
	deadline, bounded := ctx.Deadline()
	allowed := time.Until(deadline)
	l.mu.Lock()
	l.allowed = append(l.allowed, allowed)
	l.mu.Unlock()
	if bounded && allowed < l.batchNeeds {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	return l.u33Link.QueryPositions(ctx, peer, db, slots)
}

func (l *loadedPeerLink) QueryPosition(ctx context.Context, peer string, _ PositionQuery) (PositionReply, error) {
	l.mu.Lock()
	l.singles++
	l.mu.Unlock()
	<-ctx.Done()
	return PositionReply{}, ctx.Err()
}

func (l *loadedPeerLink) singlesAsked() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.singles
}

func (l *loadedPeerLink) longestAllowed() time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	longest := time.Duration(0)
	for _, allowed := range l.allowed {
		longest = max(longest, allowed)
	}
	return longest
}

// loadedPeerNode is a restarted node A of members A, B and C at RF 3 behind a loadedPeerLink, past
// the stop bound: every slot A owns in one database (about 2,700) is restart-held, and B and C are
// ready at 0:0.
func loadedPeerNode(t *testing.T, batchNeeds time.Duration) (*u33Node, *loadedPeerLink, []uint16) {
	t.Helper()
	state := u33State(5, 3, u33Active("A", "B", "C"))
	table := cluster.BuildTable(state)
	var owned []uint16
	for slot := range uint16(barrierSlots) {
		if owner, ok := table.Owner(slot, 3); ok && owner.ID == "A" {
			owned = append(owned, slot)
		}
	}
	node := newU33Node("A")
	link := &loadedPeerLink{u33Link: node.link, batchNeeds: batchNeeds}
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
	return node, link, owned
}

// TestABatchThatWasLateIsGivenLongerOnTheNextTick is BUG-1032's slow release. On a host short of
// CPU a restarted member's position batch came back in 110 to 190 ms, just past the fixed 100 ms
// wait, on most Ticks: each of those Ticks threw the batch away, asked its 2,700 pairs one by one
// until the budget cut them off, and released 25 to 50 pairs, while a Tick whose batch made the
// wait released 500 to 1,000. The next Tick asked the same batch with the same 100 ms. A batch
// that was late must be given longer the next time, so the peer's answer is used instead of asked
// for again pair by pair.
// [BREAK: in Handoff.Tick, always wait handoffBatchWait for the batches]
func TestABatchThatWasLateIsGivenLongerOnTheNextTick(t *testing.T) {
	node, link, owned := loadedPeerNode(t, 150*time.Millisecond)
	_ = node.h.Tick(context.Background())
	if held := heldIn(node, u33DB, owned); held != len(owned) {
		t.Fatalf("%d of %d pairs opened on the first Tick although no batch and no single query was answered", len(owned)-held, len(owned))
	}
	if stats := node.h.BatchStats(); stats.Late == 0 {
		t.Fatalf("the first Tick's batches, allowed %s when the peers need 150ms, were not counted late: %+v", handoffBatchWait, stats)
	}
	singlesBefore := link.singlesAsked()
	_ = node.h.Tick(context.Background())
	if held := heldIn(node, u33DB, owned); held != 0 {
		t.Fatalf("%d of %d pairs are still held after the second Tick: its batches were allowed at most %s, and the peers answer one in 150ms. A batch that was late must be given longer on the next Tick, not asked for again with the wait it just missed",
			held, len(owned), link.longestAllowed().Round(time.Millisecond))
	}
	if asked := link.singlesAsked() - singlesBefore; asked != 0 {
		t.Fatalf("the second Tick sent %d single position queries although its batches answered every pair", asked)
	}
}

// TestTheBatchWaitIsCappedAndGoesBackWhenAnswersAreFastAgain: the wait doubles after a late batch
// and never passes handoffBatchWaitMax, so a peer that never answers costs a Tick a bounded wait;
// it stays raised while answers are still slow, so a peer at about the base wait does not swing
// between in time and late; and it returns to handoffBatchWait when the answers are fast again.
func TestTheBatchWaitIsCappedAndGoesBackWhenAnswersAreFastAgain(t *testing.T) {
	ask := batchPeer{peer: "B", db: u33DB}
	batchOf := func(call batchCall) *positionBatch {
		return &positionBatch{calls: map[batchPeer]*batchCall{ask: &call}}
	}
	late, slow, fast := batchOf(batchCall{late: true}), batchOf(batchCall{took: handoffBatchWait - time.Millisecond}), batchOf(batchCall{took: time.Millisecond})
	wait := handoffBatchWait
	for range 5 {
		next := nextBatchWait(wait, late)
		if next < wait || next > handoffBatchWaitMax {
			t.Fatalf("after a late batch the wait went from %s to %s, want it raised and at most %s", wait, next, handoffBatchWaitMax)
		}
		wait = next
	}
	if wait != handoffBatchWaitMax {
		t.Fatalf("after five late batches the wait is %s, want the cap %s", wait, handoffBatchWaitMax)
	}
	if kept := nextBatchWait(wait, slow); kept != wait {
		t.Fatalf("an answer that took nearly the base wait moved the wait from %s to %s, want it kept", wait, kept)
	}
	if kept := nextBatchWait(wait, &positionBatch{}); kept != wait {
		t.Fatalf("a Tick that sent no batch moved the wait from %s to %s, want it kept", wait, kept)
	}
	if back := nextBatchWait(wait, fast); back != handoffBatchWait {
		t.Fatalf("after a fast answer the wait is %s, want it back at %s", back, handoffBatchWait)
	}
}
