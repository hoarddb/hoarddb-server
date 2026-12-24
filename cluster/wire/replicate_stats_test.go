package wire

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestReplicationStatsCountThePairsItShips: a pair enters the replicator the first time the
// write path queues a write for it, so the count is the pairs this node has something to ship
// for, not every pair it holds.
func TestReplicationStatsCountThePairsItShips(t *testing.T) {
	node := newU32Node(t, "owner", nil)
	if got := node.rep.Stats().Shipping; got != 0 {
		t.Fatalf("a replicator nothing was queued for reports %d shipping pairs, want 0", got)
	}
	node.rep.Enqueue(u32Slot, u32DB, u32Pos(u32Epoch, 1), cluster.Position{}, 0)
	node.rep.Enqueue(u32Slot+1, u32DB, u32Pos(u32Epoch, 1), cluster.Position{}, 0)
	if got := node.rep.Stats().Shipping; got != 2 {
		t.Fatalf("two pairs were queued a write; the gauge reports %d shipping, want 2", got)
	}
}

// TestAPairIsBehindUntilEveryCopyAcksItsNewestWrite: a pair counts as behind while a copy has
// not acknowledged the pair's newest queued position, and stops counting as soon as it has.
func TestAPairIsBehindUntilEveryCopyAcksItsNewestWrite(t *testing.T) {
	owner := newHintOwner(t)
	owner.write(1)
	owner.ship()
	if got := owner.rep.Stats().Behind; got != 1 {
		t.Fatalf("the pair's only copy has acknowledged nothing yet; the gauge reports %d behind, want 1", got)
	}
	owner.ackApplied(1)
	if got := owner.rep.Stats().Behind; got != 0 {
		t.Fatalf("the copy acknowledged the pair's newest position; the gauge reports %d behind, want 0", got)
	}
}

// TestACatchUpInFlightCountsAsCatchingUp: a catch-up the node is running is counted once, and
// the count follows the flight out of the map again.
func TestACatchUpInFlightCountsAsCatchingUp(t *testing.T) {
	node := newU32Node(t, "copy", nil)
	key := pairKey{u32Slot, u32DB}
	node.rep.mu.Lock()
	node.rep.catching[key] = &catchUpFlight{asCopy: true}
	node.rep.mu.Unlock()
	if got := node.rep.Stats().CatchingUp; got != 1 {
		t.Fatalf("one catch-up is in flight; the gauge reports %d catching up, want 1", got)
	}
	node.rep.mu.Lock()
	delete(node.rep.catching, key)
	node.rep.mu.Unlock()
	if got := node.rep.Stats().CatchingUp; got != 0 {
		t.Fatalf("the catch-up ended; the gauge reports %d catching up, want 0", got)
	}
}

// TestStatsReportsTheOldestCatchUp: of two flights aged 5 s and 90 s the gauge is the older.
func TestStatsReportsTheOldestCatchUp(t *testing.T) {
	node := newU32Node(t, "copy", nil)
	now := time.Now()
	node.rep.mu.Lock()
	node.rep.catching[pairKey{u32Slot, u32DB}] = &catchUpFlight{asCopy: true, startedAt: now.Add(-5 * time.Second)}
	node.rep.catching[pairKey{u32Slot + 1, u32DB}] = &catchUpFlight{asCopy: true, startedAt: now.Add(-90 * time.Second)}
	node.rep.mu.Unlock()
	got := node.rep.Stats().WorstCatchUpSeconds
	if got < 90 || got > 95 {
		t.Fatalf("the oldest catch-up is 90 s old; the gauge reports %v s", got)
	}
}

// TestWorstCatchUpClearsWhenTheFlightEnds: an ended catch-up must not leave the gauge up, or an
// alert on it fires forever.
func TestWorstCatchUpClearsWhenTheFlightEnds(t *testing.T) {
	node := newU32Node(t, "copy", nil)
	key := pairKey{u32Slot, u32DB}
	node.rep.mu.Lock()
	node.rep.catching[key] = &catchUpFlight{asCopy: true, startedAt: time.Now().Add(-30 * time.Second)}
	node.rep.mu.Unlock()
	if got := node.rep.Stats().WorstCatchUpSeconds; got < 30 {
		t.Fatalf("a 30 s old catch-up runs; the gauge reports %v s", got)
	}
	node.rep.mu.Lock()
	delete(node.rep.catching, key)
	node.rep.mu.Unlock()
	if got := node.rep.Stats().WorstCatchUpSeconds; got != 0 {
		t.Fatalf("the catch-up ended; the gauge reports %v s, want 0", got)
	}
}
