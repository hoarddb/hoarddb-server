package wire

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"time"
)

// positionBatcher is the one call a positionCoalescer makes on the peer links.
type positionBatcher interface {
	QueryPositions(ctx context.Context, peer string, db uint64, slots []uint16) ([]PositionBatchEntry, error)
}

// positionCoalescer answers the catch-up source's position queries (Node.catchUpSourceVia) with
// POSITION_BATCH_QUERY rounds, one peer and one database at a time (BUG-0973). After a restart a
// node catches up thousands of pairs, each asking every copy for its position inside the
// replicator's catch-up flight, and Replicator.runCatchUp marks a pair current on those answers.
// A query joins the next round to its peer and database, never one already out: the round that
// answers it is sent after it asked, so the answer is what its own POSITION_QUERY would have been
// told at that moment or later, and the evidence the current mark rests on is unchanged. The
// handoff's Tick hands its catch-ups the positions its own batch brought (Node.catchUpSource,
// BUG-1049), so the queries that reach here are a copy's catch-up, a member the batch did not
// answer for, and the asks before a source is chosen.
//
// Cost: one sending goroutine per (peer, database) while queries to it are pending, which ends
// when none is; nothing per bucket, nothing at rest.
type positionCoalescer struct {
	// ctx is the node's: a round outlives the caller that started it, so it runs on the node's
	// lifetime, bounded by timeout as each single query was (linkCallTimeout).
	ctx     context.Context
	timeout time.Duration
	link    positionBatcher
	wg      sync.WaitGroup

	mu      sync.Mutex
	pending map[batchPeer][]coalescedAsk
	sending map[batchPeer]bool
}

// coalescedAsk is one caller waiting for its slot's answer. done has room for the answer, so the
// round never waits for a caller that has stopped waiting.
type coalescedAsk struct {
	slot uint16
	done chan coalescedAnswer
}

type coalescedAnswer struct {
	reply PositionReply
	err   error
}

func newPositionCoalescer(ctx context.Context, timeout time.Duration, link positionBatcher) *positionCoalescer {
	return &positionCoalescer{ctx: ctx, timeout: timeout, link: link, pending: map[batchPeer][]coalescedAsk{}, sending: map[batchPeer]bool{}}
}

// QueryPosition implements positionAsker: peer's own record of one pair, from the next batch round
// to peer about the pair's database.
func (c *positionCoalescer) QueryPosition(ctx context.Context, peer string, query PositionQuery) (PositionReply, error) {
	ask := coalescedAsk{slot: query.Slot, done: make(chan coalescedAnswer, 1)}
	key := batchPeer{peer: peer, db: query.DB}
	c.mu.Lock()
	c.pending[key] = append(c.pending[key], ask)
	if !c.sending[key] {
		c.sending[key] = true
		c.wg.Add(1)
		go c.send(key)
	}
	c.mu.Unlock()
	select {
	case answer := <-ask.done:
		return answer.reply, answer.err
	case <-ctx.Done():
		return PositionReply{}, fmt.Errorf("waiting for %s's position of slot %d of database %d: %w", peer, query.Slot, query.DB, ctx.Err())
	}
}

// send runs rounds to one peer about one database until no query is pending.
func (c *positionCoalescer) send(key batchPeer) {
	defer c.wg.Done()
	for {
		c.mu.Lock()
		asks := c.pending[key]
		delete(c.pending, key)
		if len(asks) == 0 {
			delete(c.sending, key)
			c.mu.Unlock()
			return
		}
		c.mu.Unlock()
		c.round(key, asks)
	}
}

// round sends one POSITION_BATCH_QUERY for the slots asks name and answers each caller. A failed
// round, or a reply that does not name exactly the slots asked, is an error for every caller in it;
// an entry with no position (the peer's boot replay of the pair is unfinished) is the error the
// single query is refused with.
func (c *positionCoalescer) round(key batchPeer, asks []coalescedAsk) {
	slots := make([]uint16, len(asks))
	for i, ask := range asks {
		slots[i] = ask.slot
	}
	slices.Sort(slots)
	slots = slices.Compact(slots)
	ctx, cancel := context.WithTimeout(c.ctx, c.timeout)
	entries, err := c.link.QueryPositions(ctx, key.peer, key.db, slots)
	cancel()
	if err == nil {
		err = matchPositionBatch(slots, entries)
	}
	for _, ask := range asks {
		ask.done <- c.answer(key, ask.slot, slots, entries, err)
	}
}

func (c *positionCoalescer) answer(key batchPeer, slot uint16, slots []uint16, entries []PositionBatchEntry, err error) coalescedAnswer {
	if err != nil {
		return coalescedAnswer{err: fmt.Errorf("asking %s for its position of slot %d of database %d in a batch of %d: %w", key.peer, slot, key.db, len(slots), err)}
	}
	entry, err := batchEntryFor(slots, entries, slot)
	if err != nil {
		return coalescedAnswer{err: fmt.Errorf("asking %s for its position of slot %d of database %d in a batch of %d: %w", key.peer, slot, key.db, len(slots), err)}
	}
	if entry.State == PositionBatchReplaying {
		return coalescedAnswer{err: fmt.Errorf("asking %s for its position of slot %d of database %d: %w", key.peer, slot, key.db, pairReplayingError(key.peer, slot, key.db))}
	}
	return coalescedAnswer{reply: PositionReply{Slot: slot, DB: key.db, State: entry.State, AppliedPos: entry.AppliedPos}}
}

// queued is how many callers wait for the next round to peer about database db.
func (c *positionCoalescer) queued(peer string, db uint64) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pending[batchPeer{peer: peer, db: db}])
}

// wait returns when every round has ended; the node's context ending ends them.
func (c *positionCoalescer) wait() { c.wg.Wait() }
