package wire

import (
	"context"
	"errors"
	"sync"
)

// readIndexFlight shares one read-index ask among the logins that wait at the same time, so a
// burst of logins on a follower puts one LEASE_REQ at a time on the control connection the lease
// renewer also uses, never one per login. A round answers only for the logins that arrived before
// it started: a login that arrives while a round runs waits for the next one, because the running
// round's quorum may have been confirmed before the change that login must see was acknowledged.
//
// A round belongs to no login (final review F3): it runs on its own goroutine under
// context.WithoutCancel of the starter's context, bounded by readIndexAttempt, which lies inside
// the login catch-up bound (server.loginCatchUpBound, 3 s). Every waiter, the starter included,
// waits on its own context and the round's end, so a client that hangs up mid-round fails no other
// login and never cancels the call on the control connection, whose cancellation drops it.
//
// Rule 11: one flight per node, nothing per bucket; at most one ask, and one goroutine, in flight.
type readIndexFlight struct {
	mu sync.Mutex
	// started counts the rounds started so far; a round's gen is the count at its start.
	started uint64
	// current is the round in flight; nil when none runs. last is the round that ended last.
	current, last *readIndexRound
	// closed refuses new rounds once the node stops; rounds counts the goroutines still running,
	// added under mu while !closed, so close's Wait never races an Add.
	closed bool
	rounds sync.WaitGroup
}

// errReadIndexClosed refuses a read index on a node that is stopping.
var errReadIndexClosed = errors.New("this node is stopping, so it asks for no read index")

// readIndexRound is one ask and its answer, valid once done is closed.
type readIndexRound struct {
	gen  uint64
	done chan struct{}
	seq  int64
	err  error
}

// share returns the answer of a round that started after the call: one that already ended, one
// still running, or one this caller starts with ask. ctx bounds this caller's wait only.
func (f *readIndexFlight) share(ctx context.Context, ask func(context.Context) (int64, error)) (int64, error) {
	f.mu.Lock()
	arrived := f.started
	for {
		round := f.current
		switch {
		case f.last != nil && f.last.gen > arrived:
			// A round that started after this caller arrived has already answered.
			last := f.last
			f.mu.Unlock()
			return last.seq, last.err
		case round == nil:
			if f.closed {
				f.mu.Unlock()
				return 0, errReadIndexClosed
			}
			f.started++
			round = &readIndexRound{gen: f.started, done: make(chan struct{})}
			f.current = round
			f.rounds.Add(1)
			f.mu.Unlock()
			go f.run(context.WithoutCancel(ctx), round, ask)
			return round.wait(ctx)
		case round.gen > arrived:
			f.mu.Unlock()
			return round.wait(ctx)
		}
		// The round in flight started before this caller arrived: wait for it to end, then take or
		// start the next.
		f.mu.Unlock()
		select {
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-round.done:
		}
		f.mu.Lock()
	}
}

// run asks once for round under its own bound and publishes the answer.
func (f *readIndexFlight) run(detached context.Context, round *readIndexRound, ask func(context.Context) (int64, error)) {
	defer f.rounds.Done()
	ctx, cancel := context.WithTimeout(detached, readIndexAttempt)
	defer cancel()
	seq, err := ask(ctx)
	f.mu.Lock()
	round.seq, round.err = seq, err
	f.current, f.last = nil, round
	f.mu.Unlock()
	close(round.done)
}

// wait is one waiter's wait for round: its answer, or the waiter's own context's error.
func (r *readIndexRound) wait(ctx context.Context) (int64, error) {
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-r.done:
		return r.seq, r.err
	}
}

// close refuses new rounds and waits for the one in flight, which ends within readIndexAttempt
// and sooner once the node's context and control connections are gone.
func (f *readIndexFlight) close() {
	f.mu.Lock()
	f.closed = true
	f.mu.Unlock()
	f.rounds.Wait()
}
