package cluster

import (
	"context"
	"fmt"
	"sync"
)

// The leader's half of a read of the committed state that must not miss an acknowledged change
// (login spec §17 item 1: a login at any member must see every user change the cluster
// acknowledged). A leader just elected may not have applied the entries its predecessors
// committed: the library commits them only with the first entry of the new term, and VerifyLeader
// alone does not wait for that. So once per term the leader commits a barrier and waits for its
// FSM to apply everything before it (the library's Barrier); from then on every entry committed
// in the term was applied here before its proposer was answered, and a quorum round (VerifyLeader)
// is enough for the state_seq this node has applied to cover every acknowledged change.
//
// Rule 11: one barrier per leadership term and one quorum round per read; nothing per bucket.

// termReads is the leader's once-per-term barrier. At most one barrier is in flight; every reader
// of the same term waits on it.
type termReads struct {
	mu sync.Mutex
	// ready is the term whose barrier this node's FSM has applied; 0 when none.
	ready uint64
	// running is closed when the barrier in flight for runningTerm ends; nil when none runs.
	running     chan struct{}
	runningTerm uint64
	// failed is why the last barrier of runningTerm failed.
	failed error
	// wg counts barrier goroutines, so Close waits for them once the library has shut down (each
	// stops waiting for its future once Close starts).
	wg sync.WaitGroup
}

// termBarrier returns this leader's current term and, while its FSM has not applied the term's
// barrier, the channel the barrier in flight closes when it ends, starting one when none runs for
// the term. done is nil once the term is applied.
func (r *Raft) termBarrier() (term uint64, done chan struct{}) {
	term = r.raft.CurrentTerm()
	reads := &r.termReads
	reads.mu.Lock()
	defer reads.mu.Unlock()
	if reads.ready == term {
		return term, nil
	}
	done = reads.running
	if done == nil || reads.runningTerm != term {
		done = make(chan struct{})
		reads.running, reads.runningTerm, reads.failed = done, term, nil
		reads.wg.Add(1)
		go r.runTermBarrier(term, done)
	}
	return term, done
}

// TermBarrierApplied reports, without waiting, whether this leader's FSM has applied every entry
// committed before its current term; when it has not, it starts the term's barrier if none runs.
// A leader grants a lease, and renews its own, only once it is true (G1), so a leader that grants
// has applied every lowering of the stop bound committed before its term. Like ReadIndexIfApplied
// it never waits: a renewal
// stuck behind the barrier would let the lease it renews lapse (final review F4).
func (r *Raft) TermBarrierApplied() bool {
	_, done := r.termBarrier()
	return done == nil
}

// awaitTermApplied returns once this leader's FSM has applied every entry committed before its
// current term, or the reason it cannot say so before ctx ends.
func (r *Raft) awaitTermApplied(ctx context.Context) (uint64, error) {
	term, done := r.termBarrier()
	if done == nil {
		return term, nil
	}
	select {
	case <-ctx.Done():
		return term, fmt.Errorf("%s has not yet applied what the leaders before its term %d committed: %w", r.cfg.NodeID, term, ctx.Err())
	case <-done:
	}
	reads := &r.termReads
	reads.mu.Lock()
	defer reads.mu.Unlock()
	if reads.ready == term {
		return term, nil
	}
	if reads.failed != nil {
		return term, reads.failed
	}
	return term, fmt.Errorf("%s is no longer the leader of term %d", r.cfg.NodeID, term)
}

// runTermBarrier commits the barrier of term and records the outcome.
func (r *Raft) runTermBarrier(term uint64, done chan struct{}) {
	reads := &r.termReads
	defer reads.wg.Done()
	err := r.callBarrier()
	reads.mu.Lock()
	defer reads.mu.Unlock()
	// The barrier proves the term only if no election came between: a barrier the library
	// accepted in another term would answer for that term's entries, not this one's.
	switch {
	case err != nil:
		reads.failed = fmt.Errorf("%s could not commit its term's barrier: %w", r.cfg.NodeID, r.proposeError(err))
	case r.raft.CurrentTerm() == term:
		reads.ready = term
	}
	if reads.running == done {
		reads.running = nil
	}
	close(done)
}

// callBarrier commits a barrier through the library and waits for its future, or for Close. The
// library's Barrier future has no shutdown channel, and a future it abandons at shutdown is never
// answered (BUG-1172), so the wait ends when Close starts. The helper goroutine may stay parked on
// such a future; it holds nothing but the future, and the buffered channel lets it exit if answered.
func (r *Raft) callBarrier() error {
	answered := make(chan error, 1)
	go func() {
		if r.barrierCall != nil {
			answered <- r.barrierCall(raftApplyTimeout)
			return
		}
		answered <- r.raft.Barrier(raftApplyTimeout).Error()
	}()
	select {
	case err := <-answered:
		return err
	case <-r.closing:
		return fmt.Errorf("%s is closing", r.cfg.NodeID)
	}
}

// ReadIndex is the leader's read index in state_seq: once it returns, the state this node applied
// holds every change the cluster acknowledged before the call. It waits, once per term, for the
// FSM to hold everything the leaders before it committed. A node that is not the leader, or cannot
// confirm a majority, gets the error.
func (r *Raft) ReadIndex(ctx context.Context) (int64, error) {
	term, err := r.awaitTermApplied(ctx)
	if err != nil {
		return 0, err
	}
	return r.confirmReadIndex(term)
}

// ReadIndexIfApplied is ReadIndex for a peer's READ_INDEX_REQ, which must not wait for the term's
// barrier: the request holds the control connection the peer's lease renewals also use, and a
// renewal stuck behind a barrier on a leader whose FSM is behind lets the peer's lease lapse
// (final review F4). A leader that has not applied its term's barrier starts it and refuses
// at once; the peer asks again within its login's bound.
func (r *Raft) ReadIndexIfApplied() (int64, error) {
	term, done := r.termBarrier()
	if done != nil {
		return 0, fmt.Errorf("%s has not yet applied what the leaders before its term %d committed; ask again shortly", r.cfg.NodeID, term)
	}
	return r.confirmReadIndex(term)
}

// confirmReadIndex runs the quorum round of a read index whose term's barrier this leader applied,
// and refuses when the term moved meanwhile: the barrier proves only the term it was committed in.
func (r *Raft) confirmReadIndex(term uint64) (int64, error) {
	if _, err := r.VerifyLeader(); err != nil {
		return 0, err
	}
	seq := r.StateSeq()
	if now := r.raft.CurrentTerm(); now != term {
		return 0, fmt.Errorf("%s moved from term %d to %d during the read index; ask again", r.cfg.NodeID, term, now)
	}
	return seq, nil
}
