package cluster

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// The leader's half of a read of the committed state that must not miss an acknowledged change
// (a login at any member must see every user change the cluster acknowledged). A leader just
// elected may not have applied the entries its predecessors committed: the library commits them
// only with the first entry of the new term, and VerifyLeader alone does not wait for that. So
// once per term the leader commits a barrier and waits for its FSM to apply everything before it
// (the library's Barrier).
//
// The barrier is not enough within the term (BUG-1200): the library moves the commit index before
// it hands the entries to the FSM, and followers learn the commit index from replication, so a
// follower can apply an entry, and show its effect, before the leader's FSM has. A read index
// therefore also fixes the commit index once, after the barrier and before the quorum round, and
// answers only once the FSM covers it (covers). Then any entry applied anywhere before the call
// is at or below that index, given VerifyLeader.
//
// Cost: one barrier per leadership term, one quorum round and one log read per commit per read;
// nothing per bucket.

// coverPoll is how often a waiting read index looks at the FSM's position again.
const coverPoll = 2 * time.Millisecond

// coverMemo is the last commit index covers resolved and the command entry it found at or below
// it, so a settled leader reads its log once per commit, not once per call. Entries at or below a
// commit index never change, so the pair stays true.
type coverMemo struct {
	mu             sync.Mutex
	commit, target uint64
}

// covers reports, without waiting, whether this node's FSM holds every command its log holds at or
// below index c: the last command entry at or below c is at or below the FSM's applied floor (a
// restored snapshot counts). No-op, barrier and configuration entries never reach Apply, so they
// are not waited for, and a target of 0 is covered. A diverged node covers nothing: Apply still
// moves its applied index while its state stays frozen. A log read error or an exhausted scan is
// "not covered".
func (r *Raft) covers(c uint64) bool {
	if r.IsDiverged() {
		return false
	}
	target, err := r.commandAtOrBelow(c)
	if err != nil {
		return false
	}
	return r.appliedFloor() >= target && !r.IsDiverged()
}

// commandAtOrBelow is lastCommandAtOrBelow through the memo.
func (r *Raft) commandAtOrBelow(c uint64) (uint64, error) {
	memo := &r.coverMemo
	memo.mu.Lock()
	if memo.commit == c {
		target := memo.target
		memo.mu.Unlock()
		return target, nil
	}
	memo.mu.Unlock()
	target, err := lastCommandAtOrBelow(r.store, c)
	if err != nil {
		return 0, err
	}
	memo.mu.Lock()
	memo.commit, memo.target = c, target
	memo.mu.Unlock()
	return target, nil
}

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

// LeaderStateApplied reports, without waiting, whether this leader's FSM covers what the cluster
// committed: it has applied its term's barrier (every entry committed before its term) and covers
// the commit index read now (BUG-1200). When the barrier is not applied it starts it if none runs.
// A leader grants a lease, and renews its own, only while it is true, and it must be called after
// the request arrived (or the round's tick) and before the epoch and the lowering history are read:
// then every epoch a peer applied before the lease's start is at or below the index checked. Like
// ReadIndexIfApplied it never waits: a renewal stuck behind the FSM would let the lease it renews
// lapse.
func (r *Raft) LeaderStateApplied() bool {
	applied, _ := r.LeaderStateMissing()
	return applied
}

// LeaderStateMissing is LeaderStateApplied with what is missing: when the FSM does not cover the
// commit index, the last command at or below it, which the FSM has not applied; 0 while the term's
// barrier is not applied (or the log could not be read). The renewer tells a stuck FSM from a
// moving one by it (StateCovers).
func (r *Raft) LeaderStateMissing() (applied bool, missing uint64) {
	if _, done := r.termBarrier(); done != nil {
		return false, 0
	}
	commit := r.raft.CommitIndex()
	if r.covers(commit) {
		return true, 0
	}
	target, err := r.commandAtOrBelow(commit)
	if err != nil {
		return false, 0
	}
	return false, target
}

// StateCovers reports whether this node's FSM holds log index target (its applied floor reached
// it) and has not diverged.
func (r *Raft) StateCovers(target uint64) bool {
	return !r.IsDiverged() && r.appliedFloor() >= target
}

// CoversCommit reports whether this node's FSM covers the commit index read now and has not
// diverged. A leader whose term barrier is unapplied but whose FSM covers the commit index is
// waiting for its barrier to commit, not for its own apply; the renewer counts no stall for it
// (a waiting round is not counted).
func (r *Raft) CoversCommit() bool {
	return r.covers(r.raft.CommitIndex())
}

// AppliedFloor is the highest log index whose effect this node's FSM holds, 0 once it has diverged:
// a diverged FSM's applied index keeps moving while its state stays frozen, which is no progress.
// The renewer tells a new leader whose term barrier is slow but moving from a stalled one by it.
func (r *Raft) AppliedFloor() uint64 {
	if r.IsDiverged() {
		return 0
	}
	return r.appliedFloor()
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
// holds every change the cluster committed before the call. It waits, once per term, for the FSM
// to hold everything the leaders before it committed, and then for the FSM to cover the commit
// index it read at the call. The wait ends with ctx, at Close, on a lost leadership or a
// divergence. A node that is not the leader, or cannot confirm a majority, gets the error.
func (r *Raft) ReadIndex(ctx context.Context) (int64, error) {
	term, err := r.awaitTermApplied(ctx)
	if err != nil {
		return 0, err
	}
	return r.confirmReadIndex(ctx, term, true)
}

// ReadIndexIfApplied is ReadIndex for a peer's READ_INDEX_REQ, which must not wait for the term's
// barrier: the request holds the control connection the peer's lease renewals also use, and a
// renewal stuck behind a barrier on a leader whose FSM is behind lets the peer's lease lapse. A
// leader that has not applied its term's barrier starts it and refuses at once; the peer asks
// again within its login's bound.
func (r *Raft) ReadIndexIfApplied() (int64, error) {
	term, done := r.termBarrier()
	if done != nil {
		return 0, fmt.Errorf("%s has not yet applied what the leaders before its term %d committed; ask again shortly", r.cfg.NodeID, term)
	}
	return r.confirmReadIndex(context.Background(), term, false)
}

// confirmReadIndex finishes a read index whose term's barrier this leader applied: it reads the
// commit index, runs the quorum round, and answers once the FSM covers that index, waiting for it
// when wait is set and refusing at once otherwise. It refuses when the term moved meanwhile: the
// barrier proves only the term it was committed in. The commit index is read before the quorum
// round, so every entry applied anywhere before the call is at or below it.
func (r *Raft) confirmReadIndex(ctx context.Context, term uint64, wait bool) (int64, error) {
	commit := r.raft.CommitIndex()
	if _, err := r.VerifyLeader(); err != nil {
		return 0, err
	}
	if !r.covers(commit) {
		if !wait {
			return 0, fmt.Errorf("%s has not yet applied everything the cluster committed up to log index %d; ask again shortly", r.cfg.NodeID, commit)
		}
		if err := r.awaitCovers(ctx, term, commit); err != nil {
			return 0, err
		}
	}
	seq := r.StateSeq()
	if now := r.raft.CurrentTerm(); now != term {
		return 0, fmt.Errorf("%s moved from term %d to %d during the read index; ask again", r.cfg.NodeID, term, now)
	}
	return seq, nil
}

// awaitCovers polls until this leader's FSM covers log index commit, or returns why it stopped:
// ctx, Close, a lost leadership or term, or a divergence (a diverged node never covers).
func (r *Raft) awaitCovers(ctx context.Context, term, commit uint64) error {
	ticker := time.NewTicker(coverPoll)
	defer ticker.Stop()
	for !r.covers(commit) {
		switch {
		case r.IsDiverged():
			return fmt.Errorf("%s has diverged from the cluster's log, so its state covers nothing the cluster committed", r.cfg.NodeID)
		case !r.IsLeader() || r.raft.CurrentTerm() != term:
			return fmt.Errorf("%s is no longer the leader of term %d", r.cfg.NodeID, term)
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%s has not yet applied everything the cluster committed up to log index %d: %w", r.cfg.NodeID, commit, ctx.Err())
		case <-r.closing:
			return fmt.Errorf("%s is closing", r.cfg.NodeID)
		case <-ticker.C:
		}
	}
	return nil
}
