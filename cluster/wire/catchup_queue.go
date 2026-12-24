package wire

import (
	"cmp"
	"container/heap"
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/peer"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The copy's own catch-up (BUG-0972, the slot machine's T5 seam).
//
// A copy that is ready but not proven current learns it is behind only from its owner: the owner's
// tail frame, or the pair's next write. When the owner cannot reach it (its first frame refused at
// an older epoch, a dial path that is down) a quiet copy stays behind with nothing to repair it, the
// retire gate keeps the retired holder, and writes are answered applied_degraded. The reconcile pass
// already asks for the repair (rows reconciled/ready-in-target-bit-set and
// reconciled/ready-in-target-bit-clear-behind return SlotCatchUp); seedSink.Do offers the pair here,
// and the queue runs the existing copy's catch-up (Replicator.CatchUpAsCopy) for it.
//
// Success is judged by IsCurrent after the run, not by a nil error: a catch-up also returns nil
// when another flight holds the pair, when the node owns it, and when the pair was reset mid-chunk.
// A pair leaves the queue when it is current after a run, or when at run time it no longer wants a
// catch-up (not ready, not a committed copy, owned here); otherwise it waits a backoff and runs
// again.
//
// The gap path (BUG-0991) runs through the same queue. A copy that sees a pushed record skip a
// position (verdictGap) offers the pair with OfferGap instead of starting a catch-up of its own, so
// after a restart of every member, when a large share of a node's pairs gap at once, the catch-ups
// in flight stay at catchUpWorkers, at most catchUpPerOwner of them to one owner (its catch-up lane's
// connections), a failed one waits its backoff, and its error is counted, not logged per attempt. A
// gap's pair is judged by catchUpGapVerdictFor, not catchUpVerdictFor: it runs whatever its
// current mark says, since the gap is what cleared it, and it leaves the queue once a run returns
// without an error, as the gap path's own catch-up did. A gap offered while its pair's run is
// out runs the pair once more afterwards, so no gap is left to the next push. The catch-up itself is
// unchanged (Replicator.CatchUpAsCopy): it applies in order from the copy's applied position, one
// flight per pair.
//
// A gap's pair runs ahead of the sweep (BUG-1005). The pairs a gap offered wait in a heap of their
// own, and a step hands from it first. The boot sweep queues every ready copy pair due at the time
// it was offered and drains at the owners' lane bound per step, minutes for a node's copy pairs; in
// one due order a gap offered during it would wait behind every quiet pair, and the copy that is
// known to miss a record would be the last one repaired: its pair's writes are acknowledged without
// it for that long, and a copy below its owner's log horizon is not reset and pulled again until
// its catch-up is answered. The sweep's pairs lose nothing by waiting: none is known to be behind.
//
// Progress: the queue writes one line when it has held pairs for catchUpNoteAfter (the boot
// sweep, or a storm of gaps), one every catchUpNoteEvery while it still holds them, and one when it
// is empty again. A short episode, a gap or two caught up at once, writes nothing.
//
// Cost: catchUpWorkers goroutines per node for its lifetime and one entry per pair offered and not
// yet current (a 40-byte entry, its map slot and its heap pointer, about 100 B in all: about 7 MB
// for the 70,000 copy pairs a node of a 3-node RF 2 ring holds over 25 databases, measured to drain
// in minutes after a boot), and one owner view per member while its pairs are out or failing;
// nothing per bucket, nothing at idle. After a boot every ready copy pair that is not owned here is offered once,
// because the current mark is memory-only: catchUpStartsPerStep bounds how fast that sweep starts.

const (
	// catchUpWorkers is how many copy catch-ups the queue runs at once.
	catchUpWorkers = 4
	// catchUpStartsPerStep is how many pairs one supervisor step hands to the workers at most.
	catchUpStartsPerStep = 64
	// catchUpBackoffMin and catchUpBackoffMax bound the wait before a pair that did not become
	// current runs again; the wait doubles per failed run.
	catchUpBackoffMin = time.Second
	catchUpBackoffMax = 30 * time.Second
	// catchUpDefersPerStep bounds how many pairs of failing owners one step puts back while it looks
	// for pairs to hand, so a step stays short when tens of thousands of them come due together.
	catchUpDefersPerStep = 4096
	// catchUpPerOwner is how many runs the queue hands for one owner at once: the connections of
	// the catch-up lane to it, so a worker never waits for one and times out (BUG-0991).
	catchUpPerOwner = peer.CatchUpConns
	// catchUpNoteAfter is how long the queue holds pairs before it writes its progress line, and
	// catchUpNoteEvery how often it writes another while it still holds them.
	catchUpNoteAfter = 5 * time.Second
	catchUpNoteEvery = time.Minute
)

// catchUpVerdict is what the queue does with a pair when it is offered or about to run.
type catchUpVerdict uint8

const (
	catchUpRun  catchUpVerdict = iota // run the copy's catch-up
	catchUpDrop                       // the pair wants none: forget it
	catchUpWait                       // not now (a move barrier is open): run it after a backoff
)

// catchUpFacts is what a node knows about one pair when it decides whether its copy catches up.
type catchUpFacts struct {
	Ready       bool // the pair's seed record is ready (not seeding, retired, retiring or absent)
	Joining     bool // this node's member row says joining: its pairs are the puller's
	CommittedIn bool // this node is in the pair's copy set at the committed epoch
	Owned       bool // this node owns the pair at the committed epoch
	Current     bool // a completed catch-up marked the pair current (Replicator.IsCurrent)
	Barrier     bool // a handoff barrier is open for the pair on this node
}

// catchUpVerdictFor decides from facts for a pair the reconcile pass offered. A pair outside the
// committed copy set is the reconciler's
// (a joiner's pulled pairs are left to the puller and the activation), an owned pair is the
// handoff's, and with replication factor 1 the only copy is the owner, so neither is offered.
func catchUpVerdictFor(facts catchUpFacts) catchUpVerdict {
	switch {
	case !facts.Ready, facts.Joining, !facts.CommittedIn, facts.Owned, facts.Current:
		return catchUpDrop
	case facts.Barrier:
		return catchUpWait
	}
	return catchUpRun
}

// catchUpGapVerdictFor decides from facts for a pair a gap offered (Node.startCatchUp). The gap
// cleared the pair's current mark, so Current is no reason to drop it, and a joiner's or a target
// copy's gap is caught up as before the queue carried gaps. An owned pair is the handoff's, a pair
// that is not ready has nothing to apply into (a reset's pull replaces the catch-up), and a move
// barrier only delays it.
func catchUpGapVerdictFor(facts catchUpFacts) catchUpVerdict {
	switch {
	case facts.Owned, !facts.Ready:
		return catchUpDrop
	case facts.Barrier:
		return catchUpWait
	}
	return catchUpRun
}

// catchUpQueueConfig wires a catchUpQueue. Every function field is required.
type catchUpQueueConfig struct {
	Workers       int
	StartsPerStep int
	// PerOwner bounds the runs handed for one owner at once; 0 leaves it to Workers.
	PerOwner   int
	BackoffMin time.Duration
	BackoffMax time.Duration
	Now        func() time.Time
	// Owner names the pair's owner, "" when it is not known; a run that fails puts every pair of
	// that owner behind a probe (catchUpOwner).
	Owner func(key pairKey) string
	// Offer judges a pair when the reconcile pass offers it; Check judges it again just before
	// its run, where it may also say wait.
	Offer func(key pairKey) catchUpVerdict
	Check func(key pairKey) catchUpVerdict
	// CheckGap judges a pair a gap offered just before its run (catchUpGapVerdictFor); nil runs
	// it, for a test's queue.
	CheckGap func(key pairKey) catchUpVerdict
	// Note receives the progress lines; nil drops them.
	Note func(line string)
	// Run is the catch-up itself (Replicator.CatchUpAsCopyFrom) and the member it read from, ""
	// when it chose none; Current says whether it left the pair current (Replicator.IsCurrent).
	Run     func(ctx context.Context, key pairKey) (source string, err error)
	Current func(key pairKey) bool
	// Applied is the copy's applied position for the pair (cluster.Pair.AppliedPos): a run that
	// moved it got records from the owner, whatever it returned. nil reads none, for a test's
	// queue.
	Applied func(key pairKey) cluster.Position
}

// catchUpEntry is one queued pair: 40 bytes, plus its map slot. due is in Unix nanoseconds (a
// time.Time would add 16 bytes per pair to a queue that holds every copy pair after a boot); index
// is its place in the due heap, -1 while a worker has it. gap says a gap offered the pair, and
// again that a gap was offered while its run was out, so it runs once more. gap also names the heap
// the entry waits in (catchUpQueue.gaps or due) and never goes back to false.
type catchUpEntry struct {
	key     pairKey
	due     int64
	backoff time.Duration
	index   int32
	gap     bool
	again   bool
	// why is what the pair last waited on, for the progress line (BUG-1061); one byte in the
	// entry's padding.
	why catchUpWhy
}

// catchUpWhy is what a queued pair last waited on: none until a run or a wait puts it back.
type catchUpWhy uint8

const (
	whyNone          catchUpWhy = iota
	whyBarrier                  // a handoff or restart hold of the pair on this node
	whyOwnerSilent              // its owner, or the member it read from, did not answer
	whyRunFailed                // its last run returned an error
	whyRanNotCurrent            // its last run returned no error and left it not current
)

// catchUpDue is the heap of queued entries, the earliest due first.
type catchUpDue []*catchUpEntry

func (d catchUpDue) Len() int           { return len(d) }
func (d catchUpDue) Less(i, j int) bool { return d[i].due < d[j].due }
func (d catchUpDue) Swap(i, j int) {
	d[i], d[j] = d[j], d[i]
	d[i].index, d[j].index = int32(i), int32(j)
}
func (d *catchUpDue) Push(x any) {
	entry := x.(*catchUpEntry)
	entry.index = int32(len(*d))
	*d = append(*d, entry)
}
func (d *catchUpDue) Pop() any {
	old := *d
	entry := old[len(old)-1]
	old[len(old)-1] = nil
	entry.index = -1
	*d = old[:len(old)-1]
	return entry
}

// CatchUpQueueStats is the copy catch-up queue's aggregate counters, on-demand detail for an
// operator or a test: no per-pair or per-bucket figure.
type CatchUpQueueStats struct {
	Offered     uint64 // pairs taken into the queue
	Gaps        uint64 // of those, pairs a gap offered (Node.startCatchUp)
	Queued      int    // pairs in the queue now, waiting or running
	Running     int    // runs in flight now
	PeakRunning int    // the most runs ever in flight at once
	Started     uint64 // runs started
	Current     uint64 // runs after which the pair left the queue done: current, or a gap's run that returned nil
	Dropped     uint64 // pairs that left the queue at run time because they no longer wanted a run
	Retried     uint64 // times a pair was put back: a run left it behind, or a barrier or gap held it
	Failed      uint64 // runs that returned an error (a subset of Retried)
	Deferred    uint64 // times a pair was put back because its owner was failing (catchUpOwner)
	Failing     int    // owners whose pairs wait for a probe now
	LastError   string // the last run error, "" when none
	LastEmptyAt time.Time
}

// catchUpJob is one pair handed to a worker, with the owner it was handed under.
type catchUpJob struct {
	entry *catchUpEntry
	owner string
}

// catchUpOwner is the queue's view of one owner whose pairs are handed out or failing. A run of a
// pair whose owner does not answer costs a worker linkCallTimeout before it fails (the BUG-0926), so
// once one run of an owner's pair fails, that owner's pairs wait: until retryAt none is handed, and
// from then on one at a time, as a probe, until a run of one leaves it current. A silent member that
// is not committed down therefore holds at most one worker, and the pairs of every other owner keep
// draining. The view lives while a pair of the owner is handed or the owner is failing: at most one
// per member.
type catchUpOwner struct {
	handed  int // pairs of this owner handed to the workers and not finished
	failing bool
	backoff time.Duration
	retryAt int64 // Unix nanoseconds
}

// catchUpEpisode is one stretch of time in which the queue held pairs, for the progress lines.
type catchUpEpisode struct {
	began    time.Time
	noted    time.Time
	reported bool
	base     CatchUpQueueStats
}

// catchUpQueue runs copy catch-ups for the pairs the reconcile pass and the gap path offer,
// deduplicated per pair, at most Workers at once and at most StartsPerStep started per supervisor
// step.
type catchUpQueue struct {
	cfg  catchUpQueueConfig
	work chan catchUpJob

	mu      sync.Mutex
	entries map[pairKey]*catchUpEntry
	// gaps holds the queued pairs a gap offered and due every other one; a step hands from gaps
	// first (BUG-1005).
	gaps    catchUpDue
	due     catchUpDue
	owners  map[string]*catchUpOwner
	stats   CatchUpQueueStats
	episode catchUpEpisode
}

func newCatchUpQueue(cfg catchUpQueueConfig) *catchUpQueue {
	return &catchUpQueue{cfg: cfg, work: make(chan catchUpJob, cfg.StartsPerStep), entries: map[pairKey]*catchUpEntry{}, owners: map[string]*catchUpOwner{}}
}

// Offer takes the pair into the queue when it wants a catch-up and is not queued already. It only
// takes the queue's lock and whatever the Offer judgement takes, so the reconcile pass's sink can
// call it for every pair it dispatches.
func (q *catchUpQueue) Offer(key pairKey) bool {
	q.mu.Lock()
	_, queued := q.entries[key]
	q.mu.Unlock()
	if queued || q.cfg.Offer(key) != catchUpRun {
		return false
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, queued := q.entries[key]; queued {
		return false
	}
	entry := &catchUpEntry{key: key, due: q.cfg.Now().UnixNano(), backoff: q.cfg.BackoffMin}
	q.entries[key] = entry
	heap.Push(&q.due, entry)
	q.stats.Offered++
	return true
}

// OfferGap takes a pair whose copy saw a gap (Node.startCatchUp) and reports whether it is new to
// the queue. A pair queued already is marked a gap's, and if it was not one it moves to the gaps'
// heap, due now, so it runs under the gap's judgement and ahead of the sweep; a pair whose run is
// out is marked to run once more after it. It never blocks on anything but the queue's lock, so the
// live apply path can call it on every gap.
func (q *catchUpQueue) OfferGap(key pairKey) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if entry, queued := q.entries[key]; queued {
		switch {
		case entry.index < 0:
			entry.gap, entry.again = true, true
		case !entry.gap:
			heap.Remove(&q.due, int(entry.index))
			entry.gap = true
			entry.due = q.cfg.Now().UnixNano()
			q.pushLocked(entry)
		}
		return false
	}
	entry := &catchUpEntry{key: key, due: q.cfg.Now().UnixNano(), backoff: q.cfg.BackoffMin, gap: true}
	q.entries[key] = entry
	q.pushLocked(entry)
	q.stats.Offered++
	q.stats.Gaps++
	return true
}

// Step hands the workers the pairs that are due, the gaps' before the others, at most StartsPerStep
// and no more than the work channel has room for, so a step never blocks. A due pair whose owner is failing and not yet due
// for a probe, or already has one out, is put back instead (at most catchUpDefersPerStep per step),
// and so is one whose owner has PerOwner runs out already, still due. The supervisor calls Step
// once per step, and the gap path once per pair it adds. Step writes the progress lines.
func (q *catchUpQueue) Step() int {
	handed, line := q.step()
	if line != "" && q.cfg.Note != nil {
		q.cfg.Note(line)
	}
	return handed
}

func (q *catchUpQueue) step() (int, string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	clock := q.cfg.Now()
	now := clock.UnixNano()
	handed := 0
	var deferred []*catchUpEntry
hand:
	for _, waiting := range []*catchUpDue{&q.gaps, &q.due} {
		for handed < q.cfg.StartsPerStep && len(*waiting) > 0 && (*waiting)[0].due <= now && len(deferred) < catchUpDefersPerStep {
			entry := (*waiting)[0]
			owner := q.cfg.Owner(entry.key)
			if until, wait := q.ownerWaitLocked(owner, now, 0); wait {
				heap.Pop(waiting)
				entry.due = until
				entry.why = whyOwnerSilent
				deferred = append(deferred, entry)
				continue
			}
			if q.ownerFullLocked(owner) {
				heap.Pop(waiting)
				deferred = append(deferred, entry)
				continue
			}
			select {
			case q.work <- catchUpJob{entry: entry, owner: owner}:
				heap.Pop(waiting)
				q.handOutLocked(owner)
				handed++
			default:
				break hand
			}
		}
	}
	q.pushAllLocked(deferred)
	return handed, q.progressLocked(clock)
}

// ownerFullLocked says whether owner has PerOwner runs handed out already.
func (q *catchUpQueue) ownerFullLocked(owner string) bool {
	if q.cfg.PerOwner <= 0 || owner == "" {
		return false
	}
	view := q.owners[owner]
	return view != nil && view.handed >= q.cfg.PerOwner
}

// progressLocked returns the progress line this step writes, "" for none: one when the queue has
// held pairs for catchUpNoteAfter, one every catchUpNoteEvery after it while it still does, and one
// when it is empty again after a line was written.
func (q *catchUpQueue) progressLocked(now time.Time) string {
	queued := len(q.entries)
	episode := &q.episode
	switch {
	case queued > 0 && episode.began.IsZero():
		*episode = catchUpEpisode{began: now, base: q.stats}
	case queued == 0 && !episode.began.IsZero():
		ended := *episode
		*episode = catchUpEpisode{}
		if !ended.reported {
			return ""
		}
		return fmt.Sprintf("done. %d pairs of this node's copies caught up from their owners in %s (%d runs, %d of them failed and were retried)",
			q.stats.Current-ended.base.Current, now.Sub(ended.began).Round(time.Second), q.stats.Started-ended.base.Started, q.stats.Failed-ended.base.Failed)
	case queued > 0 && !episode.reported && now.Sub(episode.began) >= catchUpNoteAfter:
		episode.reported, episode.noted = true, now
		return fmt.Sprintf("%d pairs of this node's copies are behind their owners (after a restart, or records this node missed); catching them up %d at a time. A line follows when they are done",
			queued, q.cfg.Workers)
	case queued > 0 && episode.reported && now.Sub(episode.noted) >= catchUpNoteEvery:
		episode.noted = now
		line := fmt.Sprintf("%d pairs still behind after %s; %d caught up so far, %d runs failed and were retried",
			queued, now.Sub(episode.began).Round(time.Second), q.stats.Current-episode.base.Current, q.stats.Failed-episode.base.Failed)
		if q.stats.Failed > episode.base.Failed {
			line += fmt.Sprintf(" (last: %s). If the count does not fall, run 'nodes' to check that every member is up", q.stats.LastError)
		}
		return line + q.blockedLocked()
	}
	return ""
}

// blockedLocked words what the pairs still queued last waited on, "" when none has waited on
// anything yet (they are only waiting their turn). The "0 runs failed" of the progress line says
// nothing about a pair that waits on a hold or ran without an error, which is how a node sat 36
// minutes with 1381 pairs behind and nothing to act on (BUG-1061). It walks the queue once a
// minute, under the lock.
func (q *catchUpQueue) blockedLocked() string {
	var count [whyRanNotCurrent + 1]int
	for _, entry := range q.entries {
		count[entry.why]++
	}
	var parts []string
	if count[whyBarrier] > 0 {
		parts = append(parts, fmt.Sprintf("%d of them wait on a handoff or restart hold of their own pair on this node, which ends by itself when the other copies have answered; run 'status' to see the held pairs", count[whyBarrier]))
	}
	if count[whyOwnerSilent] > 0 {
		parts = append(parts, fmt.Sprintf("%d of them wait for a member that did not answer; run 'nodes' to see which is down", count[whyOwnerSilent]))
	}
	if count[whyRunFailed] > 0 {
		parts = append(parts, fmt.Sprintf("%d of them failed their last run (the error above); run 'nodes' to check that every member is up", count[whyRunFailed]))
	}
	if count[whyRanNotCurrent] > 0 {
		parts = append(parts, fmt.Sprintf("%d of them ran without an error and are still not current: another catch-up holds the pair, or its source holds nothing newer than this copy; run 'nodes' to check that every member is up, and report this line with the node's log if the count does not fall", count[whyRanNotCurrent]))
	}
	if len(parts) == 0 {
		return ""
	}
	return ". Of the pairs still behind, " + strings.Join(parts, "; ")
}

// ownerWaitLocked says whether a pair of owner must wait now, and until when: its owner is failing
// and either its retry is not due or more of its pairs than allowed are out already (a step allows
// none; a worker allows one, the pair it holds).
func (q *catchUpQueue) ownerWaitLocked(owner string, now int64, allowed int) (int64, bool) {
	view := q.owners[owner]
	if owner == "" || view == nil || !view.failing {
		return 0, false
	}
	if now < view.retryAt {
		q.stats.Deferred++
		return view.retryAt, true
	}
	if view.handed > allowed {
		q.stats.Deferred++
		return now + q.cfg.BackoffMin.Nanoseconds(), true
	}
	return 0, false
}

func (q *catchUpQueue) handOutLocked(owner string) {
	if owner == "" {
		return
	}
	view := q.owners[owner]
	if view == nil {
		view = &catchUpOwner{backoff: q.cfg.BackoffMin}
		q.owners[owner] = view
	}
	view.handed++
}

// finishedLocked ends a handed pair of owner: ran says a run took place, answered and failed how it
// ended. The run's answer is the member it asked's: gated names it, the source the run read from, or
// the owner when it chose none (BUG-1008). A failed run that member did not answer opens its wait,
// or doubles it while it stays failing; a run it answered closes it. The lane count (handed) is
// the owner's, because the pair was handed against its owner before any source was chosen.
func (q *catchUpQueue) finishedLocked(owner, gated string, ran, answered, failed bool) {
	if view := q.owners[owner]; owner != "" && view != nil {
		view.handed--
	}
	if gatedView := q.gateViewLocked(gated, ran && failed && !answered); gatedView != nil && ran {
		switch {
		case answered:
			gatedView.failing, gatedView.backoff = false, q.cfg.BackoffMin
		case failed:
			if gatedView.failing {
				gatedView.backoff = min(2*gatedView.backoff, q.cfg.BackoffMax)
			}
			gatedView.failing = true
			gatedView.retryAt = q.cfg.Now().Add(gatedView.backoff).UnixNano()
		}
	}
	for _, member := range []string{owner, gated} {
		if view := q.owners[member]; member != "" && view != nil && view.handed == 0 && !view.failing {
			delete(q.owners, member)
		}
	}
}

// gateViewLocked is member's view, made when create says a failing run is about to open its wait;
// nil for no member, or when none exists and none is needed.
func (q *catchUpQueue) gateViewLocked(member string, create bool) *catchUpOwner {
	if member == "" {
		return nil
	}
	view := q.owners[member]
	if view == nil && create {
		view = &catchUpOwner{backoff: q.cfg.BackoffMin}
		q.owners[member] = view
	}
	return view
}

func (q *catchUpQueue) pushAllLocked(entries []*catchUpEntry) {
	for _, entry := range entries {
		q.pushLocked(entry)
	}
}

// pushLocked puts an entry no worker holds on the heap it waits in: the gaps', or the others'.
func (q *catchUpQueue) pushLocked(entry *catchUpEntry) {
	if entry.gap {
		heap.Push(&q.gaps, entry)
		return
	}
	heap.Push(&q.due, entry)
}

// Run is the workers: Workers goroutines that end with ctx. It returns when every one has.
func (q *catchUpQueue) Run(ctx context.Context) {
	var wg sync.WaitGroup
	for range q.cfg.Workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case job := <-q.work:
					q.runOne(ctx, job)
				}
			}
		}()
	}
	wg.Wait()
}

// runOne judges the pair again, runs its catch-up when it still wants one, and either forgets it
// (current, or no longer wanted) or puts it back with the next backoff. A pair handed before its
// owner started failing waits here as Step would have made it wait.
func (q *catchUpQueue) runOne(ctx context.Context, job catchUpJob) {
	entry := job.entry
	q.mu.Lock()
	until, ownerWaits := q.ownerWaitLocked(job.owner, q.cfg.Now().UnixNano(), 1)
	if ownerWaits {
		q.finishedLocked(job.owner, job.owner, false, false, false)
		entry.due = until
		entry.why = whyOwnerSilent
		q.pushLocked(entry)
	}
	q.mu.Unlock()
	if ownerWaits {
		return
	}
	q.mu.Lock()
	gap := entry.gap
	q.mu.Unlock()
	verdict := catchUpRun
	switch {
	case !gap:
		verdict = q.cfg.Check(entry.key)
	case q.cfg.CheckGap != nil:
		verdict = q.cfg.CheckGap(entry.key)
	}
	switch verdict {
	case catchUpDrop:
		q.mu.Lock()
		q.finishedLocked(job.owner, job.owner, false, false, false)
		again := entry.again
		entry.again = false
		q.mu.Unlock()
		if again {
			// A gap offered after the verdict was read (a reset's pull may have made the pair
			// ready since): judge the pair again rather than leave the gap to the next push.
			q.rerun(entry)
			return
		}
		q.forget(entry, false)
		return
	case catchUpWait:
		q.wait(entry, job.owner)
		return
	}
	q.mu.Lock()
	// A gap offered before this point is answered by this run.
	entry.again = false
	q.stats.Started++
	q.stats.Running++
	q.stats.PeakRunning = max(q.stats.PeakRunning, q.stats.Running)
	q.mu.Unlock()
	before := q.applied(entry.key)
	source, err := q.cfg.Run(ctx, entry.key)
	reset := errors.Is(err, ErrResetAndSeed)
	// A gap's run that returns without an error is done, as the gap path's own catch-up was: a
	// nil also means the node owns the pair now or another flight (the handoff's, a reset) holds
	// it, and either answers the gap.
	done := !reset && (q.cfg.Current(entry.key) || (gap && err == nil))
	// The owner answered when the run ended done, applied records, or failed on a peer's refusal:
	// such a run says the owner is slow or the pair is not servable yet, not that the owner is
	// silent, so it neither opens the owner's probe wait nor keeps one open (BUG-0993). The pair's
	// own backoff still grows when it failed.
	gated := cmp.Or(source, job.owner)
	answered := done || before.Less(q.applied(entry.key)) || runAnswered(err, source, job.owner)
	q.mu.Lock()
	q.stats.Running--
	q.finishedLocked(job.owner, gated, true, answered, err != nil && !reset && ctx.Err() == nil)
	again := entry.again
	entry.again = false
	q.mu.Unlock()
	switch {
	case reset:
		// The pair is seeding again; its pull, not a catch-up, brings it back.
		q.forget(entry, false)
	case ctx.Err() != nil:
		// The node is closing: nothing runs again, and the queue goes with the node.
	case again && err == nil:
		// A record past what this run fetched may have gapped meanwhile: run once more, now.
		q.rerun(entry)
	case done:
		q.forget(entry, true)
	default:
		q.requeue(entry, err)
	}
}

// applied is the copy's applied position for key, the zero position when the queue reads none.
func (q *catchUpQueue) applied(key pairKey) cluster.Position {
	if q.cfg.Applied == nil {
		return cluster.Position{}
	}
	return q.cfg.Applied(key)
}

// peerAnswered says whether err carries a peer's answer: an error frame from across the data
// channel, a coded refusal, or a run the source kept answering without records
// (catchUpStallError). Each proves the peer that sent it is alive, as Network.Call counts it; a
// deadline, a dial or a reset connection does not.
func peerAnswered(err error) bool {
	var frame *transport.WireError
	var coded *cluster.Error
	var stalled *catchUpStallError
	return errors.As(err, &frame) || errors.As(err, &coded) || errors.As(err, &stalled)
}

// runAnswered says whether the member a run asked answered it (BUG-1008). With a source chosen the
// run's own error is that source's. Without one the member is the owner, and the error is the
// source choice's, which carries every silent copy's reply: only the owner's own counts, so another
// copy's error frame does not make a silent owner look alive.
func runAnswered(err error, source, owner string) bool {
	var choice *catchUpSourceError
	if source == "" && errors.As(err, &choice) {
		return choice.memberAnswered(owner)
	}
	return peerAnswered(err)
}

// rerun puts back a pair a gap was offered for while its run was out, due now and with its
// backoff left alone: the run did not fail.
func (q *catchUpQueue) rerun(entry *catchUpEntry) {
	q.mu.Lock()
	defer q.mu.Unlock()
	entry.gap = true
	entry.due = q.cfg.Now().UnixNano()
	q.pushLocked(entry)
	q.stats.Retried++
}

func (q *catchUpQueue) forget(entry *catchUpEntry, current bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.entries, entry.key)
	if current {
		q.stats.Current++
	} else {
		q.stats.Dropped++
	}
	if len(q.entries) == 0 {
		q.stats.LastEmptyAt = q.cfg.Now()
	}
}

// wait puts back a pair that did not run because something else holds it for now (a barrier).
// That is not a failed run, so it waits BackoffMin and its backoff is left alone.
func (q *catchUpQueue) wait(entry *catchUpEntry, owner string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.finishedLocked(owner, owner, false, false, false)
	entry.why = whyBarrier
	entry.due = q.cfg.Now().Add(q.cfg.BackoffMin).UnixNano()
	q.pushLocked(entry)
	q.stats.Retried++
}

// requeue puts the pair back after its backoff, which doubles up to BackoffMax. err is the run's
// error: the pair is retried, and the error is kept for Stats rather than reported, because a run
// that fails while a member is silent is the expected path, not news (the BUG-0926).
func (q *catchUpQueue) requeue(entry *catchUpEntry, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	entry.due = q.cfg.Now().Add(entry.backoff).UnixNano()
	entry.backoff = min(2*entry.backoff, q.cfg.BackoffMax)
	entry.why = whyRanNotCurrent
	if err != nil {
		entry.why = whyRunFailed
	}
	q.pushLocked(entry)
	q.stats.Retried++
	if err != nil {
		q.stats.Failed++
		q.stats.LastError = fmt.Sprintf("slot %d of database %d: %v", entry.key.slot, entry.key.db, err)
	}
}

// Stats returns the queue's counters.
func (q *catchUpQueue) Stats() CatchUpQueueStats {
	q.mu.Lock()
	defer q.mu.Unlock()
	stats := q.stats
	stats.Queued = len(q.entries)
	for _, view := range q.owners {
		if view.failing {
			stats.Failing++
		}
	}
	return stats
}

// Behind is how many pairs the queue holds now, waiting or running: the copies not yet proven
// current, the number its progress lines print. describe_node reads it (BUG-1046), so it takes
// the queue's lock and nothing else.
func (q *catchUpQueue) Behind() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.entries)
}

// newCatchUpQueue is the node's copy catch-up queue over its records, its committed table and its
// replicator.
func (n *Node) newCatchUpQueue() *catchUpQueue {
	c := n.cl
	lookups := nodeCatchUpLookups{n: n}
	return newCatchUpQueue(catchUpQueueConfig{
		Workers: catchUpWorkers, StartsPerStep: catchUpStartsPerStep, PerOwner: catchUpPerOwner,
		BackoffMin: catchUpBackoffMin, BackoffMax: catchUpBackoffMax,
		Now: time.Now,
		Owner: func(key pairKey) string {
			owner, _ := n.ownerOf(key.slot, key.db)
			return owner
		},
		Offer:    func(key pairKey) catchUpVerdict { return catchUpVerdictFor(catchUpFactsFrom(lookups, key, false)) },
		Check:    func(key pairKey) catchUpVerdict { return catchUpVerdictFor(catchUpFactsFrom(lookups, key, true)) },
		CheckGap: func(key pairKey) catchUpVerdict { return catchUpGapVerdictFor(catchUpGapFactsFrom(lookups, key)) },
		Note:     c.noteCatchUp,
		Run: func(ctx context.Context, key pairKey) (string, error) {
			ctx, cancel := catchUpRunContext(ctx)
			defer cancel()
			return c.repl.CatchUpAsCopyFrom(ctx, key.slot, key.db)
		},
		Current: func(key pairKey) bool { return c.repl.IsCurrent(key.slot, key.db) },
		Applied: func(key pairKey) cluster.Position { return c.repl.cfg.Pairs.Snapshot(key.slot, key.db).AppliedPos },
	})
}

// catchUpRunContext bounds one queued run, so a run that stops making progress gives its worker
// back.
func catchUpRunContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(ctx, bootTimeout)
}

// catchUpLookups are the questions catchUpFactsFrom asks about one pair; nodeCatchUpLookups answers
// them from the node, a unit test from a table.
type catchUpLookups interface {
	// copySet says whether this node is in the pair's copy set at the committed epoch and whether
	// it owns the pair there.
	copySet(key pairKey) (committedIn, owned bool)
	ready(key pairKey) bool
	joining() bool
	current(key pairKey) bool
	barrier(key pairKey) bool
}

// catchUpFactsFrom gathers what catchUpVerdictFor decides on. The reconcile pass offers every ready
// pair of the target set on every pass, the owned ones included, so the copy-set facts come first
// and a pair they already rule out asks nothing else. A move barrier is looked up only just before
// a run (atRun): the offer runs on the reconcile pass, which has no business taking the handoff's
// lock.
func catchUpFactsFrom(lookups catchUpLookups, key pairKey, atRun bool) catchUpFacts {
	var facts catchUpFacts
	facts.CommittedIn, facts.Owned = lookups.copySet(key)
	if facts.Owned || !facts.CommittedIn {
		return facts
	}
	facts.Ready = lookups.ready(key)
	facts.Joining = lookups.joining()
	facts.Current = lookups.current(key)
	if atRun {
		facts.Barrier = lookups.barrier(key)
	}
	return facts
}

// catchUpGapFactsFrom gathers what catchUpGapVerdictFor decides on, just before a gap's run. The
// owner is a copy, so the copy set's owned answer is the node's ownership; whether the node is in
// the committed copy set otherwise is not asked: a joiner's or a target copy's gap runs.
func catchUpGapFactsFrom(lookups catchUpLookups, key pairKey) catchUpFacts {
	var facts catchUpFacts
	_, facts.Owned = lookups.copySet(key)
	if facts.Owned {
		return facts
	}
	facts.Ready = lookups.ready(key)
	facts.Barrier = lookups.barrier(key)
	return facts
}

// nodeCatchUpLookups answers catchUpLookups from a networked node.
type nodeCatchUpLookups struct{ n *Node }

// copySet reads the committed table, not the reconciler's target set, which includes a joining
// member; the owner is Node.ownerOf's.
func (l nodeCatchUpLookups) copySet(key pairKey) (bool, bool) {
	info, known := l.n.topology.Database(key.db)
	if !known {
		return false, false
	}
	if !isCopy(l.n.topology.Table(), info.RF, key.slot, l.n.cfg.NodeID) {
		return false, false
	}
	owner, ok := l.n.ownerOf(key.slot, key.db)
	return true, ok && owner == l.n.cfg.NodeID
}

// ready reports whether this node admits the pair as a copy for a catch-up: a ready record, or no
// record on a node that is not joining and has observed the committed state (recordSlots.Admits).
// A returned copy with no record of a pair is behind until it has read its owner (L5), not caught
// up because it has no ready record.
func (l nodeCatchUpLookups) ready(key pairKey) bool {
	parts := l.n.cl.seeding.Load()
	return parts != nil && recordSlots{parts: parts}.Admits(key.slot, key.db)
}

func (l nodeCatchUpLookups) joining() bool { return l.n.cl.seeding.Load().joining.Load() }

func (l nodeCatchUpLookups) current(key pairKey) bool {
	return l.n.cl.repl.IsCurrent(key.slot, key.db)
}

func (l nodeCatchUpLookups) barrier(key pairKey) bool {
	return l.n.handoff.barrierOpen(key.slot, key.db)
}

// CatchUpQueueStats returns the counters of this node's copy catch-up queue (BUG-0972 part B).
func (n *Node) CatchUpQueueStats() CatchUpQueueStats {
	if n.cl == nil {
		return CatchUpQueueStats{}
	}
	return n.cl.catchUps.Stats()
}
