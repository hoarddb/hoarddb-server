package wire

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// The copy's own catch-up (BUG-0972 part B, the slot machine's T5 seam).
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

// catchUpVerdictFor decides from facts. A pair a gap's catch-up (Node.startCatchUp) holds is not
// a fact here: it is taken into the queue, and the run's claim puts it back until the gap's catch-up
// has ended, since nothing else offers it again before the next committed state change. A pair outside the committed copy set is the reconciler's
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

// catchUpQueueConfig wires a catchUpQueue. Every function field is required.
type catchUpQueueConfig struct {
	Workers       int
	StartsPerStep int
	BackoffMin    time.Duration
	BackoffMax    time.Duration
	Now           func() time.Time
	// Owner names the pair's owner, "" when it is not known; a run that fails puts every pair of
	// that owner behind a probe (catchUpOwner).
	Owner func(key pairKey) string
	// Offer judges a pair when the reconcile pass offers it; Check judges it again just before
	// its run, where it may also say wait.
	Offer func(key pairKey) catchUpVerdict
	Check func(key pairKey) catchUpVerdict
	// Claim takes the pair for the run so a gap's catch-up does not start beside it, and Release
	// gives it back; Claim false means a gap's catch-up holds the pair now.
	Claim   func(key pairKey) bool
	Release func(key pairKey)
	// Run is the catch-up itself (Replicator.CatchUpAsCopy); Current says whether it left the
	// pair current (Replicator.IsCurrent).
	Run     func(ctx context.Context, key pairKey) error
	Current func(key pairKey) bool
}

// catchUpEntry is one queued pair: 40 bytes, plus its map slot. due is in Unix nanoseconds (a
// time.Time would add 16 bytes per pair to a queue that holds every copy pair after a boot); index
// is its place in the due heap, -1 while a worker has it.
type catchUpEntry struct {
	key     pairKey
	due     int64
	backoff time.Duration
	index   int
}

// catchUpDue is the heap of queued entries, the earliest due first.
type catchUpDue []*catchUpEntry

func (d catchUpDue) Len() int           { return len(d) }
func (d catchUpDue) Less(i, j int) bool { return d[i].due < d[j].due }
func (d catchUpDue) Swap(i, j int) {
	d[i], d[j] = d[j], d[i]
	d[i].index, d[j].index = i, j
}
func (d *catchUpDue) Push(x any) {
	entry := x.(*catchUpEntry)
	entry.index = len(*d)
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
	Queued      int    // pairs in the queue now, waiting or running
	Running     int    // runs in flight now
	PeakRunning int    // the most runs ever in flight at once
	Started     uint64 // runs started
	Current     uint64 // runs after which the pair was current (it left the queue)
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
// pair whose owner does not answer costs a worker linkCallTimeout before it fails (the BUG-0926
// guard), so once one run of an owner's pair fails, that owner's pairs wait: until retryAt none is
// handed, and from then on one at a time, as a probe, until a run of one leaves it current. A silent
// member that is not committed down therefore holds at most one worker, and the pairs of every
// other owner keep draining. The view lives while a pair of the owner is handed or the owner is
// failing: at most one per member.
type catchUpOwner struct {
	handed  int // pairs of this owner handed to the workers and not finished
	failing bool
	backoff time.Duration
	retryAt int64 // Unix nanoseconds
}

// catchUpQueue runs copy catch-ups for the pairs the reconcile pass offers, deduplicated per pair,
// at most Workers at once and at most StartsPerStep started per supervisor step.
type catchUpQueue struct {
	cfg  catchUpQueueConfig
	work chan catchUpJob

	mu      sync.Mutex
	entries map[pairKey]*catchUpEntry
	due     catchUpDue
	owners  map[string]*catchUpOwner
	stats   CatchUpQueueStats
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

// Step hands the workers the pairs that are due, at most StartsPerStep and no more than the work
// channel has room for, so a step never blocks. A due pair whose owner is failing and not yet due
// for a probe, or already has one out, is put back instead (at most catchUpDefersPerStep per step).
// The supervisor calls Step once per step.
func (q *catchUpQueue) Step() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.cfg.Now().UnixNano()
	handed := 0
	var deferred []*catchUpEntry
	defer func() { q.pushAllLocked(deferred) }()
	for handed < q.cfg.StartsPerStep && len(q.due) > 0 && q.due[0].due <= now && len(deferred) < catchUpDefersPerStep {
		entry := q.due[0]
		owner := q.cfg.Owner(entry.key)
		if until, wait := q.ownerWaitLocked(owner, now, 0); wait {
			heap.Pop(&q.due)
			entry.due = until
			deferred = append(deferred, entry)
			continue
		}
		select {
		case q.work <- catchUpJob{entry: entry, owner: owner}:
			heap.Pop(&q.due)
			q.handOutLocked(owner)
			handed++
		default:
			return handed
		}
	}
	return handed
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

// finishedLocked ends a handed pair of owner: ran says a run took place, current and failed how it
// ended. A failed run opens the owner's wait, or doubles it while it stays failing; a run that left
// its pair current closes it.
func (q *catchUpQueue) finishedLocked(owner string, ran, current, failed bool) {
	view := q.owners[owner]
	if owner == "" || view == nil {
		return
	}
	view.handed--
	switch {
	case ran && current:
		view.failing, view.backoff = false, q.cfg.BackoffMin
	case ran && failed:
		if view.failing {
			view.backoff = min(2*view.backoff, q.cfg.BackoffMax)
		}
		view.failing = true
		view.retryAt = q.cfg.Now().Add(view.backoff).UnixNano()
	}
	if view.handed == 0 && !view.failing {
		delete(q.owners, owner)
	}
}

func (q *catchUpQueue) pushAllLocked(entries []*catchUpEntry) {
	for _, entry := range entries {
		heap.Push(&q.due, entry)
	}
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
		q.finishedLocked(job.owner, false, false, false)
		entry.due = until
		heap.Push(&q.due, entry)
	}
	q.mu.Unlock()
	if ownerWaits {
		return
	}
	switch q.cfg.Check(entry.key) {
	case catchUpDrop:
		q.mu.Lock()
		q.finishedLocked(job.owner, false, false, false)
		q.mu.Unlock()
		q.forget(entry, false)
		return
	case catchUpWait:
		q.wait(entry, job.owner)
		return
	}
	if !q.cfg.Claim(entry.key) {
		// A gap's catch-up holds the pair; look again after it.
		q.wait(entry, job.owner)
		return
	}
	q.mu.Lock()
	q.stats.Started++
	q.stats.Running++
	q.stats.PeakRunning = max(q.stats.PeakRunning, q.stats.Running)
	q.mu.Unlock()
	err := q.cfg.Run(ctx, entry.key)
	q.cfg.Release(entry.key)
	reset := errors.Is(err, ErrResetAndSeed)
	current := !reset && q.cfg.Current(entry.key)
	q.mu.Lock()
	q.stats.Running--
	q.finishedLocked(job.owner, true, current, err != nil && !reset && ctx.Err() == nil)
	q.mu.Unlock()
	switch {
	case reset:
		// The pair is seeding again; its pull, not a catch-up, brings it back.
		q.forget(entry, false)
	case current:
		q.forget(entry, true)
	case ctx.Err() != nil:
		// The node is closing: nothing runs again, and the queue goes with the node.
	default:
		q.requeue(entry, err)
	}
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

// wait puts back a pair that did not run because something else holds it for now (a barrier, a
// gap's catch-up). That is not a failed run, so it waits BackoffMin and its backoff is left alone.
func (q *catchUpQueue) wait(entry *catchUpEntry, owner string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.finishedLocked(owner, false, false, false)
	entry.due = q.cfg.Now().Add(q.cfg.BackoffMin).UnixNano()
	heap.Push(&q.due, entry)
	q.stats.Retried++
}

// requeue puts the pair back after its backoff, which doubles up to BackoffMax. err is the run's
// error: the pair is retried, and the error is kept for Stats rather than reported, because a run
// that fails while a member is silent is the expected path, not news (the BUG-0926 guard).
func (q *catchUpQueue) requeue(entry *catchUpEntry, err error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	entry.due = q.cfg.Now().Add(entry.backoff).UnixNano()
	entry.backoff = min(2*entry.backoff, q.cfg.BackoffMax)
	heap.Push(&q.due, entry)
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

// newCatchUpQueue is the node's copy catch-up queue over its records, its committed table, its
// replicator and the gap catch-ups' running set.
func (n *Node) newCatchUpQueue() *catchUpQueue {
	c := n.cl
	lookups := nodeCatchUpLookups{n: n}
	return newCatchUpQueue(catchUpQueueConfig{
		Workers: catchUpWorkers, StartsPerStep: catchUpStartsPerStep, BackoffMin: catchUpBackoffMin, BackoffMax: catchUpBackoffMax,
		Now: time.Now,
		Owner: func(key pairKey) string {
			owner, _ := n.ownerOf(key.slot, key.db)
			return owner
		},
		Offer:   func(key pairKey) catchUpVerdict { return catchUpVerdictFor(catchUpFactsFrom(lookups, key, false)) },
		Check:   func(key pairKey) catchUpVerdict { return catchUpVerdictFor(catchUpFactsFrom(lookups, key, true)) },
		Claim:   c.claimCatchUpRun,
		Release: c.releaseCatchUpRun,
		Run: func(ctx context.Context, key pairKey) error {
			ctx, cancel := catchUpRunContext(ctx)
			defer cancel()
			return c.repl.CatchUpAsCopy(ctx, key.slot, key.db)
		},
		Current: func(key pairKey) bool { return c.repl.IsCurrent(key.slot, key.db) },
	})
}

// catchUpRunContext bounds one queued run as a gap's catch-up is bounded (Node.startCatchUp), so a
// run that stops making progress gives its worker back.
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

func (l nodeCatchUpLookups) ready(key pairKey) bool {
	record, found := l.n.cl.seeding.Load().recon.Record(key.slot, key.db)
	return found && record.State == machine.SeedReady
}

func (l nodeCatchUpLookups) joining() bool { return l.n.cl.seeding.Load().joining.Load() }

func (l nodeCatchUpLookups) current(key pairKey) bool {
	return l.n.cl.repl.IsCurrent(key.slot, key.db)
}

func (l nodeCatchUpLookups) barrier(key pairKey) bool {
	return l.n.handoff.barrierOpen(key.slot, key.db)
}

// claimCatchUpRun takes the pair in the gap catch-ups' running set (Node.startCatchUp), so the
// queue and a gap never run one pair's copy catch-up together; false when one holds it already.
func (c *clusterParts) claimCatchUpRun(key pairKey) bool {
	c.catching.Lock()
	defer c.catching.Unlock()
	if _, busy := c.running[key]; busy {
		return false
	}
	c.running[key] = struct{}{}
	return true
}

func (c *clusterParts) releaseCatchUpRun(key pairKey) {
	c.catching.Lock()
	delete(c.running, key)
	c.catching.Unlock()
}

// CatchUpQueueStats returns the counters of this node's copy catch-up queue (BUG-0972 part B).
func (n *Node) CatchUpQueueStats() CatchUpQueueStats {
	if n.cl == nil {
		return CatchUpQueueStats{}
	}
	return n.cl.catchUps.Stats()
}
