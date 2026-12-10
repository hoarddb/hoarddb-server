package wire

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// BUG-0972 part B: the copy's own catch-up queue (fix note test 2.2).

// queueRig is a catchUpQueue over fake facts and a fake runner. facts says what each pair is;
// a pair with no entry is a ready committed copy that is not owned and not current.
type queueRig struct {
	t     *testing.T
	clock *queueClock
	queue *catchUpQueue

	mu      sync.Mutex
	facts   map[pairKey]catchUpFacts
	current map[pairKey]bool
	runs    map[pairKey]int

	inFlight, peak atomic.Int64
	// run is the runner's body; nil returns nil at once.
	run func(ctx context.Context, key pairKey) error
	// source names the member a run read from; nil names none, as a run that chose no source.
	source func(key pairKey) string
	// owner names each pair's owner; nil names none.
	owner func(key pairKey) string
}

func wantedFacts() catchUpFacts {
	return catchUpFacts{Ready: true, CommittedIn: true}
}

func newQueueRig(t *testing.T) *queueRig {
	t.Helper()
	rig := &queueRig{t: t, clock: &queueClock{now: time.Unix(1_000_000, 0)}, facts: map[pairKey]catchUpFacts{},
		current: map[pairKey]bool{}, runs: map[pairKey]int{}}
	factsOf := func(key pairKey, atRun bool) catchUpFacts {
		rig.mu.Lock()
		facts, found := rig.facts[key]
		if !found {
			facts = wantedFacts()
		}
		facts.Current = rig.current[key]
		rig.mu.Unlock()
		if !atRun {
			// As the node's Offer: the barrier is a run-time question.
			facts.Barrier = false
		}
		return facts
	}
	rig.queue = newCatchUpQueue(catchUpQueueConfig{
		Workers: catchUpWorkers, StartsPerStep: catchUpStartsPerStep, BackoffMin: catchUpBackoffMin, BackoffMax: catchUpBackoffMax,
		Now: rig.clock.Now,
		Owner: func(key pairKey) string {
			if rig.owner == nil {
				return ""
			}
			return rig.owner(key)
		},
		Offer: func(key pairKey) catchUpVerdict { return catchUpVerdictFor(factsOf(key, false)) },
		Check: func(key pairKey) catchUpVerdict { return catchUpVerdictFor(factsOf(key, true)) },
		Run: func(ctx context.Context, key pairKey) (string, error) {
			now := rig.inFlight.Add(1)
			defer rig.inFlight.Add(-1)
			for {
				peak := rig.peak.Load()
				if now <= peak || rig.peak.CompareAndSwap(peak, now) {
					break
				}
			}
			rig.mu.Lock()
			rig.runs[key]++
			rig.mu.Unlock()
			source := ""
			if rig.source != nil {
				source = rig.source(key)
			}
			if rig.run != nil {
				return source, rig.run(ctx, key)
			}
			return source, nil
		},
		Current: func(key pairKey) bool {
			rig.mu.Lock()
			defer rig.mu.Unlock()
			return rig.current[key]
		},
	})
	return rig
}

// start runs the workers until the test ends.
func (rig *queueRig) start() {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		rig.queue.Run(ctx)
	}()
	rig.t.Cleanup(func() {
		cancel()
		<-done
	})
}

func (rig *queueRig) runsOf(key pairKey) int {
	rig.mu.Lock()
	defer rig.mu.Unlock()
	return rig.runs[key]
}

// awaitStats polls the queue's counters until cond holds, failing after a generous bound: the
// workers are goroutines, and the conditions below are about counts, not about time.
func (rig *queueRig) awaitStats(what string, cond func(CatchUpQueueStats) bool) CatchUpQueueStats {
	rig.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		stats := rig.queue.Stats()
		if cond(stats) {
			return stats
		}
		if time.Now().After(deadline) {
			rig.t.Fatalf("waiting for %s: stats %+v", what, stats)
		}
		time.Sleep(time.Millisecond)
	}
}

// stepUntil steps the queue, as the supervisor does on every heartbeat, until cond holds.
func (rig *queueRig) stepUntil(what string, cond func(CatchUpQueueStats) bool) CatchUpQueueStats {
	rig.t.Helper()
	return rig.awaitStats(what, func(s CatchUpQueueStats) bool {
		if cond(s) {
			return true
		}
		rig.queue.Step()
		return false
	})
}

// stepAndAwaitRuns steps the queue and waits until every pair the step handed has ended: the queue
// accounts for an ended job once, in Retried, Deferred, Current or Dropped. It is the signal a test
// needs before it moves the fake clock, because a run that ends after the move puts its pair back
// with a backoff measured from the moved time, and that pair is then due at a time the clock never
// reaches again: the wait for it never ends (BUG-1059).
func (rig *queueRig) stepAndAwaitRuns(what string) int {
	rig.t.Helper()
	before := rig.queue.Stats()
	handed := rig.queue.Step()
	rig.awaitStats(what, func(s CatchUpQueueStats) bool {
		ended := (s.Retried - before.Retried) + (s.Deferred - before.Deferred) +
			(s.Current - before.Current) + (s.Dropped - before.Dropped)
		return ended == uint64(handed)
	})
	return handed
}

// TestCatchUpVerdictFor: only a ready pair in this node's committed copy set, not owned, not
// current and not on a joiner, runs; a move barrier only delays it.
// [BREAK: drop the facts.Current case in catchUpVerdictFor]
func TestCatchUpVerdictFor(t *testing.T) {
	wanted := wantedFacts()
	cases := []struct {
		name string
		edit func(*catchUpFacts)
		want catchUpVerdict
	}{
		{"wanted", func(*catchUpFacts) {}, catchUpRun},
		{"current", func(f *catchUpFacts) { f.Current = true }, catchUpDrop},
		{"owned", func(f *catchUpFacts) { f.Owned = true }, catchUpDrop},
		{"not ready", func(f *catchUpFacts) { f.Ready = false }, catchUpDrop},
		{"in the target set only (not committed)", func(f *catchUpFacts) { f.CommittedIn = false }, catchUpDrop},
		{"on a joiner", func(f *catchUpFacts) { f.Joining = true }, catchUpDrop},
		{"a move barrier", func(f *catchUpFacts) { f.Barrier = true }, catchUpWait},
	}
	for _, tc := range cases {
		facts := wanted
		tc.edit(&facts)
		if got := catchUpVerdictFor(facts); got != tc.want {
			t.Errorf("%s: verdict %d, want %d", tc.name, got, tc.want)
		}
	}
}

// TestASinkCatchUpActionOffersAWantedPairOnce: seedSink.Do takes SlotCatchUp for a wanted pair
// into the queue exactly once however often the pass repeats it, and never a current, owned or
// target-only pair. A pair a gap offered first is the same entry: the pass adds nothing for it.
// [BREAK: seedSink.Do drops SlotCatchUp again]
func TestASinkCatchUpActionOffersAWantedPairOnce(t *testing.T) {
	rig := newQueueRig(t)
	wanted, current, owned, targetOnly, gapped := pairKey{1, 7}, pairKey{2, 7}, pairKey{3, 7}, pairKey{4, 7}, pairKey{5, 7}
	rig.current[current] = true
	ownedFacts, targetFacts := wantedFacts(), wantedFacts()
	ownedFacts.Owned, targetFacts.CommittedIn = true, false
	rig.facts[owned], rig.facts[targetOnly] = ownedFacts, targetFacts
	if !rig.queue.OfferGap(gapped) {
		t.Fatal("setup: the gap's offer was refused")
	}
	sink := seedSink{node: &Node{cl: &clusterParts{catchUps: rig.queue}}}
	for range 3 {
		for _, key := range []pairKey{wanted, current, owned, targetOnly, gapped} {
			action := Action{Slot: key.slot, DBID: key.db, SlotAction: machine.SlotAction{Do: machine.SlotCatchUp}}
			if err := sink.Do(action); err != nil {
				t.Fatalf("Do(SlotCatchUp) for slot %d: %v", key.slot, err)
			}
		}
	}
	if stats := rig.queue.Stats(); stats.Offered != 2 || stats.Queued != 2 || stats.Gaps != 1 {
		t.Fatalf("after three passes over five pairs the queue took %d offers (%d gaps) and holds %d pairs, want 2 (1 gap) and 2 (the wanted and the gapped pair)", stats.Offered, stats.Gaps, stats.Queued)
	}
}

// TestAGapOnAQueuedPairRunsItNowUnderTheGapsJudgement is BUG-0991: a pair the reconcile pass
// queued, waiting a backoff after a run that left it behind, is one entry with a gap offered for it.
// The gap makes it due at once, and from then on its run's nil answer is enough to leave the queue.
// [BREAK: leave the queued pair's due time alone in OfferGap]
func TestAGapOnAQueuedPairRunsItNowUnderTheGapsJudgement(t *testing.T) {
	rig := newQueueRig(t)
	rig.start()
	key := pairKey{6, 7}
	rig.queue.Offer(key)
	rig.queue.Step()
	rig.awaitStats("the first run to leave the pair behind", func(s CatchUpQueueStats) bool { return s.Retried == 1 })
	if rig.queue.OfferGap(key) {
		t.Fatal("a gap on a queued pair was taken as a new pair")
	}
	if handed := rig.queue.Step(); handed != 1 {
		t.Fatalf("after the gap the step handed %d pairs without its backoff passing, want the gapped pair", handed)
	}
	stats := rig.awaitStats("the gap's run to end", func(s CatchUpQueueStats) bool { return s.Started == 2 && s.Running == 0 })
	if stats.Queued != 0 || stats.Offered != 1 {
		t.Fatalf("stats %+v: want one offer, and the pair gone after the gap's run returned nil", stats)
	}
}

// TestAGapOfferedWhileItsPairRunsRunsItOnceMore is BUG-0991: a gap offered while the pair's run is
// out may be about a record past what that run fetched, so the pair runs once more after it
// instead of leaving the gap to the next push.
// [BREAK: forget the pair after its run even when a gap was offered during it]
func TestAGapOfferedWhileItsPairRunsRunsItOnceMore(t *testing.T) {
	rig := newQueueRig(t)
	held := make(chan struct{}, 1)
	release := make(chan struct{})
	var first atomic.Bool
	rig.run = func(ctx context.Context, _ pairKey) error {
		if first.CompareAndSwap(false, true) {
			held <- struct{}{}
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		return nil
	}
	rig.start()
	key := pairKey{21, 4}
	rig.queue.OfferGap(key)
	rig.queue.Step()
	<-held
	if rig.queue.OfferGap(key) {
		t.Fatal("a gap on a running pair was taken as a new pair")
	}
	close(release)
	rig.stepUntil("the pair to run again and leave", func(s CatchUpQueueStats) bool { return s.Started == 2 && s.Queued == 0 })
	if runs := rig.runsOf(key); runs != 2 {
		t.Fatalf("the pair ran %d times, want 2", runs)
	}
}

// TestCatchUpGapVerdictFor: a gap's pair runs whatever its current mark and copy-set facts say,
// unless the node owns it or it is not ready; a barrier only delays it.
// [BREAK: drop a gap's pair that is current]
func TestCatchUpGapVerdictFor(t *testing.T) {
	cases := []struct {
		name  string
		facts catchUpFacts
		want  catchUpVerdict
	}{
		{"a ready copy", catchUpFacts{Ready: true}, catchUpRun},
		{"current (the gap cleared it, or a run since)", catchUpFacts{Ready: true, Current: true}, catchUpRun},
		{"on a joiner, outside the committed set", catchUpFacts{Ready: true, Joining: true}, catchUpRun},
		{"owned", catchUpFacts{Ready: true, Owned: true}, catchUpDrop},
		{"not ready", catchUpFacts{}, catchUpDrop},
		{"a move barrier", catchUpFacts{Ready: true, Barrier: true}, catchUpWait},
	}
	for _, tc := range cases {
		if got := catchUpGapVerdictFor(tc.facts); got != tc.want {
			t.Errorf("%s: verdict %d, want %d", tc.name, got, tc.want)
		}
	}
	lookups := &fakeCatchUpLookups{committedIn: true, owned: true, isReady: true}
	if facts := catchUpGapFactsFrom(lookups, pairKey{1, 1}); !facts.Owned || lookups.asked != 0 {
		t.Fatalf("an owned pair: facts %+v after %d lookups, want owned and nothing else asked", facts, lookups.asked)
	}
	lookups = &fakeCatchUpLookups{isReady: true, isBarred: true}
	if facts := catchUpGapFactsFrom(lookups, pairKey{1, 1}); !facts.Ready || !facts.Barrier || facts.Owned {
		t.Fatalf("a ready barred copy outside the committed set: facts %+v, want ready and barred", facts)
	}
}

// TestTheQueueHandsAnOwnerNoMoreRunsThanItsCatchUpLane is BUG-0991: with PerOwner set, a step hands
// one owner no more runs than its catch-up lane has connections, so no worker waits for one and
// times out; the pairs of another owner still go, and the held-back ones go once a run ends.
// [BREAK: ignore PerOwner in Step]
func TestTheQueueHandsAnOwnerNoMoreRunsThanItsCatchUpLane(t *testing.T) {
	rig := newQueueRig(t)
	rig.queue.cfg.PerOwner = catchUpPerOwner
	rig.owner = func(key pairKey) string {
		if key.db == 1 {
			return "a"
		}
		return "b"
	}
	release := make(chan struct{})
	var aInFlight, aPeak atomic.Int64
	rig.run = func(ctx context.Context, key pairKey) error {
		if key.db == 1 {
			now := aInFlight.Add(1)
			defer aInFlight.Add(-1)
			for peak := aPeak.Load(); now > peak && !aPeak.CompareAndSwap(peak, now); peak = aPeak.Load() {
			}
			select {
			case <-release:
			case <-ctx.Done():
			}
		}
		rig.mu.Lock()
		rig.current[key] = true
		rig.mu.Unlock()
		return nil
	}
	rig.start()
	for slot := range uint16(20) {
		rig.queue.OfferGap(pairKey{slot, 1})
	}
	rig.clock.advance(time.Millisecond)
	for slot := range uint16(20) {
		rig.queue.OfferGap(pairKey{slot, 2})
	}
	rig.stepUntil("owner b's pairs to drain beside a's held runs", func(s CatchUpQueueStats) bool { return s.Current == 20 })
	if peak := aPeak.Load(); peak > catchUpPerOwner {
		t.Fatalf("%d runs of one owner were in flight at once, want at most %d", peak, catchUpPerOwner)
	}
	close(release)
	rig.stepUntil("owner a's pairs to drain", func(s CatchUpQueueStats) bool { return s.Queued == 0 })
	if peak := aPeak.Load(); peak > catchUpPerOwner {
		t.Fatalf("%d runs of one owner were in flight at once, want at most %d", peak, catchUpPerOwner)
	}
}

// TestTheQueueWritesAProgressLineAtTheStartAndAtTheEndOfALongCatchUp is BUG-0991 part 3: a queue
// that holds pairs for catchUpNoteAfter writes one line with the count, one a minute after that
// while it still holds them, and one when it is empty; a catch-up that ends sooner writes nothing.
// [BREAK: never call Note]
func TestTheQueueWritesAProgressLineAtTheStartAndAtTheEndOfALongCatchUp(t *testing.T) {
	rig := newQueueRig(t)
	var lines []string
	rig.queue.cfg.Note = func(line string) { lines = append(lines, line) }
	fail := atomic.Bool{}
	fail.Store(true)
	rig.run = func(_ context.Context, key pairKey) error {
		if fail.Load() {
			return errors.New("the owner did not answer")
		}
		rig.mu.Lock()
		rig.current[key] = true
		rig.mu.Unlock()
		return nil
	}
	rig.start()
	// A short episode: a gap caught up at once writes nothing.
	fail.Store(false)
	rig.queue.OfferGap(pairKey{1, 1})
	rig.stepUntil("the lone gap to be caught up", func(s CatchUpQueueStats) bool { return s.Queued == 0 })
	rig.queue.Step()
	if len(lines) != 0 {
		t.Fatalf("a gap caught up at once wrote %q, want nothing", lines)
	}
	fail.Store(true)
	for slot := range uint16(30) {
		rig.queue.OfferGap(pairKey{slot, 2})
	}
	rig.stepUntil("the runs to fail", func(s CatchUpQueueStats) bool { return s.Failed >= 30 })
	rig.clock.advance(catchUpNoteAfter)
	// Every pair this step hands fails, and its backoff is measured from the clock when the run
	// ends: the step's runs are waited for here, before the clock moves again, or a pair put back
	// after the move is due at a time nothing below reaches (BUG-1059).
	if handed := rig.stepAndAwaitRuns("the first line's runs to end"); handed != 30 {
		t.Fatalf("the step after %s handed %d pairs, want 30", catchUpNoteAfter, handed)
	}
	if len(lines) != 1 || !strings.Contains(lines[0], "30 pairs") {
		t.Fatalf("after %s with 30 pairs behind the lines are %q, want one naming 30 pairs", catchUpNoteAfter, lines)
	}
	// The minute's step hands its pairs with the owner answering, so no run of it fails and no
	// pair is due from a time after the last move.
	fail.Store(false)
	rig.clock.advance(catchUpNoteEvery)
	rig.queue.Step()
	if len(lines) != 2 || !strings.Contains(lines[1], "still behind") || !strings.Contains(lines[1], "the owner did not answer") {
		t.Fatalf("a minute later the lines are %q, want a second naming the pairs still behind and the last error", lines)
	}
	rig.stepUntil("the pairs to be caught up", func(s CatchUpQueueStats) bool { return s.Queued == 0 })
	rig.queue.Step()
	if len(lines) != 3 || !strings.Contains(lines[2], "done") || !strings.Contains(lines[2], "30 pairs") {
		t.Fatalf("after the queue emptied the lines are %q, want a third saying 30 pairs are done", lines)
	}
}

// TestTheCatchUpQueueRunsAtMostFourAtOnce: with a runner that blocks, no more than catchUpWorkers
// runs are in flight however many pairs are due and however many steps pass.
// [BREAK: run each handed pair on a goroutine of its own instead of the fixed workers]
func TestTheCatchUpQueueRunsAtMostFourAtOnce(t *testing.T) {
	rig := newQueueRig(t)
	release := make(chan struct{})
	rig.run = func(ctx context.Context, _ pairKey) error {
		select {
		case <-release:
		case <-ctx.Done():
		}
		return nil
	}
	rig.start()
	for slot := range uint16(200) {
		rig.queue.Offer(pairKey{slot, 9})
	}
	if handed := rig.queue.Step(); handed != catchUpStartsPerStep {
		t.Fatalf("the first step handed %d pairs to the workers, want %d", handed, catchUpStartsPerStep)
	}
	rig.awaitStats("every worker to hold a run", func(s CatchUpQueueStats) bool { return s.Running == catchUpWorkers })
	for range 5 {
		rig.queue.Step()
	}
	// Give any extra goroutine the time to start a run it should not: the bound is a count, and
	// this wait only gives a wrong implementation the chance to show itself.
	time.Sleep(50 * time.Millisecond)
	if peak := rig.peak.Load(); peak > catchUpWorkers {
		t.Fatalf("%d runs were in flight at once, want at most %d", peak, catchUpWorkers)
	}
	if stats := rig.queue.Stats(); stats.Running > catchUpWorkers || stats.PeakRunning > catchUpWorkers {
		t.Fatalf("the queue counts %d running (peak %d), want at most %d", stats.Running, stats.PeakRunning, catchUpWorkers)
	}
	close(release)
}

// TestTheCatchUpQueueStartsAtMost64PerStep: a step hands at most catchUpStartsPerStep pairs to
// the workers, so the boot sweep over every copy pair starts at a bounded rate; between steps
// no run starts.
// [BREAK: hand every due pair in Step]
func TestTheCatchUpQueueStartsAtMost64PerStep(t *testing.T) {
	rig := newQueueRig(t)
	rig.run = func(_ context.Context, key pairKey) error {
		rig.mu.Lock()
		rig.current[key] = true
		rig.mu.Unlock()
		return nil
	}
	rig.start()
	for slot := range uint16(3*catchUpStartsPerStep + 10) {
		rig.queue.Offer(pairKey{slot, 9})
	}
	for step := 1; step <= 3; step++ {
		if handed := rig.queue.Step(); handed != catchUpStartsPerStep {
			t.Fatalf("step %d handed %d pairs, want %d", step, handed, catchUpStartsPerStep)
		}
		want := uint64(step * catchUpStartsPerStep)
		rig.awaitStats("the step's runs to finish", func(s CatchUpQueueStats) bool { return s.Current == want })
		time.Sleep(10 * time.Millisecond) // a run started without a step would show here
		if stats := rig.queue.Stats(); stats.Started != want {
			t.Fatalf("after %d steps %d runs started, want %d", step, stats.Started, want)
		}
	}
	if handed := rig.queue.Step(); handed != 10 {
		t.Fatalf("the last step handed %d pairs, want the 10 left", handed)
	}
	rig.awaitStats("the queue to empty", func(s CatchUpQueueStats) bool { return s.Queued == 0 })
}

// TestACatchUpThatReturnsNilButLeavesThePairBehindStaysQueued: a run's nil error is not success
// (Replicator.catchUp returns nil when another flight holds the pair, when the node owns it and
// when the pair was reset mid-chunk). The pair stays queued, runs again after a backoff that
// doubles from catchUpBackoffMin to catchUpBackoffMax, and leaves only once a run leaves it current.
// [BREAK: forget the pair on a nil error in runOne instead of asking Current]
func TestACatchUpThatReturnsNilButLeavesThePairBehindStaysQueued(t *testing.T) {
	rig := newQueueRig(t)
	rig.start()
	key := pairKey{11, 3}
	rig.queue.Offer(key)
	wantBackoffs := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 30 * time.Second, 30 * time.Second}
	for i, backoff := range wantBackoffs {
		if handed := rig.queue.Step(); handed != 1 {
			t.Fatalf("run %d: the step handed %d pairs, want 1", i+1, handed)
		}
		rig.awaitStats("the run to be retried", func(s CatchUpQueueStats) bool { return s.Retried == uint64(i+1) })
		if stats := rig.queue.Stats(); stats.Queued != 1 || stats.Current != 0 {
			t.Fatalf("run %d returned nil with the pair not current, and the queue holds %d pairs (%d current), want it still queued", i+1, stats.Queued, stats.Current)
		}
		rig.clock.advance(backoff - time.Millisecond)
		if handed := rig.queue.Step(); handed != 0 {
			t.Fatalf("run %d: the pair ran again before its %s backoff", i+1, backoff)
		}
		rig.clock.advance(time.Millisecond)
	}
	rig.run = func(_ context.Context, key pairKey) error {
		rig.mu.Lock()
		rig.current[key] = true
		rig.mu.Unlock()
		return nil
	}
	if handed := rig.queue.Step(); handed != 1 {
		t.Fatalf("the last run: the step handed %d pairs, want 1", handed)
	}
	stats := rig.awaitStats("the pair to leave current", func(s CatchUpQueueStats) bool { return s.Queued == 0 })
	if stats.Current != 1 || rig.runsOf(key) != len(wantBackoffs)+1 {
		t.Fatalf("the pair left after %d runs with %d current, want %d runs and 1", rig.runsOf(key), stats.Current, len(wantBackoffs)+1)
	}
}

// TestAFailedCatchUpIsRetriedAndAResetIsForgotten: an error keeps the pair queued and is counted;
// ErrResetAndSeed forgets it (the pair is seeding again, and its pull brings it back).
func TestAFailedCatchUpIsRetriedAndAResetIsForgotten(t *testing.T) {
	rig := newQueueRig(t)
	failing, reset := pairKey{1, 1}, pairKey{2, 1}
	rig.run = func(_ context.Context, key pairKey) error {
		if key == reset {
			return ErrResetAndSeed
		}
		return errors.New("2 of the copies did not answer")
	}
	rig.start()
	rig.queue.Offer(failing)
	rig.queue.Offer(reset)
	rig.queue.Step()
	stats := rig.awaitStats("both runs to end", func(s CatchUpQueueStats) bool { return s.Retried == 1 && s.Dropped == 1 })
	if stats.Queued != 1 || stats.Failed != 1 || stats.LastError == "" {
		t.Fatalf("stats %+v: want the failing pair queued with its error counted, the reset pair gone", stats)
	}
}

// fakeCatchUpLookups answers catchUpLookups from fields and counts the questions past the copy set.
type fakeCatchUpLookups struct {
	committedIn, owned, isReady, isJoining, isCurrent, isBarred bool
	asked                                                       int
}

func (f *fakeCatchUpLookups) copySet(pairKey) (bool, bool) { return f.committedIn, f.owned }
func (f *fakeCatchUpLookups) ready(pairKey) bool           { f.asked++; return f.isReady }
func (f *fakeCatchUpLookups) joining() bool                { f.asked++; return f.isJoining }
func (f *fakeCatchUpLookups) current(pairKey) bool         { f.asked++; return f.isCurrent }
func (f *fakeCatchUpLookups) barrier(pairKey) bool         { f.asked++; return f.isBarred }

// TestCatchUpFactsFromCarriesEveryLookup: each lookup reaches its fact and so the verdict: a pair
// that is not ready, on a joiner, current or (at run time) under a barrier is not run; an owned pair
// or one outside the committed copy set asks nothing past the copy set; the offer never asks for
// the barrier.
// [BREAK: drop the Ready, Joining or Current assignment, or the owned early return, in catchUpFactsFrom]
func TestCatchUpFactsFromCarriesEveryLookup(t *testing.T) {
	key := pairKey{3, 9}
	wanted := func() *fakeCatchUpLookups {
		return &fakeCatchUpLookups{committedIn: true, isReady: true}
	}
	cases := []struct {
		name  string
		edit  func(*fakeCatchUpLookups)
		atRun bool
		want  catchUpVerdict
	}{
		{"wanted, offered", func(*fakeCatchUpLookups) {}, false, catchUpRun},
		{"wanted, at run", func(*fakeCatchUpLookups) {}, true, catchUpRun},
		{"not ready", func(f *fakeCatchUpLookups) { f.isReady = false }, true, catchUpDrop},
		{"on a joiner", func(f *fakeCatchUpLookups) { f.isJoining = true }, true, catchUpDrop},
		{"current", func(f *fakeCatchUpLookups) { f.isCurrent = true }, true, catchUpDrop},
		{"a barrier at run time", func(f *fakeCatchUpLookups) { f.isBarred = true }, true, catchUpWait},
		{"a barrier is not asked at the offer", func(f *fakeCatchUpLookups) { f.isBarred = true }, false, catchUpRun},
	}
	for _, tc := range cases {
		lookups := wanted()
		tc.edit(lookups)
		if got := catchUpVerdictFor(catchUpFactsFrom(lookups, key, tc.atRun)); got != tc.want {
			t.Errorf("%s: verdict %d, want %d", tc.name, got, tc.want)
		}
	}
	for _, tc := range []struct {
		name string
		f    *fakeCatchUpLookups
	}{
		{"owned", &fakeCatchUpLookups{committedIn: true, owned: true, isReady: true}},
		{"outside the committed copy set", &fakeCatchUpLookups{isReady: true}},
	} {
		facts := catchUpFactsFrom(tc.f, key, true)
		if catchUpVerdictFor(facts) != catchUpDrop || tc.f.asked != 0 {
			t.Errorf("%s: verdict %d after %d lookups past the copy set, want a drop after none", tc.name, catchUpVerdictFor(facts), tc.f.asked)
		}
	}
}

// TestTheNodesCopySetIsTheCommittedTables: copySet answers from the committed table, which ranks no
// joining member, and takes the owner as Node.ownerOf does (the first copy that is not down).
// [BREAK: return committedIn true without asking the table, or take the first copy as the owner]
func TestTheNodesCopySetIsTheCommittedTables(t *testing.T) {
	const db = 77
	state := cluster.ClusterState{Epoch: 4, StateSeq: 12, Members: []cluster.Member{
		{ID: "n1", State: cluster.MemberActive}, {ID: "n2", State: cluster.MemberDown}, {ID: "n3", State: cluster.MemberActive}, {ID: "j", State: cluster.MemberJoining},
	}, Databases: []cluster.Database{{Name: "app", ID: db, RF: 2}}}
	table := cluster.BuildTable(state)
	nodeFor := func(id string) nodeCatchUpLookups {
		return nodeCatchUpLookups{n: &Node{cfg: NodeConfig{NodeID: id}, topology: NewClusterTopology(id, c5Source{state: state})}}
	}
	n1 := nodeFor("n1")
	var sawIn, sawOut, sawOwnerBehindDown bool
	for slot := range uint16(8192) {
		copies := table.Copies(slot, 2)
		in := copies[0].ID == "n1" || copies[1].ID == "n1"
		owner, _ := table.Owner(slot, 2)
		committedIn, owned := n1.copySet(pairKey{slot, db})
		if committedIn != in || owned != (in && owner.ID == "n1") {
			t.Fatalf("slot %d (copies %s, %s; owner %s): copySet says in %v owned %v", slot, copies[0].ID, copies[1].ID, owner.ID, committedIn, owned)
		}
		sawIn, sawOut = sawIn || in, sawOut || !in
		if copies[0].ID == "n2" && copies[1].ID == "n1" {
			sawOwnerBehindDown = true
			if !owned {
				t.Fatalf("slot %d: n2 ranks first and is down, so n1 owns it, but copySet says not owned", slot)
			}
		}
	}
	if !sawIn || !sawOut || !sawOwnerBehindDown {
		t.Fatalf("setup: the table never showed one of the cases (in %v, out %v, owner behind a down copy %v)", sawIn, sawOut, sawOwnerBehindDown)
	}
	joiner := nodeFor("j")
	for slot := range uint16(8192) {
		if in, _ := joiner.copySet(pairKey{slot, db}); in {
			t.Fatalf("slot %d: the joining member is in its committed copy set", slot)
		}
	}
	if in, owned := n1.copySet(pairKey{0, db + 1}); in || owned {
		t.Fatal("a database the committed state does not hold is in the copy set")
	}
}

// TestBarrierOpenSaysWhetherAHoldIsOpen: a pair with no handoff state, or one whose barrier holds
// nothing, is not barred; either side of an open barrier is.
// [BREAK: barrierOpen returns false]
func TestBarrierOpenSaysWhetherAHoldIsOpen(t *testing.T) {
	h := &Handoff{pairs: map[pairKey]*handoffPair{
		{1, 5}: {barrier: machine.BarrierPair{Hold: machine.HoldNone}},
		{2, 5}: {barrier: machine.BarrierPair{Hold: machine.HoldAwaiting}},
		{3, 5}: {barrier: machine.BarrierPair{Hold: machine.HoldSending}},
	}}
	for slot, want := range map[uint16]bool{0: false, 1: false, 2: true, 3: true} {
		if got := h.barrierOpen(slot, 5); got != want {
			t.Errorf("slot %d: barrierOpen %v, want %v", slot, got, want)
		}
	}
}

// TestAQueuedRunIsBounded: a queued run carries the gap catch-up's bound, so a run that stops
// making progress gives its worker back.
// [BREAK: catchUpRunContext returns ctx without a deadline]
func TestAQueuedRunIsBounded(t *testing.T) {
	ctx, cancel := catchUpRunContext(context.Background())
	defer cancel()
	deadline, ok := ctx.Deadline()
	if !ok || time.Until(deadline) > bootTimeout {
		t.Fatalf("a queued run's context has deadline %v (set %v), want one within %s", deadline, ok, bootTimeout)
	}
}

// TestAPairUnderABarrierWaitsAndRunsAfterIt: a pair whose barrier is open when its turn comes is not
// run and not forgotten: it waits and runs once the barrier is gone.
// [BREAK: forget the pair on catchUpWait in runOne]
func TestAPairUnderABarrierWaitsAndRunsAfterIt(t *testing.T) {
	rig := newQueueRig(t)
	key := pairKey{8, 2}
	barred := wantedFacts()
	barred.Barrier = true
	rig.facts[key] = barred
	rig.start()
	rig.queue.Offer(key)
	rig.queue.Step()
	rig.awaitStats("the barred pair to be put back", func(s CatchUpQueueStats) bool { return s.Retried == 1 })
	if stats := rig.queue.Stats(); stats.Queued != 1 || rig.runsOf(key) != 0 {
		t.Fatalf("under an open barrier the pair ran %d times and the queue holds %d pairs, want 0 runs and the pair kept", rig.runsOf(key), stats.Queued)
	}
	rig.mu.Lock()
	delete(rig.facts, key)
	rig.mu.Unlock()
	rig.clock.advance(catchUpBackoffMax)
	rig.queue.Step()
	rig.awaitStats("the pair to run once the barrier is gone", func(s CatchUpQueueStats) bool { return s.Started == 1 })
}

// TestAWaitIsNotAFailedRun: a pair put back because a barrier is open did not fail, so it waits catchUpBackoffMin each time and its backoff does not grow: once it runs
// and stays behind, it waits catchUpBackoffMin, as after its first run.
// [BREAK: double the backoff when a pair waits]
func TestAWaitIsNotAFailedRun(t *testing.T) {
	rig := newQueueRig(t)
	barredKey, heldKey := pairKey{9, 2}, pairKey{10, 2}
	barred := wantedFacts()
	barred.Barrier = true
	rig.facts[barredKey], rig.facts[heldKey] = barred, barred
	rig.start()
	rig.queue.Offer(barredKey)
	rig.queue.Offer(heldKey)
	for wait := 1; wait <= 4; wait++ {
		if handed := rig.queue.Step(); handed != 2 {
			t.Fatalf("wait %d: the step handed %d pairs, want both waiting pairs after %s", wait, handed, catchUpBackoffMin)
		}
		rig.awaitStats("both pairs to be put back", func(s CatchUpQueueStats) bool { return s.Retried == uint64(2*wait) })
		rig.clock.advance(catchUpBackoffMin)
	}
	rig.mu.Lock()
	delete(rig.facts, barredKey)
	rig.mu.Unlock()
	rig.queue.Step()
	rig.awaitStats("the barred pair to run and stay behind", func(s CatchUpQueueStats) bool { return s.Started == 1 && s.Retried == 10 })
	rig.clock.advance(catchUpBackoffMin)
	if handed := rig.queue.Step(); handed != 2 {
		t.Fatalf("after its first run the formerly barred pair was not due again after %s (the step handed %d)", catchUpBackoffMin, handed)
	}
}

// TestASilentOwnerDoesNotHoldUpTheOtherOwnersPairs: while one owner does not answer (each run of its
// pairs blocks a worker until it fails, as a silent member costs linkCallTimeout), the pairs of a
// healthy owner keep draining: after the silent owner's first failures its pairs wait, and at most one
// of them runs at a time as a probe. Once a probe succeeds the rest of its pairs run again.
// [BREAK: hand and run a failing owner's pairs like any other]
func TestASilentOwnerDoesNotHoldUpTheOtherOwnersPairs(t *testing.T) {
	rig := newQueueRig(t)
	rig.owner = func(key pairKey) string {
		if key.db == 1 {
			return "silent"
		}
		return "healthy"
	}
	gate := make(chan struct{})
	var healed atomic.Bool
	var silentRuns, silentInFlight, silentPeak atomic.Int64
	rig.run = func(ctx context.Context, key pairKey) error {
		if key.db == 1 {
			silentRuns.Add(1)
			now := silentInFlight.Add(1)
			defer silentInFlight.Add(-1)
			for peak := silentPeak.Load(); now > peak && !silentPeak.CompareAndSwap(peak, now); peak = silentPeak.Load() {
			}
			select {
			case <-gate:
			case <-ctx.Done():
				return ctx.Err()
			}
			if !healed.Load() {
				return errors.New("1 of the copies did not answer")
			}
		}
		rig.mu.Lock()
		rig.current[key] = true
		rig.mu.Unlock()
		return nil
	}
	rig.start()
	const silentPairs, healthyPairs = 8, 100
	for slot := range uint16(silentPairs) {
		rig.queue.Offer(pairKey{slot, 1})
	}
	rig.clock.advance(time.Millisecond) // the silent pairs come first
	for slot := range uint16(healthyPairs) {
		rig.queue.Offer(pairKey{slot, 2})
	}
	rig.queue.Step()
	// The first four silent runs hold every worker until they fail.
	rig.awaitStats("every worker to sit on a silent pair", func(s CatchUpQueueStats) bool { return s.Running == catchUpWorkers })
	for range catchUpWorkers {
		gate <- struct{}{}
	}
	stats := rig.stepUntil("the healthy owner's pairs to drain while the other owner is silent", func(s CatchUpQueueStats) bool { return s.Current == healthyPairs })
	if runs := silentRuns.Load(); runs != catchUpWorkers {
		t.Fatalf("the silent owner's pairs ran %d times before its next probe was due, want only the %d first runs; stats %+v", runs, catchUpWorkers, stats)
	}
	// The probe: one silent pair at a time once its owner's retry is due.
	rig.clock.advance(catchUpBackoffMax)
	rig.stepUntil("the probe to start", func(s CatchUpQueueStats) bool { return s.Running == 1 })
	for range 5 {
		rig.queue.Step()
	}
	time.Sleep(20 * time.Millisecond) // a second probe would start here
	if peak := silentPeak.Load(); silentInFlight.Load() != 1 || peak > catchUpWorkers {
		t.Fatalf("%d of the silent owner's pairs run at once while it is failing, want 1 probe", silentInFlight.Load())
	}
	healed.Store(true)
	gate <- struct{}{}
	rig.awaitStats("the probe to succeed", func(s CatchUpQueueStats) bool { return s.Current == healthyPairs+1 })
	close(gate)
	rig.clock.advance(catchUpBackoffMax)
	rig.stepUntil("the silent owner's other pairs to run after the probe succeeded", func(s CatchUpQueueStats) bool { return s.Queued == 0 })
}

// TestAGapRunsAheadOfTheBootSweep is BUG-1005: after a boot every ready copy pair is queued, due
// at the time it was offered, and the sweep drains at the owners' lane bound. A copy that sees a
// gap while the sweep is still queued missed a record, and the pair's writes are acknowledged
// without it until its catch-up runs; a quiet pair of the sweep misses nothing. So the gap's pair
// is handed by the next step, ahead of the sweep, both when the gap brings a new pair and when its
// pair is one the sweep already holds.
// [BREAK: push a gap's pair on the sweep's heap in OfferGap]
func TestAGapRunsAheadOfTheBootSweep(t *testing.T) {
	rig := newQueueRig(t)
	rig.run = func(_ context.Context, key pairKey) error {
		rig.mu.Lock()
		rig.current[key] = true
		rig.mu.Unlock()
		return nil
	}
	rig.start()
	const sweepPairs = 3 * catchUpStartsPerStep
	for slot := range uint16(sweepPairs) {
		rig.queue.Offer(pairKey{slot, 9})
	}
	rig.clock.advance(time.Second) // the gaps come after the sweep was queued
	sweptAndGapped, newlyGapped := pairKey{sweepPairs - 1, 9}, pairKey{7, 10}
	if rig.queue.OfferGap(sweptAndGapped) {
		t.Fatal("a gap on a pair the sweep holds was taken as a new pair")
	}
	if !rig.queue.OfferGap(newlyGapped) {
		t.Fatal("a gap on a pair the queue does not hold was not taken")
	}
	if handed := rig.queue.Step(); handed != catchUpStartsPerStep {
		t.Fatalf("the step handed %d pairs, want %d", handed, catchUpStartsPerStep)
	}
	stats := rig.awaitStats("the step's runs to finish", func(s CatchUpQueueStats) bool { return s.Started == catchUpStartsPerStep && s.Running == 0 })
	for _, gapped := range []pairKey{sweptAndGapped, newlyGapped} {
		if runs := rig.runsOf(gapped); runs != 1 {
			t.Errorf("slot %d of database %d saw a gap and ran %d times in the first step, behind %d quiet pairs of the boot sweep; want it run first. stats %+v",
				gapped.slot, gapped.db, runs, sweepPairs, stats)
		}
	}
}
