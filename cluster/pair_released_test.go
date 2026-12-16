package cluster

import (
	"fmt"
	"sync"
	"testing"
)

// The flag bits of write path Formats 1, as cluster/wire names them (flagSending and the rest).
// The cluster package does not own them; the node passes the two masks in (SetReleaseMasks), and
// these mirror what it passes.
const (
	testFlagSending      uint8 = 1 << 0
	testFlagAwaiting     uint8 = 1 << 1
	testFlagReplayNeeded uint8 = 1 << 2
	testFlagReplayed     uint8 = 1 << 3
	testFlagStopProved   uint8 = 1 << 4
	testFlagBootReplay   uint8 = 1 << 6

	testHoldMask  = testFlagAwaiting | testFlagSending | testFlagReplayNeeded | testFlagBootReplay
	testCleanMask = testFlagReplayed | testFlagStopProved
)

func newReleaseCountingSet() *PairSet {
	set := &PairSet{}
	set.SetReleaseMasks(testHoldMask, testCleanMask)
	return set
}

// TestReleasedBumpsBeforeTheViewIsStored pins the order of online dump spec 5.2: publish bumps the
// release count before it stores the view, so a reader that loads the view and then the count
// never sees a released view with the old count.
func TestReleasedBumpsBeforeTheViewIsStored(t *testing.T) {
	t.Run("the seam sees the bump and the old view", func(t *testing.T) {
		set := newReleaseCountingSet()
		set.With(5, 9, func(p *Pair) { p.Flags = testFlagAwaiting })
		var seen []string
		hook := func() {
			count, last := set.Released()
			set.mu.RLock()
			entry := set.pairs[pairKey{slot: 5, db: 9}]
			set.mu.RUnlock()
			// publish holds viewMu here and this goroutine is its holder, so view is read directly.
			seen = append(seen, "ran")
			if count != 1 || last != (PairKey{Slot: 5, DB: 9}) {
				t.Errorf("between the bump and the view store: Released() = (%d, %+v), want (1, {5 9}): the bump must come first", count, last)
			}
			if entry.view.Flags&testFlagAwaiting == 0 {
				t.Errorf("between the bump and the view store the stored view already has the hold cleared: the view was stored before the bump")
			}
		}
		pairPublishBetweenBumpAndStore.Store(&hook)
		defer pairPublishBetweenBumpAndStore.Store(nil)
		set.With(5, 9, func(p *Pair) { p.Flags = testCleanMask })
		if len(seen) != 1 {
			t.Fatalf("the seam ran %d times on one release, want once", len(seen))
		}
		if view := set.ReadView(5, 9); view.Flags != testCleanMask {
			t.Fatalf("after publish the view is %+v, want the clean flags", view)
		}
	})

	t.Run("a concurrent reader never sees a released view with the old count", func(t *testing.T) {
		set := newReleaseCountingSet()
		const rounds = 10_000
		done := make(chan struct{})
		var reader sync.WaitGroup
		reader.Add(1)
		var violations int
		var firstViolation string
		go func() {
			defer reader.Done()
			for {
				select {
				case <-done:
					return
				default:
				}
				view := set.ReadView(1, 1)
				count, _ := set.Released()
				// A cleared view carries, in AppendedSeq, the number of releases it completes.
				if view.Flags&testFlagAwaiting == 0 && view.AppendedSeq > count {
					violations++
					if firstViolation == "" {
						firstViolation = fmt.Sprintf("release %d's view read with count %d", view.AppendedSeq, count)
					}
				}
			}
		}()
		for round := range uint64(rounds) {
			set.With(1, 1, func(p *Pair) { p.Flags = testFlagAwaiting })
			set.With(1, 1, func(p *Pair) {
				p.Flags = testCleanMask
				p.AppendedSeq = round + 1
			})
		}
		close(done)
		reader.Wait()
		if violations > 0 {
			t.Fatalf("%d reads saw a released view with a count that had not moved yet (%s): the view was stored before the bump", violations, firstViolation)
		}
		if count, _ := set.Released(); count != rounds {
			t.Fatalf("Released count after %d releases = %d", rounds, count)
		}
	})
}

// TestReleasedCountsHoldAndResetExits pins which publishes move the release count (online dump
// spec 5.2): a hold exit and a reset exit do, through every publishing path; setting a hold, a
// write with the flags unchanged and Acquire's mark of a zero pair do not.
func TestReleasedCountsHoldAndResetExits(t *testing.T) {
	set := newReleaseCountingSet()
	expect := func(step string, wantCount uint64, wantLast PairKey) {
		t.Helper()
		count, last := set.Released()
		if count != wantCount || last != wantLast {
			t.Fatalf("%s: Released() = (%d, %+v), want (%d, %+v)", step, count, last, wantCount, wantLast)
		}
	}
	expect("a fresh set", 0, PairKey{})

	set.With(10, 1, func(p *Pair) { p.Flags = testFlagAwaiting })
	expect("setting awaiting on a new pair", 0, PairKey{})
	set.With(10, 1, func(p *Pair) { p.Flags = testCleanMask })
	expect("clearing awaiting", 1, PairKey{Slot: 10, DB: 1})

	set.With(10, 1, func(p *Pair) { p.AppendedSeq++; p.Ordinal++ })
	expect("a write's publish with the flags unchanged", 1, PairKey{Slot: 10, DB: 1})

	set.With(11, 2, func(p *Pair) { p.Flags |= testFlagReplayed | testFlagStopProved })
	expect("Acquire's mark of a zero pair", 1, PairKey{Slot: 10, DB: 1})
	set.With(11, 2, func(p *Pair) { *p = Pair{} })
	expect("a flag-clean view replaced by the zero Pair (the reset)", 2, PairKey{Slot: 11, DB: 2})
	set.With(11, 2, func(p *Pair) { p.Flags = testCleanMask })
	expect("marking the reset pair clean again", 2, PairKey{Slot: 11, DB: 2})

	if !set.WithHeld(10, 1, func(p *Pair) { p.Flags |= testFlagSending }) {
		t.Fatal("WithHeld did not find a held pair")
	}
	expect("setting sending through WithHeld", 2, PairKey{Slot: 11, DB: 2})
	set.WithHeld(10, 1, func(p *Pair) { p.Flags &^= testFlagSending })
	expect("clearing sending through WithHeld", 3, PairKey{Slot: 10, DB: 1})

	set.With(12, 3, func(p *Pair) { p.Flags = testFlagReplayNeeded | testFlagBootReplay })
	expect("setting a boot replay", 3, PairKey{Slot: 10, DB: 1})
	set.With(12, 3, func(p *Pair) { p.Flags = testFlagReplayNeeded })
	expect("clearing one of two hold flags", 3, PairKey{Slot: 10, DB: 1})
	ref := set.WithPipeline(12, 3, func(p *Pair, _ *Pipeline) bool {
		p.Flags = testCleanMask
		return true
	})
	expect("clearing the last hold flag through WithPipeline", 4, PairKey{Slot: 12, DB: 3})
	ref.With(func(p *Pair, _ *Pipeline) { p.Flags |= testFlagAwaiting })
	expect("setting awaiting through PipelineRef.With", 4, PairKey{Slot: 12, DB: 3})
	ref.With(func(p *Pair, _ *Pipeline) { p.Flags &^= testFlagAwaiting })
	expect("clearing awaiting through PipelineRef.With", 5, PairKey{Slot: 12, DB: 3})

	set.With(13, 4, func(p *Pair) { p.Flags = testCleanMask | testFlagAwaiting })
	expect("a held pair carrying the clean marks", 5, PairKey{Slot: 12, DB: 3})
	set.With(13, 4, func(p *Pair) { *p = Pair{} })
	expect("a held pair reset to zero (a hold exit)", 6, PairKey{Slot: 13, DB: 4})
}

// TestReleasedCountsNothingWithoutMasks pins that a set the node never gave masks to counts
// nothing: every test PairSet built as a zero value keeps its old behaviour.
func TestReleasedCountsNothingWithoutMasks(t *testing.T) {
	var set PairSet
	set.With(1, 1, func(p *Pair) { p.Flags = testFlagAwaiting })
	set.With(1, 1, func(p *Pair) { p.Flags = testCleanMask })
	set.With(1, 1, func(p *Pair) { *p = Pair{} })
	if count, last := set.Released(); count != 0 || last != (PairKey{}) {
		t.Fatalf("a set without masks counted a release: (%d, %+v)", count, last)
	}
}
