package wire

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// BUG-0991: the gap path (Node.startCatchUp, a copy that saw a skipped position) after a restart of
// every member. These tests stand in for a multi-process restart test: a
// node whose replicator catches up from a real source over a stub link, and whose gap path is
// offered every gapped pair at once.

// gapRig is a node with a replicator, a copy catch-up queue on a test clock and the gap path, with
// the catch-up requests counted as they reach the source.
type gapRig struct {
	t      *testing.T
	source *u32Node
	copy   *u32Node
	node   *Node
	queue  *catchUpQueue
	clock  *queueClock

	inFlight, peak atomic.Int64
	reported       atomic.Int64
	mu             sync.Mutex
	lastReported   error
}

func newGapRig(t *testing.T, sourceCfg func(*ReplicatorConfig)) *gapRig {
	t.Helper()
	rig := &gapRig{t: t, clock: &queueClock{now: time.Unix(1_000_000, 0)}}
	rig.source = newU32Node(t, "source", sourceCfg)
	rig.copy = newU32Node(t, "copy", nil)
	rig.copy.catchUpFrom(rig.source, rig.source)
	rep := rig.copy.rep
	parts := &clusterParts{repl: rep, opts: ClusterOptions{OnError: func(err error) {
		rig.reported.Add(1)
		rig.mu.Lock()
		rig.lastReported = err
		rig.mu.Unlock()
	}}}
	parts.ctx, parts.cancel = context.WithCancel(context.Background())
	rig.queue = newCatchUpQueue(catchUpQueueConfig{
		Workers: catchUpWorkers, StartsPerStep: catchUpStartsPerStep, BackoffMin: catchUpBackoffMin, BackoffMax: catchUpBackoffMax,
		Now:   rig.clock.Now,
		Owner: func(pairKey) string { return "source" },
		// The reconcile pass is not part of these tests: only the gap path offers.
		Offer: func(pairKey) catchUpVerdict { return catchUpDrop },
		Check: func(pairKey) catchUpVerdict { return catchUpRun },
		Run: func(ctx context.Context, key pairKey) (string, error) {
			ctx, cancel := catchUpRunContext(ctx)
			defer cancel()
			return rep.CatchUpAsCopyFrom(ctx, key.slot, key.db)
		},
		Current: func(key pairKey) bool { return rep.IsCurrent(key.slot, key.db) },
	})
	parts.catchUps = rig.queue
	rig.node = &Node{cl: parts}
	done := make(chan struct{})
	go func() {
		defer close(done)
		rig.queue.Run(parts.ctx)
	}()
	t.Cleanup(func() {
		parts.cancel()
		<-done
		// Whatever the gap path started ends with the node's context; wait for it before the
		// replicators' stores close.
		deadline := time.Now().Add(10 * time.Second)
		for rig.inFlight.Load() > 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
	})
	return rig
}

// gate makes every catch-up request wait at the source until release is closed, counting the
// requests in flight; fail, when set, may refuse a request before it waits.
func (rig *gapRig) gate(release <-chan struct{}, fail func(req CatchUpRequest) error) {
	rig.copy.link.mu.Lock()
	defer rig.copy.link.mu.Unlock()
	rig.copy.link.beforeCatchUp = func(ctx context.Context, req CatchUpRequest) error {
		now := rig.inFlight.Add(1)
		defer rig.inFlight.Add(-1)
		for peak := rig.peak.Load(); now > peak && !rig.peak.CompareAndSwap(peak, now); peak = rig.peak.Load() {
		}
		if fail != nil {
			if err := fail(req); err != nil {
				return err
			}
		}
		if release == nil {
			return nil
		}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

// stepUntil steps the queue, as the supervisor does on every heartbeat, until cond holds or the
// bound passes.
func (rig *gapRig) stepUntil(what string, bound time.Duration, cond func() bool) {
	rig.t.Helper()
	deadline := time.Now().Add(bound)
	for !cond() {
		if time.Now().After(deadline) {
			rig.t.Fatalf("waiting for %s: queue %+v, %d requests in flight (peak %d), %d errors reported", what, rig.queue.Stats(), rig.inFlight.Load(), rig.peak.Load(), rig.reported.Load())
		}
		rig.queue.Step()
		time.Sleep(time.Millisecond)
	}
}

// TestARestartOfEveryMemberDoesNotStartMoreCatchUpsThanTheBound is BUG-0991. After a restart of
// every member a copy sees a gap on a large share of its pairs at once. The gap path must not start
// a catch-up per pair: the catch-ups in flight stay within the queue's worker bound however many
// pairs gapped, every pair still catches up, and a request that waits is not an error to report.
// [BREAK: start a goroutine per gapped pair in Node.startCatchUp]
func TestARestartOfEveryMemberDoesNotStartMoreCatchUpsThanTheBound(t *testing.T) {
	const gapped = 1000
	rig := newGapRig(t, nil)
	release := make(chan struct{})
	rig.gate(release, nil)
	for slot := range uint16(gapped) {
		rig.node.startCatchUp(slot, u32DB)
	}
	rig.stepUntil("the first catch-up to reach the source", 10*time.Second, func() bool { return rig.inFlight.Load() > 0 })
	// The bound is a count: give a wrong implementation the time to show more in flight.
	for range 50 {
		rig.queue.Step()
		time.Sleep(2 * time.Millisecond)
	}
	if peak := rig.peak.Load(); peak > catchUpWorkers {
		close(release)
		t.Fatalf("%d gapped pairs put %d catch-ups in flight at once, want at most %d", gapped, peak, catchUpWorkers)
	}
	close(release)
	rig.stepUntil("every gapped pair to be current", 60*time.Second, func() bool {
		for slot := range uint16(gapped) {
			if !rig.copy.rep.IsCurrent(slot, u32DB) {
				return false
			}
		}
		return true
	})
	if peak := rig.peak.Load(); peak > catchUpWorkers {
		t.Fatalf("%d catch-ups were in flight at once, want at most %d", peak, catchUpWorkers)
	}
	if n := rig.reported.Load(); n != 0 {
		t.Fatalf("%d catch-up errors were reported, want none: %v", n, rig.lastReported)
	}
}

// TestAFailingGapCatchUpBacksOffAndIsRetriedUntilItCompletes is BUG-0991: a gap's catch-up that
// fails is not reported per attempt and not dropped. It waits a backoff that doubles, runs again,
// and the copy ends with every record of the source, applied in order, with no reset.
// [BREAK: forget a gap's pair after a failed run]
func TestAFailingGapCatchUpBacksOffAndIsRetriedUntilItCompletes(t *testing.T) {
	rig := newGapRig(t, func(cfg *ReplicatorConfig) { cfg.ChunkRecords = 2 })
	rig.source.ownRun(u32Epoch, 1, 8)
	const failures = 3
	var asked atomic.Int64
	// The second request of each run fails until failures runs have failed: each failed run has
	// applied the first chunk, so a retry that skipped or reordered a record would show.
	rig.gate(nil, func(req CatchUpRequest) error {
		if n := asked.Add(1); n <= 2*failures && n%2 == 0 {
			return errors.New("waiting to call the data channel of source: context deadline exceeded")
		}
		return nil
	})
	rig.node.startCatchUp(u32Slot, u32DB)
	backoff := catchUpBackoffMin
	for run := 1; run <= failures; run++ {
		rig.stepUntil("the failed run to be put back", 10*time.Second, func() bool { return rig.queue.Stats().Failed == uint64(run) })
		rig.clock.advance(backoff - time.Millisecond)
		if handed := rig.queue.Step(); handed != 0 {
			t.Fatalf("run %d: the pair ran again before its %s backoff", run, backoff)
		}
		rig.clock.advance(time.Millisecond)
		backoff = min(2*backoff, catchUpBackoffMax)
	}
	rig.stepUntil("the pair to be current", 10*time.Second, func() bool { return rig.copy.rep.IsCurrent(u32Slot, u32DB) })
	if got := rig.copy.applied(); got != u32Pos(u32Epoch, 8) {
		t.Fatalf("the copy's applied position is %s, want the source's 7:8", got)
	}
	for seq := uint64(1); seq <= 8; seq++ {
		if !rig.copy.hasDocument(u32Pos(u32Epoch, seq)) {
			t.Fatalf("the copy lacks the record at 7:%d after the retries", seq)
		}
	}
	if n := rig.copy.seeds.count(); n != 0 {
		t.Fatalf("the retries reset the pair %d times, want none", n)
	}
	if n := rig.reported.Load(); n != 0 {
		t.Fatalf("%d failed catch-up runs were reported, want none (they are counted): %v", n, rig.lastReported)
	}
	rig.stepUntil("the queue to empty", 10*time.Second, func() bool { return rig.queue.Stats().Queued == 0 })
}
