package wire

import (
	"context"
	"math"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"
)

// The automatic retention pass (BUG-0829). The pass is an attempt of the log cut whose target is min(K, Q),
// K the cut's own bound and Q the policy's.

var passSegmentFile = regexp.MustCompile(`^wal_\d+\.log$`)

// passSegments lists the node's segment files, oldest first.
func passSegments(t *testing.T, dir string) []string {
	t.Helper()
	var segments []string
	for _, name := range cutLogFiles(t, dir) {
		if passSegmentFile.MatchString(name) {
			segments = append(segments, filepath.Join(dir, "wal", name))
		}
	}
	return segments
}

// passDate sets the modification time of every segment, oldest first, from ages (how long ago each was written).
func passDate(t *testing.T, dir string, ages []time.Duration) {
	t.Helper()
	segments := passSegments(t, dir)
	if len(segments) != len(ages) {
		t.Fatalf("SCENARIO NOT REACHED: the log holds %d segments, the test dated %d", len(segments), len(ages))
	}
	for i, path := range segments {
		when := time.Now().Add(-ages[i])
		if err := os.Chtimes(path, when, when); err != nil {
			t.Fatalf("dating %s: %v", path, err)
		}
	}
}

// passRequest runs one attempt with the policy bound q (bounded) as the pass runs it.
func passRequest(t *testing.T, node *Node, request cutRequest) LogCutOutcome {
	t.Helper()
	if !node.cut.begin() {
		t.Fatal("an attempt is already running")
	}
	defer node.cut.end()
	outcome, _ := node.attemptLogCut(context.Background(), request)
	return outcome
}

// passTick drives one retention tick and waits for the attempt it started, if any.
func passTick(t *testing.T, node *Node) {
	t.Helper()
	node.cut.tick()
	node.cut.mu.Lock()
	running, finished := node.cut.running, node.cut.finished
	node.cut.mu.Unlock()
	if !running {
		return
	}
	select {
	case <-finished:
	case <-time.After(cutWait):
		t.Fatalf("the attempt the tick started did not end within %s", cutWait)
	}
}

// TestThePassRemovesOnlyBelowTheLowerOfKAndQ: [BREAK: keep from Q alone; keep from K alone]
func TestThePassRemovesOnlyBelowTheLowerOfKAndQ(t *testing.T) {
	t.Run("Q below K removes up to Q", func(t *testing.T) {
		node, _, _ := cutNode(t)
		first := cutFirstSequence(t, node)
		synced := node.wal.SyncedSequence()
		policy := first + (synced-first)/2
		outcome := passRequest(t, node, cutRequest{policy: policy, bounded: true})
		if outcome.Removed == 0 {
			t.Fatalf("the pass removed nothing with Q = %d below K: %+v", policy, outcome)
		}
		if got := cutFirstSequence(t, node); got > policy {
			t.Errorf("the log begins at %d after a pass with Q = %d: it removed past Q", got, policy)
		}
		if outcome.Policy != policy {
			t.Errorf("outcome.Policy = %d, want %d", outcome.Policy, policy)
		}
	})
	t.Run("K below Q removes up to K", func(t *testing.T) {
		// A pair whose record failed to apply holds K at its cursor; Q is far above it.
		node, _, _ := openQuietNode(t)
		clampWrite(t, node, "cold", "first", true)
		slot := node.slotOf(u30iDB, "User", "cold")
		stop := failApplyOf(t, node, slot)
		if _, err := node.Upsert(context.Background(), u30iDB, "User", u30iUser("cold", "stranded", 1)); err == nil {
			t.Fatal("SCENARIO NOT REACHED: the write whose apply was failed was acknowledged")
		}
		stop()
		stranded := node.wal.LastSequence()
		cutFillPast(t, node, "w", stranded, slot)
		outcome := passRequest(t, node, cutRequest{policy: math.MaxUint64, bounded: true})
		// K sits at the pair's cursor, in the first segment, so nothing lies below it: the pass removes nothing
		// and says the pair holds the log. Q alone would have removed up to the synced tail.
		if got := cutFirstSequence(t, node); got > stranded || outcome.StopKey != stopHolderPair {
			t.Errorf("the log begins at %d after the pass, want the unapplied record %d kept and the pair named: %+v", got, stranded, outcome)
		}
	})
	t.Run("an unbounded policy is K", func(t *testing.T) {
		node, _, _ := cutNode(t)
		outcome := passRequest(t, node, cutRequest{})
		if !outcome.Done || outcome.Removed == 0 || outcome.Policy != 0 {
			t.Errorf("an unbounded request = %+v, want what the armed cut does", outcome)
		}
	})
}

// TestTheLogDoesNotGrowPastTheWindow is the bug's named test: the tick runs the pass, and a segment older than
// the window goes while a newer or future-dated one stays. [BREAK: never start the pass from the tick]
func TestTheLogDoesNotGrowPastTheWindow(t *testing.T) {
	node, dir, _ := cutNode(t)
	cutLoad(t, node, u30iDB, "x", 200)
	node.cfg.LogPolicy = &LogPolicy{Window: 30 * time.Minute, MaxBytes: math.MaxInt64}
	segments := len(passSegments(t, dir))
	if segments < 7 {
		t.Fatalf("SCENARIO NOT REACHED: the log holds %d segments, want 7 or more so that the pass has some to remove", segments)
	}
	ages := make([]time.Duration, segments)
	for i := range ages {
		ages[i] = 3 * time.Hour
	}
	ages[segments-2], ages[segments-1] = time.Minute, 0
	ages[segments-3] = -2 * time.Hour // dated in the future: kept, with everything after it
	passDate(t, dir, ages)

	passTick(t, node)
	if got := len(passSegments(t, dir)); got != 3 {
		t.Errorf("the log holds %d segments after the tick, want the future-dated one and the two after it", got)
	}
}

// TestTheCapBindsBeforeTheWindow: the window is large, the cap small. [BREAK: Q =
// the earlier of Q_age and Q_cap; start(i) in place of start(i)+1]
func TestTheCapBindsBeforeTheWindow(t *testing.T) {
	node, dir, _ := cutNode(t)
	view, err := node.wal.RetentionView()
	if err != nil {
		t.Fatal(err)
	}
	node.cfg.LogPolicy = &LogPolicy{Window: 24 * time.Hour, MaxBytes: view.Bytes / 2}
	passTick(t, node)
	after, err := node.wal.RetentionView()
	if err != nil {
		t.Fatal(err)
	}
	if after.Bytes > view.Bytes/2 || after.Segments >= view.Segments {
		t.Errorf("the log holds %d bytes in %d segments after the tick (was %d), want at most %d bytes (the cap) and some segments removed", after.Bytes, after.Segments, view.Segments, view.Bytes/2)
	}
	if len(passSegments(t, dir)) == 0 {
		t.Fatal("the pass removed every segment")
	}
}

// TestAnArmedCutIgnoresThePolicy: the tick runs the armed cut, with the sentinel, exactly as before whatever
// the policy says. [BREAK: apply Q to the armed request]
func TestAnArmedCutIgnoresThePolicy(t *testing.T) {
	node, dir, _ := cutNode(t)
	cutLoad(t, node, u30iDB, "x", 200)
	node.cfg.LogPolicy = &LogPolicy{Window: 1000 * time.Hour, MaxBytes: math.MaxInt64}
	before := len(passSegments(t, dir))
	if before < 7 {
		t.Fatalf("SCENARIO NOT REACHED: the log holds %d segments", before)
	}
	if err := os.WriteFile(filepath.Join(dir, cutSentinelName), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	passTick(t, node)
	if after := len(passSegments(t, dir)); after > 2 {
		t.Errorf("the armed cut left %d of %d segments, want it to remove what K allows (all but the last) whatever the policy says", after, before)
	}
}

// TestAnIdleTickTakesNoPairLock: a log the policy wants nothing from reaches no stage, and a node with no
// policy runs no pass at all. [BREAK: drop the policy pre-check; treat nil as the defaults]
func TestAnIdleTickTakesNoPairLock(t *testing.T) {
	var stages []cutStage
	run := func(t *testing.T, policy *LogPolicy) (node *Node, syncs int) {
		node, _, _ = cutNode(t)
		node.cfg.LogPolicy = policy
		node.cut.sync = func() error { syncs++; return nil }
		cutOnStage(t, func(_ *Node, stage cutStage) { stages = append(stages, stage) })
		for range 10 {
			passTick(t, node)
		}
		return node, syncs
	}
	t.Run("a policy that wants nothing", func(t *testing.T) {
		stages = nil
		node, syncs := run(t, &LogPolicy{Window: 1000 * time.Hour, MaxBytes: math.MaxInt64})
		if len(stages) != 0 || syncs != 0 {
			t.Errorf("ten idle ticks reached stages %v and %d store syncs, want none", stages, syncs)
		}
		if view, err := node.wal.RetentionView(); err != nil || view.FirstSequence != 1 {
			t.Errorf("the idle ticks moved the log's start: %+v, %v", view, err)
		}
	})
	t.Run("no policy means no pass", func(t *testing.T) {
		stages = nil
		node, syncs := run(t, nil)
		if len(stages) != 0 || syncs != 0 {
			t.Errorf("ten ticks of a node with no policy reached stages %v and %d store syncs, want none", stages, syncs)
		}
		if view, err := node.wal.RetentionView(); err != nil || view.FirstSequence != 1 {
			t.Errorf("a node with no policy removed log: %+v, %v", view, err)
		}
	})
}

// TestTheCapNeverCutsAnUnappliedRecord (BUG-0829's acceptance): a pair fenced by a failed apply holds the log
// whatever the cap says, and once the apply is allowed and the node restarts the write reads back. Dropping
// condition 1 of pairQuiet leaves it green, because a failed apply also puts the appended position above the
// applied one; TestAFencedPairIsNeverQuiet is the test that goes red for that mutation.
func TestTheCapNeverCutsAnUnappliedRecord(t *testing.T) {
	node, dir, _ := openQuietNode(t)
	clampWrite(t, node, "cold", "first", true)
	slot := node.slotOf(u30iDB, "User", "cold")
	stop := failApplyOf(t, node, slot)
	if _, err := node.Upsert(context.Background(), u30iDB, "User", u30iUser("cold", "stranded", 1)); err == nil {
		t.Fatal("SCENARIO NOT REACHED: the write whose apply was failed was acknowledged")
	}
	stranded := node.wal.LastSequence()
	cutFillPast(t, node, "w", stranded, slot)
	node.cfg.LogPolicy = &LogPolicy{Window: 0, MaxBytes: 1}
	passTick(t, node)
	if got := cutFirstSequence(t, node); got > stranded {
		t.Fatalf("the pass left the log beginning at %d, past the unapplied record %d", got, stranded)
	}
	stop()
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := u30iOpen(t, dir)
	cutRequireNames(t, reopened, u30iDB, []string{"cold"}, "stranded")
}
