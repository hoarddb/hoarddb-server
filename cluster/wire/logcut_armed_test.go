package wire

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// The tests of arming the log cut (the C2 log cut spec, section 9): the sentinel the operator owns,
// the status file the node writes, the three rules of the expiry, and the retention tick that only
// stats the sentinel and starts at most one attempt on a goroutine of its own.

// cutRecorder is the cutter's file table with every call recorded by name and base name.
type cutRecorder struct {
	mu    sync.Mutex
	calls []string
}

func (r *cutRecorder) note(call string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls = append(r.calls, call)
}

// take returns the calls recorded since the last take.
func (r *cutRecorder) take() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	calls := r.calls
	r.calls = nil
	return calls
}

// count is the number of recorded calls.
func (r *cutRecorder) count() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.calls)
}

// cutRecordFiles makes the node's cutter record every file call it makes. No attempt may be running.
func cutRecordFiles(node *Node) *cutRecorder {
	recorder := &cutRecorder{}
	real := node.cut.files
	node.cut.files = cutFiles{
		stat: func(path string) (os.FileInfo, error) {
			recorder.note("stat " + filepath.Base(path))
			return real.stat(path)
		},
		create: func(path string) (*os.File, error) {
			recorder.note("create " + filepath.Base(path))
			return real.create(path)
		},
		syncFile: func(file *os.File) error {
			recorder.note("syncFile " + filepath.Base(file.Name()))
			return real.syncFile(file)
		},
		rename: func(oldPath, newPath string) error {
			recorder.note("rename " + filepath.Base(oldPath) + " " + filepath.Base(newPath))
			return real.rename(oldPath, newPath)
		},
		syncDir: func(dir string) error {
			recorder.note("syncDir")
			return real.syncDir(dir)
		},
		remove: func(path string) error {
			recorder.note("remove " + filepath.Base(path))
			return real.remove(path)
		},
	}
	return recorder
}

// cutStatusWrite is what one write of the status file records, in order.
var cutStatusWrite = []string{"create CUT_LOG_STATUS.tmp", "syncFile CUT_LOG_STATUS.tmp", "rename CUT_LOG_STATUS.tmp CUT_LOG_STATUS", "syncDir"}

// cutArm creates the sentinel as an operator's touch does and returns its path.
func cutArm(t *testing.T, dir string) string {
	t.Helper()
	sentinel := filepath.Join(dir, cutSentinelName)
	if err := os.WriteFile(sentinel, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	return sentinel
}

// cutTick runs one retention tick of the cutter and waits for the attempt it started, if any.
func cutTick(t *testing.T, node *Node) {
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
		t.Fatalf("the attempt a tick started did not end within %s", cutWait)
	}
}

// cutStatus reads the status file: its line without the timestamp, and "" when there is none.
func cutStatus(t *testing.T, dir string) string {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(dir, cutStatusName))
	if errors.Is(err, os.ErrNotExist) {
		return ""
	}
	if err != nil {
		t.Fatal(err)
	}
	match := regexp.MustCompile(`^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z (.*)\n$`).FindSubmatch(raw)
	if match == nil {
		t.Fatalf("the status file is %q, want one line that opens with an RFC 3339 time", raw)
	}
	return string(match[1])
}

// cutRingNames lists the names directly under the ring directory, sorted.
func cutRingNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	slices.Sort(names)
	return names
}

// cutFailSync makes the store sync of the sequence fail, so an armed attempt waits with a reason.
func cutFailSync(node *Node) (reason string) {
	node.cut.sync = func() error { return errors.New("disk on fire") }
	return "log cut: not run. Syncing the store before the cut failed: disk on fire. Nothing was removed and the cut stays armed; it is tried again at the next retention tick. Check the disk under " +
		filepath.Join(node.cfg.Dir, "badger") + "."
}

// TestTheCutDoesNotRunWithoutArming is T-C2: with no sentinel a tick is one stat and nothing else,
// however much of the log could go. [BREAK: start an attempt when the stat reports not-exist]
func TestTheCutDoesNotRunWithoutArming(t *testing.T) {
	node, dir, _ := cutNode(t)
	before, names := cutLogFiles(t, dir), cutRingNames(t, dir)
	recorder := cutRecordFiles(node)
	for range 10 {
		cutTick(t, node)
	}
	if calls := recorder.take(); len(calls) != 10 || slices.ContainsFunc(calls, func(call string) bool { return call != "stat CUT_LOG_ONCE" }) {
		t.Errorf("ten unarmed ticks made the file calls %v, want ten stats of the sentinel", calls)
	}
	if after := cutLogFiles(t, dir); !slices.Equal(before, after) {
		t.Errorf("an unarmed tick changed the log's files:\nbefore %v\nafter  %v", before, after)
	}
	if after := cutRingNames(t, dir); !slices.Equal(names, after) {
		t.Errorf("an unarmed tick changed the ring directory:\nbefore %v\nafter  %v", names, after)
	}
}

// TestARefusedOpenLeavesTheCutFilesUntouched is T-C13: the node looks at the sentinel on a retention
// tick only, which a refused open never reaches, so a tool that compares the directory around a
// refused start sees no change. [BREAK: stat the sentinel and write a status in Node.open]
func TestARefusedOpenLeavesTheCutFilesUntouched(t *testing.T) {
	node, log := gapLogOpen(t)
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	rewritePairRecord(t, log.dir, log.slot, log.db, func(cluster.Position, uint64, uint64) (cluster.Position, uint64, uint64) {
		return log.one.applied, log.one.cursor, log.one.ordinal
	})
	sentinel := filepath.Join(log.dir, cutSentinelName)
	if err := os.WriteFile(sentinel, []byte("an operator's note\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-90 * time.Minute).Truncate(time.Second)
	if err := os.Chtimes(sentinel, old, old); err != nil {
		t.Fatal(err)
	}
	names := cutRingNames(t, log.dir)

	reopened, err := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: log.dir}))
	if err == nil {
		_ = reopened.Close()
		t.Fatal("SCENARIO NOT REACHED: the node opened on a log with a hole")
	}
	info, statErr := os.Stat(sentinel)
	raw, readErr := os.ReadFile(sentinel)
	if statErr != nil || readErr != nil || !info.ModTime().Equal(old) || string(raw) != "an operator's note\n" {
		t.Errorf("after the refused open the sentinel is %q, modified %v (%v, %v), want it unchanged from %v", raw, info, statErr, readErr, old)
	}
	if after := cutRingNames(t, log.dir); !slices.Equal(names, after) {
		t.Errorf("the refused open changed the ring directory:\nbefore %v\nafter  %v", names, after)
	}
}

// TestTheStatusFileSaysWhyTheCutWaits is T-C14 (a), (b), (c) and (e): an armed cut that cannot run
// writes its reason into ring/CUT_LOG_STATUS once per change of reason, never touches the sentinel,
// and an operator who removes the sentinel has disarmed it for good.
// [BREAK: write to the sentinel's path; drop the fsync of the temp file]
func TestTheStatusFileSaysWhyTheCutWaits(t *testing.T) {
	node, dir, db := cutClusterNode(t)
	logBefore := cutLogFiles(t, dir)
	closeSeed := cutOpenSeed(t, node)
	// A temp file a crash left is reused, never a second leftover.
	if err := os.WriteFile(filepath.Join(dir, cutStatusTemp), []byte("half a line from before a crash"), 0o600); err != nil {
		t.Fatal(err)
	}
	sentinel := cutArm(t, dir)
	armedAt, err := os.Stat(sentinel)
	if err != nil {
		t.Fatal(err)
	}
	names := cutRingNames(t, dir)
	recorder := cutRecordFiles(node)

	cutTick(t, node)
	seedOpen := "waiting: log cut: not run. This node is sending 1 slot copy to other members, and they read the log from where they started. It runs by itself when they finish; 'status seeding' shows them."
	if got := cutStatus(t, dir); got != seedOpen {
		t.Fatalf("no CUT_LOG_STATUS after an armed tick: the status is %q, want %q", got, seedOpen)
	}
	if calls, want := recorder.take(), append([]string{"stat CUT_LOG_ONCE"}, cutStatusWrite...); !slices.Equal(calls, want) {
		t.Errorf("the armed tick made the file calls %v, want %v", calls, want)
	}
	want := slices.DeleteFunc(append(slices.Clone(names), cutStatusName), func(name string) bool { return name == cutStatusTemp })
	slices.Sort(want)
	if after := cutRingNames(t, dir); !slices.Equal(after, want) {
		t.Errorf("the ring directory holds %v, want %v: the status file beside the sentinel and no other new name", after, want)
	}

	cutTick(t, node)
	if calls := recorder.take(); !slices.Equal(calls, []string{"stat CUT_LOG_ONCE"}) {
		t.Errorf("a second tick with the same reason made the file calls %v, want one stat", calls)
	}

	// The reason changes: the line changes.
	closeSeed()
	slot := cutHeldWithCursor(node, db)[0]
	cutSetRecordState(t, node, slot, db, machine.SeedSeeding)
	cutTick(t, node)
	notReady := fmt.Sprintf("waiting: log cut: not run. Slot %d of database app is seeding on this node.", slot)
	if got := cutStatus(t, dir); !strings.HasPrefix(got, notReady) {
		t.Fatalf("after the reason changed the status is %q, want it to open %q", got, notReady)
	}
	if info, err := os.Stat(sentinel); err != nil || !info.ModTime().Equal(armedAt.ModTime()) || info.Size() != 0 {
		t.Errorf("the node touched the sentinel: %v (%v), armed at %v", info, err, armedAt.ModTime())
	}

	// The operator disarms: nothing is cut, also when the refusal lifts afterwards.
	if err := os.Remove(sentinel); err != nil {
		t.Fatal(err)
	}
	cutTick(t, node)
	if got := cutStatus(t, dir); got != "disarmed: ring/CUT_LOG_ONCE was removed" {
		t.Fatalf("after the sentinel was removed the status is %q", got)
	}
	cutSetRecordState(t, node, slot, db, machine.SeedReady)
	recorder.take()
	cutTick(t, node)
	cutTick(t, node)
	if calls := recorder.take(); !slices.Equal(calls, []string{"stat CUT_LOG_ONCE", "stat CUT_LOG_ONCE"}) {
		t.Errorf("two ticks after the disarming made the file calls %v, want two stats", calls)
	}
	if after := cutLogFiles(t, dir); !slices.Equal(logBefore, after) {
		t.Errorf("a disarmed cut changed the log's files:\nbefore %v\nafter  %v", logBefore, after)
	}
}

// TestTheStatusIsWrittenBeforeTheSentinelIsRemoved is T-C14 (f): when the cut has run, the done line
// is written and made durable first and the sentinel is removed after it, so a crash between the two
// leaves an armed sentinel beside a done line and never a cut nobody can read about.
// [BREAK: remove the sentinel before the status write]
func TestTheStatusIsWrittenBeforeTheSentinelIsRemoved(t *testing.T) {
	node, dir, _ := cutNode(t)
	sentinel := cutArm(t, dir)
	recorder := cutRecordFiles(node)

	cutTick(t, node)
	status := cutStatus(t, dir)
	if !regexp.MustCompile(`^done: log cut: removed \d+ segments \(.*\) below log sequence \d+; the log now holds .* in \d+ segments?\.`).MatchString(status) ||
		!strings.HasSuffix(status, "The cut ran once; create ring/CUT_LOG_ONCE under the data directory to run it again.") {
		t.Fatalf("after an armed cut the status is %q, want the done line", status)
	}
	wantCalls := append(append([]string{"stat CUT_LOG_ONCE", "stat CUT_LOG_ONCE"}, cutStatusWrite...), "remove CUT_LOG_ONCE", "syncDir")
	if calls := recorder.take(); !slices.Equal(calls, wantCalls) {
		t.Errorf("the armed cut made the file calls\n%v, want\n%v", calls, wantCalls)
	}
	if _, err := os.Stat(sentinel); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("the sentinel is still there after the cut ran (%v)", err)
	}

	// The node removed the sentinel itself: the next tick reports no disarming and cuts nothing.
	cutTick(t, node)
	if calls := recorder.take(); !slices.Equal(calls, []string{"stat CUT_LOG_ONCE"}) {
		t.Errorf("the tick after the cut made the file calls %v, want one stat", calls)
	}
	if got := cutStatus(t, dir); got != status {
		t.Errorf("the status changed to %q after the cut was done", got)
	}
}

// TestAnArmedCutExpires is T-C14 (d) and (g): a sentinel arms the cut for 24 hours, and every doubt
// about the clock ends the arming instead of extending it. [BREAK: never expire]
func TestAnArmedCutExpires(t *testing.T) {
	hour := time.Hour
	base := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	rules := []struct {
		name         string
		mod, now     time.Time
		seenAt, mono time.Duration
		rule         int
	}{
		{"a fresh sentinel", base, base.Add(time.Minute), 0, time.Minute, 0},
		{"24 hours old to the second", base, base.Add(24 * hour), 0, 0, 0},
		{"older than 24 hours", base, base.Add(24*hour + time.Second), 0, 0, 1},
		{"five minutes ahead", base.Add(5 * time.Minute), base, 0, 0, 0},
		{"more than five minutes ahead", base.Add(5*time.Minute + time.Second), base, 0, 0, 2},
		{"seen for a second less than 24 hours", base, base, hour, 25*hour - time.Second, 0},
		{"seen for 24 hours while the wall clock stood still", base, base, hour, 25 * hour, 3},
	}
	for _, c := range rules {
		if got := cutExpired(c.mod, c.now, c.seenAt, c.mono); got != c.rule {
			t.Errorf("%s: cutExpired = rule %d, want rule %d", c.name, got, c.rule)
		}
	}

	const rearm = " Run 'touch ring/CUT_LOG_ONCE' under the data directory to arm it again."
	expire := func(t *testing.T, setUp func(node *Node, sentinel string, wall *atomic.Int64, mono *atomic.Int64) (lastReason string)) {
		node, dir, _ := cutNode(t)
		logBefore := cutLogFiles(t, dir)
		var wall, mono atomic.Int64
		wall.Store(time.Now().UnixNano())
		node.cut.clock = cutClock{now: func() time.Time { return time.Unix(0, wall.Load()) }, mono: func() time.Duration { return time.Duration(mono.Load()) }}
		sentinel := cutArm(t, dir)
		reason := setUp(node, sentinel, &wall, &mono)

		cutTick(t, node)
		if got, want := cutStatus(t, dir), "expired: "+reason+rearm; got != want {
			t.Fatalf("the status is %q, want %q", got, want)
		}
		if _, err := os.Stat(sentinel); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("the expired sentinel is still there (%v)", err)
		}
		cutTick(t, node)
		if after := cutLogFiles(t, dir); !slices.Equal(logBefore, after) {
			t.Errorf("an expired cut changed the log's files:\nbefore %v\nafter  %v", logBefore, after)
		}
	}
	t.Run("a modification time 25 hours old", func(t *testing.T) {
		expire(t, func(_ *Node, sentinel string, _, _ *atomic.Int64) string {
			old := time.Now().Add(-25 * hour)
			if err := os.Chtimes(sentinel, old, old); err != nil {
				t.Fatal(err)
			}
			return "the cut never ran."
		})
	})
	t.Run("a modification time ten minutes ahead", func(t *testing.T) {
		expire(t, func(_ *Node, sentinel string, _, _ *atomic.Int64) string {
			ahead := time.Now().Add(10 * time.Minute)
			if err := os.Chtimes(sentinel, ahead, ahead); err != nil {
				t.Fatal(err)
			}
			return "the cut never ran."
		})
	})
	t.Run("24 hours of this process while the wall clock was set back", func(t *testing.T) {
		expire(t, func(node *Node, sentinel string, wall, mono *atomic.Int64) string {
			reason := cutFailSync(node)
			cutTick(t, node)
			if got := cutStatus(t, node.cfg.Dir); got != "waiting: "+reason {
				t.Fatalf("SCENARIO NOT REACHED: the status of the waiting cut is %q", got)
			}
			// A day passes; the wall clock was set back 23 hours on the way, so it shows one hour.
			wall.Add(int64(hour))
			mono.Store(int64(24 * hour))
			return reason
		})
	})

	t.Run("a touch starts the age again", func(t *testing.T) {
		node, dir, _ := cutNode(t)
		var mono atomic.Int64
		node.cut.clock = cutClock{now: time.Now, mono: func() time.Duration { return time.Duration(mono.Load()) }}
		sentinel := cutArm(t, dir)
		reason := cutFailSync(node)
		cutTick(t, node)
		mono.Store(int64(23 * hour))
		touched := time.Now().Add(-time.Minute)
		if err := os.Chtimes(sentinel, touched, touched); err != nil {
			t.Fatal(err)
		}
		cutTick(t, node)
		mono.Store(int64(46 * hour))
		cutTick(t, node)
		if _, err := os.Stat(sentinel); err != nil {
			t.Fatalf("the sentinel expired 23 hours after it was touched: %v (status %q)", err, cutStatus(t, dir))
		}
		mono.Store(int64(47 * hour))
		cutTick(t, node)
		if got, want := cutStatus(t, dir), "expired: "+reason+rearm; got != want {
			t.Fatalf("24 hours after the touch the status is %q, want %q", got, want)
		}
	})
}

// TestATickNeverWaitsForAnAttempt: the tick only stats the sentinel and starts an attempt on a
// goroutine of the cutter's own, so a cut that waits (for a pair lock, a store sync, a pin) holds
// neither the retention tick nor the sweeps behind it, and one attempt runs at a time. Closing the
// node ends the attempt. [BREAK: run the attempt on the caller's goroutine]
func TestATickNeverWaitsForAnAttempt(t *testing.T) {
	node, dir, _ := cutNode(t)
	logBefore := cutLogFiles(t, dir)
	recorder := cutRecordFiles(node)
	parked := make(chan struct{})
	var attempts atomic.Int32
	cutOnStage(t, func(n *Node, stage cutStage) {
		if stage == cutSampled {
			if attempts.Add(1) == 1 {
				close(parked)
			}
			<-n.stopCtx.Done()
		}
	})
	cutArm(t, dir)
	// The node's own retention ticker, fast: the sweep goroutine calls the cutter's tick.
	node.retention.Reset(5 * time.Millisecond)
	select {
	case <-parked:
	case <-time.After(cutWait):
		t.Fatal("SCENARIO NOT REACHED: no retention tick started an attempt on the sentinel")
	}

	seen := recorder.count()
	deadline := time.Now().Add(cutWait)
	for recorder.count() < seen+3 {
		if time.Now().After(deadline) {
			t.Fatalf("the retention tick stopped while an attempt was parked: %d ticks since", recorder.count()-seen)
		}
		time.Sleep(5 * time.Millisecond)
	}
	if calls := recorder.take(); slices.ContainsFunc(calls, func(call string) bool { return call != "stat CUT_LOG_ONCE" }) {
		t.Errorf("the ticks beside a parked attempt made the file calls %v, want stats only", calls)
	}
	if got := attempts.Load(); got != 1 {
		t.Errorf("tick started a second attempt: %d attempts reached the sample", got)
	}

	closed := make(chan error, 1)
	go func() { closed <- node.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Errorf("Close: %v", err)
		}
	case <-time.After(cutWait):
		t.Fatal("Close did not return while an attempt was parked")
	}
	if after := cutLogFiles(t, dir); !slices.Equal(logBefore, after) {
		t.Errorf("an attempt ended by Close changed the log's files:\nbefore %v\nafter  %v", logBefore, after)
	}
}

// TestBothTickConsumersRunTheCutTick: the sweep takes a retention tick in two places, its loop and
// the check between two records of a long lap, and the cutter's tick hangs on both, so a node that is
// busy sweeping still looks for the sentinel. [BREAK: wire LogCut into the loop only]
func TestBothTickConsumersRunTheCutTick(t *testing.T) {
	t.Run("a tick taken between records", func(t *testing.T) {
		ticks := make(chan time.Time, 1)
		ran := 0
		sweep := &RetireSweep{deps: RetireDeps{Tick: ticks, LogCut: func() { ran++ }}}
		sweep.tickBetweenRecords(context.Background())
		if ran != 0 {
			t.Fatalf("LogCut ran %d times with no tick pending", ran)
		}
		ticks <- time.Now()
		sweep.tickBetweenRecords(context.Background())
		if ran != 1 {
			t.Fatalf("LogCut ran %d times for a tick taken between records", ran)
		}
	})

	t.Run("a tick taken by the loop", func(t *testing.T) {
		node, _, _ := openQuietNode(t)
		recorder := cutRecordFiles(node)
		node.retention.Reset(5 * time.Millisecond)
		deadline := time.Now().Add(cutWait)
		for recorder.count() == 0 {
			if time.Now().After(deadline) {
				t.Fatal("LogCut ran 0 times for the ticks the sweep's loop took")
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
}

// TestATickWhoseStatIsStaleStartsNothing: a tick whose stat saw the sentinel while an attempt was
// running, and that reaches the cutter's lock after that attempt finished and removed the sentinel,
// must not go on with what it read: it would start a second armed attempt on a cut that is done and
// replace the done line. [BREAK: act on a stat made before an attempt ended]
func TestATickWhoseStatIsStaleStartsNothing(t *testing.T) {
	node, dir, _ := cutNode(t)
	sentinel := cutArm(t, dir)

	parked, release := make(chan struct{}), make(chan struct{})
	var taken atomic.Bool
	cutOnStage(t, func(_ *Node, stage cutStage) {
		if stage == cutSampled && taken.CompareAndSwap(false, true) {
			close(parked)
			<-release
		}
	})

	// The second tick's stat: it reads the sentinel, then is held until the first attempt has ended.
	var stale atomic.Bool
	statted := make(chan struct{})
	var firstFinished chan struct{}
	real := node.cut.files.stat
	node.cut.files.stat = func(path string) (os.FileInfo, error) {
		info, err := real(path)
		if filepath.Base(path) == cutSentinelName && stale.CompareAndSwap(true, false) {
			close(statted)
			<-firstFinished
		}
		return info, err
	}

	node.cut.tick() // starts the first attempt, which parks after its sample
	<-parked
	node.cut.mu.Lock()
	firstFinished = node.cut.finished
	node.cut.mu.Unlock()

	stale.Store(true)
	secondTick := make(chan struct{})
	go func() { node.cut.tick(); close(secondTick) }()
	<-statted
	close(release)
	select {
	case <-secondTick:
	case <-time.After(cutWait):
		t.Fatal("the second tick did not return")
	}
	// Wait for whatever the second tick started.
	node.cut.mu.Lock()
	running, finished := node.cut.running, node.cut.finished
	node.cut.mu.Unlock()
	if running {
		select {
		case <-finished:
		case <-time.After(cutWait):
			t.Fatal("the attempt of the second tick did not end")
		}
	}
	if _, err := os.Stat(sentinel); err == nil {
		t.Fatalf("SCENARIO NOT REACHED: the sentinel is still there")
	}
	afterStale := cutStatus(t, dir)
	cutTick(t, node)
	afterNext := cutStatus(t, dir)
	if !strings.HasPrefix(afterStale, "done: ") || !strings.HasPrefix(afterNext, "done: ") {
		t.Errorf("the cut ran and removed its own sentinel, but the status no longer says done: %q after the stale tick, %q after the next", afterStale, afterNext)
	}
}
