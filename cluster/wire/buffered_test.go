package wire

import (
	"errors"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/store"
)

// bufferedRig is a one-member fixture whose database is buffered, with the window's clock and ticker
// under the test's control: the flusher ticks only when the test sends one, and time moves only when the
// test advances it.
type bufferedRig struct {
	*fixture
	win   *bufferedWindow
	clock atomic.Int64
	ticks chan time.Time
	// tickersStarted counts the tickers the window created: one per flusher.
	tickersStarted                          atomic.Int64
	flushed, flushFailed, capped, barriered atomic.Int64
}

func newBufferedRig(t *testing.T) *bufferedRig {
	t.Helper()
	fx := newFixture(t)
	rig := &bufferedRig{fixture: fx, ticks: make(chan time.Time)}
	rig.clock.Store(time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC).UnixNano())
	rig.win = newBufferedWindow(fx.wal, "n1", func(uint64) string { return "load" }, bufferedObservers{
		Flushed:      func() { rig.flushed.Add(1) },
		FlushFailed:  func() { rig.flushFailed.Add(1) },
		Capped:       func() { rig.capped.Add(1) },
		BarrierFsync: func() { rig.barriered.Add(1) },
	})
	rig.win.now = func() time.Time { return time.Unix(0, rig.clock.Load()) }
	rig.win.tick = func(time.Duration) (<-chan time.Time, func()) {
		rig.tickersStarted.Add(1)
		return rig.ticks, func() {}
	}
	fx.buffered = rig.win
	fx.recordlessFirst = true
	fx.topo.setBuffered(true)
	fx.rebuildWriter(fx.pairs)
	// Registered after the fixture's own cleanups, so it runs before the log closes.
	t.Cleanup(rig.win.stop)
	return rig
}

func (r *bufferedRig) advance(by time.Duration) { r.clock.Add(int64(by)) }

// tick runs one flusher tick to its end: the flusher takes the second send only after the first tick's
// flush returned.
func (r *bufferedRig) tick(t *testing.T) {
	t.Helper()
	for range 2 {
		select {
		case r.ticks <- time.Unix(0, r.clock.Load()):
		case <-time.After(10 * time.Second):
			t.Fatal("the flusher took no tick within 10 s: it is not running")
		}
	}
}

// warm makes the pair's record: the write that creates it takes the durable path (BUG-0809), so the
// writes after it are the ones a buffered database answers early.
func (r *bufferedRig) warm(t *testing.T) {
	t.Helper()
	r.mustWrite(testSlot, "p1")
	if got := r.wal.syncCalls.Load(); got != 1 {
		t.Fatalf("the write that creates the pair's record made %d SyncThrough calls, want 1: it must wait for its fsync", got)
	}
}

// blockSyncs makes every SyncThrough wait for release before it runs, and tells entered each time one
// has begun.
func blockSyncs(fx *fixture, entered chan<- struct{}, release <-chan struct{}) {
	override := func(uint64) (bool, error) {
		entered <- struct{}{}
		<-release
		return false, nil
	}
	fx.wal.syncOverride.Store(&override)
}

// TestABufferedWriteIsAnsweredBeforeItsFsyncAndADurableOneAfter is T5: with the log's fsync blocked, a
// write to a buffered database is answered applied and its document is visible; the same write to a
// durable database waits for the fsync.
func TestABufferedWriteIsAnsweredBeforeItsFsyncAndADurableOneAfter(t *testing.T) {
	rig := newBufferedRig(t)
	rig.warm(t)
	entered, release := make(chan struct{}, 4), make(chan struct{})
	blockSyncs(rig.fixture, entered, release)
	t.Cleanup(func() { rig.wal.syncOverride.Store(nil) })

	answered := make(chan error, 1)
	var buffered WriteAnswer
	go func() {
		var err error
		buffered, err = rig.write(testSlot, "buf22")
		answered <- err
	}()
	select {
	case err := <-answered:
		if err != nil {
			t.Fatalf("the buffered write: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a buffered write was not answered while the log's fsync was blocked: it waits for its fsync")
	}
	if buffered.Outcome != machine.OutcomeApplied {
		t.Fatalf("the buffered write answered %+v, want applied", buffered)
	}
	if !rig.hasDocument(testSlot, "buf22") {
		t.Fatal("the answered buffered write is not visible to a read on its owner")
	}
	if synced, last := rig.wal.SyncedSequence(), rig.wal.LastSequence(); synced >= last {
		t.Fatalf("SCENARIO NOT REACHED: the log is synced through %d of %d, the buffered entry is already durable", synced, last)
	}

	rig.topo.setBuffered(false)
	durableDone := make(chan error, 1)
	go func() {
		_, err := rig.write(testSlot, "dur333")
		durableDone <- err
	}()
	select {
	case <-entered:
	case <-time.After(10 * time.Second):
		t.Fatal("the durable write never asked for its fsync")
	}
	select {
	case err := <-durableDone:
		t.Fatalf("a durable write was answered (%v) while the log's fsync was blocked", err)
	default:
	}
	close(release)
	if err := <-durableDone; err != nil {
		t.Fatalf("the durable write: %v", err)
	}
}

// TestCatalogAndRecordCreatingWritesOfABufferedDatabaseWaitForTheirFsync is T6: the exclusions of the
// buffered choice. A catalog write (the buckets bucket), a read-modify-write (Rewrite), the write that
// creates the pair's record and a write to a database that is durable now or was at the request's start
// all keep today's wait.
func TestCatalogAndRecordCreatingWritesOfABufferedDatabaseWaitForTheirFsync(t *testing.T) {
	rig := newBufferedRig(t)
	buffered, durable := DatabaseInfo{RF: 1, Buffered: true}, DatabaseInfo{RF: 1}
	plain := rig.request(testSlot, "p1")
	catalog := plain
	catalog.Op.BucketID = store.BucketsBucketID
	rewrite := plain
	rewrite.Rewrite = func() ([]cluster.FieldOp, error) { return nil, nil }
	for _, tc := range []struct {
		name       string
		req        WriteRequest
		start      DatabaseInfo
		recordless bool
		want       bool
	}{
		{"a plain write", plain, buffered, false, true},
		{"a catalog write", catalog, buffered, false, false},
		{"a read-modify-write", rewrite, buffered, false, false},
		{"the write that creates the pair's record", plain, buffered, true, false},
		{"a database that was durable at the request's start", plain, durable, false, false},
	} {
		if got := rig.w.takesBufferedBranch(tc.req, tc.start, tc.recordless); got != tc.want {
			t.Errorf("%s: takesBufferedBranch = %v, want %v", tc.name, got, tc.want)
		}
	}
	rig.topo.setBuffered(false)
	if rig.w.takesBufferedBranch(plain, buffered, false) {
		t.Error("a database that became durable since the request started: takesBufferedBranch = true, want false")
	}
	rig.topo.setBuffered(true)

	// End to end: the write that creates the record waits for its fsync, the next one does not.
	rig.warm(t)
	rig.mustWrite(testSlot, "next22")
	if got := rig.wal.syncCalls.Load(); got != 1 {
		t.Fatalf("after one record-creating write and one buffered write the writer made %d SyncThrough calls, want 1", got)
	}
}

// TestABufferedWriteWaitsOnceTheOldestUnsyncedIsOlderThanOneSecond is T11: the cap.
func TestABufferedWriteWaitsOnceTheOldestUnsyncedIsOlderThanOneSecond(t *testing.T) {
	rig := newBufferedRig(t)
	rig.warm(t)
	rig.mustWrite(testSlot, "early")
	if got := rig.wal.syncCalls.Load(); got != 1 {
		t.Fatalf("SCENARIO NOT REACHED: the first buffered write made a SyncThrough call (%d in all)", got)
	}
	rig.advance(bufferedWindowCap + time.Millisecond)
	rig.mustWrite(testSlot, "late")
	if got := rig.wal.syncCalls.Load(); got != 2 {
		t.Fatalf("a buffered write behind an unsynced write older than %v made %d SyncThrough calls in all, want 2: it must wait for its own fsync", bufferedWindowCap, got)
	}
	if got := rig.capped.Load(); got != 1 {
		t.Fatalf("the capped counter is %d, want 1", got)
	}
	if got := rig.wal.SyncedSequence(); got < rig.wal.LastSequence() {
		t.Fatalf("the capped write was answered with the log synced through %d of %d", got, rig.wal.LastSequence())
	}
}

// TestADurableWriterCoveringTheWindowKeepsBufferedWritesUncapped is T22 (F2): durable writers keep the
// log synced for three seconds of the window's clock, and the flusher's covering ticks restart the
// window each time, so no buffered write is capped.
func TestADurableWriterCoveringTheWindowKeepsBufferedWritesUncapped(t *testing.T) {
	rig := newBufferedRig(t)
	rig.warm(t)
	rig.mustWrite(testSlot, "b1")
	callsBefore := rig.wal.syncCalls.Load()
	for step := range 4 {
		rig.advance(900 * time.Millisecond)
		rig.topo.setBuffered(false)
		rig.mustWrite(testSlot, "durable"+strings.Repeat("d", step))
		rig.topo.setBuffered(true)
		rig.tick(t)
		rig.mustWrite(testSlot, "buf"+strings.Repeat("b", step+3))
	}
	if got := rig.capped.Load(); got != 0 {
		t.Fatalf("%d buffered writes were capped while durable writers kept the log synced: the window never restarts", got)
	}
	// Four durable writes made four calls; no buffered write made one.
	if got := rig.wal.syncCalls.Load() - callsBefore; got != 4 {
		t.Fatalf("the writers made %d SyncThrough calls over four durable and five buffered writes, want 4 (the durable ones)", got)
	}
}

// TestTheFlusherSyncsOnItsTickAndStopsBeforeTheLogCloses is T12: the tick makes the log durable through
// the highest acknowledged cursor; stop ends the flusher and waits for it, and a write acknowledged
// after it takes the durable path and starts no goroutine.
func TestTheFlusherSyncsOnItsTickAndStopsBeforeTheLogCloses(t *testing.T) {
	rig := newBufferedRig(t)
	rig.warm(t)
	rig.mustWrite(testSlot, "b1")
	rig.mustWrite(testSlot, "b22")
	last := rig.wal.LastSequence()
	if got := rig.wal.SyncedSequence(); got >= last {
		t.Fatalf("SCENARIO NOT REACHED: the log is synced through %d of %d before the tick", got, last)
	}
	rig.tick(t)
	if got := rig.wal.SyncedSequence(); got < last {
		t.Fatalf("after a tick the log is synced through %d, want %d", got, last)
	}
	if got := rig.flushed.Load(); got != 1 {
		t.Fatalf("the flush counter is %d after one fsync-making tick, want 1", got)
	}
	if got := rig.tickersStarted.Load(); got != 1 {
		t.Fatalf("%d tickers started for two writes, want 1", got)
	}

	rig.win.stop()
	rig.win.mu.Lock()
	started := rig.win.started
	rig.win.mu.Unlock()
	if started {
		t.Fatal("the flusher is still marked started after stop")
	}
	callsBefore := rig.wal.syncCalls.Load()
	rig.mustWrite(testSlot, "after-stop")
	if got := rig.wal.syncCalls.Load() - callsBefore; got != 1 {
		t.Fatalf("a write after stop made %d SyncThrough calls, want 1: it takes the durable path", got)
	}
	if got := rig.tickersStarted.Load(); got != 1 {
		t.Fatalf("a write after stop started a ticker (%d in all)", got)
	}
}

// TestNoFlusherRunsBeforeTheFirstBufferedWrite is T13: until the first buffered acknowledgement there is
// no goroutine, ticker or fsync, and the barrier is a no-op.
func TestNoFlusherRunsBeforeTheFirstBufferedWrite(t *testing.T) {
	rig := newBufferedRig(t)
	rig.warm(t)
	rig.topo.setBuffered(false)
	rig.mustWrite(testSlot, "durable1")
	rig.win.mu.Lock()
	started, high := rig.win.started, rig.win.high
	rig.win.mu.Unlock()
	if started || high != 0 || rig.tickersStarted.Load() != 0 || rig.win.used.Load() {
		t.Fatalf("after durable writes only: started %v, high %d, tickers %d, used %v; want none", started, high, rig.tickersStarted.Load(), rig.win.used.Load())
	}
	before := rig.wal.syncCalls.Load()
	if err := rig.win.barrier(); err != nil {
		t.Fatalf("the barrier of an unused window: %v", err)
	}
	if got := rig.wal.syncCalls.Load(); got != before {
		t.Fatalf("the barrier of an unused window called SyncThrough %d times", got-before)
	}
	rig.topo.setBuffered(true)
	rig.mustWrite(testSlot, "buffered2")
	if got := rig.tickersStarted.Load(); got != 1 {
		t.Fatalf("the first buffered write started %d tickers, want 1", got)
	}
}

// TestAStoreSyncWithNoBufferedWriteAddsNoLogFsync is T1d: the barrier the store calls is nil-returning
// and adds no fsync when no buffered acknowledgement was made, even with an unsynced entry in the log.
func TestAStoreSyncWithNoBufferedWriteAddsNoLogFsync(t *testing.T) {
	rig := newBufferedRig(t)
	rig.warm(t)
	fsyncs := rig.fsyncs.Load()
	if err := rig.win.barrier(); err != nil {
		t.Fatalf("barrier: %v", err)
	}
	if got := rig.fsyncs.Load(); got != fsyncs {
		t.Fatalf("a barrier with no buffered acknowledgement made %d log fsyncs", got-fsyncs)
	}
	if got := rig.barriered.Load(); got != 0 {
		t.Fatalf("the barrier-fsync counter is %d, want 0", got)
	}
	// With a buffered acknowledgement the barrier fsyncs, once, and a second one finds nothing to do.
	rig.mustWrite(testSlot, "buf22")
	if err := rig.win.barrier(); err != nil {
		t.Fatalf("barrier: %v", err)
	}
	if err := rig.win.barrier(); err != nil {
		t.Fatalf("barrier: %v", err)
	}
	if got := rig.barriered.Load(); got != 1 {
		t.Fatalf("the barrier-fsync counter is %d after two barriers over one unsynced write, want 1", got)
	}
	if got := rig.wal.SyncedSequence(); got < rig.wal.LastSequence() {
		t.Fatalf("the barrier left the log synced through %d of %d", got, rig.wal.LastSequence())
	}
}

// TestABufferedEntryBehindAnUnprovedOneFallsBackToItsFsync is T14: an entry whose fsync has not returned
// stands at the head of the pair's pending list. A buffered write behind it must not be applied on the
// strength of "buffered": it makes its own fsync (which covers the one ahead) and is answered after it.
// Applying with durable = its own cursor, not the log's synced sequence, would answer it unsynced.
func TestABufferedEntryBehindAnUnprovedOneFallsBackToItsFsync(t *testing.T) {
	rig := newBufferedRig(t)
	rig.warm(t)
	rig.topo.setBuffered(false)
	first := make(chan struct{}, 1)
	releaseFirst := make(chan struct{})
	var blocked atomic.Bool
	override := func(uint64) (bool, error) {
		if blocked.CompareAndSwap(false, true) {
			first <- struct{}{}
			<-releaseFirst
		}
		return false, nil
	}
	asFunc := override
	rig.wal.syncOverride.Store(&asFunc)
	t.Cleanup(func() { rig.wal.syncOverride.Store(nil) })

	aheadDone := make(chan error, 1)
	go func() {
		_, err := rig.write(testSlot, "ahead1")
		aheadDone <- err
	}()
	select {
	case <-first:
	case <-time.After(10 * time.Second):
		t.Fatal("the write ahead never reached its fsync")
	}
	rig.topo.setBuffered(true)
	if _, err := rig.write(testSlot, "behind22"); err != nil {
		t.Fatalf("the buffered write behind the unproved one: %v", err)
	}
	if synced, last := rig.wal.SyncedSequence(), rig.wal.LastSequence(); synced < last {
		t.Fatalf("the buffered write behind an unproved entry was answered with the log synced through %d of %d: it was applied on the strength of 'buffered'", synced, last)
	}
	close(releaseFirst)
	if err := <-aheadDone; err != nil {
		t.Fatalf("the write ahead: %v", err)
	}
	if !rig.hasDocument(testSlot, "ahead1") || !rig.hasDocument(testSlot, "behind22") {
		t.Fatal("a write is missing after both were answered")
	}
}

// TestAFailedBufferedFlushPoisonsTheLogAndReportsTheRange is T4: the flusher's fsync fails. R14 is
// logged once, with the range of sequences and the database; the failure counter is 1 however often
// failed is called; and writes to the buffered database and to a durable one are refused (the log
// refuses once an fsync failed: storage.WAL.waitForSync poisons it, and this fixture models that with
// the append failure it causes).
func TestAFailedBufferedFlushPoisonsTheLogAndReportsTheRange(t *testing.T) {
	rig := newBufferedRig(t)
	logged := captureNodeLog(t)
	rig.warm(t)
	rig.mustWrite(testSlot, "b22")
	rig.mustWrite(testSlot, "b333")
	last := rig.wal.LastSequence()
	synced := rig.wal.SyncedSequence()

	failure := errors.New("fsync: input/output error")
	fail := func(uint64) (bool, error) { return true, failure }
	rig.wal.syncOverride.Store(&fail)
	t.Cleanup(func() { rig.wal.syncOverride.Store(nil) })
	// One tick: the flusher's fsync fails and it ends. stop waits for that end, so the report is complete.
	select {
	case rig.ticks <- time.Unix(0, rig.clock.Load()):
	case <-time.After(10 * time.Second):
		t.Fatal("the flusher took no tick within 10 s: it is not running")
	}
	rig.win.stop()
	rig.win.failed(failure) // a second report counts and logs nothing more
	rig.wal.failing.Store(true)

	if got := rig.flushFailed.Load(); got != 1 {
		t.Fatalf("the failure counter is %d after the flusher's failure and one more report, want 1", got)
	}
	text := logged.String()
	if got := strings.Count(text, "could not fsync its write-ahead log"); got != 1 {
		t.Fatalf("R14 was logged %d times, want once:\n%s", got, text)
	}
	for _, want := range []string{"node n1", failure.Error(), "log sequences " + strconv.FormatUint(synced+1, 10) + " to " + strconv.FormatUint(last, 10), "load"} {
		if !strings.Contains(text, want) {
			t.Errorf("R14 lacks %q:\n%s", want, text)
		}
	}
	// Refused is an error or an answer that applied nothing.
	refused := func(id string) bool {
		answer, err := rig.write(testSlot, id)
		return err != nil || answer.Outcome != machine.OutcomeApplied
	}
	if !refused("more4444") {
		t.Error("a write to the buffered database was applied after the flush failed")
	}
	rig.topo.setBuffered(false)
	if !refused("durable55555") {
		t.Error("a write to a durable database was applied after the flush failed")
	}
}

// TestAWriteAfterAFailedFlushIsNotAnsweredBeforeItsFsync: the flusher ends on a failed fsync and the log is
// poisoned, but the window is not stopped. A buffered write appended after the report must not be answered
// applied, because it lies above the range R14 named: acknowledge must make it wait for its own fsync, which
// returns the poison. Against: a window that stays open after failed().
func TestAWriteAfterAFailedFlushIsNotAnsweredBeforeItsFsync(t *testing.T) {
	rig := newBufferedRig(t)
	rig.warm(t)
	rig.mustWrite(testSlot, "b22")
	failure := errors.New("fsync: input/output error")
	fail := func(uint64) (bool, error) { return true, failure }
	rig.wal.syncOverride.Store(&fail)
	t.Cleanup(func() { rig.wal.syncOverride.Store(nil) })
	select {
	case rig.ticks <- time.Unix(0, rig.clock.Load()):
	case <-time.After(10 * time.Second):
		t.Fatal("the flusher took no tick within 10 s: it is not running")
	}
	deadline := time.Now().Add(10 * time.Second)
	for rig.flushFailed.Load() != 1 {
		if time.Now().After(deadline) {
			t.Fatal("the flusher's failure was not reported within 10 s")
		}
		time.Sleep(time.Millisecond) //nolint:forbidigo // waits for the flusher's report, which has no signal
	}
	// No stop(): the window is as the flusher left it.
	if wait := rig.win.acknowledge(rig.wal.LastSequence()+5, 1); !wait {
		t.Fatal("a buffered write was acknowledged without waiting after the window's flush failed")
	}
	if got := rig.flushFailed.Load(); got != 1 {
		t.Fatalf("the failure counter is %d after one failed flush and one refused write, want 1", got)
	}
	rig.win.failed(failure) // a later report of the same poisoning counts and logs nothing more
	if got := rig.flushFailed.Load(); got != 1 {
		t.Fatalf("the failure counter is %d after a second report of one poisoning, want 1", got)
	}
}
