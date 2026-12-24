package wire

import (
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hoarddb/hoarddb-server/storage"
)

// The buffered window is the node's side of durability: buffered. A write to a buffered database is
// appended to the node's one log unsynced and answered without waiting for the fsync; one flusher per
// node fsyncs the log every bufferedFlushInterval. Because the log is shared, any fsync covers a prefix
// of it, buffered entries included. The invariant the whole design rests on: nothing becomes durable in
// the store, or is reported to a peer, before the log entries it depends on are durable. barrier is how
// the store, a position answer and a seed cut keep it.
//
// Cost: per node one goroutine and one ticker, started by the first buffered acknowledgement, one
// mutex, two words and the ids of the buffered databases written since the last covering flush; nothing
// per bucket or per store, no metric per database.

const (
	// bufferedFlushInterval is how often the flusher fsyncs the log: a fixed 100 ms, not a setting.
	bufferedFlushInterval = 100 * time.Millisecond
	// bufferedWindowCap is the age of the oldest acknowledged-unsynced write at which buffered writes
	// wait for their own fsync, so the loss window never grows past about this plus one fsync.
	bufferedWindowCap = time.Second
)

// bufferedWindow is the node's buffered acknowledgements. Its zero value is not usable; newBufferedWindow
// builds it. Every method is safe for concurrent use.
type bufferedWindow struct {
	log   Appender
	node  string
	names func(db uint64) string
	// now and tick are the clock and the ticker, seams a test replaces.
	now  func() time.Time
	tick func(interval time.Duration) (ticks <-chan time.Time, stop func())

	observers bufferedObservers

	// used is set by the first acknowledgement and never cleared: until then barrier is one atomic load.
	used atomic.Bool

	mu sync.Mutex
	// high is the highest acknowledged cursor; since is when the oldest write acknowledged since the last
	// covering flush was acknowledged (zero when none); dbs are the buffered databases acknowledged since.
	high  uint64
	since time.Time
	dbs   map[uint64]struct{}
	// started and stopped guard the flusher's life: it starts under the lock with the first
	// acknowledgement and never after stop.
	started, stopped bool
	stopCh           chan struct{}
	wg               sync.WaitGroup
	// reported is set by the first lost-writes line: it is logged once per process (one window
	// per node).
	reported bool
	// poisoned is set by the first failed fsync while the window holds buffered writes. From then on
	// acknowledge answers wait: a write appended after the report lies above the range it named, so it
	// takes its own fsync and gets the log's poison as its error instead of being answered applied.
	poisoned bool
}

// bufferedObservers are the node's counters, fed through NodeConfig. Any may be nil; none may block.
type bufferedObservers struct {
	Flushed      func()
	FlushFailed  func()
	Capped       func()
	BarrierFsync func()
	// Unsynced is told the age in seconds of the oldest acknowledged-unsynced write after each tick.
	Unsynced func(seconds float64)
}

// newBufferedWindow builds the window over log. names turns a database id into the name the
// lost-writes line prints.
func newBufferedWindow(log Appender, node string, names func(db uint64) string, observers bufferedObservers) *bufferedWindow {
	return &bufferedWindow{
		log: log, node: node, names: names, observers: observers,
		now: time.Now, tick: realTicker,
		dbs: map[uint64]struct{}{}, stopCh: make(chan struct{}),
	}
}

// realTicker is the production ticker seam.
func realTicker(interval time.Duration) (<-chan time.Time, func()) {
	ticker := time.NewTicker(interval)
	return ticker.C, ticker.Stop
}

// acknowledge records that the write at cursor, to buffered database db, is about to be applied and
// answered before its fsync, and reports whether it must wait for the fsync instead: the window is
// stopped, or the oldest acknowledged-unsynced write is older than bufferedWindowCap. It raises high
// before the caller applies anything, which is what lets barrier cover every commit a store holds.
func (b *bufferedWindow) acknowledge(cursor, db uint64) (wait bool) {
	b.mu.Lock()
	if b.stopped || b.poisoned {
		b.mu.Unlock()
		return true
	}
	now := b.now()
	if !b.since.IsZero() && now.Sub(b.since) > bufferedWindowCap {
		b.mu.Unlock()
		if b.observers.Capped != nil {
			b.observers.Capped()
		}
		return true
	}
	b.high = max(b.high, cursor)
	if b.since.IsZero() {
		b.since = now
	}
	b.dbs[db] = struct{}{}
	b.used.Store(true)
	if !b.started {
		// Under the lock, so a stop that follows sees started and waits for this goroutine, and an
		// acknowledgement after stop never starts one.
		b.started = true
		ticks, stopTicker := b.tick(bufferedFlushInterval)
		b.wg.Add(1)
		go b.run(ticks, stopTicker)
	}
	b.mu.Unlock()
	return false
}

// run is the flusher: every tick it makes the log durable through the highest acknowledged cursor.
func (b *bufferedWindow) run(ticks <-chan time.Time, stopTicker func()) {
	defer b.wg.Done()
	defer stopTicker()
	for {
		select {
		case <-b.stopCh:
			return
		case started := <-ticks:
			if !b.flush(started) {
				return
			}
		}
	}
}

// flush is one tick. It reports false when the flusher must end: the log closed (the node is stopping)
// or the fsync failed (the log is poisoned and failed has reported it).
func (b *bufferedWindow) flush(started time.Time) bool {
	b.mu.Lock()
	high := b.high
	b.mu.Unlock()
	if high > b.log.SyncedSequence() {
		if err := b.log.SyncThrough(high); err != nil {
			if errors.Is(err, storage.ErrLogClosed) {
				return false
			}
			b.failed(err)
			return false
		}
		if b.observers.Flushed != nil {
			b.observers.Flushed()
		}
	}
	// A covering flush, whether this tick's fsync or a durable writer's earlier one covered high: the
	// writes acknowledged up to high are on disk, so the window restarts. A write acknowledged while the
	// fsync ran is above high; its age is over-estimated as the tick's start, never under-estimated.
	b.mu.Lock()
	if b.high <= high {
		b.since = time.Time{}
		clear(b.dbs)
	} else {
		b.since = started
	}
	var age float64
	if !b.since.IsZero() {
		age = b.now().Sub(b.since).Seconds()
	}
	b.mu.Unlock()
	if b.observers.Unsynced != nil {
		b.observers.Unsynced(age)
	}
	return true
}

// barrier makes the log durable through every entry acknowledged so far, or reports why it cannot.
// It is nil, at the cost of one atomic load, when no buffered write was ever acknowledged, and for a node
// with no window at all (a nil *bufferedWindow). An error,
// ErrLogClosed included, is a failed flush: it is reported as one and returned.
func (b *bufferedWindow) barrier() error {
	if b == nil || !b.used.Load() {
		return nil
	}
	b.mu.Lock()
	high := b.high
	b.mu.Unlock()
	if high <= b.log.SyncedSequence() {
		return nil
	}
	if b.observers.BarrierFsync != nil {
		b.observers.BarrierFsync()
	}
	if err := b.log.SyncThrough(high); err != nil {
		b.failed(err)
		return fmt.Errorf("making the log durable through sequence %d before the node's state is made durable or reported: %w", high, err)
	}
	return nil
}

// failed counts one failed flush and, once per process and only when acknowledged writes are not on
// disk, logs the lost-writes line: the range and the databases that may have lost writes. The log is
// poisoned by the failed fsync itself (storage.WAL.waitForSync), so the node refuses every later
// write.
func (b *bufferedWindow) failed(cause error) {
	b.mu.Lock()
	if b.poisoned || !b.used.Load() {
		// One poisoning counts once, and a failed fsync of a node that acknowledged no buffered write is
		// the durable path's own failure, not a buffered one.
		b.mu.Unlock()
		return
	}
	b.poisoned = true
	high, since := b.high, b.since
	dbs := make([]uint64, 0, len(b.dbs))
	for db := range b.dbs {
		dbs = append(dbs, db)
	}
	report := high > b.log.SyncedSequence() && !b.reported
	if report {
		b.reported = true
	}
	b.mu.Unlock()
	if b.observers.FlushFailed != nil {
		b.observers.FlushFailed()
	}
	if !report {
		return
	}
	names := make([]string, 0, len(dbs))
	for _, db := range dbs {
		names = append(names, b.names(db))
	}
	sort.Strings(names)
	var ms int64
	if !since.IsZero() {
		ms = b.now().Sub(since).Milliseconds()
	}
	slog.Error(fmt.Sprintf("buffered durability: node %s could not fsync its write-ahead log (%v). "+
		"Writes acknowledged to buffered databases at log sequences %d to %d, the last %d ms of them, may be lost: %s. "+
		"The node refuses every write until it restarts. Restart it with the same data directory, then reload what was "+
		"written to those databases since their last confirmed sync from its source.",
		b.node, cause, b.log.SyncedSequence()+1, high, ms, strings.Join(names, ", ")))
}

// stop ends the flusher and waits for it. After it, acknowledge answers wait, so a write takes the
// durable path (whose fsync reports a closed log as it does today). Node.Close calls it before the log
// closes.
func (b *bufferedWindow) stop() {
	b.mu.Lock()
	b.stopped = true
	if b.started {
		close(b.stopCh)
		b.started = false
	}
	b.mu.Unlock()
	b.wg.Wait()
}

// databaseNameForReport is the name the lost-writes line prints for a database id; the id when the
// node's topology does not know it (it cannot be missing for a database a buffered write was
// acknowledged to, so this is only for a report written while the node is opening or closing).
func (n *Node) databaseNameForReport(db uint64) string {
	if n.topology != nil {
		if name, found := n.topology.DatabaseName(db); found {
			return name
		}
	}
	return fmt.Sprintf("database %d", db)
}
