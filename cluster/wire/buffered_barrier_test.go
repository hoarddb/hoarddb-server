package wire

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/transport"
)

// syncLog is the two methods of the log a window uses, counting the SyncThrough calls and failing on demand.
type syncLog struct {
	Appender
	synced  atomic.Uint64
	asked   atomic.Uint64
	calls   atomic.Int64
	failure atomic.Pointer[error]
}

func (l *syncLog) SyncedSequence() uint64 { return l.synced.Load() }

func (l *syncLog) SyncThrough(seq uint64) error {
	l.calls.Add(1)
	l.asked.Store(seq)
	if failure := l.failure.Load(); failure != nil {
		return *failure
	}
	l.synced.Store(max(l.synced.Load(), seq))
	return nil
}

// TestAPositionAnswerAndASeedCutWaitForTheLogToCoverAnAnsweredWrite is T15: what a node tells a peer, a
// position or a seed cut, rests on applied state that may hold a write acknowledged before its fsync. The
// answer is given after the log is made durable through that write, and a failure to do so is the
// answer's error: the asker sees silence and keeps its hold.
func TestAPositionAnswerAndASeedCutWaitForTheLogToCoverAnAnsweredWrite(t *testing.T) {
	g := newGateNode(t)
	g.release()
	log := &syncLog{}
	log.synced.Store(4)
	window := newBufferedWindow(log, "n1", func(uint64) string { return "log" }, bufferedObservers{})
	window.tick = func(time.Duration) (<-chan time.Time, func()) { return make(chan time.Time), func() {} }
	t.Cleanup(window.stop)
	if window.acknowledge(9, g.db) {
		t.Fatal("the window made the first acknowledgement wait")
	}
	g.node.buffered = window
	// Pinned, so the fill of the host's disk does not decide whether a seed registration is admitted.
	g.node.cl.seed.opt.DiskUsedPct = func() (int, error) { return 1, nil }

	covered := func(what string) {
		t.Helper()
		if log.calls.Load() != 1 || log.asked.Load() != 9 || log.SyncedSequence() != 9 {
			t.Fatalf("%s: SyncThrough was called %d times, last for %d, synced through %d; want one call for 9", what, log.calls.Load(), log.asked.Load(), log.SyncedSequence())
		}
	}
	g.position(g.calmSlot, g.calmDB)
	covered("a position answer")

	// Nothing unsynced is left: a second answer makes no call.
	g.position(g.calmSlot, g.calmDB)
	if log.calls.Load() != 1 {
		t.Fatalf("a position answer with nothing unsynced made %d calls in all, want 1", log.calls.Load())
	}

	// A batch of positions.
	batchBody, err := EncodePositionBatchQuery(PositionBatchQuery{Bitmap: BitmapOfSlots([]uint16{g.calmSlot})})
	if err != nil {
		t.Fatal(err)
	}
	batch := func() (*transport.Message, error) {
		return g.node.serveData(context.Background(), transport.Handshake{NodeID: "peer"},
			transport.Message{Env: g.envelope(kindPositionBatchQuery, 0, g.calmDB), Body: batchBody})
	}

	// A second unsynced write, then a failing log: the answer is the error, for each kind of answer.
	broken := errors.New("fsync: input/output error")
	window.acknowledge(12, g.db)
	log.failure.Store(&broken)
	if reply, err := g.askPosition(g.calmSlot, g.calmDB); reply != nil || !errors.Is(err, broken) {
		t.Fatalf("a position answer with the log failing: reply %v, error %v; want no reply and the log's error", reply, err)
	}
	if reply, err := batch(); reply != nil || !errors.Is(err, broken) {
		t.Fatalf("a batch of position answers with the log failing: reply %v, error %v; want no reply and the log's error", reply, err)
	}
	if reply, err := g.registerSeed(g.calmSlot, g.calmDB, 7); reply != nil || !errors.Is(err, broken) {
		t.Fatalf("a seed registration with the log failing: reply %v, error %v; want no reply and the log's error", reply, err)
	}
	if pins := g.node.cl.seed.Pins(); pins != 0 {
		t.Fatalf("the refused seed registration left %d pins", pins)
	}

	// The log recovers (a real poisoned log does not; a fresh window stands for the restarted node): the
	// batch and the seed answer, each after a barrier that reached the acknowledged cursor.
	log.failure.Store(nil)
	window = newBufferedWindow(log, "n1", func(uint64) string { return "log" }, bufferedObservers{})
	window.tick = func(time.Duration) (<-chan time.Time, func()) { return make(chan time.Time), func() {} }
	t.Cleanup(window.stop)
	g.node.buffered = window
	window.acknowledge(15, g.db)
	if _, err := batch(); err != nil {
		t.Fatalf("the batch of position answers: %v", err)
	}
	if log.synced.Load() != 15 {
		t.Fatalf("after a batch answer the log is synced through %d, want 15", log.synced.Load())
	}
	window.acknowledge(18, g.db)
	if _, err := g.registerSeed(g.calmSlot, g.calmDB, 8); err != nil {
		t.Fatalf("the seed registration: %v", err)
	}
	if log.synced.Load() != 18 {
		t.Fatalf("after a seed cut the log is synced through %d, want 18", log.synced.Load())
	}
}
