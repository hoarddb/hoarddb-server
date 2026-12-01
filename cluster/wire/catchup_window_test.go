package wire

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// windowSource is a source node whose log reads are counted in batches of at most batchBytes.
func windowSource(t *testing.T, batchBytes int, mutate func(*ReplicatorConfig)) (*u32Node, *countingLog) {
	t.Helper()
	var counted *countingLog
	source := newU32Node(t, "source", func(cfg *ReplicatorConfig) {
		counted = &countingLog{Log: cfg.Log, batchBytes: batchBytes}
		cfg.Log = counted
		if mutate != nil {
			mutate(cfg)
		}
	})
	return source, counted
}

// fillOthers appends count entries of another pair (slot u32Slot+1, positions from seq on) to the
// node's log, synced once at the end, and returns the next free seq. Nothing reads them but the
// scan that skips them, so they share one record body.
func fillOthers(t *testing.T, n *u32Node, seq uint64, count int) uint64 {
	t.Helper()
	rec := u32Record(t, u32Pos(u32Epoch, 2), cluster.Position{})
	record := storage.EncodeWALRecord(0, rec.Record.RequestID, rec.Record.Body)
	var last uint64
	for i := 0; i < count; i++ {
		cursor, err := n.wal.AppendUnsyncedFrom("3.41", rec.Record.Class, storage.PositionKey(u32Slot+1, u32DB, storage.LogPosition(u32Pos(u32Epoch, seq))), record, storage.WALOrigin{Kind: storage.WALOriginOwn, Epoch: u32Epoch})
		if err != nil {
			t.Fatalf("appending filler %d: %v", seq, err)
		}
		last, seq = cursor, seq+1
	}
	if count > 0 {
		if err := n.wal.SyncThrough(last); err != nil {
			t.Fatalf("SyncThrough %d: %v", last, err)
		}
	}
	return seq
}

// slowLog is a source's log that costs perEntry for every entry it hands out: the read is the
// cost, as on the J-4 VMs (1.3 us an entry), made large enough to cross a deadline in a test.
type slowLog struct {
	Log
	perEntry time.Duration
}

func (s *slowLog) ReadBatch(cur storage.WALCursor, upTo uint64, maxBytes int) ([]storage.WALEntry, storage.WALCursor, error) {
	batch, next, err := s.Log.ReadBatch(cur, upTo, maxBytes)
	time.Sleep(time.Duration(len(batch)) * s.perEntry)
	return batch, next, err
}

// TestAReadStopsAtTheRecordItWasAskedUpTo (BUG-0980, R-1 step 1): a read asked up to a position
// returns once it holds the source's own record at that position (its log sequence is the one the
// source knows for it). Nothing of the pair at or below it follows in an ordered log, so every entry
// after it is read for nothing; the
// read used to stop only at a record past upTo or at the end of the log, and a catch-up answer cost
// the whole log behind the record it returned.
func TestAReadStopsAtTheRecordItWasAskedUpTo(t *testing.T) {
	var counted *countingLog
	source := newU32Node(t, "source", func(cfg *ReplicatorConfig) {
		counted = &countingLog{Log: cfg.Log, batchBytes: 1}
		cfg.Log = counted
	})
	// The pair's five records among the first 100 entries, then 20,000 entries of another pair.
	for seq := uint64(1); seq <= 5; seq++ {
		for other := 0; other < 19; other++ {
			source.ownAppend(u32Slot+1, u32Pos(u32Epoch, (seq-1)*19+uint64(other)+1), cluster.Position{})
		}
		source.ownAppend(u32Slot, u32Pos(u32Epoch, seq), cluster.Position{})
	}
	upToCursor := source.pairs.ReadView(u32Slot, u32DB).TailCursor
	for seq := uint64(96); seq < 96+20000; seq++ {
		source.ownAppend(u32Slot+1, u32Pos(u32Epoch, seq), cluster.Position{})
	}
	counted.reset()
	read, err := readPairRecords(context.Background(), counted, pairKey{u32Slot, u32DB}, pairRead{
		from: 1, after: u32Pos(u32Epoch, 3), records: 1024, bytes: 1 << 20, upTo: u32Pos(u32Epoch, 5), upToCursor: upToCursor,
	})
	if err != nil {
		t.Fatalf("readPairRecords: %v", err)
	}
	if len(read.records) != 2 || read.records[0].Pos != u32Pos(u32Epoch, 4) || read.records[1].Pos != u32Pos(u32Epoch, 5) {
		t.Fatalf("records %v, want 7:4 and 7:5", read.records)
	}
	if examined := counted.entries.Load(); uint64(examined) > upToCursor {
		t.Fatalf("the read examined %d entries of a %d-entry log to return the record at sequence %d: want at most %d",
			examined, source.wal.LastSequence(), upToCursor, upToCursor)
	}
}

// TestACatchUpBehindTheTailReadsOnlyBackToTheRequestersPosition (BUG-0980, R-1 step 3): a requester
// two records behind the source's tail costs the source the entries back to the first record it
// lacks, not the log. The pair's last three records are in the final 500 entries; the source used
// to read its whole log from the first retained record, 20,000 and then 200,000 entries, to answer.
// The count is under 8,192 and is the same for both logs.
func TestACatchUpBehindTheTailReadsOnlyBackToTheRequestersPosition(t *testing.T) {
	var counts []int64
	for _, others := range []int{20000, 200000} {
		source, counted := windowSource(t, 4096, nil)
		source.ownRun(u32Epoch, 1, 5)
		next := fillOthers(t, source, 1, others)
		source.ownAppend(u32Slot, u32Pos(u32Epoch, 6), cluster.Position{})
		next = fillOthers(t, source, next, 200)
		source.ownAppend(u32Slot, u32Pos(u32Epoch, 7), cluster.Position{})
		next = fillOthers(t, source, next, 200)
		source.ownAppend(u32Slot, u32Pos(u32Epoch, 8), cluster.Position{})
		fillOthers(t, source, next, 50)
		counted.reset()
		chunk, err := source.rep.ServeCatchUp(context.Background(), CatchUpRequest{Slot: u32Slot, DB: u32DB, Node: "copy", From: u32Pos(u32Epoch, 7)})
		if err != nil {
			t.Fatalf("log of %d other entries: ServeCatchUp: %v", others, err)
		}
		if len(chunk.Records) != 2 || chunk.Records[0].Pos != u32Pos(u32Epoch, 7) || chunk.Records[1].Pos != u32Pos(u32Epoch, 8) || !current(chunk) {
			t.Fatalf("log of %d other entries: answer %+v, want 7:7 and 7:8 in a current chunk", others, chunk)
		}
		examined := counted.entries.Load()
		if examined > 8192 {
			t.Errorf("log of %d other entries (%d in all): the answer read %d entries, want at most 8,192", others, source.wal.LastSequence(), examined)
		}
		counts = append(counts, examined)
	}
	if counts[0] != counts[1] {
		t.Errorf("the answer read %d entries on the short log and %d on the long one: its cost grows with the log", counts[0], counts[1])
	}
}

// overBudgetSource is a source whose log costs 30 us an entry: 120,000 entries, the requester's
// next record d entries before the pair's tail.
func overBudgetSource(t *testing.T, d int) *u32Node {
	t.Helper()
	source := newU32Node(t, "source", func(cfg *ReplicatorConfig) { cfg.Log = &slowLog{Log: cfg.Log, perEntry: 30 * time.Microsecond} })
	source.ownRun(u32Epoch, 1, 2)
	next := fillOthers(t, source, 1, 120000-d)
	source.ownAppend(u32Slot, u32Pos(u32Epoch, 3), cluster.Position{})
	fillOthers(t, source, next, d)
	source.ownAppend(u32Slot, u32Pos(u32Epoch, 4), cluster.Position{})
	return source
}

// TestACatchUpWhoseDistanceIsOverTheBudgetIsRefusedTheSameWayEveryTime (BUG-0980 note, review F1):
// R-1 moves the cliff and does not remove it. This writes down what the build does above it, so
// it cannot change unseen: when the requester's distance d costs more than the caller's deadline,
// the deadline ends the call, the source stops reading with it, nothing is applied, the pair is not
// current and the next request asks from the same position. The same log with d of 5,000 is
// answered in time (about 20,000 entries, 0.6 s); that half was red before R-1, when every answer
// read the whole log (3.6 s here). The d of 50,000 reads about 86,000 entries, 2.6 s.
func TestACatchUpWhoseDistanceIsOverTheBudgetIsRefusedTheSameWayEveryTime(t *testing.T) {
	const deadline = 2 * time.Second
	t.Run("d of 50,000 is over the deadline", func(t *testing.T) {
		source := overBudgetSource(t, 50000)
		copyNode := newU32Node(t, "copy", nil)
		for seq := uint64(1); seq <= 2; seq++ {
			copyNode.write(u32Frame(t, u32Epoch, u32Pos(u32Epoch, seq), cluster.Position{}))
		}
		copyNode.catchUpFrom(source, source)
		for attempt := 1; attempt <= 2; attempt++ {
			ctx, cancel := context.WithTimeout(context.Background(), deadline)
			began := time.Now()
			err := copyNode.rep.CatchUp(ctx, u32Slot, u32DB, u32Pos(u32Epoch, 3), 0)
			spent := time.Since(began)
			cancel()
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("attempt %d: err %v, want the caller's deadline", attempt, err)
			}
			if spent > deadline+500*time.Millisecond {
				t.Fatalf("attempt %d: the call took %s with a deadline of %s: the source did not stop reading with it", attempt, spent, deadline)
			}
			if copyNode.applied() != u32Pos(u32Epoch, 2) || copyNode.rep.IsCurrent(u32Slot, u32DB) || copyNode.seeds.count() != 0 {
				t.Fatalf("attempt %d: applied %s, current %v, resets %d: want 7:2, not current, no reset", attempt, copyNode.applied(), copyNode.rep.IsCurrent(u32Slot, u32DB), copyNode.seeds.count())
			}
		}
		copyNode.link.mu.Lock()
		requests := append([]CatchUpRequest(nil), copyNode.link.requests...)
		copyNode.link.mu.Unlock()
		if len(requests) != 2 || requests[0].From != u32Pos(u32Epoch, 3) || requests[1].From != requests[0].From {
			t.Fatalf("requests %+v, want two, both from 7:3", requests)
		}
	})
	t.Run("d of 5,000 is answered", func(t *testing.T) {
		source := overBudgetSource(t, 5000)
		copyNode := newU32Node(t, "copy", nil)
		for seq := uint64(1); seq <= 2; seq++ {
			copyNode.write(u32Frame(t, u32Epoch, u32Pos(u32Epoch, seq), cluster.Position{}))
		}
		copyNode.catchUpFrom(source, source)
		ctx, cancel := context.WithTimeout(context.Background(), deadline)
		defer cancel()
		if err := copyNode.rep.CatchUp(ctx, u32Slot, u32DB, u32Pos(u32Epoch, 3), 0); err != nil {
			t.Fatalf("CatchUp with d of 5,000 under a %s deadline: %v", deadline, err)
		}
		if copyNode.applied() != u32Pos(u32Epoch, 4) || !copyNode.rep.IsCurrent(u32Slot, u32DB) {
			t.Fatalf("applied %s, current %v: want 7:4 and current", copyNode.applied(), copyNode.rep.IsCurrent(u32Slot, u32DB))
		}
	})
}
