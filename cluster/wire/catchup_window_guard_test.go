package wire

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// The guards of BUG-0980's R-1 step 3 (the BUG-0980 note, section 6): each
// protects the windowed read and names, in its [BREAK] line, the one edit that turns it red.

// smallSegmentSource is windowSource over a log of 4 KiB segments, so a test can cut its front.
func smallSegmentSource(t *testing.T, batchBytes int, mutate func(*ReplicatorConfig)) (*u32Node, *countingLog) {
	t.Helper()
	wal, err := storage.OpenWALWithOptions(t.TempDir(), nil, storage.WALOptions{SegmentBytes: 4 << 10})
	if err != nil {
		t.Fatalf("OpenWALWithOptions: %v", err)
	}
	t.Cleanup(func() {
		if err := wal.Close(); err != nil {
			t.Errorf("closing the small-segment WAL: %v", err)
		}
	})
	var counted *countingLog
	source := newU32Node(t, "source", func(cfg *ReplicatorConfig) {
		counted = &countingLog{Log: wal, batchBytes: batchBytes}
		cfg.Log = counted
		if mutate != nil {
			mutate(cfg)
		}
	})
	source.wal = wal
	return source, counted
}

// positions lists the positions of a chunk's records.
func positions(records []PairRecord) []cluster.Position {
	out := make([]cluster.Position, len(records))
	for i, record := range records {
		out[i] = record.Pos
	}
	return out
}

// TestACatchUpWidensUntilTheFrontIsProved: a requester whose next record is 30,000 entries before
// the pair's tail gets every record from that one on, in order, after windows that widen until the
// front is proved, at a cost of at most 5.4 x 30,000 + 4,096 entries on a log of 230,000.
// [BREAK: answer from the first window that holds any record above held]
func TestACatchUpWidensUntilTheFrontIsProved(t *testing.T) {
	source, counted := windowSource(t, 4096, nil)
	source.ownRun(u32Epoch, 1, 2)
	next := fillOthers(t, source, 1, 200000)
	source.ownAppend(u32Slot, u32Pos(u32Epoch, 3), cluster.Position{})
	for seq := uint64(4); seq <= 10; seq++ {
		next = fillOthers(t, source, next, 30000/7)
		source.ownAppend(u32Slot, u32Pos(u32Epoch, seq), cluster.Position{})
	}
	counted.reset()
	chunk, err := source.rep.ServeCatchUp(context.Background(), CatchUpRequest{Slot: u32Slot, DB: u32DB, Node: "copy", From: u32Pos(u32Epoch, 3)})
	if err != nil {
		t.Fatalf("ServeCatchUp: %v", err)
	}
	got := positions(chunk.Records)
	if len(got) != 8 || !current(chunk) {
		t.Fatalf("answer %v (current %v), want 7:3 to 7:10 in a current chunk", got, current(chunk))
	}
	for i, pos := range got {
		if pos != u32Pos(u32Epoch, uint64(3+i)) {
			t.Fatalf("answer %v, want 7:3 to 7:10 in order: the front is not the requester's next record", got)
		}
	}
	if examined, bound := counted.entries.Load(), int64(5.4*30000+4096); examined > bound {
		t.Fatalf("the answer read %d entries for a distance of about 30,000, want at most %d", examined, bound)
	}
}

// TestAChunkCutByItsCapIsARunFromTheRequestersPosition: an answer is always a run of consecutive
// records from the requester's position, short at the end, as a capped forward read returns.
// (a) an older window that hits the cap keeps nothing of the later windows; (b) two windows of 600
// records, neither capped, join to 1,200, and the joined run is cut to the cap of 1,024.
// [BREAK: do not re-apply the caps to the joined run]
func TestAChunkCutByItsCapIsARunFromTheRequestersPosition(t *testing.T) {
	t.Run("an older window hits the cap", func(t *testing.T) {
		source, _ := windowSource(t, 0, func(cfg *ReplicatorConfig) { cfg.ChunkRecords = 4 })
		source.rep.catchUpWindow = 3
		source.ownRun(u32Epoch, 1, 12)
		chunk, err := source.rep.ServeCatchUp(context.Background(), CatchUpRequest{Slot: u32Slot, DB: u32DB, Node: "copy", From: u32Pos(u32Epoch, 2)})
		if err != nil {
			t.Fatalf("ServeCatchUp: %v", err)
		}
		got := positions(chunk.Records)
		if len(got) != 4 || chunk.CaughtUp {
			t.Fatalf("answer %v (caught up %v), want 7:2 to 7:5 and not caught up", got, chunk.CaughtUp)
		}
		for i, pos := range got {
			if pos != u32Pos(u32Epoch, uint64(2+i)) {
				t.Fatalf("answer %v, want 7:2 to 7:5: not a run from the requester's position", got)
			}
		}
	})
	t.Run("two uncapped windows over the cap", func(t *testing.T) {
		source, _ := windowSource(t, 0, nil)
		source.rep.catchUpWindow = 600
		source.ownRun(u32Epoch, 1, 1201)
		chunk, err := source.rep.ServeCatchUp(context.Background(), CatchUpRequest{Slot: u32Slot, DB: u32DB, Node: "copy", From: u32Pos(u32Epoch, 2)})
		if err != nil {
			t.Fatalf("ServeCatchUp: %v", err)
		}
		got := positions(chunk.Records)
		if len(got) != defaultChunkRecords || chunk.CaughtUp {
			t.Fatalf("%d records (caught up %v), want %d and not caught up", len(got), chunk.CaughtUp, defaultChunkRecords)
		}
		for i, pos := range got {
			if pos != u32Pos(u32Epoch, uint64(2+i)) {
				t.Fatalf("record %d is %s, want %s: not a run from the requester's position", i, pos, u32Pos(u32Epoch, uint64(2+i)))
			}
		}
	})
}

// TestANarrowWindowNeverAnswersBelowTheHorizonOrDivergentWrongly: a window that holds nothing the
// requester can start from is widened, never answered from. The horizon is answered only once the
// read has reached the first retained record, and divergent only for an opener whose prevEnd is
// below the requester's position.
// [BREAK: answer the horizon when the first window is empty]
func TestANarrowWindowNeverAnswersBelowTheHorizonOrDivergentWrongly(t *testing.T) {
	t.Run("the needed records lie before an empty first window", func(t *testing.T) {
		source, _ := windowSource(t, 0, nil)
		source.rep.catchUpWindow = 8
		source.ownRun(u32Epoch, 1, 6)
		fillOthers(t, source, 1, 100)
		// A pair seeded and not written since: no tail cursor, so the search starts at the log's end.
		source.pairs.With(u32Slot, u32DB, func(p *cluster.Pair) { p.TailCursor = 0 })
		chunk, err := source.rep.ServeCatchUp(context.Background(), CatchUpRequest{Slot: u32Slot, DB: u32DB, Node: "copy", From: u32Pos(u32Epoch, 4)})
		if err != nil {
			t.Fatalf("ServeCatchUp: %v (the horizon was answered before the read reached the first retained record)", err)
		}
		if got := positions(chunk.Records); len(got) != 3 || got[0] != u32Pos(u32Epoch, 4) || !current(chunk) {
			t.Fatalf("answer %v (current %v), want 7:4 to 7:6 in a current chunk", got, current(chunk))
		}
	})
	t.Run("an opener whose prevEnd is above the requester is not divergent", func(t *testing.T) {
		source, _ := windowSource(t, 0, nil)
		source.rep.catchUpWindow = 2
		source.ownRun(u32Epoch, 1, 5)
		next := fillOthers(t, source, 1, 20)
		source.ownAppend(u32Slot, u32Pos(u32Epoch+1, 1), u32Pos(u32Epoch, 5))
		fillOthers(t, source, next, 1)
		source.ownAppend(u32Slot, u32Pos(u32Epoch+1, 2), cluster.Position{})
		chunk, err := source.rep.ServeCatchUp(context.Background(), CatchUpRequest{Slot: u32Slot, DB: u32DB, Node: "copy", From: u32Pos(u32Epoch, 3)})
		if err != nil || chunk.Divergent {
			t.Fatalf("answer %+v, %v: want records from 7:3, not divergent", chunk, err)
		}
		if got := positions(chunk.Records); len(got) != 5 || got[0] != u32Pos(u32Epoch, 3) || got[3] != u32Pos(u32Epoch+1, 1) || !current(chunk) {
			t.Fatalf("answer %v, want 7:3 to 7:5, 8:1, 8:2 in a current chunk", got)
		}
	})
	t.Run("an opener whose prevEnd is below the requester is divergent", func(t *testing.T) {
		source, _ := windowSource(t, 0, nil)
		source.rep.catchUpWindow = 2
		source.ownRun(u32Epoch, 1, 2)
		next := fillOthers(t, source, 1, 20)
		source.ownAppend(u32Slot, u32Pos(u32Epoch+1, 1), u32Pos(u32Epoch, 2))
		fillOthers(t, source, next, 1)
		source.ownAppend(u32Slot, u32Pos(u32Epoch+1, 2), cluster.Position{})
		chunk, err := source.rep.ServeCatchUp(context.Background(), CatchUpRequest{Slot: u32Slot, DB: u32DB, Node: "copy", From: u32Pos(u32Epoch, 5)})
		if err != nil || !chunk.Divergent || len(chunk.Records) != 0 {
			t.Fatalf("answer %+v, %v: want divergent with no records (the requester holds 7:3 and 7:4, past the opener's prevEnd 7:2)", chunk, err)
		}
	})
}

// TestAHorizonAnswerStillReadsTheRetainedLog pins the second class of the note's section 1: a
// requester below a cut log is answered LOG_BELOW_HORIZON only after the windows reached the
// first retained record, so the answer still reads the whole retained log, once. A change to that
// cost should be deliberate.
// [BREAK: answer the horizon without reaching the first retained record]
func TestAHorizonAnswerStillReadsTheRetainedLog(t *testing.T) {
	source, counted := smallSegmentSource(t, 1, nil)
	source.rep.catchUpWindow = 16
	source.ownRun(u32Epoch, 1, 3)
	next := fillOthers(t, source, 1, 600)
	source.ownRun(u32Epoch, 4, 6)
	fillOthers(t, source, next, 300)
	source.ownAppend(u32Slot, u32Pos(u32Epoch, 7), cluster.Position{})
	if err := source.wal.Truncate(300); err != nil {
		t.Fatalf("cutting the log's front: %v", err)
	}
	first, err := source.wal.FirstSequence()
	if err != nil || first <= 3 {
		t.Fatalf("first retained sequence %d, %v: want the pair's first records gone", first, err)
	}
	retained := int64(source.wal.LastSequence() - first + 1)
	counted.reset()
	_, err = source.rep.ServeCatchUp(context.Background(), CatchUpRequest{Slot: u32Slot, DB: u32DB, Node: "copy", From: u32Pos(u32Epoch, 2)})
	if u32Code(err) != cluster.CodeLogBelowHorizon {
		t.Fatalf("err %v, want LOG_BELOW_HORIZON", err)
	}
	if examined := counted.entries.Load(); examined != retained {
		t.Fatalf("the horizon answer read %d entries, want the %d retained, each once", examined, retained)
	}
}
