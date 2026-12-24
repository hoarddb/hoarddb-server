package wire

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// TestTailCursorInsideASkipReadsTheNextRecord: a pair's TailCursor that falls inside
// a recorded skip reaches a read as its floor and as its anchor, and in both places
// the read moves past the skip to the next record after it and never a different
// one. A read up to a position whose own record was cut never finds that record and
// runs on to the end of the log; the test pins what it returns. Break: remove the
// pastSkip call in WAL.OpenCursor, or the pastSkip check in WAL.drainSegment.
func TestTailCursorInsideASkipReadsTheNextRecord(t *testing.T) {
	t.Run("as the read floor", func(t *testing.T) {
		source := newU32Node(t, "source", nil)
		source.ownRun(u32Epoch, 1, 3)
		if moved, err := source.wal.FastForward(10); err != nil || !moved {
			t.Fatalf("FastForward(10) = %v, %v, want the log moved", moved, err)
		}
		source.ownAppend(u32Slot, u32Pos(u32Epoch, 4), cluster.Position{})
		source.ownAppend(u32Slot, u32Pos(u32Epoch, 5), cluster.Position{})
		source.pairs.With(u32Slot, u32DB, func(p *cluster.Pair) {
			p.AppliedPos = u32Pos(u32Epoch, 3)
			p.AppendedSeq, p.AppendedEpoch = 4, u32Epoch
			p.TailCursor = 7 // inside the skip after sequence 3 through 10
		})
		chunk, err := source.rep.ServeCatchUp(context.Background(), CatchUpRequest{
			Slot: u32Slot, DB: u32DB, Node: "copy", Epoch: u32Epoch, From: u32Pos(u32Epoch, 4),
		})
		if err != nil {
			t.Fatalf("a catch-up whose read floor lies inside the skip: %v, want the next record", err)
		}
		if len(chunk.Records) != 1 || chunk.Records[0].Pos != u32Pos(u32Epoch, 4) || chunk.Records[0].Cursor != 11 {
			t.Fatalf("the catch-up from a floor inside the skip returned %v; want only 7:4 at sequence 11", recordPositions(chunk.Records))
		}
	})

	t.Run("as the catch-up anchor", func(t *testing.T) {
		source := newU32Node(t, "source", nil)
		source.rep.catchUpWindow = 1
		source.ownRun(u32Epoch, 1, 3)
		if moved, err := source.wal.FastForward(10); err != nil || !moved {
			t.Fatalf("FastForward(10) = %v, %v, want the log moved", moved, err)
		}
		source.ownAppend(u32Slot, u32Pos(u32Epoch, 4), cluster.Position{})
		source.ownAppend(u32Slot, u32Pos(u32Epoch, 5), cluster.Position{})
		source.pairs.With(u32Slot, u32DB, func(p *cluster.Pair) {
			p.AppliedPos = u32Pos(u32Epoch, 4)
			p.AppendedSeq, p.AppendedEpoch = 4, u32Epoch
			p.TailCursor = 7 // inside the skip after sequence 3 through 10
		})
		chunk, err := source.rep.ServeCatchUp(context.Background(), CatchUpRequest{
			Slot: u32Slot, DB: u32DB, Node: "copy", Epoch: u32Epoch, From: u32Pos(u32Epoch, 4),
		})
		if err != nil {
			t.Fatalf("a catch-up anchored inside the skip: %v, want the next record", err)
		}
		if len(chunk.Records) != 1 || chunk.Records[0].Pos != u32Pos(u32Epoch, 4) || chunk.Records[0].Cursor != 11 {
			t.Fatalf("the catch-up anchored inside the skip returned %v; want only 7:4 at sequence 11", recordPositions(chunk.Records))
		}
	})

	t.Run("appended cursor whose record was cut", func(t *testing.T) {
		source := newU32Node(t, "source", nil)
		source.ownRun(u32Epoch, 1, 4)
		if moved, err := source.wal.FastForward(10); err != nil || !moved {
			t.Fatalf("FastForward(10) = %v, %v, want the log moved", moved, err)
		}
		source.ownAppend(u32Slot+1, u32Pos(u32Epoch, 1), cluster.Position{})
		source.pairs.With(u32Slot, u32DB, func(p *cluster.Pair) {
			p.AppliedPos = u32Pos(u32Epoch, 5)
			p.TailCursor = 7 // the cut record's sequence, inside the skip after 4 through 10
		})
		key := pairKey{u32Slot, u32DB}
		upTo := u32Pos(u32Epoch, 5)
		cursor := source.rep.appendedCursor(key, upTo)
		if cursor != 7 {
			t.Fatalf("appendedCursor(%s) = %d, want the cut record's TailCursor 7", upTo, cursor)
		}
		read, err := readPairRecords(context.Background(), source.wal, key, pairRead{
			from: 1, after: u32Pos(u32Epoch, 4), records: 1024, bytes: 1 << 20,
			upTo: upTo, upToCursor: cursor,
		})
		if err != nil {
			t.Fatalf("reading up to the cut record: %v, want no error", err)
		}
		if len(read.records) != 0 {
			t.Fatalf("reading up to the cut record returned %v, want no record", recordPositions(read.records))
		}
		if read.next != 12 {
			t.Fatalf("reading up to the cut record stopped at sequence %d, want it to run to the end of the log after sequence 11", read.next)
		}
		_, err = source.rep.ServeCatchUp(context.Background(), CatchUpRequest{
			Slot: u32Slot, DB: u32DB, Node: "copy", Epoch: u32Epoch, From: upTo,
		})
		if u32Code(err) != cluster.CodeLogBelowHorizon {
			t.Fatalf("the catch-up up to a cut record answered %v, want LOG_BELOW_HORIZON", err)
		}
	})
}

func recordPositions(records []PairRecord) []cluster.Position {
	positions := make([]cluster.Position, 0, len(records))
	for _, record := range records {
		positions = append(positions, record.Pos)
	}
	return positions
}
