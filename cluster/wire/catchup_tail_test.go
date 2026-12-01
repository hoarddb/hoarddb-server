package wire

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// countingLog is a source's log that counts what a catch-up answer costs: the seeks it makes
// and the entries it is handed, its own pair's and every other pair's alike.
type countingLog struct {
	Log
	seeks   atomic.Int64
	entries atomic.Int64
	// batchBytes, when not zero, bounds every batch handed out, so the count is what a read examined
	// and not the rest of a 1 MiB batch it stopped inside. 1 hands out one entry at a time.
	batchBytes int
}

func (c *countingLog) OpenCursor(from uint64) (storage.WALCursor, error) {
	c.seeks.Add(1)
	return c.Log.OpenCursor(from)
}

func (c *countingLog) ReadBatch(cur storage.WALCursor, upTo uint64, maxBytes int) ([]storage.WALEntry, storage.WALCursor, error) {
	if c.batchBytes != 0 {
		maxBytes = min(maxBytes, c.batchBytes)
	}
	batch, next, err := c.Log.ReadBatch(cur, upTo, maxBytes)
	c.entries.Add(int64(len(batch)))
	return batch, next, err
}

func (c *countingLog) reset() {
	c.seeks.Store(0)
	c.entries.Store(0)
}

// tailSource is a source whose log holds five records of the pair, the last at tailSourceTail,
// among others records of another pair: a log that every pair of the node shares.
const tailSourceTail = 5

func tailSource(t *testing.T, others uint64) (*u32Node, *countingLog) {
	t.Helper()
	var counted *countingLog
	source := newU32Node(t, "source", func(cfg *ReplicatorConfig) {
		counted = &countingLog{Log: cfg.Log}
		cfg.Log = counted
	})
	source.ownRun(u32Epoch, 1, tailSourceTail-1)
	for seq := uint64(1); seq <= others; seq++ {
		source.ownAppend(u32Slot+1, u32Pos(u32Epoch, seq), cluster.Position{})
	}
	source.ownAppend(u32Slot, u32Pos(u32Epoch, tailSourceTail), cluster.Position{})
	return source, counted
}

// TestServeCatchUpAtTailReadsNoLogEntries (BUG-0980): a requester that is at the source's tail,
// or past it, is answered from the pair's record. The source used to read the shared log from
// its first retained record to its end to find that it holds nothing for that requester, so a
// join cost pairs times log entries. The count is zero and does not grow with the log; the
// answers are the ones the empty read gave.
// [BREAK: decide caught up and divergent only after readPairRecords, as before]
func TestServeCatchUpAtTailReadsNoLogEntries(t *testing.T) {
	tail := u32Pos(u32Epoch, tailSourceTail)
	cases := []struct {
		name   string
		pinned bool
		from   cluster.Position
		// empty asks a source whose pair holds nothing.
		empty                 bool
		caughtUp, isDivergent bool
	}{
		{name: "at the tail", from: u32Pos(u32Epoch, tailSourceTail+1), caughtUp: true},
		{name: "past the tail in the same epoch", from: u32Pos(u32Epoch, tailSourceTail+3), isDivergent: true},
		{name: "past the tail in a later epoch", from: u32Pos(u32Epoch+1, 2), isDivergent: true},
		{name: "the opener of a later epoch, no pin", from: u32Pos(u32Epoch+1, 1), isDivergent: true},
		{name: "the opener of a later epoch, pin holder", pinned: true, from: u32Pos(u32Epoch+1, 1), caughtUp: true},
		{name: "a pin holder past the tail in the same epoch", pinned: true, from: u32Pos(u32Epoch, tailSourceTail+3), isDivergent: true},
		{name: "an empty pair asked from its first position", empty: true, from: u32Pos(0, 1), caughtUp: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, others := range []uint64{50, 1500} {
				source, counted := tailSource(t, others)
				req := CatchUpRequest{Slot: u32Slot, DB: u32DB, Node: "copy", From: tc.from}
				want := tail
				if tc.empty {
					req.Slot, want = u32Slot+2, cluster.Position{}
				}
				counted.reset()
				serve := source.rep.ServeCatchUp
				if tc.pinned {
					serve = source.rep.ServePinnedCatchUp
				}
				chunk, err := serve(context.Background(), req)
				if err != nil {
					t.Fatalf("log of %d other entries: %v", others, err)
				}
				if len(chunk.Records) != 0 || chunk.SourceAppended != want || chunk.CaughtUp != tc.caughtUp || chunk.Divergent != tc.isDivergent {
					t.Errorf("log of %d other entries: answer %+v, want no records, the source at %s, caught up %v, divergent %v", others, chunk, want, tc.caughtUp, tc.isDivergent)
				}
				if tc.caughtUp && (!current(chunk) || chunk.LastPosition != want) {
					t.Errorf("log of %d other entries: the caught-up answer %+v is not current at the source's tail %s", others, chunk, want)
				}
				if seeks, entries := counted.seeks.Load(), counted.entries.Load(); seeks != 0 || entries != 0 {
					t.Errorf("log of %d other entries: the answer cost %d seeks and %d entries read, want 0 and 0: the pair's record alone decides it", others, seeks, entries)
				}
				if _, pinned := source.rep.PinnedFloor(); pinned {
					t.Errorf("log of %d other entries: the answer left a floor pinned", others)
				}
			}
		})
	}
}

// TestServeCatchUpBehindTheTailStillReadsAndServes: the answer without a read is only for a
// requester with nothing to receive. One record behind, the source reads its log and hands the
// record over, as before.
// [BREAK: answer caught up from the pair's record for every requester]
func TestServeCatchUpBehindTheTailStillReadsAndServes(t *testing.T) {
	source, counted := tailSource(t, 50)
	counted.reset()
	chunk, err := source.rep.ServeCatchUp(context.Background(), CatchUpRequest{Slot: u32Slot, DB: u32DB, Node: "copy", From: u32Pos(u32Epoch, tailSourceTail)})
	if err != nil {
		t.Fatalf("ServeCatchUp: %v", err)
	}
	tail := u32Pos(u32Epoch, tailSourceTail)
	if len(chunk.Records) != 1 || chunk.Records[0].Pos != tail || !current(chunk) || chunk.Divergent {
		t.Fatalf("answer %+v, want the one record at %s in a current chunk", chunk, tail)
	}
	if counted.entries.Load() == 0 {
		t.Fatal("a record was served and the counting log saw no entry read: the counter does not count")
	}
}

// TestACatchUpAnsweredWithoutAReadKeepsTheCopysOutcome: what the copy does with the answers is
// what it did when the source read its log for them. At the tail it becomes current and resets
// nothing; past the tail it is reset and seeded as divergent and is never current; behind, it
// applies what it lacked. No answer moves the applied position backwards.
// [BREAK: answer caught up where the requester is past the source's tail]
func TestACatchUpAnsweredWithoutAReadKeepsTheCopysOutcome(t *testing.T) {
	cases := []struct {
		name      string
		copyTo    uint64
		wantReset bool
	}{
		{"at the tail", tailSourceTail, false},
		{"past the tail", tailSourceTail + 2, true},
		{"behind the tail", tailSourceTail - 2, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			source, counted := tailSource(t, 50)
			copyNode := newU32Node(t, "copy", nil)
			for seq := uint64(1); seq <= tc.copyTo; seq++ {
				copyNode.write(u32Frame(t, u32Epoch, u32Pos(u32Epoch, seq), cluster.Position{}))
			}
			copyNode.catchUpFrom(source, source)
			counted.reset()
			held := copyNode.applied()
			err := copyNode.rep.CatchUp(context.Background(), u32Slot, u32DB, u32Pos(held.Epoch, held.Seq+1), 1)
			isCurrent := copyNode.rep.IsCurrent(u32Slot, u32DB)
			if tc.wantReset {
				if !errors.Is(err, ErrResetAndSeed) || copyNode.seeds.count() != 1 || copyNode.seeds.causes[0] != ReseedDivergent || isCurrent {
					t.Fatalf("err %v, resets %d (%v), current %v: want ErrResetAndSeed, one reset as divergent, never current", err, copyNode.seeds.count(), copyNode.seeds.causes, isCurrent)
				}
				if copyNode.applied() != held {
					t.Fatalf("applied %s after the reset was asked for, want %s untouched by the stream", copyNode.applied(), held)
				}
				return
			}
			if err != nil || copyNode.seeds.count() != 0 || !isCurrent {
				t.Fatalf("err %v, resets %d, current %v: want a finished catch-up, no reset, current", err, copyNode.seeds.count(), isCurrent)
			}
			if want := u32Pos(u32Epoch, tailSourceTail); copyNode.applied() != want {
				t.Fatalf("applied %s, want the source's tail %s", copyNode.applied(), want)
			}
			if tc.copyTo == tailSourceTail && counted.entries.Load() != 0 {
				t.Fatalf("a copy at the tail cost its source %d log entries read, want 0", counted.entries.Load())
			}
		})
	}
}

// TestAnEmptyPairRecordAnswersForThePairWhateverTheLogHolds pins the one answer that is not
// what the read gave. The read stops at the source's appended position only when that position
// is not zero, so a source whose pair record was empty while its log still held records of the
// pair (a range it gave up and deleted) handed those records out. The pair's record is what the
// source holds: an empty one answers caught up at nothing to an empty requester and divergent
// to one that holds records, as a record at any other position already did.
func TestAnEmptyPairRecordAnswersForThePairWhateverTheLogHolds(t *testing.T) {
	source, counted := tailSource(t, 50)
	source.pairs.With(u32Slot, u32DB, func(pair *cluster.Pair) { *pair = cluster.Pair{} })
	counted.reset()
	empty, err := source.rep.ServeCatchUp(context.Background(), CatchUpRequest{Slot: u32Slot, DB: u32DB, Node: "copy", From: u32Pos(0, 1)})
	if err != nil {
		t.Fatalf("ServeCatchUp for an empty requester: %v", err)
	}
	if len(empty.Records) != 0 || !current(empty) || !empty.SourceAppended.Zero() {
		t.Fatalf("answer %+v to an empty requester, want an empty current chunk at 0:0", empty)
	}
	holding, err := source.rep.ServeCatchUp(context.Background(), CatchUpRequest{Slot: u32Slot, DB: u32DB, Node: "copy", From: u32Pos(u32Epoch, 3)})
	if err != nil {
		t.Fatalf("ServeCatchUp for a requester that holds records: %v", err)
	}
	if len(holding.Records) != 0 || !holding.Divergent {
		t.Fatalf("answer %+v to a requester at 7:2, want divergent with no records", holding)
	}
	if counted.entries.Load() != 0 {
		t.Fatalf("the two answers read %d log entries, want 0", counted.entries.Load())
	}
}
