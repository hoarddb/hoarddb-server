package wire

import (
	"context"
	"errors"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// appendUnsynced puts pos in the log the way Writer.firstSection does: written, not fsynced, and
// the pair's appended position raised to it while its applied position stays where it was.
func (n *u32Node) appendUnsynced(pos cluster.Position) {
	n.t.Helper()
	rec := u32Record(n.t, pos, cluster.Position{})
	record := storage.EncodeWALRecord(0, rec.Record.RequestID, rec.Record.Body)
	cursor, err := n.wal.AppendUnsyncedFrom("", rec.Record.Class, storage.PositionKey(u32Slot, u32DB, storage.LogPosition(pos)), record, storage.WALOrigin{Kind: storage.WALOriginOwn, Epoch: pos.Epoch})
	if err != nil {
		n.t.Fatalf("AppendUnsyncedFrom %s: %v", pos, err)
	}
	if synced := n.wal.SyncedSequence(); synced >= cursor {
		n.t.Fatalf("SCENARIO NOT REACHED: the log synced through %d, past the unsynced append at %d", synced, cursor)
	}
	n.pairs.With(u32Slot, u32DB, func(p *cluster.Pair) { p.AppendedSeq, p.AppendedEpoch = pos.Seq, pos.Epoch })
}

// TestACatchUpBehindAnUnsyncedAppendIsNotAnsweredTheHorizon: a requester right behind the owner's
// one record that is appended and not yet fsynced is told to ask again, not LOG_BELOW_HORIZON, and
// is shipped the record once the fsync lands (BUG-0982). [BREAK: answer an empty read the horizon
// whatever the requester holds]
func TestACatchUpBehindAnUnsyncedAppendIsNotAnsweredTheHorizon(t *testing.T) {
	source := newU32Node(t, "source", nil)
	source.ownRun(u32Epoch, 1, 3)
	source.appendUnsynced(u32Pos(u32Epoch, 4))

	req := CatchUpRequest{Slot: u32Slot, DB: u32DB, Node: "copy", Epoch: u32Epoch, From: u32Pos(u32Epoch, 4)}
	chunk, err := source.rep.ServeCatchUp(context.Background(), req)
	if err != nil {
		t.Fatalf("a requester behind an unsynced append was answered %v (code %d), want a chunk that is not caught up", err, u32Code(err))
	}
	if chunk.Divergent || chunk.CaughtUp || len(chunk.Records) != 0 {
		t.Fatalf("the answer was divergent=%v caught up=%v with %d records, want an empty chunk that is not caught up", chunk.Divergent, chunk.CaughtUp, len(chunk.Records))
	}

	if err := source.wal.SyncThrough(source.wal.LastSequence()); err != nil {
		t.Fatalf("SyncThrough: %v", err)
	}
	chunk, err = source.rep.ServeCatchUp(context.Background(), req)
	if err != nil {
		t.Fatalf("after the fsync: %v", err)
	}
	if len(chunk.Records) != 1 || chunk.Records[0].Pos != u32Pos(u32Epoch, 4) || !chunk.CaughtUp {
		t.Fatalf("after the fsync the answer held %d records, caught up=%v, want the record at 7:4 and caught up", len(chunk.Records), chunk.CaughtUp)
	}
}

// TestACopyBehindAnUnsyncedAppendIsNotReset: the copy-side half of BUG-0982. A copy whose catch-up
// lands while the owner's next record waits for its fsync keeps its pair: the catch-up may end
// without being current, but the Seeder is never asked to reset it.
func TestACopyBehindAnUnsyncedAppendIsNotReset(t *testing.T) {
	source := newU32Node(t, "source", nil)
	source.ownRun(u32Epoch, 1, 3)
	source.appendUnsynced(u32Pos(u32Epoch, 4))
	copyNode := newU32Node(t, "copy", nil)
	for seq := uint64(1); seq <= 3; seq++ {
		copyNode.write(u32Frame(t, u32Epoch, u32Pos(u32Epoch, seq), cluster.Position{}))
	}
	copyNode.catchUpFrom(source, source)

	err := copyNode.rep.CatchUp(context.Background(), u32Slot, u32DB, u32Pos(u32Epoch, 4), 1)
	if errors.Is(err, ErrResetAndSeed) {
		t.Fatalf("the copy was reset and reseeded: %v", err)
	}
	if n := copyNode.seeds.count(); n != 0 {
		t.Fatalf("the Seeder was called %d times with causes %v, want none", n, copyNode.seeds.causes)
	}
	if got := copyNode.applied(); got != u32Pos(u32Epoch, 3) {
		t.Fatalf("the copy's applied position is %s, want 7:3 untouched", got)
	}
}
