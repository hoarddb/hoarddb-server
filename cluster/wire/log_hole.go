package wire

import (
	"fmt"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// LogHoleError is the refusal of a boot or a recovery scan that starts at the log's first retained
// sequence and meets a pair whose next retained record does not follow what the pair has applied:
// the records between were removed from the log before the pair applied them, and applying the
// retained one would skip them silently.
type LogHoleError struct {
	Slot       uint16
	DB         uint64
	DBName     string           // the database's name when the node knows it, else empty
	Applied    cluster.Position // what the pair has applied
	Next       cluster.Position // the first record of the pair the log still holds
	NextCursor uint64           // that record's log sequence
	First      uint64           // the first sequence the log retains
}

// Error names the pair, the gap and the way back.
func (e *LogHoleError) Error() string {
	database := fmt.Sprintf("database %d", e.DB)
	if e.DBName != "" {
		database = fmt.Sprintf("database %q (id %d)", e.DBName, e.DB)
	}
	return fmt.Sprintf("slot %d of %s has applied %s, and the first record of it the log still holds is %s at "+
		"log sequence %d (the log begins at sequence %d): the records between were removed before the pair applied them, "+
		"so the retained record is not applied and nothing was applied past the gap. Put the removed log segments back",
		e.Slot, database, e.Applied, e.Next, e.NextCursor, e.First)
}

// recordFollowsApplied reports whether a record at pos follows a pair that has applied applied: the
// next sequence of the same epoch, or the opener of a later epoch (sequence 1) whose PrevEnd is the
// applied position. It is the rule Replicator.firstRecordFollows applies to a catch-up, without the
// divergent verdict a refusal does not need.
func recordFollowsApplied(applied, pos, prevEnd cluster.Position) bool {
	if pos == (cluster.Position{Epoch: applied.Epoch, Seq: applied.Seq + 1}) {
		return true
	}
	return pos.Seq == 1 && applied.Epoch < pos.Epoch && prevEnd == applied
}

// judgeAtHorizon is the hole check of a scan that starts at the log's first retained sequence. The
// clamp is safe only if every record below that sequence was applied and vouched, and neither
// Replayer.deliver nor Writer.replayFrom checks contiguity: a pair that owed a record in a removed
// segment would have its later records applied over the gap. At the first record the scan delivers
// for a pair with a ready record cursor below the horizon, the record must follow the pair's applied
// position; otherwise it is a hole and the scan ends with a LogHoleError. A pair with no cursor (no
// record, seeding) is never judged, and a pair is judged once per scan. A retired pair keeps the
// cursor and the position it retired at, across a restart too (BUG-1194); nothing is applied to it
// afterwards, so the only record a scan can deliver for it is one appended and not applied before
// the retire, which follows its position.
func (w *Writer) judgeAtHorizon(rec cluster.WALRecord, op cluster.Op, start scanStart) error {
	key := pairKey{rec.Slot, rec.DB}
	var hole error
	w.cfg.Pairs.With(rec.Slot, rec.DB, func(p *cluster.Pair) {
		if p.TailCursor == 0 || p.TailCursor >= start.horizon {
			return
		}
		if _, judged := start.judged[key]; judged {
			return
		}
		start.judged[key] = struct{}{}
		if !recordFollowsApplied(p.AppliedPos, rec.Pos, op.PrevEnd) {
			hole = &LogHoleError{Slot: rec.Slot, DB: rec.DB, DBName: w.databaseName(rec.DB), Applied: p.AppliedPos, Next: rec.Pos, NextCursor: uint64(rec.Cursor), First: start.horizon}
		}
	})
	return hole
}

// databaseName is the database's name when the topology knows it; at boot the committed state may
// not be applied yet, and the id alone is named then.
func (w *Writer) databaseName(db uint64) string {
	if w.cfg.Topology == nil {
		return ""
	}
	if row, known := w.cfg.Topology.Database(db); known {
		return row.Name
	}
	return ""
}
