package wire

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// readBatchBytes bounds the log read per batch while a pair's records are collected.
const readBatchBytes = 1 << 20

// pairRead bounds one collection of a pair's records. upTo, when not zero, is the last position
// the read collects: a record past it is skipped, and raises the order check, so a later record of
// the pair at or below it is an error. The read stops at the record at upTo only when its log
// sequence is upToCursor, the one the source knows for that position: a record that a reset
// discarded can sit at the same position earlier in the log (BUG-0980).
type pairRead struct {
	// from is the log sequence the read starts at, and after the position the read
	// skips up to.
	from           uint64
	after          cluster.Position
	records, bytes int
	upTo           cluster.Position
	upToCursor     uint64
	// through, when not zero, is the log sequence of the pair's last record the sender knows of:
	// the read does not look past it, because the log is shared by every pair and only a read
	// to its end could find that the pair has nothing later (BUG-0865). A record appended after
	// the sender took it is queued for the pair afterwards, which makes the pair dirty again.
	through uint64
	// cursor, when set, is an open cursor whose next sequence is from: the read continues on it
	// and does not seek the log again.
	cursor *storage.WALCursor
	// gapFrom and gapTo, when gapTo is not zero, are two records of the pair with no record of the
	// history the second extends between them (pairSend.gapFrom; the copy's boundary check, then a
	// catch-up, is the backstop). A read that reaches gapFrom seeks gapTo instead of walking the
	// entries between, which after an epoch move are most of the log (BUG-0872).
	gapFrom, gapTo uint64
}

type pairReadResult struct {
	records []PairRecord
	// next is the log sequence after the last entry examined.
	next uint64
	// cursor is the log cursor where the read stopped, usable for the next read when cursorOK:
	// every entry it passed was examined, so its next sequence is next.
	cursor   storage.WALCursor
	cursorOK bool
}

// before is the position a requester holds when it asks from pos: the last one of the
// same epoch, or the end of the previous epoch for an opener.
func before(pos cluster.Position) cluster.Position {
	switch {
	case pos.Seq > 0:
		return cluster.Position{Epoch: pos.Epoch, Seq: pos.Seq - 1}
	case pos.Epoch > 0:
		return cluster.Position{Epoch: pos.Epoch - 1, Seq: math.MaxUint64}
	}
	return cluster.Position{}
}

// readPairRecords collects the records of one pair from log sequence from, in the log's
// order, skipping other pairs' and any record at or before after. It reads only
// what the log has fsynced. A record out of position order is an error: the stream
// never ships out of order. On an error the records read so far are still returned.
func readPairRecords(ctx context.Context, log cluster.LogReader, key pairKey, lim pairRead) (pairReadResult, error) {
	from, after := lim.from, lim.after
	out := pairReadResult{next: from}
	// stop is the last sequence the read may examine: what the log has fsynced, and no further
	// than the pair's last known record.
	stop := log.SyncedSequence()
	if lim.through != 0 {
		stop = min(stop, lim.through)
	}
	if from > stop {
		if lim.cursor != nil {
			out.cursor, out.cursorOK = *lim.cursor, true
		}
		return out, nil
	}
	var cursor storage.WALCursor
	reused := lim.cursor != nil
	if reused {
		cursor = *lim.cursor
	} else {
		// Before the seek, which scans a segment and takes tens of milliseconds on a large one.
		if err := ctx.Err(); err != nil {
			return out, fmt.Errorf("reading the log for slot %d: %w", key.slot, err)
		}
		var err error
		if cursor, err = log.OpenCursor(from); err != nil {
			return out, fmt.Errorf("opening the log at sequence %d: %w", from, err)
		}
	}
	// limit is where the current stretch of the read ends: the start of the pair's gap while the read
	// is before it, else stop.
	limit := stop
	if lim.gapTo > lim.gapFrom+1 && from <= lim.gapFrom && lim.gapFrom < stop {
		limit = lim.gapFrom
	}
	last, size := after, 0
	for {
		if err := ctx.Err(); err != nil {
			return out, fmt.Errorf("reading the log for slot %d: %w", key.slot, err)
		}
		batch, next, err := log.ReadBatch(cursor, limit, readBatchBytes)
		if err != nil && reused {
			// A cursor kept across calls can point into a segment the log has since dropped:
			// seek again once before giving up.
			reused = false
			if cursor, err = log.OpenCursor(from); err == nil {
				continue
			}
		}
		if err != nil {
			return out, fmt.Errorf("reading the log from sequence %d: %w", cursor, err)
		}
		if len(batch) == 0 && limit < stop && cursor.NextSeq() > limit && lim.gapTo <= stop {
			// The read reached the gap's start: the entries up to its end are other pairs'. (A gap whose
			// end is past stop ends the read here; the next one starts past the gap.) The context is
			// checked before this seek for the reason it is before the first one.
			if err := ctx.Err(); err != nil {
				return out, fmt.Errorf("reading the log for slot %d: %w", key.slot, err)
			}
			if cursor, err = log.OpenCursor(lim.gapTo); err != nil {
				return out, fmt.Errorf("opening the log at sequence %d, past the other pairs' entries after %d: %w", lim.gapTo, lim.gapFrom, err)
			}
			out.next, limit, reused = lim.gapTo, stop, false
			continue
		}
		if len(batch) == 0 {
			out.cursor, out.cursorOK = cursor, cursor.NextSeq() == out.next
			return out, nil
		}
		cursor, reused = next, false
		for _, entry := range batch {
			slot, db, logged, err := storage.DecodePositionKey(entry.Key)
			if err != nil {
				return out, fmt.Errorf("log sequence %d is not a position-keyed record: %w", entry.Seq, err)
			}
			if slot != key.slot || db != key.db {
				out.next = entry.Seq + 1
				continue
			}
			pos := cluster.Position(logged)
			if !after.Less(pos) {
				out.next = entry.Seq + 1
				continue
			}
			if !lim.upTo.Zero() && lim.upTo.Less(pos) {
				// Past what the source has appended, so not the requester's: a later record of the pair
				// at or below it would be out of order, and stopping here would hide that.
				if !last.Less(pos) {
					return out, fmt.Errorf("log sequence %d holds position %s of slot %d after %s: the pair's records are out of order", entry.Seq, pos, slot, last)
				}
				out.next, last = entry.Seq+1, pos
				continue
			}
			if !last.Less(pos) {
				return out, fmt.Errorf("log sequence %d holds position %s of slot %d after %s: the pair's records are out of order", entry.Seq, pos, slot, last)
			}
			record, err := storage.DecodeWALRecord(entry.Op, entry.Data)
			if err != nil {
				return out, fmt.Errorf("log sequence %d (position %s): %w", entry.Seq, pos, err)
			}
			out.records = append(out.records, PairRecord{Pos: pos, Cursor: entry.Seq, Record: record})
			out.next, last = entry.Seq+1, pos
			size += storage.WALRecordHeaderLen + len(record.Body) + 16
			if len(out.records) >= lim.records || size >= lim.bytes {
				return out, nil
			}
			if pos == lim.upTo && entry.Seq == lim.upToCursor {
				// The source's own record at upTo: in a log whose records are in order nothing of the
				// pair at or below it follows, so every later entry would be read for nothing, and a
				// catch-up answer used to cost the rest of the log behind the record it returned
				// (BUG-0980). A record at upTo that is not this one reads on, so a discarded record at
				// that position meets the order check and is never answered as caught up.
				return out, nil
			}
		}
	}
}

// current reports whether the requester that applied this chunk is at the source's
// tail: the chunk says caught up and its last record is the source's appended
// position. A short chunk, a read that raced a truncation or a cap that won is never
// current.
func current(chunk CatchUpChunk) bool {
	return chunk.CaughtUp && chunk.LastPosition == chunk.SourceAppended
}

// catchUpAttempts is how many times a copy asks a source that answers EPOCH_FENCED.
const catchUpAttempts = 5

// askCatchUp is one CATCHUP_REQ, asked again with a growing wait when the source answers
// EPOCH_FENCED: it has not applied the epoch change that made this node a copy yet, which
// is the retryable case the role check's uniform text exists for.
func (r *Replicator) askCatchUp(ctx context.Context, source string, req CatchUpRequest) (CatchUpChunk, error) {
	if r.cfg.ClusterVersion == nil || cluster.RequireFeature(r.cfg.ClusterVersion(), cluster.FeatureCatchUpKind) != nil {
		// A member below the level, or one that cannot say, sends the 24-byte form a build before
		// the kind decodes.
		req.Kind = CatchUpKindUnstated
	}
	wait := r.retryBackoff()
	for attempt := 1; ; attempt++ {
		chunk, err := r.cfg.Link.CatchUp(ctx, source, req)
		if err == nil || !catchUpFenced(err) || attempt == catchUpAttempts {
			return chunk, err
		}
		select {
		case <-ctx.Done():
			return CatchUpChunk{}, fmt.Errorf("waiting to ask %s for a catch-up again: %w", source, ctx.Err())
		case <-time.After(wait):
		}
		wait *= 2
	}
}

// catchUpFenced reports a source's EPOCH_FENCED refusal of a catch-up, whether it arrived
// as a coded error or as the text of a peer error frame.
func catchUpFenced(err error) bool {
	var coded *cluster.Error
	if errors.As(err, &coded) && coded.Code == cluster.CodeEpochFenced {
		return true
	}
	return strings.Contains(err.Error(), "refused CATCHUP_REQ from")
}

// belowHorizonMarker is the part of the LOG_BELOW_HORIZON text that names the oldest record the
// source still holds; no other refusal says it.
const belowHorizonMarker = "the log's oldest record for the slot is"

// isBelowHorizon reports a source's LOG_BELOW_HORIZON answer to a catch-up. A source in this
// process answers with the coded error; one across the peer channel answers with a wire error
// that carries the text and not the code, as catchUpFenced reads EPOCH_FENCED.
func isBelowHorizon(err error) bool {
	if err == nil {
		return false
	}
	var coded *cluster.Error
	if errors.As(err, &coded) && coded.Code == cluster.CodeLogBelowHorizon {
		return true
	}
	return strings.Contains(err.Error(), belowHorizonMarker)
}

// IsCurrent reports whether a completed catch-up has marked the pair current. A copy
// that is ready but not current is not promotable.
func (r *Replicator) IsCurrent(slot uint16, db uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, ok := r.current[pairKey{slot, db}]
	return ok
}

// dropCurrentMarks forgets every current mark of this node: it was committed down, or has
// returned from down, so every pair is suspect until it has caught up again.
func (r *Replicator) dropCurrentMarks() {
	r.mu.Lock()
	clear(r.current)
	r.mu.Unlock()
}

// QueuedForCatchUp reports whether this node's copy of the pair refused a pushed record for a gap
// and no catch-up has closed it since: the node knows its record is short, so it does not vouch.
// The answer outlives the queue's own entry, which is dropped when this node becomes the pair's
// owner, and that is the moment Handoff.target asks (BUG-1278).
func (r *Replicator) QueuedForCatchUp(slot uint16, db uint64) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, short := r.gapped[pairKey{slot, db}]
	return short
}

// VouchFacts are the node facts Vouches reads besides this node's own current mark.
type VouchFacts struct {
	// QueuedForCatchUp says the copy has a gap no catch-up has closed (Replicator.QueuedForCatchUp).
	QueuedForCatchUp bool
	// SuspectBelow is the database id below which this node's pairs are suspect until proved
	// (Node.raiseSuspectBelow): a pair in a database at or above it was created after the node was
	// last caught up, so nothing says it missed a push for it.
	SuspectBelow uint64
	// CaughtUpSince says the node has been caught up at least once since suspectBelow was raised.
	CaughtUpSince bool
}

// Vouches reports whether this node's own record of the pair is an answer for a hold opened by a
// move this process applied: when the pair has its current mark, and when it is not queued for a
// catch-up and either its database is at or above facts.SuspectBelow or facts.CaughtUpSince is
// set. A restart hold vouches only by the copy set's order at boot, which the hold decides.
func (r *Replicator) Vouches(slot uint16, db uint64, facts VouchFacts) bool {
	if r.IsCurrent(slot, db) {
		return true
	}
	if facts.QueuedForCatchUp {
		return false
	}
	return db >= facts.SuspectBelow || facts.CaughtUpSince
}

// PinKind says what holds a log floor: a catch-up this node is serving, or a seed it is
// serving once the seed source registers its pins.
type PinKind string

const (
	// PinCatchUp is the floor of a CATCHUP_REQ being served.
	PinCatchUp PinKind = "catch-up"
	// PinSeed is the floor of a seed being served.
	PinSeed PinKind = "seed"
)

// PinnedFloor names one floor on the log: who holds it, for which pair, and the lowest log
// sequence the holder still needs.
type PinnedFloor struct {
	Kind  PinKind
	Slot  uint16
	DB    uint64
	Floor uint64
}

// PinnedFloor is the lowest log sequence an in-flight catch-up needs, and false when
// none is. Retention must not truncate at or above it (floor pinning).
func (r *Replicator) PinnedFloor() (uint64, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	floor, found := uint64(0), false
	for _, pinned := range r.pins {
		if !found || pinned.Floor < floor {
			floor, found = pinned.Floor, true
		}
	}
	return floor, found
}

// PinnedFloors lists the floors in-flight catch-ups hold, each with the pair it serves, so a
// refusal to truncate can name the pin that stopped it.
func (r *Replicator) PinnedFloors() []PinnedFloor {
	r.mu.Lock()
	defer r.mu.Unlock()
	floors := make([]PinnedFloor, 0, len(r.pins))
	for _, pinned := range r.pins {
		floors = append(floors, pinned)
	}
	return floors
}

// pinFloor pins the log from its first retained sequence for the life of the request, and
// returns that sequence: no window of the read can be truncated under it. The pin is taken,
// then the floor is read again, so a truncation between the two is seen and the pin is moved up.
func (r *Replicator) pinFloor(req CatchUpRequest) (start uint64, release func(), err error) {
	r.mu.Lock()
	r.pinID++
	id := r.pinID
	r.mu.Unlock()
	release = func() {
		r.mu.Lock()
		delete(r.pins, id)
		r.mu.Unlock()
	}
	for attempt := 0; attempt < 4; attempt++ {
		first, err := r.cfg.Log.FirstSequence()
		if err != nil {
			release()
			return 0, nil, fmt.Errorf("reading the first retained sequence: %w", err)
		}
		start = first
		r.mu.Lock()
		r.pins[id] = PinnedFloor{Kind: PinCatchUp, Slot: req.Slot, DB: req.DB, Floor: start}
		r.mu.Unlock()
		again, err := r.cfg.Log.FirstSequence()
		if err != nil {
			release()
			return 0, nil, fmt.Errorf("reading the first retained sequence: %w", err)
		}
		if again <= start || again == first {
			return start, release, nil
		}
	}
	release()
	return 0, nil, errors.New("the log's first sequence kept moving while a catch-up pinned it")
}

// appendedPos is the source's appended position for the pair: the owner's last
// assigned position, or what a copy has applied.
func (r *Replicator) appendedPos(key pairKey) cluster.Position {
	p := r.cfg.Pairs.Snapshot(key.slot, key.db)
	appended := p.AppliedPos
	// An append counts only at the epoch it was made at: after an epoch move the owner's
	// old appends are not positions of the new epoch.
	if committed := r.cfg.Committed(); p.AppendedSeq > 0 && p.AppendedEpoch == committed {
		if tip := (cluster.Position{Epoch: committed, Seq: p.AppendedSeq}); appended.Less(tip) {
			appended = tip
		}
	}
	return appended
}

// belowHorizon is the LOG_BELOW_HORIZON answer to req. With retained set, oldest is the first record of the
// pair this log still holds; without it the log holds no record of the pair (a cut passed its last one, a
// quiet pair's) and oldest is the position the pair was appended to, which the text gives as what was cut.
func (r *Replicator) belowHorizon(req CatchUpRequest, oldest cluster.Position, retained bool) error {
	oldestRecord := oldest.String()
	if !retained {
		oldestRecord = "none (the log was cut past the slot's last record, " + oldest.String() + ")"
	}
	return &cluster.Error{Code: cluster.CodeLogBelowHorizon, Message: cluster.CodeLogBelowHorizon.Text(cluster.CondLogBelowHorizon, map[string]string{
		"node": req.Node, "slot": strconv.Itoa(int(req.Slot)), "db": strconv.FormatUint(req.DB, 10),
		"need_pos": req.From.String(), "oldest_pos": oldestRecord, "source": r.cfg.Self,
	})}
}

// ServeCatchUp answers one CATCHUP_REQ. The floor is pinned for the life of the call.
// A request whose first record is not the one right after the requester's position is
// LOG_BELOW_HORIZON, never a short range; a read that raced a truncation answers a
// chunk that is not caught up, so the requester asks again and gets the horizon. A requester
// at the source's appended position or past it is answered from the pair's record, with no
// pin and no read; one behind it is answered by a read back from the pair's tail that costs the
// distance it is behind, not the log (BUG-0980, readBack).
func (r *Replicator) ServeCatchUp(ctx context.Context, req CatchUpRequest) (CatchUpChunk, error) {
	return r.serveCatchUp(ctx, req, false)
}

// ServePinnedCatchUp answers the CATCHUP_REQ of the registered receiver of a live seed pin,
// which is the closing round of its seed. It differs from ServeCatchUp
// in one answer: the receiver asks from the first position of the committed epoch when its
// snapshot was cut in an earlier one (the seed machine's next position), so a source that has
// appended nothing in that epoch holds no tail the receiver lacks and answers caught up,
// where ServeCatchUp would read the epoch's boundary as a position the source never ordered.
func (r *Replicator) ServePinnedCatchUp(ctx context.Context, req CatchUpRequest) (CatchUpChunk, error) {
	return r.serveCatchUp(ctx, req, true)
}

func (r *Replicator) serveCatchUp(ctx context.Context, req CatchUpRequest, pinHolder bool) (CatchUpChunk, error) {
	if r.cfg.Deferred != nil && r.cfg.Deferred(req.Slot, req.DB) {
		// Before anything is pinned or read. The appended position of a pair whose boot replay
		// has not finished can be its low applied position (its unapplied tail is in an older
		// epoch than the committed one), and a requester that holds more would be answered
		// Divergent and reset a good copy. An error makes it ask again.
		return CatchUpChunk{}, pairReplayingError(r.cfg.Self, req.Slot, req.DB)
	}
	key := pairKey{req.Slot, req.DB}
	chunk := CatchUpChunk{SourceAppended: r.appendedPos(key)}
	held := before(req.From)
	if !held.Less(chunk.SourceAppended) {
		// The requester is at the source's tail or past it, so the source holds no record for it:
		// the read below skips every record at or before held and stops at the first one past
		// SourceAppended. The log is shared by every pair and that read walks it from its first
		// retained record to its end to return nothing, which made a join cost pairs times log
		// entries (BUG-0980). Nothing is read, so nothing is pinned.
		return answerAtOrPastTail(chunk, held, pinHolder), nil
	}
	start, release, err := r.pinFloor(req)
	if err != nil {
		return CatchUpChunk{}, fmt.Errorf("pinning the log for a catch-up of slot %d: %w", req.Slot, err)
	}
	defer release()

	if r.catchUpHook != nil {
		r.catchUpHook()
	}
	// A requester that holds at least what this node has applied lacks only records it appended and has
	// not applied. The pipeline write path appends before the fsync and applies after it, so those
	// records sit past the record at AppliedPos in the log and may not be readable yet (BUG-0982): an
	// empty read then means "not durable yet", not "truncated". Nothing it lacks lies at or below the
	// applied record's cursor, so the read starts past it and costs the in-flight tail, not the log.
	floor := start
	p := r.cfg.Pairs.Snapshot(key.slot, key.db)
	inFlight := !held.Less(p.AppliedPos)
	if inFlight && p.TailCursor >= floor {
		floor = p.TailCursor + 1
	}
	records, divergent, err := r.readBack(ctx, req, key, held, chunk.SourceAppended, r.appendedCursor(key, chunk.SourceAppended), floor)
	if errors.Is(err, storage.ErrBelowHorizon) {
		// A read that raced a truncation: a chunk that is not caught up, so the requester asks again
		// and gets the horizon. The pin makes this a backstop: no window starts below it.
		return chunk, nil
	}
	if err != nil {
		var refusal *cluster.Error
		if errors.As(err, &refusal) && refusal.Code == cluster.CodeLogBelowHorizon {
			return CatchUpChunk{}, err
		}
		return CatchUpChunk{}, fmt.Errorf("serving a catch-up of slot %d from %s: %w", req.Slot, req.From, err)
	}
	if divergent {
		return CatchUpChunk{SourceAppended: chunk.SourceAppended, Divergent: true}, nil
	}
	if len(records) == 0 {
		if inFlight {
			// Not caught up and no records: the requester asks again, and after the fsync it is read.
			return chunk, nil
		}
		// The requester is behind the source's tail and the log holds none of the records between.
		return CatchUpChunk{}, r.belowHorizon(req, chunk.SourceAppended, false)
	}
	chunk.Records = records
	chunk.LastPosition = records[len(records)-1].Pos
	chunk.CaughtUp = chunk.LastPosition == chunk.SourceAppended
	return chunk, nil
}

// catchUpWindowEntries is the first window a served catch-up reads back from the pair's tail; each
// window after it is four times the one before, so an answer examines at most about 5.4 times the
// entries between the requester's next record and the pair's tail, plus this (BUG-0980).
const catchUpWindowEntries = 4096

// catchUpAnchor is where a served catch-up starts looking back from: the log sequence of the
// pair's newest record this node knows of, or the log's fsynced end when it knows of none (a pair
// seeded and not written since). It is only a starting point: the first window reads on to the end
// of the log, and no answer is given until its front is proved.
func (r *Replicator) catchUpAnchor(key pairKey) uint64 {
	anchor := r.cfg.Pairs.ReadView(key.slot, key.db).TailCursor
	r.mu.Lock()
	if ps := r.pairs[key]; ps != nil {
		anchor = max(anchor, ps.lastCursor)
	}
	r.mu.Unlock()
	if anchor == 0 {
		anchor = r.cfg.Log.SyncedSequence()
	}
	return anchor
}

// appendedCursor is the log sequence of the source's own record at its appended position upTo, 0
// when it does not know it: the pair's tail cursor when its applied position is upTo, or the newest
// record the owner queued when that is upTo. A read stops at the record at upTo only when it is
// this one (pairRead.upToCursor).
func (r *Replicator) appendedCursor(key pairKey, upTo cluster.Position) uint64 {
	if p := r.cfg.Pairs.Snapshot(key.slot, key.db); p.AppliedPos == upTo && p.TailCursor != 0 {
		return p.TailCursor
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if ps := r.pairs[key]; ps != nil && ps.lastPos == upTo {
		return ps.lastCursor
	}
	return 0
}

// readBack collects the records a requester at held lacks, up to upTo, reading the log backward
// from the pair's tail in widening windows, so the answer costs the distance the requester is
// behind and not the log (BUG-0980). Window 1 runs from a window before the anchor to the end of the
// log; each later window is the four-times-wider range just before the previous one, down to first.
// After each window the run so far is the new window's records followed by the earlier windows', in
// log order, and its first record decides:
//   - it follows held (the next position, or an opener whose PrevEnd is held): the run is the answer,
//     cut to the chunk's caps from the end, exactly what a capped forward read returns;
//   - it is an opener whose PrevEnd is below held: divergent, whichever window it came from, since a
//     record between held and that opener would sit at or below PrevEnd, which is below held;
//   - otherwise, or no record above held yet: the next window. Once the window that started at first
//     has been read, a run whose front is unproved is LOG_BELOW_HORIZON, as the full read answered,
//     and no run at all is no records and no error, for the caller to answer.
//
// Two windows join only when the new one's last record is below the run's first, the check one read
// makes of its own records. A window that stopped at a cap left out records at its end; the run then
// holds at least a cap's worth from that window, and cutting the run to the caps drops everything
// after them. A window stops at the record at upTo only when it is the source's own (upToCursor), and
// a record past upTo is skipped under the order check, so a discarded record at or past upTo is never
// the end of an answer. Every answer is therefore a run of consecutive records of the pair in the
// log, from a proved front.
func (r *Replicator) readBack(ctx context.Context, req CatchUpRequest, key pairKey, held, upTo cluster.Position, upToCursor, first uint64) (records []PairRecord, divergent bool, err error) {
	size := uint64(catchUpWindowEntries)
	if r.catchUpWindow != 0 {
		size = r.catchUpWindow
	}
	anchor := r.catchUpAnchor(key)
	from := first
	if anchor > first+size-1 {
		from = anchor - (size - 1)
	}
	var run []PairRecord
	for through := uint64(0); ; {
		read, err := readPairRecords(ctx, r.cfg.Log, key, pairRead{from: from, through: through, after: held, upTo: upTo, upToCursor: upToCursor, records: r.cfg.ChunkRecords, bytes: r.cfg.ChunkBytes})
		if err != nil {
			return nil, false, err
		}
		if len(read.records) > 0 {
			if last := read.records[len(read.records)-1]; len(run) > 0 && !last.Pos.Less(run[0].Pos) {
				return nil, false, fmt.Errorf("log sequence %d holds position %s of slot %d after %s at sequence %d: the pair's records are out of order", run[0].Cursor, run[0].Pos, key.slot, last.Pos, last.Cursor)
			}
			run = append(read.records, run...)
		}
		if len(run) > 0 {
			front, err := r.firstRecordFollows(req, held, run[0])
			if err != nil {
				return nil, false, err
			}
			switch front {
			case frontFollows:
				return r.capRun(run), false, nil
			case frontDivergent:
				return nil, true, nil
			}
		}
		if from <= first {
			if len(run) == 0 {
				// No record above held from first on: whether that is the horizon or a tail not yet
				// fsynced is the caller's to say (serveCatchUp, BUG-0982).
				return nil, false, nil
			}
			return nil, false, r.belowHorizon(req, run[0].Pos, true)
		}
		through, size = from-1, size*4
		if from > first+size {
			from -= size
		} else {
			from = first
		}
	}
}

// capRun cuts a run to the chunk's caps from its end, by the rule readPairRecords stops at: the
// record that reaches a cap is the last one kept.
func (r *Replicator) capRun(run []PairRecord) []PairRecord {
	size := 0
	for i, record := range run {
		size += storage.WALRecordHeaderLen + len(record.Record.Body) + 16
		if i+1 >= r.cfg.ChunkRecords || size >= r.cfg.ChunkBytes {
			return run[:i+1]
		}
	}
	return run
}

// answerAtOrPastTail is the answer to a requester that holds the source's appended position or
// one past it: held is not below chunk.SourceAppended. It is decided from the pair's record
// alone, in the order the empty read decided it.
func answerAtOrPastTail(chunk CatchUpChunk, held cluster.Position, pinHolder bool) CatchUpChunk {
	switch {
	case pinHolder && held.Seq == 0 && chunk.SourceAppended.Epoch < held.Epoch:
		// The receiver asked from the opener of an epoch the source has not written in:
		// its snapshot's cut is in an earlier epoch, at or below the source's tail, so
		// nothing is missing. This is what the cut of a pair that is empty or quiet in
		// the committed epoch looks like.
		chunk.CaughtUp, chunk.LastPosition = true, chunk.SourceAppended
	case chunk.SourceAppended.Less(held):
		// The requester holds a position the source never ordered: a tail nobody owns.
		chunk.Divergent = true
	default:
		chunk.CaughtUp, chunk.LastPosition = true, chunk.SourceAppended
	}
	return chunk
}

// front is what the first record of a range says about it.
type front uint8

const (
	// frontUnproved: the record is not the one right after the requester's position, so records
	// the requester needs may lie before it.
	frontUnproved front = iota
	// frontFollows: the record is the one right after the requester's position, or the opener of
	// the next epoch whose prevEnd is that position.
	frontFollows
	// frontDivergent: the record is an opener whose prevEnd is below the requester's position, so
	// the requester holds a tail nobody owns.
	frontDivergent
)

// firstRecordFollows checks the front of a range against the requester's position: whether its first
// record follows it, says the requester holds a tail nobody owns, or proves nothing.
func (r *Replicator) firstRecordFollows(req CatchUpRequest, held cluster.Position, first PairRecord) (front, error) {
	if first.Pos == (cluster.Position{Epoch: held.Epoch, Seq: held.Seq + 1}) {
		return frontFollows, nil
	}
	if first.Pos.Seq == 1 {
		op, err := cluster.DecodeOp(first.Record.Body)
		if err != nil {
			return frontUnproved, fmt.Errorf("decoding the opener %s of slot %d: %w", first.Pos, req.Slot, err)
		}
		switch {
		case op.PrevEnd == held:
			return frontFollows, nil
		case op.PrevEnd.Less(held):
			// The source's epoch began before the requester's position: the requester
			// holds records past the boundary that nobody owns.
			return frontDivergent, nil
		}
	}
	return frontUnproved, nil
}

// maxCatchUpStalls is how many requests in a row may move the copy nowhere before the
// catch-up reports it. A truncation that raced one read is answered by the next.
const maxCatchUpStalls = 3

// catchUpStallError is a catch-up that stopped after maxCatchUpStalls requests the source answered
// without moving the copy: an owner whose next record waits for its fsync answers so (BUG-0982).
// The source answered every request, so the copy catch-up queue does not count it as silent
// (BUG-0993).
type catchUpStallError struct {
	slot         uint16
	db           uint64
	source       string
	at, sourceAt cluster.Position
	stalls       int
}

func (e *catchUpStallError) Error() string {
	return fmt.Sprintf("catch-up of slot %d of database %d from %s made no progress past %s in %d requests: the source is at %s and its last chunk was not current", e.slot, e.db, e.source, e.at, e.stalls, e.sourceAt)
}

// ErrResetAndSeed is returned by CatchUp when the Seeder was told to reset and seed the pair:
// a record showed the copy holds a tail nobody owns, or the source's log no longer holds what
// the copy needs.
var ErrResetAndSeed = errors.New("the copy holds a tail nobody owns; the pair is reset and seeded")

// ErrNoCatchUpSource is what a CatchUpSource returns when every live copy it asked answered
// and none holds a position beyond this copy's own: there is nothing to catch up from. A copy
// that did not answer makes it an ordinary error instead, so the pair is not marked current.
var ErrNoCatchUpSource = errors.New("no reachable node holds more than this copy")

// noCatchUpSourceError is Node.catchUpSourceVia's ErrNoCatchUpSource, carrying whether the
// pair's owner answered as a ready copy. It matches ErrNoCatchUpSource.
type noCatchUpSourceError struct{ ownerReady bool }

func (e *noCatchUpSourceError) Error() string { return ErrNoCatchUpSource.Error() }
func (e *noCatchUpSourceError) Unwrap() error { return ErrNoCatchUpSource }

// catchUpFlight is one catch-up in flight for a pair. It exists only while the catch-up runs:
// an idle pair holds none, so the set costs nothing per bucket or per pair at rest.
type catchUpFlight struct {
	// asCopy says the catch-up began on a node that held the pair as a copy.
	asCopy bool
	// startedAt is when the flight was stored, for the oldest-catch-up gauge.
	startedAt time.Time
	cancel    context.CancelFunc
	done      chan struct{}
	// preempted is set by an owner's catch-up that cancelled this one.
	preempted atomic.Bool
}

// owns reports whether this node is the owner of the pair at the committed epoch.
func (r *Replicator) owns(key pairKey) bool {
	owner, known := r.cfg.Owner(key.slot, key.db)
	return known && owner == r.cfg.Self
}

// claimCatchUp makes the caller the one catch-up of the pair, so two never apply to, ask for
// or reset one pair at the same time (BUG-0816). A copy's catch-up that finds one running
// leaves it to finish (claimed is false). An owner's catch-up, the handoff's, cancels a
// copy's that is still running, because that one was started under an ownership that has
// ended, and waits for whatever is running to end before it starts.
func (r *Replicator) claimCatchUp(ctx context.Context, key pairKey, asCopy bool) (flightCtx context.Context, flight *catchUpFlight, claimed bool, err error) {
	for {
		r.mu.Lock()
		running := r.catching[key]
		if running == nil {
			flightCtx, cancel := context.WithCancel(ctx)
			flight = &catchUpFlight{asCopy: asCopy, startedAt: time.Now(), cancel: cancel, done: make(chan struct{})}
			r.catching[key] = flight
			r.mu.Unlock()
			return flightCtx, flight, true, nil
		}
		r.mu.Unlock()
		if asCopy {
			return nil, nil, false, nil
		}
		if running.asCopy {
			running.preempted.Store(true)
			running.cancel()
		}
		select {
		case <-running.done:
		case <-ctx.Done():
			return nil, nil, false, fmt.Errorf("waiting for the catch-up of slot %d of database %d that is already running to end: %w", key.slot, key.db, ctx.Err())
		}
	}
}

func (r *Replicator) releaseCatchUp(key pairKey, flight *catchUpFlight) {
	flight.cancel()
	r.mu.Lock()
	delete(r.catching, key)
	r.mu.Unlock()
	close(flight.done)
}

// CatchUp brings this node's copy of the pair to the source's tail. It asks from
// the first position the copy still needs, applies every record through the same rules
// as a live push, and is done only when a chunk is current. Every applied record advances
// the cumulative ack to the owner. A chunk that is not current, including one
// that raced a truncation, asks again from the new applied position; a round that
// moves nothing is an error, not a silent stop. The from parameter is only a hint and is
// ignored: the start is always the copy's applied position + 1.
//
// One catch-up runs per pair at a time. A catch-up that begins while this node holds the
// pair as a copy ends, without an error and without a reset, as soon as the node is the
// pair's owner at the committed epoch (see CatchUpAsCopy). One that begins on the owner is
// the handoff's: it runs before the pair opens and may reset it.
func (r *Replicator) CatchUp(ctx context.Context, slot uint16, db uint64, _ cluster.Position, cursor uint64) error {
	key := pairKey{slot, db}
	return r.catchUp(ctx, key, catchUpStart{cursor: cursor, asCopy: !r.owns(key), source: new(string), kind: CatchUpKindShort})
}

// CatchUpKnowing implements HandoffCatchUp: CatchUp for the handoff's Tick, which already holds
// positions of the pair's copies (known). They are used only for a pair this node owns: a copy's
// catch-up reads from its owner whatever a batch said.
func (r *Replicator) CatchUpKnowing(ctx context.Context, slot uint16, db uint64, known PairPositions) error {
	key := pairKey{slot, db}
	run := catchUpStart{asCopy: !r.owns(key), source: new(string), kind: CatchUpKindShort}
	if !run.asCopy {
		run.known = known
	}
	return r.catchUp(ctx, key, run)
}

// catchUpStart is what one catch-up was started with.
type catchUpStart struct {
	// cursor is the FromCursor of the requests, 0 for none.
	cursor uint64
	// asCopy says the catch-up began on a node that held the pair as a copy.
	asCopy bool
	// known is the positions the handoff already holds for the pair, nil for none.
	known PairPositions
	// source is set to the member the run chose to read from once it has chosen one.
	source *string
	// kind is the CatchUpKind the run's requests name, before the cluster-version gate in askCatchUp.
	kind CatchUpKind
}

// CatchUpAsCopy is the catch-up a copy asks for when a pushed record skipped a position
// (RequestCatchUp). It is a copy's business from start to end: it does nothing on a node
// that owns the pair, and one that outlives a promotion stops before its next request,
// before it applies another record and before any reset (BUG-0816). Its source was chosen
// while the node was behind it; once the node is the owner and has ordered a record, that
// source is the stale side, its answer would read as a divergent tail, and the reset would
// rebuild the owner's pair from a node that is behind it. The handoff's own catch-up
// brings a new owner to its target.
func (r *Replicator) CatchUpAsCopy(ctx context.Context, slot uint16, db uint64) error {
	_, err := r.CatchUpAsCopyFrom(ctx, slot, db)
	return err
}

// CatchUpAsCopyFrom is CatchUpAsCopy that also says which member the run read from, "" when it
// chose none (no source was found, or the run ended before one was asked). The copy catch-up queue
// judges the member that answered or stayed silent by it (BUG-1008): the source is the copy with
// the highest position, usually the owner and not always.
func (r *Replicator) CatchUpAsCopyFrom(ctx context.Context, slot uint16, db uint64) (string, error) {
	var source string
	err := r.catchUp(ctx, pairKey{slot, db}, catchUpStart{asCopy: true, source: &source, kind: CatchUpKindCopy})
	return source, err
}

// catchUp runs the pair's catch-up.
func (r *Replicator) catchUp(ctx context.Context, key pairKey, run catchUpStart) error {
	asCopy := run.asCopy
	if asCopy && r.owns(key) {
		return nil
	}
	flightCtx, flight, claimed, err := r.claimCatchUp(ctx, key, asCopy)
	if err != nil || !claimed {
		return err
	}
	defer r.releaseCatchUp(key, flight)
	err = r.runCatchUp(flightCtx, key, run)
	if flight.preempted.Load() && errors.Is(err, context.Canceled) {
		// The handoff's catch-up cancelled this one, between two records of a chunk: that is
		// not a failure. (A request it cut short never gets here: the node is the owner by
		// then, and the check after the answer returns first.) Anything else, an apply or a
		// disk error, is still reported.
		return nil
	}
	return err
}

// resetAsCopy is the reset a pushed record asks for (ackFor), run as a copy's catch-up
// flight so the handoff waits for it. Without the flight the owner check and the reset are
// seconds apart (the reseed first clears the pair's seed bit through the leader): the epoch
// that makes this node the owner can commit in between, the handoff's catch-up can finish and
// the pair open, and the reset then lands on a serving owner (BUG-0816). Inside the flight
// the handoff's catch-up waits, so the pair cannot open before the reset is done. When a
// catch-up already holds the pair nothing is reset here: that catch-up meets the same tail.
func (r *Replicator) resetAsCopy(key pairKey, cause ReseedCause) error {
	_, flight, claimed, err := r.claimCatchUp(context.Background(), key, true)
	if err != nil || !claimed {
		return err
	}
	defer r.releaseCatchUp(key, flight)
	// Read again inside the flight: before it, a handoff could have run from start to end.
	if r.owns(key) {
		return nil
	}
	return r.reset(key, cause)
}

// runCatchUp is the catch-up itself, for the one caller that holds the pair's flight.
func (r *Replicator) runCatchUp(ctx context.Context, key pairKey, run catchUpStart) error {
	slot, db, cursor, asCopy := key.slot, key.db, run.cursor, run.asCopy
	source, err := r.cfg.CatchUpSource(slot, db, run.known)
	if asCopy && r.owns(key) {
		// Choosing the source asks every copy for its position; the node became the owner
		// meanwhile. Whether the pair is current is the handoff's catch-up to say.
		return nil
	}
	if errors.Is(err, ErrNoCatchUpSource) {
		// Every live copy answered, inside this flight or in the batch of the Tick that started it
		// (run.known), and none holds more than this one. An owner's own catch-up is as current as
		// the survivors allow: the new owner of a pair whose other copies are gone opens on what
		// it has. A copy marks the pair current on no source only when its owner answered as a
		// ready copy: an owner that is itself waiting answers retired, and marking the copy
		// current then would vouch for what neither of them has.
		if asCopy {
			var noSource *noCatchUpSourceError
			if !errors.As(err, &noSource) || !noSource.ownerReady {
				r.clearCurrent(key)
				return nil
			}
		}
		r.markCurrent(key)
		return nil
	}
	if err != nil {
		return fmt.Errorf("choosing a catch-up source for slot %d of database %d: %w", slot, db, err)
	}
	*run.source = source
	r.mu.Lock()
	delete(r.current, key)
	r.mu.Unlock()
	// The start is always derived from the copy's own state, applied + 1 (the first
	// position of an empty pair): a caller's from can only be stale or wrong, and
	// trusting it would make a legit copy look divergent or hide a tail above the
	// source's.
	applied := r.cfg.Pairs.Snapshot(slot, db).AppliedPos
	from := cluster.Position{Epoch: applied.Epoch, Seq: applied.Seq + 1}
	stalls := 0
	for {
		if asCopy && r.owns(key) {
			return nil
		}
		req := CatchUpRequest{Slot: slot, DB: db, Node: r.cfg.Self, Epoch: r.cfg.Committed(), From: from, FromCursor: cursor, Kind: run.kind}
		chunk, err := r.askCatchUp(ctx, source, req)
		if asCopy && r.owns(key) {
			// The node became the owner while the request was out: whatever came back answers
			// a copy's question, and neither its records nor a reset are for an owner.
			return nil
		}
		if isBelowHorizon(err) {
			// The source's log no longer holds what this copy needs: no catch-up can close
			// that, so the pair is reset and seeded from the source. The node is told which member
			// answered first: at one copy the seed has no other source to name.
			if r.cfg.OnHorizon != nil {
				r.cfg.OnHorizon(slot, db, source)
			}
			if err := r.reset(key, ReseedHorizon); err != nil {
				return err
			}
			return ErrResetAndSeed
		}
		if err != nil {
			return fmt.Errorf("catching up slot %d of database %d from %s at %s: %w", slot, db, source, from, err)
		}
		if chunk.Divergent {
			// A divergent tail is not a horizon: an entry an earlier answer left no longer names a source.
			if r.cfg.OnHorizon != nil {
				r.cfg.OnHorizon(slot, db, "")
			}
			if err := r.reset(key, ReseedDivergent); err != nil {
				return err
			}
			return ErrResetAndSeed
		}
		start := r.cfg.Pairs.Snapshot(slot, db).AppliedPos
		whole, err := r.applyChunk(ctx, source, req, chunk, asCopy)
		if err != nil {
			return err
		}
		if !whole && r.cfg.Ready != nil && !r.cfg.Ready(slot, db) {
			// The pair was reset while this catch-up held a chunk: its pull replaces the catch-up.
			return nil
		}
		now := r.cfg.Pairs.Snapshot(slot, db).AppliedPos
		r.ackCatchUp(ctx, key, now)
		// The copy may have passed the source's snapshot through live pushes meanwhile.
		if whole && current(chunk) && !now.Less(chunk.SourceAppended) {
			r.markCurrent(key)
			return nil
		}
		if start.Less(now) {
			stalls = 0
		} else if stalls++; stalls >= maxCatchUpStalls {
			return &catchUpStallError{slot: slot, db: db, source: source, at: now, sourceAt: chunk.SourceAppended, stalls: stalls}
		}
		from = cluster.Position{Epoch: now.Epoch, Seq: now.Seq + 1}
	}
}

// CatchUpIntoRequest is one catch-up that hands records to a sink instead of applying them.
type CatchUpIntoRequest struct {
	Slot   uint16
	DB     uint64
	From   cluster.Position // first position wanted; the caller owns it, unlike CatchUp
	Source string           // the attempt's pinned source; never chosen here
	Kind   CatchUpKind      // the kind the requests name, before the cluster-version gate
	Sink   func(rec PairRecord) error
}

// CatchUpInto fetches chunks from req.Source exactly as CatchUp does and calls Sink for each record in order.
// It returns the source's SourceAppended position when a chunk is current, or ErrResetAndSeed on LOG_BELOW_HORIZON.
// It never applies a record, moves the pair's applied position or resets the pair: the caller stages what the
// sink receives and decides on a reset.
func (r *Replicator) CatchUpInto(ctx context.Context, req CatchUpIntoRequest) (cluster.Position, error) {
	from := req.From
	now := before(req.From)
	stalls := 0
	for {
		catchUp := CatchUpRequest{Slot: req.Slot, DB: req.DB, Node: r.cfg.Self, Epoch: r.cfg.Committed(), From: from, Kind: req.Kind}
		chunk, err := r.askCatchUp(ctx, req.Source, catchUp)
		if isBelowHorizon(err) {
			return cluster.Position{}, ErrResetAndSeed
		}
		if err != nil {
			return cluster.Position{}, fmt.Errorf("catching up slot %d of database %d from %s at %s: %w", req.Slot, req.DB, req.Source, from, err)
		}
		if chunk.Divergent {
			return cluster.Position{}, ErrResetAndSeed
		}
		start := now
		for _, rec := range chunk.Records {
			if err := req.Sink(rec); err != nil {
				return cluster.Position{}, fmt.Errorf("handing position %s of slot %d to the sink: %w", rec.Pos, req.Slot, err)
			}
			now = rec.Pos
		}
		if current(chunk) && !now.Less(chunk.SourceAppended) {
			return chunk.SourceAppended, nil
		}
		if start == now {
			if stalls++; stalls >= maxCatchUpStalls {
				return cluster.Position{}, &catchUpStallError{slot: req.Slot, db: req.DB, source: req.Source, at: now, sourceAt: chunk.SourceAppended, stalls: stalls}
			}
			continue
		}
		stalls = 0
		from = cluster.Position{Epoch: now.Epoch, Seq: now.Seq + 1}
	}
}

// ackCatchUp sends the cumulative ack for what a catch-up applied, so a concern met
// through catch-up is confirmed.
func (r *Replicator) ackCatchUp(ctx context.Context, key pairKey, applied cluster.Position) {
	owner, known := r.cfg.Owner(key.slot, key.db)
	if !known || owner == r.cfg.Self || applied.Zero() {
		return
	}
	ack := WriteAck{From: r.cfg.Self, Slot: key.slot, DB: key.db, Pos: applied, Outcome: AckApplied}
	if err := r.cfg.Link.Ack(ctx, owner, ack); err != nil {
		r.report(fmt.Errorf("acking position %s of slot %d to %s after a catch-up: %w", applied, key.slot, owner, err))
	}
}
