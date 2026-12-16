package wire

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand/v2"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// fullReadAnswer is the reference the windowed read must equal: serveCatchUp's answer as one
// forward read of the pair's records from the log's first retained record, the shape it had before
// R-1 (BUG-0980), over this build's readPairRecords. On the logs it is compared on (no discarded
// record of the pair) that read returns what the read before R-1 returned.
func fullReadAnswer(r *Replicator, req CatchUpRequest) (CatchUpChunk, error) {
	key := pairKey{req.Slot, req.DB}
	chunk := CatchUpChunk{SourceAppended: r.appendedPos(key)}
	held := before(req.From)
	if !held.Less(chunk.SourceAppended) {
		return answerAtOrPastTail(chunk, held, false), nil
	}
	first, err := r.cfg.Log.FirstSequence()
	if err != nil {
		return CatchUpChunk{}, fmt.Errorf("reading the first retained sequence: %w", err)
	}
	read, err := readPairRecords(context.Background(), r.cfg.Log, key, pairRead{from: first, after: held, records: r.cfg.ChunkRecords, bytes: r.cfg.ChunkBytes, upTo: chunk.SourceAppended, upToCursor: r.appendedCursor(key, chunk.SourceAppended)})
	if err != nil {
		return CatchUpChunk{}, fmt.Errorf("serving a catch-up of slot %d from %s: %w", req.Slot, req.From, err)
	}
	if len(read.records) == 0 {
		return CatchUpChunk{}, r.belowHorizon(req, chunk.SourceAppended, false)
	}
	verdict, err := r.firstRecordFollows(req, held, read.records[0])
	if err != nil {
		return CatchUpChunk{}, fmt.Errorf("serving a catch-up of slot %d from %s: %w", req.Slot, req.From, err)
	}
	switch verdict {
	case frontUnproved:
		return CatchUpChunk{}, r.belowHorizon(req, read.records[0].Pos, true)
	case frontDivergent:
		return CatchUpChunk{SourceAppended: chunk.SourceAppended, Divergent: true}, nil
	}
	chunk.Records = read.records
	chunk.LastPosition = read.records[len(read.records)-1].Pos
	chunk.CaughtUp = chunk.LastPosition == chunk.SourceAppended
	return chunk, nil
}

// TestAWindowedAnswerEqualsTheFullRead: on generated logs (the pair's history over several epochs
// with their openers, another pair's entries between its records, a front cut at a segment) the
// windowed answer, error included, equals the full read's for every requester position: each
// position of the history, an empty requester, a tail past an epoch's end that nobody owns, a
// position in an epoch the pair never wrote, and the tail itself. Caps of 1 to 8 records and first
// windows of 1 to 5 entries make the answers cross windows and caps. The logs hold no discarded
// record of the pair: there the two reads may differ, and the next test covers them.
// [BREAK: skip one window's records when joining]
func TestAWindowedAnswerEqualsTheFullRead(t *testing.T) {
	compared := 0
	for seed := uint64(1); seed <= 24; seed++ {
		random := rand.New(rand.NewPCG(seed, 0x0980))
		source, _ := smallSegmentSource(t, 0, nil)
		var history []cluster.Position
		epoch, prevEnd, otherSeq := u32Epoch, cluster.Position{}, uint64(1)
		for epochs := 1 + random.IntN(3); epochs > 0; epochs-- {
			for seq := uint64(1); seq <= uint64(1+random.IntN(6)); seq++ {
				otherSeq = fillOthers(t, source, otherSeq, random.IntN(6))
				source.ownAppend(u32Slot, u32Pos(epoch, seq), prevEnd)
				history = append(history, u32Pos(epoch, seq))
			}
			prevEnd = history[len(history)-1]
			epoch += uint64(1 + random.IntN(2))
		}
		source.committed.Store(history[len(history)-1].Epoch)
		fillOthers(t, source, otherSeq, random.IntN(4))
		if random.IntN(2) == 0 {
			if err := source.wal.Truncate(source.wal.LastSequence() / 3); err != nil {
				t.Fatalf("seed %d: cutting the log's front: %v", seed, err)
			}
		}
		helds := []cluster.Position{{}}
		helds = append(helds, history...)
		for i, pos := range history {
			if i+1 < len(history) && history[i+1].Epoch != pos.Epoch {
				helds = append(helds, u32Pos(pos.Epoch, pos.Seq+2), u32Pos(pos.Epoch+1, 3))
			}
		}
		for _, records := range []int{1, 2, 3, 8} {
			for _, window := range []uint64{1, 2, 3, 5} {
				source.rep.cfg.ChunkRecords, source.rep.catchUpWindow = records, window
				for _, held := range helds {
					req := CatchUpRequest{Slot: u32Slot, DB: u32DB, Node: "copy", From: cluster.Position{Epoch: held.Epoch, Seq: held.Seq + 1}}
					windowed, windowedErr := source.rep.ServeCatchUp(context.Background(), req)
					full, fullErr := fullReadAnswer(source.rep, req)
					if fmt.Sprint(windowedErr) != fmt.Sprint(fullErr) || !reflect.DeepEqual(windowed, full) {
						t.Fatalf("seed %d, history %v, cap %d, window %d, requester at %s:\n windowed %v, %v\n full     %v, %v",
							seed, history, records, window, held, positions(windowed.Records), windowedErr, positions(full.Records), fullErr)
					}
					compared++
				}
			}
		}
	}
	t.Logf("%d answers compared", compared)
}

// discardedRecord is a record of the pair at pos that a reset discarded: same position as a record
// of the live history could have, another document, another request id.
func discardedRecord(t *testing.T, pos, prevEnd cluster.Position) PairRecord {
	t.Helper()
	if pos.Seq != 1 {
		prevEnd = cluster.Position{}
	}
	body, err := cluster.EncodeOp(u32Insert(t, discardedID(pos), prevEnd))
	if err != nil {
		t.Fatalf("EncodeOp: %v", err)
	}
	var requestID [16]byte
	binary.BigEndian.PutUint64(requestID[:8], pos.Epoch|1<<63)
	binary.BigEndian.PutUint64(requestID[8:], pos.Seq)
	return PairRecord{Pos: pos, Record: storage.WALRecord{Class: cluster.OpInsert, RequestID: requestID, Body: body}}
}

func discardedID(pos cluster.Position) string { return fmt.Sprintf("x%d-%d", pos.Epoch, pos.Seq) }

// appendDiscarded writes a discarded record into the node's log and leaves its pair state alone, as a
// tail applied as a copy and then reset leaves it.
func (n *u32Node) appendDiscarded(pos, prevEnd cluster.Position) {
	n.t.Helper()
	rec := discardedRecord(n.t, pos, prevEnd)
	record := storage.EncodeWALRecord(0, rec.Record.RequestID, rec.Record.Body)
	if _, err := n.wal.AppendFrom("3.41", rec.Record.Class, storage.PositionKey(u32Slot, u32DB, storage.LogPosition(pos)), record, storage.WALOrigin{Kind: storage.WALOriginOwn, Epoch: pos.Epoch}); err != nil {
		n.t.Fatalf("AppendFrom %s: %v", pos, err)
	}
}

// hasDocumentID reports whether the node's store holds the document id of the pair's bucket.
func (n *u32Node) hasDocumentID(id string) bool {
	n.t.Helper()
	encoded, err := store.EncodeComponent(id)
	if err != nil {
		n.t.Fatalf("EncodeComponent: %v", err)
	}
	snapshot := n.kv.NewSnapshot()
	defer snapshot.Discard()
	_, err = snapshot.Get(store.DocumentPrefix(u32Slot, u32DB, u32Bucket, encoded))
	if errors.Is(err, storage.ErrKeyNotFound) {
		return false
	}
	if err != nil {
		n.t.Fatalf("reading document %s: %v", id, err)
	}
	return true
}

// discardedShape is one log a source can hold after a tail it applied as a copy was reset.
type discardedShape struct {
	name string
	// build writes the source's log and leaves the pair at its live tail; it returns the live
	// history the requester may hold and the discarded positions.
	build func(t *testing.T, source *u32Node, held uint64, fill func(int)) (live, discarded []cluster.Position)
}

var discardedShapes = []discardedShape{
	{"a discarded tail, then a seed that left the next position out of the log, then the live history", func(t *testing.T, source *u32Node, held uint64, fill func(int)) ([]cluster.Position, []cluster.Position) {
		var live, discarded []cluster.Position
		for seq := uint64(1); seq <= held; seq++ {
			source.ownAppend(u32Slot, u32Pos(u32Epoch, seq), cluster.Position{})
			live = append(live, u32Pos(u32Epoch, seq))
		}
		fill(3)
		for seq := held + 1; seq <= held+3; seq++ {
			source.appendDiscarded(u32Pos(u32Epoch, seq), cluster.Position{})
			discarded = append(discarded, u32Pos(u32Epoch, seq))
		}
		// The seed brought held+1 in a snapshot: it is live and not in the log.
		live = append(live, u32Pos(u32Epoch, held+1))
		for seq := held + 2; seq <= held+5; seq++ {
			source.ownAppend(u32Slot, u32Pos(u32Epoch, seq), cluster.Position{})
			live = append(live, u32Pos(u32Epoch, seq))
		}
		return live, discarded
	}},
	{"a discarded tail of an epoch, then the next epoch's opener on the live end", func(t *testing.T, source *u32Node, held uint64, fill func(int)) ([]cluster.Position, []cluster.Position) {
		var live, discarded []cluster.Position
		for seq := uint64(1); seq <= held; seq++ {
			source.ownAppend(u32Slot, u32Pos(u32Epoch, seq), cluster.Position{})
			live = append(live, u32Pos(u32Epoch, seq))
		}
		fill(2)
		for seq := held + 1; seq <= held+2; seq++ {
			source.appendDiscarded(u32Pos(u32Epoch, seq), cluster.Position{})
			discarded = append(discarded, u32Pos(u32Epoch, seq))
		}
		fill(2)
		source.ownAppend(u32Slot, u32Pos(u32Epoch+1, 1), u32Pos(u32Epoch, held))
		live = append(live, u32Pos(u32Epoch+1, 1))
		for seq := uint64(2); seq <= 4; seq++ {
			source.ownAppend(u32Slot, u32Pos(u32Epoch+1, seq), cluster.Position{})
			live = append(live, u32Pos(u32Epoch+1, seq))
		}
		source.committed.Store(u32Epoch + 1)
		return live, discarded
	}},
	// The next two are the review's (2026-11-30, F1): a discarded tail that reaches the source's
	// appended position, or runs past it, before the live records at those positions. A read that
	// stops at the first record at or past that position answers the discarded run as caught up.
	{"a discarded tail reaching the appended position, then a seed gap, then the live history", func(t *testing.T, source *u32Node, held uint64, fill func(int)) ([]cluster.Position, []cluster.Position) {
		return discardedThenLive(source, held, held+5, fill)
	}},
	{"a discarded tail running past the appended position, then a seed gap, then the live history", func(t *testing.T, source *u32Node, held uint64, fill func(int)) ([]cluster.Position, []cluster.Position) {
		return discardedThenLive(source, held, held+6, fill)
	}},
	{"the live history, then a discarded tail of a later epoch past the live end", func(t *testing.T, source *u32Node, held uint64, fill func(int)) ([]cluster.Position, []cluster.Position) {
		var live, discarded []cluster.Position
		for seq := uint64(1); seq <= held+4; seq++ {
			source.ownAppend(u32Slot, u32Pos(u32Epoch, seq), cluster.Position{})
			live = append(live, u32Pos(u32Epoch, seq))
		}
		tail := source.pairs.Snapshot(u32Slot, u32DB)
		fill(2)
		source.appendDiscarded(u32Pos(u32Epoch+1, 1), u32Pos(u32Epoch, held+2))
		source.appendDiscarded(u32Pos(u32Epoch+1, 2), cluster.Position{})
		discarded = append(discarded, u32Pos(u32Epoch+1, 1), u32Pos(u32Epoch+1, 2))
		source.pairs.With(u32Slot, u32DB, func(p *cluster.Pair) { *p = tail })
		return live, discarded
	}},
}

// discardedThenLive writes the live history to held, a discarded tail from held+1 to discardedTo,
// then the live history from held+2 to held+5 (held+1 came in a seed and is not in the log).
func discardedThenLive(source *u32Node, held, discardedTo uint64, fill func(int)) (live, discarded []cluster.Position) {
	for seq := uint64(1); seq <= held; seq++ {
		source.ownAppend(u32Slot, u32Pos(u32Epoch, seq), cluster.Position{})
		live = append(live, u32Pos(u32Epoch, seq))
	}
	fill(2)
	for seq := held + 1; seq <= discardedTo; seq++ {
		source.appendDiscarded(u32Pos(u32Epoch, seq), cluster.Position{})
		discarded = append(discarded, u32Pos(u32Epoch, seq))
	}
	fill(1)
	live = append(live, u32Pos(u32Epoch, held+1))
	for seq := held + 2; seq <= held+5; seq++ {
		source.ownAppend(u32Slot, u32Pos(u32Epoch, seq), cluster.Position{})
		live = append(live, u32Pos(u32Epoch, seq))
	}
	return live, discarded
}

// TestAWindowedAnswerOverADiscardedTailNeverLeavesARequesterWronglyCurrent (review F2, required):
// a source's log can hold records of the pair that a reset discarded. On logs of three such shapes,
// with first windows of 1 to 10 entries and other pairs' entries between, a real requester
// (Replicator.CatchUp, which applies each chunk through applyChunk) catches up, and afterwards it is
// in one of these states: current, at the source's live tail, holding every live position and no
// discarded record; reset (divergent or below the horizon, ErrResetAndSeed); or stopped by an error
// with nothing discarded applied and nothing marked current. It is never current otherwise, and
// outside a reset it never holds a discarded record.
// [BREAK: drop the cross-window order check of 5.3 step 3]
func TestAWindowedAnswerOverADiscardedTailNeverLeavesARequesterWronglyCurrent(t *testing.T) {
	const held = 3
	for _, shape := range discardedShapes {
		for window := uint64(1); window <= 10; window++ {
			for _, fillers := range []int{0, 1} {
				t.Run(fmt.Sprintf("%s, window %d, fillers %d", shape.name, window, fillers), func(t *testing.T) {
					source, _ := windowSource(t, 0, nil)
					source.rep.catchUpWindow = window
					otherSeq := uint64(1)
					fill := func(count int) { otherSeq = fillOthers(t, source, otherSeq, count*fillers) }
					live, discarded := shape.build(t, source, held, fill)
					tail := source.rep.appendedPos(pairKey{u32Slot, u32DB})

					requester := newU32Node(t, "copy", nil)
					for seq := uint64(1); seq <= held; seq++ {
						requester.write(u32Frame(t, u32Epoch, u32Pos(u32Epoch, seq), cluster.Position{}))
					}
					requester.committed.Store(source.committed.Load())
					requester.catchUpFrom(source, source)
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					err := requester.rep.CatchUp(ctx, u32Slot, u32DB, u32Pos(u32Epoch, held+1), 0)

					isCurrent := requester.rep.IsCurrent(u32Slot, u32DB)
					var holdsDiscarded []cluster.Position
					for _, pos := range discarded {
						if requester.hasDocumentID(discardedID(pos)) {
							holdsDiscarded = append(holdsDiscarded, pos)
						}
					}
					switch {
					case isCurrent:
						if requester.applied() != tail || len(holdsDiscarded) != 0 {
							t.Fatalf("current at %s holding discarded %v (err %v): want current only at the live tail %s with no discarded record", requester.applied(), holdsDiscarded, err, tail)
						}
						for _, pos := range live {
							if !requester.hasDocument(pos) {
								t.Fatalf("current at %s without the live record at %s", requester.applied(), pos)
							}
						}
					case errors.Is(err, ErrResetAndSeed):
						if requester.seeds.count() == 0 {
							t.Fatalf("ErrResetAndSeed with no reset asked for")
						}
					case err != nil:
						if len(holdsDiscarded) != 0 {
							t.Fatalf("stopped by %v holding discarded %v: a discarded record was applied", err, holdsDiscarded)
						}
						for _, pos := range live {
							if !pos.Less(requester.applied()) && pos != requester.applied() {
								break
							}
							if !requester.hasDocument(pos) {
								t.Fatalf("stopped at %s without the live record at %s", requester.applied(), pos)
							}
						}
					default:
						t.Fatalf("CatchUp returned nil and the pair is not current (applied %s, tail %s)", requester.applied(), tail)
					}
				})
			}
		}
	}
}

// checkingLink is a requester's link that checks every chunk the source answers: a run of
// consecutive records from the requester's position, never past the appended position it reports,
// and caught up only at that position.
type checkingLink struct {
	*u32Link
	mu       sync.Mutex
	problems []string
}

func (c *checkingLink) CatchUp(ctx context.Context, peer string, req CatchUpRequest) (CatchUpChunk, error) {
	chunk, err := c.u32Link.CatchUp(ctx, peer, req)
	if err != nil {
		return chunk, err
	}
	var problem string
	for i, record := range chunk.Records {
		want := req.From
		if i > 0 {
			want = u32Pos(chunk.Records[i-1].Pos.Epoch, chunk.Records[i-1].Pos.Seq+1)
		}
		// The writer stays in one epoch, so the only opener is the pair's first record, 7:1, which
		// follows an empty requester.
		opener := i == 0 && req.From.Epoch < record.Pos.Epoch && record.Pos.Seq == 1
		if record.Pos != want && !opener {
			problem = fmt.Sprintf("record %d of a chunk asked from %s is %s, want %s", i, req.From, record.Pos, want)
			break
		}
		if chunk.SourceAppended.Less(record.Pos) {
			problem = fmt.Sprintf("record %s is past the appended position %s the chunk reports", record.Pos, chunk.SourceAppended)
			break
		}
	}
	if problem == "" && chunk.CaughtUp && chunk.LastPosition != chunk.SourceAppended {
		problem = fmt.Sprintf("a chunk claims caught up at %s below the appended position %s it reports", chunk.LastPosition, chunk.SourceAppended)
	}
	if problem != "" {
		c.mu.Lock()
		c.problems = append(c.problems, problem)
		c.mu.Unlock()
	}
	return chunk, nil
}

// TestACatchUpServedWhileTheOwnerAppends (review F2, required, -race): the appended position and the
// anchor are read without one lock. A writer appends to the pair and to another pair, making each
// record's position appended before it moves the pair's tail cursor (the order of the write path),
// while four requesters catch up over and over. Every chunk is a consecutive run from the
// requester's position, none claims caught up below the appended position it reports, nobody is
// reset, and each requester ends at the writer's last position.
// [BREAK: stop window 1 at the anchor instead of the log's end]
func TestACatchUpServedWhileTheOwnerAppends(t *testing.T) {
	const records = 150
	source, _ := windowSource(t, 0, nil)
	source.rep.catchUpWindow = 8
	source.ownRun(u32Epoch, 1, 2)
	var done atomic.Bool
	writerErr := make(chan error, 1)
	go func() {
		defer done.Store(true)
		filler := u32Record(t, u32Pos(u32Epoch, 2), cluster.Position{})
		fillerBody := storage.EncodeWALRecord(0, filler.Record.RequestID, filler.Record.Body)
		for seq := uint64(3); seq <= records; seq++ {
			for other := 0; other < 3; other++ {
				key := storage.PositionKey(u32Slot+1, u32DB, storage.LogPosition(u32Pos(u32Epoch, seq*3+uint64(other))))
				if _, err := source.wal.AppendFrom("3.41", filler.Record.Class, key, fillerBody, storage.WALOrigin{Kind: storage.WALOriginOwn, Epoch: u32Epoch}); err != nil {
					writerErr <- fmt.Errorf("appending another pair's entry: %w", err)
					return
				}
			}
			pos := u32Pos(u32Epoch, seq)
			rec := u32Record(t, pos, cluster.Position{})
			cursor, err := source.wal.AppendFrom("3.41", rec.Record.Class, storage.PositionKey(u32Slot, u32DB, storage.LogPosition(pos)), storage.EncodeWALRecord(0, rec.Record.RequestID, rec.Record.Body), storage.WALOrigin{Kind: storage.WALOriginOwn, Epoch: u32Epoch})
			if err != nil {
				writerErr <- fmt.Errorf("appending %s: %w", pos, err)
				return
			}
			// The write path takes the position (AppendedSeq) before its apply moves the tail cursor.
			source.pairs.With(u32Slot, u32DB, func(p *cluster.Pair) { p.AppendedSeq, p.AppendedEpoch = pos.Seq, pos.Epoch })
			time.Sleep(time.Millisecond)
			source.pairs.With(u32Slot, u32DB, func(p *cluster.Pair) { p.AppliedPos, p.TailCursor = pos, cursor })
		}
		writerErr <- nil
	}()

	var wait sync.WaitGroup
	links := make([]*checkingLink, 4)
	requesters := make([]*u32Node, 4)
	for i := range requesters {
		requesters[i] = newU32Node(t, fmt.Sprintf("copy-%d", i), func(cfg *ReplicatorConfig) {
			links[i] = &checkingLink{u32Link: cfg.Link.(*u32Link)}
			cfg.Link = links[i]
		})
		requesters[i].catchUpFrom(source, source)
	}
	final := u32Pos(u32Epoch, records)
	failures := make(chan string, len(requesters))
	for i, requester := range requesters {
		wait.Add(1)
		go func() {
			defer wait.Done()
			deadline := time.Now().Add(60 * time.Second)
			for time.Now().Before(deadline) {
				finished := done.Load()
				err := requester.rep.CatchUp(context.Background(), u32Slot, u32DB, cluster.Position{}, 0)
				if errors.Is(err, ErrResetAndSeed) {
					failures <- fmt.Sprintf("requester %d was reset at %s: %v", i, requester.applied(), err)
					return
				}
				if finished && err == nil && requester.applied() == final && requester.rep.IsCurrent(u32Slot, u32DB) {
					return
				}
			}
			failures <- fmt.Sprintf("requester %d ended at %s, want %s", i, requester.applied(), final)
		}()
	}
	wait.Wait()
	if err := <-writerErr; err != nil {
		t.Fatalf("writer: %v", err)
	}
	close(failures)
	for failure := range failures {
		t.Error(failure)
	}
	for i, link := range links {
		link.mu.Lock()
		for _, problem := range link.problems {
			t.Errorf("requester %d: %s", i, problem)
		}
		link.mu.Unlock()
	}
}
