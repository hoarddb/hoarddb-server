package wire

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/cespare/xxhash/v2"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// The RF 1 owner write splits its critical section around the WAL fsync:
//
//	first section (pair lock): checks, assignment, unsynced append, push a pending entry
//	wait (no lock):            SyncThrough, which shares the group commit with every other waiter
//	second section (pair lock): apply the durable entries at the head of the pending list, in position order
//
// Every other user of the pair lock waits for the pending list to be empty (cluster.PairSet), so it sees
// the states it saw before the split. The only reads of the first section are keyed by the operation's own
// document or dedupe key, apart from the declaration, which only catalog writes and bumps change, and both
// of those drain. A write whose document has a pending write is judged on the pending state (the store with
// the pending writes laid over it, writepath_pending.go) and, when it is admitted there, appended behind
// them, so the writes of a hot document share group commits. A write that is not admitted on the pending
// state, one whose dedupe key is pending, an epoch opener and a catalog write wait for the list to drain and
// decide on the committed store.

// pipelineCap is the most owner writes of one pair that may be appended and not applied: the copy
// window, so a later RF 2 pipeline cannot outrun what one copy accepts in flight.
const pipelineCap = defaultWindow

// pipelinedAdvancer is the advancer a write to this database may split its section with: only an RF 1
// database does (a write to a larger RF keeps the locked path until the copy side can take it), and
// only an advancer that can run the two sections.
func (w *Writer) pipelinedAdvancer(dbRow DatabaseInfo) (PipelineAdvancer, bool) {
	if dbRow.RF != 1 {
		return nil, false
	}
	advancer, ok := w.cfg.Advancer.(PipelineAdvancer)
	return advancer, ok
}

// pendingApply is the apply state of one pending write. The pair lock guards every field except proved.
type pendingApply struct {
	rec AppliedRecord
	// proved is set by the write's own goroutine, outside the lock, once its SyncThrough returned nil: the
	// entry is durable whatever the log's synced sequence says (a lower bound).
	proved atomic.Bool

	done         bool
	result       []byte
	applyFailure error
	// syncErr is why the entry was neither applied nor known durable: its flush failed.
	syncErr error
	// notSynced is the answer of an entry whose batch committed and whose sync failed: applied once,
	// not known to survive a restart (BUG-0809).
	notSynced error
	// partialCommit is the answer of a mixed batch whose durable half committed without its sync and
	// whose memory half failed: the pair is fenced and the memory write was not stored.
	partialCommit error

	// rewrote marks a catalog write (WriteRequest.Rewrite): no write is decided on a pending state that
	// holds one.
	rewrote bool
	// staged is what the entry's fill writes, and stagedBytes the key and value bytes of it, kept once a
	// later write of the pair was decided on the pending state (isStaged), so the entry is filled for
	// staging once. The apply does not use it.
	staged      []stagedWrite
	stagedBytes int
	isStaged    bool
	// unlogged marks a write that appended nothing to the log (a memory database's user write): it is
	// proved from the start, takes no cursor and is not enqueued for copies.
	unlogged bool
}

// pendingKeys are the hashes a pending entry is compared by: the document the operation changes (zero when
// it is not one document, which conflicts with everything) and its dedupe key.
func pendingKeys(req WriteRequest) (doc, dedupe uint64) {
	if len(req.Op.EncID) > 0 {
		key := binary.BigEndian.AppendUint64(nil, req.Op.BucketID)
		doc = xxhash.Sum64(append(key, req.Op.EncID...))
		if doc == 0 {
			doc = 1
		}
	}
	key := binary.BigEndian.AppendUint64(nil, req.Op.BucketID)
	key = append(key, req.RequestID[:]...)
	return doc, xxhash.Sum64(append(key, req.OpIndex))
}

// firstSection is what the first section hands to the rest of the write.
type firstSection struct {
	// out is the outcome of a write that was held, forwarded, deduped, re-admitted or whose append was
	// refused; err is a refusal.
	out ordered
	err error
	// busy is set when a reconcile pass holds the pair: the caller waits outside the lock and starts again.
	busy       error
	prepareErr error
	// work, cursor, pos and committed describe the entry the section pushed; work is nil when it pushed none.
	work      *pendingApply
	cursor    uint64
	pos       cluster.Position
	committed uint64
	// recordless is set when the entry creates the pair's record: such a write waits for its fsync
	// even in a buffered database (BUG-0809).
	recordless bool
	// behind is the highest log cursor of the pending entries ahead of this one at the time it was pushed;
	// an unlogged write waits for that flush before it applies, because entries apply in position order.
	behind uint64
}

// orderPipelined is order for an RF 1 database.
func (w *Writer) orderPipelined(ctx context.Context, advancer PipelineAdvancer, req WriteRequest, dbRow DatabaseInfo, readmits int) (ordered, error) {
	doc, dedupe := pendingKeys(req)
	deadline := time.Now().Add(advanceBusyWait)
	for {
		var first firstSection
		ref := w.cfg.Pairs.WithPipeline(req.Slot, req.DBID, func(p *cluster.Pair, pending *cluster.Pipeline) bool {
			first = firstSection{}
			return w.firstSection(p, pending, advancer, req, dbRow, readmits, doc, dedupe, &first)
		})
		switch {
		case first.busy != nil:
			// The reconcile pass commits in milliseconds; wait for it with no lock held, as Advance does.
			if time.Now().After(deadline) {
				return ordered{}, fmt.Errorf("advancing slot %d database %d for request %x: %w", req.Slot, req.DBID, req.RequestID, first.busy)
			}
			select {
			case <-ctx.Done():
				return ordered{}, fmt.Errorf("advancing slot %d database %d for request %x: waiting for the reconcile pass that holds the pair: %w", req.Slot, req.DBID, req.RequestID, ctx.Err())
			case <-time.After(advanceBusyPoll):
			}
			continue
		case first.prepareErr != nil:
			return ordered{}, fmt.Errorf("advancing slot %d database %d for request %x: %w", req.Slot, req.DBID, req.RequestID, first.prepareErr)
		case first.err != nil:
			return ordered{}, first.err
		case first.work == nil:
			return first.out, nil
		}
		// A frame's next operation on this pair may start now: it queues behind this entry (runGroup).
		signalAppended(ctx)
		return w.secondSection(ref, advancer, req, dbRow, &first)
	}
}

// firstSection runs under the pair lock. It returns false only when the pair entry was dropped while it
// waited, before it had decided anything, and the caller runs it again on a fresh entry.
func (w *Writer) firstSection(p *cluster.Pair, pending *cluster.Pipeline, advancer PipelineAdvancer, req WriteRequest, dbRow DatabaseInfo, readmits int, doc, dedupe uint64, first *firstSection) bool {
	var plan stagePlan
	var committed uint64
	var recordless bool
	// heldHere is set once a PrepareLocked of this section added the pair's log-floor hold. Every exit
	// that appends nothing gives it back: the advancer's Stage, which reads Appended, never runs on those
	// exits, and a hold left there pins the floor for the life of the process. The epoch recheck's continue
	// calls PrepareLocked again, which then adds nothing.
	heldHere := false
	defer func() {
		if heldHere && first.work == nil {
			advancer.AbandonLocked(req.Slot, req.DBID)
		}
	}()
	for {
		if !pending.WaitTurn(pipelineCap) {
			return false
		}
		// The one read of the committed epoch that this section assigns with. The overlap decision below
		// and the assignment must use the same value: an epoch that moved between them would give the opener
		// of the new epoch a PrevEnd below the pending positions, and every copy would reset the pair.
		committed = w.cfg.Topology.Committed()
		overlap := cluster.OverlapNone
		if pending.Len() > 0 {
			overlap = pending.Overlap(doc, dedupe)
			if committed != pending.Epoch() || req.Rewrite != nil || overlap == cluster.OverlapAll {
				// The write opens a new epoch, or is a catalog write, or reads a dedupe entry a pending
				// write will make, or cannot be told apart from the pending ones by a document: it waits
				// for the list to empty, then decides again from the start.
				if !w.drain(pending) {
					return false
				}
				continue
			}
		}
		var err error
		var held bool
		recordless, held, err = advancer.PrepareLocked(p, req.Slot, req.DBID)
		if held && !logged(dbRow, req.Op) {
			// An unlogged write appends nothing, so it needs no floor hold; one left for a pair that never
			// gets a log cursor would pin WAL retention and the log cut for ever.
			advancer.AbandonLocked(req.Slot, req.DBID)
			held = false
		}
		heldHere = heldHere || held
		if err != nil {
			if errors.Is(err, ErrPairBusy) {
				first.busy = err
			} else {
				first.prepareErr = err
			}
			return true
		}
		over := pendingView{ahead: uint64(pending.Len()), applier: w.cfg.Applier}
		onPending := overlap == cluster.OverlapDocument
		var endView func()
		if onPending {
			// A pending write changes this write's document: judge on the store as the pending writes
			// will leave it, or wait for them when that state cannot be built.
			var built bool
			if over.applier, endView, built = w.overPending(p, pending); !built {
				if !w.drain(pending) {
					return false
				}
				continue
			}
		}
		var out ordered
		var proceed bool
		plan, out, proceed, err = w.planStage(p, req, dbRow, readmits, over, func() uint64 { return committed })
		if onPending {
			endView()
		}
		if !proceed {
			if onPending {
				// Only an admission stands on the pending state: the write is then appended behind the
				// writes it was judged on and answered after its own flush, which covers theirs. A
				// refusal, a guard that did not hold or any other answer that takes no position would
				// tell the client about writes that are not durable and may never be, so it is thrown
				// away and decided again on the committed store, once they have applied.
				if !w.drain(pending) {
					return false
				}
				continue
			}
			first.out, first.err = out, err
			return true
		}
		if w.cfg.Topology.Committed() != committed {
			// The epoch moved between the decision and the append: decide again on the new one. This is a
			// backstop of the one-read rule above (planStage assigns with the epoch this section read), not
			// the guard: it cannot close the window it names, because the epoch can still move after it, as
			// after any single read. TestTheEpochRecheckDecidesAgainOnAMovedEpoch is the test that needs
			// it.
			continue
		}
		break
	}

	unlogged := !logged(dbRow, plan.op)
	var cursor, behind uint64
	if unlogged {
		for i := pending.Len() - 1; i >= 0 && behind == 0; i-- {
			behind = pending.At(i).Cursor
		}
	} else {
		var err error
		cursor, err = w.cfg.Log.AppendUnsyncedFrom("", plan.op.Class, plan.key, plan.record, storage.WALOrigin{Kind: storage.WALOriginOwn, Epoch: committed})
		if err != nil {
			// Row 8: fence the pair. No further position is taken until a replay, and appendedSeq is unchanged, so
			// this position is reused. The pipeline is not marked: the pending entries are written and still apply.
			p.Flags |= flagReplayNeeded
			first.out = ordered{appendErr: err, pos: plan.pos, committed: committed}
			return true
		}
	}
	p.AppendedSeq, p.AppendedEpoch = plan.pos.Seq, committed
	work := &pendingApply{rewrote: req.Rewrite != nil, unlogged: unlogged, rec: AppliedRecord{
		Slot: req.Slot, DB: req.DBID, Op: plan.op, Pos: plan.pos, Cursor: cursor,
		RequestID: req.RequestID, OpIndex: req.OpIndex, ClaimSink: req.ClaimSink,
	}}
	pushDoc := doc
	if recordless {
		// The write that creates the pair's record: nothing may be appended behind it (a zero key conflicts
		// with every later write) until it has applied. A replay of a record-less pair redoes only the
		// record at its last appended position, and only after that record's own row 9 (flagFirstApplyFailed,
		// BUG-0809), so a second record appended behind this one could never be replayed.
		pushDoc = 0
	}
	pending.Push(cluster.PendingWrite{Pos: plan.pos, Cursor: cursor, DocKey: pushDoc, DedupeKey: dedupe, Work: work})
	first.work, first.cursor, first.pos, first.committed, first.recordless, first.behind = work, cursor, plan.pos, committed, recordless, behind
	return true
}

// drain waits, with the pair lock released while it waits, for the pending list to empty and reports the
// wait to the observer. It returns false when the pair entry was dropped meanwhile.
func (w *Writer) drain(pending *cluster.Pipeline) bool {
	start := time.Now()
	if !pending.Drain() {
		return false
	}
	if w.cfg.DrainObserved != nil {
		w.cfg.DrainObserved(time.Since(start))
	}
	return true
}

// secondSection waits for the write's flush with no lock held, then applies every durable entry at the head
// of the pending list, in position order, and reads this write's own outcome. A write to a buffered database
// that qualifies (takesBufferedBranch) is applied and answered without the wait, once the window has
// recorded its cursor; any other write, and a buffered one that cannot be applied yet, waits as every write
// did before buffered durability.
func (w *Writer) secondSection(ref *cluster.PipelineRef, advancer PipelineAdvancer, req WriteRequest, dbRow DatabaseInfo, first *firstSection) (ordered, error) {
	if w.takesBufferedBranch(req, dbRow, first.recordless) && !w.cfg.Buffered.acknowledge(first.cursor, req.DBID) {
		// acknowledge raised the window's high mark to this cursor before anything below applies the
		// entry: every commit in the store is covered by a barrier that reads high afterwards. proved
		// makes the entry applicable by this goroutine or any other's second section.
		first.work.proved.Store(true)
		mine, finished := w.applyAndRead(ref, advancer, req, first, w.cfg.Log.SyncedSequence(), nil)
		if finished {
			return w.answerOf(req, first, mine)
		}
		// An entry ahead of this one is not proved (a durable write still in its fsync, or the record
		// creator), so this one cannot apply yet. Fall back to waiting for its own fsync, which covers
		// the one ahead.
	}
	if first.work.unlogged {
		return w.secondSectionUnlogged(ref, advancer, req, first)
	}
	syncErr := w.cfg.Log.SyncThrough(first.cursor)
	if syncErr == nil {
		first.work.proved.Store(true)
	} else if w.cfg.Buffered != nil {
		w.cfg.Buffered.failed(syncErr)
	}
	durable := first.cursor
	if syncErr != nil {
		// A flush that failed proves nothing about this entry; the log's synced sequence is a lower bound of
		// what is durable, so the entries it covers still apply, and no entry above it does.
		durable = w.cfg.Log.SyncedSequence()
	}
	mine, finished := w.applyAndRead(ref, advancer, req, first, durable, syncErr)
	if !finished {
		return ordered{}, fmt.Errorf("position %s of request %x is still pending after its flush: the pair's pending list lost it, so whether it applied is not known; retry with the same request id", first.pos, req.RequestID)
	}
	return w.answerOf(req, first, mine)
}

// secondSectionUnlogged is secondSection for a write that appended nothing: there is no flush of its own to
// wait for, so it is proved at once. Entries apply in position order, so when logged entries stand ahead of
// it it waits for the flush that covers them (behind), and then applies the whole durable prefix, itself included.
func (w *Writer) secondSectionUnlogged(ref *cluster.PipelineRef, advancer PipelineAdvancer, req WriteRequest, first *firstSection) (ordered, error) {
	first.work.proved.Store(true)
	var syncErr error
	if first.behind != 0 {
		if syncErr = w.cfg.Log.SyncThrough(first.behind); syncErr != nil && w.cfg.Buffered != nil {
			w.cfg.Buffered.failed(syncErr)
		}
	}
	mine, finished := w.applyAndRead(ref, advancer, req, first, w.cfg.Log.SyncedSequence(), syncErr)
	if !finished {
		return ordered{}, fmt.Errorf("position %s of request %x is still pending: a write ahead of it in the pair's pending list did not flush, so whether this one applied is not known; retry with the same request id", first.pos, req.RequestID)
	}
	answer, err := w.answerOf(req, first, mine)
	answer.unlogged = true
	return answer, err
}

// appliedOutcome is what a finished entry recorded, copied out under the pair lock.
type appliedOutcome struct {
	result        []byte
	applyFailure  error
	syncErr       error
	notSynced     error
	partialCommit error
}

// takesBufferedBranch is the buffered choice: the database was buffered when the request started and still
// is; the entry is not a catalog write (the buckets bucket), not a read-modify-write (Rewrite) and does not
// create the pair's record. Only the pipelined RF 1 path reaches secondSection, and buffered implies RF 1.
func (w *Writer) takesBufferedBranch(req WriteRequest, start DatabaseInfo, recordless bool) bool {
	if w.cfg.Buffered == nil || !start.Buffered || recordless || req.Rewrite != nil || req.Op.BucketID == store.BucketsBucketID {
		return false
	}
	now, found := w.cfg.Topology.Database(req.DBID)
	return found && now.Buffered
}

// applyAndRead applies the durable entries at the head of the pair's pending list and returns this write's
// own result when its entry is done. A failed flush (syncErr) ends the entries it covers.
func (w *Writer) applyAndRead(ref *cluster.PipelineRef, advancer PipelineAdvancer, req WriteRequest, first *firstSection, durable uint64, syncErr error) (mine appliedOutcome, finished bool) {
	ref.With(func(p *cluster.Pair, pending *cluster.Pipeline) {
		w.applyDurablePrefix(advancer, p, pending, req.Slot, req.DBID, durable)
		if syncErr != nil {
			w.failUnsynced(p, pending, first.cursor, syncErr)
		}
		if first.work.done {
			finished = true
			mine = appliedOutcome{result: first.work.result, applyFailure: first.work.applyFailure, syncErr: first.work.syncErr, notSynced: first.work.notSynced, partialCommit: first.work.partialCommit}
		}
	})
	return mine, finished
}

// answerOf is the answer of a write whose entry was applied or failed: the three unknown outcomes of a
// failed flush or a closed log, or the durable one Writer.conclude turns into applied.
func (w *Writer) answerOf(req WriteRequest, first *firstSection, mine appliedOutcome) (ordered, error) {
	switch {
	case mine.syncErr != nil && errors.Is(mine.syncErr, storage.ErrLogClosed):
		// Close fsyncs the active file, so the record is durable unless that failed, and it is not applied
		// either way: answer as a crash after the fsync does, with no refusal code, so a retry with the same
		// request id is deduped after the restart's replay.
		return ordered{}, fmt.Errorf("the log closed while position %s of request %x waited for its fsync, so whether it was written is not known; retry with the same request id: %w", first.pos, req.RequestID, mine.syncErr)
	case mine.partialCommit != nil:
		return ordered{}, mine.partialCommit
	case mine.notSynced != nil:
		return ordered{}, mine.notSynced
	case mine.syncErr != nil:
		// A failed flush poisons the log, and the record may or may not be on disk: the same unknown outcome
		// as a closed log, not a refusal, so no client is told a write was never made. A retry with the same
		// request id is deduped once the restart's replay has applied it, if it was written.
		return ordered{}, fmt.Errorf("the flush of position %s of request %x failed, so whether it was written is not known; retry with the same request id: %w", first.pos, req.RequestID, mine.syncErr)
	}
	return ordered{durable: true, pos: first.pos, committed: first.committed, result: mine.result, applyFailure: mine.applyFailure}, nil
}

// applyDurablePrefix applies, in position order, the head entries that are durable: at or below durable,
// or proved by their own flush. Every durable entry is enqueued for the copies, applied or not, because the
// stream ships only the pairs that were enqueued. Once an entry failed to apply the rest are enqueued and
// answered durable with an apply failure, and the pair's replay applies them all.
func (w *Writer) applyDurablePrefix(advancer PipelineAdvancer, p *cluster.Pair, pending *cluster.Pipeline, slot uint16, db uint64, durable uint64) {
	for head := pending.Head(); head != nil; head = pending.Head() {
		// Invariant: only firstSection pushes entries, and it pushes this type. A foreign entry has no place
		// to record an apply failure, so a branch that popped it would acknowledge a write nothing applied;
		// the panic is the only honest answer to a second pusher that does not carry the state.
		work := head.Work.(*pendingApply)
		if head.Cursor > durable && !work.proved.Load() {
			return
		}
		if !work.unlogged {
			w.cfg.Replication.Enqueue(slot, db, head.Pos, work.rec.Op.PrevEnd, head.Cursor)
		}
		if pending.Failed() {
			work.applyFailure = fmt.Errorf("position %s is saved in the log and is not lost, but it is not applied yet: an earlier write to the same pair could not be applied, so the pair applies its saved writes again, in order, which makes this one visible", head.Pos)
		} else {
			w.applyPending(advancer, p, pending, slot, db, work)
		}
		work.done = true
		pending.PopHead()
	}
}

// applyPending is the second half of today's critical section for one entry: fill, the pair record and the
// Badger commit (unsynced unless it creates the pair's record, BUG-0809), through the advancer. A failure is
// row 9: the position stays taken, the pair stops serving until its replay re-applies the record, and the
// pipeline's own mark stops the entries behind it.
func (w *Writer) applyPending(advancer PipelineAdvancer, p *cluster.Pair, pending *cluster.Pipeline, slot uint16, db uint64, work *pendingApply) {
	pos := work.rec.Pos
	step := AdvanceStep{
		// The first section admitted this write under the pair's lock and appended it; the second applies it
		// whatever the committed cluster state says now.
		Admitted: true,
		Appended: func() bool { return !work.unlogged },
		Stage: func(batch storage.KVBatch, pair *cluster.Pair) (AdvanceTo, error) {
			rec := work.rec
			rec.Ordinal = pair.Ordinal + 1
			filled, err := w.fill(batch, rec)
			if err != nil {
				work.applyFailure = err
				return AdvanceTo{}, err
			}
			work.result = filled
			return AdvanceTo{Applied: pos, WALCursor: recordCursor(work.unlogged, rec.Cursor, pair), Ordinal: rec.Ordinal}, nil
		},
		Commit: func(batch storage.KVBatch, sync bool) error {
			if err := batch.Commit(sync); err != nil {
				if errors.Is(err, storage.ErrCommittedNotSynced) {
					// Not row 9: the batch is in the store and the advancer installs it (BUG-0809).
					work.notSynced, work.result = notSyncedAnswer(pos, work.rec.RequestID, err), nil
					return err
				}
				if errors.Is(err, errMixedBatchPartial) {
					// The memory half was not stored: fence the pair, do not install it, and answer
					// with the partial commit instead of calling the write applied.
					if !work.unlogged {
						w.partialReplays.Store(partialReplayKey{slot, db, pos}, struct{}{})
					}
					work.partialCommit, work.result = partialMixedBatchAnswer(pos, work.rec.RequestID, err), nil
					return err
				}
				work.applyFailure, work.result = fmt.Errorf("committing the batch of position %s: %w", pos, err), nil
				return work.applyFailure
			}
			return nil
		},
	}
	if err := advancer.AdvanceLocked(p, slot, db, step); err != nil && work.notSynced == nil {
		if work.applyFailure == nil && work.partialCommit == nil {
			// The advancer refused before the stage, which nothing should produce: the busy mark and every
			// change of a record are made under the pair's lock after the list drained, so neither can appear
			// between the first section and now (ErrPairBusy is unreachable here), and the step is Admitted,
			// so the copy set, which the cluster state moves without this lock, is not judged again. Fail
			// closed rather than apply.
			work.applyFailure, work.result = fmt.Errorf("applying position %s: %w", pos, err), nil
		}
		p.Flags |= flagReplayNeeded
		p.Flags &^= flagReplayed
		w.markFirstApplyFailed(p, slot, db, work.unlogged)
		pending.Fail()
	}
}

// failUnsynced ends, with the flush's error, every head entry at or below cursor that the flush neither
// proved nor the log's synced sequence covers, marks the pipeline failed and fences the pair as a refused
// append does. Entries above cursor are left to their own writers, whose flush reports the same failure.
func (w *Writer) failUnsynced(p *cluster.Pair, pending *cluster.Pipeline, cursor uint64, syncErr error) {
	// Marked before the pops, and only for a list that has entries: the mark ends when the list empties, so
	// one set after the last pop, or on a list another writer's section already emptied, would outlive it and
	// fail the first write after the pair's replay.
	if pending.Len() > 0 {
		pending.Fail()
	}
	p.Flags |= flagReplayNeeded
	for head := pending.Head(); head != nil && head.Cursor <= cursor; head = pending.Head() {
		work := head.Work.(*pendingApply) // invariant: only firstSection pushes entries, and it pushes this type
		work.syncErr = syncErr
		work.done = true
		pending.PopHead()
	}
}
