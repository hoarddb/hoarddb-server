package wire

import (
	"errors"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// The pending state of a pair is its store as it will be once every pending write (appended, not applied)
// has applied: the committed store with the writes of each pending entry laid over it in position order. A
// write whose document has a pending write is judged on it, so it can be appended behind that write and share
// its group commit instead of waiting for it to apply (same-document group commit).
//
// What a pending entry will write is learned by filling its record into a batch that is never committed (a
// staged fill). A fill is a function of the record and the store, which is why a replay and a copy can use
// it, so the staged writes of an entry equal the document and store keys its apply commits, provided every
// entry before it applies; and when one does not, the pipeline is marked failed, the pair is fenced and
// nothing behind it applies until the pair's replay, which applies the log in order. The staged writes are
// read only by the checks of later writes. The apply itself fills again, on the committed store, exactly as
// it does for a write that had nothing ahead of it.
//
// The staged writes are not everything the apply commits. The apply also writes the entry's dedupe entry,
// with the window's trims (fillApplied), and the pair record (the advancer); the staged fill is the applier's
// Fill alone, on a copy with no pair recorder (OverPending), so the pending state holds neither. That is
// harmless as long as nothing judged on the pending state reads them, which holds today: the dedupe lookup
// reads the committed store and a pending entry with the same dedupe key makes the write drain
// (Pipeline.Overlap), and check 6a and the guard read no dedupe key and no pair record. A precondition or a
// guard that ever reads a dedupe or pair-record key must make its write drain, or lay those keys here too.

// maxPendingStateBytes is the most key and value bytes one first section lays over the store. The pending
// state is built under the pair lock, once per write decided on it, so its cost must stay small next to a
// flush: the many small writes of a hot document fit, and a write behind more pending bytes than this waits
// for them to apply, as every same-document write did before.
//
// The bound is checked after an entry is staged, not before: the entry that crosses it has been filled and
// its writes are kept on it until it applies, and no entry behind it is staged while it is pending. So a
// pair retains at most this many staged bytes plus one entry, and an entry larger than the bound costs one
// extra copy of itself, once. The bound counts bytes, not keys: more keys than one Badger transaction holds
// are refused by the view itself (layStaged), with the same result, a drain.
const maxPendingStateBytes = 1 << 20

// stagedWrite is one key a staged fill set or deleted.
type stagedWrite struct {
	key, value []byte
	deleted    bool
}

// stagedBatch records, in order, what a fill writes. It is never committed.
type stagedBatch struct {
	writes []stagedWrite
}

func (b *stagedBatch) Set(key, value []byte) error {
	b.writes = append(b.writes, stagedWrite{key: append([]byte(nil), key...), value: append([]byte(nil), value...)})
	return nil
}

func (b *stagedBatch) Delete(key []byte) error {
	b.writes = append(b.writes, stagedWrite{key: append([]byte(nil), key...), deleted: true})
	return nil
}

// Commit refuses: a staged fill is read through an overlay and applied by nobody.
func (b *stagedBatch) Commit(bool) error {
	return errors.New("a staged batch is never committed: it only shows what a pending write will write")
}

func (b *stagedBatch) Discard() {}

// pendingKV is the store an applier over the pending state reads: every snapshot is the one overlay, which
// the Writer discards when its section has decided.
type pendingKV struct {
	storage.KV
	view storage.KVOverlay
}

// NewSnapshot returns the overlay under a Discard that does nothing, so a check that opens a snapshot and
// discards it leaves the view open for the next.
func (k pendingKV) NewSnapshot() storage.KVSnapshot { return heldView{k.view} }

// ValueThreshold is the store's, so a size check over the pending state counts as one over the store does.
func (k pendingKV) ValueThreshold() int64 {
	if sized, ok := k.KV.(valueThresholder); ok {
		return sized.ValueThreshold()
	}
	return 0
}

// ValueThresholdFor and MaxValueBytesFor are the store's, for the same reason.
func (k pendingKV) ValueThresholdFor(db, bucketID uint64) int64 {
	if scoped, ok := k.KV.(scopedValueLimits); ok {
		return scoped.ValueThresholdFor(db, bucketID)
	}
	return k.ValueThreshold()
}

// MaxValueBytesFor: see ValueThresholdFor.
func (k pendingKV) MaxValueBytesFor(db, bucketID uint64) int64 {
	if scoped, ok := k.KV.(scopedValueLimits); ok {
		return scoped.MaxValueBytesFor(db, bucketID)
	}
	return 0
}

// heldView is an overlay handed out as a snapshot its reader does not own.
type heldView struct {
	storage.KVOverlay
}

func (heldView) Discard() {}

// overPending returns an applier that judges on the pending state of the pair, and the function that ends
// its view. It stages every pending entry that is not staged yet, oldest first, each on top of the ones before
// it, and keeps what each wrote on the entry, so an entry is filled once however many writes are decided
// behind it. ok is false when the pending state cannot be built, and the caller drains instead: the applier
// or the store has no overlay, a pending entry is a catalog write (which a write to its document waits for),
// the pending writes hold more than maxPendingStateBytes, or a staged fill or the overlay refused. The caller
// holds the pair lock.
func (w *Writer) overPending(p *cluster.Pair, pending *cluster.Pipeline) (applier Applier, done func(), ok bool) {
	source, ok := w.cfg.Applier.(PendingApplier)
	if !ok {
		return nil, nil, false
	}
	applier, view, ok := source.OverPending()
	if !ok {
		return nil, nil, false
	}
	laid := 0
	for i := range pending.Len() {
		// Invariant: only firstSection pushes entries, and it pushes this type (see applyDurablePrefix).
		work := pending.At(i).Work.(*pendingApply)
		if work.rewrote || !stageFill(applier, p, work, uint64(i)) {
			view.Discard()
			return nil, nil, false
		}
		if laid += work.stagedBytes; laid > maxPendingStateBytes || !layStaged(view, work.staged) {
			view.Discard()
			return nil, nil, false
		}
	}
	return applier, view.Discard, true
}

// stageFill fills a pending entry's record on the pending state built so far and keeps what it wrote; an
// entry that is already staged is left alone. ahead is the number of pending entries before it. It reports
// false when the fill failed. That is not the failure of the write being decided: the entry's own apply
// meets the same store and reports it (row 9), and the write that asked drains and is judged on what the
// store holds then.
func stageFill(applier Applier, p *cluster.Pair, work *pendingApply, ahead uint64) bool {
	if work.isStaged {
		return true
	}
	rec := work.rec
	rec.Ordinal = p.Ordinal + ahead + 1
	// The apply hands a claim's messages to its caller; a staged fill has no caller to hand them to.
	rec.ClaimSink = nil
	var batch stagedBatch
	if err := applier.Fill(&batch, rec); err != nil {
		return false
	}
	work.staged, work.isStaged = batch.writes, true
	for _, write := range batch.writes {
		work.stagedBytes += len(write.key) + len(write.value)
	}
	return true
}

// layStaged lays an entry's staged writes over the view, in the order the fill made them. It reports false
// when the view refused one (more pending keys than one Badger transaction holds), and the caller drains.
func layStaged(view storage.KVOverlay, writes []stagedWrite) bool {
	for _, write := range writes {
		var err error
		if write.deleted {
			err = view.Delete(write.key)
		} else {
			err = view.Set(write.key, write.value)
		}
		if err != nil {
			return false
		}
	}
	return true
}
