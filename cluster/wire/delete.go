package wire

import (
	"bytes"
	"errors"
	"fmt"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// batchEntryOverhead is charged per write on top of its key and value, so the
// size estimate below matches the store's own accounting for many small keys.
const batchEntryOverhead = 16

// tombstoneHeader is the header value of a deleted document.
var tombstoneHeader = []byte{0x00}

// DocumentKey names one document: its bucket range and its encoded _id_.
type DocumentKey struct {
	// Ref is the bucket's slot, database and bucket id.
	Ref storage.BucketRef
	// EncID is the document id's EncodeComponent form.
	EncID []byte
}

func (d DocumentKey) header() []byte {
	return store.DocumentPrefix(d.Ref.Slot, d.Ref.DatabaseID, d.Ref.BucketID, d.EncID)
}

func (d DocumentKey) storePrefix() []byte {
	return storage.Key(d.Ref.Slot, d.Ref.DatabaseID, d.Ref.BucketID, storage.NSFieldStore, d.EncID)
}

// HeaderState is what a document's header key says.
type HeaderState int

const (
	// HeaderAbsent means no header key.
	HeaderAbsent HeaderState = iota
	// HeaderLive means a header holding the document's _id_ value.
	HeaderLive
	// HeaderTombstone means the single byte 0x00: the document is deleted and
	// its remaining keys wait for the sweep or for a re-insert's cleanup.
	HeaderTombstone
)

// ReadHeaderState reads the header of doc. "Absent" in the operation tables
// means HeaderAbsent or HeaderTombstone; callers that treat
// 0x00 as present acknowledge a write the sweep then deletes.
func ReadHeaderState(snap storage.KVSnapshot, doc DocumentKey) (HeaderState, error) {
	header, err := snap.Get(doc.header())
	if errors.Is(err, storage.ErrKeyNotFound) {
		return HeaderAbsent, nil
	}
	if err != nil {
		return HeaderAbsent, fmt.Errorf("reading the header of document %x: %w", doc.EncID, err)
	}
	switch {
	case bytes.Equal(header, tombstoneHeader):
		return HeaderTombstone, nil
	case len(header) == 0:
		return HeaderAbsent, fmt.Errorf("the header of document %x is empty, which is neither a tombstone nor an _id_ value", doc.EncID)
	}
	return HeaderLive, nil
}

// ApplyDelete fills batch with a delete: the header becomes
// the tombstone and one node-local 'd' record is stamped with pos, and nothing
// else is touched, so a large store never forces an over-limit batch. A
// document that is absent or already a tombstone writes nothing; the caller
// still consumes the position. The header is never deleted here.
func ApplyDelete(snap storage.KVSnapshot, batch storage.KVBatch, doc DocumentKey, pos cluster.Position) error {
	state, err := ReadHeaderState(snap, doc)
	if err != nil {
		return fmt.Errorf("deleting document %x: %w", doc.EncID, err)
	}
	if state != HeaderLive {
		return nil
	}
	if err := batch.Set(doc.header(), tombstoneHeader); err != nil {
		return fmt.Errorf("writing the tombstone of document %x: %w", doc.EncID, err)
	}
	record := ReclaimRecord{Doc: doc, Pos: pos}
	if err := batch.Set(record.Key(), []byte{}); err != nil {
		return fmt.Errorf("writing the 'd' record of document %x at %s: %w", doc.EncID, pos, err)
	}
	return nil
}

// InsertPath is an insert or an upsert's insert path for one document, with the
// largest batch the node commits atomically.
type InsertPath struct {
	// Insert is the document to write.
	Insert store.DocumentInsert
	// Limit is the batch bound the owner judges by: DocumentApplier.batchLimit, the cluster-wide
	// bound or this store's own when smaller. Its number of keys is storage.BatchEntryBound of it.
	Limit int64
	// Store is where the apply clears a replaced document whose keys do not fit the insert's batch
	// (clearReplaced). Nil refuses such an insert with a *CleanupTooLargeError: a check, and a fill
	// that is only staged, commit nothing.
	Store storage.KV
	// Pos is the insert's position, which stamps the 'd' record clearReplaced writes. Unused when
	// Store is nil.
	Pos cluster.Position
}

func (r InsertPath) document() DocumentKey {
	return DocumentKey{Ref: r.Insert.Ref, EncID: r.Insert.EncID}
}

// insertBytes is the estimated size of the insert's own writes.
func (r InsertPath) insertBytes() int64 {
	doc := r.document()
	total := int64(len(doc.header()) + len(r.Insert.Header) + batchEntryOverhead)
	for _, field := range r.Insert.Fields {
		if field.Store {
			continue
		}
		total += int64(len(doc.header()) + 2 + len(field.Stored) + batchEntryOverhead)
	}
	return total
}

// insertEntryReserve is the keys an insert leaves in its batch for the dedupe entry, the pair record
// and the expiry entries the same batch carries, as insertBatchReserve is their bytes.
const insertEntryReserve = 64

// CleanupTooLargeError refuses an insert over a deleted or expired document whose
// cleanup and insert do not fit one batch. Nothing was written.
type CleanupTooLargeError struct {
	// Ref is the bucket of the document.
	Ref storage.BucketRef
	// EncID is the encoded _id_ of the deleted document.
	EncID []byte
	// Bytes is the size of the batch this insert would need: the deletes of the
	// deleted document's keys and record, the insert's own writes and insertBatchReserve.
	Bytes int64
	// Limit is the most bytes one batch holds.
	Limit int64
	// Keys and KeyLimit are the same two figures in keys.
	Keys, KeyLimit int64
}

// Error describes the refusal with the ids the node has; a client sees the words of
// DocumentApplier.Explain.
func (e *CleanupTooLargeError) Error() string {
	return fmt.Sprintf("an insert into bucket %d over document %x, which is deleted or expired, needs a batch of %d bytes and %d keys and one batch holds at most %d bytes and %d keys", e.Ref.BucketID, e.EncID, e.Bytes, e.Keys, e.Limit, e.KeyLimit)
}

// forEachReplacedKey calls visit with every key an insert over doc deletes: every key under both
// prefixes except the header, which the insert rewrites. The key is the iterator's own.
func forEachReplacedKey(snap storage.KVSnapshot, doc DocumentKey, visit func(key []byte) error) error {
	header := doc.header()
	for _, prefix := range [][]byte{doc.storePrefix(), header} {
		it := snap.NewIterator(storage.IterOptions{Lower: prefix, Upper: storage.PrefixEnd(prefix)})
		var visitErr error
		for it.Seek(prefix); it.Valid() && visitErr == nil; it.Next() {
			if key := it.Key(); !bytes.Equal(key, header) {
				visitErr = visit(key)
			}
		}
		err := it.Err()
		it.Close()
		if visitErr != nil {
			return visitErr
		}
		if err != nil {
			return fmt.Errorf("listing the keys of deleted document %x: %w", doc.EncID, err)
		}
	}
	return nil
}

// cleanupKeys lists the keys an insert over doc deletes, with their size and number. It keeps keys
// only while the running size stays inside limit, and keeps counting after that so a refusal can
// name the whole need.
func cleanupKeys(snap storage.KVSnapshot, doc DocumentKey, limit int64) (keys [][]byte, size, count int64, err error) {
	err = forEachReplacedKey(snap, doc, func(key []byte) error {
		size += int64(len(key) + batchEntryOverhead)
		count++
		if size <= limit && count <= storage.BatchEntryBound(limit) {
			keys = append(keys, append([]byte(nil), key...))
		}
		return nil
	})
	return keys, size, count, err
}

// checkedCleanup returns the keys an insert over a deleted or expired document deletes in its own
// batch, or a *CleanupTooLargeError when they, the insert and what else the batch carries do not fit
// one: a batch is bounded in bytes and in keys, and many small elements reach the second first
// (BUG-1301).
func checkedCleanup(snap storage.KVSnapshot, req InsertPath) ([][]byte, error) {
	doc := req.document()
	keys, size, count, err := cleanupKeys(snap, doc, req.Limit)
	if err != nil {
		return nil, fmt.Errorf("checking the cleanup of document %x: %w", doc.EncID, err)
	}
	record := ReclaimRecord{Doc: doc}
	need := &CleanupTooLargeError{
		Ref: doc.Ref, EncID: doc.EncID,
		Bytes: size + int64(len(record.Key())+batchEntryOverhead) + req.insertBytes() + insertBatchReserve, Limit: req.Limit,
		Keys: count + 2 + int64(len(req.Insert.Fields)) + insertEntryReserve, KeyLimit: storage.BatchEntryBound(req.Limit),
	}
	if need.Bytes > need.Limit || need.Keys > need.KeyLimit {
		return nil, need
	}
	return keys, nil
}

// clearReplaced removes, in as many commits as it takes, every key of the document req replaces but
// its header, ahead of the batch of the insert at req.Pos. The caller holds the pair lock and has
// given the insert its position. It costs about 1.6 us a key, which the pair's other writes wait for.
//
// No commit here can show a document with some of its keys gone. The header is a tombstone before
// the first key goes, and that tombstone is synced first: the store orders unsynced commits only
// within one memtable, so a power loss could otherwise keep a delete of keys and lose the tombstone.
// From then on the document is what a sweep that stopped half way leaves, invisible and with its 'd'
// record, and the insert's batch or its replay finishes it. What is removed depends on what this
// store holds and changes nothing a read can see, so copies need not remove the same keys.
func clearReplaced(snap storage.KVSnapshot, req InsertPath) error {
	doc := req.document()
	batch := req.Store.NewBatch()
	defer func() { batch.Discard() }()
	// An expired document is still live and becomes a deleted one; over a tombstone this writes nothing.
	if err := ApplyDelete(snap, batch, doc, req.Pos); err != nil {
		return err
	}
	if err := batch.Commit(false); err != nil {
		return fmt.Errorf("marking document %x deleted: %w", doc.EncID, err)
	}
	if err := req.Store.Sync(); err != nil {
		return fmt.Errorf("syncing the tombstone of document %x: %w", doc.EncID, err)
	}
	// Half of each bound, so no estimate here has to match the store's own accounting.
	maxBytes, maxKeys := req.Limit/2, storage.BatchEntryBound(req.Limit)/2
	batch = req.Store.NewBatch()
	var size, count int64
	commit := func() error {
		if err := batch.Commit(false); err != nil {
			return fmt.Errorf("removing %d keys left by document %x: %w", count, doc.EncID, err)
		}
		return nil
	}
	err := forEachReplacedKey(snap, doc, func(key []byte) error {
		cost := int64(len(key) + batchEntryOverhead)
		if count > 0 && (size+cost > maxBytes || count >= maxKeys) {
			if err := commit(); err != nil {
				return err
			}
			batch, size, count = req.Store.NewBatch(), 0, 0
		}
		size += cost
		count++
		if err := batch.Delete(key); err != nil {
			return fmt.Errorf("deleting key %x left by document %x: %w", key, doc.EncID, err)
		}
		return nil
	})
	if err != nil {
		return err
	}
	return commit()
}

// InsertOverTombstone fills batch with an insert that lands on a tombstone:
// a delete of every key under both of the document's prefixes and of its 'd'
// record, then the insert's own writes, all in this one
// batch and ordered deletes first, so every copy that applies the position
// reaches the same state and no later sweep can delete what the insert
// acknowledged. A document whose header is not a tombstone is refused, so a
// live document is never cleaned. A cleanup too large for the batch is committed
// to req.Store ahead of it (clearReplaced), or with no Store returns a
// *CleanupTooLargeError and leaves batch empty.
func InsertOverTombstone(snap storage.KVSnapshot, batch storage.KVBatch, req InsertPath) error {
	doc := req.document()
	state, err := ReadHeaderState(snap, doc)
	if err != nil {
		return fmt.Errorf("cleaning up document %x: %w", doc.EncID, err)
	}
	if state != HeaderTombstone {
		return fmt.Errorf("document %x is not a tombstone, so cleaning up its keys would delete a live document", doc.EncID)
	}
	return insertOverStale(snap, batch, req)
}

// insertOverStale is the cleanup and insert of InsertOverTombstone for any document whose
// keys are to be replaced whole: a tombstone, or a live document past its expire time. The
// caller has decided that; this only does it, in the one batch when it fits.
func insertOverStale(snap storage.KVSnapshot, batch storage.KVBatch, req InsertPath) error {
	doc := req.document()
	keys, err := checkedCleanup(snap, req)
	var tooLarge *CleanupTooLargeError
	cleared := errors.As(err, &tooLarge) && req.Store != nil
	if cleared {
		err = clearReplaced(snap, req)
	}
	if err != nil {
		return err
	}
	records, err := reclaimRecordKeys(snap, doc)
	if err != nil {
		return fmt.Errorf("cleaning up document %x: %w", doc.EncID, err)
	}
	if cleared {
		// snap is older than the 'd' record clearReplaced wrote for a document that was live.
		records = append(records, ReclaimRecord{Doc: doc, Pos: req.Pos}.Key())
	}
	for _, key := range append(keys, records...) {
		if err := batch.Delete(key); err != nil {
			return fmt.Errorf("deleting key %x left by document %x: %w", key, doc.EncID, err)
		}
	}
	if err := store.WriteInsert(batch, req.Insert); err != nil {
		return fmt.Errorf("writing the insert over the tombstone of document %x: %w", doc.EncID, err)
	}
	return nil
}

// WriteInsertPath writes the insert path of an insert or an upsert: a header
// that is absent is a plain insert, and a tombstone is an insert over a
// tombstone with its cleanup. It returns the state it found; for HeaderLive it
// writes nothing, because that is the update path's (or, for an insert,
// DOCUMENT_EXISTS). 0x00 is never treated as present.
func WriteInsertPath(snap storage.KVSnapshot, batch storage.KVBatch, req InsertPath) (HeaderState, error) {
	doc := req.document()
	state, err := ReadHeaderState(snap, doc)
	if err != nil {
		return HeaderAbsent, fmt.Errorf("writing the insert path of document %x: %w", doc.EncID, err)
	}
	switch state {
	case HeaderAbsent:
		err = store.WriteInsert(batch, req.Insert)
	case HeaderTombstone:
		err = InsertOverTombstone(snap, batch, req)
	case HeaderLive:
	}
	if err != nil {
		return state, fmt.Errorf("writing the insert path of document %x: %w", doc.EncID, err)
	}
	return state, nil
}

// CheckStoreVerbTarget is check 6a for a store verb: a
// tombstone is refused with INVALID_ARGUMENT and an absent document with
// NOT_FOUND, never recreated, because the sweep would delete what the verb
// wrote. The message for the first is StoreVerbOnTombstoneMessage.
func CheckStoreVerbTarget(snap storage.KVSnapshot, doc DocumentKey) (cluster.Code, error) {
	state, err := ReadHeaderState(snap, doc)
	if err != nil {
		return 0, fmt.Errorf("checking the target of a store verb: %w", err)
	}
	switch state {
	case HeaderTombstone:
		return cluster.CodeInvalidArgument, nil
	case HeaderAbsent:
		return cluster.CodeNotFound, nil
	case HeaderLive:
	}
	return 0, nil
}

// StoreVerbOnTombstoneMessage is the INVALID_ARGUMENT text.
func StoreVerbOnTombstoneMessage(database, bucket, id string) string {
	return fmt.Sprintf("document %q in %s.%s is deleted and its remaining keys are still being removed, so its store fields cannot be changed. Retry in a moment, or finish the delete with db.%s.delete({_id_: %q}) and insert the document again",
		id, database, bucket, bucket, id)
}
