package storage

import (
	"fmt"

	badger "github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/options"
)

// MemoryKV is a BadgerKV opened in Badger's InMemory mode: the node's volatile store, which holds
// the documents of memory databases. It has no directory and no files, so it has nothing to sync,
// and it is empty after every restart by design.
type MemoryKV struct {
	*BadgerKV
	capBytes int64
}

var _ KV = (*MemoryKV)(nil)

// OpenMemoryKV opens the volatile store. tuning.MemTableMB sizes the memtable as for OpenBadgerKV;
// compression is off and the block and index caches are 0, because nothing is read from disk and a
// cache would only hold a second copy of what the memtable and tables already hold. capBytes is
// storage.memory_cap_mb in bytes; 0 means no cap.
func OpenMemoryKV(tuning BadgerTuning, capBytes int64) (*MemoryKV, error) {
	if tuning.MemTableMB <= 0 {
		return nil, fmt.Errorf("opening the memory store: no memtable size was given (BadgerTuning.MemTableMB is %d)", tuning.MemTableMB)
	}
	opts := badger.DefaultOptions("").
		WithInMemory(true).
		WithCompression(options.None).
		WithBlockCacheSize(0).
		WithIndexCacheSize(0).
		WithMemTableSize(int64(tuning.MemTableMB) << 20).
		WithNumMemtables(3).
		WithBloomFalsePositive(0.01).
		WithDetectConflicts(false).
		WithLogger(nil)
	// The same prefix rules as the durable store: a table of this store is read through the same
	// iterators, and a store opened without the rules would not skip tables by prefix.
	opts = opts.WithBloomPrefixRules(
		badger.BloomPrefixRule{ID: DocumentPrefixRule, Len: DocumentPrefixLen},
		badger.BloomPrefixRule{ID: StorePrefixRule, Len: StorePrefixLen},
	)
	db, err := badger.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("opening the memory store: %w", err)
	}
	return &MemoryKV{BadgerKV: newMemoryBadgerKV(db), capBytes: capBytes}, nil
}

// newMemoryBadgerKV wraps an in-memory instance. There is no directory, so no dirGuard; syncDB is a
// no-op so Commit(true) succeeds with nothing to flush. Reuse of finishBadgerOpen was rejected: it
// records a memtable size file in dir and opens a dirGuard, both of which need a directory.
func newMemoryBadgerKV(db *badger.DB) *BadgerKV {
	return &BadgerKV{db: db, syncDB: func() (uint64, error) { return 0, nil }}
}

// Sync does nothing: an in-memory store has no log to make durable. It still refuses a closed store.
func (kv *MemoryKV) Sync() error {
	kv.lifecycle.RLock()
	defer kv.lifecycle.RUnlock()
	if kv.closed {
		return fmt.Errorf("syncing the memory store: %w", ErrStoreClosed)
	}
	return nil
}

// UsedBytes is what the store holds, read from badger.DB.ResidentBytes.
func (kv *MemoryKV) UsedBytes() int64 {
	return kv.db.ResidentBytes()
}

// Fill returns the bytes the store holds and its cap; a cap of 0 means none.
func (kv *MemoryKV) Fill() (used, capBytes int64) {
	return kv.UsedBytes(), kv.capBytes
}

// MaxValueBytes is the largest single value the store accepts: Badger refuses a larger one in memory mode
// with an error after the caller has taken a position, so the write path refuses it first. ValueThreshold
// stays Badger's lifted bound, which is right for counting a batch: nothing is kept out of line here.
func (kv *MemoryKV) MaxValueBytes() int64 { return kv.db.MaxValueBytes() }
