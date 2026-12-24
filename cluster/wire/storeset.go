package wire

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sync/atomic"

	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
)

// Offsets of the database id inside a node-block key (storage.NodeKey puts the namespace at key[10]).
// A seed-state key is NodeKey(NSSeedState, slot:2 ‖ db:8); an expiry key is
// NodeKey(NSExpiry, at:8 ‖ slot:2 ‖ db:8 ‖ ...), so its database sits ten bytes further in.
const (
	nodeKeyNamespaceOffset = 10
	seedStateDatabaseAt    = 13
	expiryDatabaseAt       = 21
	// scopeHeadLen is [slot:2][db:8][bucket:8], the head of every key of a slot.
	scopeHeadLen = 18
)

// StoreSet is the node's two stores behind the storage.KV seam. It routes every key by storeFor:
// a memory database's keys go to the volatile store, except the keys of its _buckets bucket,
// which stay durable with the durable log. With no memory database it hands out the durable
// store's own batch and snapshot, so a disk-only node pays one atomic load per call.
//
// Per-bucket cost: none. One StoreSet exists per node; routing reads the database id out of the
// key and asks the topology, and nothing is stored per bucket or per store field.
type StoreSet struct {
	durable  *storage.BadgerKV
	volatile *storage.MemoryKV
	routing  atomic.Pointer[storeRouting]
}

// storeRouting is the topology's answers, swapped in as one value by Bind.
type storeRouting struct {
	isMemory  func(db uint64) bool
	anyMemory func() bool
}

var (
	_ storage.KV              = (*StoreSet)(nil)
	_ storage.VersionReporter = (*StoreSet)(nil)
	_ storage.OverlayOpener   = (*StoreSet)(nil)
)

// NewStoreSet returns a StoreSet over durable and volatile. Until Bind is called every key is durable.
func NewStoreSet(durable *storage.BadgerKV, volatile *storage.MemoryKV) *StoreSet {
	return &StoreSet{durable: durable, volatile: volatile}
}

// Bind installs the topology's answers; the node calls it right after the topology exists and before wire().
func (s *StoreSet) Bind(isMemory func(db uint64) bool, anyMemory func() bool) {
	s.routing.Store(&storeRouting{isMemory: isMemory, anyMemory: anyMemory})
}

// memoryDatabases reports whether any database is a memory database; false until Bind.
func (s *StoreSet) memoryDatabases() bool {
	routing := s.routing.Load()
	return routing != nil && routing.anyMemory()
}

// volatileScope is the one routing rule: volatile iff the database is a memory database and the
// bucket is not _buckets.
func (s *StoreSet) volatileScope(db, bucketID uint64) bool {
	routing := s.routing.Load()
	return routing != nil && bucketID != machine.SystemBucketID && routing.isMemory(db)
}

// memoryDatabase says whether db is a memory database; false until Bind.
func (s *StoreSet) memoryDatabase(db uint64) bool {
	routing := s.routing.Load()
	return routing != nil && routing.isMemory(db)
}

// storeFor is the routing rule as a store.
func (s *StoreSet) storeFor(db, bucketID uint64) storage.KV {
	if s.volatileScope(db, bucketID) {
		return s.volatile
	}
	return s.durable
}

// volatileKey parses a key and applies the rule. A key of a slot is [slot:2][db:8][bucket:8]...;
// a node-block key (slot 0xFFFF) is routed by nodeKeyDatabase and, when it names a memory
// database, goes volatile; every other node-block key is durable.
func (s *StoreSet) volatileKey(key []byte) bool {
	if len(key) < 2 {
		return false
	}
	if binary.BigEndian.Uint16(key[0:2]) == storage.NodeRecordSlot {
		db, ok := nodeKeyDatabase(key)
		return ok && s.volatileScope(db, 0)
	}
	if len(key) < scopeHeadLen {
		return false
	}
	return s.volatileScope(binary.BigEndian.Uint64(key[2:10]), binary.BigEndian.Uint64(key[10:18]))
}

// keyStore is volatileKey as a store.
func (s *StoreSet) keyStore(key []byte) storage.KV {
	if s.volatileKey(key) {
		return s.volatile
	}
	return s.durable
}

// nodeKeyDatabase returns the database a node-block key is about: for storage.NSSeedState the db
// after slot:2 (key[13:21]), for storage.NSExpiry the db after at:8 and slot:2 (key[21:29]). Every
// other namespace answers ok false, among them the reclaim records, which name a scope but are
// control records about a range to delete and stay durable.
func nodeKeyDatabase(key []byte) (db uint64, ok bool) {
	if len(key) <= nodeKeyNamespaceOffset {
		return 0, false
	}
	switch key[nodeKeyNamespaceOffset] { // keep in step with nodeNamespaceEmbedsDatabase
	case storage.NSSeedState:
		if len(key) >= seedStateDatabaseAt+8 {
			return binary.BigEndian.Uint64(key[seedStateDatabaseAt : seedStateDatabaseAt+8]), true
		}
	case storage.NSExpiry:
		if len(key) >= expiryDatabaseAt+8 {
			return binary.BigEndian.Uint64(key[expiryDatabaseAt : expiryDatabaseAt+8]), true
		}
	}
	return 0, false
}

// nodeNamespaceEmbedsDatabase is true for the node-block namespaces whose keys nodeKeyDatabase reads a database from.
func nodeNamespaceEmbedsDatabase(namespace byte) bool {
	return namespace == storage.NSSeedState || namespace == storage.NSExpiry
}

// NewBatch starts a batch. With no memory database it is the durable store's own batch.
func (s *StoreSet) NewBatch() storage.KVBatch {
	if !s.memoryDatabases() {
		return s.durable.NewBatch()
	}
	return &routedBatch{set: s}
}

// NewSnapshot opens a snapshot. With no memory database it is the durable store's own.
func (s *StoreSet) NewSnapshot() storage.KVSnapshot {
	if !s.memoryDatabases() {
		return s.durable.NewSnapshot()
	}
	return &routedSnapshot{set: s, durable: s.durable.NewSnapshot(), volatile: s.volatile.NewSnapshot()}
}

// NewOverlay opens a read-write view that is never committed (the pending applier's view).
func (s *StoreSet) NewOverlay() storage.KVOverlay {
	if !s.memoryDatabases() {
		return s.durable.NewOverlay()
	}
	durable, volatile := s.durable.NewOverlay(), s.volatile.NewOverlay()
	return &routedOverlay{
		routedSnapshot: routedSnapshot{set: s, durable: durable, volatile: volatile},
		durableView:    durable, volatileView: volatile,
	}
}

// Sync is the durable store's Sync: the volatile store has nothing to flush.
func (s *StoreSet) Sync() error { return s.durable.Sync() }

// MaxBatchBytes is the smaller of the two stores' bounds, so a batch fits whichever store its keys reach.
func (s *StoreSet) MaxBatchBytes() int64 {
	return min(s.durable.MaxBatchBytes(), s.volatile.MaxBatchBytes())
}

// ValueThreshold is the durable store's: the size from which it keeps a value out of line. A memory
// database keeps none out of line, so callers that know the database ask ValueThresholdFor.
func (s *StoreSet) ValueThreshold() int64 { return s.durable.ValueThreshold() }

// ValueThresholdFor is the out-of-line threshold of the store that holds the bucket's documents.
func (s *StoreSet) ValueThresholdFor(db, bucketID uint64) int64 {
	if s.volatileScope(db, bucketID) {
		return s.volatile.ValueThreshold()
	}
	return s.durable.ValueThreshold()
}

// MaxValueBytesFor is the largest value the bucket's store accepts in one write, 0 when it has no
// bound of its own (the durable store: the document bounds apply).
func (s *StoreSet) MaxValueBytesFor(db, bucketID uint64) int64 {
	if s.volatileScope(db, bucketID) {
		return s.volatile.MaxValueBytes()
	}
	return 0
}

// CommitVersion is the sum of both stores' commit counts, so it rises with a commit to either.
func (s *StoreSet) CommitVersion() uint64 {
	return s.durable.CommitVersion() + s.volatile.CommitVersion()
}

// Close closes the volatile store first, then the durable one, and joins their errors.
func (s *StoreSet) Close() error {
	return errors.Join(s.volatile.Close(), s.durable.Close())
}

// routedBatch opens a sub-batch on a store the first time a key routes to it. The two commits are
// not atomic: the durable one goes first, so a pair record (volatile) never outruns a declaration
// (durable), and Replay re-applies declarations idempotently if the process dies between them.
type routedBatch struct {
	set      *StoreSet
	durable  storage.KVBatch
	volatile storage.KVBatch
}

func (b *routedBatch) sub(key []byte) storage.KVBatch {
	if b.set.volatileKey(key) {
		if b.volatile == nil {
			b.volatile = b.set.volatile.NewBatch()
		}
		return b.volatile
	}
	if b.durable == nil {
		b.durable = b.set.durable.NewBatch()
	}
	return b.durable
}

// Set stages key in the store the key routes to.
func (b *routedBatch) Set(key, value []byte) error { return b.sub(key).Set(key, value) }

// Delete stages the removal of key in the store the key routes to.
func (b *routedBatch) Delete(key []byte) error { return b.sub(key).Delete(key) }

// errMixedBatchPartial marks a routed batch whose durable half committed without its sync and whose
// volatile half then failed. It deliberately does not wrap storage.ErrCommittedNotSynced: the memory
// half is not stored, so a caller must fence the pair instead of installing a position past a
// document that is not there.
var errMixedBatchPartial = errors.New("the durable half is committed but not synced, and the memory half was not stored")

// Commit commits the durable sub-batch with sync, then the volatile one without. A durable half that
// committed and only failed its sync (storage.ErrCommittedNotSynced) is committed, and callers install
// the pair state from it, so the volatile half is committed too and the not-synced error is returned.
// If the volatile half then fails, the batch is only partially applied: the error wraps
// errMixedBatchPartial and the volatile failure, not storage.ErrCommittedNotSynced, because the memory
// half was never stored.
func (b *routedBatch) Commit(sync bool) error {
	var notSynced error
	if b.durable != nil {
		err := b.durable.Commit(sync)
		b.durable = nil
		switch {
		case errors.Is(err, storage.ErrCommittedNotSynced):
			notSynced = err
		case err != nil:
			b.Discard()
			return err
		}
	}
	if b.volatile != nil {
		err := b.volatile.Commit(false)
		b.volatile = nil
		if err != nil {
			if notSynced != nil {
				return fmt.Errorf("%w: committing the memory store half: %w (durable sync error: %v)", errMixedBatchPartial, err, notSynced)
			}
			return fmt.Errorf("committing the memory store half of a batch after its durable half: %w", err)
		}
	}
	return notSynced
}

// Discard drops both sub-batches.
func (b *routedBatch) Discard() {
	if b.durable != nil {
		b.durable.Discard()
		b.durable = nil
	}
	if b.volatile != nil {
		b.volatile.Discard()
		b.volatile = nil
	}
}

// routedSnapshot reads both stores at the moment it opened.
type routedSnapshot struct {
	set               *StoreSet
	durable, volatile storage.KVSnapshot
}

// Get reads key from the store it routes to.
func (r *routedSnapshot) Get(key []byte) ([]byte, error) {
	if r.set.volatileKey(key) {
		return r.volatile.Get(key)
	}
	return r.durable.Get(key)
}

// Discard releases both snapshots.
func (r *routedSnapshot) Discard() {
	r.durable.Discard()
	r.volatile.Discard()
}

// NewIterator walks one store when the range lies in one scope, and a merge of both otherwise.
func (r *routedSnapshot) NewIterator(opts storage.IterOptions) storage.KVIterator {
	switch r.set.rangeStores(opts.Lower, opts.Upper) {
	case rangeDurable:
		return r.durable.NewIterator(opts)
	case rangeVolatile:
		return r.volatile.NewIterator(opts)
	}
	return newMergedIterator(r.durable.NewIterator(opts), r.volatile.NewIterator(opts), opts.Reverse)
}

// routedOverlay is a routedSnapshot whose writes route like a batch's.
type routedOverlay struct {
	routedSnapshot
	durableView, volatileView storage.KVOverlay
}

// Set stages key in the overlay of the store the key routes to.
func (o *routedOverlay) Set(key, value []byte) error {
	if o.set.volatileKey(key) {
		return o.volatileView.Set(key, value)
	}
	return o.durableView.Set(key, value)
}

// Delete stages the removal of key in the overlay of the store the key routes to.
func (o *routedOverlay) Delete(key []byte) error {
	if o.set.volatileKey(key) {
		return o.volatileView.Delete(key)
	}
	return o.durableView.Delete(key)
}

type rangeSide int

const (
	rangeBoth rangeSide = iota
	rangeDurable
	rangeVolatile
)

// rangeStores says which stores a key range can touch. A range inside one bucket's scope, or inside
// a node-block namespace that never embeds a database, touches one store; anything wider, or in a
// namespace that does embed one, may touch both.
func (s *StoreSet) rangeStores(lower, upper []byte) rangeSide {
	if len(lower) < 2 {
		return rangeBoth
	}
	if binary.BigEndian.Uint16(lower[0:2]) == storage.NodeRecordSlot {
		head := nodeKeyNamespaceOffset + 1
		if len(lower) < head || !boundedBy(lower[:head], upper) {
			return rangeBoth
		}
		if nodeNamespaceEmbedsDatabase(lower[nodeKeyNamespaceOffset]) {
			return rangeBoth
		}
		return rangeDurable
	}
	if len(lower) < scopeHeadLen || !boundedBy(lower[:scopeHeadLen], upper) {
		return rangeBoth
	}
	if s.volatileKey(lower) {
		return rangeVolatile
	}
	return rangeDurable
}

// boundedBy reports whether upper keeps a range that starts with head inside head's prefix: upper is
// the prefix's own successor, or starts with it.
func boundedBy(head, upper []byte) bool {
	return len(upper) > 0 && (bytes.HasPrefix(upper, head) || bytes.Equal(upper, storage.PrefixEnd(head)))
}

// mergedIterator walks two iterators over disjoint keys as one, in key order (reverse order when reverse).
type mergedIterator struct {
	first, second storage.KVIterator
	reverse       bool
	current       storage.KVIterator
}

func newMergedIterator(first, second storage.KVIterator, reverse bool) *mergedIterator {
	return &mergedIterator{first: first, second: second, reverse: reverse}
}

// pick sets current to the iterator whose key comes first in the walk's direction.
func (m *mergedIterator) pick() {
	firstValid, secondValid := m.first.Valid(), m.second.Valid()
	switch {
	case !firstValid && !secondValid:
		m.current = nil
	case !secondValid:
		m.current = m.first
	case !firstValid:
		m.current = m.second
	default:
		order := bytes.Compare(m.first.Key(), m.second.Key())
		if m.reverse {
			order = -order
		}
		if order <= 0 {
			m.current = m.first
		} else {
			m.current = m.second
		}
	}
}

// Seek positions both iterators and picks the first.
func (m *mergedIterator) Seek(key []byte) {
	m.first.Seek(key)
	m.second.Seek(key)
	m.pick()
}

// SeekWithin is Seek with an end for the walk that follows.
func (m *mergedIterator) SeekWithin(key, end []byte) {
	m.first.SeekWithin(key, end)
	m.second.SeekWithin(key, end)
	m.pick()
}

// Valid is false at the end of both ranges and as soon as either side holds an error.
func (m *mergedIterator) Valid() bool {
	return m.current != nil && m.first.Err() == nil && m.second.Err() == nil
}

// Key is the current key.
func (m *mergedIterator) Key() []byte { return m.current.Key() }

// Value is the current key's value.
func (m *mergedIterator) Value() ([]byte, error) { return m.current.Value() }

// ValueSize is the size of the current value, from the side's own count when it has one.
func (m *mergedIterator) ValueSize() (int64, error) {
	if sizer, ok := m.current.(storage.ValueSizer); ok {
		return sizer.ValueSize()
	}
	value, err := m.current.Value()
	return int64(len(value)), err
}

// Next advances the side that held the current key.
func (m *mergedIterator) Next() {
	if m.current == nil {
		return
	}
	m.current.Next()
	m.pick()
}

// Visits is the sum of both sides' visits.
func (m *mergedIterator) Visits() int64 { return m.first.Visits() + m.second.Visits() }

// Err is the first error of either side.
func (m *mergedIterator) Err() error {
	if err := m.first.Err(); err != nil {
		return err
	}
	return m.second.Err()
}

// Close releases both iterators.
func (m *mergedIterator) Close() {
	m.first.Close()
	m.second.Close()
}
