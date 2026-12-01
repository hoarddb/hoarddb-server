package wire

import (
	"bytes"
	"encoding/binary"
	"sync"
	"sync/atomic"

	"github.com/hoarddb/hoarddb-server/storage"
)

// The document read cache (read-cache spec §2, §3, §5): one per node, off unless a budget is
// set. It holds documents as the store walk found them, never reply bytes, and stays equal to
// the store through the commit observer (storage.CommitObserver), which it implements.
const (
	// docCacheShards is fixed at every budget, so the share of fills a commit refuses does not
	// depend on the budget (spec §5, F-7).
	docCacheShards = 64
	// docCacheEntryCap is the largest entry cached, in buffer bytes, at every budget.
	docCacheEntryCap = 32 << 10
	// docCacheEntryOverhead is charged per entry on top of its buffer: the entry struct, its
	// map slot and list links. BenchmarkDocCacheEntryCost measured 128.8 B over 10^5 entries
	// (232 B of heap against a 103 B buffer), so the spec's 128 stands.
	docCacheEntryOverhead = 128
)

// storeRecord is one store field's state as a walk captured it: whether its state key exists
// and, when it does, the element count it holds. A store never written is absent, which is
// not the same as one popped to empty (count 0): the body prints the second and not the first.
type storeRecord struct {
	id      uint16
	present bool
	count   uint64
}

// storeRecordBytes is a store record in the buffer: id, present, count.
const storeRecordBytes = 2 + 1 + 8

// cachedDocument is what a walk found, handed to fill: the header key it read under, the
// header, every scalar in field-id order and, when captured is set, a record for each store
// field of the table the walk read under.
type cachedDocument struct {
	key      []byte
	header   []byte
	fields   []scannedField
	stores   []storeRecord
	captured bool
}

// encodeCachedDocument lays doc out as one buffer: the key, the header, each scalar as
// (id:2, uvarint length, stored bytes) and then each store record. The offsets that split it
// are returned by docLayout.
func encodeCachedDocument(doc cachedDocument) []byte {
	size := len(doc.key) + len(doc.header) + len(doc.stores)*storeRecordBytes
	for _, field := range doc.fields {
		size += 2 + binary.MaxVarintLen32 + len(field.stored)
	}
	buf := make([]byte, 0, size)
	buf = append(buf, doc.key...)
	buf = append(buf, doc.header...)
	for _, field := range doc.fields {
		buf = binary.BigEndian.AppendUint16(buf, field.id)
		buf = binary.AppendUvarint(buf, uint64(len(field.stored)))
		buf = append(buf, field.stored...)
	}
	for _, record := range doc.stores {
		buf = binary.BigEndian.AppendUint16(buf, record.id)
		present := byte(0)
		if record.present {
			present = 1
		}
		buf = append(buf, present)
		buf = binary.BigEndian.AppendUint64(buf, record.count)
	}
	return buf
}

// docView is a hit: the entry's buffer and offsets, copied under the shard lock. The buffer
// is never written after the fill, so a view stays readable after the entry is evicted or
// downgraded. Its slices alias the cache; a caller copies what it hands on.
type docView struct {
	buf                         []byte
	keyEnd, headerEnd, storesAt int32
	hasStores                   bool
}

func (v docView) key() []byte    { return v.buf[:v.keyEnd] }
func (v docView) header() []byte { return v.buf[v.keyEnd:v.headerEnd] }

// eachScalar calls visit with every scalar in field-id order.
func (v docView) eachScalar(visit func(id uint16, stored []byte)) {
	scalars := v.buf[v.headerEnd:v.storesAt]
	for len(scalars) > 0 {
		id := binary.BigEndian.Uint16(scalars)
		length, width := binary.Uvarint(scalars[2:])
		start := 2 + width
		visit(id, scalars[start:start+int(length)])
		scalars = scalars[start+int(length):]
	}
}

// scalar is the stored bytes of scalar field id, and whether the document holds it.
func (v docView) scalar(id uint16) ([]byte, bool) {
	var found []byte
	v.eachScalar(func(fieldID uint16, stored []byte) {
		if fieldID == id {
			found = stored
		}
	})
	return found, found != nil
}

// storeState is store field id's captured record: its count, whether its state key exists,
// and whether the view captured the field at all.
func (v docView) storeState(id uint16) (count uint64, present, captured bool) {
	if !v.hasStores {
		return 0, false, false
	}
	for records := v.buf[v.storesAt:]; len(records) >= storeRecordBytes; records = records[storeRecordBytes:] {
		if binary.BigEndian.Uint16(records) == id {
			return binary.BigEndian.Uint64(records[3:]), records[2] == 1, true
		}
	}
	return 0, false, false
}

// covers reports whether the view captured every store field in need.
func (v docView) covers(need []uint16) bool {
	for _, id := range need {
		if _, _, captured := v.storeState(id); !captured {
			return false
		}
	}
	return true
}

// docEntry is one cached document: its buffer, the offsets that split it, and its links in
// its shard's least-recently-used list.
type docEntry struct {
	hash       uint64
	view       docView
	charged    int64
	prev, next *docEntry
}

// docCacheShard is one of the 64 shards. Its mutex is a leaf: held only for map and list
// work, never across a commit, a snapshot or another shard's lock.
type docCacheShard struct {
	mu sync.Mutex
	// seq moves at the end of every commit and drop that touched the shard; a fill is accepted
	// only under the seq its reader took before opening its snapshot.
	seq uint64
	// inflight counts the commits and drops of the shard between their begin and end.
	inflight int
	entries  map[uint64]*docEntry
	// lru is the list's sentinel: lru.next is the most recently used entry, lru.prev the least.
	lru     docEntry
	charged int64
	budget  int64
}

// docCacheCounters back the node-wide cache series (spec §6).
type docCacheCounters struct {
	hits, misses, fillsRefused, invalidations, downgrades, evictions atomic.Uint64
	bytes, entries                                                   atomic.Int64
}

// docCacheStats is a reading of the counters.
type docCacheStats struct {
	hits, misses, fillsRefused, invalidations, downgrades, evictions uint64
	bytes, entries, budget                                           int64
}

// docCache is the node's document read cache.
type docCache struct {
	shards   [docCacheShards]docCacheShard
	counters docCacheCounters
	budget   int64
	// hash is the document identity of a header key. It is storage.DocumentIdentity's, the
	// hash every commit carries; a test replaces it to make two documents collide.
	hash func(key []byte) (uint64, bool)
}

var _ storage.CommitObserver = (*docCache)(nil)

// newDocCache returns a cache that charges at most budgetBytes, split evenly over its shards.
func newDocCache(budgetBytes int64) *docCache {
	cache := &docCache{budget: budgetBytes, hash: documentIdentityHash}
	for i := range cache.shards {
		shard := &cache.shards[i]
		shard.entries = map[uint64]*docEntry{}
		shard.lru.next, shard.lru.prev = &shard.lru, &shard.lru
		shard.budget = budgetBytes / docCacheShards
	}
	return cache
}

// documentIdentityHash is the identity hash of a document's header key.
func documentIdentityHash(key []byte) (uint64, bool) {
	identity, ok := storage.DocumentIdentity(key)
	return identity.Hash, ok && !identity.Store
}

func (c *docCache) shardIndex(hash uint64) int { return int(hash % docCacheShards) }

func (c *docCache) shard(hash uint64) *docCacheShard { return &c.shards[c.shardIndex(hash)] }

// lookup returns the entry for key when it answers a read needing the store fields in need
// (nil or empty for a projected read, or a table without store fields). Otherwise it returns
// the shard's seq as the token the reader must take before it opens its snapshot and hand to
// fill after its walk.
func (c *docCache) lookup(key []byte, need []uint16) (docView, bool, uint64) {
	hash, ok := c.hash(key)
	if !ok {
		c.counters.misses.Add(1)
		return docView{}, false, 0
	}
	shard := c.shard(hash)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	entry := shard.entries[hash]
	// The full key is compared on every hit: two documents whose hashes meet never answer
	// for each other.
	if entry != nil && bytes.Equal(entry.view.key(), key) && entry.view.covers(need) {
		shard.moveToFront(entry)
		c.counters.hits.Add(1)
		return entry.view, true, 0
	}
	c.counters.misses.Add(1)
	return docView{}, false, shard.seq
}

// fill inserts doc, or replaces its entry, when no commit or drop of the shard is in flight
// and none has ended since token was taken; it reports whether it did. A document over the
// entry cap is never cached.
func (c *docCache) fill(token uint64, doc cachedDocument) bool {
	hash, ok := c.hash(doc.key)
	if !ok {
		return false
	}
	buf := encodeCachedDocument(doc)
	if len(buf) > docCacheEntryCap {
		return false
	}
	entry := &docEntry{hash: hash, charged: int64(len(buf)) + docCacheEntryOverhead, view: docView{
		buf:       buf,
		keyEnd:    int32(len(doc.key)),
		headerEnd: int32(len(doc.key) + len(doc.header)),
		storesAt:  int32(len(buf) - len(doc.stores)*storeRecordBytes),
		hasStores: doc.captured,
	}}
	shard := c.shard(hash)
	shard.mu.Lock()
	defer shard.mu.Unlock()
	if shard.inflight != 0 || shard.seq != token {
		c.counters.fillsRefused.Add(1)
		return false
	}
	if entry.charged > shard.budget {
		return false
	}
	if old := shard.entries[hash]; old != nil {
		if bytes.Equal(old.view.key(), doc.key) && old.view.hasStores && !doc.captured {
			// Both are current (the seq has not moved); the old one answers more reads.
			shard.moveToFront(old)
			return true
		}
		c.remove(shard, old)
	}
	shard.entries[hash] = entry
	shard.pushFront(entry)
	shard.charged += entry.charged
	c.counters.bytes.Add(entry.charged)
	c.counters.entries.Add(1)
	for shard.charged > shard.budget {
		c.remove(shard, shard.lru.prev)
		c.counters.evictions.Add(1)
	}
	return true
}

// BeginCommit removes the entry of each document key and downgrades the entry of each store
// key, before the commit can be visible, and raises the shard's inflight count.
func (c *docCache) BeginCommit(keys []storage.CommitKey) {
	for _, key := range keys {
		shard := c.shard(key.Hash)
		shard.mu.Lock()
		if entry := shard.entries[key.Hash]; entry != nil {
			switch {
			case !key.Store:
				c.remove(shard, entry)
				c.counters.invalidations.Add(1)
			case entry.view.hasStores:
				// A store key cannot change the header or a scalar, which are NSDocuments keys;
				// the buffer stays as it is and only stops answering unprojected reads.
				entry.view.hasStores = false
				c.counters.downgrades.Add(1)
			}
		}
		shard.inflight++
		shard.mu.Unlock()
	}
}

// EndCommit moves each key's shard seq, refusing every fill whose token predates the commit,
// and lowers its inflight count.
func (c *docCache) EndCommit(keys []storage.CommitKey) {
	for _, key := range keys {
		shard := c.shard(key.Hash)
		shard.mu.Lock()
		shard.seq++
		shard.inflight--
		shard.mu.Unlock()
	}
}

// BeginDrop empties every shard and raises its inflight count: emptying alone would let a
// reader whose snapshot predates the drop fill after it.
func (c *docCache) BeginDrop() {
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		for shard.lru.next != &shard.lru {
			c.remove(shard, shard.lru.next)
			c.counters.invalidations.Add(1)
		}
		shard.inflight++
		shard.mu.Unlock()
	}
}

// EndDrop moves every shard's seq and lowers its inflight count.
func (c *docCache) EndDrop() {
	for i := range c.shards {
		shard := &c.shards[i]
		shard.mu.Lock()
		shard.seq++
		shard.inflight--
		shard.mu.Unlock()
	}
}

// remove unlinks entry from shard and uncharges it. The shard lock is held.
func (c *docCache) remove(shard *docCacheShard, entry *docEntry) {
	delete(shard.entries, entry.hash)
	entry.prev.next, entry.next.prev = entry.next, entry.prev
	entry.prev, entry.next = nil, nil
	shard.charged -= entry.charged
	c.counters.bytes.Add(-entry.charged)
	c.counters.entries.Add(-1)
}

func (s *docCacheShard) pushFront(entry *docEntry) {
	entry.prev, entry.next = &s.lru, s.lru.next
	s.lru.next.prev = entry
	s.lru.next = entry
}

func (s *docCacheShard) moveToFront(entry *docEntry) {
	entry.prev.next, entry.next.prev = entry.next, entry.prev
	s.pushFront(entry)
}

// stats reads the counters.
func (c *docCache) stats() docCacheStats {
	return docCacheStats{
		hits:          c.counters.hits.Load(),
		misses:        c.counters.misses.Load(),
		fillsRefused:  c.counters.fillsRefused.Load(),
		invalidations: c.counters.invalidations.Load(),
		downgrades:    c.counters.downgrades.Load(),
		evictions:     c.counters.evictions.Load(),
		bytes:         c.counters.bytes.Load(),
		entries:       c.counters.entries.Load(),
		budget:        c.budget,
	}
}
