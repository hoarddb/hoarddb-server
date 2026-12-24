package wire

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// DumpPinOptions are a node's bounds on dump snapshots.
type DumpPinOptions struct {
	// Max is the most dump snapshots this node holds at once (query.dump_snapshots_max).
	Max int
	// MaxAge is the longest a snapshot lives (query.dump_snapshot_max_age_seconds).
	MaxAge time.Duration
	// Idle is how long a snapshot with no read and no keepalive lives (query.dump_snapshot_idle_seconds).
	Idle time.Duration
	// MaxWrites is the most batches the node commits while one snapshot is held
	// (query.dump_snapshot_max_writes).
	MaxWrites uint64
}

// DefaultDumpPinOptions are the defaults, which the query settings replace once they exist.
func DefaultDumpPinOptions() DumpPinOptions {
	return DumpPinOptions{Max: 4, MaxAge: 30 * time.Minute, Idle: time.Minute, MaxWrites: 2_000_000}
}

// dumpPinOptionsWithDefaults fills a zero field from the default, so a node configured with
// only some bounds keeps the others.
func dumpPinOptionsWithDefaults(opts DumpPinOptions) DumpPinOptions {
	def := DefaultDumpPinOptions()
	if opts.Max <= 0 {
		opts.Max = def.Max
	}
	if opts.MaxAge <= 0 {
		opts.MaxAge = def.MaxAge
	}
	if opts.Idle <= 0 {
		opts.Idle = def.Idle
	}
	if opts.MaxWrites == 0 {
		opts.MaxWrites = def.MaxWrites
	}
	return opts
}

// DumpPinMetrics counts the snapshots that end, by reason: closed, max_age, idle, epoch, released,
// writes or stopped.
type DumpPinMetrics interface {
	DumpPinEnded(reason string)
}

// DumpPinsConfig is what a node's dump snapshot registry reads. Every func is called with no lock
// of the registry held.
type DumpPinsConfig struct {
	// Self is this node's id, which the refusals name.
	Self string
	// KV is the node store a snapshot is opened on.
	KV storage.KV
	// Versions counts the store's committed batches for the write budget; nil gives no budget.
	Versions storage.VersionReporter
	// Committed is the committed epoch.
	Committed func() uint64
	// Settled reports whether the Handoff has been fed the given epoch (Node.handoffApplied).
	Settled func(epoch uint64) bool
	// Released is the pair set's release count and its last pair (cluster.PairSet.Released).
	Released func() (uint64, cluster.PairKey)
	// Owned calls fn for each slot of db this node owns at the committed table, until fn
	// returns false.
	Owned func(db uint64, fn func(slot uint16) bool)
	// Clean reports whether this node serves slot of db now: ReadGate.slotIsClean at the
	// committed table, after the touch every read gives the pair.
	Clean func(db uint64, slot uint16) bool
	// Database is the name of database db at the committed epoch, and whether it exists.
	Database func(db uint64) (string, bool)
	// Options are the node's current bounds.
	Options func() DumpPinOptions
	// Now is the clock the ages are judged on.
	Now func() time.Time
	// Metrics counts ended snapshots; nil counts nothing.
	Metrics DumpPinMetrics
}

// endReason is why a dump pin ended.
type endReason uint8

const (
	endNone endReason = iota
	endClosed
	endMaxAge
	endIdle
	endEpoch
	endReleased
	endWrites
	endStopped
	// endUnknown is an id this node holds no record of; no pin ends with it.
	endUnknown

	// endReasonCount is the number of values, including untiled endNone and endUnknown.
	endReasonCount = int(endUnknown) + 1
)

// metric is the reason's label value on hoarddb_ring_dump_snapshots_ended_total. No pin ends with
// endNone or endUnknown, but they have labels so that counting one can never panic.
func (r endReason) metric() string {
	switch r {
	case endClosed:
		return "closed"
	case endMaxAge:
		return "max_age"
	case endIdle:
		return "idle"
	case endEpoch:
		return "epoch"
	case endReleased:
		return "released"
	case endWrites:
		return "writes"
	case endStopped:
		return "stopped"
	case endUnknown:
		return "unknown"
	}
	return "none"
}

// dumpPinEnd is why a pin ended, with what its refusal names.
type dumpPinEnd struct {
	reason    endReason
	maxAge    time.Duration
	idle      time.Duration
	epoch     uint64
	nowEpoch  uint64
	maxWrites uint64
	slot      uint16
	dbName    string
}

// dumpPinEndedLog is what an end logs at info: the session id prefix, reason, age, reads served
// and, for a release, the last released pair.
type dumpPinEndedLog struct {
	id     [16]byte
	reason endReason
	age    time.Duration
	reads  uint64
	slot   uint16
	dbName string
	last   bool
}

// dumpPinHalfAgeWarn is what one pin logs at warn when it reaches half its maximum age.
type dumpPinHalfAgeWarn struct {
	id   [16]byte
	user string
	half time.Duration
}

// dumpPin is one dump session's snapshot on this node. Nothing in it is per bucket or per
// pair.
type dumpPin struct {
	id       [16]byte
	user     string
	epoch    uint64
	released uint64
	dbs      []uint64
	openedAt time.Time
	openWall int64
	openVer  uint64
	// Guarded by DumpPins.mu. snapshot is nil once discarded.
	snapshot storage.KVSnapshot
	touched  time.Time
	inflight int
	served   uint64
	warned   bool
	end      dumpPinEnd
	drained  chan struct{}
}

// endedPin is one entry of the ring of recently ended ids, for the refusal of a later read.
type endedPin struct {
	id  [16]byte
	end dumpPinEnd
}

// endedPinsKept is how many ended ids the registry remembers.
const endedPinsKept = 64

// DumpPins is a node's dump snapshots: one Badger read transaction per open dump session, ended by
// close, its bounds, an epoch move or a pair release, and released only once no read uses it. Its
// lock is a leaf: nothing is called while it is held.
type DumpPins struct {
	cfg DumpPinsConfig

	mu   sync.Mutex
	pins map[[16]byte]*dumpPin
	// draining holds the ended pins whose snapshot reads still use, so Close can wait for them.
	draining map[*dumpPin]struct{}
	ended    [endedPinsKept]endedPin
	endedAt  int
	// endedCounts count the pins this node has ended, by reason, for hoarddb_ring_dump_snapshots_ended_total.
	endedCounts [endReasonCount]atomic.Uint64
	closed      bool
}

// NewDumpPins returns an empty registry over cfg.
func NewDumpPins(cfg DumpPinsConfig) *DumpPins {
	return &DumpPins{cfg: cfg, pins: map[[16]byte]*dumpPin{}, draining: map[*dumpPin]struct{}{}}
}

// dumpPinAnswer is what a member answers DUMP_PIN with: its remaining maximum age and idle drop, and
// whether it holds the pin after the op. Closed is whether a close ended a pin.
type dumpPinAnswer struct {
	ExpiresMs int64
	IdleMs    int32
	Held      bool
	Closed    bool
}

// dumpPinAfterSnapshot runs, when a test sets it, in open between the snapshot and the re-check
// (between steps 5 and 6). Nil outside tests.
var dumpPinAfterSnapshot atomic.Pointer[func()]

// dumpPinBeforeRead runs, when a test sets it, in a pinned snapshot's Get just before the store
// read. Nil outside tests.
var dumpPinBeforeRead atomic.Pointer[func()]

// dumpPinAfterAcquire runs, when a test sets it, in a pinned read between the pin's acquire and
// the gate (between steps 1 and 2). Nil outside tests.
var dumpPinAfterAcquire atomic.Pointer[func()]

// open checks that this node serves every slot it owns in dbs at e0 and records a pin of one
// snapshot taken while it does (the steps in order). The order is the argument: the release
// count is read before Settled, Settled before any pair view, and both the epoch and the count
// again after the snapshot, so a pair that left a hold in between refuses the open.
func (d *DumpPins) open(id [16]byte, user string, e0 uint64, dbs []uint64) (dumpPinAnswer, error) {
	if committed := d.cfg.Committed(); committed != e0 {
		return dumpPinAnswer{}, d.changedDuringOpen(fmt.Sprintf("epoch %d to %d", e0, committed))
	}
	for _, db := range dbs {
		if _, found := d.cfg.Database(db); !found {
			return dumpPinAnswer{}, d.changedDuringOpen(fmt.Sprintf("database %d is not a database on node %s at epoch %d", db, d.cfg.Self, e0))
		}
	}
	r0, _ := d.cfg.Released()
	if !d.cfg.Settled(e0) {
		return dumpPinAnswer{}, &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"node %s has not yet applied the membership change to epoch %d, so %s", d.cfg.Self, e0, dumpPinRetryLater)}
	}
	if err := d.checkServed(e0, dbs); err != nil {
		return dumpPinAnswer{}, err
	}
	snapshot := d.cfg.KV.NewSnapshot()
	var openVer uint64
	if d.cfg.Versions != nil {
		openVer = d.cfg.Versions.CommitVersion()
	}
	if hook := dumpPinAfterSnapshot.Load(); hook != nil {
		(*hook)()
	}
	if committed := d.cfg.Committed(); committed != e0 {
		snapshot.Discard()
		return dumpPinAnswer{}, d.changedDuringOpen(fmt.Sprintf("epoch %d to %d", e0, committed))
	}
	if count, last := d.cfg.Released(); count != r0 {
		snapshot.Discard()
		return dumpPinAnswer{}, d.changedDuringOpen(fmt.Sprintf(`slot %d of database "%s" on node %s left a hold or was reset`,
			last.Slot, d.databaseName(last.DB), d.cfg.Self))
	}
	now := d.cfg.Now()
	scope := slices.Clone(dbs)
	slices.Sort(scope)
	return d.insert(&dumpPin{id: id, user: user, epoch: e0, released: r0, dbs: scope, openedAt: now,
		openWall: now.UnixMilli(), openVer: openVer, snapshot: snapshot, touched: now})
}

// dumpPinRetryLater is the rest of the open's refusal when a slot is not yet served.
const dumpPinRetryLater = "a snapshot taken now would miss writes. No snapshot was opened. Run the dump again in a few seconds; 'status' shows when every slot is served."

// checkServed refuses the open when a slot this node owns in one of dbs is not served, naming
// the first. It is O(databases x slots owned), independent of buckets.
func (d *DumpPins) checkServed(e0 uint64, dbs []uint64) error {
	for _, db := range dbs {
		held, found := uint16(0), false
		d.cfg.Owned(db, func(slot uint16) bool {
			if d.cfg.Clean(db, slot) {
				return true
			}
			held, found = slot, true
			return false
		})
		if found {
			return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
				`node %s is still taking over slot %d of database "%s" (it has not finished catching up since epoch %d), so %s`,
				d.cfg.Self, held, d.databaseName(db), e0, dumpPinRetryLater)}
		}
	}
	return nil
}

// changedDuringOpen is the not-settled refusal with what changed in place of
// the epoch clause.
func (d *DumpPins) changedDuringOpen(what string) error {
	return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
		"the cluster changed while the dump snapshots were being opened (%s), so no snapshot was opened. Run the dump again.", what)}
}

// insert records pin, bounded by the table size. The snapshot is discarded when it is not recorded.
// An id in the ended ring is refused with its reason, so neither a re-open nor an open a close
// overtook pins again. An id already held answers as a touch of that pin and refreshes its idle
// clock: an open is sent once per member, and a duplicate can only be the same open again.
func (d *DumpPins) insert(pin *dumpPin) (dumpPinAnswer, error) {
	opts := d.cfg.Options()
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		pin.snapshot.Discard()
		return dumpPinAnswer{}, dumpPinEnded(d.cfg.Self, pin.id, dumpPinEnd{reason: endStopped})
	}
	if end := d.endedLocked(pin.id); end.reason != endUnknown {
		d.mu.Unlock()
		pin.snapshot.Discard()
		return dumpPinAnswer{}, dumpPinEnded(d.cfg.Self, pin.id, end)
	}
	if existing, held := d.pins[pin.id]; held {
		existing.touched = pin.touched
		answer := d.answerLocked(existing, pin.touched, opts)
		d.mu.Unlock()
		pin.snapshot.Discard()
		return answer, nil
	}
	if len(d.pins) >= opts.Max {
		d.mu.Unlock()
		pin.snapshot.Discard()
		return dumpPinAnswer{}, &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"node %s already holds %d dump snapshots (query.dump_snapshots_max), so no snapshot was opened on any node. Wait for a running dump to finish; a dump that stopped without closing its snapshot releases it after %d s without a call (query.dump_snapshot_idle_seconds). To run more dumps at once, raise query.dump_snapshots_max on %s.",
			d.cfg.Self, opts.Max, int64(opts.Idle/time.Second), d.cfg.Self)}
	}
	d.pins[pin.id] = pin
	answer := d.answerLocked(pin, pin.touched, opts)
	d.mu.Unlock()
	slog.Info("dump snapshot opened", "id", dumpIDPrefix(pin.id), "user", pin.user, "epoch", pin.epoch, "databases", len(pin.dbs))
	return answer, nil
}

// answerLocked is a held pin's DUMP_PIN answer at now.
func (d *DumpPins) answerLocked(pin *dumpPin, now time.Time, opts DumpPinOptions) dumpPinAnswer {
	left := max(opts.MaxAge-now.Sub(pin.openedAt), 0)
	return dumpPinAnswer{ExpiresMs: left.Milliseconds(), IdleMs: int32(opts.Idle.Milliseconds()), Held: true}
}

// pinMoment is what the checks of a pin read before taking the lock, so nothing is called under it.
type pinMoment struct {
	committed  uint64
	released   uint64
	lastPair   cluster.PairKey
	lastDBName string
	now        time.Time
	opts       DumpPinOptions
	version    uint64
}

// moment reads the committed epoch, the release count, the clock and the options, and the store's
// commit version when withVersion is set (the reaper and keepalive only: it takes Badger's lock).
func (d *DumpPins) moment(withVersion bool) pinMoment {
	m := pinMoment{committed: d.cfg.Committed(), now: d.cfg.Now(), opts: d.cfg.Options()}
	m.released, m.lastPair = d.cfg.Released()
	if m.released != 0 {
		m.lastDBName = d.databaseName(m.lastPair.DB)
	}
	if withVersion && d.cfg.Versions != nil {
		m.version = d.cfg.Versions.CommitVersion()
	}
	return m
}

// standing is the reason pin must end at m, or endNone: an epoch move, a release, its maximum age,
// and, with idle or writes set, its idle drop and its write budget.
func (d *DumpPins) standing(pin *dumpPin, m pinMoment, idle, writes bool) dumpPinEnd {
	switch {
	case m.committed != pin.epoch:
		return dumpPinEnd{reason: endEpoch, epoch: pin.epoch, nowEpoch: m.committed}
	case m.released != pin.released:
		return dumpPinEnd{reason: endReleased, slot: m.lastPair.Slot, dbName: m.lastDBName}
	case m.now.Sub(pin.openedAt) > m.opts.MaxAge:
		return dumpPinEnd{reason: endMaxAge, maxAge: m.opts.MaxAge}
	case idle && m.now.Sub(pin.touched) > m.opts.Idle:
		return dumpPinEnd{reason: endIdle, idle: m.opts.Idle}
	case writes && d.cfg.Versions != nil && m.version > pin.openVer && m.version-pin.openVer > m.opts.MaxWrites:
		return dumpPinEnd{reason: endWrites, maxWrites: m.opts.MaxWrites}
	}
	return dumpPinEnd{}
}

// endLocked ends pin with end: it leaves the map, its id goes in the ended ring, and its snapshot
// is returned for the caller to discard after unlocking when no read uses it. Otherwise the last
// release discards it. Nobody waits here.
func (d *DumpPins) endLocked(pin *dumpPin, end dumpPinEnd, now time.Time) (storage.KVSnapshot, *dumpPinEndedLog) {
	if pin.end.reason != endNone {
		return nil, nil
	}
	pin.end = end
	delete(d.pins, pin.id)
	d.recordEndedLocked(pin.id, end)
	d.endedCounts[end.reason].Add(1)
	ended := &dumpPinEndedLog{id: pin.id, reason: end.reason, age: now.Sub(pin.openedAt), reads: pin.served}
	if end.reason == endReleased {
		ended.last = true
		ended.slot = end.slot
		ended.dbName = end.dbName
	}
	if pin.inflight > 0 {
		d.draining[pin] = struct{}{}
		return nil, ended
	}
	snapshot := pin.snapshot
	pin.snapshot = nil
	return snapshot, ended
}

// recordEndedLocked puts id in the ended ring, so a later read is told why and a later open of it
// is refused.
func (d *DumpPins) recordEndedLocked(id [16]byte, end dumpPinEnd) {
	d.ended[d.endedAt] = endedPin{id: id, end: end}
	d.endedAt = (d.endedAt + 1) % endedPinsKept
}

// finish discards the snapshots of ended pins, counts their reasons and logs their endings, with
// no lock held.
func (d *DumpPins) finish(snapshots []storage.KVSnapshot, reasons []endReason, ended []*dumpPinEndedLog) {
	for _, snapshot := range snapshots {
		if snapshot != nil {
			snapshot.Discard()
		}
	}
	if d.cfg.Metrics != nil {
		for _, reason := range reasons {
			d.cfg.Metrics.DumpPinEnded(reason.metric())
		}
	}
	for _, entry := range ended {
		if entry == nil {
			continue
		}
		fields := []any{"id", dumpIDPrefix(entry.id), "reason", entry.reason.metric(), "age_seconds", entry.age.Seconds(), "reads_served", entry.reads}
		if entry.last {
			fields = append(fields, "last_slot", entry.slot, "last_database", entry.dbName)
		}
		slog.Info("dump snapshot ended", fields...)
	}
}

// endedLocked is why id is not held: its entry in the ended ring, or the unknown form.
func (d *DumpPins) endedLocked(id [16]byte) dumpPinEnd {
	for _, entry := range d.ended {
		if entry.end.reason != endNone && entry.id == id {
			return entry.end
		}
	}
	return dumpPinEnd{reason: endUnknown}
}

// acquire returns the pin's snapshot for one store read, and the release the read must call once
// its values are copied out and its iterators closed, before its reply is written. It is for the
// refusal's wording; confirm, after the gate, is the guard. fromMember skips the user check: the
// sending member checked it against its own pin.
func (d *DumpPins) acquire(id [16]byte, db uint64, user string, fromMember bool) (*dumpPin, storage.KVSnapshot, func(), error) {
	m := d.moment(false)
	d.mu.Lock()
	pin, held := d.pins[id]
	if !held {
		end := d.endedLocked(id)
		d.mu.Unlock()
		return nil, nil, nil, dumpPinEnded(d.cfg.Self, id, end)
	}
	if !fromMember && pin.user != user {
		d.mu.Unlock()
		return nil, nil, nil, dumpPinWrongUser(id)
	}
	if !slices.Contains(pin.dbs, db) {
		scope := slices.Clone(pin.dbs)
		d.mu.Unlock()
		return nil, nil, nil, d.outOfScope(id, scope, db)
	}
	if end := d.standing(pin, m, false, false); end.reason != endNone {
		snapshot, ended := d.endLocked(pin, end, m.now)
		d.mu.Unlock()
		d.finish([]storage.KVSnapshot{snapshot}, []endReason{end.reason}, []*dumpPinEndedLog{ended})
		return nil, nil, nil, dumpPinEnded(d.cfg.Self, id, end)
	}
	pin.inflight++
	pin.served++
	pin.touched = m.now
	snapshot := pin.snapshot
	d.mu.Unlock()
	var once sync.Once
	return pin, pinnedSnapshot{KVSnapshot: snapshot, wall: pin.openWall}, func() { once.Do(func() { d.release(pin) }) }, nil
}

// dumpPinWrongUser is the refusal of a session other than the one that opened the pin.
func dumpPinWrongUser(id [16]byte) *cluster.Error {
	return &cluster.Error{Code: cluster.CodePermissionDenied, Message: fmt.Sprintf(
		"dump snapshot %s was opened by another user, so this session cannot read through it. Nothing was read. Run the dump as the user who opened it, or start a new dump.",
		dumpIDPrefix(id))}
}

// entry checks that this node holds pin id and that user opened it, for keepalive and close: an
// entry without its own pin refuses and sends nothing.
func (d *DumpPins) entry(id [16]byte, user string) error {
	d.mu.Lock()
	pin, held := d.pins[id]
	if !held {
		end := d.endedLocked(id)
		d.mu.Unlock()
		return dumpPinEnded(d.cfg.Self, id, end)
	}
	opened := pin.user
	d.mu.Unlock()
	if opened != user {
		return dumpPinWrongUser(id)
	}
	return nil
}

// outOfScope is the refusal of a database the pin was not opened for.
func (d *DumpPins) outOfScope(id [16]byte, scope []uint64, db uint64) error {
	names := make([]string, 0, min(len(scope), 5))
	for _, scoped := range scope[:min(len(scope), 5)] {
		names = append(names, d.databaseName(scoped))
	}
	list := strings.Join(names, ", ")
	if len(scope) > 5 {
		list += fmt.Sprintf(" and %d more", len(scope)-5)
	}
	name := d.databaseName(db)
	return &cluster.Error{Code: cluster.CodeInvalidArgument, Message: fmt.Sprintf(
		`dump snapshot %s was opened for databases %s, not "%s", so it holds no checked moment of it. Nothing was read. Start a new dump that names "%s", or open it without naming databases.`,
		dumpIDPrefix(id), list, name, name)}
}

// release ends one read's use of pin. The last read of an ended pin discards its snapshot, after
// unlocking, and wakes Close when it waits.
func (d *DumpPins) release(pin *dumpPin) {
	d.mu.Lock()
	pin.inflight--
	var snapshot storage.KVSnapshot
	var drained chan struct{}
	if pin.end.reason != endNone && pin.inflight == 0 {
		snapshot, pin.snapshot = pin.snapshot, nil
		drained = pin.drained
		delete(d.draining, pin)
	}
	d.mu.Unlock()
	if snapshot != nil {
		snapshot.Discard()
	}
	if drained != nil {
		close(drained)
	}
}

// confirm re-checks, after the read gate's last look at the pair, that the epoch and the release
// count have not moved since the pin was opened. When either moved it ends the pin and refuses, and
// the caller drops what it read.
func (d *DumpPins) confirm(pin *dumpPin) error {
	committed := d.cfg.Committed()
	released, last := d.cfg.Released()
	if committed == pin.epoch && released == pin.released {
		return nil
	}
	end := dumpPinEnd{reason: endEpoch, epoch: pin.epoch, nowEpoch: committed}
	if committed == pin.epoch {
		end = dumpPinEnd{reason: endReleased, slot: last.Slot, dbName: d.databaseName(last.DB)}
	}
	now := d.cfg.Now()
	d.mu.Lock()
	snapshot, ended := d.endLocked(pin, end, now)
	d.mu.Unlock()
	d.finish([]storage.KVSnapshot{snapshot}, []endReason{end.reason}, []*dumpPinEndedLog{ended})
	return dumpPinEnded(d.cfg.Self, pin.id, end)
}

// heldAt ends pin for a read the gate found held on slot of db: the hold's exit moves the release
// count and ends the pin anyway, and a pinned read never parks waiting for it.
func (d *DumpPins) heldAt(pin *dumpPin, slot uint16, db uint64) error {
	end := dumpPinEnd{reason: endReleased, slot: slot, dbName: d.databaseName(db)}
	now := d.cfg.Now()
	d.mu.Lock()
	snapshot, ended := d.endLocked(pin, end, now)
	// A pin another read ended first is refused with the reason it ended for.
	end = pin.end
	d.mu.Unlock()
	if ended != nil {
		d.finish([]storage.KVSnapshot{snapshot}, []endReason{end.reason}, []*dumpPinEndedLog{ended})
	}
	return dumpPinEnded(d.cfg.Self, pin.id, end)
}

// touch is a keepalive: it refuses a pin that ended or must end now, its write budget included,
// and otherwise moves its idle drop.
func (d *DumpPins) touch(id [16]byte) (dumpPinAnswer, error) {
	m := d.moment(true)
	d.mu.Lock()
	pin, held := d.pins[id]
	if !held {
		end := d.endedLocked(id)
		d.mu.Unlock()
		return dumpPinAnswer{}, dumpPinEnded(d.cfg.Self, id, end)
	}
	if end := d.standing(pin, m, false, true); end.reason != endNone {
		snapshot, ended := d.endLocked(pin, end, m.now)
		d.mu.Unlock()
		d.finish([]storage.KVSnapshot{snapshot}, []endReason{end.reason}, []*dumpPinEndedLog{ended})
		return dumpPinAnswer{}, dumpPinEnded(d.cfg.Self, id, end)
	}
	pin.touched = m.now
	answer := d.answerLocked(pin, m.now, m.opts)
	d.mu.Unlock()
	return answer, nil
}

// close ends the pin, if this node holds it. A close of an id it does not hold records the id as
// closed: the close may have overtaken its open, and the open, when it arrives, finds the record
// and is refused instead of pinning a snapshot nobody will close.
func (d *DumpPins) close(id [16]byte) dumpPinAnswer {
	now := d.cfg.Now()
	d.mu.Lock()
	pin, held := d.pins[id]
	if !held {
		if d.endedLocked(id).reason == endUnknown {
			d.recordEndedLocked(id, dumpPinEnd{reason: endClosed})
		}
		d.mu.Unlock()
		return dumpPinAnswer{}
	}
	snapshot, ended := d.endLocked(pin, dumpPinEnd{reason: endClosed}, now)
	d.mu.Unlock()
	d.finish([]storage.KVSnapshot{snapshot}, []endReason{endClosed}, []*dumpPinEndedLog{ended})
	return dumpPinAnswer{Closed: true}
}

// Run is the reaper: every tick it ends the pins past a bound. It only marks, so it never waits on a
// read, and returns when ctx ends.
func (d *DumpPins) Run(ctx context.Context) {
	tick := min(max(d.cfg.Options().Idle/4, 10*time.Millisecond), 10*time.Second)
	timer := time.NewTicker(tick)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			d.reap()
		}
	}
}

// reap is one pass of the reaper, O(pins). The store's commit version is read once, before the lock.
func (d *DumpPins) reap() {
	d.mu.Lock()
	idle := len(d.pins) == 0
	d.mu.Unlock()
	if idle {
		return
	}
	m := d.moment(true)
	var snapshots []storage.KVSnapshot
	var reasons []endReason
	var ended []*dumpPinEndedLog
	var warns []dumpPinHalfAgeWarn
	d.mu.Lock()
	for _, pin := range d.pins {
		if !pin.warned && m.opts.MaxAge > 0 && m.now.Sub(pin.openedAt) >= m.opts.MaxAge/2 {
			pin.warned = true
			warns = append(warns, dumpPinHalfAgeWarn{id: pin.id, user: pin.user, half: m.opts.MaxAge / 2})
		}
		if end := d.standing(pin, m, true, true); end.reason != endNone {
			snapshot, entry := d.endLocked(pin, end, m.now)
			snapshots = append(snapshots, snapshot)
			reasons = append(reasons, end.reason)
			ended = append(ended, entry)
		}
	}
	d.mu.Unlock()
	for _, warn := range warns {
		slog.Warn(fmt.Sprintf("a dump snapshot has been open for %s; every read on this node of a key rewritten since walks the versions it keeps, and the node's memory grows with every write until it ends", dumpAgeText(warn.half)),
			"id", dumpIDPrefix(warn.id), "user", warn.user)
	}
	d.finish(snapshots, reasons, ended)
}

// Close ends every pin with "node stopped", refuses later opens, and waits for the reads still
// using an ended pin's snapshot. It is the only call that waits, and the node runs it after its
// peer network is closed, so only store reads already running remain.
func (d *DumpPins) Close() {
	var snapshots []storage.KVSnapshot
	var reasons []endReason
	var ended []*dumpPinEndedLog
	now := d.cfg.Now()
	d.mu.Lock()
	d.closed = true
	for _, pin := range d.pins {
		snapshot, entry := d.endLocked(pin, dumpPinEnd{reason: endStopped}, now)
		snapshots = append(snapshots, snapshot)
		reasons = append(reasons, endStopped)
		ended = append(ended, entry)
	}
	waits := make([]chan struct{}, 0, len(d.draining))
	for pin := range d.draining {
		if pin.drained == nil {
			pin.drained = make(chan struct{})
		}
		waits = append(waits, pin.drained)
	}
	d.mu.Unlock()
	d.finish(snapshots, reasons, ended)
	for _, drained := range waits {
		<-drained
	}
}

// databaseName is db's name for a refusal, or its id when this node no longer knows it.
func (d *DumpPins) databaseName(db uint64) string {
	if name, found := d.cfg.Database(db); found {
		return name
	}
	return fmt.Sprintf("%d", db)
}

// pinnedSnapshot is a pin's snapshot lent to one read: Discard does nothing, because the pin's
// release discards it once no read uses it.
type pinnedSnapshot struct {
	storage.KVSnapshot
	// wall is the pin's open on the wall clock, the moment an expire time is judged at.
	wall int64
}

// Get reads through the pin's transaction.
func (s pinnedSnapshot) Get(key []byte) ([]byte, error) {
	if hook := dumpPinBeforeRead.Load(); hook != nil {
		(*hook)()
	}
	return s.KVSnapshot.Get(key)
}

// Discard is a no-op: the pin owns the transaction.
func (pinnedSnapshot) Discard() {}

// dumpIDPrefix is the session id as the texts print it, its first 8 hex digits.
func dumpIDPrefix(id [16]byte) string {
	return fmt.Sprintf("%x", id[:4])
}

// dumpAgeText formats a duration for the half-age warning: 15 min, 2 s, or the rounded string.
func dumpAgeText(d time.Duration) string {
	switch {
	case d >= time.Minute && d%time.Minute == 0:
		return fmt.Sprintf("%d min", int64(d/time.Minute))
	case d >= time.Second && d%time.Second == 0:
		return fmt.Sprintf("%d s", int64(d/time.Second))
	default:
		return d.Round(time.Second).String()
	}
}

// dumpPinEnded is the one wording of a read, keepalive or close through a pin that is not
// held, so the entry, the owner and keepalive word it alike.
func dumpPinEnded(node string, id [16]byte, end dumpPinEnd) *cluster.Error {
	var reason, fix string
	switch end.reason {
	case endMaxAge:
		reason = fmt.Sprintf("it reached its maximum age of %d s (query.dump_snapshot_max_age_seconds)", int64(end.maxAge/time.Second))
		fix = "; if the dump needs longer, raise query.dump_snapshot_max_age_seconds on every node, knowing that each extra minute keeps one more minute of overwritten and deleted values on disk, and their timestamps in memory, until the dump ends"
	case endWrites:
		reason = fmt.Sprintf("node %s committed more than %d writes since the snapshot was taken (query.dump_snapshot_max_writes)", node, end.maxWrites)
		fix = fmt.Sprintf("; every write a node commits while a snapshot is held keeps about 32 bytes of its memory until it restarts, and this bound caps that. Run the dump when the node is less busy, or raise query.dump_snapshot_max_writes on %s", node)
	case endIdle:
		reason = fmt.Sprintf("it had no call for %d s (query.dump_snapshot_idle_seconds)", int64(end.idle/time.Second))
		fix = fmt.Sprintf("; a dump keeps its snapshot alive by itself, so this means the dump stopped or could not reach %s", node)
	case endClosed:
		reason = "it was closed"
	case endEpoch:
		reason = fmt.Sprintf("the cluster changed while the dump ran (epoch %d to %d: a node joined, left or failed over), so a slot may now be read from a node that was not its owner when the snapshot was taken", end.epoch, end.nowEpoch)
		fix = "; if the cluster keeps changing, wait until 'nodes' shows it settled"
	case endReleased:
		reason = fmt.Sprintf(`a slot on node %s left a hold or was reset after the snapshot was taken (the last was slot %d of database "%s"), so the snapshot may miss writes to it`, node, end.slot, end.dbName)
	case endStopped:
		reason = fmt.Sprintf("node %s stopped", node)
		fix = "; send the dump's calls to a member that was in the cluster when it began ('nodes' lists them)"
	default:
		reason = fmt.Sprintf("node %s holds no snapshot with this id: it restarted since the dump began, it joined after the dump began, or the snapshot ended long ago", node)
		fix = "; send the dump's calls to a member that was in the cluster when it began ('nodes' lists them)"
	}
	return &cluster.Error{Code: cluster.CodeSnapshotEnded, Message: cluster.CodeSnapshotEnded.Text(cluster.CondSnapshotEnded, map[string]string{
		"id": dumpIDPrefix(id), "node": node, "reason": reason, "fix": fix,
	})}
}

// newDumpPins builds the node's dump snapshot registry. The clean check touches each owned pair
// first, as every read does before its gate (Node.listSlots): a pair no read or write has touched
// since the node started has no flags yet, and only the touch marks it served.
func (n *Node) newDumpPins() *DumpPins {
	return NewDumpPins(DumpPinsConfig{
		Self:      n.cfg.NodeID,
		KV:        n.stores,
		Versions:  n.stores,
		Committed: n.topology.Committed,
		Settled:   n.handoffApplied,
		Released:  n.pairs.Released,
		Owned: func(db uint64, fn func(slot uint16) bool) {
			owned := ownedSlots(n.topology, db)
			for slot := uint16(0); slot < storage.SlotCount; slot++ {
				if owned.Has(slot) && !fn(slot) {
					return
				}
			}
		},
		Clean: func(db uint64, slot uint16) bool {
			info, found := n.topology.Database(db)
			if !found {
				return false
			}
			n.own.Acquire(slot, db)
			return n.readGate.slotIsClean(n.topology.Table(), info.RF, n.cfg.NodeID, db, slot)
		},
		Database: n.topology.DatabaseName,
		Options:  func() DumpPinOptions { return dumpPinOptionsWithDefaults(n.cfg.DumpSnapshots) },
		Now:      time.Now,
	})
}
