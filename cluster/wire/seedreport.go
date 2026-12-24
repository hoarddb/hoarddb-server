package wire

import (
	"context"
	"errors"
	"fmt"
	"math/bits"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// reportTick is how often Run looks for a state_seq change and a due batch.
const reportTick = 250 * time.Millisecond

// reportInterval is how old the oldest pending bit of a database is when the database is
// due, and so how long a bit waits for its flush, at most one reportTick more. A due
// database sends every pending bit in one SEEDED and one RETIRE: the body is the whole
// 1,024-byte bitmap however few bits it carries. Age is the only rule. A count rule (due at
// 64 pending bits) made a seeding node due at every pass, 33 to 40 SEEDED per node in the
// four seconds after a create database on a slow disk, and each was a Raft log append the
// lease rounds waited behind (BUG-0808, BUG-0899). By age a node sends at most one SEEDED
// and one RETIRE per database per interval, because the bits noted after a flush are first
// due an interval later, and a bit waits less than the 2 s and one pass it could before.
const reportInterval = time.Second

// seedReportDeps is everything the reporter needs from its node; tests fill it with fakes.
type seedReportDeps struct {
	Self      string
	Committed func() cluster.ClusterState
	Record    func(slot uint16, db uint64) (state uint8, found bool)  // Reconciler.Record, State only
	Records   func(visit func(slot uint16, db uint64, state uint8))   // Reconciler.Records
	Send      func(ctx context.Context, kind byte, body []byte) error // Node.propose, result dropped
	OnError   func(error)
	Now       func() time.Time
	// Passes counts the reconcile passes the node's seeding driver has finished; nil counts none.
	// A pass writes the records of a joiner's pairs without moving state_seq, so a change here is a
	// reason to derive again.
	Passes func() int64
	// Hold stops Run from deriving and sending bits (ClusterOptions.HoldSeedReports); Clear
	// is not Run's and still sends.
	Hold bool
}

// dbPending is the candidate bits of one database. It exists only while a bit is
// pending, so an idle database costs the reporter nothing.
type dbPending struct {
	set     []byte
	clear   []byte
	pending int
	first   time.Time // when the oldest unsent bit was noted
}

// seedReporter batches the seed bits this node reports through the relay. Run is its one
// goroutine per node; the methods below are also callable on their own, which the tests do.
type seedReporter struct {
	deps seedReportDeps

	// sendSlot serialises Flush and Clear, so a Clear waits for a batch in flight and a
	// batch never carries a bit a Clear is committing. It is held across the proposal, and
	// a proposal is bounded by relayCallTimeout, so it is never held longer than that. It
	// is a one-slot channel and not a sync.Mutex so a waiter can give up with its context.
	sendSlot chan struct{}

	// paused stops Run deriving and sending bits until it is cleared (Node.HoldSeedReports), so
	// a test can hold one node's reports while the others report; Clear still sends.
	paused atomic.Bool

	// rescan asks Run to derive every candidate at its next tick (Rescan).
	rescan atomic.Bool

	// mu guards the maps below and is never held across a call into deps.
	mu   sync.Mutex
	dbs  map[uint64]*dbPending
	done map[reconcileKey]struct{}
	// deleted holds the pairs whose range the gate deleted out of the target set and whose
	// RETIRE has not committed (NoteDeleted). A retired record outside it is intact, so its
	// queued clear is not proposed (BUG-0842 path 2).
	deleted map[reconcileKey]struct{}
}

// newSeedReporter returns a reporter with nothing pending.
func newSeedReporter(deps seedReportDeps) *seedReporter {
	return &seedReporter{
		deps:     deps,
		sendSlot: make(chan struct{}, 1),
		dbs:      make(map[uint64]*dbPending),
		done:     make(map[reconcileKey]struct{}),
		deleted:  make(map[reconcileKey]struct{}),
	}
}

// Run derives the candidates from the records at every state_seq change, the first tick
// included (the boot pass), and flushes what is due. It returns when ctx is done. A held
// reporter only waits, so the node still owns a reporter for Clear.
//
// state_seq alone is not enough to know when to look. The seeding driver reacts to the same
// state_seq change in its own goroutine and writes a joiner's records after this goroutine has
// looked, and a pair's record that is ready at once is never seen seeding. With no other member
// committing, nothing then moved state_seq again and the joiner held every pair with no committed
// bit, asking for its activation until it was refused forever. So a finished driver pass and a
// Rescan are reasons to derive too.
func (r *seedReporter) Run(ctx context.Context) {
	if r.deps.Hold {
		<-ctx.Done()
		return
	}
	ticker := time.NewTicker(reportTick)
	defer ticker.Stop()
	lastSeq := int64(-1)
	lastPasses := int64(-1)
	seeding := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		if r.paused.Load() {
			lastSeq = -1 // the first tick after the pause derives every candidate again
			continue
		}
		// A seed finishes between commits: its record turns ready after the pass that
		// followed the last state_seq change, and with nothing else committing nothing
		// would note its bit. So while any record is still seeding the scan repeats.
		rescan := r.rescan.Swap(false)
		passes := r.passCount()
		if seq := r.deps.Committed().StateSeq; seq != lastSeq || passes != lastPasses || seeding || rescan {
			lastSeq, lastPasses = seq, passes
			seeding = r.Reconcile()
		}
		r.Flush(ctx)
	}
}

// passCount is the driver's finished passes, 0 when the node gave no counter.
func (r *seedReporter) passCount() int64 {
	if r.deps.Passes == nil {
		return 0
	}
	return r.deps.Passes()
}

// Rescan makes Run derive every candidate again at its next tick. A joiner that holds all its
// pairs ready and is refused its activation for lack of committed bits calls it, so a report
// lost by any cause is made again, at most once per activation ask.
func (r *seedReporter) Rescan() { r.rescan.Store(true) }

// Note records one candidate bit for a database; it never sends.
func (r *seedReporter) Note(db uint64, slot uint16, clear bool) {
	now := r.deps.Now()
	r.mu.Lock()
	err := r.addLocked(db, slot, clear, now)
	r.mu.Unlock()
	if err != nil {
		r.deps.OnError(fmt.Errorf("noting seed bit %d of database %d: %w", slot, db, err))
	}
}

// NoteDeleted is the gate's note of a pair whose range it deleted out of the target set: the one
// retired record whose bit a clear may drop. It records the deletion and notes the clear.
func (r *seedReporter) NoteDeleted(db uint64, slot uint16) {
	r.mu.Lock()
	r.deleted[reconcileKey{slot, db}] = struct{}{}
	r.mu.Unlock()
	r.Note(db, slot, true)
}

// gateDeleted reports whether the gate deleted the pair's range (NoteDeleted) and its RETIRE has
// not committed.
func (r *seedReporter) gateDeleted(db uint64, slot uint16) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	_, deleted := r.deleted[reconcileKey{slot, db}]
	return deleted
}

// addLocked ORs one bit into the matching mask. The caller holds r.mu.
func (r *seedReporter) addLocked(db uint64, slot uint16, clear bool, first time.Time) error {
	p := r.dbs[db]
	if p == nil {
		p = &dbPending{set: make([]byte, machine.BitmapBytes), clear: make([]byte, machine.BitmapBytes)}
	}
	mask := p.set
	if clear {
		mask = p.clear
	}
	on, err := machine.Bit(mask, slot)
	if err != nil {
		return err
	}
	if on {
		return nil
	}
	if err := machine.Set(mask, slot); err != nil {
		return err
	}
	if p.pending == 0 || first.Before(p.first) {
		p.first = first
	}
	p.pending++
	r.dbs[db] = p
	return nil
}

// lockSend takes the send slot, or returns the context's error when ctx ends first.
func (r *seedReporter) lockSend(ctx context.Context) error {
	select {
	case r.sendSlot <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// unlockSend gives the send slot back; only the holder calls it.
func (r *seedReporter) unlockSend() { <-r.sendSlot }

// Clear is the reseed hook: it commits a clear of one bit before the reseed resets the pair.
// One relayCallTimeout, started here, bounds the whole call, the wait for a batch in flight
// included, so a reseed with no leader gives up in seconds and not behind a stuck batch.
func (r *seedReporter) Clear(ctx context.Context, db uint64, slot uint16) error {
	callCtx, cancel := context.WithTimeout(ctx, relayCallTimeout)
	defer cancel()
	if err := r.lockSend(callCtx); err != nil {
		return fmt.Errorf("clearing seed bit %d of database %d: the reseed waited %v for the reporter's in-flight batch and gave up (%w); the cluster has no leader or the leader is slow, and the reseed retries on the next catch-up", slot, db, relayCallTimeout, err)
	}
	defer r.unlockSend()
	state := r.deps.Committed()
	if !committedBit(state, r.deps.Self, db, slot) {
		return nil
	}
	incarnation, known := ownIncarnation(state, r.deps.Self)
	if !known {
		return fmt.Errorf("clearing seed bit %d of database %d: %s is not a member of the committed cluster state, so it has no bit to clear", slot, db, r.deps.Self)
	}
	body, err := r.body(incarnation, db, []uint16{slot})
	if err != nil {
		return fmt.Errorf("clearing seed bit %d of database %d: %w", slot, db, err)
	}
	if err := r.deps.Send(callCtx, cluster.CommandRetire, body); err != nil {
		return fmt.Errorf("clearing seed bit %d of database %d before the reseed: %w", slot, db, err)
	}
	return nil
}

// Reconcile notes the candidates that both directions of the records imply, and reports
// whether any record of a known database is still seeding, so that its bit may come later.
func (r *seedReporter) Reconcile() (seeding bool) {
	state := r.deps.Committed()
	known := make(map[int64]struct{}, len(state.Databases))
	for _, database := range state.Databases {
		known[database.ID] = struct{}{}
	}
	r.deps.Records(func(slot uint16, db uint64, recordState uint8) {
		if _, ok := known[int64(db)]; !ok {
			return
		}
		bit := committedBit(state, r.deps.Self, db, slot)
		if recordState == machine.SeedSeeding {
			seeding = true
		}
		switch {
		case recordState == machine.SeedReady && !bit:
			r.Note(db, slot, false)
		case recordState == machine.SeedSeeding && bit:
			r.Note(db, slot, true)
		}
	})
	return seeding
}

// Flush sends every database whose batch is due.
func (r *seedReporter) Flush(ctx context.Context) {
	if err := r.lockSend(ctx); err != nil {
		return // ctx ended, so Run is stopping; the candidates stay for a later Flush
	}
	defer r.unlockSend()
	state := r.deps.Committed()
	known := make(map[int64]struct{}, len(state.Databases))
	for _, database := range state.Databases {
		known[database.ID] = struct{}{}
	}
	for _, db := range r.pendingDatabases() {
		_, live := known[int64(db)]
		r.flushBatch(ctx, db, live)
	}
}

// pendingDatabases lists the databases with a bit pending, in a stable order.
func (r *seedReporter) pendingDatabases() []uint64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	ids := make([]uint64, 0, len(r.dbs))
	for db := range r.dbs {
		ids = append(ids, db)
	}
	slices.Sort(ids)
	return ids
}

// reportBatch is the candidates one send took out of the masks.
type reportBatch struct {
	set, clear []uint16
	first      time.Time
}

// takeBatch removes every candidate of db when the database is due, and reports whether it
// took any. A database that is gone loses all its candidates.
func (r *seedReporter) takeBatch(db uint64, live bool) (reportBatch, bool) {
	now := r.deps.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	p := r.dbs[db]
	if p == nil {
		return reportBatch{}, false
	}
	if !live {
		delete(r.dbs, db)
		for key := range r.deleted {
			if key.db == db {
				delete(r.deleted, key)
			}
		}
		return reportBatch{}, false
	}
	if now.Sub(p.first) < reportInterval {
		return reportBatch{}, false
	}
	delete(r.dbs, db)
	return reportBatch{set: maskSlots(p.set), clear: maskSlots(p.clear), first: p.first}, true
}

// maskSlots lists the set bits of mask, lowest slot first.
func maskSlots(mask []byte) []uint16 {
	var slots []uint16
	for i, b := range mask {
		for b != 0 {
			bit := bits.TrailingZeros8(b)
			slots = append(slots, uint16(i*8+bit))
			b &^= 1 << bit
		}
	}
	return slots
}

// restore puts a batch back after a send error, so the next Flush sends it again.
func (r *seedReporter) restore(db uint64, set, clear []uint16, first time.Time) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, slot := range set {
		r.restoreBit(db, slot, false, first)
	}
	for _, slot := range clear {
		r.restoreBit(db, slot, true, first)
	}
}

// restoreBit re-adds a slot that came out of a mask a moment ago. A refusal here would
// mean the slot was never valid, and it could not have been taken.
func (r *seedReporter) restoreBit(db uint64, slot uint16, clear bool, first time.Time) {
	if err := r.addLocked(db, slot, clear, first); err != nil {
		r.deps.OnError(fmt.Errorf("restoring seed bit %d of database %d: %w", slot, db, err))
	}
}

// errStaleLife is why a batch was not sent: the member row changed incarnation between the read
// the report is stamped from and the send, so the report would describe a life the cluster no
// longer counts.
var errStaleLife = errors.New("the member's incarnation moved while the report was being sent")

// ownIncarnation is the incarnation of the node's own committed member row, the one a seed report
// is stamped with. It is the row's and not the process's: a restarted member runs at a newer
// incarnation than its row, and the row is what a replace or a return of the identity moves.
func ownIncarnation(state cluster.ClusterState, self string) (int64, bool) {
	member, known := reconcileMember(state, self)
	return member.Incarnation, known
}

// flushBatch takes and sends every pending bit of db when it is due: at most one SEEDED and
// one RETIRE. The caller holds the send slot. The incarnation both bodies carry comes from one
// read of the committed state, taken before the bits are derived, so the pair describes one life
// (the lesson of BUG-0936: a stamp from two reads can mix two lives). A batch whose life ended
// before or during the send is dropped and derived again from the records and the state now.
func (r *seedReporter) flushBatch(ctx context.Context, db uint64, live bool) {
	batch, took := r.takeBatch(db, live)
	if !took {
		return
	}
	incarnation, known := ownIncarnation(r.deps.Committed(), r.deps.Self)
	if !known {
		r.deps.OnError(fmt.Errorf("reporting seed bits of database %d: %s is not in the committed member list, so there is no incarnation to report under; the bits are derived again once it is", db, r.deps.Self))
		return
	}
	// The bits are derived from the records now, after the masks were released: the
	// reconciler calls Note while it holds its own lock, so r.mu must not wait on it.
	var seeded, retire, retired []uint16
	for _, slot := range batch.set {
		if state, found := r.deps.Record(slot, db); found && state == machine.SeedReady {
			seeded = append(seeded, slot)
		}
	}
	for _, slot := range batch.clear {
		state, found := r.deps.Record(slot, db)
		if found && (state == machine.SeedReady || state == machine.SeedRetiring) {
			continue
		}
		if found && state == machine.SeedRetired && !r.gateDeleted(db, slot) {
			// Retired with its range whole: the clear was queued while the record was seeding, and
			// it has since turned ready, served, and been taken out of the copy set. It may hold
			// acknowledged writes no copy has, so its bit stays until the gate deletes the range
			// (BUG-0842 path 2). RetiredIntact is not the evidence: it reads false after a restart
			// below cluster version 8.
			continue
		}
		retire = append(retire, slot)
		if found && state == machine.SeedRetired {
			retired = append(retired, slot)
		}
	}
	if len(seeded) > 0 {
		keep, err := r.propose(ctx, cluster.CommandSeeded, db, incarnation, seeded)
		if r.staleLife(err) {
			return
		}
		if keep {
			r.restore(db, seeded, retire, batch.first)
			r.deps.OnError(err)
			return
		}
		if err != nil {
			r.deps.OnError(err)
		}
	}
	if len(retire) > 0 {
		keep, err := r.propose(ctx, cluster.CommandRetire, db, incarnation, retire)
		if r.staleLife(err) {
			return
		}
		if keep {
			r.restore(db, nil, retire, batch.first)
			r.deps.OnError(err)
			return
		}
		if err != nil {
			r.deps.OnError(err)
		} else {
			r.markDone(db, retired)
		}
	}
}

// staleLife handles a send that was cut short because the report's life ended: either the
// re-check before the send saw the row at another incarnation (errStaleLife), or the state
// machine refused the report as a stale seed report (CONFLICT; no other refusal of these two
// commands is a CONFLICT). The batch is not sent again: it was built for a life that is over.
// The candidates are derived again from the records and the state as they are now, and the next
// flush sends them under the incarnation the row holds. It reports whether err was that case.
func (r *seedReporter) staleLife(err error) bool {
	if err == nil {
		return false
	}
	var refusal *cluster.Error
	conflict := errors.As(err, &refusal) && refusal.Code == cluster.CodeConflict
	if !conflict && !errors.Is(err, errStaleLife) {
		return false
	}
	r.deps.OnError(err)
	r.Reconcile()
	return true
}

// propose sends one SEEDED or RETIRE for slots under its own relayCallTimeout, so a stuck
// proposal gives up and the send slot is free again. keep is true when the error is not a
// refusal, so the bits stay candidates; a refusal means the leader read the bits and
// said no, and sending them again would be refused again. incarnation is the one the batch was
// stamped with; it is checked against the committed row again right before the send.
func (r *seedReporter) propose(ctx context.Context, kind byte, db uint64, incarnation int64, slots []uint16) (keep bool, err error) {
	body, err := r.body(incarnation, db, slots)
	if err != nil {
		return false, fmt.Errorf("building the seed report for database %d: %w", db, err)
	}
	if now, known := ownIncarnation(r.deps.Committed(), r.deps.Self); !known || now != incarnation {
		return false, fmt.Errorf("reporting %d seed bits of database %d: built for incarnation %d and %s is at %d now: %w", len(slots), db, incarnation, r.deps.Self, now, errStaleLife)
	}
	sendCtx, cancel := context.WithTimeout(ctx, relayCallTimeout)
	defer cancel()
	if err := r.deps.Send(sendCtx, kind, body); err != nil {
		var refusal *cluster.Error
		return !errors.As(err, &refusal), fmt.Errorf("reporting %d seed bits of database %d: %w", len(slots), db, err)
	}
	return false, nil
}

// body is the SEEDED or RETIRE body that names slots.
func (r *seedReporter) body(incarnation int64, db uint64, slots []uint16) ([]byte, error) {
	mask := make([]byte, machine.BitmapBytes)
	for _, slot := range slots {
		if err := machine.Set(mask, slot); err != nil {
			return nil, err
		}
	}
	return cluster.SeedBitmapBody(r.deps.Self, incarnation, int64(db), mask), nil
}

// markDone remembers the slots whose RETIRE committed for the gate.
func (r *seedReporter) markDone(db uint64, slots []uint16) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, slot := range slots {
		r.done[reconcileKey{slot, db}] = struct{}{}
		delete(r.deleted, reconcileKey{slot, db})
	}
}

// RetireDone reports true once, after the RETIRE of that slot has committed.
func (r *seedReporter) RetireDone(db uint64, slot uint16) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := reconcileKey{slot, db}
	_, ok := r.done[key]
	delete(r.done, key)
	return ok
}

// committedBit reports this node's committed bit for a slot; a database with no row has every bit clear.
func committedBit(state cluster.ClusterState, node string, db uint64, slot uint16) bool {
	for _, row := range state.SeedBitmaps {
		if row.Node == node && row.DBID == int64(db) {
			on, err := machine.Bit(row.Bits, slot)
			return err == nil && on
		}
	}
	return false
}

// Records visits every seed record the node holds on disk. The visit runs under the
// reconciler's lock, so it must not call back into the reconciler.
func (r *Reconciler) Records(visit func(slot uint16, db uint64, state uint8)) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for key, p := range r.pairs {
		if p.present {
			visit(key.slot, key.db, p.disk.State)
		}
	}
}
