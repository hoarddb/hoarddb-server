package wire

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/bootclock"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The kind bytes of conventions 6.1 that the barrier handlers check. HANDOFF_STOPPED is
// transport.KindHandoffStopped; the others have no constant there.
const (
	kindHandoffReq     byte = 0x05
	kindHandoffReady   byte = 0x06
	kindHandoffStopped byte = transport.KindHandoffStopped
	kindPositionQuery  byte = 0x12
	kindPositionReply  byte = 0x13
	// kindPositionBatchQuery and kindPositionBatchReply are POSITION_BATCH_QUERY and
	// POSITION_BATCH_REPLY: one database's positions for many slots in one call (BUG-0973).
	kindPositionBatchQuery byte = transport.KindPositionBatchQuery
	kindPositionBatchReply byte = transport.KindPositionBatchReply
)

// defaultHandoffRetry is replication.handoff_retry_ms.
const defaultHandoffRetry = 200 * time.Millisecond

// HandoffLink sends the barrier messages and the position query on the data channel.
// One call is one message: the Handoff has already grouped the slots of one database
// for one peer into the message's bitmap.
type HandoffLink interface {
	// SendHandoffReq sends one HANDOFF_REQ for database db to peer.
	SendHandoffReq(ctx context.Context, peer string, db uint64, msg HandoffReq) error
	// SendHandoffStopped sends one HANDOFF_STOPPED for database db to peer.
	SendHandoffStopped(ctx context.Context, peer string, db uint64, msg HandoffStopped) error
	// SendHandoffReady sends one HANDOFF_READY for database db to peer.
	SendHandoffReady(ctx context.Context, peer string, db uint64, msg HandoffReady) error
	// QueryPosition asks peer for its own record of one pair (POSITION_QUERY) and
	// waits for the POSITION_REPLY. It returns an error when the peer does not answer.
	QueryPosition(ctx context.Context, peer string, query PositionQuery) (PositionReply, error)
	// QueryPositions asks peer for its own record of each listed slot of database db in one
	// POSITION_BATCH_QUERY (slots ascending, no repeats) and returns the reply's entries. It
	// returns an error when the peer does not answer; the caller checks the entries name exactly
	// the slots asked (matchPositionBatch).
	QueryPositions(ctx context.Context, peer string, db uint64, slots []uint16) ([]PositionBatchEntry, error)
}

// PairPositions is what members answered for one pair's position, by member id.
type PairPositions map[string]PositionReply

// HandoffCatchUp is the replicator's catch-up half. *Replicator implements it.
type HandoffCatchUp interface {
	// CatchUpKnowing brings this node's copy of the pair to the source's tail. known holds the
	// positions the caller already has for the pair, nil when it has none: each was asked after the
	// pair's old owner was proved stopped, for the hold the caller is advancing now. The catch-up
	// asks the members known does not name, and asks every member again before it reads from one
	// (BUG-1049).
	CatchUpKnowing(ctx context.Context, slot uint16, db uint64, known PairPositions) error
	// IsCurrent reports whether the last completed catch-up marked the pair current.
	IsCurrent(slot uint16, db uint64) bool
}

// HandoffDrain latches the drain a HANDOFF_READY covers. *Replicator implements it.
type HandoffDrain interface {
	// NoteDrained records that every position up to upTo is drained.
	NoteDrained(slot uint16, db uint64, upTo cluster.Position)
}

// HandoffConfig is the collaborators of a Handoff.
type HandoffConfig struct {
	// Self is this node's id.
	Self string
	// Pairs is the pair state the write path shares: the Handoff sets and clears its
	// sending, awaiting and stopProved bits, always under the pair's lock.
	Pairs *cluster.PairSet
	// Link sends the barrier messages.
	Link HandoffLink
	// CatchUp is the replicator's catch-up.
	CatchUp HandoffCatchUp
	// Drain receives the drain latch of a HANDOFF_READY.
	Drain HandoffDrain
	// Clock is the monotonic clock the lease bound is measured on.
	Clock machine.Clock
	// Ready reports whether this node's own copy of the pair is ready (conv section 12);
	// nil means always. It decides whether this node's own record counts as an answer to
	// its own position query.
	Ready func(slot uint16, db uint64) bool
	// Retry is replication.handoff_retry_ms; 0 takes 200 ms. A caller whose deadline is
	// not longer than this does not wait for an unreachable old owner.
	Retry time.Duration
	// Opened, when set, is called once for a pair that became this node's to order by a move
	// (a restart hold does not count), after the pair's lock is released and with the Handoff's
	// lock held, so it must not wait for I/O. The node uses it to queue the pair's tail for the
	// copies (BUG-0746).
	Opened func(slot uint16, db uint64)
	// Restarted says a previous process of this node had joined a cluster (BUG-0743). A
	// barrier its replayed epochs open inside the stop bound after boot is described as the
	// restart hold it is, not as a handoff someone could still be running.
	Restarted bool
	// Deferred reports whether the boot replay of this node's own pair has not finished
	// (BUG-0760): its log holds acknowledged records above its applied position, so that
	// position is neither counted as an answer nor sent in a HANDOFF_READY. Nil means never.
	Deferred func(slot uint16, db uint64) bool
	// ClusterVersion reports the committed cluster version. HANDOFF_READY carries a position per pair
	// only when it reaches cluster.FeatureReadyPositions (BUG-1057 part 2); nil means the old form, so
	// a Handoff built without it behaves as before the feature.
	ClusterVersion func() uint8
	// Wake, when set, asks the node's supervisor to run its next step now instead of at its next
	// heartbeat. The first caller parked on an awaiting hold calls it (at most every handoffWakeEvery), so
	// the pair is advanced at once and a first read after a restart does not wait a heartbeat for
	// the Tick that asks the copies for their positions (BUG-0959). It must not block and must take
	// no lock: it runs under h.mu (wakeLocked).
	Wake func()
	// Barrier, when set, makes the node's log durable through every entry its applied positions rest
	// on (the buffered window's barrier). It runs before a position is sent in a HANDOFF_READY or
	// claimed by a catch-up, and a failure sends or claims nothing. Nil means every entry is already
	// durable when it is applied.
	Barrier func() error
}

// handoffWakeEvery is the least time between two wakes Hold asks of the supervisor. A reader that
// touches one new pair after another parks on each, and every wake runs a whole step; this keeps
// a burst of them to the cost of one step per 5 ms, never one per read. A wake that falls inside
// the interval is not dropped: it is asked when the interval ends, so no parked caller is left
// to wait for the heartbeat.
const handoffWakeEvery = 5 * time.Millisecond

// HeldRequest is one operation a hold parks (write path section 8, conventions section 8
// check 2). It carries no position.
type HeldRequest struct {
	Slot uint16
	DB   uint64
	// RequestID is kept exactly as the client sent it: the new owner dedupes a retry by it.
	RequestID [16]byte
	// Body is the operation, kept for the forwarding path.
	Body []byte
	// Read says the operation is a read.
	Read bool
	// PeerReachable says the other node of the barrier answers; it only matters to a read
	// at the awaiting side.
	PeerReachable bool
	// Deadline is the caller's remaining budget; 0 means none.
	Deadline time.Duration
}

// HoldRelease says where a parked operation goes when its hold ends. The parked caller
// is the only one who acts on it: the Handoff never forwards or answers a held operation
// itself, so a held read cannot be answered twice.
type HoldRelease struct {
	// Owner is the node that owns the pair now, empty when no member does.
	Owner string
	// Local says the owner is this node: the caller re-enters the ordinary path here.
	// Otherwise the caller forwards to Owner with the same request id.
	Local bool
}

// holdWaiter is one parked caller. rel is written before done is closed.
type holdWaiter struct {
	done chan struct{}
	rel  HoldRelease
	// dropped says the pair's database was no longer in the committed state when the hold
	// ended: the release carries no owner because the database left, not because every copy
	// of the slot is down. The copies at release time cannot answer for it either way, so the
	// answer is decided there and kept with the waiter (BUG-1006).
	dropped bool
}

// handoffPair is the barrier wiring state of one (slot, database) pair, kept only while
// a barrier is open for it or a READY it sent can still be asked for again. It is one
// value per moved pair: nothing in it is per bucket.
type handoffPair struct {
	barrier machine.BarrierPair
	rf      int
	// fromEpoch is the epoch before the commit that opened the barrier.
	fromEpoch uint64
	// gen counts the epochs fed to the pair, so a slow catch-up or position query that
	// finishes after a further epoch change is dropped.
	gen uint64
	// oldCopies are the members of the copy set at fromEpoch that were live then and are live
	// now, and oldDown the ones committed down (or dead) at fromEpoch or now: the copy-set rule
	// covers both, so neither is asked again as a holder outside the
	// copy set. A member down at fromEpoch holds nothing that epoch ordered, so its record never
	// answers for it, this node's own included (BUG-0926).
	oldCopies   []string
	oldDown     []string
	copiesKnown bool
	// leftDown are the members the hold would list in oldDown that are holders outside the copy
	// set instead: today's copy set leaves them out and their committed SEEDED bit for the pair is
	// still set, so what they hold may be the only copy of an acknowledged write. The holders'
	// rule covers them, in whichever epoch they were committed down: Target keeps the hold until
	// they answer or are declared dead (BUG-0834, BUG-1194). The one exception is orderer.
	leftDown []string
	// orderer is the owner at fromEpoch when it is another node, the hold can name the epochs it
	// missed, and that owner was live when the hold opened; a hold reopened in place by a further
	// epoch keeps it. It ordered every write a member of leftDown could hold as its copy, so at
	// replication factor 2 and above its answer as a ready copy covers them and they go back
	// under the copy-set rule (BUG-1194). An answer as evidence only covers nothing.
	orderer string
	// predecessor is the owner at fromEpoch when it is another node: it ordered every write of
	// that epoch, a degraded one held by it alone included, so while it is live its answer is
	// required whatever the quorum count says (BUG-0926).
	predecessor string
	// everyCopy says this node cannot name the epochs it missed (a restart hold, an epoch gap
	// in what it was fed, or a hold still open when a further epoch committed): any live old copy may have ordered a write only it holds, so every one
	// must answer, and this node's own record is evidence but never an answer (BUG-0926).
	everyCopy bool
	// owedSending says a further epoch turned an awaiting hold that had not settled into this
	// node's sending hold: its record still lacks what the copies it waited for may hold, so while
	// the sending hold lasts it answers a POSITION_QUERY as evidence only, and owedCopies and
	// owedDown (the copies that hold still waited for) come back into the rule if the pair returns
	// to it before the new owner's READY.
	owedSending          bool
	owedCopies, owedDown []string
	// target is the highest position the old copy set reported.
	target      cluster.Position
	targetKnown bool
	// caughtUp says a catch-up finished since the old owner was proved stopped.
	caughtUp bool
	// ownNotReady says the last catch-up left the pair behind while this node's own copy of it takes
	// no record yet: the hold waits for the pair's seed, and the log line says so (BUG-1048).
	ownNotReady bool
	// seedRecheckAt is the boot-clock time before which the catch-up of a pair that waits for its
	// seed is not repeated (BUG-1032, cause 3). Meaningful only while ownNotReady.
	seedRecheckAt time.Duration
	// restartWindow says the barrier opened inside the stop bound after this process booted.
	restartWindow bool
	// restartHold says RestartHold opened this barrier: it counts toward the restart wave the
	// open and release log lines report (BUG-0987).
	restartHold bool
	// waiters are the parked callers, one per entry of barrier.Held, in the same order.
	waiters []*holdWaiter
	// opened says Opened was called for this pair.
	opened bool
	// demandedAt is the boot-clock time a caller last found the pair held (a refusal, a parked
	// operation), and demanded says it ever did. Tick advances demanded pairs first (BUG-0973).
	demandedAt time.Duration
	demanded   bool
}

// Handoff wires the primary-handoff barrier (write path section 8) to the pair state, the
// replicator and the data channel. It holds one machine.BarrierPair per pair that is in a
// barrier, steers it per (peer, database), and parks operations the hold refuses.
//
// Cost: one entry per pair this node moves in or out of, freed when the barrier ends and
// the next epoch arrives; a bucket adds nothing, and there is no goroutine, no timer and
// no file descriptor: the caller drives Tick every handoff_retry_ms. A membership change
// is O(slots x databases) to scan, never O(buckets).
//
// Lock order: the Handoff's lock, then a pair's lock, then targetMu. The write path takes
// a pair lock and may call the Handoff only through CachedTarget, which takes targetMu
// alone; every other method takes the Handoff's lock and must not be called under a pair
// lock (BUG-0744).
type Handoff struct {
	cfg HandoffConfig

	mu    sync.Mutex
	epoch uint64
	// applied is the last epoch OnEpoch finished feeding, 0 before the first. The gates read
	// it under the pair lock, where taking mu would invert the order (mu, then pair lock).
	applied atomic.Uint64
	table   *cluster.SlotTable
	rf      map[uint64]int
	// dbNames is the name of each database of the same committed state: the hold and handoff
	// refusals name the database the developer created, not its id (BUG-0789). One entry per
	// database, nothing per bucket.
	dbNames map[uint64]string
	// before is the table of the epoch before the current one, kept so a catch-up from a
	// copy that has not yet applied the change is still served (CATCHUP_REQ role check).
	before *cluster.SlotTable
	states map[string]cluster.MemberState
	// epochBound is step_down_ms + heartbeat_ms of the first state fed at the current epoch:
	// what the leases of the owners before that commit were granted under. stateBound is the
	// same sum in the latest state fed at the current epoch, which a settings change commits
	// without moving the epoch (BUG-0813). stopBound is the larger of the two.
	epochBound, stateBound time.Duration
	// lowered is the stop bound in force before the latest lowering of step_down_ms, and
	// loweredUntil is when (boot clock) leases granted under it are all over: the time the
	// lowering was fed plus lowered. A lease is as long as step_down_ms the holder had applied
	// when it accepted the grant, and the grant does not carry the value (BUG-0814).
	lowered, loweredUntil time.Duration
	// loweredSeq is the state_seq of the lowering the window is for and loweredFeed when it was fed;
	// loweredPending says the window has no end yet: no grantor is known to enforce G2 for
	// loweredSeq (alter-cluster-settings-spec.md 8.2, the anchor). A barrier opened while it is set
	// opens pending and is fed machine.BoundSettled when the anchor arrives.
	loweredSeq     int64
	loweredFeed    time.Duration
	loweredPending bool
	// anchorSeq and anchorAt are the latest grantor anchor (NoteGrantorApplied): the state_seq a
	// grantor had applied and when this node learned it, on the boot clock.
	anchorSeq int64
	anchorAt  time.Duration
	// fedSeq is the state_seq of the latest state fed (SawState).
	fedSeq int64
	// bootedAt is this process's start on the boot clock: the origin of the stop bound a
	// restarted owner waits (RestartHold).
	bootedAt time.Duration
	// parkedWrites is how many writes HoldWrite has parked on this node right now, across every
	// pair; it never exceeds maxParkedWrites (BUG-0988).
	parkedWrites int
	// loadedMarked says MarkLoaded ran. bornFrom is then the lowest database id this process
	// saw created: a database with an id at or above it was created after this node's own log
	// was applied, at an epoch this node applied, so no former process of the node ordered any of
	// its pairs and RestartHold leaves them to the ordinary rule (BUG-0987, BUG-0763 part 2).
	// Database ids are drawn from the committed NextDatabaseID, which only grows (cluster.applyCreateDatabase).
	// Kept in memory only: one word per node, nothing per database or bucket.
	loadedMarked bool
	bornFrom     uint64
	// restartWave is set from the first restart hold opened until a Tick finds none open:
	// restartWaveOpened counts the holds it opened and restartWaveAt is when it began, for the one
	// open and the one release log line (BUG-0987).
	restartWave       bool
	restartWaveOpened int
	restartWaveAt     time.Duration
	// awaitingHolds is how many pairs the last Tick found in an awaiting hold: owned by this node
	// and held until it has caught up to their copies. describe_node reads it without the lock
	// (BUG-1046). One word per node.
	awaitingHolds atomic.Int64
	// heldNoted is when a refusal on a held pair was last written to the log, so a client
	// retrying a hundred pairs a second writes one line, not a hundred (BUG-0974).
	heldNoted time.Time
	// wokeAt is when Hold last asked the supervisor to step (boot clock), 0 before the first;
	// wakePending is set while a deferred ask is waiting for the interval to end (wakeLocked).
	wokeAt      time.Duration
	wakePending bool
	// advanceAfter is the last pair a Tick advanced; the next Tick starts after it.
	advanceAfter   pairKey
	advanceStarted bool
	// demandAfter is the last demanded pair a Tick handed a worker; the next Tick starts the
	// demanded pairs after it, so demanded pairs whose copies never answer cannot keep the
	// workers from the ones demanded after them.
	demandAfter   pairKey
	demandStarted bool
	// degradedNoted is the epoch a database last logged a degraded target at.
	degradedNoted map[uint64]uint64
	// seeded is the committed SEEDED rows of the latest state fed. A RETIRE clears a member's
	// bit at a state_seq that moves no epoch, so it follows every state, not only an epoch
	// move. It is shared with the fed state and never written. deadAfter is that state's
	// dead_ms: how long a down member is still expected back with its data.
	seeded    []cluster.SeedBitmap
	deadAfter time.Duration
	// holderNoted is the epoch a database last logged a hold on, or an opening without, a
	// holder outside the copy set (BUG-0834).
	holderNoted map[holderNote]uint64
	pairs       map[pairKey]*handoffPair
	// targetMu guards targets, the targets CachedTarget serves. It is a leaf lock: the write
	// path asks for a target while it holds a pair's lock, so the answer cannot need h.mu
	// (BUG-0744). Writers hold h.mu and then targetMu, never the other way round.
	targetMu sync.Mutex
	targets  map[pairKey]publishedTarget
	// batchSent, batchLate, batchNotSent and batchFailed count the Tick's position batches, and batchLateSlots
	// the slots of the late and unsent ones, whose pairs asked the single query (BUG-0973 review F4).
	// lateNoted is when a late batch was last logged.
	batchSent, batchLate, batchNotSent, batchFailed, batchLateSlots atomic.Uint64
	lateNoted                                                       atomic.Int64
	// batchWait is how long the next Tick waits for its position batches: handoffBatchWait (also
	// when zero), raised after a late batch up to handoffBatchWaitMax (nextBatchWait). One word
	// per node.
	batchWait time.Duration
	// life ends the position batches a Tick gave up waiting for but left running (askBatch); Close
	// cancels it and waits for lateCalls. carry holds, per peer and database, the one batch call
	// that outlived its Tick or whose answer no Tick has used yet, and senders caps the calls to
	// one peer. All three are guarded by mu. One goroutine per carried call, so per peer and
	// database that is asked; never per bucket or per pair.
	life      context.Context
	endLife   context.CancelFunc
	lateCalls sync.WaitGroup
	closed    bool
	carry     map[batchPeer]*batchCall
	senders   map[string]chan struct{}
}

// HandoffBatchStats counts the position batches Ticks have sent since the node opened.
type HandoffBatchStats struct {
	// Sent is every POSITION_BATCH_QUERY a Tick sent.
	Sent uint64
	// Late is how many were sent and not answered within the batch wait, NotSent how many could
	// not be sent in that time (their peer's calls were all out), and LateSlots how many pairs both
	// named: those pairs were asked with one POSITION_QUERY each instead.
	Late, NotSent, LateSlots uint64
	// Failed is how many failed or were refused (their pairs saw the peer as silent).
	Failed uint64
}

// BatchStats returns the position batch counts.
func (h *Handoff) BatchStats() HandoffBatchStats {
	return HandoffBatchStats{Sent: h.batchSent.Load(), Late: h.batchLate.Load(), NotSent: h.batchNotSent.Load(), LateSlots: h.batchLateSlots.Load(), Failed: h.batchFailed.Load()}
}

// HandoffHoldCounts is what the Handoff holds for one database: the pairs in a barrier, and of the
// awaiting ones how many have their stop proved, their target and their catch-up.
type HandoffHoldCounts struct {
	Held, Awaiting, StopProved, TargetKnown, CaughtUp int
}

// HoldCounts counts the pairs of database db the Handoff holds. It walks every pair entry under the
// Handoff's lock: on-demand detail for a test or a debug command, never a metric.
func (h *Handoff) HoldCounts(db uint64) HandoffHoldCounts {
	h.mu.Lock()
	defer h.mu.Unlock()
	var counts HandoffHoldCounts
	for key, hp := range h.pairs {
		if key.db != db || hp.barrier.Hold == machine.HoldNone {
			continue
		}
		counts.Held++
		if hp.barrier.Hold != machine.HoldAwaiting {
			continue
		}
		counts.Awaiting++
		if hp.barrier.StopProved {
			counts.StopProved++
		}
		if hp.targetKnown {
			counts.TargetKnown++
		}
		if hp.caughtUp {
			counts.CaughtUp++
		}
	}
	return counts
}

// SendingHolds counts the pairs this node is handing over right now and names the lowest of them: it
// neither orders nor answers them while the hold is open. The hold ends when the new owner says it is
// level, and also at the next ring epoch whatever that epoch changes, so it is not by itself proof that
// the new owner has read this node's log. It walks the pairs that have a hold, which are the only
// entries kept, under the Handoff's lock.
func (h *Handoff) SendingHolds() (sending int, lowest pairKey) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for key, hp := range h.pairs {
		if hp.barrier.Hold != machine.HoldSending {
			continue
		}
		if sending == 0 || key.db < lowest.db || key.db == lowest.db && key.slot < lowest.slot {
			lowest = key
		}
		sending++
	}
	return sending, lowest
}

// AwaitingHolds is how many pairs the last Tick found held until this node has caught up to their
// copies, across every database: one atomic load, so describe_node can ask on every 'status'. It
// is at most one Tick old, and a restart hold that no caller has opened yet is not in it.
func (h *Handoff) AwaitingHolds() int64 { return h.awaitingHolds.Load() }

// batchLateNoteEvery is the shortest gap between two log lines about late position batches.
const batchLateNoteEvery = 10 * time.Second

// NewHandoff returns a Handoff over cfg.
func NewHandoff(cfg HandoffConfig) *Handoff {
	if cfg.Retry <= 0 {
		cfg.Retry = defaultHandoffRetry
	}
	life, endLife := context.WithCancel(context.Background())
	return &Handoff{
		cfg: cfg, bootedAt: cfg.Clock.BootNow(),
		pairs: make(map[pairKey]*handoffPair), targets: make(map[pairKey]publishedTarget),
		life: life, endLife: endLife,
		carry: make(map[batchPeer]*batchCall), senders: make(map[string]chan struct{}),
	}
}

// Close ends the position batches still out after their Tick and waits for them, so no goroutine
// of the Handoff outlives its node. A Tick after Close sends no batch. It is safe to call twice.
func (h *Handoff) Close() {
	h.mu.Lock()
	h.closed = true
	h.mu.Unlock()
	h.endLife()
	h.lateCalls.Wait()
}

// outKey names one message: the peer, the database and the epochs it carries.
type outKey struct {
	peer     string
	db       uint64
	from, to uint64
	// opened marks a READY whose positions are the ones its pairs opened at. The old form ignores it.
	opened bool
}

// readyOut is one READY's pairs, each with the position it carries. The map, not arrival order,
// decides the order on the wire: up to handoffAdvanceWorkers advances finish in any order, and the
// new form's positions follow the bitmap's ascending slot order (BUG-1057 part 2).
type readyOut struct {
	pos map[uint16]readyPos
}

// readyPos is one pair's two positions: where it is now, which the old form and a booted owner
// send, and where it opened, which a READY from the pair's barrier entry sends (BUG-1057 part 2b).
type readyPos struct{ current, opened cluster.Position }

// handoffOut collects the messages one step produces so they leave as one per
// (peer, database), and are sent after the lock is released.
type handoffOut struct {
	reqs    map[outKey][]uint16
	stops   map[outKey][]uint16
	readies map[outKey]*readyOut
}

func (o *handoffOut) addSlot(group *map[outKey][]uint16, key outKey, slot uint16) {
	if *group == nil {
		*group = make(map[outKey][]uint16)
	}
	(*group)[key] = append((*group)[key], slot)
}

// addReady queues a READY of a pair that holds no barrier entry, at its current position.
func (o *handoffOut) addReady(key outKey, slot uint16, current cluster.Position) {
	o.readyEntry(key).pos[slot] = readyPos{current: current}
}

// addOpenedReady queues the READY of a pair's barrier entry: the new form carries opened, the old form
// current.
func (o *handoffOut) addOpenedReady(key outKey, slot uint16, current, opened cluster.Position) {
	key.opened = true
	o.readyEntry(key).pos[slot] = readyPos{current: current, opened: opened}
}

func (o *handoffOut) readyEntry(key outKey) *readyOut {
	if o.readies == nil {
		o.readies = make(map[outKey]*readyOut)
	}
	entry := o.readies[key]
	if entry == nil {
		entry = &readyOut{pos: make(map[uint16]readyPos)}
		o.readies[key] = entry
	}
	return entry
}

func sortedKeys[V any](group map[outKey]V) []outKey {
	keys := make([]outKey, 0, len(group))
	for key := range group {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		a, b := keys[i], keys[j]
		if a.peer != b.peer {
			return a.peer < b.peer
		}
		if a.db != b.db {
			return a.db < b.db
		}
		if a.to != b.to {
			return a.to < b.to
		}
		if a.from != b.from {
			return a.from < b.from
		}
		return !a.opened && b.opened
	})
	return keys
}

// flush sends the collected messages, one per (peer, database), and reports every
// failure: a lost message is retransmitted by the next Tick, but the caller still sees it.
func (h *Handoff) flush(ctx context.Context, out *handoffOut) error {
	var errs []error
	for _, key := range sortedKeys(out.reqs) {
		msg := HandoffReq{FromEpoch: key.from, ToEpoch: key.to, Bitmap: BitmapOfSlots(out.reqs[key])}
		if err := h.cfg.Link.SendHandoffReq(ctx, key.peer, key.db, msg); err != nil {
			errs = append(errs, fmt.Errorf("sending HANDOFF_REQ for database %d to %s: %w", key.db, key.peer, err))
		}
	}
	for _, key := range sortedKeys(out.stops) {
		msg := HandoffStopped{ToEpoch: key.to, Bitmap: BitmapOfSlots(out.stops[key])}
		if err := h.cfg.Link.SendHandoffStopped(ctx, key.peer, key.db, msg); err != nil {
			errs = append(errs, fmt.Errorf("sending HANDOFF_STOPPED for database %d to %s: %w", key.db, key.peer, err))
		}
	}
	if len(out.readies) > 0 && h.cfg.Barrier != nil {
		// A buffered pair's applied position may rest on log entries not yet fsynced; a peer that
		// latches its drain on it must never be told a position the log could still lose.
		if err := h.cfg.Barrier(); err != nil {
			errs = append(errs, fmt.Errorf("making the log durable before sending HANDOFF_READY: %w", err))
			out.readies = nil
		}
	}
	// The version is read once: a flush that read it again could send a barrier entry's pair, whose old-form
	// position is its current one, in the new form with the flag off.
	newForm := len(out.readies) > 0 && h.readyPositions()
	readies := out.readies
	if !newForm {
		readies = oldFormReadies(readies)
	}
	for _, key := range sortedKeys(readies) {
		ready := readies[key]
		slots := slices.Sorted(maps.Keys(ready.pos))
		msg := HandoffReady{ToEpoch: key.to, Bitmap: BitmapOfSlots(slots)}
		if newForm {
			msg.Opened = key.opened
			msg.Positions = make([]cluster.Position, len(slots))
			for index, slot := range slots {
				msg.Positions[index] = ready.pos[slot].current
				if key.opened {
					msg.Positions[index] = ready.pos[slot].opened
				}
			}
		} else {
			// The old form: one position, the least of the pairs' current ones.
			msg.AppliedPos = ready.pos[slots[0]].current
			for _, slot := range slots[1:] {
				if current := ready.pos[slot].current; current.Less(msg.AppliedPos) {
					msg.AppliedPos = current
				}
			}
		}
		if err := h.cfg.Link.SendHandoffReady(ctx, key.peer, key.db, msg); err != nil {
			errs = append(errs, fmt.Errorf("sending HANDOFF_READY for database %d to %s: %w", key.db, key.peer, err))
		}
	}
	return errors.Join(errs...)
}

// oldFormReadies merges the READYs of one (peer, database, toEpoch) into one, whatever their opened mark:
// the old form has no flag, so it is exactly one message per key, as before the new form existed. A
// pair named twice keeps its lower current position.
func oldFormReadies(readies map[outKey]*readyOut) map[outKey]*readyOut {
	merged := make(map[outKey]*readyOut, len(readies))
	for key, ready := range readies {
		key.opened = false
		into := merged[key]
		if into == nil {
			into = &readyOut{pos: make(map[uint16]readyPos, len(ready.pos))}
			merged[key] = into
		}
		for slot, pos := range ready.pos {
			if known, ok := into.pos[slot]; !ok || pos.current.Less(known.current) {
				into.pos[slot] = readyPos{current: pos.current}
			}
		}
	}
	return merged
}

// readyPositions reports whether HANDOFF_READY goes out in the new form, a position per pair. A Handoff
// built without a cluster version sends the old form, so a cluster below the feature's level never
// carries a message a build of the release before cannot decode.
func (h *Handoff) readyPositions() bool {
	return h.cfg.ClusterVersion != nil && cluster.RequireFeature(h.cfg.ClusterVersion(), cluster.FeatureReadyPositions) == nil
}

// syncBarrierFlags mirrors the machine's hold into the pair's flag bits the write path
// reads. It runs under the pair's lock, in the same step as the machine's decision, so
// the write path never sees a half-applied one. stopProved is raised only together with
// the end of the awaiting hold (READY), together with replayed, and dropped whenever a
// hold is open.
func syncBarrierFlags(p *cluster.Pair, barrier *machine.BarrierPair, restarted bool) {
	p.Flags &^= flagSending | flagAwaiting | flagRestarted
	switch barrier.Hold {
	case machine.HoldSending:
		p.Flags |= flagSending
		p.DrainTo, p.Peer = barrier.DrainTo, barrier.Peer
	case machine.HoldAwaiting:
		p.Flags |= flagAwaiting
		p.Peer = barrier.Peer
		if restarted {
			p.Flags |= flagRestarted
		}
	}
	if barrier.Hold != machine.HoldNone {
		p.Flags &^= flagStopProved
	} else if barrier.ReadySent {
		// READY is the proof of both: the old owner stopped, and this node holds every
		// position it was told of. A pair that became owner by handoff never goes through
		// Acquire, so nothing else would mark its log tail replayed.
		p.Flags |= flagStopProved | flagReplayed
	}
}

// apply feeds one event to the pair's machine and mirrors the result into the pair flags
// under the pair's lock. When the machine hands back held operations it wakes their
// parked callers: they are the only ones who act on them. Callers hold h.mu.
func (h *Handoff) apply(key pairKey, hp *handoffPair, event machine.BarrierEvent) machine.BarrierAction {
	var act machine.BarrierAction
	h.cfg.Pairs.With(key.slot, key.db, func(p *cluster.Pair) {
		act = hp.barrier.Apply(event)
		syncBarrierFlags(p, &hp.barrier, hp.restartWindow)
	})
	// fromEpoch below the current epoch is a move; a restart hold has fromEpoch equal to it
	// and is shipped by the node's own sweep.
	// Lock order: Opened runs under h.mu and takes the pair lock and the replicator's lock. No
	// I/O may be added to it.
	if !hp.opened && hp.fromEpoch < h.epoch && hp.barrier.Hold == machine.HoldNone && hp.barrier.ReadySent {
		hp.opened = true
		if h.cfg.Opened != nil {
			h.cfg.Opened(key.slot, key.db)
		}
	}
	if len(act.ForwardHeld) > 0 {
		h.release(key, hp)
	}
	return act
}

// release wakes every parked caller of the pair with where its operation goes now. The
// machine has already emptied its Held list for these operations, so nothing else holds
// them. Callers hold h.mu.
func (h *Handoff) release(key pairKey, hp *handoffPair) {
	owner := h.ownerID(key.slot, hp.rf)
	_, listed := h.rf[key.db]
	release := HoldRelease{Owner: owner, Local: owner == h.cfg.Self}
	for _, waiter := range hp.waiters {
		waiter.rel = release
		waiter.dropped = !listed
		close(waiter.done)
	}
	hp.waiters = nil
}

func (h *Handoff) ownerID(slot uint16, rf int) string {
	if h.table == nil {
		return ""
	}
	owner, ok := h.table.Owner(slot, rf)
	if !ok {
		return ""
	}
	return owner.ID
}

// queue turns the machine's decision into messages. A message goes to the barrier's
// peer; with no peer (a further epoch left this node rank 1 with nobody to tell) there
// is nobody to send to. Callers hold h.mu.
func (h *Handoff) queue(key pairKey, hp *handoffPair, act machine.BarrierAction, out *handoffOut) {
	peer := hp.barrier.Peer
	if peer == "" {
		return
	}
	to := hp.barrier.ToEpoch
	if act.SendHandoffReq {
		out.addSlot(&out.reqs, outKey{peer: peer, db: key.db, from: hp.fromEpoch, to: to}, key.slot)
	}
	if act.SendStopped {
		out.addSlot(&out.stops, outKey{peer: peer, db: key.db, to: to}, key.slot)
	}
	// A READY carries a position the old owner latches its drain at, so none is sent for a pair whose
	// boot replay has not finished. The machine has recorded the READY as sent and answers the old
	// owner's next request, which its Tick repeats while it has no READY, with another: that one is
	// sent after the release, in the old form with the replayed position and in the new form with the
	// position the catch-up reported when the machine decided READY (OpenedAt), which may be lower than
	// what the replay left applied: a lower position vouches for less, never for more.
	if act.SendReady && !h.deferred(key.slot, key.db) {
		// The first send and a resend (row Q4) carry the same opened position, so a resend says what the
		// first one said even after this node ordered at the new epoch.
		applied := h.cfg.Pairs.Snapshot(key.slot, key.db).AppliedPos
		out.addOpenedReady(outKey{peer: peer, db: key.db, to: to}, key.slot, applied, hp.barrier.OpenedAt)
	}
}

// finish frees a pair's entry once nothing about it can still matter: no hold, no READY
// that a repeated REQ could ask for again, no parked caller. Callers hold h.mu.
func (h *Handoff) finish(key pairKey, hp *handoffPair) {
	if hp.barrier.Hold == machine.HoldNone && !hp.barrier.ReadySent && len(hp.waiters) == 0 {
		delete(h.pairs, key)
		h.publishTarget(key, publishedTarget{}, false)
	}
}

// handoffPrev is the view of the epoch before the one being applied.
type handoffPrev struct {
	table *cluster.SlotTable
	epoch uint64
	rf    map[uint64]int
}

// rfOf is database db's rf at the previous epoch, or rf when the previous state did not list it.
func (p handoffPrev) rfOf(db uint64, rf int) int {
	if prevRF, existed := p.rf[db]; existed {
		return prevRF
	}
	return rf
}

// unseenBetween reports whether states that may have moved database db's pairs were never fed
// between prev and the current epoch: a Raft snapshot install delivers one state for all of them.
// Epochs move one at a time (the FSM's epoch bump), so a gap is such a jump. So is a database prev
// did not list, at any distance: the apply hook queues every change of the database list
// (clusterParts.queueState) and a create never moves the epoch in the same command, so a database
// that first appears together with an epoch move was created in states the handoff never saw
// (BUG-0989, BUG-0747). Callers hold h.mu.
func (h *Handoff) unseenBetween(prev handoffPrev, db uint64) bool {
	_, existed := prev.rf[db]
	return h.epoch > prev.epoch+1 || !existed
}

// TableBefore is the slot table of the epoch before the one this handoff last saw, nil until
// two epochs have been fed. It serves the CATCHUP_REQ role check, which must still answer a
// copy that has not applied an epoch change.
func (h *Handoff) TableBefore() *cluster.SlotTable {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.before
}

// Applied reports whether the Handoff has been fed the committed epoch. Before its first
// state there is no earlier owner to prove stopped, so it answers true.
func (h *Handoff) Applied(committed uint64) bool {
	applied := h.applied.Load()
	return applied == 0 || applied >= committed
}

// OnEpoch feeds a committed cluster state to every pair it can change. Call it for every
// committed epoch, in order, including the ones that move nothing: a pair in a barrier
// needs them to tell a further epoch change from the change that opened it. Call it too
// for a state that moved no epoch: it follows the databases and the stop bound of that
// state (BUG-0747, BUG-0813). The first state only becomes the baseline. It sends nothing:
// REQ and STOPPED go out on the next Tick, which sends them for every pair still in
// sending. The cost is O(slots x databases) table lookups and one machine step per pair
// that moved or is in a barrier, and after a jump over states never fed (a Raft snapshot
// install) per pair this node owns (affectedKeys, BUG-0989).
func (h *Handoff) OnEpoch(state cluster.ClusterState) {
	h.mu.Lock()
	defer h.mu.Unlock()
	epoch := uint64(state.Epoch)
	bound := state.Settings.StopBound()
	seenSeq := h.fedSeq
	if h.table != nil && epoch <= h.epoch {
		// A state older than one already fed in this epoch is ignored: supervisor.step feeds the
		// queued states before the one it read, so seq 9 can follow seq 10. Fed, it would hold a
		// lowered window again at its older seq, and an anchor already at that seq would end the
		// window without settling the barriers opened pending on the newer one (A0a
		// review, F3).
		if epoch == h.epoch && state.StateSeq >= h.fedSeq {
			h.refreshDatabases(state)
			// h.states is not refreshed here on purpose: a member's state moves the epoch whenever
			// it changes who is ranked (down, dead, joining to active). h.states is read for the
			// "alone" test in RestartHold and by holdersOf, for every member holding a SEEDED bit,
			// ranked or not. The states that can change inside an epoch (active to leaving, an
			// unranked member added or removed) leave those reads as they were or err toward
			// holding longer; a joiner added inside the epoch reads as the zero state, which
			// holdersOf ignores, and that is safe because a joiner never counted for a write.
			// A barrier already open keeps the bound it was opened with; only the barriers
			// opened from here on read the new one.
			h.seeded, h.deadAfter = state.SeedBitmaps, time.Duration(state.Settings.DeadMs)*time.Millisecond
			h.rememberLowering(bound, state.StateSeq)
			h.stateBound, h.fedSeq = bound, state.StateSeq
			h.adoptStopBoundHistory(state, seenSeq)
		}
		return
	}
	// Stored after every pair was fed, so a gate that sees the epoch sees its barriers.
	defer h.applied.Store(epoch)
	prev := handoffPrev{table: h.table, epoch: h.epoch, rf: h.rf}
	h.before = h.table
	h.table, h.epoch = cluster.BuildTable(state), epoch
	h.rf = databaseRF(state)
	// Names travel with the factors: a database is created or dropped under one id and keeps
	// its name for that id's life, so the two can only change together (BUG-0789).
	h.dbNames = databaseNames(state)
	h.distrustAppeared(prev.rf)
	h.states = make(map[string]cluster.MemberState, len(state.Members))
	for _, member := range state.Members {
		h.states[member.ID] = member.State
	}
	h.rememberLowering(bound, state.StateSeq)
	h.epochBound, h.stateBound, h.fedSeq = bound, bound, max(h.fedSeq, state.StateSeq)
	h.seeded, h.deadAfter = state.SeedBitmaps, time.Duration(state.Settings.DeadMs)*time.Millisecond
	h.adoptStopBoundHistory(state, seenSeq)
	if prev.table == nil {
		return
	}
	now := h.cfg.Clock.BootNow()
	for _, key := range h.affectedKeys(prev) {
		h.feedEpoch(key, prev, now)
	}
}

// holdLowered keeps bound as the stop bound for the window of the lowering at state_seq seq, however
// low the settings fall meanwhile. The window ends at max(feed, anchor) + bound, feed being now: a
// lease of the old length can be renewed until every leader still granting enforces G2 for seq, and
// the anchor is when this node knows that (alter-cluster-settings-spec.md 8.2). With no anchor at or
// after seq yet, the window has no end until NoteGrantorApplied brings one. Callers hold h.mu.
func (h *Handoff) holdLowered(bound time.Duration, seq int64) {
	h.lowered, h.loweredSeq, h.loweredFeed = bound, seq, h.cfg.Clock.BootNow()
	h.loweredPending = h.anchorSeq < seq
	if !h.loweredPending {
		h.loweredUntil = max(h.loweredFeed, h.anchorAt) + bound
	}
}

// NoteGrantorApplied records a grantor anchor: at (boot clock) this node learned that a leader had
// applied the state at seq, either from a grant whose reply envelope carried seq (the renewer) or,
// as a leader, from its own applied seq once its term's barrier applied (noteLeaderAnchor). Only the
// latest pair is kept. When it is at or after the lowering a window waits for, the window ends
// max(feed, at) + its bound, and every barrier opened pending is fed that end as machine.BoundSettled.
func (h *Handoff) NoteGrantorApplied(seq int64, at time.Duration) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if seq < h.anchorSeq {
		return
	}
	h.anchorSeq, h.anchorAt = seq, at
	if !h.loweredPending || seq < h.loweredSeq {
		return
	}
	h.loweredPending = false
	h.loweredUntil = max(h.loweredFeed, at) + h.lowered
	settled := machine.BoundSettled{At: h.loweredUntil}
	for key, hp := range h.pairs {
		if hp.barrier.BoundPending {
			h.apply(key, hp, settled)
		}
	}
}

// leaderAnchorSeat is what noteLeaderAnchor reads of this node's Raft.
type leaderAnchorSeat interface {
	IsLeader() bool
	TermBarrierApplied() bool
	StateSeq() int64
}

// noteLeaderAnchor is anchor (b): a leader that has applied its term's barrier grants under G2 for
// every state it applied, so its applied seq, read after the barrier check, anchors at the clock's
// reading. A node elected after it applied the lowering as a follower gets its anchor from its
// barrier, not from that earlier apply. The supervisor calls it every step.
func noteLeaderAnchor(seat leaderAnchorSeat, h *Handoff, clock bootclock.Clock) {
	if !seat.IsLeader() || !seat.TermBarrierApplied() {
		return
	}
	// The clock is read after the seq: an apply between the two would otherwise date the anchor
	// before the state it vouches for (A0a review, F1).
	appliedSeq := seat.StateSeq()
	h.NoteGrantorApplied(appliedSeq, clock.BootNow())
}

// rememberLowering keeps the bound in force while newBound is below it, for as long as a
// lease granted under it can run. Call it before the bounds are replaced. The first state fed
// has nothing before it; what a restore or a jump over states cannot show is in the state's
// own history (adoptStopBoundHistory, BUG-0814). Callers hold h.mu.
//
// A lowering is a state whose bound is below the one the latest state fed put in force. Neither
// the epoch's first bound nor the bound of a window that is still open is the one to measure
// against: the epoch's first bound is never lowered inside the epoch, so every state after a
// lowering compared below it and restarted the window for as long as states kept coming
// (BUG-1165); the stop bound keeps the epoch's value on its own (stopBound, BUG-0813). The bound
// of a window that is still open is no measure either:
// measured against it, every state fed inside the window read as a lowering and started the
// window again, so a node fed states faster than the old bound (a restarted member: its own
// activation, then each commit after it) held the old bound for as long as they kept coming
// (BUG-1024). A real lowering inside an open window still keeps the larger of the two.
func (h *Handoff) rememberLowering(newBound time.Duration, seq int64) {
	if h.table == nil || newBound >= h.stateBound {
		return
	}
	h.holdLowered(h.stopBound(), seq)
}

// adoptStopBoundHistory is rememberLowering for a lowering this handoff was never fed: the
// state carries the bound in force before it (PriorStopBoundMs) and its state_seq, and seenSeq
// is the newest state fed before this one, so a lowering at or below it was seen as it
// happened and already holds its own window. The window starts now, on this process's own
// boot clock: the snapshot carries a length and never a time, so a clock that differs from the
// one that took the snapshot cannot be misread, and now is no earlier than the lowering, so the
// window ends no earlier than the leases it covers. Call it after the bounds are replaced.
// Callers hold h.mu.
func (h *Handoff) adoptStopBoundHistory(state cluster.ClusterState, seenSeq int64) {
	if state.PriorStopBoundMs == 0 || state.PriorStopBoundSeq <= seenSeq {
		return
	}
	prior := time.Duration(state.PriorStopBoundMs) * time.Millisecond
	h.holdLowered(max(prior, h.stopBound()), state.PriorStopBoundSeq)
}

// stopBound is the bound a barrier opened now waits. A step_down_ms raised after the epoch's
// commit lengthens it, so a hold follows the committed value; one lowered after it does not
// shorten it, because the owner before the commit took its last grant under the epoch's
// value (BUG-0813), nor does one lowered shortly before the epoch moved, because a lease
// accepted under the larger value runs until its length has passed since the lowering was fed (BUG-0814).
// Callers hold h.mu.
func (h *Handoff) stopBound() time.Duration {
	bound := max(h.epochBound, h.stateBound)
	if h.loweredPending || h.cfg.Clock.BootNow() < h.loweredUntil {
		bound = max(bound, h.lowered)
	}
	return bound
}

// SawState reports whether the handoff has been fed the state at seq or a later one, so a
// barrier it opens now reads the stop bound of that state (BUG-0813).
func (h *Handoff) SawState(seq int64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.table != nil && h.fedSeq >= seq
}

// refreshDatabases follows a state at the current epoch that created, altered or dropped a
// database (BUG-0747): the next epoch move must find a new database in rf, or its pairs open
// with no barrier, and a dropped database must not keep a barrier that waits for an epoch
// move that may never come. A state that changed no database costs a comparison and no
// allocation, because it runs on every supervisor step that sees a new state.
func (h *Handoff) refreshDatabases(state cluster.ClusterState) {
	if len(h.rf) == len(state.Databases) {
		unchanged := true
		for _, db := range state.Databases {
			if rf, listed := h.rf[uint64(db.ID)]; !listed || rf != int(db.RF) {
				unchanged = false
				break
			}
		}
		if unchanged {
			return
		}
	}
	h.rf = databaseRF(state)
	h.dbNames = databaseNames(state)
	for key, hp := range h.pairs {
		if _, listed := h.rf[key.db]; !listed {
			h.release(key, hp)
			delete(h.pairs, key)
			h.publishTarget(key, publishedTarget{}, false)
		}
	}
}

// distrustAppeared raises bornFrom above every database that first reached the handoff in a state
// whose epoch moved, or in the first state it was fed (prevRF nil): the states before were not fed
// (a Raft snapshot install, or the boot), so the database may have had owners at epochs this node
// never applied, and its pairs stay restart pairs. A database created inside an epoch reaches the
// handoff at that epoch (queueState feeds every change of the database list), so the ordinary case
// never gets here. Callers hold h.mu.
func (h *Handoff) distrustAppeared(prevRF map[uint64]int) {
	for db := range h.rf {
		if _, known := prevRF[db]; !known {
			h.bornFrom = max(h.bornFrom, db+1)
		}
	}
}

// databaseRF maps each database of a committed state to its replication factor.
func databaseRF(state cluster.ClusterState) map[uint64]int {
	rfs := make(map[uint64]int, len(state.Databases))
	for _, db := range state.Databases {
		rfs[uint64(db.ID)] = int(db.RF)
	}
	return rfs
}

// databaseNames maps each database of a committed state to its name, for the refusal texts
// that name it (BUG-0789).
func databaseNames(state cluster.ClusterState) map[uint64]string {
	names := make(map[uint64]string, len(state.Databases))
	for _, db := range state.Databases {
		names[uint64(db.ID)] = db.Name
	}
	return names
}

// slotOfDatabase opens a handoff refusal: the slot, and the database by the name the committed
// state the handoff was fed holds for it. A database that state no longer lists is named by its
// id, which is all the handoff has left. Callers hold h.mu.
func (h *Handoff) slotOfDatabase(key pairKey) string {
	if name := h.dbNames[key.db]; name != "" {
		return fmt.Sprintf("slot %d of database %q", key.slot, name)
	}
	return fmt.Sprintf("slot %d of database %d", key.slot, key.db)
}

// slotOfDatabaseNow is slotOfDatabase for a refusal built after the operation left the hold,
// where the caller holds no lock (released runs once the waiter is its own).
func (h *Handoff) slotOfDatabaseNow(key pairKey) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.slotOfDatabase(key)
}

// affectedKeys is every pair with an entry plus every pair whose owner changed to or
// from this node, and, where the states in between were not fed (unseenBetween), every pair this
// node owns now: its owner may have moved away and back inside them (BUG-0989). A database missing
// from the previous rf is read at its new rf for both ends.
//
// The cost is O(slots x databases) table lookups, as it was. On an ordinary move the entries made
// are the moved pairs alone; across unfed states they are the pairs this node owns of the databases
// concerned, O(pairs owned), never O(buckets).
func (h *Handoff) affectedKeys(prev handoffPrev) []pairKey {
	seen := make(map[pairKey]struct{}, len(h.pairs))
	for key := range h.pairs {
		seen[key] = struct{}{}
	}
	for db, rf := range h.rf {
		prevRF := prev.rfOf(db, rf)
		unseen := h.unseenBetween(prev, db)
		for slot := range uint16(barrierSlots) {
			before, _ := prev.table.Owner(slot, prevRF)
			after, _ := h.table.Owner(slot, rf)
			moved := before.ID != after.ID && (before.ID == h.cfg.Self || after.ID == h.cfg.Self)
			if moved || (unseen && after.ID == h.cfg.Self) {
				seen[pairKey{slot, db}] = struct{}{}
			}
		}
	}
	keys := make([]pairKey, 0, len(seen))
	for key := range seen {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].db != keys[j].db {
			return keys[i].db < keys[j].db
		}
		return keys[i].slot < keys[j].slot
	})
	return keys
}

// feedEpoch gives one pair the committed epoch. Callers hold h.mu.
func (h *Handoff) feedEpoch(key pairKey, prev handoffPrev, now time.Duration) {
	hp := h.pairs[key]
	rf, known := h.rf[key.db]
	if !known {
		// The database is gone: whatever was parked on it goes back to the ordinary path.
		if hp != nil {
			h.release(key, hp)
			delete(h.pairs, key)
			h.publishTarget(key, publishedTarget{}, false)
		}
		return
	}
	prevRF := prev.rfOf(key.db, rf)
	before, _ := prev.table.Owner(key.slot, prevRF)
	after, _ := h.table.Owner(key.slot, rf)
	unseen := h.unseenBetween(prev, key.db)
	if hp == nil {
		hp = &handoffPair{}
		hp.barrier.Epoch = prev.epoch
		h.pairs[key] = hp
	}
	// A hold still waiting for its old copies when this epoch commits ordered nothing at prev
	// (BUG-0926): what it waited for is still owed, and its own record answers for neither epoch.
	unsettled := hp.barrier.Hold == machine.HoldAwaiting && hp.copiesKnown
	owedCopies, owedDown, owedOrderer := hp.oldCopies, slices.Concat(hp.oldDown, hp.leftDown), hp.orderer
	if hp.owedSending && hp.barrier.Hold == machine.HoldSending {
		// The debt of an earlier awaiting hold, kept while this node was sending: the new owner never
		// sent READY, so nothing has settled it (BUG-0926).
		unsettled, owedCopies, owedDown, owedOrderer = true, hp.owedCopies, hp.owedDown, ""
	}
	hp.owedSending, hp.owedCopies, hp.owedDown = false, nil, nil
	hp.rf, hp.fromEpoch = rf, prev.epoch
	hp.restartWindow = h.cfg.Restarted && now-h.bootedAt < h.stopBound()
	hp.gen++
	hp.opened = false // a further move opens the pair again
	hp.target, hp.targetKnown, hp.caughtUp = cluster.Position{}, false, false
	hp.ownNotReady, hp.seedRecheckAt = false, 0
	h.publishTarget(key, publishedTarget{}, false)
	hp.oldCopies, hp.oldDown, hp.leftDown, hp.copiesKnown = nil, nil, nil, false
	hp.predecessor, hp.orderer, hp.everyCopy = "", "", false
	// Across unfed states a pair this node owns at both ends may have had another owner in between
	// (A to B to A), so it is a move with no predecessor to hear from: the machine's awaiting hold
	// whose stop is proved by the bound (BUG-0989).
	moved := before.ID != after.ID || (unseen && after.ID == h.cfg.Self)
	event := machine.EpochCommitted{
		At: now, Epoch: h.epoch, SelfID: h.cfg.Self, OldRank1ID: before.ID, Rank1ID: after.ID, Moved: moved,
		Appended: appendedAt(h.cfg.Pairs.Snapshot(key.slot, key.db), prev.epoch), Bound: h.stopBound(),
		BoundPending: h.loweredPending,
	}
	h.apply(key, hp, event)
	if hp.barrier.Hold == machine.HoldAwaiting {
		copies := prev.table.Copies(key.slot, prevRF)
		if unseen {
			// The copy sets in between are unknown: ask the copies at both ends. A database created
			// in the gap has its writes on the copies it has now, whatever the old table says.
			copies = unionCopies(copies, h.table.Copies(key.slot, rf))
		}
		hp.oldCopies, hp.oldDown = h.splitDown(copies)
		hp.copiesKnown = true
		if before.ID != h.cfg.Self && slices.Contains(hp.oldCopies, before.ID) {
			hp.predecessor = before.ID
		}
		// States this node never applied (a Raft snapshot install): the owners in between are unknown.
		hp.everyCopy = unseen
		if !unseen {
			hp.orderer = hp.predecessor
		}
		if unsettled {
			h.carryOwed(hp, owedCopies, owedDown)
			if !unseen && before.ID == h.cfg.Self {
				// Reopened in place: nobody ordered the pair since the hold opened, so the owner
				// it took the pair from is still the one that ordered what the old copies hold.
				hp.orderer = owedOrderer
			}
		}
		hp.oldDown, hp.leftDown = h.partLeft(key, hp.oldDown, rf)
	}
	if hp.barrier.Hold == machine.HoldSending && unsettled {
		// The pair moved away before the hold ended. This node ordered nothing it was waiting to
		// order, and its record may lack a degraded write the copy it waited for holds: answering
		// ready would let the new owner take that record as the predecessor's (BUG-0926).
		hp.owedSending, hp.owedCopies, hp.owedDown = true, owedCopies, owedDown
	}
	h.finish(key, hp)
}

// unionCopies is first followed by the members of second it does not name.
func unionCopies(first, second []cluster.Member) []cluster.Member {
	out := slices.Clone(first)
	for _, member := range second {
		if !slices.ContainsFunc(out, func(known cluster.Member) bool { return known.ID == member.ID }) {
			out = append(out, member)
		}
	}
	return out
}

// carryOwed keeps what an awaiting hold still owed when a further epoch reopened it (BUG-0926).
// The node never ordered the pair at the epoch that just ended, so its record is evidence only and
// every live copy answers (everyCopy); the copies the earlier hold waited for stay in the rule
// while they are live, even when the new epoch left them out of the copy set, because a degraded
// write only one of them holds is in nobody's quorum. A copy that is no longer live (committed
// down, dead, removed, or joining again as a new life after a replace) goes to oldDown, with the
// copies that were already there: it will not answer, and the hold counts it as a lost copy, so
// the pair that opens without it is marked degraded. feedEpoch then takes out of oldDown the
// members that are holders outside the copy set (partLeft). Callers hold h.mu.
func (h *Handoff) carryOwed(hp *handoffPair, owedCopies, owedDown []string) {
	hp.everyCopy = true
	for _, id := range owedCopies {
		if slices.Contains(hp.oldCopies, id) || slices.Contains(hp.oldDown, id) {
			continue
		}
		if state := h.states[id]; state == cluster.MemberActive || state == cluster.MemberLeaving {
			hp.oldCopies = append(hp.oldCopies, id)
		} else {
			hp.oldDown = append(hp.oldDown, id)
		}
	}
	for _, id := range owedDown {
		if !slices.Contains(hp.oldCopies, id) && !slices.Contains(hp.oldDown, id) {
			hp.oldDown = append(hp.oldDown, id)
		}
	}
}

// partLeft parts a hold's down copies: left are the ones today's copy set leaves out whose
// committed SEEDED bit for the pair is still set, and down the rest. A member of left did not
// delete its copy when it left the copy set, so it is a holder (holdersOf) and not a lost copy:
// counting it lost would open the pair on what the others hold, the first position ordered in
// the new epoch would pass its deletion gate when it came back, and what only it held would be
// deleted from a healthy disk. At replication factor 1 that is every write a stand-in
// acknowledged while the member it stood in for was joining (BUG-1194). It is the same in
// whichever epoch the member was committed down, before the hold opened or after. The cost is
// the hold's down copies times the SEEDED rows. Callers hold h.mu.
func (h *Handoff) partLeft(key pairKey, oldDown []string, rf int) (down, left []string) {
	now := h.table.Copies(key.slot, rf)
	for _, id := range oldDown {
		inSet := slices.ContainsFunc(now, func(member cluster.Member) bool { return member.ID == id })
		if id != h.cfg.Self && !inSet && h.holdsSeededBit(id, key) {
			left = append(left, id)
		} else {
			down = append(down, id)
		}
	}
	return down, left
}

// holdsSeededBit reports whether member's committed SEEDED bit for the pair is set: it has not
// been allowed to delete its copy (holdersOf reads the same rows). Callers hold h.mu.
func (h *Handoff) holdsSeededBit(member string, key pairKey) bool {
	for _, row := range h.seeded {
		if row.Node != member || uint64(row.DBID) != key.db {
			continue
		}
		if set, err := machine.Bit(row.Bits, key.slot); err == nil && set {
			return true
		}
	}
	return false
}

// Saw reports whether the handoff has been fed the committed epoch, so what it knows of the
// ring is the settled state and not an older one.
func (h *Handoff) Saw(epoch uint64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.table != nil && h.epoch == epoch
}

// MarkLoaded records the next free database id of a committed state read after this node's own
// log was applied (Raft.StateLoaded): every database a former process of this node ordered is
// below it, because that process applied only what its log held. A database at or above it is
// created after boot and never a restart pair, unless it first reached the handoff in a state
// whose epoch moved (OnEpoch raises bornFrom then). Only the first call counts.
func (h *Handoff) MarkLoaded(nextDatabaseID int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.loadedMarked {
		return
	}
	h.loadedMarked = true
	h.bornFrom = max(h.bornFrom, uint64(max(nextDatabaseID, 0)))
}

// RestartFree reports whether no pair of database db at the committed epoch can be a restart
// pair: the node is lone, or the database was created after boot. It answers from the epoch the
// handoff was fed, so it needs no newer state at that epoch: a state that moved the epoch, the one
// that could bring a database this node never saw created, makes it answer false until fed.
// Node.holdRestarted asks it before waiting for the handoff to see the latest state, which only a
// barrier's stop bound needs (BUG-0813), so a create bucket right after a create database is not
// refused as undecided (BUG-0987).
func (h *Handoff) RestartFree(db, epoch uint64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.table != nil && h.epoch == epoch && h.restartFreeLocked(db)
}

// restartFreeLocked is RestartFree at the handoff's own epoch. Callers hold h.mu.
func (h *Handoff) restartFreeLocked(db uint64) bool {
	return h.lone() || (h.loadedMarked && db >= h.bornFrom)
}

// lone reports whether the committed membership is this node alone. A member that is down, dead,
// removed or joining still counts as another member, so a node whose peers are only unreachable
// or committed down is not lone. Callers hold h.mu.
func (h *Handoff) lone() bool {
	_, self := h.states[h.cfg.Self]
	return len(h.states) == 1 && self
}

// RestartHold opens the lazy restart barrier for a pair this node may own by a move it
// never saw (BUG-0743, SPEC-GAP U57-19). The caller is the first touch of the pair after
// boot, so nothing is enumerated at boot and nothing depends on the epoch replay. rf and
// epoch come from the committed cluster state, never from h.rf, which may not list a
// database created at the current epoch yet and would let feedEpoch cancel the hold as
// "database gone".
// The owner and the copies come from the table of that same epoch, the bound from stopBound.
//
// held is true when a barrier is open for the pair (now or already): the pair serves only
// once the stop bound counted from boot has passed and the pair caught up to its copies.
// held is false when the pair is not this node's to order, so the ordinary rule applies. It is
// false too, with the ordinary rule, for a pair of a database created after boot (MarkLoaded):
// no former process ordered it. And it is false on a lone member (the committed membership is
// this node alone): there is no other owner to prove stopped and no other copy to catch up to,
// which a lone member's barrier could only wait for with nothing to learn (BUG-0987).
// decided is false while the handoff has not seen the epoch yet; the caller asks again.
// It must not be called under a pair lock.
func (h *Handoff) RestartHold(slot uint16, db uint64, rf int, epoch uint64) (held, decided bool) {
	key := pairKey{slot, db}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.table == nil || h.epoch != epoch {
		return false, false
	}
	if existing := h.pairs[key]; existing != nil {
		// A barrier since boot already owns the pair, or finished with READY: a second
		// touch must neither reset its timing and target nor reopen it.
		return existing.barrier.Hold != machine.HoldNone, true
	}
	if owner, ok := h.table.Owner(slot, rf); !ok || owner.ID != h.cfg.Self {
		return false, true
	}
	if h.restartFreeLocked(db) {
		return false, true
	}
	bound := h.stopBound()
	hp := &handoffPair{}
	h.pairs[key] = hp
	hp.rf, hp.fromEpoch = rf, epoch
	hp.gen++
	hp.target, hp.targetKnown, hp.caughtUp = cluster.Position{}, false, false
	hp.ownNotReady, hp.seedRecheckAt = false, 0
	hp.oldCopies, hp.oldDown = h.splitDown(h.table.Copies(slot, rf))
	hp.copiesKnown = true
	// The epoch the node booted into may not be the one it last applied before it stopped: its
	// own record cannot say what another copy ordered meanwhile, so every live copy answers.
	hp.everyCopy = true
	h.apply(key, hp, machine.RestartHold{At: h.bootedAt, Bound: bound, Epoch: epoch, BoundPending: h.loweredPending})
	// After apply, so the order is the documented one: h.mu, the pair's lock, targetMu.
	h.publishTarget(key, publishedTarget{}, false)
	held = hp.barrier.Hold != machine.HoldNone
	if held {
		hp.restartHold = true
		h.noteRestartOpened(key, bound)
	}
	h.finish(key, hp)
	return held, true
}

// splitDown parts a copy set read from a table: live are the members that were neither down
// nor dead in the table's own epoch and are neither now, self included, whose answers a new
// owner (the copy set at the previous epoch) or a restarted owner (the
// current one) needs; down are the rest, whose loss the copy-set rule accounts for. The table's
// state matters for a member that came back since: down at the previous epoch, it holds
// nothing that epoch ordered, so it must not answer for it (BUG-0926). Callers hold h.mu.
func (h *Handoff) splitDown(copies []cluster.Member) (live, down []string) {
	for _, member := range copies {
		state, present := h.states[member.ID]
		liveNow := present && state != cluster.MemberDown && state != cluster.MemberDead && state != cluster.MemberRemoved
		liveThen := member.State != cluster.MemberDown && member.State != cluster.MemberDead && member.State != cluster.MemberRemoved
		if liveNow && liveThen {
			live = append(live, member.ID)
		} else {
			down = append(down, member.ID)
		}
	}
	return live, down
}

// pairHolders are the members outside a pair's copy-set rule whose committed SEEDED bit for
// the pair is still set (BUG-0834). The bit is cleared by the member's RETIRE, which commits
// only after its deletion gate passed (seeding section 8), so a member that left the copy set
// keeps it exactly while it may hold acknowledged writes that no copy has: an activation adds
// a copy before that copy holds the data.
type pairHolders struct {
	// live may answer for their position: active or leaving.
	live []string
	// down are committed down: what only they hold may come back with them, until they are
	// declared dead.
	down []string
	// dead were declared dead: a member that returns after that is a new identity holding
	// nothing, so what only they held is gone.
	dead []string
}

// without is the holders that are not in names.
func (p pairHolders) without(names []string) pairHolders {
	keep := func(ids []string) []string {
		return slices.DeleteFunc(slices.Clone(ids), func(id string) bool { return slices.Contains(names, id) })
	}
	return pairHolders{live: keep(p.live), down: keep(p.down), dead: keep(p.dead)}
}

// leftHolding names the old copies of the pair's hold that today's copy set leaves out and whose
// committed SEEDED bit for the pair is still set: holders outside the copy set that the hold asks
// as copies. The cost is the hold's old copies times the SEEDED rows. Callers hold h.mu.
func (h *Handoff) leftHolding(key pairKey, oldCopies []string, rf int) []string {
	var left []string
	now := h.table.Copies(key.slot, rf)
	for _, id := range oldCopies {
		inSet := slices.ContainsFunc(now, func(member cluster.Member) bool { return member.ID == id })
		if id != h.cfg.Self && !inSet && h.holdsSeededBit(id, key) {
			left = append(left, id)
		}
	}
	return left
}

// holdersOf lists the pair's holders other than self and the members in skip. A joining
// member's pulled pairs carry its bit too, but a joiner is in no copy set, never counted for a
// write concern, and so holds no acknowledged write the copy set did not; waiting for one
// would hold every promotion of the pairs it pulled. The cost is one bit read per committed
// SEEDED row (members x databases). Callers hold h.mu.
func (h *Handoff) holdersOf(slot uint16, db uint64, skip []string) pairHolders {
	var found pairHolders
	for _, row := range h.seeded {
		if uint64(row.DBID) != db || row.Node == h.cfg.Self || slices.Contains(skip, row.Node) {
			continue
		}
		if set, err := machine.Bit(row.Bits, slot); err != nil || !set {
			continue
		}
		switch h.states[row.Node] {
		case cluster.MemberActive, cluster.MemberLeaving:
			found.live = append(found.live, row.Node)
		case cluster.MemberDown:
			found.down = append(found.down, row.Node)
		case cluster.MemberDead, cluster.MemberRemoved:
			found.dead = append(found.dead, row.Node)
		}
	}
	return found
}

// Holders lists the members other than this node that hold the pair's committed SEEDED bit
// and may answer: active or leaving. A catch-up asks them besides the copy set, so a copy that
// is behind can read from a holder that left the copy set and still has every acknowledged
// write (BUG-0834).
func (h *Handoff) Holders(slot uint16, db uint64) []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.holdersOf(slot, db, nil).live
}

// handoffDemandWindow is how long after a caller found a pair held that Tick still advances it
// ahead of the pairs nobody asked about.
const handoffDemandWindow = 30 * time.Second

// demandLocked records that a caller just found hp held. Callers hold h.mu.
func (h *Handoff) demandLocked(key pairKey, hp *handoffPair) {
	hp.demandedAt, hp.demanded = h.cfg.Clock.BootNow(), true
	h.noteHeldLocked(key, hp)
}

// noteRestartOpened writes the one line of a restart wave's first hold. A list or a count opens
// thousands at once and a create bucket one per attempt, so a line per hold would flood the log;
// the release line carries the count. Callers hold h.mu.
func (h *Handoff) noteRestartOpened(key pairKey, bound time.Duration) {
	h.restartWaveOpened++
	if h.restartWave {
		return
	}
	h.restartWave, h.restartWaveAt = true, h.cfg.Clock.BootNow()
	slog.Info("restart holds opened: this node restarted, so each pair it owns is held at its first use until the copies it had are proved stopped and it has caught up to them",
		"first_slot", key.slot, "db", key.db, "stop_bound_left", max(0, bound-(h.restartWaveAt-h.bootedAt)),
		"hint", "a copy that does not answer keeps its pairs held; run 'nodes' to see whether one is down")
}

// noteRestartReleased writes the one line of a restart wave's end, when a Tick finds no restart
// hold open (open counts those still open after its RetryTick step), with how many the wave held
// and how long. A pair proved later in the same Tick ends the wave on the next one. Callers hold h.mu.
func (h *Handoff) noteRestartReleased(open int, now time.Duration) {
	if !h.restartWave || open > 0 {
		return
	}
	slog.Info("restart holds released: every pair held since the restart proved its copies stopped and caught up to them",
		"pairs", h.restartWaveOpened, "took", now-h.restartWaveAt)
	h.restartWave, h.restartWaveOpened = false, 0
}

// handoffNotReadyRecheck is how long a held pair whose own copy takes no record waits for its seed
// before its catch-up is tried again. The wait ends sooner, on the next Tick, when the copy is
// ready. The retry is for a source whose log moved past what the seed started from, which only a
// catch-up's answer (LOG_BELOW_HORIZON, a divergent chunk) turns into a reset of the pair (BUG-1048).
const handoffNotReadyRecheck = 5 * time.Second

// notReadyRecheckFor is how long this pair waits for its seed before its catch-up is looked at
// again: handoffNotReadyRecheck less up to a second, fixed by the pair. Every pair of a restart
// was given the same 5 s from the same Tick, so they all looked again in one burst (BUG-1032
// review S4). The shortening is derived from the pair, not drawn, so a replay waits the same.
func notReadyRecheckFor(key pairKey) time.Duration {
	spread := (uint64(key.slot)*2654435761 + key.db*40503) % 1000
	return handoffNotReadyRecheck - time.Duration(spread)*time.Millisecond
}

// heldNoteEvery is the least time between two log lines about a refusal on a held pair.
const heldNoteEvery = 10 * time.Second

// heldReason names the barrier condition a pair is still waiting for, for the log line and for
// nobody's logic: the same three conditions BarrierPair.maybeReady needs.
func heldReason(hp *handoffPair) string {
	switch {
	case hp.barrier.Hold == machine.HoldSending:
		return "its handoff to the new owner is still open"
	case !hp.barrier.StopProved:
		return "the previous owner is not yet proved stopped"
	case !hp.targetKnown:
		return "the copies' positions are not all in yet"
	case hp.ownNotReady:
		return "this node's own copy of the pair is not ready yet: the pair opens once its seed has ended"
	case !hp.caughtUp || !hp.barrier.Current:
		return "the pair is catching up to its copies"
	}
	return "its catch-up is not yet applied through the target"
}

// noteHeldLocked writes, at most once per heldNoteEvery, which pair a client was just refused on
// and which condition it waits for, with how many pairs are held in all. Before this the
// refusal reached only the client, and a hold that stayed could not be told from one that was
// slow (BUG-0973, BUG-0974). It is INFO: a hold after a restart or during a handoff is expected
// and clears by itself, so it asks nothing of an operator. Callers hold h.mu.
func (h *Handoff) noteHeldLocked(key pairKey, hp *handoffPair) {
	if time.Since(h.heldNoted) < heldNoteEvery {
		return
	}
	h.heldNoted = time.Now()
	held := 0
	for _, other := range h.pairs {
		if other.barrier.Hold != machine.HoldNone {
			held++
		}
	}
	slog.Info("a request was refused on a held pair",
		"slot", key.slot, "db", key.db, "waiting_for", heldReason(hp), "pairs_held", held,
		"hint", "a restarted node serves each pair after it proves its former copies stopped; the pairs held fall as it does")
}

// Demand tells the Handoff that a caller found the pair held, so the next Tick advances it before
// the pairs nobody has asked about. A list or a count acquires every slot the node owns, so one
// touch after a restart opens thousands of holds, and a Tick advances a bounded number of them;
// without this the pair a client was refused on waited for every pair ahead of it in slot order
// (BUG-0973). It must not be called under a pair lock.
func (h *Handoff) Demand(slot uint16, db uint64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if hp := h.pairs[pairKey{slot, db}]; hp != nil && hp.barrier.Hold == machine.HoldAwaiting {
		h.demandLocked(pairKey{slot, db}, hp)
	}
}

// handoffAdvancePerTick caps how many awaiting pairs one Tick advances, and
// handoffAdvanceBudget caps the time it spends doing so. A restart makes every pair a node
// owns provable on the same Tick (they share the boot instant), and each advance is up to
// rf-1 position queries and a catch-up; Tick is the supervisor's last step, so a long Tick
// delays the failure detector and every later step (since lease-renewer-cadence S2 it no
// longer delays the lease renewal, which runs on its own goroutine).
// The pairs left over are advanced by the following Ticks, in rotation.
//
// Since the target's positions come from one batch per database and peer and the catch-up
// source's from shared rounds (BUG-0973), an advance is mostly waiting, so the cap is a whole
// database's slots and the workers are many: at 1024 pairs and 16 workers a Tick, measured on the
// harness with twelve databases, the cap and then the workers were what kept a restarted follower
// held (9.3 s, against 3.7 s at 8192 and 64). The batch wait and the budget still bound the
// Tick's time.
const (
	handoffAdvancePerTick = 8192
	handoffAdvanceBudget  = 250 * time.Millisecond
	// handoffAdvanceWorkers is how many pairs one Tick advances at the same time.
	handoffAdvanceWorkers = 64
	// handoffDemandWorkers is how many of those workers demanded pairs may hold at once, so the
	// rotation always has workers even while every demanded pair waits on a silent copy.
	handoffDemandWorkers = handoffAdvanceWorkers / 2
	// handoffBatchWait is how long a Tick waits for its POSITION_BATCH_REPLY messages before it
	// hands pairs out, while the batches come back in time. A batch not back by then leaves its
	// pairs to the single query, so a slow or hung peer, or a batch too large to answer in time,
	// costs one wait and never holds a pair for good (BUG-0973 review R2).
	handoffBatchWait = 100 * time.Millisecond
	// handoffBatchWaitMax is the longest a Tick waits for its batches. A Tick whose batch was late
	// doubles the next Tick's wait up to this (Handoff.batchWait): on a host short of CPU the
	// batches of a restart came back in 110 to 190 ms, and each Tick that missed them by that
	// little asked thousands of pairs one by one instead (BUG-1032). A peer that never answers
	// costs each Tick this wait and no more; it is kept at the budget because Tick is the
	// supervisor's last step and a longer one delays the failure detector.
	handoffBatchWaitMax = 250 * time.Millisecond
	// handoffLateBatchMax is how long a batch call lives after its Tick stopped waiting for it, and
	// at most in all: a peer that never answers costs one call per peer and database for this long
	// and no more (BUG-1032, cause 4). It is a call's whole life, dial included. A call holds its
	// peer's main lane (one connection; ChannelClient.CallTimed's turn) while it is out, and
	// HANDOFF_READY and the single queries to that peer queue behind it, so the bound is half the
	// link's linkCallTimeout and the second after which peer.Network calls a peer silent.
	handoffLateBatchMax = time.Second
	// handoffLateAnswerKeep is how long after it ended a late call's answer is still used. The
	// answer was asked after the old owner was proved stopped, nobody orders on the pair meanwhile,
	// so its age does not make it wrong; this only bounds what a node that no longer asks holds.
	handoffLateAnswerKeep = 2 * time.Second
	// handoffBatchesPerPeer is how many batch calls of a Tick may be started toward one peer at once.
	// The cap is per peer, so a peer that never answers can hold only its own calls (review R1). The
	// calls ride the peer's main lane, which is one connection per peer (peer.Network), so in fact one
	// batch per peer is on the wire at a time and the others wait for that connection (review N2).
	handoffBatchesPerPeer = 16
)

// batchPeer is one POSITION_BATCH_QUERY of a Tick: a peer and a database.
type batchPeer struct {
	peer string
	db   uint64
}

// batchCall is one POSITION_BATCH_QUERY. A Tick waits for it for its batch wait; a call not back by
// then keeps running for at most handoffLateBatchMax and a later Tick uses its answer (BUG-1032,
// cause 4). The sender goroutine writes slots' answer fields and then closes done; a reader looks at
// them only after done is closed.
type batchCall struct {
	slots []uint16
	// plans is the entry each slot's pair had, and its gen, when the call was planned. A later Tick
	// uses the answer for a pair only when the pair is still that entry at that gen.
	plans   map[uint16]plannedPair
	entries []PositionBatchEntry
	err     error
	// unanswered says the call ended on a deadline, or was never sent: its pairs ask with the
	// single query.
	unanswered bool
	// took is how long an answered call was out; finishedAt is when it ended, on the boot clock.
	took       time.Duration
	finishedAt time.Duration
	done       chan struct{}
	// started is set when the call is on the wire (a sender slot was free).
	started atomic.Bool
	// late is the current Tick's view: the call was not answered within that Tick's batch wait, so
	// its pairs ask with the single query. Written only by the Tick, before its workers run.
	late bool
}

// positionBatch is one Tick's batched position answers (BUG-0973). The Tick sends its batches, waits
// for them up to its batch wait, and only then hands pairs out, so the workers read it without a
// lock and no worker reads a pair's entry while the batch is out. A batch not back by then leaves its
// pairs to the single query (review R2: without that fallback, one that never fitted the budget held
// its pairs for good).
//
// Each pair's answers count only for the entry they were planned for, at the gen it had then: a
// further epoch fed meanwhile changes the copies to ask, and a pair freed and opened again while the
// batch was out is a new entry whose gen starts again (review F1); either way its proof asks again.
// Cost: one call per (peer, database) and one planned entry per batched pair, freed with the Tick;
// one goroutine per call for at most handoffBatchWaitMax.
type positionBatch struct {
	planned map[pairKey]plannedPair
	calls   map[batchPeer]*batchCall
}

// plannedPair is the entry a pair's answers were asked for, and its gen then.
type plannedPair struct {
	hp  *handoffPair
	gen uint64
}

// answer is peer name's batch entry for the pair. ok is false when the batch holds no answer for that
// entry at that gen (hp and gen are what the caller read under h.mu), or the peer's batch was late;
// the caller then asks with the single query.
func (b *positionBatch) answer(name string, key pairKey, hp *handoffPair, gen uint64) (entry PositionBatchEntry, ok bool, err error) {
	if b == nil {
		return PositionBatchEntry{}, false, nil
	}
	if planned, found := b.planned[key]; !found || planned.hp != hp || planned.gen != gen {
		return PositionBatchEntry{}, false, nil
	}
	call := b.calls[batchPeer{peer: name, db: key.db}]
	if call == nil || call.late || call.unanswered || !call.asked(key.slot, hp, gen) {
		return PositionBatchEntry{}, false, nil
	}
	if call.err != nil {
		return PositionBatchEntry{}, true, call.err
	}
	entry, err = batchEntryFor(call.slots, call.entries, key.slot)
	return entry, true, err
}

// asked says the call was planned for this entry of the slot's pair at this gen. A call carried
// over from an earlier Tick answers only for what it was asked: a pair fed an epoch since, or freed
// and opened again, is another entry or has another gen, and asks again.
func (c *batchCall) asked(slot uint16, hp *handoffPair, gen uint64) bool {
	plan, found := c.plans[slot]
	return found && plan.hp == hp && plan.gen == gen
}

// positionsOf lists the answers the batch holds for the pair's entry hp at gen, for the pair's
// catch-up (BUG-1049). Like answer, it gives nothing for another entry or gen, so a further epoch
// between the batch and the catch-up leaves every copy to be asked again. A batch that was late or
// failed has no entries, so it gives none, and an entry with no position (the peer's boot replay
// is unfinished) is left out: the catch-up asks those members itself, as it asked every member
// before. Planned pairs are stop-proved (Tick), so every answer here was asked after the old owner
// was proved stopped.
func (b *positionBatch) positionsOf(key pairKey, hp *handoffPair, gen uint64) PairPositions {
	if b == nil {
		return nil
	}
	if planned, found := b.planned[key]; !found || planned.hp != hp || planned.gen != gen {
		return nil
	}
	var known PairPositions
	for ask, call := range b.calls {
		if ask.db != key.db || call.late || call.unanswered || !call.asked(key.slot, hp, gen) {
			continue
		}
		index, asked := slices.BinarySearch(call.slots, key.slot)
		if !asked || index >= len(call.entries) || call.entries[index].Slot != key.slot || call.entries[index].State == PositionBatchReplaying {
			continue
		}
		if known == nil {
			known = PairPositions{}
		}
		known[ask.peer] = PositionReply{Slot: key.slot, DB: key.db, State: call.entries[index].State, AppliedPos: call.entries[index].AppliedPos}
	}
	return known
}

// noteLateBatch logs a batch not sent or not answered within the Tick's batch wait, at most once
// per batchLateNoteEvery: its pairs ask with the single query, the slow path at thousands of pairs.
func (h *Handoff) noteLateBatch(ask batchPeer, slots int, wait time.Duration) {
	now := time.Now().UnixNano()
	last := h.lateNoted.Load()
	if now-last < int64(batchLateNoteEvery) || !h.lateNoted.CompareAndSwap(last, now) {
		return
	}
	stats := h.BatchStats()
	slog.Info("a position batch was not answered in time, so its pairs are asked one by one",
		"peer", ask.peer, "db", ask.db, "slots", slots, "wait", wait, "next_wait", min(2*wait, handoffBatchWaitMax),
		"batches_sent", stats.Sent, "batches_late", stats.Late, "batches_not_sent", stats.NotSent, "late_slots", stats.LateSlots,
		"hint", "a slow or loaded peer delays a restarted node's held pairs; run 'nodes' to see its state")
}

// planBatch lists, for the pairs a Tick is about to advance, every peer and database to ask and
// the slots to name: each pair that still needs its target, asked of the members its Target asks
// (the old copies and the holders outside the copy set), this node excepted. Callers hold h.mu.
func (h *Handoff) planBatch(keys []pairKey) (map[batchPeer][]uint16, map[pairKey]plannedPair) {
	asks := map[batchPeer][]uint16{}
	planned := map[pairKey]plannedPair{}
	for _, key := range keys {
		hp := h.pairs[key]
		// Tick hands over stop-proved awaiting pairs only, so those two clauses do not fire today. They
		// stay as defence: positionsOf rests on every planned pair being stop-proved (BUG-1049).
		if hp == nil || hp.targetKnown || !hp.copiesKnown || hp.barrier.Hold != machine.HoldAwaiting || !hp.barrier.StopProved {
			continue
		}
		planned[key] = plannedPair{hp: hp, gen: hp.gen}
		holders := h.holdersOf(key.slot, key.db, slices.Concat(hp.oldCopies, hp.oldDown))
		for _, name := range slices.Concat(hp.oldCopies, holders.live) {
			if name == h.cfg.Self {
				continue
			}
			ask := batchPeer{peer: name, db: key.db}
			asks[ask] = append(asks[ask], key.slot)
		}
	}
	for ask, slots := range asks {
		slices.Sort(slots)
		asks[ask] = slices.Compact(slots)
	}
	return asks, planned
}

// askBatch starts the planned batches, at most handoffBatchesPerPeer to one peer at a time, and
// waits for them for at most batchWait. A batch that failed, or whose reply does not name exactly
// the slots asked, stands as that error for every pair it named: the peer is silent for those pairs,
// as a failed single query is. One not sent or not answered by then is late, and its pairs ask with
// the single query this Tick.
//
// A late batch is not cut with its Tick (BUG-1032, cause 4). Its call runs on, for at most
// handoffLateBatchMax and until Close, and the next Tick that asks the same peer and database
// takes it back: still out, it waits for it again and sends nothing; answered, its answer stands
// for the next Tick's pairs that are still the entries it was asked for (batchCall.asked).
// Cutting it dropped the connection with the call and made the next batch pay a new dial.
func (h *Handoff) askBatch(ctx context.Context, batchWait time.Duration, asks map[batchPeer][]uint16, planned map[pairKey]plannedPair) *positionBatch {
	batch := &positionBatch{planned: planned, calls: make(map[batchPeer]*batchCall, len(asks))}
	h.dropStaleCarry()
	if len(asks) == 0 {
		return batch
	}
	wait, cancel := context.WithTimeout(ctx, batchWait)
	defer cancel()
	var wg sync.WaitGroup
	for ask, slots := range asks {
		call := h.callFor(ask, slots, planned)
		batch.calls[ask] = call
		wg.Add(1)
		go func() {
			defer wg.Done()
			select {
			case <-call.done:
				if !call.unanswered {
					return
				}
			case <-wait.Done():
			}
			if !call.started.Load() {
				h.batchNotSent.Add(1)
			} else {
				h.batchLate.Add(1)
			}
			h.markLate(call, ask, batchWait)
		}()
	}
	wg.Wait()
	h.mu.Lock()
	for ask, call := range batch.calls {
		if h.carry[ask] == call && !call.late {
			delete(h.carry, ask)
		}
	}
	h.mu.Unlock()
	return batch
}

// dropStaleCarry forgets carried calls that ended and whose answer is too old to use, so a peer
// that is no longer asked leaves nothing behind.
func (h *Handoff) dropStaleCarry() {
	now := h.cfg.Clock.BootNow()
	h.mu.Lock()
	defer h.mu.Unlock()
	for ask, call := range h.carry {
		select {
		case <-call.done:
			if call.err != nil || call.unanswered || now-call.finishedAt > handoffLateAnswerKeep {
				delete(h.carry, ask)
			}
		default:
		}
	}
}

// callFor is the call for ask: the carried one while it is still out or holds a usable answer, and
// otherwise a new one. At most one call per peer and database exists, so a peer slower than the
// wait is not asked again by each Tick. Slots of the Tick's plan that the carried call was not
// asked about ask with the single query until that call is used or ends; only then is a new batch
// sent for them.
func (h *Handoff) callFor(ask batchPeer, slots []uint16, planned map[pairKey]plannedPair) *batchCall {
	h.mu.Lock()
	defer h.mu.Unlock()
	if carried := h.carry[ask]; carried != nil {
		carried.late = false
		return carried
	}
	call := &batchCall{slots: slots, plans: make(map[uint16]plannedPair, len(slots)), done: make(chan struct{})}
	for _, slot := range slots {
		call.plans[slot] = planned[pairKey{slot: slot, db: ask.db}]
	}
	if h.closed {
		call.err = errors.New("the node is stopping, so no position batch was sent")
		close(call.done)
		return call
	}
	h.carry[ask] = call
	if h.senders[ask.peer] == nil {
		h.senders[ask.peer] = make(chan struct{}, handoffBatchesPerPeer)
	}
	h.lateCalls.Add(1)
	go h.runBatch(call, ask, h.senders[ask.peer])
	return call
}

// runBatch sends one batch call and records its end. It ends at the latest handoffLateBatchMax
// after it started, or when Close ends h.life.
func (h *Handoff) runBatch(call *batchCall, ask batchPeer, senders chan struct{}) {
	defer h.lateCalls.Done()
	defer close(call.done)
	ctx, cancel := context.WithTimeout(h.life, handoffLateBatchMax)
	defer cancel()
	defer func() { call.finishedAt = h.cfg.Clock.BootNow() }()
	select {
	case senders <- struct{}{}:
	case <-ctx.Done():
		call.unanswered = true
		return
	}
	defer func() { <-senders }()
	call.started.Store(true)
	h.batchSent.Add(1)
	sent := time.Now()
	entries, err := h.cfg.Link.QueryPositions(ctx, ask.peer, ask.db, call.slots)
	if err == nil {
		err = matchPositionBatch(call.slots, entries)
	}
	switch {
	case err == nil:
		call.entries, call.took = entries, time.Since(sent)
	case ctx.Err() != nil || errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, context.DeadlineExceeded):
		// A deadline is lateness whichever timer fired first: the link's socket deadline often
		// fires just before the context's (review N3), and a late batch's pairs ask singly.
		call.unanswered = true
	default:
		h.batchFailed.Add(1)
		call.err = fmt.Errorf("asking %s for its positions of %d slots of database %d in one batch: %w", ask.peer, len(call.slots), ask.db, err)
	}
}

// markLate sends a batch's pairs to the single query for this Tick and counts and logs it.
func (h *Handoff) markLate(call *batchCall, ask batchPeer, wait time.Duration) {
	call.late = true
	h.batchLateSlots.Add(uint64(len(call.slots)))
	h.noteLateBatch(ask, len(call.slots), wait)
}

// nextBatchWait is how long the next Tick waits for its batches, given that this one waited wait
// for batch. A late batch doubles it, up to handoffBatchWaitMax: asking again with the wait the
// peer just missed would only send the same pairs to the single query again (BUG-1032). It stays
// raised while an answered batch still took more than half of handoffBatchWait, so a peer that
// answers at about the base wait does not swing between in time and late, and goes back to
// handoffBatchWait once the answers are fast again. A Tick that sent no batch says nothing.
func nextBatchWait(wait time.Duration, batch *positionBatch) time.Duration {
	if len(batch.calls) == 0 {
		return wait
	}
	slowest := time.Duration(0)
	for _, call := range batch.calls {
		if call.late {
			return min(2*wait, handoffBatchWaitMax)
		}
		slowest = max(slowest, call.took)
	}
	if slowest > handoffBatchWait/2 {
		return wait
	}
	return handoffBatchWait
}

// Tick is the retransmission clock. Call it once after each OnEpoch and then every
// replication.handoff_retry_ms. It resends HANDOFF_REQ and HANDOFF_STOPPED for every
// pair still in sending (one message per peer and database), lets the lease bound prove
// an unreachable old owner stopped, and drives each awaiting pair whose old owner is
// proved stopped through its target, its catch-up and READY. It returns every failure; a
// failed step is simply tried again on the next Tick.
func (h *Handoff) Tick(ctx context.Context) error {
	var out handoffOut
	now := h.cfg.Clock.BootNow()
	var awaiting, demanded []pairKey
	h.mu.Lock()
	keys := make([]pairKey, 0, len(h.pairs))
	for key := range h.pairs {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].db != keys[j].db {
			return keys[i].db < keys[j].db
		}
		return keys[i].slot < keys[j].slot
	})
	restartOpen, awaitingOpen := 0, int64(0)
	for _, key := range keys {
		hp := h.pairs[key]
		act := h.apply(key, hp, machine.RetryTick{At: now})
		if hp.restartHold && hp.barrier.Hold != machine.HoldNone {
			restartOpen++
		}
		if hp.barrier.Hold == machine.HoldAwaiting {
			awaitingOpen++
		}
		h.queue(key, hp, act, &out)
		if hp.barrier.Hold == machine.HoldAwaiting && hp.barrier.StopProved {
			if hp.demanded && now-hp.demandedAt < handoffDemandWindow {
				demanded = append(demanded, key)
			} else {
				awaiting = append(awaiting, key)
			}
		}
		h.finish(key, hp)
	}
	// Pairs a caller was refused on are preferred, in their own rotation and on at most
	// handoffDemandWorkers workers at once, so a silent copy that keeps some of them from opening
	// starves neither the other demanded pairs nor the rest (BUG-0973).
	demanded = rotateAfter(demanded, h.demandAfter, h.demandStarted)
	awaiting = rotateAfter(awaiting, h.advanceAfter, h.advanceStarted)
	// The positions every pair's Target needs are asked first, one POSITION_BATCH_QUERY per
	// database and peer for the pairs this Tick can hand out (BUG-0973).
	h.noteRestartReleased(restartOpen, now)
	h.awaitingHolds.Store(awaitingOpen)
	asks, planned := h.planBatch(slices.Concat(demanded[:min(len(demanded), handoffAdvancePerTick)], awaiting[:min(len(awaiting), handoffAdvancePerTick)]))
	batchWait := max(h.batchWait, handoffBatchWait)
	h.mu.Unlock()
	var errs []error
	batch := h.askBatch(ctx, batchWait, asks, planned)
	h.mu.Lock()
	h.batchWait = nextBatchWait(batchWait, batch)
	h.mu.Unlock()
	// The budget starts once the batches are in or given up: a wait raised after a late batch
	// must not eat the time the pairs are handed out in. A Tick is bounded by the batch wait
	// plus the budget, 500 ms at most, and by its workers' calls already out.
	budget, cancel := context.WithTimeout(ctx, handoffAdvanceBudget)
	defer cancel()
	// A pair's advance is mostly waiting for the copies' positions, so a restart's thousands of
	// holds are advanced handoffAdvanceWorkers at a time inside the same budget (BUG-0973). A pair
	// is handed out only while the budget lasts, and each rotation's cursor follows the last pair
	// handed out, so a pair the budget did not reach comes first on the next Tick.
	var (
		wg                         sync.WaitGroup
		errMu                      sync.Mutex
		lastDemanded, lastAwaiting *pairKey
		slots                      = make(chan struct{}, handoffAdvanceWorkers)
		demandSlots                = make(chan struct{}, handoffDemandWorkers)
	)
	run := func(key pairKey, release func()) {
		wg.Add(1)
		go func() {
			defer func() { release(); wg.Done() }()
			if err := h.advance(budget, key, &out, batch); err != nil && (budget.Err() == nil || ctx.Err() != nil) {
				errMu.Lock()
				errs = append(errs, err)
				errMu.Unlock()
			}
		}()
	}
	freeSlot := func() { <-slots }
	runDemanded := func() {
		key := demanded[0]
		demanded, lastDemanded = demanded[1:], &key
		run(key, func() { <-demandSlots; freeSlot() })
	}
handOut:
	for handed := 0; handed < handoffAdvancePerTick && len(demanded)+len(awaiting) > 0; handed++ {
		select {
		case slots <- struct{}{}:
		case <-budget.Done():
			break handOut
		}
		if budget.Err() != nil {
			// select picks at random when a worker came free as the budget ended: no pair is handed
			// an ended context, and it stays first for the next Tick.
			freeSlot()
			break handOut
		}
		switch {
		case len(demanded) > 0 && len(awaiting) > 0:
			select {
			case demandSlots <- struct{}{}:
				runDemanded()
				continue
			default: // every demand worker is busy: the rotation takes this one
			}
		case len(demanded) > 0:
			select {
			case demandSlots <- struct{}{}:
				if budget.Err() != nil {
					// The same random select choice as above, for a demand worker.
					<-demandSlots
					freeSlot()
					break handOut
				}
				runDemanded()
				continue
			case <-budget.Done():
				freeSlot()
				break handOut
			}
		}
		key := awaiting[0]
		awaiting, lastAwaiting = awaiting[1:], &key
		run(key, freeSlot)
	}
	wg.Wait()
	h.mu.Lock()
	if lastDemanded != nil {
		h.demandAfter, h.demandStarted = *lastDemanded, true
	}
	if lastAwaiting != nil {
		h.advanceAfter, h.advanceStarted = *lastAwaiting, true
	}
	h.mu.Unlock()
	errs = boundPairErrors(errs)
	errs = append(errs, h.flush(ctx, &out))
	return errors.Join(errs...)
}

// handoffErrorsListed is how many failing pairs one Tick's error spells out. The caller logs
// the error as one record, and each pair's error is a full sentence (BUG-0911).
const handoffErrorsListed = 3

// boundPairErrors keeps the first handoffErrorsListed errors and replaces the rest with
// their count, because a failover can fail 256 pairs in one Tick for the same reason and
// the joined sentences reached 140 KB per record. Not a truncation of the text: the
// listed pairs stay whole so an operator still sees which slot and why.
func boundPairErrors(pairErrs []error) []error {
	if len(pairErrs) <= handoffErrorsListed {
		return pairErrs
	}
	bounded := slices.Clone(pairErrs[:handoffErrorsListed])
	return append(bounded, fmt.Errorf("%d pairs failed to advance this Tick and the first %d are listed; the other %d likely share the cause. Fix it and they retry on the next Tick; run 'nodes' to see which members are down",
		len(pairErrs), handoffErrorsListed, len(pairErrs)-handoffErrorsListed))
}

// rotateAfter starts the sorted pairs after the cursor, the last one the previous Tick handed
// out, so a pair that cannot open (a silent copy) does not keep the pairs behind it from being
// asked. started false means no Tick handed one out yet.
func rotateAfter(sorted []pairKey, after pairKey, started bool) []pairKey {
	if !started || len(sorted) == 0 {
		return sorted
	}
	start := sort.Search(len(sorted), func(i int) bool {
		a := sorted[i]
		return a.db > after.db || (a.db == after.db && a.slot > after.slot)
	})
	return append(slices.Clone(sorted[start:]), sorted[:start]...)
}

// MaybeSendReady takes one awaiting pair as far toward HANDOFF_READY as its facts allow:
// the old owner must be proved stopped, then the old copy set is asked for the target,
// then the pair catches up, and READY is sent only when the pair is current and its
// applied position (fsynced in its own log, then applied) has reached the target. It is
// a no-op for a pair that is not awaiting or whose old owner is not proved stopped.
func (h *Handoff) MaybeSendReady(ctx context.Context, slot uint16, db uint64) error {
	var out handoffOut
	err := h.advance(ctx, pairKey{slot, db}, &out, nil)
	return errors.Join(err, h.flush(ctx, &out))
}

// advance is the awaiting side's step for one pair. The I/O (position queries, catch-up)
// runs outside h.mu; a result that arrives after a further epoch change is dropped. batch is the
// Tick's batched positions, nil outside a Tick.
func (h *Handoff) advance(ctx context.Context, key pairKey, out *handoffOut, batch *positionBatch) error {
	h.mu.Lock()
	hp := h.pairs[key]
	if hp == nil || hp.barrier.Hold != machine.HoldAwaiting || !hp.barrier.StopProved || !hp.copiesKnown {
		h.mu.Unlock()
		return nil
	}
	planned, gen, needTarget, needCatchUp, from := hp, hp.gen, !hp.targetKnown, !hp.caughtUp, hp.fromEpoch
	waitingOnSeed := hp.ownNotReady && h.cfg.Clock.BootNow() < hp.seedRecheckAt
	h.mu.Unlock()

	if needTarget {
		if _, err := h.target(ctx, key.slot, key.db, from, batch); err != nil {
			return err
		}
	}
	if needCatchUp && waitingOnSeed && h.cfg.Ready != nil && !h.cfg.Ready(key.slot, key.db) {
		// The last catch-up of this hold found a copy ahead, fetched its records and could apply
		// none, because this node's own copy takes no record until its seed ends. Fetching them
		// again every Tick gets the same answer from a source busy with other pairs. The pair
		// stays held, which is what the unchanged barrier says until a catch-up marks it current,
		// so no read or write is served on it meanwhile (BUG-1032, cause 3).
		return nil
	}
	if needCatchUp {
		// The positions this Tick's batch brought for this hold, which also set its target above,
		// stand for the catch-up's own asks: asking each copy again, pair by pair, was what bounded
		// a restarted member's release on a loaded host (BUG-1049).
		err := h.cfg.CatchUp.CatchUpKnowing(ctx, key.slot, key.db, batch.positionsOf(key, planned, gen))
		if err != nil {
			return fmt.Errorf("catching up slot %d of database %d before HANDOFF_READY: %w", key.slot, key.db, err)
		}
	}
	current := h.cfg.CatchUp.IsCurrent(key.slot, key.db)
	// A pair that is not current while this node's own copy takes no record waits for its seed, not
	// for the catch-up, and the hold's log line says so (BUG-1048).
	ownNotReady := !current && h.cfg.Ready != nil && !h.cfg.Ready(key.slot, key.db)

	h.mu.Lock()
	defer h.mu.Unlock()
	hp = h.pairs[key]
	if hp == planned {
		hp.ownNotReady = ownNotReady
		if ownNotReady {
			hp.seedRecheckAt = h.cfg.Clock.BootNow() + notReadyRecheckFor(key)
		}
	}
	// The same entry, not only the same gen: a pair freed and opened again meanwhile starts its gen
	// again, and the catch-up above was run for the entry before it (review F1).
	if hp != planned || hp.gen != gen || hp.barrier.Hold != machine.HoldAwaiting || !hp.targetKnown {
		return nil
	}
	// The applied position is the pair's own record: it moves only after the record is applied, and
	// for a durable database after it is fsynced in this node's log; for a buffered one the barrier
	// makes the log durable first. It, and not the last chunk received, is what READY may claim.
	if h.cfg.Barrier != nil {
		if err := h.cfg.Barrier(); err != nil {
			return nil
		}
	}
	applied := h.cfg.Pairs.Snapshot(key.slot, key.db).AppliedPos
	act := h.apply(key, hp, machine.CatchUpDone{At: h.cfg.Clock.BootNow(), AppliedPos: applied, Target: hp.target, Current: current})
	h.queue(key, hp, act, out)
	// Not ready yet: the next step catches up again rather than trusting this one.
	hp.caughtUp = hp.barrier.Hold != machine.HoldAwaiting
	h.finish(key, hp)
	return nil
}

// Target asks the pair's old copy set for its positions and returns the highest, the
// position this node must apply through before its first. It
// needs answers from at least RF - majority + 1 of the copies at fromEpoch that are not
// committed down, counting only copies that report themselves ready; fewer is an error
// and a hold while a quorum could still form. When fewer such copies exist than the quorum
// needs and every one of them is accounted for (it answered, or said it is still seeding),
// the target is the highest position that answered and the pair is marked degraded; an
// unanswered live copy keeps the hold.
//
// The quorum covers writes acknowledged at majority; a degraded write is held by the copy that
// ordered it alone (BUG-0926). So the live predecessor (the owner at fromEpoch) must answer
// whatever the count, and a barrier that cannot name the epochs it missed (a restart hold, an
// epoch gap) needs an answer from every live copy, counting its own record as evidence only. So
// does a target whose required predecessor answers retired, evidence only: a stand-in displaced at
// RF 1 (BUG-0934) or an old owner whose own hold still owed an answer when the pair moved away
// (BUG-0926); its position raises the target. Under that every-copy rule the pair is degraded only
// when an old copy is committed down. A member committed down at fromEpoch is not among the
// copies: it held nothing that epoch ordered.
//
// Every holder outside the copy-set rule (holdersOf: a member that left the copy set and has
// not retired, BUG-0834) is asked too, and its position, ready or retired, raises the target;
// it never counts toward the quorum. A live holder that does not answer, or answers with an
// error (a pair deferred behind its log replay answers so), keeps the hold: its silence is no
// evidence that it holds less. A holder committed down keeps the hold until it is declared
// dead, the committed dead_ms (Settings.DeadMs, the failure detector's value) after it went
// down; a dead holder's data is out of reach, so the pair then
// opens on what the others hold and is marked degraded. The result is kept for CachedTarget.
func (h *Handoff) Target(ctx context.Context, slot uint16, db uint64, fromEpoch uint64) (cluster.Position, error) {
	return h.target(ctx, slot, db, fromEpoch, nil)
}

// target is Target reading each member's position from batch where it holds one for the pair at
// its current gen, and asking with the single query otherwise.
func (h *Handoff) target(ctx context.Context, slot uint16, db uint64, fromEpoch uint64, batch *positionBatch) (cluster.Position, error) {
	key := pairKey{slot, db}
	h.mu.Lock()
	hp := h.pairs[key]
	if hp == nil || hp.barrier.Hold != machine.HoldAwaiting || !hp.copiesKnown {
		h.mu.Unlock()
		return cluster.Position{}, fmt.Errorf("slot %d of database %d is not waiting on a handoff, so it has no catch-up target to ask for", slot, db)
	}
	if hp.fromEpoch != fromEpoch {
		current := hp.fromEpoch
		h.mu.Unlock()
		return cluster.Position{}, fmt.Errorf("the target of slot %d of database %d was asked for epoch %d and the open barrier moves it from epoch %d", slot, db, fromEpoch, current)
	}
	copies, rf, gen, down := slices.Clone(hp.oldCopies), hp.rf, hp.gen, len(hp.oldDown)
	required, everyCopy := requiredAnswers(hp, h.cfg.Self), hp.everyCopy
	// leftDown is not skipped: its members are holders, listed by their state today.
	holders := h.holdersOf(slot, db, slices.Concat(hp.oldCopies, hp.oldDown))
	left, orderer := slices.Clone(hp.leftDown), hp.orderer
	var replaced []string
	for _, id := range hp.oldDown {
		if h.states[id] == cluster.MemberJoining {
			// A replace committed it joining again and cleared its bits: a new life that holds nothing.
			replaced = append(replaced, id)
		}
	}
	deadAfter := h.deadAfter
	h.mu.Unlock()

	need := rf - (rf/2 + 1) + 1
	var best cluster.Position
	answers, notReady := 0, 0
	ordererReady := false
	var missing []error
	silent := map[string]error{}
	evidenceRequired := false
	for _, name := range copies {
		reply, counts, err := h.positionOf(ctx, batch, hp, gen, name, slot, db)
		if err != nil {
			if errors.Is(err, errCopyNotReady) {
				notReady++
			} else {
				silent[name] = err
			}
			missing = append(missing, err)
			continue
		}
		if best.Less(reply) {
			best = reply
		}
		if name == h.cfg.Self && slices.Contains(required, name) {
			// Evidence of what this node holds, never an answer for what it may have missed.
			notReady++
			continue
		}
		if !counts {
			// A copy that answered retired has left the copy set at the new epoch (the old owner
			// at RF 1, or a copy the move dropped), is back in it with its old record, or owes an
			// answer its own hold never had: either way its position is evidence of what is held,
			// but it is not a ready copy for the quorum.
			evidenceRequired = evidenceRequired || slices.Contains(required, name)
			notReady++
			continue
		}
		answers++
		ordererReady = ordererReady || name == orderer
	}
	if rf >= 2 && ordererReady {
		// The owner the pair was taken from is live and answered as a ready copy. It ordered every
		// write the down members of leftDown could hold as its copies, so nothing is held by them
		// alone: they are lost copies under the copy-set rule, as they were before BUG-1194, and
		// the pair does not wait for dead_ms. At replication factor 1 there is no such owner: the
		// only old copy is the member itself.
		holders = holders.without(left)
		down += len(left)
		replaced = nil
	}
	if evidenceRequired && !everyCopy {
		// The required predecessor answered with evidence only. It may be the only old copy (a
		// stand-in displaced at RF 1, BUG-0934), or its record may lack what a copy it was waiting
		// for ordered (BUG-0926): either way no quorum count can say what is missing, so this target
		// needs every live old copy, as a hold that cannot name the epochs it missed does, and the
		// predecessor's position still raises it.
		everyCopy, required = true, slices.Clone(copies)
	}
	var missingRequired []error
	for _, name := range required {
		if err, isSilent := silent[name]; isSilent {
			missingRequired = append(missingRequired, err)
		}
	}
	// A shortfall is transient while an answer could still arrive: at least need copies
	// exist that are not committed down. With fewer, a majority of the old copy set is
	// gone, no message can close the gap and a down member never returns (a member that returns is committed active again only after it asks (BUG-0754), and is excluded here while it is down), so the
	// highest position the survivors report is the best any survivor holds. Waiting
	// would not recover a write only the lost copies acknowledged (U57-15 puts that
	// inside the contract); it would turn the loss into an outage. That holds only when
	// every copy still alive is accounted for: one that did not answer may hold a write
	// the lost copies acknowledged with it, so it keeps the hold (a copy that answered
	// "seeding" holds no acknowledged write and is excluded).
	degraded := len(copies) < need && answers+notReady == len(copies)
	wayOut := holdWayOut
	if len(silent) > 0 {
		// Read only for the text of a hold that is about to be reported, so the Targets that
		// hear from every copy, a restart's thousands, pay nothing for it.
		h.mu.Lock()
		wayOut = silentWayOut(silent, h.leftHolding(key, copies, rf), deadAfter)
		h.mu.Unlock()
	}
	if !everyCopy && answers < need && !degraded {
		return cluster.Position{}, shortfallError(slot, db, shortfall{need: need, rf: rf, answers: answers, live: len(copies), down: down, fromEpoch: fromEpoch, missing: missing, wayOut: wayOut})
	}
	if len(missingRequired) > 0 {
		// A degraded write (fewer copies than the concern) is in no quorum: only the copy that
		// ordered it may hold it, and while that copy is live its silence is no evidence that it
		// holds less (BUG-0926).
		return cluster.Position{}, requiredSilentError(slot, db, fromEpoch, wayOut, missingRequired)
	}
	if everyCopy {
		// Every live copy answered, so whatever any of them holds is in best: only a copy committed
		// down can hold what nobody answered for (a copy committed down since the hold opened,
		// BUG-0926). With none down nothing is missing, however few of the answers counted.
		degraded = down > 0
	}
	if len(holders.down) > 0 {
		err := downHolderError(slot, db, holders.down, deadAfter)
		h.mu.Lock()
		h.noteHolder(db, holderWaiting, err.Error())
		h.mu.Unlock()
		return cluster.Position{}, err
	}
	held, err := h.holdersBest(ctx, batch, hp, gen, slot, db, holders.live)
	if err != nil {
		return cluster.Position{}, err
	}
	if best.Less(held) {
		best = held
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if current := h.pairs[key]; current == hp && hp.gen == gen && hp.barrier.Hold == machine.HoldAwaiting {
		hp.target, hp.targetKnown = best, true
		gone := slices.Concat(holders.dead, replaced)
		h.publishTarget(key, publishedTarget{position: best, degraded: degraded || len(gone) > 0}, true)
		if degraded {
			h.noteDegraded(slot, db, shortfall{need: need, rf: rf, answers: answers, live: len(copies), down: down, fromEpoch: fromEpoch})
		}
		if len(gone) > 0 {
			h.noteHolder(db, holderDead, fmt.Sprintf(
				"slot %d of database %d opens without %s, which held a copy of the pair that the copy set had not taken over and will not answer for it again (it was declared dead, removed, or replaced and is joining as a new member): acknowledged writes that only it held, if any, are gone. Run 'nodes' to see the members",
				slot, db, strings.Join(gone, ", ")))
		}
	}
	return best, nil
}

// holdersBest asks each live holder outside the copy set for its position and returns the
// highest that is evidence (ready or retired). A holder that is seeding again or deleting
// answers no evidence and holds nothing only it has. Any other failure, no answer or an error
// answer, is an error: the promotion waits for it.
func (h *Handoff) holdersBest(ctx context.Context, batch *positionBatch, hp *handoffPair, gen uint64, slot uint16, db uint64, holders []string) (cluster.Position, error) {
	var best cluster.Position
	var missing []error
	for _, name := range holders {
		reply, _, err := h.positionOf(ctx, batch, hp, gen, name, slot, db)
		switch {
		case err == nil:
			if best.Less(reply) {
				best = reply
			}
		case !errors.Is(err, errCopyNotReady):
			missing = append(missing, err)
		}
	}
	if len(missing) > 0 {
		return cluster.Position{}, fmt.Errorf("slot %d of database %d waits for a member that left its copy set and has not deleted its copy, which may hold acknowledged writes no copy has: nothing is ordered on the pair until it gives its position. Run 'nodes' to see whether it is up: %w",
			slot, db, errors.Join(missing...))
	}
	return best, nil
}

// downHolderError is the hold on a pair whose holder outside the copy set is committed down.
func downHolderError(slot uint16, db uint64, down []string, deadAfter time.Duration) error {
	names := strings.Join(down, ", ")
	return fmt.Errorf("slot %d of database %d waits for %s: it left the pair's copy set without deleting its copy, which may hold acknowledged writes that no live member has, and it is down. Nothing is ordered on the pair until it answers. Start %s again; if it cannot come back, it is declared dead %s after it went down (the cluster's committed dead_ms setting, which no command changes yet: BUG-0838) and the pair then opens without what only it held. Run 'nodes' to see its state",
		slot, db, names, names, deadAfter)
}

// holderNote names one kind of holder log line for one database.
type holderNote struct {
	db   uint64
	kind uint8
}

const (
	holderWaiting uint8 = iota + 1
	holderDead
)

// noteHolder logs a hold on, or an opening without, a holder outside the copy set once per
// database, kind and epoch, as noteDegraded does: a failover moves thousands of slots at once.
// Callers hold h.mu.
func (h *Handoff) noteHolder(db uint64, kind uint8, text string) {
	note := holderNote{db: db, kind: kind}
	if noted, seen := h.holderNoted[note]; seen && noted == h.epoch {
		return
	}
	if h.holderNoted == nil {
		h.holderNoted = map[holderNote]uint64{}
	}
	h.holderNoted[note] = h.epoch
	slog.Warn(text)
}

// noteDegraded logs a degraded target once per database and epoch, naming the first slot:
// a failover moves thousands of slots at once and each would repeat the same line. Callers
// hold h.mu.
func (h *Handoff) noteDegraded(slot uint16, db uint64, s shortfall) {
	if noted, seen := h.degradedNoted[db]; seen && noted == h.epoch {
		return
	}
	if h.degradedNoted == nil {
		h.degradedNoted = map[uint64]uint64{}
	}
	h.degradedNoted[db] = h.epoch
	slog.Warn(degradedNote(slot, db, s))
}

// degradedNote is the log line of a degraded target. It says a majority of the copies is down
// only when one is (fewer live copies than the answers the quorum needs, BUG-0926 S4); otherwise
// the pair opened after every live copy answered and only the copies committed down are missing.
func degradedNote(slot uint16, db uint64, s shortfall) string {
	if s.live < s.need {
		return fmt.Sprintf("slot %d of database %d opens on the %d of its %d copies that answered: a majority of the copies it had at epoch %d are down, so the %d answers needed cannot exist. Writes acknowledged only by the lost copies are gone; run 'nodes' to see which copies are down",
			slot, db, s.answers, s.rf, s.fromEpoch, s.need)
	}
	return fmt.Sprintf("slot %d of database %d opens after every live copy answered: %d of its %d copies at epoch %d are committed down, and a write acknowledged with fewer copies than its concern that only they held is gone; run 'nodes' to see which copies are down",
		slot, db, s.down, s.rf, s.fromEpoch)
}

// EvidenceOnly reports whether this node's record of the pair answers a POSITION_QUERY as
// evidence only (retired) because of a debt: a further epoch moved the pair away while this
// node's own awaiting hold still waited for an old copy, and the new owner has not sent READY
// (BUG-0926). Node.servePosition reads it outside any pair lock.
func (h *Handoff) EvidenceOnly(slot uint16, db uint64) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	hp := h.pairs[pairKey{slot, db}]
	return hp != nil && hp.owedSending && hp.barrier.Hold == machine.HoldSending
}

// Degraded reports whether the pair's catch-up target was taken from fewer copies than the
// quorum needs (conv section 10 rule 2, last sentence). It stays readable after READY until
// the next epoch frees the pair, and, like CachedTarget, it takes only targetMu, so the
// write path may ask it under a pair lock.
func (h *Handoff) Degraded(slot uint16, db uint64) bool {
	h.targetMu.Lock()
	defer h.targetMu.Unlock()
	return h.targets[pairKey{slot, db}].degraded
}

// errCopyNotReady marks a position answer from a copy that replied but is not ready (still
// seeding): it holds no acknowledged write, so it is accounted for without counting.
var errCopyNotReady = errors.New("the copy is not ready")

// deferred reports whether the boot replay of this node's own pair has not finished.
func (h *Handoff) deferred(slot uint16, db uint64) bool {
	return h.cfg.Deferred != nil && h.cfg.Deferred(slot, db)
}

// positionOf returns one member's own applied position for the pair and whether it is a
// ready copy, or an error when it did not answer, answered for another pair, or holds no
// evidence: a seeding record holds no acknowledged write, and a retiring one has started
// deleting. A retired record (out of the copy set, nothing deleted yet) is evidence of what
// is held, not a ready copy (BUG-0834). A member whose boot replay has not finished answers
// an error too, here for this node and in Node.servePosition for a peer. A peer's answer is taken
// from batch when it holds one for the entry hp at gen (BUG-0973), and asked for otherwise.
func (h *Handoff) positionOf(ctx context.Context, batch *positionBatch, hp *handoffPair, gen uint64, name string, slot uint16, db uint64) (cluster.Position, bool, error) {
	if name == h.cfg.Self {
		if h.deferred(slot, db) {
			// Before the ready check, and not errCopyNotReady: Target accounts for a copy that
			// is not ready and leaves it out, and this copy holds acknowledged records in its
			// log. As a plain error it is a copy that has not answered, so the hold stays.
			return cluster.Position{}, false, pairReplayingError(h.cfg.Self, slot, db)
		}
		if h.cfg.Ready != nil && !h.cfg.Ready(slot, db) {
			return cluster.Position{}, false, fmt.Errorf("this node's own copy of slot %d of database %d is not ready: %w", slot, db, errCopyNotReady)
		}
		return h.cfg.Pairs.Snapshot(slot, db).AppliedPos, true, nil
	}
	if entry, ok, err := batch.answer(name, pairKey{slot, db}, hp, gen); ok {
		switch {
		case err != nil:
			return cluster.Position{}, false, err
		case entry.State == PositionBatchReplaying:
			// The single query is refused with this error; as a batch entry it is the same copy
			// that has not answered, never one that is not ready.
			return cluster.Position{}, false, fmt.Errorf("asking %s for its position of slot %d of database %d: %w", name, slot, db, pairReplayingError(name, slot, db))
		}
		return positionEvidence(name, slot, db, entry.State, entry.AppliedPos)
	}
	reply, err := h.cfg.Link.QueryPosition(ctx, name, PositionQuery{Slot: slot, DB: db})
	if err != nil {
		return cluster.Position{}, false, fmt.Errorf("asking %s for its position of slot %d of database %d: %w", name, slot, db, err)
	}
	if reply.Slot != slot || reply.DB != db {
		return cluster.Position{}, false, fmt.Errorf("%s answered for slot %d of database %d when asked about slot %d of database %d", name, reply.Slot, reply.DB, slot, db)
	}
	return positionEvidence(name, slot, db, reply.State, reply.AppliedPos)
}

// positionEvidence reads a peer's state and position for the pair as positionOf returns them.
func positionEvidence(name string, slot uint16, db uint64, state uint8, applied cluster.Position) (cluster.Position, bool, error) {
	switch state {
	case PositionStateReady:
		return applied, true, nil
	case PositionStateRetired:
		return applied, false, nil
	}
	return cluster.Position{}, false, fmt.Errorf("%s holds slot %d of database %d in state %d, neither ready nor retired, so its position is not evidence: %w", name, slot, db, state, errCopyNotReady)
}

// publishedTarget is what the write path may read under a pair lock: the target and whether
// it was taken from fewer copies than the quorum needs.
type publishedTarget struct {
	position cluster.Position
	degraded bool
}

// publishTarget makes the pair's target visible to CachedTarget, or withdraws it. Callers
// hold h.mu.
func (h *Handoff) publishTarget(key pairKey, target publishedTarget, known bool) {
	h.targetMu.Lock()
	defer h.targetMu.Unlock()
	if known {
		h.targets[key] = target
		return
	}
	delete(h.targets, key)
}

// CachedTarget is the last target Target computed for the pair, false when there is none
// (never asked, asked and short of answers, or reset by a further epoch). The write path's
// Topology.Target reads it.
func (h *Handoff) CachedTarget(slot uint16, db uint64) (cluster.Position, bool) {
	h.targetMu.Lock()
	defer h.targetMu.Unlock()
	target, known := h.targets[pairKey{slot, db}]
	return target.position, known
}

// checkEnvelope refuses a message whose envelope names another kind, and a database or
// state this node cannot place yet. Callers hold h.mu.
func (h *Handoff) checkEnvelope(env transport.Envelope, kind byte, name string) error {
	if env.Kind != kind {
		return fmt.Errorf("a %s arrived in an envelope of kind 0x%02x, want 0x%02x. The message was dropped", name, env.Kind, kind)
	}
	if h.table == nil {
		return fmt.Errorf("a %s for database %d arrived before this node applied any cluster state. The message was dropped; the sender retransmits it", name, env.DBID)
	}
	if _, known := h.rf[env.DBID]; !known {
		return fmt.Errorf("a %s names database %d, which this node's committed state does not hold. The message was dropped; the sender retransmits it", name, env.DBID)
	}
	return nil
}

// OnHandoffReq handles HANDOFF_REQ from node from. It is exempt from the frame-epoch
// rule (conv section 7): it is judged by its own two epochs and the ranks, so a request
// ahead of this node's commit opens the awaiting hold and one for an epoch already passed
// is dropped. A repeated REQ after READY is answered with READY again. The sender is the
// authenticated peer, not a field of the message, so it is a parameter.
func (h *Handoff) OnHandoffReq(from string, env transport.Envelope, msg HandoffReq) error {
	var out handoffOut
	h.mu.Lock()
	if err := h.checkEnvelope(env, kindHandoffReq, "HANDOFF_REQ"); err != nil {
		h.mu.Unlock()
		return err
	}
	ahead := msg.ToEpoch > h.epoch
	for _, slot := range SlotsOfBitmap(msg.Bitmap) {
		key := pairKey{slot, env.DBID}
		hp := h.pairs[key]
		if hp == nil {
			if !ahead {
				h.answerBootedOwner(key, from, msg, &out)
				continue
			}
			hp = &handoffPair{rf: h.rf[env.DBID], fromEpoch: msg.FromEpoch}
			hp.barrier.Epoch = h.epoch
			h.pairs[key] = hp
		}
		event := machine.HandoffReqArrived{
			From: from, To: h.cfg.Self, FromEpoch: msg.FromEpoch, ToEpoch: msg.ToEpoch, Slots: []uint16{slot},
			Valid: h.validReq(from, key, msg),
		}
		wasHeld := hp.barrier.Hold != machine.HoldNone
		act := h.apply(key, hp, event)
		if !wasHeld && hp.barrier.Hold == machine.HoldAwaiting {
			// A hold this request opened ahead of its commit is the barrier that commit opens, not
			// one still owed from an earlier epoch: copies an earlier barrier of the pair gathered
			// must not make feedEpoch carry them (BUG-0926).
			hp.oldCopies, hp.oldDown, hp.copiesKnown = nil, nil, false
			hp.predecessor, hp.everyCopy = "", false
		}
		h.queue(key, hp, act, &out)
		h.finish(key, hp)
	}
	h.mu.Unlock()
	return h.flush(context.Background(), &out)
}

// answerBootedOwner answers a HANDOFF_REQ for a pair this node holds no entry for, at the epoch it
// names and as the owner there, with READY at the position the pair holds. Such a node booted at that
// epoch or later (its first state was the epoch, so no move was fed) or finished the pair, and it holds
// no barrier for it. The old owner replayed the move and holds the pair sending, and without an answer
// it would repeat the REQ for as long as the cluster stays at the epoch, with the pairs it copies from
// this node's pair waiting behind the hold (BUG-1048). Nothing is opened here: the entry a restart
// hold needs at the pair's first touch is not created, so the pair's own barrier still runs. The old
// owner ends its hold only when the position covers what it appended, and latches no drain for an
// answer of a later epoch (BUG-1057). The answer carries current positions and is never marked
// opened: a node with no entry has not opened anything, so its position is not an opening. A pair whose boot replay has not finished answers nothing.
// Callers hold h.mu.
func (h *Handoff) answerBootedOwner(key pairKey, from string, msg HandoffReq, out *handoffOut) {
	// The caller reaches here only when ToEpoch is not ahead, and validReq refuses one behind, so
	// validReq admits only a REQ of this node's epoch.
	if !h.validReq(from, key, msg) || h.deferred(key.slot, key.db) {
		return
	}
	out.addReady(outKey{peer: from, db: key.db, to: msg.ToEpoch}, key.slot, h.cfg.Pairs.Snapshot(key.slot, key.db).AppliedPos)
}

// validReq is the rank check of a HANDOFF_REQ the machine cannot make: this node is rank 1
// at ToEpoch. When ToEpoch is ahead of the committed epoch the ranks cannot be read yet,
// and the commit that arrives re-checks the peer (machine E5). Callers hold h.mu.
func (h *Handoff) validReq(from string, key pairKey, msg HandoffReq) bool {
	switch {
	case from == h.cfg.Self || msg.FromEpoch >= msg.ToEpoch:
		return false
	case msg.ToEpoch > h.epoch:
		return true
	case msg.ToEpoch == h.epoch:
		return h.ownerID(key.slot, h.rf[key.db]) == h.cfg.Self
	}
	return false
}

// OnHandoffStopped handles HANDOFF_STOPPED from node from. It proves the old owner
// stopped only for a pair awaiting that owner at the message's epoch (the machine checks
// the sender is the barrier's peer); it never orders and never creates a pair. READY
// follows on the next Tick or MaybeSendReady, after the pair has caught up to a target
// taken once the old owner had stopped.
func (h *Handoff) OnHandoffStopped(from string, env transport.Envelope, msg HandoffStopped) error {
	var out handoffOut
	h.mu.Lock()
	if err := h.checkEnvelope(env, kindHandoffStopped, "HANDOFF_STOPPED"); err != nil {
		h.mu.Unlock()
		return err
	}
	for _, slot := range SlotsOfBitmap(msg.Bitmap) {
		key := pairKey{slot, env.DBID}
		hp := h.pairs[key]
		if hp == nil {
			continue
		}
		act := h.apply(key, hp, machine.HandoffStoppedArrived{From: from, To: h.cfg.Self, ToEpoch: msg.ToEpoch, Slots: []uint16{slot}, Valid: true})
		h.queue(key, hp, act, &out)
		h.finish(key, hp)
	}
	h.mu.Unlock()
	return h.flush(context.Background(), &out)
}

// OnHandoffReady handles HANDOFF_READY from node from on the old owner. A pair whose
// drainTo is above its position stays in sending (build SPEC-GAP G2), unless the READY is marked
// opened: that position is where the new owner opened the pair, and it never applies the old
// owner's records above it (BUG-1057 part 2b);
// every other pair ends its hold and wakes its parked callers, who go to the new owner.
//
// The drain is latched at the applied position only when that position says what the new
// owner holds of this pair's log here, which takes two things (BUG-1057):
//
//   - The position is of the epoch the hold drains, or an earlier one. A position of a later
//     epoch says the new owner is open and nothing about this node's log: a new owner that
//     opened without this node's answer (this node was committed down) orders at the new epoch
//     without this node's tail, and every READY it sends again carries its current position.
//   - The position is this pair's own. In the old form one position covers the message, the least over
//     its pairs (handoffOut.flush), so in a READY of several pairs a position of the drained epoch may
//     be another pair's, while this pair's own is of the new epoch, past a tail the new owner never
//     held: only a READY that names one pair is latched. The new form carries a position per pair
//     (BUG-1057 part 2), so every pair it names is judged by its own.
//
// Any other READY that covers drainTo still ends the hold and vouches for nothing, so a write
// still waiting here is answered unknown (answer table row E) unless the new owner
// acknowledged it as a copy. That includes a write the new owner does hold.
func (h *Handoff) OnHandoffReady(from string, env transport.Envelope, msg HandoffReady) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if err := h.checkEnvelope(env, kindHandoffReady, "HANDOFF_READY"); err != nil {
		return err
	}
	slots := SlotsOfBitmap(msg.Bitmap)
	perPair := msg.Positions != nil
	if perPair && len(msg.Positions) != len(slots) {
		return fmt.Errorf("HANDOFF_READY names %d slots and carries %d positions; it needs one per slot", len(slots), len(msg.Positions))
	}
	// The old form's one position is another pair's as much as this one's unless it names this pair
	// alone; the new form's is always this pair's own.
	ownPosition := perPair || len(slots) == 1
	for index, slot := range slots {
		key := pairKey{slot, env.DBID}
		hp := h.pairs[key]
		if hp == nil {
			continue
		}
		applied := msg.AppliedPos
		if perPair {
			applied = msg.Positions[index]
		}
		act := h.apply(key, hp, machine.HandoffReadyArrived{From: from, To: h.cfg.Self, ToEpoch: msg.ToEpoch, Slots: []uint16{slot}, AppliedPos: applied, Opened: msg.Opened})
		if act.ClearHold && hp.barrier.ReadyRecv && ownPosition && applied.Epoch <= hp.fromEpoch {
			h.cfg.Drain.NoteDrained(slot, env.DBID, applied)
		}
		h.finish(key, hp)
	}
	return nil
}

// maxParkedWrites bounds the writes HoldWrite keeps parked on one node at once, across every pair.
// A parked write costs its waiter and its entry in the machine's list, under 200 bytes beside the
// request its caller already holds, so the bound is under 1 MB per node; a write past it is answered
// Held at once, as before parking existed (BUG-0988).
const maxParkedWrites = 4096

// defaultHeldWriteBudget is how long HoldWrite parks a write whose caller set no deadline: a
// hold that waits for a copy has no bound of its own, and a write must not wait for good.
const defaultHeldWriteBudget = 10 * time.Second

// Hold parks one operation a hold refuses, until the hold ends, and says where it goes.
// It is the one place a held operation waits, and the only place that acts on it:
//
//   - A read at either side of a barrier is parked here. It is never answered by the
//     Handoff: the old owner may be superseded, the new owner may not be current yet.
//   - A write that the write path answered Held is parked through HoldWrite, which
//     nodeSender.Write calls; it shares this list and this release.
//   - When the hold ends the parked caller returns a HoldRelease and acts on it exactly
//     once: Local means re-enter the ordinary path on this node, otherwise forward to Owner
//     with the same request id. The machine's list no longer holds the operation, and the
//     Handoff forwards nothing itself, so a held read is never answered twice. A reader
//     that also re-admits itself after waiting must not use Hold's list as well.
//   - The caller's budget (HeldRequest.Deadline, and ctx) bounds the wait: past it the
//     operation leaves the list and the caller is refused with a retryable code naming
//     the owner, never parked longer.
//
// A hold that already ended returns at once with the current owner.
func (h *Handoff) Hold(ctx context.Context, req HeldRequest) (HoldRelease, error) {
	release, _, err := h.hold(ctx, req, false)
	return release, err
}

// HoldWrite parks a write the write path answered Held while a barrier or restart hold is open
// on its pair, as Hold does (BUG-0988). parked is false, with no error, when no hold is open on
// the pair or maxParkedWrites writes are already parked: the Held answer stands, because
// something other than the Handoff holds the pair and nothing here would end it. Which Held
// answers the caller may try again in place is its rule, not this one's (BUG-1170): nodeSender
// retries once, and only when no hold was open (holdWrite's noHold) and no replay owns the pair;
// a refusal to park at maxParkedWrites, a replay-fenced pair and a boot replay are never retried. A Deadline of 0
// takes defaultHeldWriteBudget. The released write is not ordered here: the caller re-enters the
// write path, whose gates decide again, so a write is never ordered before its barrier ends.
func (h *Handoff) HoldWrite(ctx context.Context, req HeldRequest) (release HoldRelease, parked bool, err error) {
	release, parked, _, err = h.holdWrite(ctx, req)
	return release, parked, err
}

// holdWrite is HoldWrite that also says, when parked is false, whether no hold was open on the
// pair (noHold: the barrier ended, or never was one) as against a refusal to park past
// maxParkedWrites. Only noHold can mean "the barrier ended since the caller's Held answer"
// (BUG-1170); the caller, not the Handoff, decides whether that is the reason.
func (h *Handoff) holdWrite(ctx context.Context, req HeldRequest) (release HoldRelease, parked, noHold bool, err error) {
	req.Read = false
	if req.Deadline <= 0 {
		req.Deadline = defaultHeldWriteBudget
	}
	release, parked, noHold, err = h.holdOutcome(ctx, req, true)
	return release, parked, noHold, err
}

// hold is Hold and HoldWrite. write says the caller is HoldWrite: an open hold or a free place
// under maxParkedWrites is required, and the write is counted while it waits.
func (h *Handoff) hold(ctx context.Context, req HeldRequest, write bool) (HoldRelease, bool, error) {
	release, parked, _, err := h.holdOutcome(ctx, req, write)
	return release, parked, err
}

// holdOutcome is hold with noHold: true only when a write found no open hold on its pair.
func (h *Handoff) holdOutcome(ctx context.Context, req HeldRequest, write bool) (HoldRelease, bool, bool, error) {
	key := pairKey{req.Slot, req.DB}
	if req.Deadline > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, req.Deadline)
		defer cancel()
	}
	h.mu.Lock()
	hp := h.pairs[key]
	if hp == nil || hp.barrier.Hold == machine.HoldNone {
		defer h.mu.Unlock()
		if write {
			return HoldRelease{}, false, true, nil
		}
		release, err := h.settled(key)
		return release, true, false, err
	}
	if write && h.parkedWrites >= maxParkedWrites {
		h.mu.Unlock()
		return HoldRelease{}, false, false, nil
	}
	var event machine.BarrierEvent = machine.WriteArrived{RequestID: req.RequestID, Body: req.Body}
	if req.Read {
		event = machine.ReadArrived{RequestID: req.RequestID, PeerReachable: req.PeerReachable, CallerWillWait: req.Deadline == 0 || req.Deadline > h.cfg.Retry}
	}
	h.demandLocked(key, hp)
	act := h.apply(key, hp, event)
	if act.Refuse != 0 {
		peer := hp.barrier.Peer
		where := h.slotOfDatabase(key)
		h.mu.Unlock()
		return HoldRelease{}, true, false, &cluster.Error{Code: act.Refuse, Message: fmt.Sprintf(
			"%s is changing owner and %s, the node it is changing from, does not answer, so this read cannot wait for it. Nothing was returned. Retry once %s answers, or once it is committed down after the cluster's failover_ms; run 'nodes' to see whether %s is up",
			where, peer, peer, peer)}
	}
	waiter := &holdWaiter{done: make(chan struct{})}
	hp.waiters = append(hp.waiters, waiter)
	if write {
		h.parkedWrites++
	}
	// Only the hold's first waiter wakes the supervisor: the step it brings forward serves every
	// later waiter of the same hold, and a wake per retry would run whole supervisor steps (detect,
	// resends, position asks) back to back for as long as a copy stays silent.
	if h.cfg.Wake != nil && hp.barrier.Hold == machine.HoldAwaiting && len(hp.waiters) == 1 {
		h.wakeLocked()
	}
	h.mu.Unlock()

	select {
	case <-waiter.done:
		release, parked, err := h.leave(key, waiter, write)
		return release, parked, false, err
	case <-ctx.Done():
	}
	h.mu.Lock()
	select {
	case <-waiter.done:
		h.mu.Unlock()
		release, parked, err := h.leave(key, waiter, write)
		return release, parked, false, err
	default:
	}
	defer h.mu.Unlock()
	if write {
		h.parkedWrites--
	}
	// hp is still the entry the waiter is listed on: an entry is deleted only after its
	// waiters were released (release before delete), and waiter.done is not closed.
	h.unpark(hp, waiter)
	return HoldRelease{}, true, false, h.overdue(key, hp, req)
}

// wakeLocked asks the supervisor to step now, or when handoffWakeEvery has passed since the last
// ask when that is sooner than now allows; one deferred ask stands for every wake that falls
// inside the interval. Wake never blocks and takes no lock, so it may run under h.mu. Callers
// hold h.mu.
func (h *Handoff) wakeLocked() {
	if h.wakePending {
		return
	}
	wait := handoffWakeEvery - (h.cfg.Clock.BootNow() - h.wokeAt)
	if h.wokeAt == 0 || wait <= 0 {
		h.wokeAt = h.cfg.Clock.BootNow()
		h.cfg.Wake()
		return
	}
	h.wakePending = true
	time.AfterFunc(wait, func() {
		h.mu.Lock()
		h.wakePending, h.wokeAt = false, h.cfg.Clock.BootNow()
		h.mu.Unlock()
		h.cfg.Wake()
	})
}

// leave is a released waiter's way out: its count is dropped and it is handed where it goes.
func (h *Handoff) leave(key pairKey, waiter *holdWaiter, write bool) (HoldRelease, bool, error) {
	if write {
		h.mu.Lock()
		h.parkedWrites--
		h.mu.Unlock()
	}
	release, err := h.released(key, waiter.rel, waiter.dropped)
	return release, true, err
}

// released is what a parked caller is handed when its hold ends. A hold that ended
// with no owner is refused like a settled pair with none: there is nobody to forward to.
// dropped says the pair's database left the committed state while the operation waited: no
// copy of the slot is at fault, and the command that lists what exists is 'show databases'.
func (h *Handoff) released(key pairKey, rel HoldRelease, dropped bool) (HoldRelease, error) {
	if rel.Owner == "" {
		where := h.slotOfDatabaseNow(key)
		if dropped {
			return HoldRelease{}, &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
				"%s was dropped, so the slot has no owner to send this operation to. Nothing was done. Run 'show databases' to see what exists", where)}
		}
		if h.selfDownCopyNow(key) {
			return HoldRelease{}, &cluster.Error{Code: cluster.CodeUnavailable, Message: downCopyText(where, h.cfg.Self, "Nothing was done.")}
		}
		return HoldRelease{}, &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"every copy of %s is down, so no node owns it. Nothing was done. Run 'nodes' to see which members are down", where)}
	}
	return rel, nil
}

// selfDownCopyNow is isDownCopy asked of this node and the pair after the operation left the
// hold, where the caller holds no lock (released runs once the waiter is its own).
func (h *Handoff) selfDownCopyNow(key pairKey) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return isDownCopy(h.table, h.rf[key.db], key.slot, h.cfg.Self)
}

// settled is the answer for an operation whose hold is not open: the pair's owner now.
// Callers hold h.mu.
func (h *Handoff) settled(key pairKey) (HoldRelease, error) {
	rf, known := h.rf[key.db]
	if h.table == nil {
		// A node that runs without a cluster has no committed state to name an owner in: its
		// pairs are held on its own replay, and the text must name that replay (BUG-0854).
		return HoldRelease{}, &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"%s cannot be read on this node yet: it runs without a cluster, so no member owns the pair, and the pair is held while this node replays its own log after a restart or after an apply that failed. Nothing was returned. A restart's replay retries on its own, so retry in a few seconds, and an apply that failed is replayed when the node restarts. Run 'status' to see the node", h.slotOfDatabase(key))}
	}
	if !known {
		return HoldRelease{}, &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"%s is not in this node's committed state, so the slot has no owner to send the operation to. Nothing was done. Retry in a few seconds, or run 'nodes' to see whether this node has joined", h.slotOfDatabase(key))}
	}
	owner := h.ownerID(key.slot, rf)
	if owner == "" {
		if isDownCopy(h.table, rf, key.slot, h.cfg.Self) {
			return HoldRelease{}, &cluster.Error{Code: cluster.CodeUnavailable, Message: downCopyText(h.slotOfDatabase(key), h.cfg.Self, "Nothing was done.")}
		}
		return HoldRelease{}, &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"every copy of %s is down, so no node owns it. Nothing was done. Run 'nodes' to see which members are down", h.slotOfDatabase(key))}
	}
	return HoldRelease{Owner: owner, Local: owner == h.cfg.Self}, nil
}

// unpark removes a waiter and its operation from the machine's list; the two lists move
// together, so they share an index. Callers hold h.mu.
func (h *Handoff) unpark(hp *handoffPair, waiter *holdWaiter) {
	index := slices.Index(hp.waiters, waiter)
	if index < 0 {
		return
	}
	hp.waiters = slices.Delete(hp.waiters, index, index+1)
	hp.barrier.Held = slices.Delete(hp.barrier.Held, index, index+1)
}

// overdue is the refusal for an operation whose budget ran out while parked. Callers hold h.mu.
func (h *Handoff) overdue(key pairKey, hp *handoffPair, req HeldRequest) error {
	nothing, safeRetry := "Nothing was written.", ": a retry with the same request id is safe"
	if req.Read {
		nothing, safeRetry = "Nothing was returned.", ""
	}
	owner := h.ownerID(key.slot, hp.rf)
	// One line per expiry, so a rig run can say which node parked the operation and on what
	// hold, instead of inferring it from the client's code (BUG-1037).
	slog.Warn("a parked operation's deadline passed on a held pair",
		"node", h.cfg.Self, "slot", key.slot, "db", key.db,
		"hold", hp.barrier.Hold, "peer", hp.barrier.Peer,
		"flags", h.cfg.Pairs.Snapshot(key.slot, key.db).Flags, "owner", owner, "read", req.Read)
	if owner != "" && owner != h.cfg.Self {
		if !req.Read {
			// A ring write's entry node always forwards, so NOT_OWNER is a dead end for the
			// client. The write was never ordered, so the transient answer is to resend it
			// (BUG-1037); a read keeps NOT_OWNER as its routing hint (BUG-0764).
			return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
				"%s moved to %s and the handoff had not finished when this request's deadline passed. Nothing was written, so a retry with the same request id is safe. Resend it at this node or at any node and let it forward, or retry with a longer deadline",
				h.slotOfDatabase(key), owner)}
		}
		return &cluster.Error{Code: cluster.CodeNotOwner, Message: fmt.Sprintf(
			"%s moved to %s and the handoff had not finished when this request's deadline passed. %s Retry at %s, or at any node and let it forward",
			h.slotOfDatabase(key), owner, nothing, owner)}
	}
	if hp.barrier.Hold == machine.HoldAwaiting && (hp.barrier.Peer == "" || hp.restartWindow) {
		return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
			"%s is held: %s. That had not finished when this request's deadline passed. %s Retry once every copy of the pair has answered, or with a longer deadline%s",
			h.slotOfDatabase(key), restartHoldCause, nothing, safeRetry)}
	}
	return &cluster.Error{Code: cluster.CodeUnavailable, Message: fmt.Sprintf(
		"%s is waiting for the previous owner to stop and for this node to catch up, and that had not finished when this request's deadline passed. %s The wait ends once the previous owner answers, or once it is committed down after the cluster's failover_ms; 'nodes' shows whether it is up. Retry then, or with a longer deadline%s",
		h.slotOfDatabase(key), nothing, safeRetry)}
}

// requiredAnswers names the old copies whose answer a target cannot do without (BUG-0926):
// every live one, this node included, when the node cannot name the epochs it missed, and the
// live predecessor otherwise. Callers hold h.mu.
func requiredAnswers(hp *handoffPair, self string) []string {
	if hp.everyCopy {
		return slices.Clone(hp.oldCopies)
	}
	if hp.predecessor != "" && hp.predecessor != self {
		return []string{hp.predecessor}
	}
	return nil
}

// requiredSilentError is the hold on a pair whose required old copy did not answer. It names the
// way out when that copy is gone for good: the detector commits it down, which takes it out of
// the rule, or the operator replaces it.
func requiredSilentError(slot uint16, db uint64, fromEpoch uint64, wayOut string, missing []error) error {
	return fmt.Errorf("slot %d of database %d waits for a copy that was live at epoch %d and has not answered: it may hold writes acknowledged with fewer copies than their concern that no other copy has, so nothing is ordered on the pair until it answers. Run 'nodes' to see it; %s: %w",
		slot, db, fromEpoch, wayOut, errors.Join(missing...))
}

// holdWayOut is how a hold on a silent copy ends without that copy (rule 3 of the errors: name
// the fix). The detector commits an unreachable member down, which takes it out of the copy-set
// rule; a member that will never return is replaced by the operator.
const holdWayOut = "a copy that stays unreachable is committed down after the cluster's failover_ms and the pair then opens without what only it held, and one that will never come back is replaced with 'replace-node <node> --with <node>@<addr>'"

// silentWayOut is holdWayOut, or the holders' way out when a silent copy is in leftHolding: that
// member is not released by being committed down, because carryOwed keeps it under the holders'
// rule (BUG-1194), so a hold that promised an opening after failover_ms would name a fix that
// does not work.
func silentWayOut(silent map[string]error, leftHolding []string, deadAfter time.Duration) string {
	var names []string
	for _, id := range leftHolding {
		if _, isSilent := silent[id]; isSilent {
			names = append(names, id)
		}
	}
	if len(names) == 0 {
		return holdWayOut
	}
	joined := strings.Join(names, ", ")
	return fmt.Sprintf("%s left the pair's copy set holding a copy it has not deleted, which may be the only one with writes acknowledged since, so being committed down does not open the pair: start %s again, or it is declared dead %s after it went down (the cluster's committed dead_ms setting) and the pair then opens without what only it held; a member that will never come back is replaced with 'replace-node <node> --with <node>@<addr>'",
		joined, joined, deadAfter)
}

// shortfall is what a Target that could not meet its quorum knew.
type shortfall struct {
	need, rf, answers, live int
	// down is how many copies of the copy set at fromEpoch are committed down.
	down      int
	fromEpoch uint64
	missing   []error
	// wayOut is how the hold ends without the silent copies (silentWayOut); only an error reads it.
	wayOut string
}

// shortfallError names the copies that did not answer. It never wraps a nil: when every copy
// answered and too few of them were ready copies, there is nothing to wrap.
func shortfallError(slot uint16, db uint64, s shortfall) error {
	if len(s.missing) == 0 {
		return fmt.Errorf("slot %d of database %d needs ready answers from %d of the copies it had at epoch %d (replication factor %d) and has %d: every copy answered and the others are not ready copies, so no write is ordered yet. Run 'nodes' to see the copies' states; %s",
			slot, db, s.need, s.fromEpoch, s.rf, s.answers, holdWayOut)
	}
	wayOut := s.wayOut
	if wayOut == "" {
		wayOut = holdWayOut
	}
	return fmt.Errorf("slot %d of database %d needs ready answers from %d of the copies it had at epoch %d (replication factor %d) and has %d, so no write is ordered yet. Run 'nodes' to see which copy is not answering; %s: %w",
		slot, db, s.need, s.fromEpoch, s.rf, s.answers, wayOut, errors.Join(s.missing...))
}
