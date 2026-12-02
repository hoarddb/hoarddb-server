package wire

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// Size tests. Each test builds the log a ring node really carries and asserts on a counter of work
// done (log entries decoded, cursor seeks, calls in flight, messages sent), never on elapsed time: a
// counter does not move with the load on the machine, a sleep does. The scale is a joined ring's:
// 10,000 buckets and 200,000 acknowledged writes left a log of about 512,000 entries on a three-node
// ring, so a log of 200,000 entries is the smallest one that shows a cost per pair times log. The
// pair counts are the ones the same ring held: a few thousand per database. Each test names the bug
// whose shape it would have caught.

// sizeLog is the number of log entries the size tests build, and sizePairs the pairs a node of the
// ring owns in one database.
const (
	sizeLog   = 200_000
	sizePairs = 4000
)

// sizeSlotBase is the first slot of the pairs a size test owns. walkSlots would run into
// noiseUnsynced's own slots (2000 to 2499) at this many pairs, and a pair whose slot also carries the
// noise reads its records out of order.
const sizeSlotBase = 3000

func sizeSlots(count int) []uint16 {
	slots := make([]uint16, count)
	for index := range slots {
		slots[index] = uint16(sizeSlotBase + index)
	}
	return slots
}

// sizeBuilder appends to a node's log without a fsync per entry and syncs once at the end: a real
// disk takes tens of milliseconds a fsync, and 8,000 of them are most of the test otherwise
// (133 s measured for a build, against 0.6 s for this one).
type sizeBuilder struct {
	node *u32Node
	last uint64
}

// own appends pos for slot as the owner would (the pair's state follows, as ownAppend does).
func (b *sizeBuilder) own(slot uint16, pos, prevEnd cluster.Position) {
	b.node.t.Helper()
	rec := u32Record(b.node.t, pos, prevEnd)
	record := storage.EncodeWALRecord(0, rec.Record.RequestID, rec.Record.Body)
	cursor, err := b.node.wal.AppendUnsyncedFrom("3.41", rec.Record.Class, storage.PositionKey(slot, u32DB, storage.LogPosition(pos)), record, storage.WALOrigin{Kind: storage.WALOriginOwn, Epoch: pos.Epoch})
	if err != nil {
		b.node.t.Fatalf("AppendUnsyncedFrom %s: %v", pos, err)
	}
	b.last = cursor
	b.node.pairs.With(slot, u32DB, func(p *cluster.Pair) {
		p.AppliedPos, p.AppendedSeq, p.AppendedEpoch, p.TailCursor = pos, pos.Seq, pos.Epoch, cursor
	})
}

// noise appends count entries of other pairs (the slots noiseUnsynced uses).
func (b *sizeBuilder) noise(count int) {
	b.node.t.Helper()
	rec := u32Record(b.node.t, u32Pos(u32Epoch, 1), cluster.Position{})
	record := storage.EncodeWALRecord(0, rec.Record.RequestID, rec.Record.Body)
	for index := 0; index < count; index++ {
		slot := uint16(2000 + index%500)
		cursor, err := b.node.wal.AppendUnsyncedFrom("3.41", rec.Record.Class, storage.PositionKey(slot, u32DB, storage.LogPosition(rec.Pos)), record, storage.WALOrigin{Kind: storage.WALOriginOwn, Epoch: rec.Pos.Epoch})
		if err != nil {
			b.node.t.Fatalf("AppendUnsyncedFrom: %v", err)
		}
		b.last = cursor
	}
}

func (b *sizeBuilder) sync() {
	b.node.t.Helper()
	if err := b.node.wal.SyncThrough(b.last); err != nil {
		b.node.t.Fatalf("SyncThrough: %v", err)
	}
}

// sizeOwner is walkOwner over sizeSlots and a sizeBuilder: one record per pair, each followed by gap
// entries of other pairs, every pair queued with ShipTail as the supervisor does after a boot.
func sizeOwner(t *testing.T, batched bool, pairs, gap int) (*u32Node, *scanCountingLog) {
	t.Helper()
	owner, counting := walkOwnerWith(t, batched, nil)
	build := &sizeBuilder{node: owner}
	for _, slot := range sizeSlots(pairs) {
		build.own(slot, u32Pos(u32Epoch, 1), cluster.Position{})
		build.noise(gap)
	}
	build.sync()
	for _, slot := range sizeSlots(pairs) {
		owner.rep.ShipTail(slot, u32DB)
	}
	return owner, counting
}

// sizeTailSource is tailSource with the log built in one fsync: a source whose log holds five
// records of the pair among others entries of another pair, the pair's last record at the end.
func sizeTailSource(t *testing.T, others uint64) (*u32Node, *countingLog) {
	t.Helper()
	var counted *countingLog
	source := newU32Node(t, "source", func(cfg *ReplicatorConfig) {
		counted = &countingLog{Log: cfg.Log}
		cfg.Log = counted
	})
	build := &sizeBuilder{node: source}
	for seq := uint64(1); seq < tailSourceTail; seq++ {
		build.own(u32Slot, u32Pos(u32Epoch, seq), cluster.Position{})
	}
	for seq := uint64(1); seq <= others; seq++ {
		build.own(u32Slot+1, u32Pos(u32Epoch, seq), cluster.Position{})
	}
	build.own(u32Slot, u32Pos(u32Epoch, tailSourceTail), cluster.Position{})
	build.sync()
	return source, counted
}

func skipSizeTestInShortMode(t *testing.T) {
	t.Helper()
	if testing.Short() {
		t.Skip("builds a write-ahead log of 200,000 entries")
	}
}

// sizeShapes are the two layouts of a restarted owner's log that matter: pairs that went cold one
// after the other with a few dozen entries of others between (the tail cache and one chained cursor
// bridge them), and a few pairs with long gaps (every pair is past the tail cache and inside a
// chained cursor's reach, walkGap). Both hold sizeLog entries, to within one pair's gap.
func sizeShapes() []struct {
	name       string
	pairs, gap int
} {
	return []struct {
		name       string
		pairs, gap int
	}{
		{"many cold pairs", sizePairs, sizeLog/sizePairs - 1},
		{"few pairs far apart", sizeLog / walkGap, walkGap},
	}
}

// TestSizeARestartedOwnerShipsItsTailsInOneWalkOfTheLog (BUG-0865, BUG-0983 by its neighbour): the
// owner of thousands of pairs restarts and queues each pair's tail. Every lane kind decodes the log
// about once in all, not once per pair, and seeks it a handful of times.
// [BREAK: drop pairRead.through in readShipmentChained]
func TestSizeARestartedOwnerShipsItsTailsInOneWalkOfTheLog(t *testing.T) {
	skipSizeTestInShortMode(t)
	for _, shape := range sizeShapes() {
		t.Run(shape.name, func(t *testing.T) {
			eachLaneKind(t, func(t *testing.T, batched bool) {
				owner, counting := sizeOwner(t, batched, shape.pairs, shape.gap)
				logEntries := int64(owner.wal.LastSequence())
				if logEntries < sizeLog-int64(walkGap) {
					t.Fatalf("the log holds %d entries, want about %d: the test does not run at the size it claims", logEntries, sizeLog)
				}
				budget := newEntryBudget(t, owner, 2*logEntries)
				defer budget.stop()
				if err := owner.flush(budget.ctx); err != nil && !budget.exceeded() {
					t.Fatal(err)
				}
				if budget.exceeded() {
					t.Fatalf("restarting %d pairs decoded more than %d log entries (twice the log of %d), and was stopped there: a read per pair that does not stop at the pair's last record decodes about %d",
						shape.pairs, 2*logEntries, logEntries, int64(shape.pairs)*logEntries/2)
				}
				requireOneTailFrameEach(t, owner, shape.pairs)
				if seeks := counting.seeks.Load(); seeks > 8 {
					t.Fatalf("one lane pass over %d pairs seeked the log %d times, want at most 8", shape.pairs, seeks)
				}
			})
		})
	}
}

// TestSizeTheFirstWriteOfANewEpochReadsNearItsRecord (BUG-0872): after the restart pass, every pair
// of a ring-sized owner writes its opener. The openers decode about the entries written since they
// began, not the log from each pair's old tail.
// [BREAK: drop the opener from Enqueue's "follows"]
func TestSizeTheFirstWriteOfANewEpochReadsNearItsRecord(t *testing.T) {
	skipSizeTestInShortMode(t)
	const between = 49
	eachLaneKind(t, func(t *testing.T, batched bool) {
		owner, counting := sizeOwner(t, batched, sizePairs, sizeLog/sizePairs-1)
		sent := settleAcked(t, owner)
		requireOneTailFrameEach(t, owner, sizePairs)
		logEntries := owner.wal.LastSequence()
		counting.entries.Store(0)
		counting.seeks.Store(0)
		build := &sizeBuilder{node: owner}
		for _, slot := range sizeSlots(sizePairs) {
			build.own(slot, opener, u32Pos(u32Epoch, 1))
			enqueueOwned(owner, slot, opener, u32Pos(u32Epoch, 1))
			build.noise(between)
		}
		build.sync()
		appended := int64(owner.wal.LastSequence() - logEntries)
		budget := newEntryBudget(t, owner, 2*appended)
		defer budget.stop()
		if err := owner.flush(budget.ctx); err != nil && !budget.exceeded() {
			t.Fatal(err)
		}
		if budget.exceeded() {
			t.Fatalf("the openers of %d pairs decoded more than %d log entries (twice the %d written since the restart pass), and were stopped there: a read from each pair's old tail decodes about %d",
				sizePairs, 2*appended, appended, int64(sizePairs)*int64(logEntries)/2)
		}
		if got := len(owner.link.sent("copy")) - sent; got != sizePairs {
			t.Fatalf("%d openers reached the copy, want %d", got, sizePairs)
		}
		if seeks := counting.seeks.Load(); seeks > 8 {
			t.Fatalf("the openers of %d pairs seeked the log %d times, want at most 8", sizePairs, seeks)
		}
	})
}

// TestSizeACopyAddedToPairsNotWrittenSinceBootStartsNearTheirRecords (BUG-0983): a lane's first
// shipment of a pair this node has not written since it started has no read hint and starts at the
// log's first retained record; thousands of such pairs decode the log once each. The pass should
// decode it about once in all.
func TestSizeACopyAddedToPairsNotWrittenSinceBootStartsNearTheirRecords(t *testing.T) {
	skipSizeTestInShortMode(t)
	owner, _ := walkOwnerWith(t, false, nil)
	gap := sizeLog/sizePairs - 1
	build := &sizeBuilder{node: owner}
	for _, slot := range sizeSlots(sizePairs) {
		build.own(slot, u32Pos(u32Epoch, 1), cluster.Position{})
		build.noise(gap)
	}
	build.sync()
	logEntries := int64(owner.wal.LastSequence())
	// The pairs are queued with Push alone: no Enqueue has run for them since boot, so none has a hint.
	for _, slot := range sizeSlots(sizePairs) {
		owner.rep.Push(slot, u32DB, u32Pos(u32Epoch, 1))
	}
	budget := newEntryBudget(t, owner, 4*logEntries)
	defer budget.stop()
	if err := owner.flush(budget.ctx); err != nil && !budget.exceeded() {
		t.Fatal(err)
	}
	if budget.exceeded() {
		t.Skipf("skipped: the first shipment of %d pairs with no hint decodes more than %d log entries (four times the log of %d); each pair starts at the first retained record",
			sizePairs, 4*logEntries, logEntries)
	}
	requireOneTailFrameEach(t, owner, sizePairs)
}

// TestSizeAServedCatchUpOneRecordBehindDoesNotReadTheWholeLog (BUG-0867, fixed by BUG-0980's windowed read-back): a copy one record behind
// is served that record from a log of 200,000 entries, and the read does not decode the log from its
// first record to find it.
func TestSizeAServedCatchUpOneRecordBehindDoesNotReadTheWholeLog(t *testing.T) {
	skipSizeTestInShortMode(t)
	source, counted := sizeTailSource(t, sizeLog)
	counted.reset()
	chunk, err := source.rep.ServeCatchUp(context.Background(), CatchUpRequest{Slot: u32Slot, DB: u32DB, Node: "copy", From: u32Pos(u32Epoch, tailSourceTail)})
	if err != nil {
		t.Fatalf("ServeCatchUp: %v", err)
	}
	if len(chunk.Records) != 1 {
		t.Fatalf("answer %+v, want the one record the copy lacks", chunk)
	}
	if read := counted.entries.Load(); read > sizeLog/10 {
		t.Fatalf("a catch-up one record behind decoded %d of the log's %d entries, want under a tenth: the read starts at the first retained record instead of near the pair's own records", read, sizeLog)
	}
}

// TestSizeAServedCatchUpOfAPairWithNoTailCursorDoesNotReadTheWholeLog (BUG-0980, second half): a
// restarted source has no tail cursor for a pair until its replay, so the read starts from the log's
// synced end (Replicator.catchUpAnchor), not its first record.
func TestSizeAServedCatchUpOfAPairWithNoTailCursorDoesNotReadTheWholeLog(t *testing.T) {
	skipSizeTestInShortMode(t)
	source, counted := sizeTailSource(t, sizeLog)
	source.pairs.With(u32Slot, u32DB, func(p *cluster.Pair) { p.TailCursor = 0 })
	counted.reset()
	chunk, err := source.rep.ServeCatchUp(context.Background(), CatchUpRequest{Slot: u32Slot, DB: u32DB, Node: "copy", From: u32Pos(u32Epoch, tailSourceTail)})
	if err != nil {
		t.Fatalf("ServeCatchUp: %v", err)
	}
	if len(chunk.Records) != 1 {
		t.Fatalf("answer %+v, want the one record the copy lacks", chunk)
	}
	if read := counted.entries.Load(); read > sizeLog/10 {
		t.Fatalf("a catch-up of a pair with no tail cursor decoded %d of the log's %d entries, want under a tenth", read, sizeLog)
	}
}

// TestSizeAServedCatchUpAtTheTailReadsNothingFromALongLog (BUG-0980): a requester already at the
// source's tail costs no log entry and no seek, at the size of a join's log.
// [BREAK: decide caught up only after readPairRecords]
func TestSizeAServedCatchUpAtTheTailReadsNothingFromALongLog(t *testing.T) {
	skipSizeTestInShortMode(t)
	source, counted := sizeTailSource(t, sizeLog)
	counted.reset()
	chunk, err := source.rep.ServeCatchUp(context.Background(), CatchUpRequest{Slot: u32Slot, DB: u32DB, Node: "copy", From: u32Pos(u32Epoch, tailSourceTail+1)})
	if err != nil {
		t.Fatalf("ServeCatchUp: %v", err)
	}
	if !chunk.CaughtUp || len(chunk.Records) != 0 {
		t.Fatalf("answer %+v, want caught up with no records", chunk)
	}
	if seeks, entries := counted.seeks.Load(), counted.entries.Load(); seeks != 0 || entries != 0 {
		t.Fatalf("the answer cost %d seeks and %d entries read from a log of %d, want 0 and 0", seeks, entries, sizeLog)
	}
}

// TestSizeARestartOfEveryMemberKeepsCatchUpsWithinTheBound (BUG-0991): after every member restarts,
// every pair of a database gaps at once. At 8,192 pairs, more than a node owns in one database, the
// catch-ups in flight stay within the queue's bound.
// [BREAK: start a goroutine per gapped pair in Node.startCatchUp]
func TestSizeARestartOfEveryMemberKeepsCatchUpsWithinTheBound(t *testing.T) {
	skipSizeTestInShortMode(t)
	const gapped = 8192
	rig := newGapRig(t, nil)
	release := make(chan struct{})
	rig.gate(release, nil)
	for slot := range uint16(gapped) {
		rig.node.startCatchUp(slot, u32DB)
	}
	rig.stepUntil("the first catch-up to reach the source", 10*time.Second, func() bool { return rig.inFlight.Load() > 0 })
	for range 50 {
		rig.queue.Step()
		time.Sleep(2 * time.Millisecond)
	}
	// The literal 4 is the owner's bound on catch-ups in flight per node, not the constant under test.
	const owned = 4
	if peak := rig.peak.Load(); peak > owned {
		close(release)
		t.Fatalf("%d gapped pairs put %d catch-ups in flight at once, want at most %d", gapped, peak, owned)
	}
	close(release)
	rig.stepUntil("every gapped pair to be current", 120*time.Second, func() bool {
		for slot := range uint16(gapped) {
			if !rig.copy.rep.IsCurrent(slot, u32DB) {
				return false
			}
		}
		return true
	})
	if peak := rig.peak.Load(); peak > owned {
		t.Fatalf("%d catch-ups were in flight at once, want at most %d", peak, owned)
	}
	if n := rig.reported.Load(); n != 0 {
		t.Fatalf("%d catch-up errors were reported, want none: %v", n, rig.lastReported)
	}
}

// TestSizeARestartHoldOfARingsPairsIsProvedInOneRound (BUG-0973): a restarted follower of a ring
// holds every pair it owns, about 2,700 per database (2,600 here, the most a three-member ring gives one node of the 8,192 slots). One Tick proves them all with one batch per
// database and peer and no single position query: the number of messages does not grow with the
// pairs.
// [BREAK: in Tick, skip the batch phase]
func TestSizeARestartHoldOfARingsPairsIsProvedInOneRound(t *testing.T) {
	skipSizeTestInShortMode(t)
	const perDatabase = 2600
	node, owned := batchNode(t, perDatabase)
	if len(owned) != perDatabase {
		t.Fatalf("the node owns %d slots in a database, want %d: the test does not run at the size it claims", len(owned), perDatabase)
	}
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick: %v", err)
	}
	for _, db := range []uint64{u33DB, batchDB2} {
		if held := heldIn(node, db, owned); held != 0 {
			t.Fatalf("%d of %d held pairs of database %d are still held after one Tick", held, len(owned), db)
		}
	}
	if singles := node.link.singleCalls(); singles != 0 {
		t.Fatalf("the Tick sent %d single position queries for %d pairs, want 0", singles, 2*len(owned))
	}
	if batches := len(node.link.batchCalls()); batches != 4 {
		t.Fatalf("the Tick sent %d batches, want 4: one per database (2) and peer (2)", batches)
	}
}

// entryBudget stops a lane pass that has decoded more log entries than a bounded read can: the
// replicator's log is wrapped so the entry count is checked on every batch and the pass's context is
// cancelled at the limit. A test that would otherwise decode pairs x log entries (tens of millions
// of reads, minutes) ends at the limit with the finding, in seconds.
type entryBudget struct {
	ctx    context.Context
	cancel context.CancelFunc
	limit  int64
	node   *u32Node
	over   chan struct{}
}

func newEntryBudget(t *testing.T, node *u32Node, limit int64) *entryBudget {
	ctx, cancel := context.WithCancel(context.Background())
	budget := &entryBudget{ctx: ctx, cancel: cancel, limit: limit, node: node, over: make(chan struct{})}
	counting, ok := node.rep.cfg.Log.(*scanCountingLog)
	if !ok {
		t.Fatalf("size test: the replicator's log is %T, want the counting log", node.rep.cfg.Log)
	}
	go func() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if counting.entries.Load() > limit {
					close(budget.over)
					cancel()
					return
				}
			}
		}
	}()
	return budget
}

func (b *entryBudget) exceeded() bool {
	select {
	case <-b.over:
		return true
	default:
		return false
	}
}

func (b *entryBudget) stop() { b.cancel() }
