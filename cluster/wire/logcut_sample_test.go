package wire

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// The tests of the cut point K of the armed log cut (BUG-0829):
// the quiet rule, the terms of K, the read of each pair under its lock, and the pre-check that takes
// no pair lock.

// cutStageFault fails the advance of one slot after its record was appended and before its pair
// record is staged, while armed. It is installed before the node opens, so no goroutine of the node
// reads the seam while it is set.
type cutStageFault struct {
	slot atomic.Uint32 // the slot plus one; 0 fails nothing
}

func cutInstallStageFault(t *testing.T) *cutStageFault {
	t.Helper()
	fault := &cutStageFault{}
	failAdvanceAfterStage = func(slot uint16, _ uint64) error {
		if target := fault.slot.Load(); target != 0 && uint32(slot)+1 == target {
			return errors.New("disk on fire")
		}
		return nil
	}
	t.Cleanup(func() { failAdvanceAfterStage = nil })
	return fault
}

func (f *cutStageFault) arm(slot uint16) { f.slot.Store(uint32(slot) + 1) }

// lockedPathOnly hides the pipeline methods of an advancer, so the writer orders every write on the
// locked path (Writer.stage), the path a database that keeps more than one copy takes.
type lockedPathOnly struct{ PairAdvancer }

// cutFreshID returns an id of bucket User whose slot the node holds no pair of.
func cutFreshID(t *testing.T, node *Node, db uint64, prefix string) (string, uint16) {
	t.Helper()
	for i := range 10_000 {
		id := fmt.Sprintf("%s%d", prefix, i)
		slot := node.slotOf(u30iDB, "User", id)
		if !node.pairs.WithHeld(slot, db, func(*cluster.Pair) {}) {
			return id, slot
		}
	}
	t.Fatal("no id found in a slot the node holds no pair of")
	return "", 0
}

// cutFillPast writes fillers to other slots until the log's synced sequence is past seq and the
// record at seq is no longer in the log's last segment, so a cut point above seq would remove it.
func cutFillPast(t *testing.T, node *Node, prefix string, seq uint64, avoid uint16) []string {
	t.Helper()
	var ids []string
	for round := range 40 {
		ids = append(ids, clampFillers(t, node, fmt.Sprintf("%s%d-", prefix, round), 10, avoid)...)
		retained, err := node.wal.RetentionView()
		if err != nil {
			t.Fatal(err)
		}
		// A cut at the synced tail takes more segments than a cut at seq: the one that holds seq is among them.
		upToTail, _ := retained.RemovableThrough(node.wal.SyncedSequence())
		if below, _ := retained.RemovableThrough(seq - 1); upToTail > below {
			return ids
		}
	}
	t.Fatalf("SCENARIO NOT REACHED: log sequence %d is still in the log's last segment after the fillers", seq)
	return nil
}

// TestTheQuietRuleIsTwoConditions: a pair is quiet when it carries no fence flag and its appended
// position is not above its applied one, and only then. [BREAK: each condition dropped in turn;
// Less reversed]
func TestTheQuietRuleIsTwoConditions(t *testing.T) {
	applied := cluster.Position{Epoch: 3, Seq: 5}
	cases := []struct {
		name  string
		pair  cluster.Pair
		quiet bool
	}{
		{"a clean pair whose last append is applied", cluster.Pair{AppliedPos: applied, AppendedEpoch: 3, AppendedSeq: 5, TailCursor: 9}, true},
		{"a copy, which never appends as an owner", cluster.Pair{AppliedPos: applied, TailCursor: 9}, true},
		{"a flag that is no fence", cluster.Pair{AppliedPos: applied, AppendedEpoch: 3, AppendedSeq: 5, Flags: flagReplayed}, true},
		{"appended in an older epoch than applied", cluster.Pair{AppliedPos: applied, AppendedEpoch: 2, AppendedSeq: 9}, true},
		{"the replay is needed", cluster.Pair{AppliedPos: applied, AppendedEpoch: 3, AppendedSeq: 5, Flags: flagReplayNeeded}, false},
		{"the boot replay is owed", cluster.Pair{AppliedPos: applied, AppendedEpoch: 3, AppendedSeq: 5, Flags: flagBootReplay}, false},
		{"the first apply failed", cluster.Pair{AppliedPos: applied, AppendedEpoch: 3, AppendedSeq: 5, Flags: flagFirstApplyFailed}, false},
		{"a fence flag on a copy", cluster.Pair{AppliedPos: applied, Flags: flagReplayNeeded | flagReplayed}, false},
		{"appended above applied in the same epoch", cluster.Pair{AppliedPos: applied, AppendedEpoch: 3, AppendedSeq: 6}, false},
		{"appended in a newer epoch at a lower sequence", cluster.Pair{AppliedPos: applied, AppendedEpoch: 4, AppendedSeq: 1}, false},
		{"appended and nothing applied yet", cluster.Pair{AppendedEpoch: 1, AppendedSeq: 1}, false},
	}
	for _, c := range cases {
		if got := pairQuiet(&c.pair); got != c.quiet {
			t.Errorf("%s: pairQuiet = %v, want %v", c.name, got, c.quiet)
		}
	}
}

// TestKIsTheLowestTermAndLeavesOutAnEmptyOne: K is the lowest of the synced tail + 1, the lowest
// hold, the lowest cursor of a pair that is not quiet and the lowest pin; a quiet pair holds
// nothing, and a term with no member is left out, never read as 1. [BREAK: floor on every pair's
// cursor; drop a term]
func TestKIsTheLowestTermAndLeavesOutAnEmptyOne(t *testing.T) {
	quiet := sampledPair{slot: 4, db: 1, cursor: 3, quiet: true}
	busy := sampledPair{slot: 9, db: 1, cursor: 700}
	cases := []struct {
		name        string
		sample      cutSample
		at          uint64
		holder      LogHolder
		quietPassed int
	}{
		{"the synced tail alone", cutSample{synced: 3005}, 3006, LogHolder{Term: TermUnsynced, At: 3006}, 0},
		{"a quiet pair at cursor 3", cutSample{synced: 3005, pairs: []sampledPair{quiet}}, 3006, LogHolder{Term: TermUnsynced, At: 3006}, 1},
		{"a hold below the synced tail", cutSample{synced: 3005, hold: logHold{at: 40, slot: 2, db: 1, found: true}, pairs: []sampledPair{quiet}},
			40, LogHolder{Term: TermHold, Slot: 2, DB: 1, At: 40}, 1},
		{"a busy pair below a quiet one's reach", cutSample{synced: 3005, pairs: []sampledPair{quiet, busy}}, 700, LogHolder{Term: TermPair, Slot: 9, DB: 1, At: 700}, 1},
		{"a busy pair below a hold", cutSample{synced: 3005, hold: logHold{at: 900, boot: true, found: true}, pairs: []sampledPair{busy}},
			700, LogHolder{Term: TermPair, Slot: 9, DB: 1, At: 700}, 0},
		{"a pin", cutSample{synced: 3005, pin: PinnedFloor{Kind: PinCatchUp, Slot: 7, DB: 1, Floor: 90}, pinned: true, pairs: []sampledPair{quiet, busy}},
			90, LogHolder{Term: TermPin, Pin: PinCatchUp, Slot: 7, DB: 1, At: 90}, 1},
		{"a quiet pair above the cut point is not passed", cutSample{synced: 3005, hold: logHold{at: 2, boot: true, found: true}, pairs: []sampledPair{quiet}},
			2, LogHolder{Term: TermHold, Boot: true, At: 2}, 0},
		{"a log that never held a record", cutSample{}, 1, LogHolder{Term: TermUnsynced, At: 1}, 0},
	}
	for _, c := range cases {
		cut, quietPassed := armedCutPoint(c.sample)
		if cut.at != c.at {
			t.Errorf("%s held the cut point: K = %d, want %d", c.name, cut.at, c.at)
			continue
		}
		if len(cut.holders) == 0 || cut.holders[0] != c.holder {
			t.Errorf("%s: the holders are %+v, want %+v first", c.name, cut.holders, c.holder)
		}
		if quietPassed != c.quietPassed {
			t.Errorf("%s: %d quiet pairs passed, want %d", c.name, quietPassed, c.quietPassed)
		}
	}
}

// TestACutRemovesNothingAPairHasNotApplied is T-C3, the fence on the copy path: a record that
// Replicator.applyDurably appended and could not apply leaves the pair fenced with its appended
// position not raised, so only the fence flag keeps the cut point at the pair's cursor.
// [BREAK: drop condition 1 of the quiet rule]
func TestACutRemovesNothingAPairHasNotApplied(t *testing.T) {
	fault := cutInstallStageFault(t)
	node, _, db := cutEmptyClusterNode(t)
	id, slot := cutFreshID(t, node, db, "copy")
	cutInsert(t, node, u30iDB, id)
	before := node.pairs.Snapshot(slot, db)
	// The record a copy would receive next: the pair's own last record, moved to the next position.
	key := pairKey{slot, db}
	read, err := readPairRecords(context.Background(), node.wal, key, pairRead{from: 1, records: 1000, bytes: 1 << 20})
	if err != nil || len(read.records) != 1 {
		t.Fatalf("SCENARIO NOT REACHED: the log gave %d records of the pair (%v), want 1", len(read.records), err)
	}
	next := read.records[0]
	next.Pos.Seq++
	next.Record.RequestID = [16]byte{0xC3}

	fault.arm(slot)
	out, err := node.cl.repl.applyRecord("n2", node.topology.Committed(), next, key)
	if err == nil {
		t.Fatalf("SCENARIO NOT REACHED: the record was not failed in its advance: %+v", out)
	}
	unapplied := node.wal.LastSequence()
	fenced := node.pairs.Snapshot(slot, db)
	if fenced.Flags&flagReplayNeeded == 0 || fenced.AppliedPos != before.AppliedPos || fenced.TailCursor != before.TailCursor || unapplied <= before.TailCursor {
		t.Fatalf("SCENARIO NOT REACHED: after the failed apply the pair is %+v and the log ends at %d (before: %+v)", fenced, unapplied, before)
	}
	if fenced.AppendedSeq != 0 && before.AppliedPos.Less(cluster.Position{Epoch: fenced.AppendedEpoch, Seq: fenced.AppendedSeq}) {
		t.Fatalf("SCENARIO NOT REACHED: the copy path raised the appended position to %d:%d, so the flag is not what holds the cut", fenced.AppendedEpoch, fenced.AppendedSeq)
	}
	cutFillPast(t, node, "f", unapplied, slot)

	_, cut, _ := node.logCutPlan()
	if cut.at > unapplied {
		t.Fatalf("K = %d, above the unapplied record at %d", cut.at, unapplied)
	}
	want := LogHolder{Term: TermPair, Slot: slot, DB: db, At: before.TailCursor}
	if cut.at != before.TailCursor || len(cut.holders) != 1 || cut.holders[0] != want {
		t.Fatalf("K = %d held by %+v, want %d held by %+v", cut.at, cut.holders, before.TailCursor, want)
	}
}

// TestAStrandedRecordHoldsTheCut: on the locked owner path a write whose advance fails after its
// record was appended returns an error and leaves the pair unfenced, with its appended position
// above its applied one (BUG-0837's shape). Only the second condition of the quiet rule keeps
// the cut point at the pair's cursor. [BREAK: drop condition 2 of the quiet rule]
func TestAStrandedRecordHoldsTheCut(t *testing.T) {
	fault := cutInstallStageFault(t)
	node, _, db := openQuietNode(t)
	node.writer.cfg.Advancer = lockedPathOnly{node.writer.cfg.Advancer}
	id, slot := cutFreshID(t, node, db, "stranded")
	clampWrite(t, node, id, "first", true)
	before := node.pairs.Snapshot(slot, db)

	fault.arm(slot)
	if _, err := node.Upsert(context.Background(), u30iDB, "User", u30iUser(id, "second", 1)); err == nil {
		t.Fatal("SCENARIO NOT REACHED: the write succeeded although its advance was failed")
	}
	stranded := node.wal.LastSequence()
	after := node.pairs.Snapshot(slot, db)
	if after.Flags&cutFenceFlags != 0 || after.AppliedPos != before.AppliedPos || after.AppendedSeq != before.AppliedPos.Seq+1 || stranded <= before.TailCursor {
		t.Fatalf("SCENARIO NOT REACHED: after the failed write the pair is %+v and the log ends at %d (before: %+v)", after, stranded, before)
	}
	cutFillPast(t, node, "f", stranded, slot)

	_, cut, _ := node.logCutPlan()
	if cut.at > stranded {
		t.Fatalf("K = %d, above the stranded record at %d", cut.at, stranded)
	}
	want := LogHolder{Term: TermPair, Slot: slot, DB: db, At: before.TailCursor}
	if cut.at != before.TailCursor || len(cut.holders) != 1 || cut.holders[0] != want {
		t.Fatalf("K = %d held by %+v, want %d held by %+v", cut.at, cut.holders, before.TailCursor, want)
	}
}

// cutPublishPark parks the first section of one slot that reaches the point between its function and
// the publish of the pair's view, with the pair's lock held. It is installed before the node opens.
type cutPublishPark struct {
	slot atomic.Uint32 // the slot plus one; 0 parks nothing
	// appended reports whether the write's record is in the log: a section of the pair that ends before
	// that (an admission check) is not the one that releases the hold.
	appended atomic.Pointer[func() bool]
	once     sync.Once
	parked   chan struct{}
	release  chan struct{}
}

func cutInstallPublishPark(t *testing.T) *cutPublishPark {
	t.Helper()
	park := &cutPublishPark{parked: make(chan struct{}), release: make(chan struct{})}
	restore := cluster.SetBeforePublishForTest(func(slot uint16, _ uint64) {
		if target := park.slot.Load(); target != 0 && uint32(slot)+1 == target && (*park.appended.Load())() {
			park.once.Do(func() {
				close(park.parked)
				<-park.release
			})
		}
	})
	t.Cleanup(restore)
	return park
}

// TestAFirstWriteBetweenItsHoldAndItsViewHoldsTheCut: a first write that has released its log-floor
// hold and not yet published its view is seen by neither a reader of the holds nor a reader of the
// views. The cut reads each pair under its lock, so its sample waits for that write and then carries
// the pair's cursor. The wait is one-sided: correct code can never return while the lock is held, so
// the green run cannot flake. [BREAK: read the pairs with ReadView]
func TestAFirstWriteBetweenItsHoldAndItsViewHoldsTheCut(t *testing.T) {
	park := cutInstallPublishPark(t)
	node, _, db := openQuietNode(t)
	cutLoad(t, node, u30iDB, "c", 20)
	id, slot := cutFreshID(t, node, db, "first")

	last := node.wal.LastSequence()
	appended := func() bool { return node.wal.LastSequence() > last }
	park.appended.Store(&appended)
	park.slot.Store(uint32(slot) + 1)
	wrote := make(chan error, 1)
	go func() {
		_, err := node.Insert(context.Background(), u30iDB, "User", u30iUser(id, "first", 1))
		wrote <- err
	}()
	released := false
	release := func() {
		if !released {
			released = true
			close(park.release)
		}
	}
	defer release()
	select {
	case <-park.parked:
	case err := <-wrote:
		t.Fatalf("SCENARIO NOT REACHED: the first write returned (%v) without reaching the publish of its view", err)
	case <-time.After(cutWait):
		t.Fatal("SCENARIO NOT REACHED: the first write did not reach the publish of its view")
	}
	if view := node.pairs.ReadView(slot, db); view.TailCursor != 0 {
		t.Fatalf("SCENARIO NOT REACHED: the view already carries cursor %d", view.TailCursor)
	}
	if hold := node.floor.lowestHold(); hold.found || node.wal.LastSequence() != last+1 {
		t.Fatalf("SCENARIO NOT REACHED: the log floor holds %+v and the log ends at %d, want no hold and the write's record at %d", hold, node.wal.LastSequence(), last+1)
	}

	type plan struct {
		sample cutSample
		cut    logCutPoint
	}
	planned := make(chan plan, 1)
	go func() {
		sample, cut, _ := node.logCutPlan()
		planned <- plan{sample, cut}
	}()
	select {
	case <-planned:
		t.Fatal("the plan returned while the pair's lock was held")
	case <-time.After(200 * time.Millisecond):
	}
	release()
	if err := <-wrote; err != nil {
		t.Fatalf("the first write: %v", err)
	}
	var got plan
	select {
	case got = <-planned:
	case <-time.After(cutWait):
		t.Fatal("the plan did not return after the write was released")
	}
	cursor := node.pairs.Snapshot(slot, db).TailCursor
	found := false
	for _, pair := range got.sample.pairs {
		if pair.slot == slot && pair.db == db {
			found = pair.cursor == cursor && pair.quiet
		}
	}
	if cursor == 0 || !found {
		t.Fatalf("the sample does not carry the first write's pair at cursor %d as quiet: %+v", cursor, got.sample.pairs)
	}
}

// TestAHoldOfTheLogFloorHoldsTheCut: a record the log floor holds belongs to a pair that may have no
// cursor at all, so no pair's cursor stands for it and only the hold keeps the cut point at it.
// [BREAK: drop H from armedCutPoint]
func TestAHoldOfTheLogFloorHoldsTheCut(t *testing.T) {
	t.Run("a first write whose apply failed", func(t *testing.T) {
		node, _, db := openQuietNode(t)
		cutLoad(t, node, u30iDB, "c", 20)
		id, slot := cutFreshID(t, node, db, "held")
		failApplyOf(t, node, slot)
		if _, err := node.Insert(context.Background(), u30iDB, "User", u30iUser(id, "first", 1)); err == nil {
			t.Fatal("SCENARIO NOT REACHED: the first write succeeded although its apply was failed")
		}
		hold := node.floor.lowestHold()
		if pair := node.pairs.Snapshot(slot, db); !hold.found || hold.boot || hold.slot != slot || pair.TailCursor != 0 {
			t.Fatalf("SCENARIO NOT REACHED: the hold is %+v and the pair %+v, want a first-write hold of slot %d and no cursor", hold, pair, slot)
		}
		cutFillPast(t, node, "f", hold.at, slot)

		_, cut, _ := node.logCutPlan()
		want := LogHolder{Term: TermHold, Slot: slot, DB: db, At: hold.at}
		if cut.at != hold.at || len(cut.holders) == 0 || cut.holders[0] != want {
			t.Fatalf("K = %d held by %+v, want %d held by %+v", cut.at, cut.holders, hold.at, want)
		}
	})

	// BUG-0774's acceptance: a pair whose boot replay is deferred keeps the log from its stopped cursor.
	t.Run("a pair whose boot replay is deferred", func(t *testing.T) {
		dir, ids := bug0760TwoDatabases(t)
		var down atomic.Bool
		down.Store(true)
		node, _, release := openHeld(t, dir, func(n *Node) {
			n.fetcher.cfg.Reader = stuckReader{inner: n.fetcher.cfg.Reader, db: ids["other"], down: &down}
		})
		release()
		if got := bug0760Queue(t, node, u30iDB); len(got) != 1 {
			t.Fatalf("SCENARIO NOT REACHED: Queue of app = %v, want one element", got)
		}
		slot := bug0760Slot(t, "other")
		hold := node.floor.lowestHold()
		stuck := node.pairs.Snapshot(slot, ids["other"])
		if !hold.found || !hold.boot || stuck.Flags&cutFenceFlags == 0 {
			t.Fatalf("SCENARIO NOT REACHED: the hold is %+v and the stuck pair %+v, want the boot hold and a fenced pair", hold, stuck)
		}

		sample, cut, _ := node.logCutPlan()
		if cut.at > hold.at || cut.at > stuck.TailCursor {
			t.Fatalf("K = %d, above the stopped cursor %d of the deferred pair or its applied cursor %d", cut.at, hold.at, stuck.TailCursor)
		}

		// The fenced pair's cursor caps K by itself, so the check above passes without the boot hold.
		// With every busy pair taken out of the same sample, the boot hold alone must hold K.
		quiet := sample
		quiet.pairs = nil
		for _, pair := range sample.pairs {
			if pair.quiet {
				quiet.pairs = append(quiet.pairs, pair)
			}
		}
		alone, _ := armedCutPoint(quiet)
		want := LogHolder{Term: TermHold, Boot: true, At: hold.at}
		if alone.at != hold.at || !slices.Contains(alone.holders, want) {
			t.Fatalf("with no busy pair, K = %d held by %+v, want %d held by %+v", alone.at, alone.holders, hold.at, want)
		}
	})
}

// TestThePreCheckTakesNoPairLock: when no segment lies below min(S+1, H, P), the highest cut point
// any sample could give, the attempt says so without taking a pair lock, so a tick on a node with
// nothing to cut never waits for a write. [BREAK: sample before the pre-check]
func TestThePreCheckTakesNoPairLock(t *testing.T) {
	node := u30iOpen(t, t.TempDir())
	ctx := context.Background()
	db, err := node.CreateDatabase(ctx, u30iDB)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := node.CreateBucket(ctx, u30iDB, "User", Field{Name: "Name", Type: "string"}, Field{Name: "Age", Type: "int"}, Field{Name: "City", Type: "string"}); err != nil {
		t.Fatal(err)
	}
	// The empty first segment of a new node is removable; see openQuietNode.
	if removed, _, err := node.wal.RemoveOldestSynced(2); err != nil || !removed {
		t.Fatalf("removing the empty first segment = %v, %v", removed, err)
	}
	cutLoad(t, node, u30iDB, "c", 5)
	retained, err := node.wal.RetentionView()
	if err != nil {
		t.Fatal(err)
	}
	if segments, _ := retained.RemovableThrough(node.wal.SyncedSequence()); segments != 0 {
		t.Fatalf("SCENARIO NOT REACHED: %d segments lie below the synced tail of a log of one segment", segments)
	}
	slot := cutHeldWithCursor(node, db)[0]

	locked, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		defer close(finished)
		node.pairs.With(slot, db, func(*cluster.Pair) {
			close(locked)
			<-release
		})
	}()
	<-locked
	defer func() {
		close(release)
		<-finished
	}()

	done := make(chan LogCutOutcome, 1)
	go func() { done <- node.AttemptLogCut(ctx) }()
	select {
	case outcome := <-done:
		synced := node.wal.SyncedSequence()
		if !outcome.NothingBelow || outcome.Refusal != "" || outcome.Removed != 0 || outcome.CutAt != synced+1 {
			t.Fatalf("the attempt on a log of one segment = %+v, want NothingBelow at log sequence %d", outcome, synced+1)
		}
		if len(outcome.Holders) != 1 || outcome.Holders[0].Term != TermUnsynced {
			t.Fatalf("the holders are %+v, want the synced tail", outcome.Holders)
		}
	case <-time.After(cutWait):
		t.Fatal("the attempt blocked on a pair lock")
	}
}
