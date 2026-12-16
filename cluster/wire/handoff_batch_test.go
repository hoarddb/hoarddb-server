package wire

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

const batchDB2 uint64 = 2

// batchNode is a restarted node A of members A, B and C at RF 3, so both peers hold every pair,
// with databases u33DB and batchDB2, past the stop bound. It restart-holds the first perDB slots A
// owns in each database and returns the node and those slots. B and C answer ready at 0:0 unless
// a test says otherwise.
func batchNode(t *testing.T, perDB int) (*u33Node, []uint16) {
	t.Helper()
	members := []cluster.Member{u33Member("A", cluster.MemberActive), u33Member("B", cluster.MemberActive), u33Member("C", cluster.MemberActive)}
	state := u33State(5, 3, members, int64(u33DB), int64(batchDB2))
	table := cluster.BuildTable(state)
	var owned []uint16
	for slot := range uint16(barrierSlots) {
		if owner, ok := table.Owner(slot, 3); ok && owner.ID == "A" && len(owned) < perDB {
			owned = append(owned, slot)
		}
	}
	node := newU33Node("A")
	node.h.OnEpoch(state)
	for _, db := range []uint64{u33DB, batchDB2} {
		for _, slot := range owned {
			if held, decided := node.h.RestartHold(slot, db, 3, 5); !held || !decided {
				t.Fatalf("RestartHold(slot %d of database %d) = held %v decided %v, want both", slot, db, held, decided)
			}
		}
	}
	node.link.replies["B"] = PositionReply{State: PositionStateReady}
	node.link.replies["C"] = PositionReply{State: PositionStateReady}
	node.clock.set(u33Bound)
	return node, owned
}

func heldIn(node *u33Node, db uint64, slots []uint16) int {
	held := 0
	for _, slot := range slots {
		if node.pairs.Snapshot(slot, db).Flags&flagAwaiting != 0 {
			held++
		}
	}
	return held
}

// TestARestartHoldIsProvedWithOneBatchPerDatabaseAndPeer is BUG-0973's batched proof. After a
// restart a listing holds every pair the node owns, about 2,700 per database, and each proof asked
// every other copy for its position with one POSITION_QUERY per pair, so the hold grew as pairs x
// peers round trips. One Tick must ask each peer once per database, for all the pairs it proves.
// [BREAK: in Tick, skip the batch phase, so Target asks pair by pair]
func TestARestartHoldIsProvedWithOneBatchPerDatabaseAndPeer(t *testing.T) {
	node, owned := batchNode(t, 300)
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick: %v", err)
	}
	for _, db := range []uint64{u33DB, batchDB2} {
		if held := heldIn(node, db, owned); held != 0 {
			t.Fatalf("%d of %d restart-held pairs of database %d are still held after one Tick", held, len(owned), db)
		}
	}
	if singles := node.link.singleCalls(); singles != 0 {
		t.Fatalf("the Tick sent %d single POSITION_QUERY messages for %d pairs; every position was in a batch", singles, 2*len(owned))
	}
	batches := node.link.batchCalls()
	type peerDB struct {
		peer string
		db   uint64
	}
	seen := map[peerDB]bool{}
	for _, batch := range batches {
		key := peerDB{peer: batch.peer, db: batch.db}
		if seen[key] {
			t.Fatalf("peer %s was sent more than one batch for database %d in one Tick", batch.peer, batch.db)
		}
		seen[key] = true
		if !equalSlots(batch.slots, owned) {
			t.Fatalf("the batch to %s for database %d named %d slots, want the %d held ones", batch.peer, batch.db, len(batch.slots), len(owned))
		}
	}
	if len(batches) != 4 {
		t.Fatalf("one Tick sent %d batches, want 4: one per database (2) and peer (2)", len(batches))
	}
}

// TestABatchAnswerAheadOfThisNodeRaisesTheTargetAndKeepsTheHold: a batch entry is the same
// evidence as a single reply. A peer ahead of this node's own record sets the target, and the pair
// stays held until its applied position reaches it.
func TestABatchAnswerAheadOfThisNodeRaisesTheTargetAndKeepsTheHold(t *testing.T) {
	node, owned := batchNode(t, 4)
	ahead := cluster.Position{Epoch: 4, Seq: 9}
	node.link.replies["C"] = PositionReply{State: PositionStateReady, AppliedPos: ahead}
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick: %v", err)
	}
	if held := heldIn(node, u33DB, owned); held != len(owned) {
		t.Fatalf("%d of %d pairs opened behind a copy that answered %s in a batch", len(owned)-held, len(owned), ahead)
	}
	if target, known := node.h.CachedTarget(owned[0], u33DB); !known || target != ahead {
		t.Fatalf("the target is %s (known %v), want %s from C's batch entry", target, known, ahead)
	}
	if counts := node.h.HoldCounts(u33DB); counts.Held != len(owned) || counts.Awaiting != len(owned) || counts.StopProved != len(owned) || counts.TargetKnown != len(owned) {
		t.Fatalf("HoldCounts %+v, want %d held, awaiting, stop proved and with their target", counts, len(owned))
	}
	if singles := node.link.singleCalls(); singles != 0 {
		t.Fatalf("the Tick sent %d single queries; the batch answered every pair", singles)
	}
	for _, slot := range owned {
		u33SetApplied(node.pairs, slot, u33DB, ahead)
	}
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick: %v", err)
	}
	if held := heldIn(node, u33DB, owned); held != 0 {
		t.Fatalf("%d pairs still held after reaching the target", held)
	}
}

// TestAFailedBatchKeepsEveryPairItNamedHeld: a peer whose batch fails is silent for every pair the
// batch named, as a failed single query is for its pair, so under the restart hold's every-copy rule
// none of them opens. The single query is not asked behind the failure's back.
// [BREAK: on a failed batch, leave its pairs to the single query]
func TestAFailedBatchKeepsEveryPairItNamedHeld(t *testing.T) {
	node, owned := batchNode(t, 5)
	node.link.batchErr["B"] = errors.New("connection reset by peer")
	err := node.h.Tick(context.Background())
	if held := heldIn(node, u33DB, owned); held != len(owned) {
		t.Fatalf("%d of %d pairs opened although B's batch failed and B holds a copy of each", len(owned)-held, len(owned))
	}
	if err == nil || !strings.Contains(err.Error(), "connection reset by peer") {
		t.Fatalf("the Tick's error %v does not carry B's failure", err)
	}
	if singles := node.link.singleCalls(); singles != 0 {
		t.Fatalf("the Tick sent %d single queries after B's batch failed", singles)
	}
}

// TestAPartialBatchIsNotTakenForAnySlot: a reply that leaves a slot out names other slots than
// asked, and no entry of it is used, not even for the slots it does name.
// [BREAK: take the entries of a partial reply that match a slot asked]
func TestAPartialBatchIsNotTakenForAnySlot(t *testing.T) {
	node, owned := batchNode(t, 5)
	node.link.batchShort["B"] = true
	err := node.h.Tick(context.Background())
	if held := heldIn(node, u33DB, owned); held != len(owned) {
		t.Fatalf("%d of %d pairs opened on a partial POSITION_BATCH_REPLY", len(owned)-held, len(owned))
	}
	if err == nil || !strings.Contains(err.Error(), "POSITION_BATCH_REPLY") {
		t.Fatalf("the Tick's error %v does not name the refused reply", err)
	}
}

// TestAReplayingBatchEntryKeepsItsPairHeld: an entry with no position (the peer's boot replay of
// the pair is unfinished) is a copy that has not answered, never an answer.
func TestAReplayingBatchEntryKeepsItsPairHeld(t *testing.T) {
	node, owned := batchNode(t, 5)
	node.link.replaying[owned[2]] = true
	if err := node.h.Tick(context.Background()); err == nil {
		t.Fatal("the Tick reported nothing for a pair whose copy gave no position")
	}
	for i, slot := range owned {
		held := node.pairs.Snapshot(slot, u33DB).Flags&flagAwaiting != 0
		if held != (i == 2) {
			t.Fatalf("slot %d: held %v, want held only for the slot whose copy is replaying", slot, held)
		}
	}
}

// TestABatchThatDoesNotComeBackInTimeLeavesItsPairsToTheSingleQuery: a batch still out after
// handoffBatchWait leaves its pairs to the single query, so a slow or hung peer costs one wait and
// never holds a pair for good (review R2), and the Tick still ends within its budget.
// [BREAK: on a late batch, hold its pairs instead of asking the single query]
func TestABatchThatDoesNotComeBackInTimeLeavesItsPairsToTheSingleQuery(t *testing.T) {
	node, owned := batchNode(t, 5)
	node.link.batchHang["B"] = true
	start := time.Now()
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick: %v", err)
	}
	if took := time.Since(start); took > handoffAdvanceBudget+time.Second {
		t.Fatalf("the Tick took %s with B's batch hung", took)
	}
	if held := heldIn(node, u33DB, owned); held != 0 {
		t.Fatalf("%d of %d pairs still held: the single query should have answered after B's batch was late", held, len(owned))
	}
	if singles := node.link.singleCalls(); singles == 0 {
		t.Fatal("no single query was sent after B's batch hung")
	}
	if stats := node.h.BatchStats(); stats.Late == 0 {
		t.Fatalf("B's hung batch was not counted late: %+v", stats)
	}
}

// hookLink runs hook once, inside the first batch sent to hookPeer, after that batch's reply is
// computed: what happens on the node while a Tick's batch is out.
type hookLink struct {
	*u33Link
	hookPeer string
	once     sync.Once
	hook     func()
	// finished is closed when the hook has run. A single query waits for it: the hook changes what
	// the node is, and a Tick that stopped waiting for the batch (a loaded host can hold the hook for
	// hundreds of ms, past the Tick's 100 ms wait) must not read the pair before it has finished.
	finished chan struct{}
}

func (l *hookLink) QueryPosition(ctx context.Context, peer string, query PositionQuery) (PositionReply, error) {
	if l.hook != nil {
		select {
		case <-l.finished:
		case <-ctx.Done():
			return PositionReply{}, ctx.Err()
		}
	}
	return l.u33Link.QueryPosition(ctx, peer, query)
}

func (l *hookLink) QueryPositions(ctx context.Context, peer string, db uint64, slots []uint16) ([]PositionBatchEntry, error) {
	entries, err := l.u33Link.QueryPositions(ctx, peer, db, slots)
	if peer == l.hookPeer && l.hook != nil {
		l.once.Do(func() { l.hook(); close(l.finished) })
	}
	return entries, err
}

// hookNode is a restarted node A of members A, B and C at RF 3 behind a hookLink, past the stop
// bound, restart-holding four pairs whose copies rank A then B. B and C answer ready at 0:0.
func hookNode(t *testing.T) (*u33Node, *hookLink, []uint16) {
	t.Helper()
	return hookNodeOf(t, 4)
}

// hookNodeOf is hookNode restart-holding count pairs.
func hookNodeOf(t *testing.T, count int) (*u33Node, *hookLink, []uint16) {
	t.Helper()
	state := u33State(5, 3, u33Active("A", "B", "C"))
	table := cluster.BuildTable(state)
	var owned []uint16
	for slot := range uint16(barrierSlots) {
		copies := table.Copies(slot, 3)
		if copies[0].ID == "A" && copies[1].ID == "B" && len(owned) < count {
			owned = append(owned, slot)
		}
	}
	node := newU33Node("A")
	link := &hookLink{u33Link: node.link, hookPeer: "B", finished: make(chan struct{})}
	node.h = NewHandoff(HandoffConfig{Self: "A", Pairs: node.pairs, Link: link, CatchUp: node.catch, Drain: node.drain, Clock: node.clock, Retry: u33Retry})
	node.h.OnEpoch(state)
	for _, slot := range owned {
		if held, decided := node.h.RestartHold(slot, u33DB, 3, 5); !held || !decided {
			t.Fatalf("RestartHold(slot %d) = held %v decided %v, want both", slot, held, decided)
		}
	}
	node.link.replies["B"] = PositionReply{State: PositionStateReady}
	node.link.replies["C"] = PositionReply{State: PositionStateReady}
	node.clock.set(u33Bound)
	return node, link, owned
}

// wantTargetNotFromTheBatch fails when a pair opened, or took a target other than ahead, after the
// Tick: B's batch answer (0:0) was taken before B could hold ahead.
func wantTargetNotFromTheBatch(t *testing.T, node *u33Node, owned []uint16, ahead cluster.Position) {
	t.Helper()
	for _, slot := range owned {
		if target, known := node.h.CachedTarget(slot, u33DB); known && target != ahead {
			t.Errorf("slot %d: target %s, taken from B's batch answer that predates what B holds (%s)", slot, target, ahead)
		}
	}
	if held := heldIn(node, u33DB, owned); held != len(owned) {
		t.Errorf("%d of %d pairs opened behind B's %s", len(owned)-held, len(owned), ahead)
	}
}

// TestABatchAnswerIsNotUsedAfterAnEpochMovesThePair is review F2: epochs fed while the batch is out
// change the pair's generation without freeing its entry. A is committed down (epoch 6, B owns, A's
// entry becomes a sending hold), then active again (epoch 7, the same entry awaits B again) and B
// proves its stop, holding writes at epoch 6 that its batch answer, taken at epoch 5, does not show.
// The answer was planned for the generation before and must not be taken.
// [BREAK: in positionBatch.answer, check only that the entry is the one planned]
func TestABatchAnswerIsNotUsedAfterAnEpochMovesThePair(t *testing.T) {
	node, link, owned := hookNode(t)
	ahead := cluster.Position{Epoch: 6, Seq: 9}
	down := []cluster.Member{u33Member("A", cluster.MemberDown), u33Member("B", cluster.MemberActive), u33Member("C", cluster.MemberActive)}
	before := map[uint16]*handoffPair{}
	link.hook = func() {
		node.h.mu.Lock()
		for _, slot := range owned {
			before[slot] = node.h.pairs[pairKey{slot, u33DB}]
		}
		node.h.mu.Unlock()
		node.h.OnEpoch(u33State(6, 3, down))
		node.h.OnEpoch(u33State(7, 3, u33Active("A", "B", "C")))
		if err := node.h.OnHandoffStopped("B", u33Env(kindHandoffStopped, 7, u33DB), HandoffStopped{ToEpoch: 7, Bitmap: BitmapOfSlots(owned)}); err != nil {
			t.Errorf("STOPPED from B: %v", err)
		}
		node.h.mu.Lock()
		for _, slot := range owned {
			hp := node.h.pairs[pairKey{slot, u33DB}]
			if hp == nil || hp != before[slot] || !hp.barrier.StopProved {
				t.Errorf("precondition: slot %d is not the same entry with its stop proved after epochs 6 and 7", slot)
			}
		}
		node.h.mu.Unlock()
		node.link.mu.Lock()
		node.link.replies["B"] = PositionReply{State: PositionStateReady, AppliedPos: ahead}
		node.link.mu.Unlock()
	}
	tickPastHook(t, node, link)
	wantTargetNotFromTheBatch(t, node, owned, ahead)
}

// TestABatchAnswerIsNotUsedForAPairFreedAndOpenedAgain is review F1 (an ABA on the pair's entry):
// while B's batch is out, A is committed down (epoch 6, B owns and sends READY, so A's entry is
// freed), then active again (epoch 7, A owns, a new entry whose generation starts again, with B
// the predecessor) and B proves its stop. B acknowledged writes at epoch 6 that its batch answer,
// taken at epoch 5, does not show; before the fix all four pairs opened behind them with no
// further query.
// [BREAK: key the batch's answers by the pair and its generation only, not the planned entry]
func TestABatchAnswerIsNotUsedForAPairFreedAndOpenedAgain(t *testing.T) {
	node, link, owned := hookNode(t)
	ahead := cluster.Position{Epoch: 6, Seq: 9}
	down := []cluster.Member{u33Member("A", cluster.MemberDown), u33Member("B", cluster.MemberActive), u33Member("C", cluster.MemberActive)}
	link.hook = func() {
		node.h.OnEpoch(u33State(6, 3, down))
		if err := node.h.OnHandoffReady("B", u33Env(kindHandoffReady, 6, u33DB), HandoffReady{ToEpoch: 6, Bitmap: BitmapOfSlots(owned), AppliedPos: cluster.Position{Epoch: 5}}); err != nil {
			t.Errorf("READY from B: %v", err)
		}
		node.h.mu.Lock()
		for _, slot := range owned {
			if node.h.pairs[pairKey{slot, u33DB}] != nil {
				t.Errorf("precondition: slot %d still has an entry after B's READY", slot)
			}
		}
		node.h.mu.Unlock()
		node.h.OnEpoch(u33State(7, 3, u33Active("A", "B", "C")))
		if err := node.h.OnHandoffStopped("B", u33Env(kindHandoffStopped, 7, u33DB), HandoffStopped{ToEpoch: 7, Bitmap: BitmapOfSlots(owned)}); err != nil {
			t.Errorf("STOPPED from B: %v", err)
		}
		node.link.mu.Lock()
		node.link.replies["B"] = PositionReply{State: PositionStateReady, AppliedPos: ahead}
		node.link.mu.Unlock()
	}
	tickPastHook(t, node, link)
	wantTargetNotFromTheBatch(t, node, owned, ahead)
}

// TestBatchStatsCountLateAndFailedBatches is review F4: a batch not answered within handoffBatchWait
// sends its pairs to the single query, the slow path at thousands of pairs, so the node counts batches
// sent, late, not sent and failed, and a slow restart can say whether that is why.
// [BREAK: do not count a late batch]
func TestBatchStatsCountLateAndFailedBatches(t *testing.T) {
	node, _ := batchNode(t, 5)
	node.link.batchHang["B"] = true
	node.link.batchErr["C"] = errors.New("connection reset by peer")
	_ = node.h.Tick(context.Background())
	stats := node.h.BatchStats()
	// Two databases, two peers: B's two batches are late, C's two fail.
	if stats.Sent != 4 || stats.Late != 2 || stats.Failed != 2 || stats.LateSlots != 10 {
		t.Fatalf("batch stats %+v, want 4 sent, 2 late (10 slots), 2 failed", stats)
	}
}

// TestAdvanceDoesNotFinishAPairReCreatedDuringItsCatchUp is review R4: advance reads the pair's entry,
// unlocks for the catch-up and re-checks it after. Inside the catch-up the entry is freed (A down,
// B owns and sends READY) and re-created (A back at epoch 7, B proves its stop) and the new entry's
// own target is taken (B at 0:0, so applied already meets it). The catch-up advance ran was the old
// entry's: the new one must stay held until its own advance, never open on it.
// [BREAK: in advance's re-check, compare the gen only, not the entry]
func TestAdvanceDoesNotFinishAPairReCreatedDuringItsCatchUp(t *testing.T) {
	node, _, owned := hookNodeOf(t, 1)
	slot := owned[0]
	down := []cluster.Member{u33Member("A", cluster.MemberDown), u33Member("B", cluster.MemberActive), u33Member("C", cluster.MemberActive)}
	var recreated *handoffPair
	node.catch.during = func() {
		node.h.OnEpoch(u33State(6, 3, down))
		if err := node.h.OnHandoffReady("B", u33Env(kindHandoffReady, 6, u33DB), HandoffReady{ToEpoch: 6, Bitmap: BitmapOfSlots(owned), AppliedPos: cluster.Position{}}); err != nil {
			t.Errorf("READY from B: %v", err)
		}
		node.h.OnEpoch(u33State(7, 3, u33Active("A", "B", "C")))
		if err := node.h.OnHandoffStopped("B", u33Env(kindHandoffStopped, 7, u33DB), HandoffStopped{ToEpoch: 7, Bitmap: BitmapOfSlots(owned)}); err != nil {
			t.Errorf("STOPPED from B: %v", err)
		}
		if _, err := node.h.Target(context.Background(), slot, u33DB, 6); err != nil {
			t.Errorf("the re-created entry's own target: %v", err)
		}
		node.h.mu.Lock()
		recreated = node.h.pairs[pairKey{slot, u33DB}]
		node.h.mu.Unlock()
	}
	node.catch.mu.Lock()
	before := len(node.catch.calls)
	node.catch.mu.Unlock()
	_ = node.h.Tick(context.Background())
	if recreated == nil || !recreated.targetKnown {
		t.Fatalf("precondition: the pair was not re-created with its own target inside the catch-up (%+v)", recreated)
	}
	node.catch.mu.Lock()
	calls := len(node.catch.calls) - before
	node.catch.mu.Unlock()
	if flags := node.pairs.Snapshot(slot, u33DB).Flags; flags&flagAwaiting == 0 {
		t.Fatalf("the re-created pair opened on the catch-up its predecessor entry ran (%d catch-up for both entries)", calls)
	}
}

// deadlineLink fails peer's batches with an i/o deadline error at once, before the caller's context
// is done: the peer link's own socket deadline firing just ahead of the context's timer.
type deadlineLink struct {
	*u33Link
	peer string
}

func (l *deadlineLink) QueryPositions(ctx context.Context, peer string, db uint64, slots []uint16) ([]PositionBatchEntry, error) {
	if peer == l.peer {
		return nil, fmt.Errorf("read from data peer: read tcp: %w", os.ErrDeadlineExceeded)
	}
	return l.u33Link.QueryPositions(ctx, peer, db, slots)
}

// TestABatchThatHitsADeadlineIsLateNotFailed is review N3: on a loaded VM most batches failed with a
// socket i/o timeout (os.ErrDeadlineExceeded) that arrived before the context's own timer, and were
// counted as a silent peer, holding their pairs, instead of late, leaving them to the single query.
// A deadline is lateness, whichever timer fires first.
// [BREAK: classify only a done context as late]
func TestABatchThatHitsADeadlineIsLateNotFailed(t *testing.T) {
	node, owned := batchNode(t, 5)
	link := &deadlineLink{u33Link: node.link, peer: "B"}
	node.h = NewHandoff(HandoffConfig{Self: "A", Pairs: node.pairs, Link: link, CatchUp: node.catch, Drain: node.drain, Clock: node.clock, Retry: u33Retry})
	members := []cluster.Member{u33Member("A", cluster.MemberActive), u33Member("B", cluster.MemberActive), u33Member("C", cluster.MemberActive)}
	node.h.OnEpoch(u33State(5, 3, members, int64(u33DB), int64(batchDB2)))
	for _, slot := range owned {
		if held, decided := node.h.RestartHold(slot, u33DB, 3, 5); !held || !decided {
			t.Fatalf("RestartHold(slot %d) = held %v decided %v, want both", slot, held, decided)
		}
	}
	node.clock.set(2 * u33Bound) // this Handoff booted at u33Bound: its stop bound starts there
	tickErr := node.h.Tick(context.Background())
	if held := heldIn(node, u33DB, owned); held != 0 {
		t.Logf("Tick: %.400v; stats %+v", tickErr, node.h.BatchStats())
		t.Fatalf("%d of %d pairs held after B's batch hit an i/o deadline: it was taken for a silent peer, not a late batch", held, len(owned))
	}
	if stats := node.h.BatchStats(); stats.Failed != 0 || stats.Late == 0 {
		t.Fatalf("batch stats %+v, want B's batch counted late and none failed", stats)
	}
}

// tickPastHook is a Tick, then a Tick after the link's hook has finished. On a loaded host the hook
// takes longer than the Tick's 100 ms batch wait, so the first Tick may end with the hook half done:
// what must hold either way is that no pair opens on the answer asked before the hook, and that is
// read after the second Tick.
func tickPastHook(t *testing.T, node *u33Node, link *hookLink) {
	t.Helper()
	_ = node.h.Tick(context.Background())
	select {
	case <-link.finished:
	case <-time.After(10 * time.Second):
		t.Fatal("the link's hook did not finish")
	}
	_ = node.h.Tick(context.Background())
}
