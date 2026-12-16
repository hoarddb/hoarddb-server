package wire

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// gatedBatchLink is a peer whose position batch answers only when the test opens gate, and whose
// single queries never answer before their context ends. It records the context of every batch call
// so a test can see whether the call was cut when its Tick ended, and counts the calls that came back.
type gatedBatchLink struct {
	*u33Link
	gate chan struct{}

	mu       sync.Mutex
	perPeer  map[string]int
	contexts []context.Context
	returned int
}

func (l *gatedBatchLink) QueryPositions(ctx context.Context, peer string, db uint64, slots []uint16) ([]PositionBatchEntry, error) {
	l.mu.Lock()
	l.perPeer[peer]++
	l.contexts = append(l.contexts, ctx)
	l.mu.Unlock()
	defer func() {
		l.mu.Lock()
		l.returned++
		l.mu.Unlock()
	}()
	select {
	case <-l.gate:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	return l.u33Link.QueryPositions(ctx, peer, db, slots)
}

func (l *gatedBatchLink) QueryPosition(ctx context.Context, _ string, _ PositionQuery) (PositionReply, error) {
	<-ctx.Done()
	return PositionReply{}, ctx.Err()
}

func (l *gatedBatchLink) batchesTo(peer string) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.perPeer[peer]
}

func (l *gatedBatchLink) callsReturned() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.returned
}

func (l *gatedBatchLink) callContexts() []context.Context {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]context.Context(nil), l.contexts...)
}

// gatedBatchNode is a restarted node A of A, B and C at RF 3, every slot it owns in one database
// restart-held and past the stop bound, whose peers' batches answer only when the gate opens.
func gatedBatchNode(t *testing.T) (*u33Node, *gatedBatchLink, []uint16) {
	t.Helper()
	state := u33State(5, 3, u33Active("A", "B", "C"))
	table := cluster.BuildTable(state)
	var owned []uint16
	for slot := range uint16(barrierSlots) {
		if owner, ok := table.Owner(slot, 3); ok && owner.ID == "A" {
			owned = append(owned, slot)
		}
	}
	node := newU33Node("A")
	link := &gatedBatchLink{u33Link: node.link, gate: make(chan struct{}), perPeer: map[string]int{}}
	node.h = NewHandoff(HandoffConfig{Self: "A", Pairs: node.pairs, Link: link, CatchUp: node.catch, Drain: node.drain, Clock: node.clock, Retry: u33Retry})
	t.Cleanup(node.h.Close)
	node.h.OnEpoch(state)
	for _, slot := range owned {
		if held, decided := node.h.RestartHold(slot, u33DB, 3, 5); !held || !decided {
			t.Fatalf("RestartHold(%d) = %v %v", slot, held, decided)
		}
	}
	node.link.replies["B"] = PositionReply{State: PositionStateReady}
	node.link.replies["C"] = PositionReply{State: PositionStateReady}
	node.clock.set(u33Bound)
	return node, link, owned
}

// openGateAndWaitForCalls lets every batch call out come back, and returns once they all have.
func openGateAndWaitForCalls(t *testing.T, link *gatedBatchLink, calls int) {
	t.Helper()
	close(link.gate)
	deadline := time.Now().Add(10 * time.Second)
	for link.callsReturned() < calls {
		if time.Now().After(deadline) {
			t.Fatalf("%d of %d batch calls returned after the gate opened", link.callsReturned(), calls)
		}
		time.Sleep(time.Millisecond)
	}
}

// TestALateBatchsAnswerIsUsedOnTheNextTick is BUG-1032 cause 4. A batch slower than the Tick's
// wait was thrown away, and its call was cut with the Tick's deadline, which also drops the peer's
// connection, so the next Tick sent the same batch again and paid a new dial inside its wait. The
// late call must stay alive past its Tick, within a bound, and the next Tick uses its answer and
// sends no batch to that peer.
// [BREAK: in Handoff.askBatch, cut a late batch's call with the Tick's wait]
func TestALateBatchsAnswerIsUsedOnTheNextTick(t *testing.T) {
	node, link, owned := gatedBatchNode(t)
	_ = node.h.Tick(context.Background())
	if held := heldIn(node, u33DB, owned); held != len(owned) {
		t.Fatalf("%d pairs opened on the first Tick although no batch was answered", len(owned)-held)
	}
	for _, callCtx := range link.callContexts() {
		if err := callCtx.Err(); err != nil {
			t.Fatalf("a late batch's call was cut when its Tick ended (%v): the peer's connection is dropped with it, and the next Tick dials again", err)
		}
		deadline, bounded := callCtx.Deadline()
		if !bounded || time.Until(deadline) > handoffLateBatchMax {
			t.Fatalf("a late batch's call is not bounded by handoffLateBatchMax (%s): deadline set %v, %s ahead", handoffLateBatchMax, bounded, time.Until(deadline))
		}
	}
	openGateAndWaitForCalls(t, link, 2)
	_ = node.h.Tick(context.Background())
	if held := heldIn(node, u33DB, owned); held != 0 {
		t.Fatalf("%d of %d pairs are still held after the Tick that had the late answers", held, len(owned))
	}
	for _, peer := range []string{"B", "C"} {
		if sent := link.batchesTo(peer); sent != 1 {
			t.Fatalf("%d batches sent to %s over two Ticks, want 1: the second Tick uses the first one's answer", sent, peer)
		}
	}
}

// TestNoSecondBatchIsSentToAPeerWhileOneIsInFlight: a peer that is slower than the wait is not
// asked again by every Tick; one batch per peer and database is out at a time.
// [BREAK: in Handoff.askBatch, send a new batch although the peer's last one is still out]
func TestNoSecondBatchIsSentToAPeerWhileOneIsInFlight(t *testing.T) {
	node, link, _ := gatedBatchNode(t)
	for range 3 {
		_ = node.h.Tick(context.Background())
	}
	for _, peer := range []string{"B", "C"} {
		if sent := link.batchesTo(peer); sent != 1 {
			t.Fatalf("%d batches sent to %s in three Ticks while the first was still out, want 1", sent, peer)
		}
	}
}

// TestCloseEndsALateBatchCall: a late batch's call is owned by the Handoff, so Close ends it and
// returns only after it has, and no goroutine of it outlives the node.
// [BREAK: in Handoff.Close, do not cancel or wait for the late calls]
func TestCloseEndsALateBatchCall(t *testing.T) {
	node, link, _ := gatedBatchNode(t)
	_ = node.h.Tick(context.Background())
	node.h.Close()
	if returned := link.callsReturned(); returned != 2 {
		t.Fatalf("%d of 2 late batch calls had returned when Close did", returned)
	}
	node.h.Close()
}

// TestALateAnswerIsNotUsedForAPairFedAnEpochSince: the late answer says B holds nothing, asked of
// the pair at epoch 5. Before the next Tick the pair is freed and opened again at epoch 7 (a new
// entry, its gen starts again) and B now holds 6:9. The old answer is for another entry, so no
// pair opens on it. This guards the carried answer; the same rule guards the Tick's own batch
// (TestABatchAnswerIsNotUsedForAPairFreedAndOpenedAgainWithManyPairs).
// [BREAK: in positionBatch.answer, use a carried call's answer without checking the entry it was asked for]
func TestALateAnswerIsNotUsedForAPairFedAnEpochSince(t *testing.T) {
	node, link, owned := gatedBatchNode(t)
	_ = node.h.Tick(context.Background())
	openGateAndWaitForCalls(t, link, 2)
	ahead := cluster.Position{Epoch: 6, Seq: 9}
	node.link.mu.Lock()
	node.link.replies["B"] = PositionReply{State: PositionStateReady, AppliedPos: ahead}
	node.link.mu.Unlock()
	down := []cluster.Member{u33Member("A", cluster.MemberDown), u33Member("B", cluster.MemberActive), u33Member("C", cluster.MemberActive)}
	node.h.OnEpoch(u33State(6, 3, down))
	if err := node.h.OnHandoffReady("B", u33Env(kindHandoffReady, 6, u33DB), HandoffReady{ToEpoch: 6, Bitmap: BitmapOfSlots(owned), AppliedPos: cluster.Position{Epoch: 5}}); err != nil {
		t.Fatalf("READY from B: %v", err)
	}
	node.h.OnEpoch(u33State(7, 3, u33Active("A", "B", "C")))
	if err := node.h.OnHandoffStopped("B", u33Env(kindHandoffStopped, 7, u33DB), HandoffStopped{ToEpoch: 7, Bitmap: BitmapOfSlots(owned)}); err != nil {
		t.Fatalf("STOPPED from B: %v", err)
	}
	_ = node.h.Tick(context.Background())
	for _, slot := range owned {
		if target, known := node.h.CachedTarget(slot, u33DB); known && target != ahead {
			t.Fatalf("slot %d took target %s from the late epoch-5 answer, B holds %s", slot, target, ahead)
		}
	}
	if held := heldIn(node, u33DB, owned); held != len(owned) {
		t.Fatalf("%d of %d pairs opened; B holds %s and only a fresh query shows it", len(owned)-held, len(owned), ahead)
	}
}

// TestHeldPairsOfASeedingNodeRecheckAtSpreadTimes is the cause 3/5 review's S4: every pair that
// waits for its own copy's seed was given the same recheck time, now + 5 s, so a restarted node's
// pairs looked again in one burst every 5 s. The wait is shortened by a per-pair amount, the same
// on every run, so the rechecks spread and none comes later than 5 s.
// [BREAK: in Handoff.advance, give every pair the same recheck interval]
func TestHeldPairsOfASeedingNodeRecheckAtSpreadTimes(t *testing.T) {
	member := newHeldMember(t, nil)
	tail := u32Pos(u32Epoch, 3)
	slots := member.owned[:40]
	for _, slot := range slots {
		for seq := uint64(1); seq <= tail.Seq; seq++ {
			member.source.ownAppend(slot, u32Pos(u32Epoch, seq), cluster.Position{})
		}
	}
	member.link.replies["B"] = PositionReply{State: PositionStateReady, AppliedPos: tail}
	member.link.replies["C"] = PositionReply{State: PositionStateReady, AppliedPos: tail}
	member.rep.ready.Store(false)
	member.restartHold(t, slots...)
	if err := member.h.Tick(context.Background()); err != nil {
		t.Fatalf("Tick: %v", err)
	}
	distinct := map[time.Duration]bool{}
	member.h.mu.Lock()
	for _, slot := range slots {
		hp := member.h.pairs[pairKey{slot, u32DB}]
		if !hp.ownNotReady {
			member.h.mu.Unlock()
			t.Fatalf("slot %d is not waiting for its seed, so the test sets nothing up", slot)
		}
		recheck := hp.seedRecheckAt - u33Bound
		if recheck <= 0 || recheck > handoffNotReadyRecheck {
			member.h.mu.Unlock()
			t.Fatalf("slot %d rechecks %s after the Tick, want within (0, %s]", slot, recheck, handoffNotReadyRecheck)
		}
		distinct[recheck] = true
	}
	member.h.mu.Unlock()
	if len(distinct) < len(slots)/2 {
		t.Fatalf("%d pairs recheck at only %d distinct times: they look again in one burst", len(slots), len(distinct))
	}
}

// TestTheNextTickWaitsTheRaisedWaitForACarriedBatch: a carried batch that is still out is waited for
// again by the next Tick, and for the raised wait, not the base one: an answer that lands 100 to 200
// ms into that Tick is used instead of sending the pairs to the single query. The peers never answer
// here, so the Tick lasts its batch wait plus its 250 ms budget (the single queries hang to the
// budget); a Tick that waited only handoffBatchWait lasts about 350 ms. Load only lengthens a Tick,
// so the lower bound cannot fail on correct code.
// [BREAK: in Handoff.Tick, always wait handoffBatchWait for the batches]
func TestTheNextTickWaitsTheRaisedWaitForACarriedBatch(t *testing.T) {
	node, _, _ := gatedBatchNode(t)
	_ = node.h.Tick(context.Background())
	node.h.mu.Lock()
	raised := node.h.batchWait
	node.h.mu.Unlock()
	if raised != 2*handoffBatchWait {
		t.Fatalf("after a late batch the next wait is %s, want %s", raised, 2*handoffBatchWait)
	}
	began := time.Now()
	_ = node.h.Tick(context.Background())
	if took, least := time.Since(began), raised+handoffAdvanceBudget-50*time.Millisecond; took < least {
		t.Fatalf("the second Tick lasted %s, want at least %s: it waited less than the raised %s for the batch still out", took, least, raised)
	}
}

// TestALateBatchCallIsCappedBelowTheLaneBound: a late call holds its peer's main lane (one
// connection, one call at a time: transport.ChannelClient.CallTimed's turn) for its whole life, and
// HANDOFF_READY and the single queries to that peer queue behind it. The link already bounds a main
// lane call to linkCallTimeout; a late call is held to half of that, so a hung peer holds the lane
// no longer than the peer network takes to call it silent (peer.Config.SilentAfter, 1 s).
func TestALateBatchCallIsCappedBelowTheLaneBound(t *testing.T) {
	if handoffLateBatchMax > linkCallTimeout/2 {
		t.Fatalf("handoffLateBatchMax is %s, want at most %s: a late call holds the peer's main lane while it is out", handoffLateBatchMax, linkCallTimeout/2)
	}
}
