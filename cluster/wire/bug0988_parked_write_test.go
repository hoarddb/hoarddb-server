package wire

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// BUG-0988: a write that meets a pair hold is parked in Handoff.Hold until the hold ends, then
// re-enters the write path, instead of being answered Held and refused.

// bug0988Rig is the new owner B of a move A to B, with the real barrier wiring (U33) and a real
// Writer over the same pairs, behind the node's own Sender.
type bug0988Rig struct {
	t      *testing.T
	node   *u33Node
	fx     *fixture
	slot   uint16
	sender nodeSender
}

func newBug0988Rig(t *testing.T) *bug0988Rig {
	t.Helper()
	first, second := u33State(1, 2, u33Active("A"), int64(testDB)), u33State(2, 2, u33Active("A", "B"), int64(testDB))
	slots := u33Moved(t, first, second, 2, "A", "B")
	node := newU33Node("B")
	node.link.replies["A"] = PositionReply{State: PositionStateReady}
	node.h.OnEpoch(first)
	node.h.OnEpoch(second)
	slot := slots[0]
	// The write path would have replayed the pair; the Handoff owns only the hold bits.
	node.pairs.With(slot, testDB, func(p *cluster.Pair) { p.Flags |= flagReplayed })

	fx := newFixture(t)
	fx.topo.committed, fx.topo.self, fx.topo.members = 2, "B", 2
	fx.topo.table = cluster.BuildTable(second)
	fx.topo.dbRow = DatabaseInfo{Name: "db", RF: 2, DefaultConcern: machine.ConcernOne}
	writer := NewWriter(WriterConfig{
		Topology: fx.topo, Pairs: node.pairs, Log: fx.wal, KV: fx.kv,
		Applier: NewDocumentApplier(fx.kv, pairRecorder{}), Clock: fixedClock{}, Lease: fx.lease,
		Dedupe: NewKVDedupeReader(fx.kv), Schema: fx.schema, Replication: fx.repl, WCTimeout: time.Second,
		DedupeWindow: machine.WindowConfig{Window: 8192, MaxResult: 1024},
	})
	n := &Node{
		cfg: NodeConfig{NodeID: "B"}, pairs: node.pairs, handoff: node.h, writer: writer,
		own: NewPairOwnership(node.pairs), topology: NewClusterTopology("B", c5Source{state: second}),
	}
	return &bug0988Rig{t: t, node: node, fx: fx, slot: slot, sender: nodeSender{node: n}}
}

type bug0988Result struct {
	answer WriteAnswer
	err    error
	took   time.Duration
}

// start sends one insert of id under requestID through the node's Sender.
func (r *bug0988Rig) start(ctx context.Context, id string, requestID byte, deadline time.Duration) <-chan bug0988Result {
	done := make(chan bug0988Result, 1)
	go func() {
		began := time.Now()
		answer, err := r.sender.Write(ctx, WriteRequest{Slot: r.slot, DBID: testDB, Op: insertOp(id), RequestID: [16]byte{0x88, requestID}, Deadline: deadline})
		done <- bug0988Result{answer, err, time.Since(began)}
	}()
	return done
}

// waitParked waits until want writes are parked on the pair, or fails when one returned first.
func (r *bug0988Rig) waitParked(want int, results ...<-chan bug0988Result) {
	r.t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		for _, done := range results {
			select {
			case got := <-done:
				r.t.Fatalf("a write that met an open hold returned instead of parking: answer %+v, err %v", got.answer, got.err)
			default:
			}
		}
		if r.parked() == want {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	r.t.Fatalf("%d writes parked on the pair, want %d", r.parked(), want)
}

func (r *bug0988Rig) parked() int {
	r.node.h.mu.Lock()
	defer r.node.h.mu.Unlock()
	hp := r.node.h.pairs[pairKey{r.slot, testDB}]
	if hp == nil {
		return 0
	}
	if len(hp.waiters) != len(hp.barrier.Held) {
		r.t.Errorf("%d waiters but %d held operations: the two lists must move together", len(hp.waiters), len(hp.barrier.Held))
	}
	return len(hp.waiters)
}

// endBarrier proves A stopped and sends READY, which ends B's awaiting hold.
func (r *bug0988Rig) endBarrier() {
	r.t.Helper()
	msg := HandoffStopped{ToEpoch: 2, Bitmap: BitmapOfSlots([]uint16{r.slot})}
	if err := r.node.h.OnHandoffStopped("A", u33Env(kindHandoffStopped, 2, testDB), msg); err != nil {
		r.t.Fatalf("OnHandoffStopped: %v", err)
	}
	if err := r.node.h.MaybeSendReady(context.Background(), r.slot, testDB); err != nil {
		r.t.Fatalf("MaybeSendReady: %v", err)
	}
	if r.node.h.barrierOpen(r.slot, testDB) {
		r.t.Fatal("the barrier is still open after STOPPED and READY")
	}
}

func (r *bug0988Rig) result(done <-chan bug0988Result) bug0988Result {
	r.t.Helper()
	select {
	case got := <-done:
		return got
	case <-time.After(10 * time.Second):
		r.t.Fatal("a parked write never returned")
		return bug0988Result{}
	}
}

// logged is how many records the node's log holds for the pair.
func (r *bug0988Rig) logged() int {
	return len(r.fx.logged())
}

func (r *bug0988Rig) hasDocument(id string) bool {
	r.t.Helper()
	encoded, err := store.EncodeComponent(id)
	if err != nil {
		r.t.Fatalf("EncodeComponent: %v", err)
	}
	snapshot := r.fx.kv.NewSnapshot()
	defer snapshot.Discard()
	_, err = snapshot.Get(store.DocumentPrefix(r.slot, testDB, testBucket, encoded))
	if errors.Is(err, storage.ErrKeyNotFound) {
		return false
	}
	if err != nil {
		r.t.Fatalf("reading document %q: %v", id, err)
	}
	return true
}

// TestAHeldWriteParksAndIsOrderedOnceTheBarrierEnds: a write that meets an open handoff hold waits
// in Handoff.Hold, and once READY ends the hold it re-enters the write path here and is applied.
// Before the fix it came back Held at once and every caller refused it.
func TestAHeldWriteParksAndIsOrderedOnceTheBarrierEnds(t *testing.T) {
	rig := newBug0988Rig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	done := rig.start(ctx, "w1", 1, 0)
	rig.waitParked(1, done)
	rig.endBarrier()
	got := rig.result(done)
	if got.err != nil || got.answer.Held || got.answer.Forward || got.answer.Outcome != machine.OutcomeApplied {
		t.Fatalf("the parked write after the hold ended: answer %+v, err %v; want applied here", got.answer, got.err)
	}
	if !rig.hasDocument("w1") || rig.logged() != 1 {
		t.Fatalf("the released write is not stored once: document %v, %d log records", rig.hasDocument("w1"), rig.logged())
	}
	if parked := rig.parked(); parked != 0 {
		t.Fatalf("%d writes still listed after the release", parked)
	}
}

// TestAParkedWriteIsNotOrderedBeforeTheBarrierEnds is the safety the hold exists for: while the
// barrier is open (the old owner is not proved stopped), nothing of the write reaches the log or the
// keyspace, however long it waits and however often the node tries to end the barrier. Once the
// barrier ends, a write that waited is applied exactly once. [GUARD: passes before and after the fix]
func TestAParkedWriteIsNotOrderedBeforeTheBarrierEnds(t *testing.T) {
	rig := newBug0988Rig(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	done := rig.start(ctx, "w1", 1, 0)
	var early *bug0988Result
	for range 20 {
		// Without STOPPED the stop is not proved, so this cannot end the barrier.
		if err := rig.node.h.MaybeSendReady(context.Background(), rig.slot, testDB); err != nil {
			t.Fatalf("MaybeSendReady: %v", err)
		}
		if !rig.node.h.barrierOpen(rig.slot, testDB) {
			t.Fatal("the barrier ended without the old owner's stop")
		}
		if rig.logged() != 0 || rig.hasDocument("w1") {
			t.Fatalf("a write was ordered on a pair whose barrier is open: %d log records, document %v", rig.logged(), rig.hasDocument("w1"))
		}
		if early == nil {
			select {
			case got := <-done:
				early = &got
			default:
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	if early != nil {
		if early.err == nil && !early.answer.Held {
			t.Fatalf("a write on an open barrier was answered %+v", early.answer)
		}
		return
	}
	rig.endBarrier()
	if got := rig.result(done); got.err != nil || got.answer.Outcome != machine.OutcomeApplied || rig.logged() != 1 {
		t.Fatalf("after the barrier ended: answer %+v, err %v, %d log records; want applied once", got.answer, got.err, rig.logged())
	}
}

// TestAParkedWriteTimesOutAtItsDeadlineWithTheNamedRefusal: a write whose hold outlasts its
// deadline leaves the list at the deadline and is refused with a retryable code that says nothing
// was written and what the wait is for, never a hang and never "in a few seconds".
func TestAParkedWriteTimesOutAtItsDeadlineWithTheNamedRefusal(t *testing.T) {
	const budget = 200 * time.Millisecond
	for _, tc := range []struct {
		name string
		ctx  func() (context.Context, context.CancelFunc)
		req  time.Duration
	}{
		{"the context's deadline", func() (context.Context, context.CancelFunc) {
			return context.WithTimeout(context.Background(), budget)
		}, 0},
		{"the client's deadline", func() (context.Context, context.CancelFunc) {
			return context.WithCancel(context.Background())
		}, budget},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newBug0988Rig(t)
			ctx, cancel := tc.ctx()
			defer cancel()
			got := rig.result(rig.start(ctx, "w1", 1, tc.req))
			var refusal *cluster.Error
			if !errors.As(got.err, &refusal) || refusal.Code != cluster.CodeUnavailable {
				t.Fatalf("a write held past its deadline: answer %+v, err %v; want an UNAVAILABLE refusal", got.answer, got.err)
			}
			if got.took < budget/2 {
				t.Fatalf("refused after %s: the write did not wait in the hold for its deadline of %s", got.took, budget)
			}
			for _, want := range []string{"deadline", "Nothing was written", "'nodes'", "previous owner"} {
				if !strings.Contains(refusal.Message, want) {
					t.Errorf("refusal %q lacks %q", refusal.Message, want)
				}
			}
			if strings.Contains(refusal.Message, "few seconds") {
				t.Errorf("refusal %q promises a time the hold does not give", refusal.Message)
			}
			if rig.parked() != 0 || rig.logged() != 0 || rig.hasDocument("w1") {
				t.Fatalf("a refused write is still listed (%d) or was ordered (%d log records)", rig.parked(), rig.logged())
			}
		})
	}
}

// TestAResendWhileParkedIsAnsweredOnceAndAppliedOnce: a client that resends under the same request
// id while the first send is parked, or after the first send timed out, gets one write: the second
// to be ordered is answered from the dedupe entry and nothing is applied twice.
func TestAResendWhileParkedIsAnsweredOnceAndAppliedOnce(t *testing.T) {
	t.Run("both parked", func(t *testing.T) {
		rig := newBug0988Rig(t)
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		first := rig.start(ctx, "w1", 1, 0)
		rig.waitParked(1, first)
		resend := rig.start(ctx, "w1", 1, 0)
		rig.waitParked(2, first, resend)
		rig.endBarrier()
		answers := []bug0988Result{rig.result(first), rig.result(resend)}
		deduped := 0
		for _, got := range answers {
			if got.err != nil || got.answer.Outcome != machine.OutcomeApplied {
				t.Fatalf("a send of the parked write: answer %+v, err %v; want applied", got.answer, got.err)
			}
			if got.answer.Deduped {
				deduped++
			}
		}
		if deduped != 1 || answers[0].answer.Pos != answers[1].answer.Pos {
			t.Fatalf("%d of 2 answers deduped at positions %s and %s, want one write answered twice", deduped, answers[0].answer.Pos, answers[1].answer.Pos)
		}
		if rig.logged() != 1 {
			t.Fatalf("%d log records for one request id, want 1", rig.logged())
		}
	})

	t.Run("the first timed out", func(t *testing.T) {
		rig := newBug0988Rig(t)
		short, cancelShort := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancelShort()
		if got := rig.result(rig.start(short, "w1", 1, 0)); got.err == nil {
			t.Fatalf("the first send outlived its deadline: answer %+v", got.answer)
		}
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		resend := rig.start(ctx, "w1", 1, 0)
		rig.waitParked(1, resend)
		rig.endBarrier()
		if got := rig.result(resend); got.err != nil || got.answer.Outcome != machine.OutcomeApplied || got.answer.Deduped {
			t.Fatalf("the resend: answer %+v, err %v; want applied, not deduped (the first send wrote nothing)", got.answer, got.err)
		}
		if rig.logged() != 1 {
			t.Fatalf("%d log records, want the resend's one", rig.logged())
		}
	})
}

// TestHeldRefusalsNameWhatEndsTheHold pins the wording: a hold that waits for a copy has no time
// bound, so neither the parked-operation refusal, the read gate's refusal nor create bucket's says
// "in a few seconds"; each says what ends it.
func TestHeldRefusalsNameWhatEndsTheHold(t *testing.T) {
	node, slot := u57restartHeld(t)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	overdue := u57refusal(t, u33Result(t, u33Park(node, ctx, HeldRequest{Slot: slot, DB: u33DB, RequestID: [16]byte{1}, Read: true})).err)

	gate := NewReadGate(ReadGateConfig{Topology: &fakeTopology{committed: testEpoch, self: "n1", members: 1}, Schema: &fakeSchema{}})
	readReq := ReadRequest{Slot: 7, DBID: 1}
	gateRestart := u57refusal(t, gate.holdRefusal(readReq, restartHoldCause))
	gateHandoff := u57refusal(t, gate.holdRefusal(readReq, handoffHoldCause))

	var mu sync.Mutex
	drawn := uint64(0x40)
	creator := NewCreateBucket(CreateBucketConfig{
		Sender: heldSender{}, Declarations: newU39Ring(), Topology: u39Topology{},
		DatabaseName: func(uint64) (string, bool) { return u39DBName, true },
		Published:    func(uint64) int64 { return u39Version },
		DrawID: func() (uint64, error) {
			mu.Lock()
			defer mu.Unlock()
			drawn++
			return drawn, nil
		},
	})
	_, err := creator.Run(context.Background(), u39DB, "Person", u39Fields())
	create := u39Code(t, err, cluster.CodeUnavailable)

	for name, text := range map[string]string{"overdue": overdue, "read gate, restart": gateRestart, "read gate, handoff": gateHandoff, "create bucket": create} {
		if strings.Contains(text, "few seconds") {
			t.Errorf("%s: %q promises a time a hold that waits for a copy does not give", name, text)
		}
		if !strings.Contains(text, "'nodes'") {
			t.Errorf("%s: %q does not say how to see the copy the hold waits for", name, text)
		}
	}
}

// TestHoldWriteParksOnlyOnAnOpenHoldAndUnderItsBound: HoldWrite does not park a write when no
// hold the Handoff could end is open on the pair (the Held answer stands, nothing would release
// it), nor past maxParkedWrites parked writes on the node, which bounds their memory.
func TestHoldWriteParksOnlyOnAnOpenHoldAndUnderItsBound(t *testing.T) {
	settled, slot := u36Settled(t)
	if _, parked, err := settled.h.HoldWrite(context.Background(), HeldRequest{Slot: slot, DB: u33DB, RequestID: [16]byte{1}}); parked || err != nil {
		t.Fatalf("HoldWrite on a pair with no hold: parked %v, err %v; want not parked", parked, err)
	}

	rig := newBug0988Rig(t)
	rig.node.h.mu.Lock()
	rig.node.h.parkedWrites = maxParkedWrites
	rig.node.h.mu.Unlock()
	if _, parked, err := rig.node.h.HoldWrite(context.Background(), HeldRequest{Slot: rig.slot, DB: testDB, RequestID: [16]byte{2}}); parked || err != nil {
		t.Fatalf("HoldWrite past the bound: parked %v, err %v; want not parked", parked, err)
	}
	got := rig.result(rig.start(context.Background(), "w1", 3, 0))
	if got.err != nil || !got.answer.Held || rig.parked() != 0 {
		t.Fatalf("a write past the bound: answer %+v, err %v, %d parked; want the Held answer at once", got.answer, got.err, rig.parked())
	}
	rig.node.h.mu.Lock()
	rig.node.h.parkedWrites = 0
	rig.node.h.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	done := rig.start(ctx, "w2", 4, 0)
	rig.waitParked(1, done)
	rig.node.h.mu.Lock()
	counted := rig.node.h.parkedWrites
	rig.node.h.mu.Unlock()
	if counted != 1 {
		t.Fatalf("%d parked writes counted, want 1", counted)
	}
	rig.endBarrier()
	if got := rig.result(done); got.err != nil || got.answer.Outcome != machine.OutcomeApplied {
		t.Fatalf("after the release: answer %+v, err %v", got.answer, got.err)
	}
	rig.node.h.mu.Lock()
	counted = rig.node.h.parkedWrites
	rig.node.h.mu.Unlock()
	if counted != 0 {
		t.Fatalf("%d parked writes counted after the release, want 0", counted)
	}
}
