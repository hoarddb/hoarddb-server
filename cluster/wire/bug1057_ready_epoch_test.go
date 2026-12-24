package wire

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// bug1057Repl is the write path's replication as the old owner of BUG-1057 sees it: the copy never
// acknowledges, whileWaiting runs once inside the concern wait, and Covered is the real Replicator's,
// because the drain latch a HANDOFF_READY sets is the code under test.
type bug1057Repl struct {
	*fakeRepl
	drain        *Replicator
	whileWaiting func()
}

func (r *bug1057Repl) Await(context.Context, uint16, uint64, cluster.Position, int) int {
	if hook := r.whileWaiting; hook != nil {
		r.whileWaiting = nil
		hook()
	}
	return 0
}

func (r *bug1057Repl) Covered(slot uint16, db uint64, pos cluster.Position) bool {
	return r.drain.Covered(slot, db, pos)
}

// bug1057Rig is an RF 2 pair whose owner n1 is committed down while it runs, so the pair moves to its
// copy n2: n1 is the fixture's real Writer with a real Handoff and a real Replicator's drain latch
// behind it, n2 a real Handoff. The test carries the barrier messages between the two by hand.
type bug1057Rig struct {
	fx            *fixture
	repl          *bug1057Repl
	oldOwner      *Handoff
	oldLink       *u33Link
	newOwner      *u33Node
	before, after cluster.ClusterState
	// moved is every slot the epoch moves from n1 to n2, and slot the one the test writes to.
	moved []uint16
	slot  uint16
}

func newBug1057Rig(t *testing.T) *bug1057Rig { return newBug1057RigAt(t, 0) }

// newBug1057RigAt is newBug1057Rig with both Handoffs reporting cluster version version. Zero leaves
// HandoffConfig.ClusterVersion nil, which is the old HANDOFF_READY form (BUG-1057 part 2).
func newBug1057RigAt(t *testing.T, version uint8) *bug1057Rig {
	t.Helper()
	var clusterVersion func() uint8
	if version != 0 {
		clusterVersion = func() uint8 { return version }
	}
	rig := &bug1057Rig{fx: newFixture(t), oldLink: newU33Link(), newOwner: newU33Node("n2")}
	rig.newOwner.h.cfg.ClusterVersion = clusterVersion
	rig.before = u33State(int64(testEpoch), 2, testMembers("n1", "n2"), int64(testDB))
	rig.after = u33State(int64(testEpoch)+1, 2, []cluster.Member{u33Member("n1", cluster.MemberDown), u33Member("n2", cluster.MemberActive)}, int64(testDB))
	rig.moved = u33Moved(t, rig.before, rig.after, 2, "n1", "n2")
	rig.slot = rig.moved[0]

	fx := rig.fx
	fx.topo.mu.Lock()
	fx.topo.table, fx.topo.members = cluster.BuildTable(rig.before), 2
	fx.topo.dbRow = DatabaseInfo{RF: 2, DefaultConcern: machine.ConcernMajority}
	fx.topo.mu.Unlock()
	fx.markReady(rig.slot)
	drain := mustReplicator(t, ReplicatorConfig{
		Self: "n1", Committed: fx.topo.Committed, Pairs: fx.pairs, Advancer: NewLocalAdvancer(fx.pairs, fx.kv),
		Copies: func(uint16, uint64) []string { return []string{"n1", "n2"} },
		Owner: func(slot uint16, _ uint64) (string, bool) {
			owner, ok := fx.topo.Table().Owner(slot, 2)
			return owner.ID, ok
		},
	})
	rig.repl = &bug1057Repl{fakeRepl: fx.repl, drain: drain}
	fx.w = NewWriter(WriterConfig{
		Topology: fx.topo, Pairs: fx.pairs, Log: fx.wal, KV: fx.kv,
		Applier: NewDocumentApplier(fx.kv, pairRecorder{}), Clock: fixedClock{}, Lease: fx.lease,
		Dedupe: fx.dedupe, Schema: fx.schema, Replication: rig.repl,
		WCTimeout: fx.w.cfg.WCTimeout, DedupeWindow: machine.WindowConfig{Window: 8192, MaxResult: 1024},
	})
	rig.oldOwner = NewHandoff(HandoffConfig{
		Self: "n1", Pairs: fx.pairs, Link: rig.oldLink, CatchUp: &u33Catch{}, Drain: drain, Clock: &u33Clock{}, Retry: u33Retry,
		ClusterVersion: clusterVersion,
	})
	rig.oldOwner.OnEpoch(rig.before)
	rig.newOwner.h.OnEpoch(rig.before)
	return rig
}

// open commits the epoch that marks n1 down on both nodes. n1 runs and hears the commit, so it stops
// and says so; n2 opens the pair on a target taken from the copies that are not down, which is itself
// alone. It returns the first HANDOFF_READY n2 sent, which carries the position it opened at, and
// delivers it to nobody.
func (rig *bug1057Rig) open(t *testing.T) HandoffReady {
	t.Helper()
	fx, node, newEpoch := rig.fx, rig.newOwner, uint64(rig.after.Epoch)
	fx.topo.mu.Lock()
	fx.topo.table, fx.topo.committed = cluster.BuildTable(rig.after), newEpoch
	fx.topo.mu.Unlock()
	rig.oldOwner.OnEpoch(rig.after)
	node.h.OnEpoch(rig.after)
	if err := rig.oldOwner.Tick(context.Background()); err != nil {
		t.Fatalf("the old owner's Tick after the move: %v", err)
	}
	_, stops, _ := rig.oldLink.counts()
	if stops == 0 {
		t.Fatal("the old owner sent no HANDOFF_STOPPED")
	}
	stopped := rig.oldLink.stops[stops-1].msg
	if err := node.h.OnHandoffStopped("n1", u33Env(kindHandoffStopped, newEpoch, testDB), stopped); err != nil {
		t.Fatalf("the new owner's OnHandoffStopped: %v", err)
	}
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatalf("the new owner's Tick after HANDOFF_STOPPED: %v", err)
	}
	if flags := node.pairs.Snapshot(rig.slot, testDB).Flags; flags&flagAwaiting != 0 || flags&flagStopProved == 0 {
		t.Fatalf("the new owner's pair flags are %05b, want the pair open", flags)
	}
	if asked := node.link.singleCalls() + len(node.link.batchCalls()); asked != 0 {
		t.Fatalf("the new owner asked %d positions of other members, want none: the old owner is committed down and so is not asked", asked)
	}
	_, _, readies := node.link.counts()
	if readies == 0 {
		t.Fatal("the new owner sent no HANDOFF_READY when it opened")
	}
	return node.link.readies[readies-1].msg
}

// deliver hands one HANDOFF_READY of the new owner to the old owner.
func (rig *bug1057Rig) deliver(t *testing.T, ready HandoffReady) {
	t.Helper()
	if err := rig.oldOwner.OnHandoffReady("n2", u33Env(kindHandoffReady, uint64(rig.after.Epoch), testDB), ready); err != nil {
		t.Fatalf("the old owner's OnHandoffReady: %v", err)
	}
}

// sending reports whether the old owner still holds the pair for its handoff.
func (rig *bug1057Rig) sending() bool {
	return rig.fx.pairs.Snapshot(rig.slot, testDB).Flags&flagSending != 0
}

// move is open with the new owner holding nothing of the old epoch: its first HANDOFF_READY reaches
// the old owner and keeps the hold. It returns the position n2 opened at.
func (rig *bug1057Rig) move(t *testing.T) cluster.Position {
	t.Helper()
	first := rig.open(t)
	rig.deliver(t, first)
	if !rig.sending() {
		t.Fatalf("the old owner's pair flags are %05b after a HANDOFF_READY at %s, want the sending hold kept: it appended past that position", rig.fx.pairs.Snapshot(rig.slot, testDB).Flags, first.AppliedPos)
	}
	return first.AppliedPos
}

// askAgain is askAgainFor when the write's pair is the only one the old owner still holds.
func (rig *bug1057Rig) askAgain(t *testing.T) cluster.Position {
	t.Helper()
	return rig.askAgainFor(t, rig.slot)
}

// askAgainFor is the old owner's next Tick, which repeats HANDOFF_REQ for the pairs it still holds
// (held, in slot order), and the one HANDOFF_READY the new owner sends again for them (machine row
// Q4). It returns that READY's position, the least over the pairs it names.
func (rig *bug1057Rig) askAgainFor(t *testing.T, held ...uint16) cluster.Position {
	t.Helper()
	node, newEpoch := rig.newOwner, uint64(rig.after.Epoch)
	before, _, _ := rig.oldLink.counts()
	if err := rig.oldOwner.Tick(context.Background()); err != nil {
		t.Fatalf("the old owner's second Tick: %v", err)
	}
	reqs, _, _ := rig.oldLink.counts()
	if reqs != before+1 {
		t.Fatalf("the old owner's second Tick sent %d HANDOFF_REQ, want 1", reqs-before)
	}
	req := rig.oldLink.reqs[reqs-1].msg
	if slots := SlotsOfBitmap(req.Bitmap); !slices.Equal(slots, held) {
		t.Fatalf("the repeated HANDOFF_REQ names slots %v, want %v, the pairs still held", slots, held)
	}
	_, _, sent := node.link.counts()
	if err := node.h.OnHandoffReq("n1", u33Env(kindHandoffReq, newEpoch, testDB), req); err != nil {
		t.Fatalf("the new owner's OnHandoffReq: %v", err)
	}
	_, _, readies := node.link.counts()
	if readies != sent+1 {
		t.Fatalf("the new owner answered the repeated HANDOFF_REQ with %d HANDOFF_READY, want 1", readies-sent)
	}
	again := node.link.readies[readies-1].msg
	if slots := SlotsOfBitmap(again.Bitmap); !slices.Equal(slots, held) {
		t.Fatalf("the HANDOFF_READY sent again names slots %v, want %v", slots, held)
	}
	rig.deliver(t, again)
	return again.AppliedPos
}

// TestAReadyOfALaterEpochDoesNotVouchForTheOldOwnersTail (BUG-1057): an RF 2 owner appends a write at
// e:1 and waits for its copy, which never acknowledges it. While it waits the owner is committed down,
// although it runs and hears the commit; the copy becomes the owner, opens the pair on what it holds
// (nothing of e:1: a member committed down is not asked for its position) and takes a write at e+1:1.
// The old owner cannot vouch for e:1, so its answer is unknown.
//
// The cluster's steps run inside the write's own concern wait, so their order is fixed and nothing sleeps.
func TestAReadyOfALaterEpochDoesNotVouchForTheOldOwnersTail(t *testing.T) {
	cases := []struct {
		name string
		// newOwnerWrote: the new owner took a write at the new epoch before the old owner asked
		// again, so the HANDOFF_READY it sends again carries a position of the new epoch.
		newOwnerWrote bool
	}{
		{name: "the new owner has ordered nothing yet", newOwnerWrote: false},
		{name: "the new owner has ordered at the new epoch", newOwnerWrote: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := newBug1057Rig(t)
			newEpoch := uint64(rig.after.Epoch)
			var opened, again cluster.Position
			ran := false
			rig.repl.whileWaiting = func() {
				ran = true
				opened = rig.move(t)
				if tc.newOwnerWrote {
					u33SetApplied(rig.newOwner.pairs, rig.slot, testDB, cluster.Position{Epoch: newEpoch, Seq: 1})
				}
				again = rig.askAgain(t)
			}
			answer, err := rig.fx.w.Write(context.Background(), rig.fx.request(rig.slot, "d1"))
			if err != nil {
				t.Fatalf("Write: %v", err)
			}
			if !ran {
				t.Fatal("the write never waited for its copy, so nothing was tested")
			}
			wrote := cluster.Position{Epoch: testEpoch, Seq: 1}
			if answer.Pos != wrote {
				t.Fatalf("the write took position %s, want %s", answer.Pos, wrote)
			}
			if !opened.Less(wrote) {
				t.Fatalf("the new owner opened the pair at %s, which covers the write at %s: the fixture is wrong", opened, wrote)
			}
			if tc.newOwnerWrote && again.Epoch != newEpoch {
				t.Fatalf("the HANDOFF_READY sent again carried %s, want a position of epoch %d", again, newEpoch)
			}
			if answer.Outcome != machine.OutcomeUnknown {
				t.Fatalf("the old owner answered %q for the write at %s. The new owner opened the pair at %s and never held that position; the HANDOFF_READY it sent again carried %s, and the old owner took that as covering %s. Want %q",
					answer.Outcome, wrote, opened, again, wrote, machine.OutcomeUnknown)
			}
		})
	}
}

// TestAReadyCarryingAnotherPairsPositionDoesNotVouchForThisPair (BUG-1057, the same wrong answer by
// another path): one HANDOFF_READY covers every pair it names and carries the least of their
// positions, so a position of the drained epoch in it may be another pair's. Two pairs move
// together. The write's pair is as in the first test: the new owner opened it at 0:0, never held the
// old owner's e:1 and ordered at e+1:1. The other pair the new owner holds through e:5, short of the
// old owner's e:9, so it stays held. The READY the old owner asks for again names both and carries
// e:5: an epoch-e position at or past e:1 that says nothing about the write's pair. The hold of the
// write's pair ends, and the old owner cannot vouch for e:1, so its answer is unknown.
func TestAReadyCarryingAnotherPairsPositionDoesNotVouchForThisPair(t *testing.T) {
	rig := newBug1057Rig(t)
	newEpoch := uint64(rig.after.Epoch)
	other := rig.moved[1]
	if other <= rig.slot {
		t.Fatalf("the moved slots %v are not in slot order: the fixture is wrong", rig.moved[:2])
	}
	wrote := cluster.Position{Epoch: testEpoch, Seq: 1}
	otherHeld := cluster.Position{Epoch: testEpoch, Seq: 5}
	var again cluster.Position
	ran := false
	rig.repl.whileWaiting = func() {
		ran = true
		u33SetApplied(rig.fx.pairs, other, testDB, cluster.Position{Epoch: testEpoch, Seq: 9})
		u33SetApplied(rig.newOwner.pairs, other, testDB, otherHeld)
		rig.move(t)
		u33SetApplied(rig.newOwner.pairs, rig.slot, testDB, cluster.Position{Epoch: newEpoch, Seq: 1})
		again = rig.askAgainFor(t, rig.slot, other)
		if rig.sending() {
			t.Fatalf("the old owner still holds the write's pair after a HANDOFF_READY at %s, want the hold ended", again)
		}
		if rig.fx.pairs.Snapshot(other, testDB).Flags&flagSending == 0 {
			t.Fatalf("the old owner's hold of the other pair ended on a HANDOFF_READY at %s, short of its e:9", again)
		}
	}
	answer, err := rig.fx.w.Write(context.Background(), rig.fx.request(rig.slot, "d1"))
	if err != nil {
		t.Fatalf("Write: %v", err)
	}
	if !ran {
		t.Fatal("the write never waited for its copy, so nothing was tested")
	}
	if answer.Pos != wrote {
		t.Fatalf("the write took position %s, want %s", answer.Pos, wrote)
	}
	if again != otherHeld {
		t.Fatalf("the HANDOFF_READY sent again carried %s, want %s, the other pair's position and the least of the two", again, otherHeld)
	}
	if answer.Outcome != machine.OutcomeUnknown {
		t.Fatalf("the old owner answered %q for the write at %s. The new owner never held that position; the HANDOFF_READY that ended the hold named two pairs and carried %s, the other pair's position, and the old owner took it as covering %s. Want %q",
			answer.Outcome, wrote, again, wrote, machine.OutcomeUnknown)
	}
}

// TestOnlyAReadyOfTheDrainedEpochVouchesForAWriteTheNewOwnerHolds (BUG-1057, the cost of the fix):
// the same move, but the new owner does hold the old owner's write at e:1 (it never acknowledged it
// on the stream), so that pair opens at e:1. A HANDOFF_READY that names the pair alone and carries
// e:1 ends the hold and latches the drain, and the write is answered applied_degraded.
//
// Every other READY that ends the hold vouches for nothing, and the write the new owner does hold
// is answered unknown. That is the accepted cost, in two shapes:
//   - A READY of several pairs carries the least of their positions, which may be another pair's,
//     so it latches none of them, even when every pair it names holds e:1. The first READY of a
//     move names every pair that opened with it.
//   - A first READY that carried a lower pair's position (or was lost) keeps the pair held until
//     the old owner asks again. If the new owner has ordered on the pair at e+1 by then, the READY
//     sent again carries e+1:1.
//
// In both the hold ends, so parked callers go to the new owner. The client is told in the words it
// already knows: the reply carries write_outcome "unknown" with the position, and no refusal.
func TestOnlyAReadyOfTheDrainedEpochVouchesForAWriteTheNewOwnerHolds(t *testing.T) {
	cases := []struct {
		name string
		// everyPair: every pair that moves holds e:1 on the new owner, so the first READY, which
		// names them all, carries it. Otherwise only the write's pair does, the first READY carries
		// 0:0, the least, and the READY asked again names the write's pair alone.
		everyPair bool
		// newOwnerWrote: the new owner took a write at the new epoch before the old owner asked again.
		newOwnerWrote bool
		want          machine.Outcome
	}{
		{name: "the first READY names every moved pair at the write's position", everyPair: true, want: machine.OutcomeUnknown},
		{name: "the first READY carries a lower pair's position and the one asked again names the pair alone at the write's", want: machine.OutcomeAppliedDegraded},
		{name: "the first READY carries a lower pair's position and the new owner has ordered since", newOwnerWrote: true, want: machine.OutcomeUnknown},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rig := newBug1057Rig(t)
			newEpoch := uint64(rig.after.Epoch)
			wrote := cluster.Position{Epoch: testEpoch, Seq: 1}
			var carried cluster.Position
			ran := false
			rig.repl.whileWaiting = func() {
				ran = true
				holders, least := []uint16{rig.slot}, cluster.Position{}
				if tc.everyPair {
					holders, least = rig.moved, wrote
				}
				for _, slot := range holders {
					u33SetApplied(rig.newOwner.pairs, slot, testDB, wrote)
				}
				first := rig.open(t)
				if first.AppliedPos != least {
					t.Fatalf("the new owner's first HANDOFF_READY carried %s, want %s, the least over the pairs it opened: the fixture is wrong", first.AppliedPos, least)
				}
				rig.deliver(t, first)
				carried = first.AppliedPos
				if rig.sending() == tc.everyPair {
					t.Fatalf("after the first HANDOFF_READY at %s the old owner holds the pair: %v, want %v", first.AppliedPos, rig.sending(), !tc.everyPair)
				}
				if !tc.everyPair {
					if tc.newOwnerWrote {
						u33SetApplied(rig.newOwner.pairs, rig.slot, testDB, cluster.Position{Epoch: newEpoch, Seq: 1})
					}
					carried = rig.askAgain(t)
				}
				if rig.sending() {
					t.Fatalf("the old owner still holds the pair after a HANDOFF_READY at %s, want the hold ended: the new owner is open, and parked callers go to it", carried)
				}
			}
			answer, err := rig.fx.w.Write(context.Background(), rig.fx.request(rig.slot, "d1"))
			if err != nil {
				t.Fatalf("Write: %v, want an answer with an outcome and no refusal", err)
			}
			if !ran {
				t.Fatal("the write never waited for its copy, so nothing was tested")
			}
			if answer.Pos != wrote {
				t.Fatalf("the write took position %s, want %s", answer.Pos, wrote)
			}
			if want := (cluster.Position{Epoch: newEpoch, Seq: 1}); tc.newOwnerWrote && carried != want {
				t.Fatalf("the HANDOFF_READY sent again carried %s, want %s", carried, want)
			}
			if !tc.newOwnerWrote && carried != wrote {
				t.Fatalf("the HANDOFF_READY that ended the hold carried %s, want %s", carried, wrote)
			}
			if answer.Outcome != tc.want {
				t.Fatalf("the old owner answered %q for the write at %s after a HANDOFF_READY at %s, want %q", answer.Outcome, wrote, carried, tc.want)
			}
			reply, err := ringWriteReply(answer, nil)
			if err != nil {
				t.Fatalf("ringWriteReply: %v", err)
			}
			if reply.WriteOutcome != tc.want.String() || reply.Position == nil || *reply.Position != wrote {
				t.Fatalf("the client's reply carries write_outcome %q at %v, want %q at %s", reply.WriteOutcome, reply.Position, tc.want, wrote)
			}
		})
	}
}

// TestTheOldOwnersUnvouchedTailIsResetWhenItMeetsTheNewOwnersLog (BUG-1057, what becomes of the old
// owner's own copy): the old owner holds e:1, the new owner opened at 0:0 and ordered e+1:1, whose
// opener therefore says the epoch before it ended at 0:0. Whichever way the old owner meets that
// log, as a copy that catches up or as a copy the new owner pushes to, the opener's boundary is
// below what it holds: a tail nobody owns. The pair is handed to the Seeder to reset and seed, and
// the stream itself neither merges nor discards the tail. So the write the old owner answered
// unknown does not survive on it either.
func TestTheOldOwnersUnvouchedTailIsResetWhenItMeetsTheNewOwnersLog(t *testing.T) {
	const newEpoch = u32Epoch + 1
	held, opener := u32Pos(u32Epoch, 1), u32Pos(newEpoch, 1)
	oldOwner := func(t *testing.T) *u32Node {
		node := newU32Node(t, "copy", nil)
		node.write(u32Frame(t, u32Epoch, held, cluster.Position{}))
		node.committed.Store(newEpoch)
		return node
	}
	check := func(t *testing.T, node *u32Node) {
		t.Helper()
		if node.seeds.count() != 1 || node.seeds.causes[0] != ReseedDivergent {
			t.Fatalf("the Seeder was called %d times with causes %v, want once with ReseedDivergent", node.seeds.count(), node.seeds.causes)
		}
		if node.rep.IsCurrent(u32Slot, u32DB) {
			t.Fatal("the old owner's copy is marked current while it holds a tail nobody owns")
		}
		if node.applied() != held || node.hasDocument(opener) {
			t.Fatalf("the stream merged or discarded the tail itself: applied %s, want %s and no record of %s", node.applied(), held, opener)
		}
	}
	t.Run("it catches up from the new owner", func(t *testing.T) {
		newOwner := newU32Node(t, "source", nil)
		newOwner.committed.Store(newEpoch)
		newOwner.ownAppend(u32Slot, opener, cluster.Position{})
		node := oldOwner(t)
		node.catchUpFrom(newOwner, newOwner)
		if err := node.rep.CatchUp(context.Background(), u32Slot, u32DB, held, 1); !errors.Is(err, ErrResetAndSeed) {
			t.Fatalf("the old owner's catch-up from the new owner returned %v, want ErrResetAndSeed", err)
		}
		check(t, node)
	})
	t.Run("the new owner pushes its opener", func(t *testing.T) {
		node := oldOwner(t)
		if reply := node.write(u32Frame(t, newEpoch, opener, cluster.Position{})); reply.Ack.Outcome != AckRefused {
			t.Fatalf("the old owner acknowledged the new owner's opener with %+v, want a refusal", reply.Ack)
		}
		check(t, node)
	})
}
