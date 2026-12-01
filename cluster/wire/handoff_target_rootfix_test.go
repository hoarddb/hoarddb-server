package wire

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/transport"
)

// The tests below are the handoff target root fix (the handoff target root-fix build doc):
// BUG-0934, where the only old copy of a pair answers retired and the target was never computed,
// and the open case of BUG-0926, where a returning owner's hold that a further epoch turns into a
// sending hold forgot the copy it was waiting for.

// rootFixRing is a ring of self, b and c at RF 2 whose slot ranks self then c, through four
// epochs from base: all active, self committed down (c orders the pair alone), all active again
// (self is back and waits for c), and j added active, which takes the pair and ranks self second.
type rootFixRing struct {
	b, c, j string
	states  [4]cluster.ClusterState
}

func newRootFixRing(t *testing.T, self string, slot uint16, base int64, db uint64) rootFixRing {
	t.Helper()
	ring, found := findRootFixRing(self, slot, base, db)
	if !found {
		t.Fatalf("no names rank %s first, then a C, at RF 2, and a J ahead of %s, for slot %d", self, self, slot)
	}
	return ring
}

// findRootFixRing searches member names for newRootFixRing's ring at slot.
func findRootFixRing(self string, slot uint16, base int64, db uint64) (rootFixRing, bool) {
	state := func(epoch int64, selfState cluster.MemberState, ids ...string) cluster.ClusterState {
		members := []cluster.Member{u33Member(self, selfState)}
		for _, id := range ids {
			members = append(members, u33Member(id, cluster.MemberActive))
		}
		return u33State(epoch, 2, members, int64(db))
	}
	for i := range 20 {
		b := fmt.Sprintf("B%d", i)
		if cluster.BuildTable(state(base, cluster.MemberActive, b)).Copies(slot, 2)[0].ID != self {
			continue
		}
		for k := range 40 {
			c := fmt.Sprintf("C%d", k)
			copies := cluster.BuildTable(state(base, cluster.MemberActive, b, c)).Copies(slot, 2)
			if copies[0].ID != self || copies[1].ID != c {
				continue
			}
			for m := range 40 {
				j := fmt.Sprintf("J%d", m)
				after := cluster.BuildTable(state(base+3, cluster.MemberActive, b, c, j)).Copies(slot, 2)
				if after[0].ID != j || after[1].ID != self {
					continue
				}
				return rootFixRing{b: b, c: c, j: j, states: [4]cluster.ClusterState{
					state(base, cluster.MemberActive, b, c),
					state(base+1, cluster.MemberDown, b, c),
					state(base+2, cluster.MemberActive, b, c),
					state(base+3, cluster.MemberActive, b, c, j),
				}}, true
			}
		}
	}
	return rootFixRing{}, false
}

// rootFixSlotForA is the first slot with a ring for node A at epochs 3 to 6.
func rootFixSlotForA(t *testing.T) (uint16, rootFixRing) {
	t.Helper()
	for slot := range uint16(barrierSlots) {
		if ring, found := findRootFixRing("A", slot, 3, u33DB); found {
			return slot, ring
		}
	}
	t.Fatal("no slot has a ring for A")
	return 0, rootFixRing{}
}

// rootFixStandIn is BUG-0934 at the Handoff: RF 1 over S and X with N joining (unranked, so S
// stands in for N's slots), then N activated, which moves the slot from S back to N. S is the only
// old copy and the predecessor, and its record is out of the copy set: it answers retired at
// standInPos, which holds every write it acknowledged while N was joining.
func rootFixStandIn(t *testing.T) (*u33Node, uint16, cluster.Position) {
	t.Helper()
	joining := u33State(1, 1, []cluster.Member{u33Member("S", cluster.MemberActive), u33Member("X", cluster.MemberActive), u33Member("N", cluster.MemberJoining)})
	active := u33State(2, 1, u33Active("S", "X", "N"))
	slot := u33Moved(t, joining, active, 1, "S", "N")[0]
	node := newU33Node("N")
	node.h.OnEpoch(joining)
	node.h.OnEpoch(active)
	u33Stopped(t, node, "S", 2, slot)
	standInPos := cluster.Position{Epoch: 1, Seq: 9}
	node.link.replies["S"] = PositionReply{State: PositionStateRetired, AppliedPos: standInPos}
	node.link.replies["X"] = PositionReply{State: PositionStateReady}
	return node, slot, standInPos
}

// TestARetiredStandInAtRF1SuppliesTheTarget is BUG-0934: the stand-in's retired answer is the only
// one there can be, and it holds every write the stand-in acknowledged. The old rule counted no
// answer, was not degraded (one copy against a need of one), and refused a target forever.
func TestARetiredStandInAtRF1SuppliesTheTarget(t *testing.T) {
	node, slot, standInPos := rootFixStandIn(t)
	target, err := node.h.Target(context.Background(), slot, u33DB, 1)
	if err != nil {
		t.Fatalf("the stand-in S, the only old copy at RF 1, answered retired at %s and no target was taken: %v", standInPos, err)
	}
	if target != standInPos {
		t.Fatalf("target %s, want the stand-in's %s", target, standInPos)
	}
	if node.h.Degraded(slot, u33DB) {
		t.Fatal("the target was marked degraded although the only old copy answered and none is down")
	}
}

// TestARetiredStandInAtRF1OpensThePair is the same through Tick: once N's applied position reaches
// the stand-in's, READY goes out and N's slot serves again.
func TestARetiredStandInAtRF1OpensThePair(t *testing.T) {
	node, slot, standInPos := rootFixStandIn(t)
	u33SetApplied(node.pairs, slot, u33DB, standInPos)
	for range barrierSlots/handoffAdvancePerTick + 1 {
		_ = node.h.Tick(context.Background())
	}
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting != 0 {
		t.Fatalf("N's slot is still held (flags %05b) after it reached the stand-in's position %s", flags, standInPos)
	}
}

// TestARetiredStandInAtRF1IsNotTakenBelowItsPosition guards the fix: the stand-in's position is the
// target, so a new owner behind it does not open.
func TestARetiredStandInAtRF1IsNotTakenBelowItsPosition(t *testing.T) {
	node, slot, _ := rootFixStandIn(t)
	u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 1, Seq: 3})
	for range barrierSlots/handoffAdvancePerTick + 1 {
		_ = node.h.Tick(context.Background())
	}
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting == 0 {
		t.Fatalf("N opened (flags %05b) at 1:3, behind the stand-in's 1:9", flags)
	}
}

// TestADroppedPredecessorAtRF3OpensWhenTheOtherCopiesAnswered: RF 3 over P, B, C. Three members
// J, K, L are added and outrank P, so P leaves the pair's copy set and answers retired; C is
// committed down in the same commit. B answers ready. The old rule needed two ready answers from P
// and B, counted only B's, and was not degraded (two live copies against a need of two): it held
// for good. Every live old copy has answered, so the pair opens on the highest position, marked
// degraded for C.
func TestADroppedPredecessorAtRF3OpensWhenTheOtherCopiesAnswered(t *testing.T) {
	first := u33State(1, 3, u33Active("P", "B", "C"))
	second := u33State(2, 3, []cluster.Member{u33Member("P", cluster.MemberActive), u33Member("B", cluster.MemberActive),
		u33Member("C", cluster.MemberDown), u33Member("J", cluster.MemberActive), u33Member("K", cluster.MemberActive), u33Member("L", cluster.MemberActive)})
	before, after := cluster.BuildTable(first), cluster.BuildTable(second)
	var slot uint16
	var owner string
	found := false
	for candidate := range uint16(barrierSlots) {
		was, now := before.Copies(candidate, 3), after.Copies(candidate, 3)
		dropped := now[0].ID != "P" && now[1].ID != "P" && now[2].ID != "P"
		if was[0].ID == "P" && dropped && now[0].State == cluster.MemberActive {
			slot, owner, found = candidate, now[0].ID, true
			break
		}
	}
	if !found {
		t.Fatal("no slot drops its owner P from its copy set")
	}
	node := newU33Node(owner)
	node.h.OnEpoch(first)
	node.h.OnEpoch(second)
	u33Stopped(t, node, "P", 2, slot)
	node.link.replies["P"] = PositionReply{State: PositionStateRetired, AppliedPos: cluster.Position{Epoch: 1, Seq: 7}}
	node.link.replies["B"] = PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 1, Seq: 6}}
	target, err := node.h.Target(context.Background(), slot, u33DB, 1)
	if err != nil {
		t.Fatalf("P (the predecessor, retired) and B answered, C is committed down, and the pair still holds: %v", err)
	}
	if target != (cluster.Position{Epoch: 1, Seq: 7}) {
		t.Fatalf("target %s, want P's 1:7", target)
	}
	if !node.h.Degraded(slot, u33DB) {
		t.Fatal("the pair opened without C, committed down, and is not marked degraded")
	}
}

// TestAnOrdinaryHandoffAtRF3StillOpensOnTheQuorum guards the fix against holding an ordinary
// handoff for every copy: the predecessor B answers ready and C answers, so A's silence does not
// hold the new owner D.
func TestAnOrdinaryHandoffAtRF3StillOpensOnTheQuorum(t *testing.T) {
	first := u33State(1, 3, u33Active("A", "B", "C"))
	second := u33State(2, 3, u33Active("A", "B", "C", "D"))
	slot := u33Moved(t, first, second, 3, "B", "D")[0]
	node := newU33Node("D")
	node.h.OnEpoch(first)
	node.h.OnEpoch(second)
	u33Stopped(t, node, "B", 2, slot)
	ready := PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 1, Seq: 3}}
	node.link.replies["B"], node.link.replies["C"] = ready, ready
	node.link.silent["A"] = true
	if _, err := node.h.Target(context.Background(), slot, u33DB, 1); err != nil {
		t.Fatalf("the predecessor B and C answered ready and the ordinary handoff holds: %v", err)
	}
}

// rootFixReturned is node self of ring, fed the first three epochs: back at the third, and holding
// for c, which ordered the pair alone at the second and is silent.
func rootFixReturned(t *testing.T, node *u33Node, ring rootFixRing, slot uint16, db uint64) {
	t.Helper()
	u33SetApplied(node.pairs, slot, db, cluster.Position{Epoch: uint64(ring.states[0].Epoch), Seq: 5})
	for _, state := range ring.states[:3] {
		node.h.OnEpoch(state)
	}
	node.link.silent[ring.c] = true
	node.link.replies[ring.b] = PositionReply{State: PositionStateReady}
}

// TestAnOwedHoldTurnedSendingIsEvidenceOnly is the open case of BUG-0926 at the old owner: A is back
// and waits for C, then j takes the pair before A's hold ended. A's hold is now a sending hold and
// A still lacks C's degraded write, so its record must not answer as a ready copy until j's READY.
func TestAnOwedHoldTurnedSendingIsEvidenceOnly(t *testing.T) {
	node := newU33Node("A")
	slot, ring := rootFixSlotForA(t)
	rootFixReturned(t, node, ring, slot, u33DB)
	if node.h.EvidenceOnly(slot, u33DB) {
		t.Fatal("precondition: an awaiting hold reported as an owed sending hold")
	}
	node.h.OnEpoch(ring.states[3])
	if flags := u33Flags(node.pairs, slot); flags&flagSending == 0 {
		t.Fatalf("precondition: epoch 6 left A's pair in flags %05b, want sending to %s", flags, ring.j)
	}
	if !node.h.EvidenceOnly(slot, u33DB) {
		t.Fatalf("A's hold, still owing C's answer, became a sending hold to %s and A's record answers as a ready copy", ring.j)
	}
	u33Ready(t, node, ring.j, 6, cluster.Position{Epoch: 4, Seq: 2}, slot)
	if node.h.EvidenceOnly(slot, u33DB) {
		t.Fatalf("after %s's READY the pair is still evidence only", ring.j)
	}
}

// TestAnOwedDebtComesBackWithThePair: A is back and waits for C, j takes the pair (A sends), then j
// is committed down and the pair returns to A. A's new barrier moves the pair from the epoch j
// owned it, where A is a copy and j is down, so A's own record met the RF 2 quorum of one and C,
// live and holding the degraded write, was never asked.
func TestAnOwedDebtComesBackWithThePair(t *testing.T) {
	node := newU33Node("A")
	slot, ring := rootFixSlotForA(t)
	rootFixReturned(t, node, ring, slot, u33DB)
	node.h.OnEpoch(ring.states[3])
	back := ring.states[3]
	back.Epoch, back.StateSeq = 7, 7
	back.Members = []cluster.Member{u33Member("A", cluster.MemberActive), u33Member(ring.b, cluster.MemberActive), u33Member(ring.c, cluster.MemberActive), u33Member(ring.j, cluster.MemberDown)}
	node.h.OnEpoch(back)
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting == 0 {
		t.Fatalf("precondition: the pair did not come back to A (flags %05b)", flags)
	}
	if target, err := node.h.Target(context.Background(), slot, u33DB, 6); err == nil {
		t.Fatalf("the pair came back to A, which still owes C's answer, and A took target %s with C live and silent", target)
	}
	node.link.silent[ring.c] = false
	node.link.replies[ring.c] = PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 4, Seq: 2}}
	target, err := node.h.Target(context.Background(), slot, u33DB, 6)
	if err != nil {
		t.Fatalf("C answered and A still holds: %v", err)
	}
	if target != (cluster.Position{Epoch: 4, Seq: 2}) {
		t.Fatalf("target %s, want C's 4:2", target)
	}
}

// rootFixJoiner is j of ring, fed the third and fourth epochs: j takes the pair from A, whose own
// hold still owes C's answer, so A answers retired; C, which holds the degraded write, is silent.
func rootFixJoiner(t *testing.T) (*u33Node, rootFixRing, uint16) {
	t.Helper()
	slot, ring := rootFixSlotForA(t)
	node := newU33Node(ring.j)
	node.h.OnEpoch(ring.states[2])
	node.h.OnEpoch(ring.states[3])
	u33Stopped(t, node, "A", 6, slot)
	node.link.replies["A"] = PositionReply{State: PositionStateRetired, AppliedPos: cluster.Position{Epoch: 3, Seq: 5}}
	node.link.replies[ring.b] = PositionReply{State: PositionStateReady}
	node.link.silent[ring.c] = true
	return node, ring, slot
}

// TestAJoinerDoesNotTakeAnOwedPredecessorsAnswerWhileTheCopyIsSilent: A's answer is evidence only,
// so j needs every live old copy, and C, which ordered the degraded write, keeps the hold until it
// answers; then its position is the target.
func TestAJoinerDoesNotTakeAnOwedPredecessorsAnswerWhileTheCopyIsSilent(t *testing.T) {
	node, ring, slot := rootFixJoiner(t)
	if target, err := node.h.Target(context.Background(), slot, u33DB, 5); err == nil {
		t.Fatalf("%s took target %s from A's evidence while C, live and holding the degraded write, was silent", ring.j, target)
	}
	node.link.silent[ring.c] = false
	node.link.replies[ring.c] = PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 4, Seq: 2}}
	target, err := node.h.Target(context.Background(), slot, u33DB, 5)
	if err != nil {
		t.Fatalf("C answered and %s still holds: %v", ring.j, err)
	}
	if target != (cluster.Position{Epoch: 4, Seq: 2}) {
		t.Fatalf("target %s, want C's 4:2", target)
	}
}

// TestAJoinerOpensDegradedWhenTheSilentCopyIsCommittedDown is the way out: C is committed down, so
// the only live old copy is A, which answered; j must not be held for good and opens degraded.
func TestAJoinerOpensDegradedWhenTheSilentCopyIsCommittedDown(t *testing.T) {
	node, ring, slot := rootFixJoiner(t)
	down := ring.states[3]
	down.Epoch, down.StateSeq = 7, 7
	down.Members = []cluster.Member{u33Member("A", cluster.MemberActive), u33Member(ring.b, cluster.MemberActive), u33Member(ring.c, cluster.MemberDown), u33Member(ring.j, cluster.MemberActive)}
	node.h.OnEpoch(down)
	node.clock.set(5 * u33Bound)
	u33SetApplied(node.pairs, slot, u33DB, cluster.Position{Epoch: 3, Seq: 5})
	for range barrierSlots/handoffAdvancePerTick + 1 {
		_ = node.h.Tick(context.Background())
	}
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting != 0 {
		target, _ := node.h.CachedTarget(slot, u33DB)
		t.Fatalf("%s is still held (flags %05b, target %s) after C, the only silent copy, was committed down", ring.j, flags, target)
	}
	if !node.h.Degraded(slot, u33DB) {
		t.Fatal("the pair opened without C, committed down, and is not marked degraded")
	}
}

// TestAnEarlyRequestOverAFinishedBarrierForgetsItsCopies pins the Handoff.OnHandoffReq reset
// (BUG-0926 S4): a barrier that finished with READY stays in the map until the next epoch, and a
// HANDOFF_REQ ahead of a commit this node has not applied opens a new awaiting hold on that entry.
// The copies the finished barrier gathered must not survive into it, or the commit that follows
// reads the hold as one still owed from an earlier epoch and carries them.
func TestAnEarlyRequestOverAFinishedBarrierForgetsItsCopies(t *testing.T) {
	first := u33State(1, 3, u33Active("A", "B", "C"))
	second := u33State(2, 3, u33Active("A", "B", "C", "D"))
	slot := u33Moved(t, first, second, 3, "B", "D")[0]
	node := newU33Node("D")
	node.h.OnEpoch(first)
	node.h.OnEpoch(second)
	u33Stopped(t, node, "B", 2, slot)
	ready := PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 1, Seq: 3}}
	node.link.replies["A"], node.link.replies["B"], node.link.replies["C"] = ready, ready, ready
	u33SetApplied(node.pairs, slot, u33DB, ready.AppliedPos)
	if err := node.h.MaybeSendReady(context.Background(), slot, u33DB); err != nil {
		t.Fatalf("MaybeSendReady: %v", err)
	}
	node.h.mu.Lock()
	finished := node.h.pairs[pairKey{slot, u33DB}]
	gathered := finished != nil && finished.barrier.Hold == machine.HoldNone && finished.barrier.ReadySent && finished.copiesKnown
	node.h.mu.Unlock()
	if !gathered {
		t.Fatal("precondition: the barrier did not finish with READY sent and its copies kept")
	}
	req := HandoffReq{FromEpoch: 3, ToEpoch: 4, Bitmap: BitmapOfSlots([]uint16{slot})}
	if err := node.h.OnHandoffReq("A", u33Env(kindHandoffReq, 3, u33DB), req); err != nil {
		t.Fatalf("OnHandoffReq: %v", err)
	}
	node.h.mu.Lock()
	defer node.h.mu.Unlock()
	hp := node.h.pairs[pairKey{slot, u33DB}]
	if hp.barrier.Hold != machine.HoldAwaiting {
		t.Fatalf("precondition: the early request did not open an awaiting hold (hold %v)", hp.barrier.Hold)
	}
	if hp.copiesKnown || hp.everyCopy || len(hp.oldCopies) != 0 || hp.predecessor != "" {
		t.Fatalf("the hold an early request opened kept the finished barrier's copies %v (known %v, every copy %v, predecessor %q)", hp.oldCopies, hp.copiesKnown, hp.everyCopy, hp.predecessor)
	}
}

// TestTheDegradedNoteSaysMajorityOnlyWhenItIsOne (BUG-0926 S4): an RF 3 pair with one copy down
// opens on the two that answered, and the log must not claim a majority is down.
func TestTheDegradedNoteSaysMajorityOnlyWhenItIsOne(t *testing.T) {
	one := degradedNote(7, 1, shortfall{need: 2, rf: 3, answers: 1, live: 2, down: 1, fromEpoch: 4})
	if strings.Contains(one, "majority") {
		t.Fatalf("one of three copies down, and the note says: %s", one)
	}
	if !strings.Contains(one, "1 of its 3 copies") {
		t.Fatalf("the note does not say how many copies are down: %s", one)
	}
	most := degradedNote(7, 1, shortfall{need: 2, rf: 3, answers: 1, live: 1, down: 2, fromEpoch: 4})
	if !strings.Contains(most, "majority") {
		t.Fatalf("two of three copies down, and the note does not say a majority is: %s", most)
	}
}

// TestAnOwedHoldTurnedSendingAnswersRetired is the old owner's POSITION_QUERY in the open case of
// BUG-0926, on a real node: its handoff is fed a ring where it returned, waits for C, and loses the
// pair to a joiner before the hold ended. Its record lacks what C ordered, so it answers retired
// (evidence), never ready, until the joiner's READY.
func TestAnOwedHoldTurnedSendingAnswersRetired(t *testing.T) {
	node := s0OpenClusterNode(t, t.TempDir(), nil)
	dbID := bug0760Box(t, node, u30iDB)
	slot := bug0760Slot(t, u30iDB)
	ring := newRootFixRing(t, "s0", slot, 103, dbID)
	ask := func() PositionReply {
		t.Helper()
		body, err := EncodePositionQuery(PositionQuery{Slot: slot, DB: dbID})
		if err != nil {
			t.Fatal(err)
		}
		env := transport.Envelope{Version: transport.EnvelopeVersion, Kind: kindPositionQuery, Epoch: node.topology.Committed(), Slot: slot, DBID: dbID}
		reply, err := node.serveData(context.Background(), transport.Handshake{NodeID: "peer"}, transport.Message{Env: env, Body: body})
		if err != nil {
			t.Fatalf("POSITION_QUERY: %v", err)
		}
		answered, err := DecodePositionReply(reply.Body)
		if err != nil {
			t.Fatal(err)
		}
		return answered
	}
	if settled := ask(); settled.State != PositionStateReady {
		t.Fatalf("precondition: the settled pair answered state %d, want ready", settled.State)
	}
	for _, state := range ring.states {
		node.handoff.OnEpoch(state)
	}
	if flags := node.pairs.Snapshot(slot, dbID).Flags; flags&flagSending == 0 || flags&flagAwaiting != 0 {
		t.Fatalf("precondition: the pair is in flags %05b, want a sending hold", flags)
	}
	if owed := ask(); owed.State != PositionStateRetired {
		t.Fatalf("the old owner, whose hold still owed C's answer when %s took the pair, answered state %d at %s, want retired", ring.j, owed.State, owed.AppliedPos)
	}
	msg := HandoffReady{ToEpoch: uint64(ring.states[3].Epoch), Bitmap: BitmapOfSlots([]uint16{slot}), AppliedPos: node.pairs.Snapshot(slot, dbID).AppliedPos}
	if err := node.handoff.OnHandoffReady(ring.j, u33Env(kindHandoffReady, msg.ToEpoch, dbID), msg); err != nil {
		t.Fatalf("OnHandoffReady: %v", err)
	}
	if settled := ask(); settled.State != PositionStateReady {
		t.Fatalf("after %s's READY the pair answered state %d, want ready", ring.j, settled.State)
	}
}
