package wire

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// BUG-0996: which proof a restarted node needs for a pair depends on how it came to own it. A
// pair it owns in the state it booted into has no predecessor it can name, so only the stop bound
// counted from boot proves a former owner stopped (BUG-0743, handoff_restart_test.go). A pair a
// committed move gives it after boot, a move it applied itself, has the predecessor of that move:
// the predecessor's HANDOFF_STOPPED is the proof, as on a node that never restarted, and the boot
// bound is not waited for. A member committed down that returns active is this second case.

// bug0996CommitAt is when the move commits on the restarted node's boot clock: inside the stop
// bound, so a serve before the bound is told apart from one after it.
const bug0996CommitAt = 500 * time.Millisecond

// bug0996Node is node B restarted into epoch 1, where it is committed down, and then fed epoch 2,
// which makes it active again and moves a slot from the member that held it meanwhile back to B.
// It returns that slot, the interim owner and the third member; both report applied.
func bug0996Node(t *testing.T, applied cluster.Position) (node *u33Node, slot uint16, interim, other string) {
	t.Helper()
	away := u33State(1, 3, []cluster.Member{u33Member("A", cluster.MemberActive), u33Member("B", cluster.MemberDown), u33Member("C", cluster.MemberActive)})
	back := u33State(2, 3, u33Active("A", "B", "C"))
	slot = u33Moved(t, away, back, 3, "A", "B")[0]
	interim, other = "A", "C"
	node = &u33Node{id: "B", pairs: &cluster.PairSet{}, link: newU33Link(), catch: &u33Catch{}, drain: &u33Drain{}, clock: &u33Clock{}}
	node.h = NewHandoff(HandoffConfig{
		Self: "B", Pairs: node.pairs, Link: node.link, CatchUp: node.catch, Drain: node.drain, Clock: node.clock, Retry: u33Retry, Restarted: true,
	})
	for _, peer := range []string{interim, other} {
		node.link.replies[peer] = PositionReply{State: PositionStateReady, AppliedPos: applied}
	}
	u33SetApplied(node.pairs, slot, u33DB, applied)
	node.h.OnEpoch(away)
	if held, decided := node.h.RestartHold(slot, u33DB, 3, 1); held || !decided {
		t.Fatalf("RestartHold while B is committed down = held %v decided %v, want not held and decided: the pair is not B's", held, decided)
	}
	node.clock.set(bug0996CommitAt)
	node.h.OnEpoch(back)
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting == 0 || flags&flagStopProved != 0 {
		t.Fatalf("flags %05b after the move back, want awaiting and not stop-proved", flags)
	}
	return node, slot, interim, other
}

// TestARestartedNodeGivenAPairByAMoveServesOnItsPredecessorsStop: before the predecessor's
// HANDOFF_STOPPED the pair is held, a STOPPED from another member proves nothing, and with the
// predecessor's STOPPED and the catch-up the pair serves inside the boot bound.
// [GUARD: no serve without the named stop; the named stop is enough]
func TestARestartedNodeGivenAPairByAMoveServesOnItsPredecessorsStop(t *testing.T) {
	applied := cluster.Position{Epoch: 1, Seq: 7}
	node, slot, interim, other := bug0996Node(t, applied)
	inside := bug0996CommitAt + 500*time.Millisecond
	node.clock.set(inside)
	u33Stopped(t, node, other, 2, slot)
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting == 0 || flags&flagStopProved != 0 || node.catch.callCount() != 0 {
		t.Fatalf("flags %05b and %d catch-ups %s after boot with no STOPPED from the predecessor %s, want the hold kept: nothing has proved %s stopped",
			flags, node.catch.callCount(), inside, interim, interim)
	}
	u33Stopped(t, node, interim, 2, slot)
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	flags := u33Flags(node.pairs, slot)
	if flags&flagAwaiting != 0 || flags&flagStopProved == 0 || flags&flagReplayed == 0 {
		t.Fatalf("flags %05b %s after boot with the predecessor's STOPPED and the copies' positions, want the hold ended: the move names its predecessor, so the boot bound (%s) is not what proves the stop",
			flags, inside, u33Bound)
	}
	if target, known := node.h.CachedTarget(slot, u33DB); !known || target != applied {
		t.Fatalf("target %+v known %v, want the old copies' position %+v: the pair served without catching up", target, known, applied)
	}
}

// TestARestartedNodeGivenAPairByAMoveWaitsTheBoundFromTheCommitWhenItsPredecessorIsSilent: with
// no STOPPED the stop is proved by the bound counted from the move's commit, which is later than
// the bound counted from boot. [GUARD: a bound from boot ending a hold the move opened]
func TestARestartedNodeGivenAPairByAMoveWaitsTheBoundFromTheCommitWhenItsPredecessorIsSilent(t *testing.T) {
	node, slot, _, _ := bug0996Node(t, cluster.Position{Epoch: 1, Seq: 7})
	node.clock.set(u33Bound)
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting == 0 || flags&flagStopProved != 0 {
		t.Fatalf("flags %05b at the bound from boot, want the hold kept: the predecessor's last grant is bounded from the commit, %s later", flags, bug0996CommitAt)
	}
	node.clock.set(bug0996CommitAt + u33Bound)
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting != 0 || flags&flagStopProved == 0 {
		t.Fatalf("flags %05b at the bound from the commit, want the hold ended with the stop proved", flags)
	}
}

// TestARestartedNodeFirstFedTheEpochThatMakesItOwnerHoldsByTheBootBound: the other side of the
// rule. A node whose Handoff is first fed the state in which it already owns the pair never
// applied the move, so it can name no predecessor: the first touch opens the restart hold, a
// STOPPED from the member that owned the pair before proves nothing, and the hold ends at the
// bound counted from boot. [GUARD: a named proof accepted for a move the node was not fed]
func TestARestartedNodeFirstFedTheEpochThatMakesItOwnerHoldsByTheBootBound(t *testing.T) {
	applied := cluster.Position{Epoch: 1, Seq: 7}
	away := u33State(1, 3, []cluster.Member{u33Member("A", cluster.MemberActive), u33Member("B", cluster.MemberDown), u33Member("C", cluster.MemberActive)})
	back := u33State(2, 3, u33Active("A", "B", "C"))
	slot := u33Moved(t, away, back, 3, "A", "B")[0]
	node := &u33Node{id: "B", pairs: &cluster.PairSet{}, link: newU33Link(), catch: &u33Catch{}, drain: &u33Drain{}, clock: &u33Clock{}}
	node.h = NewHandoff(HandoffConfig{
		Self: "B", Pairs: node.pairs, Link: node.link, CatchUp: node.catch, Drain: node.drain, Clock: node.clock, Retry: u33Retry, Restarted: true,
	})
	for _, peer := range []string{"A", "C"} {
		node.link.replies[peer] = PositionReply{State: PositionStateReady, AppliedPos: applied}
	}
	u33SetApplied(node.pairs, slot, u33DB, applied)
	node.h.OnEpoch(back)
	if held, decided := node.h.RestartHold(slot, u33DB, 3, 2); !held || !decided {
		t.Fatalf("RestartHold at the first state fed = held %v decided %v, want held: B owns the pair in the state it booted into", held, decided)
	}
	node.clock.set(time.Second)
	u33Stopped(t, node, "A", 2, slot)
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting == 0 || flags&flagStopProved != 0 || node.catch.callCount() != 0 {
		t.Fatalf("flags %05b and %d catch-ups 1 s after boot with a STOPPED from A, want the hold kept: B never applied a move from A", flags, node.catch.callCount())
	}
	node.clock.set(u33Bound)
	if err := node.h.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if flags := u33Flags(node.pairs, slot); flags&flagAwaiting != 0 || flags&flagStopProved == 0 {
		t.Fatalf("flags %05b at the bound from boot, want the hold ended with the stop proved", flags)
	}
}
