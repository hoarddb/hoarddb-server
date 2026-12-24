package wire

import (
	"context"
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// bug1292Replayed is the old owner A of the move A to B of u33Sending, restarted into epoch 1 and
// fed the move to epoch 2 again: it holds every moved pair sending and repeats HANDOFF_REQ at every
// Tick (BUG-1048's old owner).
func bug1292Replayed(t *testing.T, applied cluster.Position) (*u33Node, []uint16) {
	t.Helper()
	first, second := u33State(1, 2, u33Active("A")), u33State(2, 2, u33Active("A", "B"))
	slots := u33Moved(t, first, second, 2, "A", "B")
	oldOwner := newU33Node("A")
	for _, slot := range slots {
		u33SetApplied(oldOwner.pairs, slot, u33DB, applied)
	}
	oldOwner.h.OnEpoch(first)
	oldOwner.h.OnEpoch(second)
	return oldOwner, slots
}

// bug1292Exchange runs one Tick of the old owner and hands the new owner every HANDOFF_REQ it sent
// since the last exchange, then hands the old owner every READY the new owner answered with.
func bug1292Exchange(t *testing.T, oldOwner, newOwner *u33Node) {
	t.Helper()
	oldOwner.link.mu.Lock()
	sent := len(oldOwner.link.reqs)
	oldOwner.link.mu.Unlock()
	if err := oldOwner.h.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	oldOwner.link.mu.Lock()
	requests := append([]u33Req(nil), oldOwner.link.reqs[sent:]...)
	oldOwner.link.mu.Unlock()
	newOwner.link.mu.Lock()
	answered := len(newOwner.link.readies)
	newOwner.link.mu.Unlock()
	for _, request := range requests {
		if err := newOwner.h.OnHandoffReq(oldOwner.id, u33Env(kindHandoffReq, 2, u33DB), request.msg); err != nil {
			t.Fatal(err)
		}
	}
	newOwner.link.mu.Lock()
	answers := append([]u33Rdy(nil), newOwner.link.readies[answered:]...)
	newOwner.link.mu.Unlock()
	for _, answer := range answers {
		if answer.peer != oldOwner.id {
			continue
		}
		if err := oldOwner.h.OnHandoffReady(newOwner.id, u33Env(kindHandoffReady, 2, u33DB), answer.msg); err != nil {
			t.Fatal(err)
		}
	}
}

// TestANewOwnerWhoseRestartHoldEndedAnswersTheOldOwnersRepeatedRequest (BUG-1292): the old owner A
// restarted and replayed the move to epoch 2, so it holds the pair sending and repeats HANDOFF_REQ.
// The new owner B booted at epoch 2, and a client touched the pair on B before A's request reached
// it (A's first requests were lost on a connection its restart had closed), so B holds an entry for
// the pair: its restart hold, which has no peer. B kept that entry after the hold ended, the machine
// answered A's request "send READY again", and the READY went to the hold's peer, which is nobody.
// A held the pair sending until the next epoch, and A's copy of the pair never caught up: in an
// upgrade test the third node stayed 2 pairs behind for over ten minutes. B owes A the answer a node with no
// entry gives (BUG-1048): READY at the position it holds.
func TestANewOwnerWhoseRestartHoldEndedAnswersTheOldOwnersRepeatedRequest(t *testing.T) {
	applied := cluster.Position{Epoch: 1, Seq: 9}
	oldOwner, slots := bug1292Replayed(t, applied)
	newOwner, _ := bug1048BootedOwner(t, applied)
	newOwner.link.replies["A"] = PositionReply{State: PositionStateReady, AppliedPos: applied}
	touched, untouched := slots[0], slots[1]

	// The first use of the pair on B opens its restart hold before any request of A arrives.
	if held, decided := newOwner.h.RestartHold(touched, u33DB, 2, 2); !held || !decided {
		t.Fatalf("RestartHold = held %v decided %v on the booted owner, want the restart barrier opened", held, decided)
	}
	// While B proves the pair, A's request waits: B answers nothing it has not proved.
	bug1292Exchange(t, oldOwner, newOwner)
	if flags := u33Flags(oldOwner.pairs, touched); flags&flagSending == 0 {
		t.Fatalf("flags %05b on the old owner while the new owner's restart hold is open, want the sending hold kept", flags)
	}
	if flags := u33Flags(oldOwner.pairs, untouched); flags&flagSending != 0 {
		t.Fatalf("flags %05b on the old owner for a pair the new owner holds no entry for, want the sending hold ended (BUG-1048)", flags)
	}

	// B's restart hold ends: the stop bound passed, its copy answered and it caught up.
	newOwner.clock.set(u33Bound)
	if err := newOwner.h.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if flags := u33Flags(newOwner.pairs, touched); flags&flagAwaiting != 0 || flags&flagStopProved == 0 {
		t.Fatalf("flags %05b on the new owner after the bound, want its restart hold ended", flags)
	}

	// A still asks. B must answer now, or A holds the pair for as long as the epoch lasts.
	bug1292Exchange(t, oldOwner, newOwner)
	if flags := u33Flags(oldOwner.pairs, touched); flags&flagSending != 0 {
		t.Fatalf("flags %05b on the old owner after the new owner's restart hold ended and it asked again, want the sending hold ended: the new owner swallowed the HANDOFF_REQ", flags)
	}
	// The answer is the one a node with no entry gives: the position B holds, not marked opened.
	newOwner.link.mu.Lock()
	last := newOwner.link.readies[len(newOwner.link.readies)-1]
	newOwner.link.mu.Unlock()
	if last.peer != "A" || last.msg.ToEpoch != 2 || last.msg.Opened {
		t.Fatalf("READY to %s for epoch %d opened %v, want to A for epoch 2 and not marked opened", last.peer, last.msg.ToEpoch, last.msg.Opened)
	}
	// B's entry stays: a second touch of the pair must not open the restart hold again.
	if held, decided := newOwner.h.RestartHold(touched, u33DB, 2, 2); held || !decided {
		t.Fatalf("RestartHold = held %v decided %v after the answer, want the proved pair left open", held, decided)
	}
}

// TestANewOwnersAnswerAfterItsRestartHoldKeepsTheOldOwnersTail is the data-safety side (BUG-1292):
// the answer vouches for the position B holds and nothing more, so when that is below what the old
// owner appended, the old owner's sending hold stays and its tail is not given up.
func TestANewOwnersAnswerAfterItsRestartHoldKeepsTheOldOwnersTail(t *testing.T) {
	held := cluster.Position{Epoch: 1, Seq: 4}
	oldOwner, slots := bug1292Replayed(t, cluster.Position{Epoch: 1, Seq: 9})
	newOwner, _ := bug1048BootedOwner(t, held)
	newOwner.link.replies["A"] = PositionReply{State: PositionStateReady, AppliedPos: held}
	touched := slots[0]
	if opened, decided := newOwner.h.RestartHold(touched, u33DB, 2, 2); !opened || !decided {
		t.Fatalf("RestartHold = held %v decided %v on the booted owner, want the restart barrier opened", opened, decided)
	}
	newOwner.clock.set(u33Bound)
	if err := newOwner.h.Tick(context.Background()); err != nil {
		t.Fatal(err)
	}
	if flags := u33Flags(newOwner.pairs, touched); flags&flagAwaiting != 0 {
		t.Fatalf("flags %05b on the new owner after the bound, want its restart hold ended", flags)
	}
	bug1292Exchange(t, oldOwner, newOwner)
	named := false
	newOwner.link.mu.Lock()
	for _, answer := range newOwner.link.readies {
		named = named || (answer.peer == "A" && slices.Contains(SlotsOfBitmap(answer.msg.Bitmap), touched))
	}
	newOwner.link.mu.Unlock()
	if !named {
		t.Fatal("the new owner answered no READY that names the pair whose restart hold ended")
	}
	if flags := u33Flags(oldOwner.pairs, touched); flags&flagSending == 0 {
		t.Fatalf("flags %05b on the old owner after a READY below its tail, want the sending hold kept", flags)
	}
}
