package wire

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// BUG-1008: the queue's gate names the pair's owner, and it counted any peer's error frame in the
// run's error chain as the owner's answer.

// frameLink answers a position query with an error frame for the peers in frames and defers to
// the u33 link for every other.
type frameLink struct {
	*u33Link
	frames map[string]error
}

func (l frameLink) QueryPosition(ctx context.Context, peer string, query PositionQuery) (PositionReply, error) {
	if frame, ok := l.frames[peer]; ok {
		return PositionReply{}, frame
	}
	return l.u33Link.QueryPosition(ctx, peer, query)
}

// TestASilentOwnerIsGatedWhenAnotherCopyAnswersWithAnErrorFrame is BUG-1008 effect (c): the owner B
// does not answer the position query and the copy C answers with an error frame. Choosing a source
// fails with both errors joined; the frame is C's, so it proves C is alive and says nothing of B,
// and B's other pairs must wait behind a probe.
// [BREAK: count peerAnswered(err) over the whole source-choice error again]
func TestASilentOwnerIsGatedWhenAnotherCopyAnswersWithAnErrorFrame(t *testing.T) {
	state := u33State(6, 3, u33Active("B", "C", "J"))
	slot := bug0926RankedSlot(t, state, "B", "J", "C")
	node, link := bug0834CatchUpNode(state)
	link.silent["B"], link.replies["B"] = true, PositionReply{State: PositionStateReady, AppliedPos: cluster.Position{Epoch: 6, Seq: 3}}
	frames := frameLink{u33Link: link, frames: map[string]error{
		"C": &transport.WireError{Code: transport.ErrInternal, Message: "pair is replaying its log"},
	}}
	_, chooseErr := node.catchUpSourceVia(frames, slot, u33DB)
	if chooseErr == nil || errors.Is(chooseErr, ErrNoCatchUpSource) {
		t.Fatalf("precondition: choosing a source with B silent gave %v, want a did-not-answer error", chooseErr)
	}

	rig := newGateRig(t)
	rig.owner = func(pairKey) string { return "B" }
	rig.run = func(context.Context, pairKey) error {
		return fmt.Errorf("choosing a catch-up source for slot %d of database %d: %w", slot, u33DB, chooseErr)
	}
	rig.start()
	rig.queue.Offer(pairKey{1, 3})
	rig.queue.Step()
	rig.awaitStats("the run to fail", func(s CatchUpQueueStats) bool { return s.Failed == 1 && s.Running == 0 })
	if got := rig.queue.Stats().Failing; got != 1 {
		t.Fatalf("after a run whose owner did not answer the position query (another copy sent an error frame) %d owners are behind a probe, want 1", got)
	}
}

// TestASilentSourceCopyGatesItselfNotTheOwner is BUG-1008 effect (b): a run that read from the copy
// S, because S holds more than the owner O, and got nothing from it puts S behind the probe. O's
// other pairs are not about S and keep their lane; the pairs S owns wait.
// [BREAK: gate job.owner instead of the run's source]
func TestASilentSourceCopyGatesItselfNotTheOwner(t *testing.T) {
	rig := newGateRig(t)
	rig.owner = func(key pairKey) string {
		if key.slot >= 100 {
			return "S"
		}
		return "O"
	}
	rig.source = func(pairKey) string { return "S" }
	rig.run = func(context.Context, pairKey) error {
		return errors.New("asking S for a catch-up of slot 1: calling S on the data channel: i/o timeout")
	}
	rig.start()
	rig.queue.Offer(pairKey{1, 3})
	rig.queue.Step()
	rig.awaitStats("the silent run to fail", func(s CatchUpQueueStats) bool { return s.Failed == 1 && s.Running == 0 })
	if got := rig.queue.Stats().Failing; got != 1 {
		t.Fatalf("%d members are behind a probe after one run, want 1 (S)", got)
	}
	rig.queue.Offer(pairKey{2, 3})
	rig.queue.Offer(pairKey{101, 3})
	if handed := rig.queue.Step(); handed != 1 {
		t.Fatalf("the step handed %d pairs, want 1: the owner O's pair runs, the pair S owns waits behind S's probe", handed)
	}
	rig.awaitStats("O's pair to run", func(s CatchUpQueueStats) bool { return s.Started >= 2 })
	if got := rig.runsOf(pairKey{101, 3}); got != 0 {
		t.Fatalf("the pair S owns ran %d times while S was behind its probe, want 0", got)
	}
}
