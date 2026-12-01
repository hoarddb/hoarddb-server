package wire

import (
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// drainNode is a source node with two seed places over a pair of 6 keys read 2 to a chunk. The
// gainer j, a joining node in no copy set, has been sent its final chunk and has not closed its
// seed: it is draining its buffer and has its closing round still to ask for. r2 holds the other
// place mid-stream.
func drainNode(t *testing.T) (*catchUpPinNode, [16]byte) {
	t.Helper()
	c := newCatchUpPinNodeWith(t, SeedOptions{IncomingMax: 2, ResumeHold: 300 * time.Second, ChunkEntries: 2, BusyRetryAfter: time.Second})
	c.rig.writes(6)
	seed := t2ID(1)
	c.rig.mustAccept(c.newCopier("j", 1))
	for chunks := 1; ; chunks++ {
		reply := c.rig.ack("j", seed, 1<<20)
		if t2Kind(reply) != transport.KindSeedChunk {
			t.Fatalf("j's ack %d got %s, want SEED_CHUNK", chunks, c.rig.describe(reply))
		}
		chunk, err := transport.DecodeSeedChunk(append([]byte(nil), payloadOf(*reply)...))
		if err != nil {
			t.Fatalf("decoding j's chunk %d: %v", chunks, err)
		}
		if chunk.Final {
			break
		}
		if chunks > 10 {
			t.Fatal("j's stream never reached its final chunk")
		}
	}
	c.rig.mustAccept(c.newCopier("r2", 2))
	return c, seed
}

// closingRound sends j's closing-round CATCHUP_REQ through the node's role check and its
// answer, as the data channel does, and reports whether the source served it as current.
func (c *catchUpPinNode) closingRound(requester string) (served bool, err error) {
	c.t.Helper()
	if !c.may(requester, t2Slot, t2DB) {
		return false, c.refusal(requester, t2Slot, t2DB)
	}
	chunk, err := c.node.answerCatchUp(c.t.Context(), CatchUpRequest{Slot: t2Slot, DB: t2DB, Node: requester, From: u32Pos(u32Epoch, 1)})
	return err == nil && current(chunk) && !chunk.Divergent, err
}

func (c *catchUpPinNode) newCopier(requester string, id byte) *transport.Message {
	c.t.Helper()
	msg := t2Message(transport.EncodeSeedRegister(transport.SeedRegister{Header: transport.Envelope{Epoch: c.rig.epoch.Load(), Slot: t2Slot, DBID: t2DB}, SeedID: t2ID(id)}))
	reply, err := c.rig.src.Serve(requester, msg)
	if err != nil {
		c.t.Fatalf("SEED_REGISTER of %s: %v", requester, err)
	}
	return reply
}

// TestBug0942APlaceWhoseFinalChunkWasSentIsNotGivenAwayWhileItsCopierDrains: after its final
// chunk a receiver makes no call until its buffer is drained (a full scan of the range and one
// batch per buffered write, up to seed_buffer_bytes), which can take longer than the grace. Its
// closing round then needs the pin: a gainer outside the copy set may ask for CATCHUP_REQ only
// as the receiver of a live pin. So silence after the final chunk is not judged by the grace:
// the place stays for the hold, the new copier is told to wait, and the closing round is served.
// [BREAK: let longestIdleLocked pick a pin whose final chunk is out]
func TestBug0942APlaceWhoseFinalChunkWasSentIsNotGivenAwayWhileItsCopierDrains(t *testing.T) {
	c, seed := drainNode(t)
	// 20 s of drain without a call from j; r2 calls now, so it is no candidate either.
	c.rig.advance(20 * time.Second)
	if reply := c.rig.ack("r2", t2ID(2), 1<<20); t2Kind(reply) != transport.KindSeedChunk {
		t.Fatalf("r2's ack got %s, want SEED_CHUNK", c.rig.describe(reply))
	}

	reply := c.newCopier("n9", 9)
	if t2Kind(reply) != transport.KindSeedBusy {
		t.Fatalf("a new copier got %s from a full source whose only silent place is draining, want SEED_BUSY", c.rig.describe(reply))
	}
	busy, err := transport.DecodeSeedBusy(payloadOf(*reply))
	if err != nil {
		t.Fatalf("decoding SEED_BUSY: %v", err)
	}
	if left := time.Duration(busy.RetryAfterMs) * time.Millisecond; left != 15*time.Second {
		t.Errorf("SEED_BUSY names a wait of %s, want 15s: r2's place may go after the grace, j's only after the 280 s left of its hold", left)
	}
	evictCounts(t, c.rig, 2)
	if served, err := c.closingRound("j"); !served {
		t.Fatalf("j's closing round after 20 s of drain was not served as current (error %v): its pin was given away or does not serve", err)
	}

	// The closing round was a call. 20 s on, r2 is the silent one past the grace and loses its
	// place; j, silent as long, keeps its own.
	c.rig.advance(20 * time.Second)
	c.rig.mustAccept(c.newCopier("n9", 9))
	evictCounts(t, c.rig, 2)
	if reason := c.rig.restartReason(c.rig.ack("r2", t2ID(2), 1<<20)); reason != seedRestartPinGone {
		t.Errorf("r2's ack got reason %d, want %d: its place was the one to give away", reason, seedRestartPinGone)
	}
	if served, err := c.closingRound("j"); !served {
		t.Fatalf("j's closing round was not served after another copier's place was given away (error %v)", err)
	}
	// The seed ends with the ack of the final chunk, as always.
	if end := c.rig.ack("j", seed, 1<<20); end != nil {
		t.Errorf("the ack of j's final chunk got %s, want no reply", c.rig.describe(end))
	}
	evictCounts(t, c.rig, 1)
}

// TestBug0942ADrainingPlaceStillEndsWithTheHold: the exemption is from the grace, not from the
// hold. A receiver that stopped after its final chunk frees its place when the hold runs out,
// and until then SEED_BUSY names the hold that is left.
func TestBug0942ADrainingPlaceStillEndsWithTheHold(t *testing.T) {
	c, _ := drainNode(t)
	// r2 finishes, so both places are j's kind: one draining, one free.
	c.rig.stream("r2", t2ID(2), 1<<20)
	c.rig.mustAccept(c.newCopier("r3", 3))
	if chunks := c.rig.stream("r3", t2ID(3), 1<<20); len(chunks) != 3 {
		t.Fatalf("r3 read %d chunks, want 3", len(chunks))
	}
	// r3 is done and gone. Two receivers that stop after their final chunk fill the table.
	seed4 := t2ID(4)
	c.rig.mustAccept(c.newCopier("r4", 4))
	for range 3 {
		c.rig.ack("r4", seed4, 1<<20)
	}
	c.rig.advance(100 * time.Second)
	reply := c.newCopier("n9", 9)
	if t2Kind(reply) != transport.KindSeedBusy {
		t.Fatalf("a new copier got %s from a source whose places are both past their final chunk, want SEED_BUSY", c.rig.describe(reply))
	}
	busy, err := transport.DecodeSeedBusy(payloadOf(*reply))
	if err != nil {
		t.Fatalf("decoding SEED_BUSY: %v", err)
	}
	if left := time.Duration(busy.RetryAfterMs) * time.Millisecond; left != 200*time.Second {
		t.Errorf("SEED_BUSY names a wait of %s, want 3m20s: the 300 s hold less the 100 s both places have been silent", left)
	}
	c.rig.advance(201 * time.Second)
	c.rig.mustAccept(c.newCopier("n9", 9))
	if served, _ := c.closingRound("j"); served {
		t.Error("j's closing round was served 301 s after its last call: the hold did not end its pin")
	}
	c.wantFenced("j", t2Slot, t2DB)
}

// TestBug0942AResumeAfterTheFinalChunkIsJudgedByTheGraceAgain: a receiver that registers its
// seed again is streaming again (the source counts its chunks from 0), so its silence is the
// grace's to judge until a final chunk goes out once more.
func TestBug0942AResumeAfterTheFinalChunkIsJudgedByTheGraceAgain(t *testing.T) {
	c, seed := drainNode(t)
	if accept := c.rig.mustAccept(c.rig.register("j", seed, seedMaskResume, t2Key(2))); !accept.Resume {
		t.Fatal("j's registration of its own seed id was not a resume")
	}
	c.rig.advance(20 * time.Second)
	if reply := c.rig.ack("r2", t2ID(2), 1<<20); t2Kind(reply) != transport.KindSeedChunk {
		t.Fatalf("r2's ack got %s, want SEED_CHUNK", c.rig.describe(reply))
	}
	c.rig.mustAccept(c.newCopier("n9", 9))
	if reason := c.rig.restartReason(c.rig.ack("j", seed, 1<<20)); reason != seedRestartPinGone {
		t.Errorf("j's ack got reason %d, want %d: it resumed its stream and then was silent past the grace", reason, seedRestartPinGone)
	}
	evictCounts(t, c.rig, 2)
}

// TestBug0942ACopyThatLosesItsPinInItsClosingRoundIsAnsweredAsAnyCopy: the receiver n2 is in
// the pair's copy set (a member that seeds a pair it gained), so the role check admits its
// CATCHUP_REQ with or without a pin. What the pin changes is one answer. Without it the request
// is a plain catch-up, and:
//
//   - when the source has written nothing in the committed epoch, the receiver asks from that
//     epoch's opener; the pinned answer is "current", the plain one is "divergent" (a position
//     the source never ordered). Replicator.CatchUpInto turns divergent into ErrResetAndSeed and
//     the pull restarts on a fresh cut: the pair is copied again, with no refusal text;
//   - when the source has a tail in the committed epoch, the plain answer is the pinned one and
//     the pull finishes on the copy it has.
//
// A pin past its final chunk is lost only to the hold (or to the source losing its standing),
// not to the grace, so this is the path of a closing round that outlasts
// seed_resume_hold_seconds without a call. It is pinned here so a change to it is seen.
func TestBug0942ACopyThatLosesItsPinInItsClosingRoundIsAnsweredAsAnyCopy(t *testing.T) {
	c := newCatchUpPinNodeWith(t, SeedOptions{IncomingMax: 2, ResumeHold: 300 * time.Second})
	if !catchUpEligible(c.node.topology.Table(), nil, 2, 2, t2Slot, "n2") {
		t.Fatalf("the fixture is wrong: n2 is not in the copy set of slot %d", t2Slot)
	}
	c.rig.mustAccept(c.newCopier("n2", 1))
	// The pair is empty: the first chunk is the final one.
	if reply := c.rig.ack("n2", t2ID(1), 1<<20); t2Kind(reply) != transport.KindSeedChunk {
		t.Fatalf("n2's ack got %s, want its final SEED_CHUNK", c.rig.describe(reply))
	}
	opener := CatchUpRequest{Slot: t2Slot, DB: t2DB, Node: "n2", From: u32Pos(u32Epoch, 1)}
	if chunk, err := c.node.answerCatchUp(t.Context(), opener); err != nil || !current(chunk) || chunk.Divergent {
		t.Fatalf("the fixture is wrong: the pinned closing round answered %+v, %v, want current", chunk, err)
	}

	c.rig.advance(301 * time.Second)
	c.rig.src.sweep()
	if c.rig.src.Holds(t2Slot, t2DB, "n2") {
		t.Fatal("the fixture is wrong: the pin outlived the hold")
	}
	if !c.may("n2", t2Slot, t2DB) {
		t.Fatal("a copy of the pair was refused CATCHUP_REQ because its seed pin is gone")
	}
	chunk, err := c.node.answerCatchUp(t.Context(), opener)
	if err != nil || !chunk.Divergent || chunk.CaughtUp {
		t.Fatalf("without its pin, a closing round from the opener of an epoch the source has not written in answered %+v, %v; it was divergent (the pull then restarts on a fresh cut)", chunk, err)
	}

	// The source has a tail in the committed epoch: the answer no longer depends on the pin.
	tail := u32Pos(u32Epoch, 5)
	c.node.cl.repl.cfg.Pairs.With(t2Slot, t2DB, func(pair *cluster.Pair) { pair.AppliedPos = tail })
	atTail := CatchUpRequest{Slot: t2Slot, DB: t2DB, Node: "n2", From: u32Pos(u32Epoch, 6)}
	if chunk, err := c.node.answerCatchUp(t.Context(), atTail); err != nil || !current(chunk) || chunk.Divergent || chunk.SourceAppended != tail {
		t.Fatalf("without its pin, a closing round at the source's tail answered %+v, %v, want current at %s", chunk, err, tail)
	}
}
