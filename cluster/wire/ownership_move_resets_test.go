package wire

// BUG-0972 part A: guards found by the build review (a copy with frames in flight, several copies, the kept refused flag, the reset under -race).

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
)

// R1: refused survives the move, so a reset copy's applied ack below acked is taken as the
// reset (rule 1) and the copy is not counted at its stale position.
func TestOwnershipMoveR1_RefusedCopyIsNotOvercountedAfterOwnershipCameBack(t *testing.T) {
	owner := newU32Node(t, "owner", nil)
	owner.copies = []string{"copy"}
	owner.ownerID = "owner"
	owner.ownRun(u32Epoch, 1, 3)
	owner.rep.Push(u32Slot, u32DB, u32Pos(u32Epoch, 3))
	if err := owner.flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	owner.rep.OnWriteAck(WriteAck{From: "copy", Slot: u32Slot, DB: u32DB, Pos: u32Pos(u32Epoch, 3), Outcome: AckApplied})
	// The copy is reset (reseeded) and answers not applied.
	owner.rep.OnWriteAck(WriteAck{From: "copy", Slot: u32Slot, DB: u32DB, Outcome: AckNotApplied})
	owner.ownerID = "elsewhere"
	owner.rep.Push(u32Slot, u32DB, u32Pos(u32Epoch, 3))
	if err := owner.flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	owner.ownerID = "owner"
	// The reset copy's first answer after the return is an applied ack below what it acked before.
	owner.rep.OnWriteAck(WriteAck{From: "copy", Slot: u32Slot, DB: u32DB, Pos: u32Pos(u32Epoch, 1), Outcome: AckApplied})
	if got := owner.rep.Acked(u32Slot, u32DB, u32Pos(u32Epoch, 3)); got != 0 {
		t.Fatalf("a copy reset to 7:1 is counted for 7:3: Acked %d, want 0", got)
	}
}

// R2: a healthy copy mid-flight at the move gets duplicates after the return; it applies
// nothing twice and ends at the owner's last record.
func TestOwnershipMoveR2_HealthyCopyMidFlightTakesTheResendAsDuplicates(t *testing.T) {
	owner := newU32Node(t, "owner", nil)
	copyNode := newU32Node(t, "copy", nil)
	owner.copies = []string{"copy"}
	owner.ownerID = "owner"
	owner.ownRun(u32Epoch, 1, 3)
	owner.rep.Push(u32Slot, u32DB, u32Pos(u32Epoch, 3))
	if err := owner.flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	sent := owner.link.sent("copy")
	if len(sent) != 3 {
		t.Fatalf("sent %d, want 3", len(sent))
	}
	for i, frame := range sent {
		reply := copyNode.write(frame)
		if i < 2 { // the ack of the third frame is lost
			owner.rep.OnWriteAck(reply.Ack)
		}
	}
	owner.ownerID = "elsewhere"
	owner.rep.Push(u32Slot, u32DB, u32Pos(u32Epoch, 3))
	if err := owner.flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	owner.ownerID = "owner"
	owner.ownRun(u32Epoch, 4, 4)
	owner.rep.Push(u32Slot, u32DB, u32Pos(u32Epoch, 4))
	if err := owner.flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	resent := owner.link.sent("copy")[3:]
	t.Logf("resent after the return: %v", framePositions(resent))
	for _, frame := range resent {
		reply := copyNode.write(frame)
		if reply.Ack.Outcome != AckApplied {
			t.Fatalf("frame %s: ack %+v, want applied (a duplicate is held)", frame.Pos, reply.Ack)
		}
		owner.rep.OnWriteAck(reply.Ack)
	}
	if got := copyNode.applied(); got != u32Pos(u32Epoch, 4) {
		t.Fatalf("copy applied %s, want 7:4", got)
	}
	if len(resent) > 2 {
		t.Fatalf("resent %d frames (%v), want at most the two from the last acknowledged record", len(resent), framePositions(resent))
	}
	if got := owner.rep.Acked(u32Slot, u32DB, u32Pos(u32Epoch, 4)); got != 1 {
		t.Fatalf("Acked(7:4) %d, want 1", got)
	}
}

// R3: after the return, a lost ack must still time out and re-ship (ackBy must be cleared so
// armAckLocked re-enters the awaiting set).
func TestOwnershipMoveR3_LostAckAfterTheReturnTimesOut(t *testing.T) {
	var elapsed atomic.Int64
	base := time.Unix(1_700_000_000, 0)
	owner := newU32Node(t, "owner", func(cfg *ReplicatorConfig) {
		cfg.Now = func() time.Time { return base.Add(time.Duration(elapsed.Load())) }
	})
	owner.copies = []string{"copy"}
	owner.ownerID = "owner"
	owner.ownRun(u32Epoch, 1, 3)
	owner.rep.Push(u32Slot, u32DB, u32Pos(u32Epoch, 3))
	if err := owner.flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	// Healthy copy, nothing answered yet: frames in flight, ackBy armed. Ownership moves.
	owner.ownerID = "elsewhere"
	owner.rep.Push(u32Slot, u32DB, u32Pos(u32Epoch, 3))
	if err := owner.flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	owner.ownerID = "owner"
	elapsed.Add(int64(time.Minute))
	owner.ownRun(u32Epoch, 4, 4)
	owner.rep.Push(u32Slot, u32DB, u32Pos(u32Epoch, 4))
	if err := owner.flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	before := len(owner.link.sent("copy"))
	// Every ack of the post-return shipment is lost.
	elapsed.Add(int64(time.Minute))
	owner.rep.Retry()
	if err := owner.flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	if after := len(owner.link.sent("copy")); after == before {
		t.Fatalf("a lost ack after the return was never re-shipped: %d frames before and after the ack deadline", before)
	}
}

// R4: two copies; both must be shipped to after the return (a reset of only some peers strands the rest).
func TestOwnershipMoveR4_EveryCopyIsShippedAfterTheReturn(t *testing.T) {
	var elapsed atomic.Int64
	base := time.Unix(1_700_000_000, 0)
	owner := newU32Node(t, "owner", func(cfg *ReplicatorConfig) {
		cfg.Now = func() time.Time { return base.Add(time.Duration(elapsed.Load())) }
	})
	owner.copies = []string{"c1", "c2"}
	owner.ownerID = "owner"
	owner.ownRun(u32Epoch, 1, 3)
	owner.rep.Push(u32Slot, u32DB, u32Pos(u32Epoch, 3))
	if err := owner.flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, id := range owner.copies {
		owner.rep.OnWriteAck(WriteAck{From: id, Slot: u32Slot, DB: u32DB, Outcome: AckNotApplied})
	}
	owner.ownerID = "elsewhere"
	owner.rep.Push(u32Slot, u32DB, u32Pos(u32Epoch, 3))
	if err := owner.flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	owner.ownerID = "owner"
	elapsed.Add(int64(2 * retryCeiling))
	owner.ownRun(u32Epoch, 4, 4)
	owner.rep.Push(u32Slot, u32DB, u32Pos(u32Epoch, 4))
	owner.rep.Retry()
	if err := owner.flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	for _, id := range owner.copies {
		sent := owner.link.sent(id)[3:]
		if len(sent) == 0 || sent[len(sent)-1].Pos != u32Pos(u32Epoch, 4) {
			t.Errorf("copy %s after the return was sent %v, want through 7:4", id, framePositions(sent))
		}
	}
}

// R6: ownership flips while acks arrive on another goroutine; -race must stay clean (a reset
// outside r.mu races with OnWriteAck and the lanes).
func TestOwnershipMoveR6_OwnershipFlipsWhileAcksArrive(t *testing.T) {
	var owner atomic.Value
	owner.Store("owner")
	node := newU32Node(t, "owner", func(cfg *ReplicatorConfig) {
		cfg.Owner = func(uint16, uint64) (string, bool) { return owner.Load().(string), true }
	})
	node.copies = []string{"copy"}
	node.ownRun(u32Epoch, 1, 40)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 1; i <= 2000; i++ {
			outcome := AckApplied
			if i%7 == 0 {
				outcome = AckNotApplied
			}
			node.rep.OnWriteAck(WriteAck{From: "copy", Slot: u32Slot, DB: u32DB, Pos: u32Pos(u32Epoch, uint64(i%40+1)), Outcome: outcome})
		}
	}()
	for i := 0; i < 200; i++ {
		if i%2 == 0 {
			owner.Store("elsewhere")
		} else {
			owner.Store("owner")
		}
		node.rep.Push(u32Slot, u32DB, u32Pos(u32Epoch, 40))
		if err := node.flush(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	<-done
}
