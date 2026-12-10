package wire

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// floorLogRecords reads every record of shipKey a node's own log holds, in log order.
func floorLogRecords(t *testing.T, node *u32Node) []PairRecord {
	t.Helper()
	read, err := readPairRecords(context.Background(), node.wal, shipKey, pairRead{from: 1, records: 1000, bytes: 1 << 20})
	if err != nil {
		t.Fatalf("reading %s's log from its first sequence: %v", node.id, err)
	}
	return read.records
}

// floorPositions is the positions of records, in the order they were read.
func floorPositions(records []PairRecord) []cluster.Position {
	positions := make([]cluster.Position, len(records))
	for index, record := range records {
		positions[index] = record.Pos
	}
	return positions
}

// TestALaggingCopyShippedFromTheLogFloorEndsWithTheOwnersRecords: a copy whose acknowledged
// record was pruned away (retention truncated 7:1 to 7:4, the owner still has the copy at
// 7:2 because the acks of 7:3 and 7:4 were lost) cannot be read from its acked position. The
// read answers the horizon, readShipment sets fromFloor and moves the copy to the first
// retained record, and the shipment that follows starts there: the copy applies 7:5 and 7:6
// onto the 7:1 to 7:4 it already holds and ends with exactly the owner's records, none lost
// and none read twice. [GUARD: keep the copy at its acked sequence after the horizon]
func TestALaggingCopyShippedFromTheLogFloorEndsWithTheOwnersRecords(t *testing.T) {
	var log *horizonLog
	owner := newU32Node(t, "owner", func(cfg *ReplicatorConfig) {
		log = &horizonLog{Log: cfg.Log}
		cfg.Log = log
	})
	owner.copies = []string{"copy"}
	owner.ownRun(u32Epoch, 1, 4)
	owner.rep.Push(u32Slot, u32DB, u32Pos(u32Epoch, 4))
	if err := owner.flush(context.Background()); err != nil {
		t.Fatal(err)
	}
	first := owner.link.sent("copy")
	if len(first) != 4 {
		t.Fatalf("the first shipment sent %d frames, want the 4 the owner had", len(first))
	}

	copyNode := newU32Node(t, "copy", nil)
	for _, frame := range first {
		if reply := copyNode.write(frame); reply.Ack.Outcome != AckApplied {
			t.Fatalf("the copy answered %v to %s, want it applied", reply.Ack.Outcome, frame.Pos)
		}
	}
	// The acks of 7:3 and 7:4 never reached the owner, so its view of the copy stops at 7:2.
	owner.rep.OnWriteAck(WriteAck{From: "copy", Slot: u32Slot, DB: u32DB, Pos: u32Pos(u32Epoch, 2), Outcome: AckApplied})

	owner.ownRun(u32Epoch, 5, 6)
	owner.rep.Push(u32Slot, u32DB, u32Pos(u32Epoch, 6))
	// The send of 7:5 and 7:6 fails, so the owner rewinds the copy to just after its ack (the
	// log sequence of 7:2, i.e. the read's next record is 7:3) and waits for Retry.
	owner.link.mu.Lock()
	owner.link.writeErr = errors.New("the link to the copy is down")
	owner.link.mu.Unlock()
	if err := owner.flush(context.Background()); err == nil {
		t.Fatal("a send that failed was not reported")
	}
	owner.link.mu.Lock()
	owner.link.writeErr = nil
	owner.link.frames = map[string][]WriteFrame{}
	owner.link.mu.Unlock()

	// Retention pruned log sequences 1 to 4: the pair's first retained record is 7:5, and the
	// record the copy would be read from (7:3) is gone.
	log.horizon.Store(5)
	owner.floor.Store(5)
	owner.rep.Retry()
	if err := owner.flush(context.Background()); err != nil {
		t.Fatalf("the pass that met the horizon reported %v", err)
	}
	if sent := owner.link.sent("copy"); len(sent) != 0 {
		t.Fatalf("the pass that met the horizon shipped %d frames, want none", len(sent))
	}
	owner.rep.mu.Lock()
	st := owner.rep.pairs[shipKey].peers["copy"]
	fromFloor, next := st.fromFloor, st.next
	owner.rep.mu.Unlock()
	if !fromFloor || next != 5 {
		t.Fatalf("after the horizon the copy is fromFloor %v with its next read at %d, want fromFloor and the first retained sequence 5", fromFloor, next)
	}

	if err := owner.flush(context.Background()); err != nil {
		t.Fatalf("the shipment from the floor reported %v", err)
	}
	sent := owner.link.sent("copy")
	if len(sent) != 2 || sent[0].Pos != u32Pos(u32Epoch, 5) || sent[1].Pos != u32Pos(u32Epoch, 6) {
		var shipped []cluster.Position
		for _, frame := range sent {
			shipped = append(shipped, frame.Pos)
		}
		t.Fatalf("the copy below the horizon was shipped %v, want the first retained record 7:5 and the one after it 7:6", shipped)
	}

	for _, frame := range sent {
		if reply := copyNode.write(frame); reply.Ack.Outcome != AckApplied {
			t.Fatalf("the copy answered %v to %s, want it applied", reply.Ack.Outcome, frame.Pos)
		}
	}

	ownerRecords, copyRecords := floorLogRecords(t, owner), floorLogRecords(t, copyNode)
	if got, wantRecords := floorPositions(copyRecords), floorPositions(ownerRecords); fmt.Sprint(got) != fmt.Sprint(wantRecords) {
		t.Fatalf("the copy holds %v, want exactly the owner's records %v", got, wantRecords)
	}
	if len(copyRecords) != 6 || len(ownerRecords) != 6 {
		t.Fatalf("the copy holds %d records and the owner %d, want 6 each: nothing lost, nothing read twice", len(copyRecords), len(ownerRecords))
	}
	if copyNode.applied() != u32Pos(u32Epoch, 6) || owner.applied() != u32Pos(u32Epoch, 6) {
		t.Fatalf("the copy applied %s and the owner %s, want both at 7:6", copyNode.applied(), owner.applied())
	}
	for seq := uint64(1); seq <= 6; seq++ {
		if !copyNode.hasDocument(u32Pos(u32Epoch, seq)) {
			t.Fatalf("the copy holds no document at 7:%d, so its store is not the owner's", seq)
		}
	}
}
