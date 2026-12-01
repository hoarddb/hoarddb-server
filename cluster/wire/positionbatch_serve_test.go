package wire

import (
	"context"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/transport"
)

// askPositions is a POSITION_BATCH_QUERY from a peer for slots of database db, through the node's
// data channel handler.
func (g *gateNode) askPositions(db uint64, slots ...uint16) []PositionBatchEntry {
	g.t.Helper()
	body, err := EncodePositionBatchQuery(PositionBatchQuery{Bitmap: BitmapOfSlots(slots)})
	if err != nil {
		g.t.Fatal(err)
	}
	reply, err := g.node.serveData(context.Background(), transport.Handshake{NodeID: "peer"}, transport.Message{Env: g.envelope(kindPositionBatchQuery, 0, db), Body: body})
	if err != nil || reply == nil {
		g.t.Fatalf("the batch position query for database %d was not answered: %v", db, err)
	}
	if reply.Env.Kind != kindPositionBatchReply {
		g.t.Fatalf("the batch was answered with kind 0x%02x, want POSITION_BATCH_REPLY", reply.Env.Kind)
	}
	entries, err := DecodePositionBatchReply(reply.Body)
	if err != nil {
		g.t.Fatal(err)
	}
	return entries
}

// TestABatchPositionQueryAnswersEachSlotAsTheSingleQueryDoes is BUG-0973's serving half: a restarted
// node proves its held pairs with one POSITION_BATCH_QUERY per database and peer, so each entry must
// be the evidence a POSITION_QUERY for that slot gives. A deferred pair (boot replay unfinished)
// gives no position, as the single query refuses it, and the pair beside it answers as ever.
// [BREAK: answer a deferred slot with its state and low position]
func TestABatchPositionQueryAnswersEachSlotAsTheSingleQueryDoes(t *testing.T) {
	g := newGateNode(t)
	other := (g.slot + 1) % barrierSlots
	entries := g.askPositions(g.db, g.slot, other)
	if len(entries) != 2 {
		t.Fatalf("the batch answered %d entries for 2 slots", len(entries))
	}
	byslot := map[uint16]PositionBatchEntry{entries[0].Slot: entries[0], entries[1].Slot: entries[1]}
	deferred := byslot[g.slot]
	if deferred.State != PositionBatchReplaying || !deferred.AppliedPos.Zero() {
		t.Fatalf("the deferred pair answered state %d position %s in a batch; its log holds records up to %s, so it must give no position (state 0)",
			deferred.State, deferred.AppliedPos, g.tail)
	}
	if _, err := g.askPosition(g.slot, g.db); err == nil {
		t.Fatal("precondition: the single query answered the deferred pair")
	}
	single := g.position(other, g.db)
	if got := byslot[other]; got.State != single.State || got.AppliedPos != single.AppliedPos {
		t.Fatalf("slot %d answered state %d position %s in a batch and state %d position %s alone", other, got.State, got.AppliedPos, single.State, single.AppliedPos)
	}
	calm := g.askPositions(g.calmDB, g.calmSlot)
	want := g.position(g.calmSlot, g.calmDB)
	if calm[0].State != PositionStateReady || calm[0].AppliedPos != want.AppliedPos || calm[0].AppliedPos == (cluster.Position{}) {
		t.Fatalf("the pair that is not deferred answered state %d position %s in a batch, want ready at %s", calm[0].State, calm[0].AppliedPos, want.AppliedPos)
	}
	g.release()
	if after := g.askPositions(g.db, g.slot); after[0].State != PositionStateReady || after[0].AppliedPos.Less(g.tail) {
		t.Fatalf("after its replay the pair answered state %d position %s in a batch, want ready at %s or later", after[0].State, after[0].AppliedPos, g.tail)
	}
}
