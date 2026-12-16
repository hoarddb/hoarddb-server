package wire

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// BUG-0841: a recovery scan for one pair starts at that pair's cursor and applied every pair's
// records on the way, so a pair that still owed an earlier record had a later one applied over it.

// bug0841FailSlot fails the apply of every record of one slot while failing is set, as a store
// write failure would; every other pair applies normally.
type bug0841FailSlot struct {
	*DocumentApplier
	slot    uint16
	failing atomic.Bool
}

func (a *bug0841FailSlot) FillWithResult(batch storage.KVBatch, rec AppliedRecord) ([]byte, error) {
	if rec.Slot == a.slot && a.failing.Load() {
		return nil, errors.New("disk on fire")
	}
	return a.DocumentApplier.FillWithResult(batch, rec)
}

// bug0841Docs returns three User ids placed in one slot and one id placed in another.
func bug0841Docs(t *testing.T) (owedSlot uint16, owedIDs []string, otherSlot uint16, otherID string) {
	t.Helper()
	owedIDs, owedSlot = s0IDsInOneSlot(t, 3)
	for _, candidate := range []string{"other-a", "other-b", "other-c", "other-d"} {
		if slot := s0SlotOf(t, candidate); slot != owedSlot {
			return owedSlot, owedIDs, slot, candidate
		}
	}
	t.Fatal("no id found outside the owed pair's slot")
	return 0, nil, 0, ""
}

// TestARecoveryScanOfOnePairNeverAppliesAnotherPairsLaterRecord builds the log
//
//	y0 (applied), r1 (Y's apply fails), x1 (X applies), r2 (Y's apply fails)
//
// and recovers X, whose scan starts at x1 and so reaches r2 without ever seeing r1. r2 must not be
// applied to Y over its owed r1; Y's own recovery applies r1 and r2 once each, in order.
// [BREAK: apply every pair's records in a recovery scan]
func TestARecoveryScanOfOnePairNeverAppliesAnotherPairsLaterRecord(t *testing.T) {
	node := s0OpenClusterNode(t, t.TempDir(), nil)
	dbID := s0Schema(t, node)
	owedSlot, owedIDs, otherSlot, otherID := bug0841Docs(t)
	documents, ok := node.writer.cfg.Applier.(*DocumentApplier)
	if !ok {
		t.Fatalf("the node's applier is %T, want *DocumentApplier", node.writer.cfg.Applier)
	}
	failer := &bug0841FailSlot{DocumentApplier: documents, slot: owedSlot}
	node.writer.cfg.Applier = failer
	ctx := context.Background()

	s0Insert(t, node, owedIDs[0]) // y0: gives Y a record and a cursor
	y0 := node.pairs.Snapshot(owedSlot, dbID)

	failer.failing.Store(true)
	insertFailing := func(id string) {
		t.Helper()
		_, err := node.Insert(ctx, u30iDB, "User", bson.D{{Key: "_id_", Value: id}, {Key: "Name", Value: id}})
		if err == nil {
			t.Fatalf("the insert of %s answered success while its apply was failing", id)
		}
	}
	insertFailing(owedIDs[1]) // r1
	r1 := node.pairs.Snapshot(owedSlot, dbID)
	s0Insert(t, node, otherID) // x1: X's cursor moves above r1
	// r2 was already queued behind r1 when r1's apply failed (the pipelined path). The test cannot
	// queue it there, so it lifts Y's fence by hand and appends r2 behind the owed r1.
	node.pairs.With(owedSlot, dbID, func(p *cluster.Pair) { p.Flags = p.Flags&^flagReplayNeeded | flagReplayed })
	insertFailing(owedIDs[2]) // r2
	r2 := node.pairs.Snapshot(owedSlot, dbID)
	failer.failing.Store(false)

	if r1.AppendedSeq <= y0.AppliedPos.Seq || r2.AppendedSeq <= r1.AppendedSeq {
		t.Fatalf("log positions are not y0 %s, r1 %d, r2 %d in order", y0.AppliedPos, r1.AppendedSeq, r2.AppendedSeq)
	}
	owing := node.pairs.Snapshot(owedSlot, dbID)
	if owing.Flags&flagReplayNeeded == 0 || owing.AppliedPos != y0.AppliedPos {
		t.Fatalf("setup: Y is flags %#x applied %s; it must be fenced and still at y0 %s", owing.Flags, owing.AppliedPos, y0.AppliedPos)
	}
	if from, _, err := node.recoverFrom(otherSlot, dbID); err != nil || from <= owing.TailCursor+1 {
		t.Fatalf("setup: X's scan starts at %d (err %v), Y's cursor is %d; X's scan must start above Y's owed r1", from, err, owing.TailCursor)
	}

	if err := node.recoverPair(ctx, otherSlot, dbID); err != nil {
		t.Fatalf("recoverPair(X): %v", err)
	}
	if after := node.pairs.Snapshot(owedSlot, dbID); after.AppliedPos != y0.AppliedPos || after.Ordinal != y0.Ordinal {
		t.Fatalf("X's recovery moved Y from %s (ordinal %d) to %s (ordinal %d): r2 was applied over the owed r1", y0.AppliedPos, y0.Ordinal, after.AppliedPos, after.Ordinal)
	}

	if err := node.recoverPair(ctx, owedSlot, dbID); err != nil {
		t.Fatalf("recoverPair(Y): %v", err)
	}
	for _, id := range owedIDs {
		if _, err := node.Get(ctx, u30iDB, "User", id); err != nil {
			t.Errorf("after Y's own recovery the document %s is absent: %v", id, err)
		}
	}
	final := node.pairs.Snapshot(owedSlot, dbID)
	if final.AppliedPos.Seq != r2.AppendedSeq || final.Ordinal != y0.Ordinal+2 {
		t.Errorf("after Y's recovery Y is applied %s, ordinal %d; want seq %d and ordinal %d (r1 and r2 once each)", final.AppliedPos, final.Ordinal, r2.AppendedSeq, y0.Ordinal+2)
	}
}
