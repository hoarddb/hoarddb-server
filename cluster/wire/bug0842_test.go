package wire

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
)

// BUG-0842: a committed SEEDED bit is the only sign the promotion rule (Handoff.holdersOf) has
// that a member outside a copy set may hold acknowledged writes no copy has. Two paths left a
// copy with acknowledged writes and no bit: an activation that dropped a ready copy before its
// bit committed (path 1), and a queued clear proposed for a retired record whose range is
// intact (path 2).

const bug0842Joiner = "n4"

// bug0842Joining is threeNodes with n4 registered and joining, and every member's committed
// bit set for every pair it holds now or will hold at n4's activation: the gate has nothing to
// wait for.
func bug0842Joining(t *testing.T) cluster.ClusterState {
	t.Helper()
	st := threeNodes(t)
	register(t, &st, bug0842Joiner, 1)
	every := make([]int, storage.SlotCount)
	for slot := range every {
		every[slot] = slot
	}
	for _, id := range []string{"n1", "n2", "n3", bug0842Joiner} {
		withBitsOf(t, &st, id, every...)
	}
	return st
}

// bug0842Dropped returns a slot of reconDB whose copy set loses member at the joiner's
// activation, and one where member is a copy before and after it.
func bug0842Dropped(t *testing.T, st cluster.ClusterState, member string) (dropped, kept uint16) {
	t.Helper()
	before, after := cluster.BuildTable(st), reconcilePlacingTable(st, bug0842Joiner)
	holds := func(table *cluster.SlotTable, slot uint16) bool {
		return slices.ContainsFunc(table.Copies(slot, 2), func(m cluster.Member) bool { return m.ID == member })
	}
	foundDropped, foundKept := false, false
	for slot := range uint16(storage.SlotCount) {
		switch {
		case !foundDropped && holds(before, slot) && !holds(after, slot):
			dropped, foundDropped = slot, true
		case !foundKept && holds(before, slot) && holds(after, slot):
			kept, foundKept = slot, true
		}
	}
	if !foundDropped || !foundKept {
		t.Fatalf("no slot where %s is dropped (%v) or kept (%v) by %s's activation", member, foundDropped, foundKept, bug0842Joiner)
	}
	return dropped, kept
}

// TestAnActivationWaitsForADroppedCopysBitAndNamesIt (BUG-0842 path 1, owner ruling 2026-11-23
// fix (a)): a copy that finished a seed inside its copy set serves and is counted for writes
// before its bit commits. An activation that drops it from the copy set then leaves it
// invisible to the promotion rule. The gate refuses that activation until the dropped copy's
// bit is committed, and the refusal names the member, the database and the slot, so a join
// held by a copy elsewhere does not look like a silent hang. A bit that is clear on a copy the
// activation keeps blocks nothing: the copy-set rule still sees it.
// [BREAK: in droppedCopyGap, skip every member (return no gap)]
func TestAnActivationWaitsForADroppedCopysBitAndNamesIt(t *testing.T) {
	st := bug0842Joining(t)
	if err := activationRefusal(st, bug0842Joiner); err != nil {
		t.Fatalf("every bit committed: the activation is refused: %v", err)
	}
	dropped, kept := bug0842Dropped(t, st, testSelf)

	clearBitOf(t, &st, testSelf, int(kept))
	if err := activationRefusal(st, bug0842Joiner); err != nil {
		t.Fatalf("%s's bit is clear only for slot %d, where the activation keeps it a copy: refused: %v", testSelf, kept, err)
	}

	clearBitOf(t, &st, testSelf, int(dropped))
	err := activationRefusal(st, bug0842Joiner)
	if err == nil {
		t.Fatalf("BUG-0842: the activation of %s drops %s from slot %d of database app while %s's bit for it is clear, and the gate let it through", bug0842Joiner, testSelf, dropped, testSelf)
	}
	if !errors.Is(err, ErrStillSeeding) {
		t.Fatalf("the refusal does not wrap ErrStillSeeding, so the joiner's ask and the harness stop retrying: %v", err)
	}
	for _, want := range []string{testSelf, `database "app"`, fmt.Sprintf("slot %d", dropped), "status seeding"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("the refusal does not say %q: %v", want, err)
		}
	}

	setState(t, &st, testSelf, "down")
	err = activationRefusal(st, bug0842Joiner)
	if err == nil || !strings.Contains(err.Error(), "down") {
		t.Fatalf("the dropped copy %s is committed down: the refusal does not say so: %v", testSelf, err)
	}

	setState(t, &st, testSelf, "active")
	withBitOf(t, &st, testSelf, int(dropped))
	if err := activationRefusal(st, bug0842Joiner); err != nil {
		t.Fatalf("the dropped copy's bit committed: still refused: %v", err)
	}
}

// TestAnIntactRetiredRecordKeepsItsBit (BUG-0842 path 2): the reporter queues a clear for a
// seeding record whose bit is set (the reseed after a delete keeps the bit on purpose). If the
// record then finishes its seed, serves, and is retired by an activation before the batch
// flushes, its range is whole and it may hold acknowledged writes that only it has; the queued
// clear must not be proposed, or the promotion rule stops asking it. The clear of a record that
// is still seeding, or gone, is proposed as before.
// [BREAK: in flushBatch, propose RETIRE for every queued clear whose record is not ready or retiring]
func TestAnIntactRetiredRecordKeepsItsBit(t *testing.T) {
	const db = 1
	const intact, seeding, gone = uint16(7), uint16(8), uint16(9)
	w := newReportWorld(db)
	for _, slot := range []uint16{intact, seeding, gone} {
		w.setRecord(db, slot, machine.SeedSeeding)
		w.setCommittedBit(t, db, slot)
	}
	r := w.reporter()
	r.Reconcile() // queues the three clears

	w.setRecord(db, intact, machine.SeedRetired) // seeded, served, then retired: nothing deleted it
	w.mu.Lock()
	delete(w.records, reconcileKey{gone, db}) // forgotten while still seeding
	w.mu.Unlock()
	w.advance(2 * reportInterval)
	r.Flush(context.Background())

	var retired []uint16
	for _, send := range w.proposals(cluster.CommandRetire) {
		retired = append(retired, setSlots(t, send.bits)...)
	}
	if slices.Contains(retired, intact) {
		t.Fatalf("BUG-0842: RETIRE proposed for slot %d, whose record is retired with its range intact (proposed %v): its bit is cleared with no gate pass", intact, retired)
	}
	for _, slot := range []uint16{seeding, gone} {
		if !slices.Contains(retired, slot) {
			t.Errorf("the queued clear of slot %d (a record still seeding, or gone) was not proposed; proposed %v", slot, retired)
		}
	}
}

// TestAClearTheGateNotedForADeletedRangeIsProposed is the other side of path 2's fix: the
// gate's own note that it deleted a retired pair's range is what lets that record's clear go
// out, so a retired holder that really holds nothing does not keep its bit, and the record
// does not wait forever for a RETIRE.
// [BREAK: in flushBatch, keep every retired record's clear]
func TestAClearTheGateNotedForADeletedRangeIsProposed(t *testing.T) {
	const db, slot = 1, uint16(11)
	w := newReportWorld(db)
	w.setRecord(db, slot, machine.SeedRetired)
	w.setCommittedBit(t, db, slot)
	r := w.reporter()
	r.NoteDeleted(db, slot)
	w.advance(2 * reportInterval)
	r.Flush(context.Background())

	sends := w.proposals(cluster.CommandRetire)
	if len(sends) != 1 || !slices.Equal(setSlots(t, sends[0].bits), []uint16{slot}) {
		t.Fatalf("the gate deleted slot %d's range and noted it; proposals %+v, want one RETIRE for it", slot, w.allSends())
	}
	if !r.RetireDone(db, slot) {
		t.Fatal("the RETIRE committed, yet the gate is never told, so the record would wait forever")
	}
}

// TestARetiredAnswerNeverCountsTowardThePromotionQuorum (owed by BUG-0834's independent
// verifier, with this fix): a retired holder raises the target of a promotion but is never one
// of the ready copies the quorum counts, because it orders and acknowledges nothing more.
// [BREAK: in Handoff.positionOf, answer counts=true for PositionStateRetired]
func TestARetiredAnswerNeverCountsTowardThePromotionQuorum(t *testing.T) {
	node := newU33Node("B")
	held := cluster.Position{Epoch: 1, Seq: 9}
	node.link.replies["R"] = PositionReply{Slot: 3, DB: u33DB, State: PositionStateRetired, AppliedPos: held}
	pos, counts, err := node.h.positionOf(context.Background(), nil, nil, 0, "R", 3, u33DB)
	if err != nil || pos != held {
		t.Fatalf("a retired answer at %+v: position %+v, error %v; want its position as evidence", held, pos, err)
	}
	if counts {
		t.Fatal("a retired answer counts toward the quorum's ready copies")
	}
}

// TestAJoiningNodesStatusNamesTheCopyItsActivationWaitsFor (owner answer 2026-11-23): a joining
// or replaced node that has pulled everything may still wait for a copy elsewhere to report (the
// activation gate above). Its leader's refusal is not shown on the node, so 'status seeding' on it
// names the copy, the database and the slot: a join held by a copy elsewhere never looks like a
// silent hang.
// [BREAK: in nodeSeedingView.Status, add no row for the activation's dropped copy]
func TestAJoiningNodesStatusNamesTheCopyItsActivationWaitsFor(t *testing.T) {
	st := bug0842Joining(t)
	dropped, _ := bug0842Dropped(t, st, testSelf)
	view := func(state cluster.ClusterState) *nodeSeedingView {
		return newSeedingView(seedViewDeps{
			Self:    bug0842Joiner,
			State:   func() cluster.ClusterState { return state },
			Records: func(func(uint16, uint64, uint8)) {},
			Report:  func(err error) { t.Errorf("view reported: %v", err) },
		})
	}
	if rows := view(st).Status(); len(rows) != 0 {
		t.Fatalf("nothing to wait for: status rows %+v, want none", rows)
	}
	clearBitOf(t, &st, testSelf, int(dropped))
	rows := view(st).Status()
	if len(rows) != 1 || rows[0].Database != "app" || rows[0].Slot != int(dropped) || !strings.Contains(rows[0].Refusal, testSelf) || !strings.Contains(rows[0].Refusal, "activation") {
		t.Fatalf("the activation waits for %s on slot %d of app: status rows %+v, want one naming it", testSelf, dropped, rows)
	}
}
