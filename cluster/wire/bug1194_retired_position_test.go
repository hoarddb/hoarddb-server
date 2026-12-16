package wire

import (
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// TestARetiredRecordGivesItsPairItsPositionAtBoot (BUG-1194): a copy that left the copy set and has
// not deleted its range answers a position query as evidence (retired) at the pair's applied
// position, and a catch-up reads its log up to that position. Both read the pair set, which the
// boot filled from ready records only: after a restart the retired holder answered 0:0, the new
// owner found nobody ahead and opened without the writes only that holder had.
// [GUARD: load the pair's position from ready records only]
func TestARetiredRecordGivesItsPairItsPositionAtBoot(t *testing.T) {
	st := threeNodes(t)
	slots := findSlots(t, st)
	dir := t.TempDir()
	kv := openKV(t, dir)
	applied := cluster.Position{Epoch: uint64(st.Epoch), Seq: 9}
	putRecord(t, kv, slots.copyOnly, readyRecord(applied))
	shrunk := st
	alterRF(t, &shrunk, 1)
	g := newRig(t, kv, st, testSelf, true)
	g.boot(t)
	if err := g.rec.OnStateSeq(t.Context(), shrunk); err != nil {
		t.Fatal(err)
	}
	if disk, _ := diskRecord(t, kv, slots.copyOnly); disk.State != machine.SeedRetired {
		t.Fatalf("the scenario was not reached: the pass left the record %+v, want retired", disk)
	}
	before := g.pairs.Snapshot(slots.copyOnly, reconDB)
	if before.AppliedPos != applied {
		t.Fatalf("the scenario was not reached: the retired pair holds applied %s before the restart, want %s", before.AppliedPos, applied)
	}
	if err := kv.Close(); err != nil {
		t.Fatal(err)
	}

	kv = openKV(t, dir)
	t.Cleanup(func() { _ = kv.Close() })
	g = newRig(t, kv, shrunk, testSelf, true)
	g.boot(t)
	if disk, _ := diskRecord(t, kv, slots.copyOnly); disk.State != machine.SeedRetired {
		t.Fatalf("the record after the restart is %+v, want retired", disk)
	}
	got := g.pairs.Snapshot(slots.copyOnly, reconDB)
	if got.AppliedPos != before.AppliedPos || got.TailCursor != before.TailCursor || got.Ordinal != before.Ordinal {
		t.Fatalf("the retired pair holds applied %s, tail cursor %d, ordinal %d after the restart; before it, %s, %d and %d",
			got.AppliedPos, got.TailCursor, got.Ordinal, before.AppliedPos, before.TailCursor, before.Ordinal)
	}
}
