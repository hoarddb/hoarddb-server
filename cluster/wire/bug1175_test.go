package wire

import (
	"slices"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
)

// TestAResumeJoiningPassOverAStaleStateDoesNotStrandADiskLoadedPair is BUG-1175. A restarted
// joiner's first pass resets, so it skips a retire only for a record created since the pass
// began; a record loaded from disk is always older. When the state the pass reads puts the
// node out of a pair's set and the next commit puts it back (here an member dying), the
// pass retired the disk-loaded pair on a state that was already stale. The pass must leave
// it, and the pass that follows (which resets nothing by itself) must still reset the record,
// so it does not come back ready with what it held before the join.
func TestAResumeJoiningPassOverAStaleStateDoesNotStrandADiskLoadedPair(t *testing.T) {
	older := threeNodesNoDatabase(t)
	setState(t, &older, testSelf, "down")
	replace(t, &older, testSelf, 2)
	register(t, &older, "n4", 1)
	setState(t, &older, "n4", "active")
	apply(t, &older, cluster.CommandCreateDatabase, bsonDoc(bsonStr("name", "app"), bsonI64("id", int64(reconDB)),
		bsonI32("rf", 1), bsonI64("schema_version", 1)))
	live := older
	live.Members = slices.Clone(older.Members)
	live.Databases = slices.Clone(older.Databases)
	setState(t, &live, "n4", "dead")

	// A slot the joiner is out of in the older state and in in the live one.
	slot, found := uint16(0), false
	tOld, tNew := reconcilePlacingTable(older, testSelf), reconcilePlacingTable(live, testSelf)
	for s := 0; s < storage.SlotCount && !found; s++ {
		in := func(c []cluster.Member, rf int) bool {
			return slices.ContainsFunc(c, func(m cluster.Member) bool { return m.ID == testSelf })
		}
		if !in(tOld.Copies(uint16(s), 1), 1) && in(tNew.Copies(uint16(s), 1), 1) {
			slot, found = uint16(s), true
		}
	}
	if !found {
		t.Fatal("no slot is out of the joiner's set in the older state and in it in the live one")
	}

	kv := openKV(t, t.TempDir())
	t.Cleanup(func() { _ = kv.Close() })
	putRecord(t, kv, slot, readyRecord(cluster.Position{Epoch: 1, Seq: 7}))
	store := &snapshotHookStore{Store: kv}
	g := newRigOn(t, kv, store, older, testSelf, true)
	if err := g.rec.LoadRecords(); err != nil {
		t.Fatalf("LoadRecords: %v", err)
	}
	// The driver read the older state; the commit lands before the pass sweeps.
	store.onSnapshot = func() { g.state = live }
	if err := g.rec.ResumeJoining(t.Context()); err != nil {
		t.Fatalf("ResumeJoining: %v", err)
	}
	if rec, ok := diskRecord(t, kv, slot); !ok || rec.State == machine.SeedRetired {
		t.Fatalf("after the stale resetting pass the record is %+v (found %v), want it left alone: the committed state keeps this node in the pair's set", rec, ok)
	}
	for _, act := range g.sink.of(slot) {
		if act.Do == machine.SlotRetire {
			t.Fatalf("the stale resetting pass asked for a retire: %+v", act)
		}
	}

	// The next pass runs on the live state and must reset the record, not keep pre-join data.
	if err := g.rec.OnJoiningCommit(live); err != nil {
		t.Fatalf("the pass over the live state: %v", err)
	}
	rec, ok := diskRecord(t, kv, slot)
	if !ok || rec.State != machine.SeedSeeding || rec.SeedID == [16]byte{9} {
		t.Fatalf("after the live pass the record is %+v (found %v), want a fresh seeding attempt, not the pre-join ready record", rec, ok)
	}
}

// TestAResetOwedBySkippedPassIsPaidByANonResettingPass pins the debt (BUG-1175): the pass after a
// skipped one resets nothing, so only the owed reset keeps the pre-join record from staying ready.
func TestAResetOwedBySkippedPassIsPaidByANonResettingPass(t *testing.T) {
	older := threeNodesNoDatabase(t)
	setState(t, &older, testSelf, "down")
	replace(t, &older, testSelf, 2)
	register(t, &older, "n4", 1)
	setState(t, &older, "n4", "active")
	apply(t, &older, cluster.CommandCreateDatabase, bsonDoc(bsonStr("name", "app"), bsonI64("id", int64(reconDB)),
		bsonI32("rf", 1), bsonI64("schema_version", 1)))
	live := older
	live.Members = slices.Clone(older.Members)
	live.Databases = slices.Clone(older.Databases)
	setState(t, &live, "n4", "dead")

	// A slot the joiner is out of in the older state and in in the live one.
	slot, found := uint16(0), false
	tOld, tNew := reconcilePlacingTable(older, testSelf), reconcilePlacingTable(live, testSelf)
	for s := 0; s < storage.SlotCount && !found; s++ {
		in := func(c []cluster.Member, rf int) bool {
			return slices.ContainsFunc(c, func(m cluster.Member) bool { return m.ID == testSelf })
		}
		if !in(tOld.Copies(uint16(s), 1), 1) && in(tNew.Copies(uint16(s), 1), 1) {
			slot, found = uint16(s), true
		}
	}
	if !found {
		t.Fatal("no slot is out of the joiner's set in the older state and in it in the live one")
	}

	kv := openKV(t, t.TempDir())
	t.Cleanup(func() { _ = kv.Close() })
	putRecord(t, kv, slot, readyRecord(cluster.Position{Epoch: 1, Seq: 7}))
	store := &snapshotHookStore{Store: kv}
	g := newRigOn(t, kv, store, older, testSelf, true)
	if err := g.rec.LoadRecords(); err != nil {
		t.Fatalf("LoadRecords: %v", err)
	}
	// The driver read the older state; the commit lands before the pass sweeps.
	store.onSnapshot = func() { g.state = live }
	if err := g.rec.ResumeJoining(t.Context()); err != nil {
		t.Fatalf("ResumeJoining: %v", err)
	}
	if rec, ok := diskRecord(t, kv, slot); !ok || rec.State == machine.SeedRetired {
		t.Fatalf("after the stale resetting pass the record is %+v (found %v), want it left alone: the committed state keeps this node in the pair's set", rec, ok)
	}
	for _, act := range g.sink.of(slot) {
		if act.Do == machine.SlotRetire {
			t.Fatalf("the stale resetting pass asked for a retire: %+v", act)
		}
	}

	// The next pass does not reset by itself (OnStateSeq): only the debt forces the reset. It runs on the live state and must reset the record, not keep pre-join data.
	if err := g.rec.OnStateSeq(t.Context(), live); err != nil {
		t.Fatalf("the pass over the live state: %v", err)
	}
	rec, ok := diskRecord(t, kv, slot)
	if !ok || rec.State != machine.SeedSeeding || rec.SeedID == [16]byte{9} {
		t.Fatalf("after the live pass the record is %+v (found %v), want a fresh seeding attempt, not the pre-join ready record", rec, ok)
	}
}

// TestAResetOwedIsClearedWhenTheDatabaseIsDropped: the debt a skipped pass recorded must not
// outlive the pair. The database is dropped before any pass that finds the pair in its set.
func TestAResetOwedIsClearedWhenTheDatabaseIsDropped(t *testing.T) {
	older := threeNodesNoDatabase(t)
	setState(t, &older, testSelf, "down")
	replace(t, &older, testSelf, 2)
	register(t, &older, "n4", 1)
	setState(t, &older, "n4", "active")
	apply(t, &older, cluster.CommandCreateDatabase, bsonDoc(bsonStr("name", "app"), bsonI64("id", int64(reconDB)),
		bsonI32("rf", 1), bsonI64("schema_version", 1)))
	live := older
	live.Members = slices.Clone(older.Members)
	live.Databases = slices.Clone(older.Databases)
	setState(t, &live, "n4", "dead")
	dropped := live
	dropped.Members = slices.Clone(live.Members)
	dropped.Databases = slices.Clone(live.Databases)
	apply(t, &dropped, cluster.CommandDropDatabase, bsonDoc(bsonI64("id", int64(reconDB)), bsonI64("schema_version", 1)))

	tOld, tNew := reconcilePlacingTable(older, testSelf), reconcilePlacingTable(live, testSelf)
	selfIn := func(c []cluster.Member) bool {
		return slices.ContainsFunc(c, func(m cluster.Member) bool { return m.ID == testSelf })
	}
	slot, found := uint16(0), false
	for s := 0; s < storage.SlotCount && !found; s++ {
		if !selfIn(tOld.Copies(uint16(s), 1)) && selfIn(tNew.Copies(uint16(s), 1)) {
			slot, found = uint16(s), true
		}
	}
	if !found {
		t.Fatal("no slot is out of the joiner's set in the older state and in it in the live one")
	}
	kv := openKV(t, t.TempDir())
	t.Cleanup(func() { _ = kv.Close() })
	putRecord(t, kv, slot, readyRecord(cluster.Position{Epoch: 1, Seq: 7}))
	store := &snapshotHookStore{Store: kv}
	g := newRigOn(t, kv, store, older, testSelf, true)
	if err := g.rec.LoadRecords(); err != nil {
		t.Fatalf("LoadRecords: %v", err)
	}
	store.onSnapshot = func() { g.state = live }
	if err := g.rec.ResumeJoining(t.Context()); err != nil {
		t.Fatalf("ResumeJoining: %v", err)
	}
	g.rec.mu.Lock()
	owed := len(g.rec.resetOwed)
	g.rec.mu.Unlock()
	if owed != 1 {
		t.Fatalf("the stale resetting pass recorded %d debts, want 1", owed)
	}
	g.state = dropped
	if err := g.rec.OnStateSeq(t.Context(), dropped); err != nil {
		t.Fatalf("the pass over the state without the database: %v", err)
	}
	g.rec.mu.Lock()
	owed = len(g.rec.resetOwed)
	g.rec.mu.Unlock()
	if owed != 0 {
		t.Fatalf("%d reset debts remain after the database was dropped, want 0", owed)
	}
}
