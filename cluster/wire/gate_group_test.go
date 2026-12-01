package wire

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
)

// gateSyncStore is the reconciler's store with every durability point counted: a synced
// commit and an explicit Sync each cost the disk one sync. dirty is true while the store
// holds a commit no sync has covered yet.
type gateSyncStore struct {
	kv *storage.BadgerKV

	mu    sync.Mutex
	syncs int
	dirty bool
}

func (s *gateSyncStore) NewSnapshot() storage.KVSnapshot { return s.kv.NewSnapshot() }

func (s *gateSyncStore) NewBatch() storage.KVBatch {
	return &gateSyncBatch{KVBatch: s.kv.NewBatch(), store: s}
}

func (s *gateSyncStore) Sync() error {
	if err := s.kv.Sync(); err != nil {
		return err
	}
	s.synced()
	return nil
}

func (s *gateSyncStore) synced() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.syncs++
	s.dirty = false
}

func (s *gateSyncStore) read() (syncs int, dirty bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.syncs, s.dirty
}

type gateSyncBatch struct {
	storage.KVBatch
	store *gateSyncStore
}

func (b *gateSyncBatch) Commit(sync bool) error {
	if err := b.KVBatch.Commit(sync); err != nil {
		return err
	}
	if sync {
		b.store.synced()
		return nil
	}
	b.store.mu.Lock()
	b.store.dirty = true
	b.store.mu.Unlock()
	return nil
}

// gateGroup is a booted node that holds retired copies of many outside slots, on a store that
// counts its syncs.
type gateGroup struct {
	rig   *rig
	kv    *storage.BadgerKV
	store *gateSyncStore
	slots []uint16
	fence cluster.Position
}

func newGateGroup(t *testing.T, pairs int) *gateGroup {
	t.Helper()
	st := threeNodes(t)
	kv := openKV(t, t.TempDir())
	t.Cleanup(func() {
		if err := kv.Close(); err != nil {
			t.Error(err)
		}
	})
	fence := cluster.Position{Epoch: uint64(st.Epoch), Seq: 30}
	table := reconcilePlacingTable(st, testSelf)
	var slots []uint16
	for slot := uint16(0); slot < storage.SlotCount && len(slots) < pairs; slot++ {
		if slices.ContainsFunc(table.Copies(slot, 2), func(m cluster.Member) bool { return m.ID == testSelf }) {
			continue
		}
		rec := retiredRecord()
		rec.Applied = fence
		putRecord(t, kv, slot, rec)
		putFence(t, kv, slot, fence)
		slots = append(slots, slot)
	}
	if len(slots) != pairs {
		t.Fatalf("found %d slots outside the copy set of %s, want %d", len(slots), testSelf, pairs)
	}
	store := &gateSyncStore{kv: kv}
	g := newRigOn(t, kv, store, st, testSelf, true)
	g.boot(t)
	return &gateGroup{rig: g, kv: kv, store: store, slots: slots, fence: fence}
}

// deps wires the gate to the group: every copy answers ready at the fence, onDelete runs in
// place of the range delete, and the RETIREs go to a reporter that sends them nowhere.
func (gg *gateGroup) deps(clock *gateClock, onDelete func(reconcileKey), errs *[]error) gateDeps {
	return gateDeps{
		Self:      testSelf,
		Recon:     gg.rig.rec,
		Committed: func() cluster.ClusterState { return gg.rig.state },
		Epoch:     func() uint64 { return uint64(gg.rig.state.Epoch) },
		Ask: func(_ context.Context, _ string, q PositionQuery) (PositionReply, error) {
			return PositionReply{Slot: q.Slot, DB: q.DB, State: PositionStateReady, AppliedPos: gg.fence}, nil
		},
		Delete: func(_ context.Context, key reconcileKey) error {
			onDelete(key)
			return nil
		},
		Sync:  gg.store.Sync,
		Queue: func(uint16, uint64) {},
		Report: newSeedReporter(seedReportDeps{
			Self:      testSelf,
			Committed: func() cluster.ClusterState { return gg.rig.state },
			Record: func(slot uint16, db uint64) (uint8, bool) {
				rec, ok := gg.rig.rec.Record(slot, db)
				return rec.State, ok
			},
			Records: gg.rig.rec.Records,
			Send:    func(context.Context, byte, []byte) error { return nil },
			OnError: func(error) {},
			Now:     clock.Now,
		}),
		OnError: func(err error) { *errs = append(*errs, err) },
	}
}

// TestRetiringManyPairsCostsAFewStoreSyncsNotThreeEach is the constant BUG-0901 measured: a
// join takes about a third of every old node's pairs away, and each retired pair cost three
// store syncs (the retiring record, the deleted record, the record's removal), about 17 ms
// each on a test VM, so a node retired ten pairs a second. The steps of a group of pairs
// share their syncs: the count no longer grows with the pairs.
func TestRetiringManyPairsCostsAFewStoreSyncsNotThreeEach(t *testing.T) {
	const pairs = 40
	gg := newGateGroup(t, pairs)
	clock := &gateClock{now: time.Unix(1_700_000_000, 0)}
	var errs []error
	deleted := 0
	deps := gg.deps(clock, func(reconcileKey) { deleted++ }, &errs)
	gate := newGateDriver(deps)
	before, _ := gg.store.read()
	if err := gate.Pass(t.Context()); err != nil {
		t.Fatalf("Pass: %v", err)
	}
	if deleted != pairs {
		t.Fatalf("the gate deleted %d ranges, want %d (errors: %v)", deleted, pairs, errs)
	}
	clock.advance(reportInterval)
	deps.Report.Flush(t.Context())
	if err := gate.Pass(t.Context()); err != nil {
		t.Fatalf("Pass after the RETIRE committed: %v", err)
	}
	for _, slot := range gg.slots {
		if rec, held := diskRecord(t, gg.kv, slot); held {
			t.Fatalf("slot %d still has a record on disk after its RETIRE committed: %+v (errors: %v)", slot, rec, errs)
		}
	}
	after, dirty := gg.store.read()
	if dirty {
		t.Error("the passes left a record write that no sync covers")
	}
	// One group: the retiring records, the deleted records, the removals. Twice that leaves
	// room for a second group and nothing near the 3 per pair it replaces.
	if spent := after - before; spent > 6 {
		t.Fatalf("retiring %d pairs cost %d store syncs (%.1f per pair), want at most 6 in all", pairs, spent, float64(spent)/pairs)
	}
}

// TestEveryRetiringRecordOfAGroupIsSyncedBeforeItsFirstDelete: sharing a sync must not move it
// behind the delete. When a range delete starts, the record that makes the range untrusted is
// retiring in the store and a sync has covered it, for every pair of the group.
// [BREAK: drop the sync between the group's RetireStarted feeds and its deletes]
func TestEveryRetiringRecordOfAGroupIsSyncedBeforeItsFirstDelete(t *testing.T) {
	const pairs = 12
	gg := newGateGroup(t, pairs)
	var errs []error
	deleted := 0
	onDelete := func(key reconcileKey) {
		deleted++
		rec, held := diskRecord(t, gg.kv, key.slot)
		if !held || rec.State != machine.SeedRetiring {
			t.Errorf("slot %d: the record in the store is %+v when its delete starts, want retiring", key.slot, rec)
		}
		if _, dirty := gg.store.read(); dirty {
			t.Errorf("slot %d: its delete starts while the store holds a write no sync has covered", key.slot)
		}
	}
	gate := newGateDriver(gg.deps(&gateClock{now: time.Unix(1_700_000_000, 0)}, onDelete, &errs))
	if err := gate.Pass(t.Context()); err != nil {
		t.Fatalf("Pass: %v", err)
	}
	if deleted != pairs {
		t.Fatalf("the gate deleted %d ranges, want %d (errors: %v)", deleted, pairs, errs)
	}
}

// TestAFailedSyncOfTheRetiringRecordsDeletesNothingUntilALaterSyncCoversThem: the retiring
// records of a group are written without a sync, so when the sync that should cover them
// fails, memory says retiring and the disk may not. Nothing is deleted then, and the pass
// that finds the pairs retiring syncs first, before its first delete.
// [BREAK: delete a pair found retiring without the group's sync]
func TestAFailedSyncOfTheRetiringRecordsDeletesNothingUntilALaterSyncCoversThem(t *testing.T) {
	const pairs = 8
	gg := newGateGroup(t, pairs)
	var errs []error
	deleted := 0
	onDelete := func(key reconcileKey) {
		deleted++
		if _, dirty := gg.store.read(); dirty {
			t.Errorf("slot %d: its delete starts while the store holds a write no sync has covered", key.slot)
		}
	}
	deps := gg.deps(&gateClock{now: time.Unix(1_700_000_000, 0)}, onDelete, &errs)
	diskFull := errors.New("the disk is full")
	failing := true
	deps.Sync = func() error {
		if failing {
			return diskFull
		}
		return gg.store.Sync()
	}
	gate := newGateDriver(deps)
	if err := gate.Pass(t.Context()); err != nil {
		t.Fatalf("Pass: %v", err)
	}
	if deleted != 0 {
		t.Fatalf("the gate deleted %d ranges although the sync of their retiring records failed, want none", deleted)
	}
	if len(errs) != 1 || !errors.Is(errs[0], diskFull) {
		t.Fatalf("the failed sync reported %v, want the one error it returned", errs)
	}
	failing = false
	if err := gate.Pass(t.Context()); err != nil {
		t.Fatalf("Pass after the disk recovered: %v", err)
	}
	if deleted != pairs {
		t.Fatalf("the gate deleted %d ranges once the sync worked, want %d (errors: %v)", deleted, pairs, errs)
	}
}

// TestAGatePassRanksTheCommittedStateOnceNotOncePerPair (BUG-0980 part C): the copy set of
// every retired pair of a pass is read from the same committed state, and the pass ranked that
// state into a placement table again for each pair: 16,384 slots sorted per question, an eighth
// of an old member's CPU while a join's pairs waited at the gate. One table serves the pass,
// and the pairs are asked and retired as before.
// [BREAK: build the table in askPair, per pair]
func TestAGatePassRanksTheCommittedStateOnceNotOncePerPair(t *testing.T) {
	const pairs = 40
	gg := newGateGroup(t, pairs)
	var errs []error
	deleted := 0
	gate := newGateDriver(gg.deps(&gateClock{now: time.Unix(1_700_000_000, 0)}, func(reconcileKey) { deleted++ }, &errs))
	ranked := 0
	gate.placing = func(state cluster.ClusterState, self string) *cluster.SlotTable {
		ranked++
		return reconcilePlacingTable(state, self)
	}
	if err := gate.Pass(t.Context()); err != nil {
		t.Fatalf("Pass: %v", err)
	}
	if deleted != pairs {
		t.Fatalf("the gate deleted %d ranges, want %d (errors: %v)", deleted, pairs, errs)
	}
	if ranked != 1 {
		t.Fatalf("a pass over %d retired pairs ranked the committed state %d times, want once", pairs, ranked)
	}
	// A pass with no retired pair left to ask needs no table at all.
	ranked = 0
	if err := gate.Pass(t.Context()); err != nil {
		t.Fatalf("the second Pass: %v", err)
	}
	if ranked != 0 {
		t.Fatalf("a pass with no retired pair ranked the committed state %d times, want 0", ranked)
	}
}
