package wire

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/storage/kvfault"
)

// gateCrashKeys is how many data keys each retired pair holds.
const gateCrashKeys = 3

// gateCrash is a node whose retired pairs live on a store that can lose power: kvfault keeps
// what a sync covered and drops the rest.
type gateCrash struct {
	store *kvfault.Store
	st    cluster.ClusterState
	slots []uint16
	fence cluster.Position
}

func newGateCrash(t *testing.T, pairs int) *gateCrash {
	t.Helper()
	gc := &gateCrash{store: kvfault.New(), st: threeNodes(t)}
	gc.fence = cluster.Position{Epoch: uint64(gc.st.Epoch), Seq: 30}
	table := reconcilePlacingTable(gc.st, testSelf)
	batch := gc.store.NewBatch()
	for slot := uint16(0); slot < storage.SlotCount && len(gc.slots) < pairs; slot++ {
		if slices.ContainsFunc(table.Copies(slot, 2), func(m cluster.Member) bool { return m.ID == testSelf }) {
			continue
		}
		rec := retiredRecord()
		rec.Applied, rec.RetiredIntact = gc.fence, true // retired from ready, range whole (BUG-1198)
		sets := map[string][]byte{
			string(SeedRecordKey(slot, reconDB)):                             mustEncode(t, rec),
			string(reconcileFenceKey(reconcileKey{slot, reconDB}, gc.fence)): {},
		}
		for i := range gateCrashKeys {
			sets[string(gc.dataKey(slot, i))] = []byte("document")
		}
		for key, stored := range sets {
			if err := batch.Set([]byte(key), stored); err != nil {
				t.Fatal(err)
			}
		}
		gc.slots = append(gc.slots, slot)
	}
	if err := batch.Commit(true); err != nil {
		t.Fatal(err)
	}
	return gc
}

func (gc *gateCrash) dataKey(slot uint16, i int) []byte {
	return append(storage.PairPrefix(slot, reconDB), fmt.Sprintf("doc-%d", i)...)
}

// open boots a reconciler on the store as it is now, as a restart does.
func (gc *gateCrash) open(t *testing.T) *rig {
	t.Helper()
	g := newRigOn(t, nil, gc.store, gc.st, testSelf, true)
	g.boot(t)
	return g
}

// deleteRange deletes a pair's data keys without a sync, as Puller.deleteRangeUnsynced does.
func (gc *gateCrash) deleteRange(key reconcileKey) error {
	snap := gc.store.NewSnapshot()
	defer snap.Discard()
	prefix := storage.PairPrefix(key.slot, key.db)
	iter := snap.NewIterator(storage.IterOptions{Lower: prefix, Upper: storage.PrefixEnd(prefix)})
	defer iter.Close()
	batch := gc.store.NewBatch()
	for iter.Seek(prefix); iter.Valid(); iter.Next() {
		if err := batch.Delete(bytes.Clone(iter.Key())); err != nil {
			return err
		}
	}
	if err := iter.Err(); err != nil {
		return err
	}
	return batch.Commit(false)
}

// onDisk reads one pair's record state and how many of its data keys the store holds.
func (gc *gateCrash) onDisk(t *testing.T, slot uint16) (state uint8, held bool, keys int) {
	t.Helper()
	snap := gc.store.NewSnapshot()
	defer snap.Discard()
	raw, err := snap.Get(SeedRecordKey(slot, reconDB))
	switch {
	case errors.Is(err, storage.ErrKeyNotFound):
	case err != nil:
		t.Fatal(err)
	default:
		rec, err := DecodeSeedRecord(raw)
		if err != nil {
			t.Fatal(err)
		}
		state, held = rec.State, true
	}
	for i := range gateCrashKeys {
		if _, err := snap.Get(gc.dataKey(slot, i)); err == nil {
			keys++
		} else if !errors.Is(err, storage.ErrKeyNotFound) {
			t.Fatal(err)
		}
	}
	return state, held, keys
}

// gate wires a gate driver to g: every copy answers ready at the fence, the range deletes go
// to the store unsynced, and sync is the store sync the group shares.
func (gc *gateCrash) gate(g *rig, sync func() error, errs *[]error) *gateDriver {
	clock := &gateClock{now: time.Unix(1_700_000_000, 0)}
	return newGateDriver(gateDeps{
		Self:      testSelf,
		Recon:     g.rec,
		Committed: func() cluster.ClusterState { return g.state },
		Epoch:     func() uint64 { return uint64(g.state.Epoch) },
		Ask: func(_ context.Context, _ string, q PositionQuery) (PositionReply, error) {
			return PositionReply{Slot: q.Slot, DB: q.DB, State: PositionStateReady, AppliedPos: gc.fence}, nil
		},
		Delete: func(_ context.Context, key reconcileKey) error { return gc.deleteRange(key) },
		Sync:   sync,
		Queue:  func(uint16, uint64) {},
		Report: newSeedReporter(seedReportDeps{
			Self:      testSelf,
			Committed: func() cluster.ClusterState { return g.state },
			Record: func(slot uint16, db uint64) (uint8, bool) {
				rec, ok := g.rec.Record(slot, db)
				return rec.State, ok
			},
			Records: g.rec.Records,
			Send:    func(context.Context, byte, []byte) error { return nil },
			OnError: func(error) {},
			Now:     clock.Now,
		}),
		OnError: func(err error) { *errs = append(*errs, err) },
	})
}

// TestAPowerCutInsideARetireGroupLeavesEveryPairWhereItCouldBeAlone is the crash argument of
// BUG-0901's grouping, run: a group of pairs shares one store sync per step, and the power is
// cut at each of the three syncs, before it covers anything, and after the last. The design
// rule is that no key of a pair goes before its retiring record is durable and no RETIRE is
// noted before the pair's deletes are durable. So after the cut every pair is retired with
// its range whole, retiring (whole or empty), or retired with its range empty after its
// RETIRE was noted; never retired with keys missing and no retiring record. A restarted
// node then finishes every pair: every range empty, every RETIRE noted. The restarted node reads a
// pair's range as whole (RetiredIntact) exactly when it is retired with every key: never over a
// range a delete touched, and still for one no delete reached (BUG-1198).
// [BREAK: run the group's range deletes before the sync of its retiring records]
// [BREAK: persistTo keeps next.RetiredIntact as copied from p.disk]
func TestAPowerCutInsideARetireGroupLeavesEveryPairWhereItCouldBeAlone(t *testing.T) {
	const pairs = 10
	cases := []struct {
		name    string
		cutAt   int // the sync of the group that loses the power; 0 cuts after the group
		state   uint8
		keys    int
		noted   bool // the first run noted every RETIRE before the cut
		comment string
	}{
		{"cut at the sync of the retiring records", 1, machine.SeedRetired, gateCrashKeys, false, "nothing was durable"},
		{"cut at the sync of the range deletes", 2, machine.SeedRetiring, gateCrashKeys, false, "the retiring records were durable"},
		{"cut at the sync of the deleted records", 3, machine.SeedRetiring, 0, true, "the deletes were durable"},
		{"cut after the group", 0, machine.SeedRetired, 0, true, "every step was durable"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			gc := newGateCrash(t, pairs)
			first := gc.open(t)
			syncs, cut := 0, false
			powerCut := errors.New("the power went")
			var errs []error
			gate := gc.gate(first, func() error {
				if cut {
					return powerCut
				}
				syncs++
				if syncs == tc.cutAt {
					gc.store.PowerLoss()
					cut = true
					return powerCut
				}
				return gc.store.Sync()
			}, &errs)
			if err := gate.Pass(t.Context()); err != nil {
				t.Fatalf("Pass: %v", err)
			}
			if tc.cutAt == 0 {
				gc.store.PowerLoss()
			}
			if noted := len(gate.awaiting) == pairs; noted != tc.noted {
				t.Fatalf("%d of %d RETIREs noted before the cut, want all noted %v", len(gate.awaiting), pairs, tc.noted)
			}
			for _, slot := range gc.slots {
				state, held, keys := gc.onDisk(t, slot)
				if !held || state != tc.state || keys != tc.keys {
					t.Fatalf("slot %d after the cut: record held %v state %d, %d of %d keys; want state %d with %d keys (%s)",
						slot, held, state, keys, gateCrashKeys, tc.state, tc.keys, tc.comment)
				}
				if state == machine.SeedRetired && keys != 0 && keys != gateCrashKeys {
					t.Fatalf("slot %d is retired with %d of %d keys: a delete ran before its retiring record was durable", slot, keys, gateCrashKeys)
				}
			}

			restarted := gc.open(t)
			for _, slot := range gc.slots {
				state, _, keys := gc.onDisk(t, slot)
				want := state == machine.SeedRetired && keys == gateCrashKeys
				if got := restarted.rec.RetiredIntact(slot, reconDB); got != want {
					t.Fatalf("slot %d after the restart: state %d with %d of %d keys reads RetiredIntact %v, want %v (%s)",
						slot, state, keys, gateCrashKeys, got, want, tc.comment)
				}
			}
			var after []error
			again := gc.gate(restarted, gc.store.Sync, &after)
			for pass := 0; pass < 2 && len(again.awaiting) < pairs; pass++ {
				if err := again.Pass(t.Context()); err != nil {
					t.Fatalf("Pass after the restart: %v", err)
				}
			}
			if len(again.awaiting) != pairs {
				t.Fatalf("after the restart %d of %d RETIREs are noted (errors: %v)", len(again.awaiting), pairs, after)
			}
			gc.store.PowerLoss()
			for _, slot := range gc.slots {
				if _, _, keys := gc.onDisk(t, slot); keys != 0 {
					t.Fatalf("slot %d keeps %d keys after the restarted node finished, and a power cut", slot, keys)
				}
			}
		})
	}
}
