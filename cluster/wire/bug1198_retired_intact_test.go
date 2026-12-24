package wire

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/transport"
)

// retiredWhole is a node that held a ready copy of a pair at RF 2 and retired it, range whole, when
// the database went to RF 1 inside one epoch: the reconciler's own retire, not a hand-written record.
type retiredWhole struct {
	kv      *storage.BadgerKV
	st      cluster.ClusterState // RF 2: the node is a copy
	shrunk  cluster.ClusterState // RF 1: the node is out of the copy set
	slot    uint16
	applied cluster.Position
	first   *rig
}

func newRetiredWhole(t *testing.T, version uint8) *retiredWhole {
	t.Helper()
	rw := &retiredWhole{st: threeNodes(t)}
	rw.slot = findSlots(t, rw.st).copyOnly
	rw.shrunk = rw.st
	alterRF(t, &rw.shrunk, 1)
	rw.applied = cluster.Position{Epoch: uint64(rw.st.Epoch), Seq: 7}
	rw.kv = openKV(t, t.TempDir())
	t.Cleanup(func() { _ = rw.kv.Close() })
	putRecord(t, rw.kv, rw.slot, readyRecord(rw.applied))
	rw.first = newRig(t, rw.kv, rw.st, testSelf, true)
	rw.first.version = version
	rw.first.boot(t)
	if err := rw.first.rec.OnStateSeq(t.Context(), rw.shrunk); err != nil {
		t.Fatal(err)
	}
	if !rw.first.rec.RetiredIntact(rw.slot, reconDB) {
		t.Fatalf("SCENARIO NOT REACHED: the retire left slot %d with RetiredIntact false in the process that retired it", rw.slot)
	}
	return rw
}

// finishDelete runs the gate to the end in the first process: the other copy covers the fence, the
// delete starts and finishes. The record is retired again, with its range gone.
func (rw *retiredWhole) finishDelete(t *testing.T) {
	t.Helper()
	acts := rw.first.sink.of(rw.slot)
	if len(acts) == 0 || len(acts[len(acts)-1].Waiting) != 1 {
		t.Fatalf("SCENARIO NOT REACHED: the retire pass answered %+v, want one member awaited", acts)
	}
	covers := machine.PositionReplied{Node: acts[len(acts)-1].Waiting[0], Epoch: uint64(rw.shrunk.Epoch), State: machine.SlotReady, Applied: rw.applied}
	for _, ev := range []machine.SlotEvent{covers, machine.RetireStarted{Fence: rw.applied}, machine.RetireDeleted{}} {
		if _, err := rw.first.rec.Feed(rw.slot, reconDB, ev); err != nil {
			t.Fatalf("feeding %T: %v", ev, err)
		}
	}
	// Only the state is the scenario's precondition: whether the bit is gone is what the caller's
	// test asserts, after the restart.
	if rec, _ := diskRecord(t, rw.kv, rw.slot); rec.State != machine.SeedRetired {
		t.Fatalf("SCENARIO NOT REACHED: after the delete the record is %+v, want retired", rec)
	}
}

// reboot opens a second reconciler on the same store at RF 1, as a restart does.
func (rw *retiredWhole) reboot(t *testing.T, version uint8) *rig {
	t.Helper()
	g := newRig(t, rw.kv, rw.shrunk, testSelf, true)
	g.version = version
	g.boot(t)
	return g
}

// askAsTheOwner asks a seed source that reads its record of the pair from g for a seed, as the pair's
// owner, with this node outside the copy set.
func askAsTheOwner(t *testing.T, g *rig, slot uint16) *t2Rig {
	t.Helper()
	rec, found := g.rec.Record(slot, reconDB)
	if !found {
		t.Fatalf("the rebooted node holds no record of slot %d", slot)
	}
	source := newT2Rig(t, SeedOptions{})
	source.writes(3)
	source.set(func(r *t2Rig) {
		r.state, r.intact, r.holds, r.owner = machine.SlotState(rec.State), g.rec.RetiredIntact(slot, reconDB), false, "n2"
	})
	return source
}

// TestARestartedRetiredHolderStillSeedsTheOwnerOfASlotItHoldsWhole: a node retired a pair with its
// range whole and restarted. The record it reloads says the range is whole, so it still serves the
// pair's owner a seed, cut at what it holds (BUG-1198).
// [BREAK: drop the RestoreRetiredIntact call from reconcileSlotFrom]
func TestARestartedRetiredHolderStillSeedsTheOwnerOfASlotItHoldsWhole(t *testing.T) {
	rw := newRetiredWhole(t, cluster.StateLevel)
	rebooted := rw.reboot(t, cluster.StateLevel)
	if !rebooted.rec.RetiredIntact(rw.slot, reconDB) {
		t.Fatalf("after the restart slot %d reads RetiredIntact false: the whole range is refused as a source", rw.slot)
	}
	source := askAsTheOwner(t, rebooted, rw.slot)
	accept := source.mustAccept(source.register("n2", t2ID(1), 0, nil))
	if accept.Cut == (transport.SeedPosition{}) {
		t.Fatalf("SEED_ACCEPT names cut %v, want the retired holder's position", accept.Cut)
	}
}

// TestARestartedRetiredHolderThatDeletedItsRangeRefusesToSeed: a node whose gate finished the delete
// of a retired pair, then restarted, holds no copy, so it refuses the owner's seed: outside the copy
// set as a node that holds nothing (reason 3), back in it as a record that is not current (reason 4).
// Passes before the fix too.
// [BREAK: remove both clears of intact in the slot machine (delete-start/gate-passed and
// deleted/finished-out-of-target)]
func TestARestartedRetiredHolderThatDeletedItsRangeRefusesToSeed(t *testing.T) {
	rw := newRetiredWhole(t, cluster.StateLevel)
	rw.finishDelete(t)
	rebooted := rw.reboot(t, cluster.StateLevel)
	if rebooted.rec.RetiredIntact(rw.slot, reconDB) {
		t.Fatalf("after the delete and a restart slot %d reads RetiredIntact true", rw.slot)
	}
	for _, tc := range []struct {
		holds bool
		want  byte
	}{{false, seedRefusedNotHolder}, {true, seedRefusedNotCurrent}} {
		source := askAsTheOwner(t, rebooted, rw.slot)
		source.set(func(r *t2Rig) { r.holds = tc.holds })
		if reason := source.refusedReason(source.register("n2", t2ID(1), 0, nil)); reason != tc.want {
			t.Errorf("in the copy set %v: SEED_REFUSED reason %d, want %d", tc.holds, reason, tc.want)
		}
	}
}

// TestTheRetiredIntactBitIsNotWrittenBelowClusterVersion8: the bit is a local format the release
// before cannot read, so it is written only from cluster version 8. Below it, and with no version
// reader, the retire writes flags 0 and a restart reads the range as not whole, as before. A bit
// already on disk survives a moment in which the node reads a lower version (a replica still
// applying the finalize). [BREAK: drop the version gate in persistTo (the version 7 and nil arms)]
// [BREAK: drop "|| p.disk.RetiredIntact" in persistTo (the last arm)]
func TestTheRetiredIntactBitIsNotWrittenBelowClusterVersion8(t *testing.T) {
	for _, tc := range []struct {
		name    string
		version uint8
		noRead  bool
		want    bool
	}{
		{"cluster version 7", 7, false, false},
		{"cluster version 8", 8, false, true},
		{"no version reader", 8, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rw := &retiredWhole{st: threeNodes(t)}
			rw.slot = findSlots(t, rw.st).copyOnly
			rw.shrunk = rw.st
			alterRF(t, &rw.shrunk, 1)
			rw.applied = cluster.Position{Epoch: uint64(rw.st.Epoch), Seq: 7}
			rw.kv = openKV(t, t.TempDir())
			t.Cleanup(func() { _ = rw.kv.Close() })
			putRecord(t, rw.kv, rw.slot, readyRecord(rw.applied))
			g := newRig(t, rw.kv, rw.st, testSelf, true)
			g.version = tc.version
			if tc.noRead {
				g.rec.cfg.ClusterVersion = nil
			}
			g.boot(t)
			if err := g.rec.OnStateSeq(t.Context(), rw.shrunk); err != nil {
				t.Fatal(err)
			}
			rec, _ := diskRecord(t, rw.kv, rw.slot)
			if rec.State != machine.SeedRetired || rec.RetiredIntact != tc.want {
				t.Fatalf("the retire wrote %+v, want retired with the bit %v", rec, tc.want)
			}
			if got := rw.reboot(t, tc.version).rec.RetiredIntact(rw.slot, reconDB); got != tc.want {
				t.Fatalf("after a restart RetiredIntact = %v, want %v", got, tc.want)
			}
		})
	}
	t.Run("a bit on disk survives a lower reading", func(t *testing.T) {
		rw := newRetiredWhole(t, 8)
		rw.reboot(t, 7)
		if rec, _ := diskRecord(t, rw.kv, rw.slot); !rec.RetiredIntact {
			t.Fatalf("a node reading cluster version 7 cleared the bit: the record is %+v", rec)
		}
	})
}

// TestAnRFChangeKeepsTheRetiredIntactFact: an RF change moves state_seq and not the epoch, and the
// reconciler reloads the machine from the record when a same-epoch view names another copy set. A
// retired record whose range is whole must still read whole after it, at cluster version 7 (where
// nothing on disk carries the fact) as at 8. The node is the third copy at RF 3: RF 2 retires it,
// RF 1 then changes the copy set it is out of.
// [BREAK: drop "whole ||" from the reload in reconcilePair (the version 7 arm)]
func TestAnRFChangeKeepsTheRetiredIntactFact(t *testing.T) {
	for _, version := range []uint8{7, 8} {
		t.Run(fmt.Sprintf("cluster version %d", version), func(t *testing.T) {
			three := threeNodes(t)
			alterRF(t, &three, 3)
			two := three
			alterRF(t, &two, 2)
			one := two
			alterRF(t, &one, 1)
			table := reconcilePlacingTable(three, testSelf)
			slot, found := uint16(0), false
			for s := uint16(0); s < storage.SlotCount && !found; s++ {
				isSelf := func(m cluster.Member) bool { return m.ID == testSelf }
				if slices.ContainsFunc(table.Copies(s, 3), isSelf) && !slices.ContainsFunc(table.Copies(s, 2), isSelf) {
					slot, found = s, true
				}
			}
			if !found {
				t.Fatal("SCENARIO NOT REACHED: no slot where this node is the third copy")
			}
			kv := openKV(t, t.TempDir())
			t.Cleanup(func() { _ = kv.Close() })
			putRecord(t, kv, slot, readyRecord(cluster.Position{Epoch: uint64(three.Epoch), Seq: 7}))
			g := newRig(t, kv, three, testSelf, true)
			g.version = version
			g.boot(t)
			if err := g.rec.OnStateSeq(t.Context(), two); err != nil {
				t.Fatal(err)
			}
			if !g.rec.RetiredIntact(slot, reconDB) {
				t.Fatalf("SCENARIO NOT REACHED: RF 3 to 2 left slot %d with RetiredIntact false", slot)
			}
			if err := g.rec.OnStateSeq(t.Context(), one); err != nil {
				t.Fatal(err)
			}
			if rec, _ := diskRecord(t, kv, slot); rec.State != machine.SeedRetired {
				t.Fatalf("SCENARIO NOT REACHED: after RF 2 to 1 the record is %+v, want retired", rec)
			}
			if !g.rec.RetiredIntact(slot, reconDB) {
				t.Fatalf("after RF 2 to 1 inside the epoch slot %d reads RetiredIntact false: the reload dropped the fact", slot)
			}
		})
	}
}

// TestTheFirstPassAfterTheFinalizeWritesTheRetiredIntactBit: a pair retired with its range whole while
// the cluster ran version 7 keeps the fact in memory only. The first reconcile pass that reads version
// 8 writes the bit, so the holder keeps serving across a later restart (the CHANGELOG's "after the
// finalize"). Only a retire batch writing the bit would leave the record without it.
// [BREAK: persistTo writes the bit only when the record's state changes]
func TestTheFirstPassAfterTheFinalizeWritesTheRetiredIntactBit(t *testing.T) {
	rw := newRetiredWhole(t, 7)
	if rec, _ := diskRecord(t, rw.kv, rw.slot); rec.RetiredIntact {
		t.Fatalf("SCENARIO NOT REACHED: the retire at version 7 wrote the bit: %+v", rec)
	}
	rw.first.version = 8
	if err := rw.first.rec.OnStateSeq(t.Context(), rw.shrunk); err != nil {
		t.Fatal(err)
	}
	if rec, _ := diskRecord(t, rw.kv, rw.slot); rec.State != machine.SeedRetired || !rec.RetiredIntact {
		t.Fatalf("the first pass at version 8 left the record %+v, want retired with the bit", rec)
	}
	if !rw.reboot(t, 8).rec.RetiredIntact(rw.slot, reconDB) {
		t.Fatal("after the finalize and a restart the pair reads RetiredIntact false")
	}
}

// TestARetiredHolderThatCannotVouchForItsRangeSaysSo: a holder that retired the pair before cluster
// version 8 and restarted since has a whole range it cannot vouch for, so it refuses the owner's seed
// (reason 3, as a node outside the copy set). The text must not say it holds no copy, and must not send
// the owner, who is the one asking, to ask the owner.
// [BREAK: answer a retired record that is not known whole with the "holds no copy" text]
func TestARetiredHolderThatCannotVouchForItsRangeSaysSo(t *testing.T) {
	rw := newRetiredWhole(t, 7)
	rebooted := rw.reboot(t, 7)
	source := askAsTheOwner(t, rebooted, rw.slot)
	reply := source.register("n2", t2ID(1), 0, nil)
	if reason := source.refusedReason(reply); reason != seedRefusedNotHolder {
		t.Fatalf("SEED_REFUSED reason %d, want %d", reason, seedRefusedNotHolder)
	}
	detail := source.describe(reply)
	if strings.Contains(detail, "holds no copy") || strings.Contains(detail, "Ask the owner") || !strings.Contains(detail, "retired") {
		t.Fatalf("the refusal says %q; want it to name the retired record it cannot vouch for, not that it holds no copy", detail)
	}
}
