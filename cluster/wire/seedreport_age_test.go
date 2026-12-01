package wire

import (
	"context"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// seedingRun is a node seeding one new database the way the BUG-0899 probe measured it on a
// slow disk: its pairs turn ready in an even stream over four seconds, the reporter runs one
// pass per reportTick as Run does, and every SEEDED commits at once, so the next pass sees
// the bits it carried as committed.
type seedingRun struct {
	seeded  int                      // SEEDED commands sent
	readyAt map[uint16]time.Time     // when each pair turned ready
	delay   map[uint16]time.Duration // how long each bit waited for the SEEDED that carried it
}

func runSeeding(t *testing.T, pairs int, over time.Duration) seedingRun {
	t.Helper()
	const db = 1
	w := newReportWorld(db)
	r := w.reporter()
	run := seedingRun{readyAt: make(map[uint16]time.Time), delay: make(map[uint16]time.Duration)}
	ticks := int(over / reportTick)
	perTick := (pairs + ticks - 1) / ticks
	next, committed := 0, 0
	for tick := 0; len(run.delay) < pairs; tick++ {
		if tick > ticks+int(4*reportInterval/reportTick) {
			t.Fatalf("after %d passes %d of %d bits are reported; the reporter stopped sending", tick, len(run.delay), pairs)
		}
		now := r.deps.Now()
		for range perTick {
			if next == pairs {
				break
			}
			slot := uint16(next)
			w.setRecord(db, slot, machine.SeedReady)
			run.readyAt[slot] = now
			next++
		}
		r.Reconcile()
		r.Flush(context.Background())
		sent := w.proposals(cluster.CommandSeeded)
		for _, send := range sent[committed:] {
			for _, slot := range setSlots(t, send.bits) {
				if _, again := run.delay[slot]; again {
					t.Fatalf("slot %d was reported twice", slot)
				}
				run.delay[slot] = now.Sub(run.readyAt[slot])
				w.setCommittedBit(t, db, slot)
			}
		}
		committed = len(sent)
		w.advance(reportTick)
	}
	run.seeded = committed
	return run
}

// TestSeedingANewDatabaseCommitsAFewSeededNotOneEveryPass is BUG-0899's burst: after a
// create database the SEEDED reports were the only thing filling the Raft log, 33 to 40
// per node in four seconds on a slow disk, because a database was due at the first pass
// that found 64 bits pending, and a seeding node finds that many at every pass. Each one
// is a log append the lease rounds wait behind. A database is now due by the age of its
// oldest bit alone, so a node sends at most one SEEDED per database per reportInterval.
// [BREAK: make a database due again once reportDueSlots bits are pending]
func TestSeedingANewDatabaseCommitsAFewSeededNotOneEveryPass(t *testing.T) {
	const over = 4 * time.Second
	// A node of three at replication factor 2 holds about two thirds of the slots.
	run := runSeeding(t, 5440, over)
	want := int(over/reportInterval) + 1
	if run.seeded > want {
		t.Fatalf("seeding 5440 pairs over %v sent %d SEEDED commands, want at most %d: one per database per %v",
			over, run.seeded, want, reportInterval)
	}
}

// TestNoSeedBitWaitsLongerThanTheBoundForItsReport: batching by age must not make a bit
// later than it could be before the change. The bound was a 2 s age checked at every
// 250 ms pass; a bit now waits at most reportInterval and one pass, which stays inside it.
// [BREAK: set reportInterval to 2 s]
func TestNoSeedBitWaitsLongerThanTheBoundForItsReport(t *testing.T) {
	const bound = 2 * time.Second
	if reportInterval+reportTick > bound {
		t.Fatalf("a bit can wait reportInterval %v and one pass %v, more than the %v it could wait before", reportInterval, reportTick, bound)
	}
	run := runSeeding(t, 5440, 4*time.Second)
	for slot, waited := range run.delay {
		if waited > reportInterval+reportTick {
			t.Fatalf("slot %d turned ready at %v and was reported %v later, past the bound %v",
				slot, run.readyAt[slot].Format(time.StampMilli), waited, reportInterval+reportTick)
		}
	}
}
