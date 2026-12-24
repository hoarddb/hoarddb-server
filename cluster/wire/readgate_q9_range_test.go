package wire

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
)

// q9FullMask is every slot of the table.
func q9FullMask() *cluster.SlotMask {
	var full cluster.SlotMask
	for slot := uint16(0); slot < storage.SlotCount; slot++ {
		full.Set(slot)
	}
	return &full
}

// BenchmarkAdmitMaskPerSlotReference is the full-mask scan answered by the earlier per-slot
// loop, so one run on one machine prints the before next to BenchmarkAdmitMaskFullMask's after.
func BenchmarkAdmitMaskPerSlotReference(b *testing.B) {
	board := q9NewBoard(b, 1)
	gate := board.gate(nil, nil)
	full := q9FullMask()
	b.ReportAllocs()
	b.ResetTimer()
	for b.Loop() {
		if _, err := q9PerSlotMask(gate, testDB, testBucket, full); err != nil {
			b.Fatalf("per-slot loop: %v", err)
		}
	}
}

// q9MaxAllocsPerScan bounds what a clean full-mask scan may allocate. Before range admission
// it was one ReadRequest, verdict and evaluation per slot, 8,192 allocations; admitting per
// owned range costs a handful per scan, never a number that grows with the slots.
const q9MaxAllocsPerScan = 64

func TestAdmitMaskCleanScanAllocationsDoNotGrowWithSlots(t *testing.T) {
	board := q9NewBoard(t, 1)
	gate := board.gate(nil, nil)
	full := q9FullMask()
	allocs := testing.AllocsPerRun(5, func() {
		if err := gate.AdmitMask(context.Background(), testDB, testBucket, full); err != nil {
			t.Fatalf("AdmitMask: %v", err)
		}
	})
	if allocs > q9MaxAllocsPerScan {
		t.Fatalf("a clean full-mask scan allocated %.0f times, want at most %d: AdmitMask still admits slot by slot", allocs, q9MaxAllocsPerScan)
	}
}

// TestAdmitMaskRefusesAHoldSetBeforeTheScanReachesTheSlot replaces a flipper that held and
// released one owned slot: either answer (admitted, or that slot's refusal) was allowed, so a
// scan that cleared the slot without asking passed whenever the flip happened to be open. The
// hold is now set once, for good, while the scan is between the run's first slot and the held
// one, and the scan must refuse with the per-slot loop's own refusal for that slot. A slot in
// the interior of the run is what makes the wrong clear visible: confirmRun admits the run's
// last slot again, so a wrong clear of that one is caught by the admission rather than by this
// test.
func TestAdmitMaskRefusesAHoldSetBeforeTheScanReachesTheSlot(t *testing.T) {
	board := q9NewBoard(t, 3)
	run := board.consecutiveOwned(3)
	held := run[1]
	mask := board.maskOf(run...)
	gate := board.gate(nil, nil)

	set := make(chan struct{})
	var flipper sync.WaitGroup
	flipper.Add(1)
	go func() {
		defer flipper.Done()
		board.hold(held, flagReplayed|flagStopProved|flagSending, "n2")
		close(set)
	}()
	// The scan reads the run's first slot and then waits here, before the run's next slot is
	// read, until the hold is in place. Both calls run in the scan's own goroutine, so the
	// handshake is ordered by the channel and needs no sleep.
	board.fx.topo.onTarget(func() {
		board.fx.topo.onTarget(nil)
		<-set
	})
	err := gate.AdmitMask(context.Background(), testDB, testBucket, mask)
	flipper.Wait()

	wantSlot, wantErr := q9PerSlotMask(gate, testDB, testBucket, mask)
	if wantSlot != held || !strings.Contains(wantErr.Error(), handoffHoldCause) {
		t.Fatalf("the case no longer holds: the per-slot loop refuses slot %d with %v, want slot %d for %q", wantSlot, wantErr, held, handoffHoldCause)
	}
	q9SameRefusal(t, wantSlot, wantErr, err)
}

// q9ScriptedTopology is the fixture's committed state with a hook on each Committed read, so a
// test can move the epoch in the middle of a scan, as a membership change committed under one
// does.
type q9ScriptedTopology struct {
	*fakeTopology
	mu      sync.Mutex
	onEpoch func()
}

// Committed implements Topology.
func (s *q9ScriptedTopology) Committed() uint64 {
	s.mu.Lock()
	hook := s.onEpoch
	s.mu.Unlock()
	if hook != nil {
		hook()
	}
	return s.fakeTopology.Committed()
}

// whenEpoch runs hook at each Committed read; nil stops it.
func (s *q9ScriptedTopology) whenEpoch(hook func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.onEpoch = hook
}

// TestAdmitMaskFallsBackWhenTheEpochMovesMidRun: the run was cleared on one committed epoch, and
// the epoch moving under it means the pair set may have been published by the change, so the run
// must be admitted slot by slot. The hold the change publishes is then refused by the slot that
// carries it, as the per-slot loop refuses it. Without the epoch check in confirmRun the scan
// admits the whole mask.
func TestAdmitMaskFallsBackWhenTheEpochMovesMidRun(t *testing.T) {
	board := q9NewBoard(t, 3)
	run := board.consecutiveOwned(3)
	mask := board.maskOf(run...)
	topo := &q9ScriptedTopology{fakeTopology: board.fx.topo}
	gate := board.gateOver(topo, nil, nil)
	moved := false
	topo.whenEpoch(func() {
		if !calledFrom("confirmRun") {
			return
		}
		topo.whenEpoch(nil)
		moved = true
		board.fx.topo.setCommitted(testEpoch + 1)
		board.hold(run[1], flagReplayed|flagStopProved|flagSending, "n2")
	})
	err := gate.AdmitMask(context.Background(), testDB, testBucket, mask)
	if !moved {
		t.Fatalf("the epoch never moved inside the scan: confirmRun did not read the committed epoch after the run was cleared")
	}
	want := gate.holdRefusal(ReadRequest{Slot: run[1], DBID: testDB, BucketID: testBucket, ID: "(any document of the slot)", Hop: 1}, handoffHoldCause)
	q9SameRefusal(t, run[1], want, err)
}

// TestAdmitMaskFallsBackWhenTheTableMovesMidRun is the epoch case for the slot table pointer: a
// table replaced under the run moved ownership rows, so every slot of the run is looked at again
// rather than cleared on the rows the run read.
func TestAdmitMaskFallsBackWhenTheTableMovesMidRun(t *testing.T) {
	board := q9NewBoard(t, 3)
	run := board.consecutiveOwned(3)
	mask := board.maskOf(run...)
	gate := board.gate(nil, nil)
	moved := false
	board.fx.topo.onTable(func() {
		if !calledFrom("confirmRun") {
			return
		}
		board.fx.topo.onTable(nil)
		moved = true
		board.fx.topo.table = cluster.BuildTable(cluster.ClusterState{Epoch: int64(testEpoch), Members: testMembers("n1", "n2", "n3")})
		board.hold(run[1], flagReplayed|flagStopProved|flagSending, "n2")
	})
	err := gate.AdmitMask(context.Background(), testDB, testBucket, mask)
	if !moved {
		t.Fatalf("the table never moved inside the scan: confirmRun did not read the table pointer after the run was cleared")
	}
	want := gate.holdRefusal(ReadRequest{Slot: run[1], DBID: testDB, BucketID: testBucket, ID: "(any document of the slot)", Hop: 1}, handoffHoldCause)
	q9SameRefusal(t, run[1], want, err)
}

// TestAdmitMaskConfirmRunAdmitsTheRunsLastSlot: the run's last slot is admitted after the run was
// cleared, so slot-independent state that changed inside the run (here the lease lapses on the
// second serve check of the scan) refuses there and the run goes back to being admitted slot by
// slot, whose first refusal is the same lapse. Without that last admission, or without confirmRun
// at all, the scan admits slots the per-slot loop refuses.
func TestAdmitMaskConfirmRunAdmitsTheRunsLastSlot(t *testing.T) {
	board := q9NewBoard(t, 3)
	mask := board.maskOf(board.consecutiveOwned(3)...)
	gate := board.gate(nil, nil)
	valid := machine.LeaseDecision{Valid: true}
	lapsed := machine.LeaseDecision{Refusal: cluster.CodeLeaseLapsed, Cause: machine.LapseTickGap, LapsedAt: 400 * time.Millisecond}
	board.fx.lease.decision.Store(&valid)
	board.fx.lease.afterFirst.Store(&lapsed)
	err := gate.AdmitMask(context.Background(), testDB, testBucket, mask)
	if code := q9Code(err); code != cluster.CodeLeaseLapsed {
		t.Fatalf("AdmitMask answers %v, want the lease lapse the run's last slot meets: a run is cleared only after its last slot was admitted", err)
	}
}
