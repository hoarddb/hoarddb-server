package wire

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
)

// wantSnapshotEnded checks err is the refusal of a read through a pin that is no longer held, with
// every part in its text.
func wantSnapshotEnded(t *testing.T, what string, err error, parts ...string) {
	t.Helper()
	wantDumpRefusal(t, what, err, cluster.CodeSnapshotEnded, append([]string{"is no longer held by node", "Nothing was read"}, parts...)...)
}

// pinsOver is a dump pin registry for node self of world: its epoch and release count are the
// world's, its one database is testDB ("app") and other names the second database a scope test
// uses.
func pinsOver(world *u36World, self string) *DumpPins {
	return NewDumpPins(DumpPinsConfig{
		Self: self, KV: world.fx.kv, Committed: world.fx.topo.Committed, Released: world.fx.pairs.Released,
		Database: func(db uint64) (string, bool) {
			switch db {
			case testDB:
				return "app", true
			case testDB + 1:
				return "other", true
			}
			return "", false
		},
		Options: DefaultDumpPinOptions, Now: time.Now,
	})
}

// pinAt records a pin of id on pins at the world's epoch and release count, open at wall, over
// dbs: the state open leaves when every check passed.
func pinAt(t *testing.T, world *u36World, pins *DumpPins, id [16]byte, user string, wall int64, dbs ...uint64) {
	t.Helper()
	count, _ := world.fx.pairs.Released()
	now := time.Now()
	if _, err := pins.insert(&dumpPin{id: id, user: user, epoch: world.fx.topo.Committed(), released: count, dbs: dbs,
		openedAt: now, openWall: wall, snapshot: world.fx.kv.NewSnapshot(), touched: now}); err != nil {
		t.Fatalf("recording the pin: %v", err)
	}
}

// pinnedReader is the owner's reader of world with pins wired in.
func pinnedReader(world *u36World, pins *DumpPins, wall func() int64) *Reader {
	return NewReader(ReaderConfig{Gate: world.gate, KV: world.fx.kv, Holder: world.barrier, PeerReachable: func(uint16, uint64) bool { return true },
		Forward: world.fwd, Self: "n1", WallMillis: wall, Pins: func() *DumpPins { return pins }})
}

// releaseOnAcquire sets the seam between a pinned read's acquire and its gate to release a hold
// on the read's pair: the release count moves and the view the gate reads is clean again.
func releaseOnAcquire(t *testing.T, world *u36World) {
	t.Helper()
	seam := func() {
		world.fx.pairs.With(world.slot, testDB, func(pair *cluster.Pair) { pair.Flags |= flagAwaiting })
		world.fx.pairs.With(world.slot, testDB, func(pair *cluster.Pair) { pair.Flags &^= flagAwaiting })
	}
	dumpPinAfterAcquire.Store(&seam)
	t.Cleanup(func() { dumpPinAfterAcquire.Store(nil) })
}

// TestPinnedReadSkipsTheCopyPath: [GUARD a pinned read never answers from a copy, whatever
// cluster.stale_reads says: it goes to the owner path and the copy path is never asked].
func TestPinnedReadSkipsTheCopyPath(t *testing.T) {
	world := newU36World(t)
	world.fx.mustWrite(world.slot, "p1")
	pins := pinsOver(world, "n2")
	pinAt(t, world, pins, snapshotTestID, "", time.Now().UnixMilli(), testDB)
	var asked atomic.Int64
	stale := func() bool { asked.Add(1); return true }
	copyTopo := &fakeTopology{committed: testEpoch, self: "n2", members: 3, table: world.fx.topo.table, dbRow: world.fx.topo.dbRow}
	gate := NewReadGate(ReadGateConfig{Topology: copyTopo, Pairs: &cluster.PairSet{}, Clock: fixedClock{}, Lease: world.fx.lease, Schema: world.fx.schema, Slots: world.states})
	reader := NewReader(ReaderConfig{Gate: gate, KV: world.fx.kv, Holder: world.barrier, PeerReachable: func(uint16, uint64) bool { return true },
		Forward: world.fwd, Self: "n2", StaleReads: stale, Pins: func() *DumpPins { return pins }})

	if plain, err := reader.Read(context.Background(), ReadRequest{Slot: world.slot, DBID: testDB, BucketID: testBucket, EncID: world.encID("p1")}); err != nil || plain.Served != servedLocal {
		t.Fatalf("PRECONDITION NOT REACHED: with stale_reads on an unpinned read was served %q, %v; want the copy", plain.Served, err)
	}
	asked.Store(0)
	forwardsBefore := world.fwd.count()
	doc, err := reader.Read(context.Background(), ReadRequest{Slot: world.slot, DBID: testDB, BucketID: testBucket, EncID: world.encID("p1"), Snapshot: snapshotTestID})
	if err != nil {
		t.Fatalf("pinned read: %v", err)
	}
	if n := asked.Load(); n != 0 {
		t.Fatalf("a pinned read asked the copy path (stale_reads read %d times)", n)
	}
	if doc.Served != servedOwner || world.fwd.count() != forwardsBefore+1 {
		t.Fatalf("a pinned read was served %q after %d forwards, want the owner's answer after one", doc.Served, world.fwd.count()-forwardsBefore)
	}
	world.fwd.mu.Lock()
	forwarded := world.fwd.reqs[len(world.fwd.reqs)-1]
	world.fwd.mu.Unlock()
	if forwarded.Snapshot != snapshotTestID {
		t.Fatalf("the forward to the owner carries snapshot %x, want %x", forwarded.Snapshot, snapshotTestID)
	}
}

// TestPinnedReadRefusedWhenAReleaseLandsBetweenAcquireAndGate: [GUARD confirm after the gate: a
// hold that leaves between the pin's acquire and the gate's last look at the pair refuses the
// read, for a get and for a list page; nothing read is answered].
func TestPinnedReadRefusedWhenAReleaseLandsBetweenAcquireAndGate(t *testing.T) {
	setup := func(t *testing.T) (*u36World, *DumpPins) {
		world := newU36World(t)
		world.fx.pairs.SetReleaseMasks(pairHoldMask, pairCleanMask)
		world.fx.mustWrite(world.slot, "p1")
		pins := pinsOver(world, "n1")
		pinAt(t, world, pins, snapshotTestID, "", time.Now().UnixMilli(), testDB)
		return world, pins
	}
	t.Run("a get", func(t *testing.T) {
		world, pins := setup(t)
		reader := pinnedReader(world, pins, nil)
		req := ReadRequest{Slot: world.slot, DBID: testDB, BucketID: testBucket, EncID: world.encID("p1"), Snapshot: snapshotTestID}
		if _, err := reader.Read(context.Background(), req); err != nil {
			t.Fatalf("PRECONDITION NOT REACHED: the pinned get with nothing moved: %v", err)
		}
		releaseOnAcquire(t, world)
		doc, err := reader.Read(context.Background(), req)
		if err == nil {
			t.Fatalf("a pinned get whose pair left a hold after the acquire was answered: %q", doc.Body)
		}
		wantSnapshotEnded(t, "the pinned get", err, "left a hold or was reset after the snapshot was taken")
	})
	t.Run("a list page", func(t *testing.T) {
		world, pins := setup(t)
		scanner := NewSlotScanner(SlotScannerConfig{KV: world.fx.kv, Topology: world.fx.topo, Schema: world.fx.schema, Gate: world.gate,
			Pins: func() *DumpPins { return pins }})
		var mask cluster.SlotMask
		mask.Set(world.slot)
		req := cluster.SlotListRequest{Epoch: testEpoch, DBID: testDB, BucketID: testBucket, Mask: mask, Want: 10, MaxBytes: 1 << 20, Snapshot: snapshotTestID}
		if page, err := scanner.List(context.Background(), req); err != nil || len(page.Entries) != 1 {
			t.Fatalf("PRECONDITION NOT REACHED: the pinned page with nothing moved has %d entries, %v", len(page.Entries), err)
		}
		releaseOnAcquire(t, world)
		page, err := scanner.List(context.Background(), req)
		if err == nil {
			t.Fatalf("a pinned page whose pair left a hold after the acquire was answered with %d entries", len(page.Entries))
		}
		wantSnapshotEnded(t, "the pinned page", err, "left a hold or was reset after the snapshot was taken")
	})
}

// TestPinnedReadOutsideItsScopeRefused is the read half of TestDumpPinOpenScopedToItsDatabases: a
// pinned read of a database the pin was not opened for is refused naming both, and reads nothing.
func TestPinnedReadOutsideItsScopeRefused(t *testing.T) {
	world := newU36World(t)
	world.fx.mustWrite(world.slot, "p1")
	pins := pinsOver(world, "n1")
	pinAt(t, world, pins, snapshotTestID, "", time.Now().UnixMilli(), testDB+1)
	_, err := pinnedReader(world, pins, nil).Read(context.Background(), ReadRequest{Slot: world.slot, DBID: testDB, BucketID: testBucket, EncID: world.encID("p1"), Snapshot: snapshotTestID})
	wantDumpRefusal(t, "a pinned read of app through a pin of other", err, cluster.CodeInvalidArgument, `was opened for databases other, not "app"`)
}

// TestPinnedReadOfAPinThisNodeDoesNotHoldRefused: a pinned read at a node with no pin of the id is
// refused with "holds no snapshot", and is never forwarded.
func TestPinnedReadOfAPinThisNodeDoesNotHoldRefused(t *testing.T) {
	world := newU36World(t)
	world.fx.mustWrite(world.slot, "p1")
	pins := pinsOver(world, "n1")
	forwardsBefore := world.fwd.count()
	_, err := pinnedReader(world, pins, nil).Read(context.Background(), ReadRequest{Slot: world.slot, DBID: testDB, BucketID: testBucket, EncID: world.encID("p1"), Snapshot: snapshotTestID})
	wantSnapshotEnded(t, "a read through an unknown pin", err, "holds no snapshot with this id")
	if world.fwd.count() != forwardsBefore {
		t.Fatal("a read through a pin this node does not hold was forwarded")
	}
}

// TestPinnedReadJudgesExpiryAtTheMoment: [GUARD a pinned read judges an expire time at the pin's
// open, not at the read: a document whose time falls between the open and the read is returned
// by the pinned get and the pinned list, and absent to the plain ones].
func TestPinnedReadJudgesExpiryAtTheMoment(t *testing.T) {
	world := newExpiryReadWorld(t, 3_000)
	world.put("between", 2_500)
	pins := pinsOver(world.u36World, "n1")
	pinAt(t, world.u36World, pins, snapshotTestID, "", 2_000, testDB)
	reader := pinnedReader(world.u36World, pins, func() int64 { return world.now })
	scanner := NewSlotScanner(SlotScannerConfig{KV: world.fx.kv, Topology: world.fx.topo, Schema: world.fx.schema, Gate: world.gate,
		WallMillis: func() int64 { return world.now }, Pins: func() *DumpPins { return pins }})

	if _, err := reader.Read(context.Background(), ReadRequest{Slot: world.slot, DBID: testDB, BucketID: testBucket, EncID: world.encID("between")}); err == nil {
		t.Fatal("PRECONDITION NOT REACHED: the plain get found a document past its time")
	}
	if _, err := reader.Read(context.Background(), ReadRequest{Slot: world.slot, DBID: testDB, BucketID: testBucket, EncID: world.encID("between"), Snapshot: snapshotTestID}); err != nil {
		t.Fatalf("the pinned get of a document live at the pin's moment: %v", err)
	}
	var mask cluster.SlotMask
	mask.Set(world.slot)
	page, err := scanner.List(context.Background(), cluster.SlotListRequest{Epoch: testEpoch, DBID: testDB, BucketID: testBucket, Mask: mask, Want: 10, MaxBytes: 1 << 20, Snapshot: snapshotTestID})
	if err != nil || len(page.Entries) != 1 {
		t.Fatalf("the pinned list holds %d documents, %v; want the one live at the pin's moment", len(page.Entries), err)
	}
	if got := world.listed(nil); len(got) != 0 {
		t.Fatalf("PRECONDITION NOT REACHED: the plain list holds %v", got)
	}
}

// TestAPinnedReadNeverParksOnAHold: [GUARD a pinned get the gate finds held is refused at once and
// never parked: a parked read would wait for the release, which ends the pin anyway].
func TestAPinnedReadNeverParksOnAHold(t *testing.T) {
	world := newU36World(t)
	world.fx.pairs.SetReleaseMasks(pairHoldMask, pairCleanMask)
	world.fx.mustWrite(world.slot, "p1")
	pins := pinsOver(world, "n1")
	pinAt(t, world, pins, snapshotTestID, "", time.Now().UnixMilli(), testDB)
	world.fx.pairs.With(world.slot, testDB, func(pair *cluster.Pair) { pair.Flags |= flagAwaiting })
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	_, err := pinnedReader(world, pins, nil).Read(ctx, ReadRequest{Slot: world.slot, DBID: testDB, BucketID: testBucket, EncID: world.encID("p1"), Snapshot: snapshotTestID})
	if calls := world.barrier.calls.Load(); calls != 0 {
		t.Fatalf("a pinned get of a held pair was parked %d times", calls)
	}
	wantSnapshotEnded(t, "a pinned get of a held pair", err, "left a hold or was reset")
}

// TestAPinnedListPageNeverParksOnAHold: [GUARD a pinned scan the gate finds held is refused
// SNAPSHOT_ENDED at once and ends the pin, for a member's SLOT_LIST page and for the entry's own
// page; the next call on that pin answers the ended pin, not the retryable hold refusal
// (BUG-1262)].
func TestAPinnedListPageNeverParksOnAHold(t *testing.T) {
	pages := map[string]func(*SlotScanner, context.Context, cluster.SlotListRequest) (cluster.SlotListReply, error){
		"a member's SLOT_LIST page": (*SlotScanner).List,
		"the entry's own page":      (*SlotScanner).ListAdmitted,
	}
	for name, page := range pages {
		t.Run(name, func(t *testing.T) {
			world := newU36World(t)
			world.fx.pairs.SetReleaseMasks(pairHoldMask, pairCleanMask)
			world.fx.mustWrite(world.slot, "p1")
			pins := pinsOver(world, "n1")
			pinAt(t, world, pins, snapshotTestID, "", time.Now().UnixMilli(), testDB)
			scanner := NewSlotScanner(SlotScannerConfig{KV: world.fx.kv, Topology: world.fx.topo, Schema: world.fx.schema, Gate: world.gate,
				Pins: func() *DumpPins { return pins }})
			var mask cluster.SlotMask
			mask.Set(world.slot)
			req := cluster.SlotListRequest{Epoch: testEpoch, DBID: testDB, BucketID: testBucket, Mask: mask, Want: 10, MaxBytes: 1 << 20, Snapshot: snapshotTestID}
			if got, err := page(scanner, context.Background(), req); err != nil || len(got.Entries) != 1 {
				t.Fatalf("PRECONDITION NOT REACHED: the pinned page with nothing held has %d entries, %v", len(got.Entries), err)
			}
			world.fx.pairs.With(world.slot, testDB, func(pair *cluster.Pair) { pair.Flags |= flagAwaiting })
			ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			got, err := page(scanner, ctx, req)
			if calls := world.barrier.calls.Load(); calls != 0 {
				t.Fatalf("a pinned page of a held pair was parked %d times", calls)
			}
			if err == nil {
				t.Fatalf("a pinned page of a held pair was answered with %d entries", len(got.Entries))
			}
			wantSnapshotEnded(t, "a pinned page of a held pair", err, "left a hold or was reset")
			if _, err := pins.touch(snapshotTestID); err == nil {
				t.Fatalf("the pin is still held after a pinned page found its pair held")
			}
			_, err = page(scanner, ctx, req)
			wantSnapshotEnded(t, "the next page on the ended pin", err)
		})
	}
}
