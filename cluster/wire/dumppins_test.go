package wire

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// The two databases of the dump pin tests, and the node they run on.
const (
	dumpDBA   uint64 = 21
	dumpDBB   uint64 = 22
	dumpSelf         = "n1"
	dumpEpoch uint64 = 7
)

// dumpTopology is a one-member cluster at RF 1 holding databases a and b: n1 owns every slot.
type dumpTopology struct {
	mu        sync.Mutex
	committed uint64
	table     *cluster.SlotTable
}

func (d *dumpTopology) Committed() uint64 {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.committed
}

func (d *dumpTopology) setCommitted(epoch uint64) {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.committed = epoch
}

func (d *dumpTopology) Self() string                           { return dumpSelf }
func (d *dumpTopology) Members() int                           { return 1 }
func (d *dumpTopology) Table() *cluster.SlotTable              { return d.table }
func (d *dumpTopology) Target(uint16, uint64) cluster.Position { return cluster.Position{} }
func (d *dumpTopology) StepDownMs() int64                      { return 0 }
func (d *dumpTopology) Database(db uint64) (DatabaseInfo, bool) {
	name, found := dumpDatabaseNames[db]
	return DatabaseInfo{Name: name, RF: 1}, found
}

var dumpDatabaseNames = map[uint64]string{dumpDBA: "a", dumpDBB: "b"}

// dumpClock is a clock a test moves by hand.
type dumpClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *dumpClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *dumpClock) advance(by time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(by)
}

// dumpVersions is a VersionReporter a test sets.
type dumpVersions struct {
	version atomic.Uint64
	reads   atomic.Int64
}

func (v *dumpVersions) CommitVersion() uint64 {
	v.reads.Add(1)
	return v.version.Load()
}

// dumpMetrics counts the ended reasons.
type dumpMetrics struct {
	mu    sync.Mutex
	ended map[string]int
}

func (m *dumpMetrics) DumpPinEnded(reason string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.ended == nil {
		m.ended = map[string]int{}
	}
	m.ended[reason]++
}

func (m *dumpMetrics) count(reason string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.ended[reason]
}

// dumpCountingKV counts the snapshots it opens and the Discard calls they get, so a test can see when
// a pin's transaction was released.
type dumpCountingKV struct {
	storage.KV
	opened    atomic.Int64
	discarded atomic.Int64
	// reads counts the Get and NewIterator calls on the snapshots it opened.
	reads atomic.Int64
}

func (c *dumpCountingKV) NewSnapshot() storage.KVSnapshot {
	c.opened.Add(1)
	return &dumpCountingSnapshot{KVSnapshot: c.KV.NewSnapshot(), kv: c}
}

type dumpCountingSnapshot struct {
	storage.KVSnapshot
	kv *dumpCountingKV
}

func (s *dumpCountingSnapshot) Get(key []byte) ([]byte, error) {
	s.kv.reads.Add(1)
	return s.KVSnapshot.Get(key)
}

func (s *dumpCountingSnapshot) NewIterator(opts storage.IterOptions) storage.KVIterator {
	s.kv.reads.Add(1)
	return s.KVSnapshot.NewIterator(opts)
}

func (s *dumpCountingSnapshot) Discard() {
	s.kv.discarded.Add(1)
	s.KVSnapshot.Discard()
}

// dumpFixture is a DumpPins over a real PairSet, a real ReadGate and a real BadgerKV.
type dumpFixture struct {
	t        *testing.T
	topo     *dumpTopology
	pairs    *cluster.PairSet
	gate     *ReadGate
	own      *PairOwnership
	kv       *dumpCountingKV
	clock    *dumpClock
	versions *dumpVersions
	metrics  *dumpMetrics
	settled  atomic.Bool
	opts     DumpPinOptions
	pins     *DumpPins
}

func newDumpFixture(t *testing.T) *dumpFixture {
	t.Helper()
	badger, err := storage.OpenBadgerKV(t.TempDir(), storage.BadgerTuning{MemTableMB: 32}, nil)
	if err != nil {
		t.Fatalf("OpenBadgerKV: %v", err)
	}
	t.Cleanup(func() {
		if err := badger.Close(); err != nil {
			t.Errorf("closing Badger: %v", err)
		}
	})
	pairs := &cluster.PairSet{}
	pairs.SetReleaseMasks(pairHoldMask, pairCleanMask)
	fx := &dumpFixture{
		t:        t,
		topo:     &dumpTopology{committed: dumpEpoch, table: cluster.BuildTable(cluster.ClusterState{Epoch: int64(dumpEpoch), Members: testMembers(dumpSelf)})},
		pairs:    pairs,
		kv:       &dumpCountingKV{KV: badger},
		clock:    &dumpClock{now: time.Unix(1_800_000_000, 0)},
		versions: &dumpVersions{},
		metrics:  &dumpMetrics{},
		opts:     DumpPinOptions{Max: 4, MaxAge: 30 * time.Minute, Idle: time.Minute, MaxWrites: 2_000_000},
	}
	fx.settled.Store(true)
	fx.gate = NewReadGate(ReadGateConfig{Topology: fx.topo, Pairs: pairs, Slots: settledSlots{}})
	fx.own = NewPairOwnership(pairs)
	fx.pins = NewDumpPins(fx.config())
	return fx
}

// config is the fixture's DumpPinsConfig, wired the way the node wires it: the owned slots at the
// committed table, and a clean check that first touches the pair as every read does.
func (fx *dumpFixture) config() DumpPinsConfig {
	return DumpPinsConfig{
		Self:      dumpSelf,
		KV:        fx.kv,
		Versions:  fx.versions,
		Committed: fx.topo.Committed,
		Settled:   func(uint64) bool { return fx.settled.Load() },
		Released:  fx.pairs.Released,
		Owned: func(db uint64, fn func(slot uint16) bool) {
			mask := ownedSlots(fx.topo, db)
			for slot := uint16(0); slot < storage.SlotCount; slot++ {
				if mask.Has(slot) && !fn(slot) {
					return
				}
			}
		},
		Clean: func(db uint64, slot uint16) bool {
			fx.own.Acquire(slot, db)
			return fx.gate.slotIsClean(fx.topo.Table(), 1, dumpSelf, db, slot)
		},
		Database: func(db uint64) (string, bool) {
			name, found := dumpDatabaseNames[db]
			return name, found
		},
		Options: func() DumpPinOptions { return fx.opts },
		Now:     fx.clock.Now,
		Metrics: fx.metrics,
	}
}

func dumpID(n byte) [16]byte {
	var id [16]byte
	for i := range id {
		id[i] = n
	}
	return id
}

// mustOpen opens a pin for user over dbs at the fixture's epoch.
func (fx *dumpFixture) mustOpen(id [16]byte, user string, dbs ...uint64) {
	fx.t.Helper()
	if _, err := fx.pins.open(id, user, fx.topo.Committed(), dbs); err != nil {
		fx.t.Fatalf("opening dump pin %x: %v", id[:4], err)
	}
}

// release clears awaiting on a pair it set first, which bumps the release count once.
func (fx *dumpFixture) release(slot uint16, db uint64) {
	fx.pairs.With(slot, db, func(p *cluster.Pair) { p.Flags = flagAwaiting })
	fx.pairs.With(slot, db, func(p *cluster.Pair) { p.Flags = flagReplayed | flagStopProved })
}

func (fx *dumpFixture) pinCount() int {
	fx.pins.mu.Lock()
	defer fx.pins.mu.Unlock()
	return len(fx.pins.pins)
}

// wantDumpRefusal checks err is a *cluster.Error with code and a message holding every part.
func wantDumpRefusal(t *testing.T, what string, err error, code cluster.Code, parts ...string) {
	t.Helper()
	var refusal *cluster.Error
	if !errors.As(err, &refusal) {
		t.Fatalf("%s: got %v, want a %s refusal", what, err, code)
	}
	if refusal.Code != code {
		t.Fatalf("%s: code %s, want %s (%q)", what, refusal.Code, code, refusal.Message)
	}
	for _, part := range parts {
		if !strings.Contains(refusal.Message, part) {
			t.Fatalf("%s: the refusal %q does not say %q", what, refusal.Message, part)
		}
	}
}

func TestDumpPinRefusedWhileAPairIsHeld(t *testing.T) {
	fx := newDumpFixture(t)
	fx.pairs.With(5, dumpDBA, func(p *cluster.Pair) { p.Flags = flagAwaiting | flagReplayed | flagStopProved })
	_, err := fx.pins.open(dumpID(1), "", dumpEpoch, []uint64{dumpDBA})
	wantDumpRefusal(t, "an open while slot 5 is awaiting", err, cluster.CodeUnavailable,
		`node n1 is still taking over slot 5 of database "a" (it has not finished catching up since epoch 7), so a snapshot taken now would miss writes. No snapshot was opened. Run the dump again in a few seconds; 'status' shows when every slot is served.`)
	if n := fx.pinCount(); n != 0 {
		t.Fatalf("a refused open left %d pins", n)
	}
	if opened := fx.kv.opened.Load(); opened != 0 {
		t.Fatalf("a refused open took %d snapshots, want none: the check comes before the snapshot", opened)
	}
}

// TestDumpPinRefusedWhileNotSettled is finding F1, part 1: a pair a non-owner marked replayed and
// stopProved passes slotIsClean, and only Settled tells the open that the Handoff has not been fed
// the epoch that made this node the owner.
func TestDumpPinRefusedWhileNotSettled(t *testing.T) {
	fx := newDumpFixture(t)
	NewPairOwnership(fx.pairs).Acquire(5, dumpDBA)
	if pair := fx.pairs.Snapshot(5, dumpDBA); pair.Flags != flagReplayed|flagStopProved {
		t.Fatalf("setup: flags %#b, want both bits from the non-owner's touch", pair.Flags)
	}
	fx.topo.setCommitted(dumpEpoch + 1)
	fx.settled.Store(false)
	if !fx.gate.slotIsClean(fx.topo.Table(), 1, dumpSelf, dumpDBA, 5) {
		t.Fatal("setup: slotIsClean refuses the marked pair, so this test would not show the Settled step biting")
	}
	_, err := fx.pins.open(dumpID(1), "", dumpEpoch+1, []uint64{dumpDBA})
	wantDumpRefusal(t, "an open before the Handoff has the epoch", err, cluster.CodeUnavailable,
		"node n1 has not yet applied the membership change to epoch 8, so a snapshot taken now would miss writes. No snapshot was opened.")
	if n := fx.pinCount(); n != 0 {
		t.Fatalf("a refused open left %d pins", n)
	}
}

func TestDumpPinRefusedWhenAReleaseLandsDuringOpen(t *testing.T) {
	fx := newDumpFixture(t)
	hook := func() { fx.release(9, dumpDBA) }
	dumpPinAfterSnapshot.Store(&hook)
	defer dumpPinAfterSnapshot.Store(nil)
	_, err := fx.pins.open(dumpID(1), "", dumpEpoch, []uint64{dumpDBA})
	wantDumpRefusal(t, "an open a release lands in", err, cluster.CodeUnavailable,
		`the cluster changed while the dump snapshots were being opened (slot 9 of database "a" on node n1 left a hold or was reset), so no snapshot was opened. Run the dump again.`)
	if n := fx.pinCount(); n != 0 {
		t.Fatalf("a refused open left %d pins", n)
	}
	if opened, discarded := fx.kv.opened.Load(), fx.kv.discarded.Load(); opened != 1 || discarded != 1 {
		t.Fatalf("the open took %d snapshots and discarded %d, want 1 and 1", opened, discarded)
	}
}

func TestDumpPinRefusedWhenTheEpochMovesDuringOpen(t *testing.T) {
	fx := newDumpFixture(t)
	hook := func() { fx.topo.setCommitted(dumpEpoch + 1) }
	dumpPinAfterSnapshot.Store(&hook)
	defer dumpPinAfterSnapshot.Store(nil)
	_, err := fx.pins.open(dumpID(1), "", dumpEpoch, []uint64{dumpDBA})
	wantDumpRefusal(t, "an open the epoch moves under", err, cluster.CodeUnavailable,
		"the cluster changed while the dump snapshots were being opened (epoch 7 to 8), so no snapshot was opened. Run the dump again.")
	if discarded := fx.kv.discarded.Load(); discarded != 1 {
		t.Fatalf("the refused open discarded %d snapshots, want 1", discarded)
	}
}

func TestDumpPinOpenScopedToItsDatabases(t *testing.T) {
	fx := newDumpFixture(t)
	fx.pairs.With(17, dumpDBB, func(p *cluster.Pair) { p.Flags = flagSending | flagReplayed | flagStopProved })
	if _, err := fx.pins.open(dumpID(1), "", dumpEpoch, []uint64{dumpDBA}); err != nil {
		t.Fatalf("an open naming only a refused while only b holds a pair: %v", err)
	}
	_, err := fx.pins.open(dumpID(2), "", dumpEpoch, []uint64{dumpDBB})
	wantDumpRefusal(t, "an open naming b", err, cluster.CodeUnavailable, `slot 17 of database "b"`)
	_, err = fx.pins.open(dumpID(3), "", dumpEpoch, []uint64{dumpDBA, dumpDBB})
	wantDumpRefusal(t, "an open naming every database", err, cluster.CodeUnavailable, `slot 17 of database "b"`)
	if n := fx.pinCount(); n != 1 {
		t.Fatalf("%d pins after one accepted open, want 1", n)
	}
	_, _, _, err = fx.pins.acquire(dumpID(1), dumpDBB, "", false)
	wantDumpRefusal(t, "a pinned read of b through the a-only pin", err, cluster.CodeInvalidArgument,
		`dump snapshot 01010101 was opened for databases a, not "b", so it holds no checked moment of it. Nothing was read. Start a new dump that names "b", or open it without naming databases.`)
}

func TestDumpPinUnknownDatabaseRefused(t *testing.T) {
	fx := newDumpFixture(t)
	_, err := fx.pins.open(dumpID(1), "", dumpEpoch, []uint64{99})
	wantDumpRefusal(t, "an open naming a database this node does not know", err, cluster.CodeUnavailable,
		"the cluster changed while the dump snapshots were being opened", "so no snapshot was opened. Run the dump again.")
}

func TestDumpPinTableFullRefusesTheOpen(t *testing.T) {
	fx := newDumpFixture(t)
	fx.opts.Max = 1
	fx.mustOpen(dumpID(1), "", dumpDBA)
	_, err := fx.pins.open(dumpID(2), "", dumpEpoch, []uint64{dumpDBA})
	wantDumpRefusal(t, "a second open with dumps_max 1", err, cluster.CodeUnavailable,
		"node n1 already holds 1 dump snapshots (query.dump_snapshots_max), so no snapshot was opened on any node. Wait for a running dump to finish; a dump that stopped without closing its snapshot releases it after 60 s without a call (query.dump_snapshot_idle_seconds). To run more dumps at once, raise query.dump_snapshots_max on n1.")
	if discarded := fx.kv.discarded.Load(); discarded != 1 {
		t.Fatalf("the refused second open discarded %d snapshots, want 1", discarded)
	}
}

// reaperCase is one condition the reaper ends a pin on, and what the next acquire then says.
type reaperCase struct {
	name   string
	reason string
	move   func(fx *dumpFixture)
	text   string
}

func reaperCases() []reaperCase {
	return []reaperCase{
		{name: "max age", reason: "max_age", move: func(fx *dumpFixture) { fx.clock.advance(30*time.Minute + time.Second) },
			text: "dump snapshot 01010101 is no longer held by node n1: it reached its maximum age of 1800 s (query.dump_snapshot_max_age_seconds). Nothing was read. Run the dump again; if the dump needs longer, raise query.dump_snapshot_max_age_seconds on every node, knowing that each extra minute keeps one more minute of overwritten and deleted values on disk, and their timestamps in memory, until the dump ends."},
		{name: "idle", reason: "idle", move: func(fx *dumpFixture) { fx.clock.advance(time.Minute + time.Second) },
			text: "dump snapshot 01010101 is no longer held by node n1: it had no call for 60 s (query.dump_snapshot_idle_seconds). Nothing was read. Run the dump again; a dump keeps its snapshot alive by itself, so this means the dump stopped or could not reach n1."},
		{name: "epoch move", reason: "epoch", move: func(fx *dumpFixture) { fx.topo.setCommitted(dumpEpoch + 1) },
			text: "dump snapshot 01010101 is no longer held by node n1: the cluster changed while the dump ran (epoch 7 to 8: a node joined, left or failed over), so a slot may now be read from a node that was not its owner when the snapshot was taken. Nothing was read. Run the dump again; if the cluster keeps changing, wait until 'nodes' shows it settled."},
		{name: "release", reason: "released", move: func(fx *dumpFixture) { fx.release(42, dumpDBB) },
			text: `dump snapshot 01010101 is no longer held by node n1: a slot on node n1 left a hold or was reset after the snapshot was taken (the last was slot 42 of database "b"), so the snapshot may miss writes to it. Nothing was read. Run the dump again.`},
	}
}

func testReaperEnds(t *testing.T, which string) {
	for _, tc := range reaperCases() {
		if tc.name != which {
			continue
		}
		fx := newDumpFixture(t)
		fx.mustOpen(dumpID(1), "", dumpDBA)
		fx.pins.reap()
		if n := fx.pinCount(); n != 1 {
			t.Fatalf("the reaper ended a pin that had not reached any bound: %d pins", n)
		}
		tc.move(fx)
		fx.pins.reap()
		if n := fx.pinCount(); n != 0 {
			t.Fatalf("after the %s the reaper left %d pins", tc.name, n)
		}
		_, _, _, err := fx.pins.acquire(dumpID(1), dumpDBA, "", false)
		wantDumpRefusal(t, "a read after the reaper ended the pin", err, cluster.CodeUnavailable, tc.text)
		if got := fx.metrics.count(tc.reason); got != 1 {
			t.Fatalf("the ended metric counts reason %q %d times, want 1", tc.reason, got)
		}
		if discarded := fx.kv.discarded.Load(); discarded != 1 {
			t.Fatalf("the ended pin's snapshot was discarded %d times, want 1", discarded)
		}
		return
	}
	t.Fatalf("no reaper case %q", which)
}

func TestDumpPinEndsAtMaxAge(t *testing.T)    { testReaperEnds(t, "max age") }
func TestDumpPinEndsAtIdle(t *testing.T)      { testReaperEnds(t, "idle") }
func TestDumpPinEndsOnEpochMove(t *testing.T) { testReaperEnds(t, "epoch move") }
func TestDumpPinEndsOnRelease(t *testing.T)   { testReaperEnds(t, "release") }

func TestDumpPinEndsAtItsWriteBudget(t *testing.T) {
	fx := newDumpFixture(t)
	fx.opts.MaxWrites = 10_000
	fx.versions.version.Store(500)
	fx.mustOpen(dumpID(1), "", dumpDBA)
	fx.versions.version.Store(500 + 9_999)
	fx.pins.reap()
	if _, err := fx.pins.touch(dumpID(1)); err != nil {
		t.Fatalf("at 9,999 batches past the open the pin must stand: %v", err)
	}
	fx.versions.version.Store(500 + 10_000)
	fx.pins.reap()
	if n := fx.pinCount(); n != 1 {
		t.Fatalf("at exactly the budget the reaper ended the pin; the budget is 'more than' %d", fx.opts.MaxWrites)
	}
	fx.versions.version.Store(500 + 10_001)
	fx.pins.reap()
	if n := fx.pinCount(); n != 0 {
		t.Fatalf("past the budget the reaper left %d pins", n)
	}
	const text = "dump snapshot 01010101 is no longer held by node n1: node n1 committed more than 10000 writes since the snapshot was taken (query.dump_snapshot_max_writes). Nothing was read. Run the dump again; every write a node commits while a snapshot is held keeps about 32 bytes of its memory until it restarts, and this bound caps that. Run the dump when the node is less busy, or raise query.dump_snapshot_max_writes on n1."
	_, _, _, err := fx.pins.acquire(dumpID(1), dumpDBA, "", false)
	wantDumpRefusal(t, "a read after the budget ended the pin", err, cluster.CodeUnavailable, text)
	_, err = fx.pins.touch(dumpID(1))
	wantDumpRefusal(t, "a keepalive after the budget ended the pin", err, cluster.CodeUnavailable, text)
	if got := fx.metrics.count("writes"); got != 1 {
		t.Fatalf("the ended metric counts reason writes %d times, want 1", got)
	}

	t.Run("a keepalive learns of a spent budget before the reaper", func(t *testing.T) {
		fx := newDumpFixture(t)
		fx.opts.MaxWrites = 10_000
		fx.mustOpen(dumpID(2), "", dumpDBA)
		fx.versions.version.Store(10_001)
		_, err := fx.pins.touch(dumpID(2))
		wantDumpRefusal(t, "a keepalive past the budget", err, cluster.CodeUnavailable, "committed more than 10000 writes")
	})

	t.Run("a store without a version reporter has no budget", func(t *testing.T) {
		fx := newDumpFixture(t)
		fx.opts.MaxWrites = 10_000
		cfg := fx.config()
		cfg.Versions = nil
		fx.pins = NewDumpPins(cfg)
		fx.mustOpen(dumpID(3), "", dumpDBA)
		fx.versions.version.Store(1 << 40)
		fx.pins.reap()
		if n := fx.pinCount(); n != 1 {
			t.Fatalf("a pin on a store with no version reporter was ended: %d pins", n)
		}
	})
}

// TestDumpPinUserMismatchRefused is the acquire half of the user check (finding F7's F7 text): a
// client read from another user is refused, and a member's read, whose sender checked the user
// against its own pin, is not checked again.
func TestDumpPinUserMismatchRefused(t *testing.T) {
	fx := newDumpFixture(t)
	fx.mustOpen(dumpID(1), "alice", dumpDBA)
	_, _, _, err := fx.pins.acquire(dumpID(1), dumpDBA, "bob", false)
	wantDumpRefusal(t, "bob's read through alice's pin", err, cluster.CodePermissionDenied,
		"dump snapshot 01010101 was opened by another user, so this session cannot read through it. Nothing was read. Run the dump as the user who opened it, or start a new dump.")
	pin, _, release, err := fx.pins.acquire(dumpID(1), dumpDBA, "", true)
	if err != nil {
		t.Fatalf("a member's read through the pin: %v", err)
	}
	release()
	if pin.user != "alice" {
		t.Fatalf("the pin's user is %q, want alice", pin.user)
	}
	_, _, release, err = fx.pins.acquire(dumpID(1), dumpDBA, "alice", false)
	if err != nil {
		t.Fatalf("alice's own read: %v", err)
	}
	release()
}

func TestDumpPinReadOfAnUnknownIDRefused(t *testing.T) {
	fx := newDumpFixture(t)
	_, _, _, err := fx.pins.acquire(dumpID(9), dumpDBA, "", false)
	wantDumpRefusal(t, "a read through an id this node never held", err, cluster.CodeUnavailable,
		"dump snapshot 09090909 is no longer held by node n1: node n1 holds no snapshot with this id: it restarted since the dump began, it joined after the dump began, or the snapshot ended long ago. Nothing was read. Run the dump again; send the dump's calls to a member that was in the cluster when it began ('nodes' lists them).")
}

func TestDumpPinCloseEndsThePinAndSaysSo(t *testing.T) {
	fx := newDumpFixture(t)
	fx.mustOpen(dumpID(1), "", dumpDBA)
	if answer := fx.pins.close(dumpID(1)); answer.Held || !answer.Closed {
		t.Fatalf("closing a held pin answered %+v, want closed and not held", answer)
	}
	if answer := fx.pins.close(dumpID(1)); answer.Closed {
		t.Fatalf("closing it again answered %+v, want nothing closed", answer)
	}
	_, _, _, err := fx.pins.acquire(dumpID(1), dumpDBA, "", false)
	wantDumpRefusal(t, "a read after close", err, cluster.CodeUnavailable,
		"dump snapshot 01010101 is no longer held by node n1: it was closed. Nothing was read. Run the dump again.")
	if got := fx.metrics.count("closed"); got != 1 {
		t.Fatalf("the ended metric counts closed %d times, want 1", got)
	}
}

// TestDumpPinEndWaitsForInflightReads is traps T1 and T2: a pin ended while a read uses its
// transaction must not discard it under the read. end returns at once, the read completes with its
// value, and the last release discards the snapshot.
func TestDumpPinEndWaitsForInflightReads(t *testing.T) {
	seed := func(fx *dumpFixture) {
		batch := fx.kv.NewBatch()
		for _, key := range []string{"k1", "k2", "k3"} {
			if err := batch.Set([]byte(key), []byte("v-"+key)); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := batch.Commit(false); err != nil {
			t.Fatalf("Commit: %v", err)
		}
	}

	t.Run("an iterator open between Seek and Next", func(t *testing.T) {
		fx := newDumpFixture(t)
		seed(fx)
		fx.mustOpen(dumpID(1), "", dumpDBA)
		_, snapshot, release, err := fx.pins.acquire(dumpID(1), dumpDBA, "", false)
		if err != nil {
			t.Fatalf("acquire: %v", err)
		}
		positioned := make(chan struct{})
		proceed := make(chan struct{})
		read := make(chan []string, 1)
		var discardedBeforeRelease int64
		go func() {
			iterator := snapshot.NewIterator(storage.IterOptions{})
			iterator.Seek([]byte("k1"))
			keys := []string{string(iterator.Key())}
			close(positioned)
			<-proceed
			for iterator.Next(); iterator.Valid(); iterator.Next() {
				keys = append(keys, string(iterator.Key()))
			}
			iterator.Close()
			discardedBeforeRelease = fx.kv.discarded.Load()
			release()
			read <- keys
		}()
		<-positioned
		fx.clock.advance(31 * time.Minute)
		ended := make(chan struct{})
		go func() {
			fx.pins.reap()
			close(ended)
		}()
		select {
		case <-ended:
		case <-time.After(5 * time.Second):
			close(proceed)
			t.Fatal("the reaper waited for a read in flight")
		}
		if n := fx.pinCount(); n != 0 {
			t.Fatalf("the reaper left %d pins", n)
		}
		if discarded := fx.kv.discarded.Load(); discarded != 0 {
			t.Fatalf("the snapshot was discarded %d times while its iterator was open", discarded)
		}
		close(proceed)
		keys := <-read
		if strings.Join(keys, ",") != "k1,k2,k3" {
			t.Fatalf("the read through the ended pin saw %v, want k1,k2,k3", keys)
		}
		if discardedBeforeRelease != 0 {
			t.Fatalf("the snapshot was discarded before the read released it")
		}
		if discarded := fx.kv.discarded.Load(); discarded != 1 {
			t.Fatalf("after the read's release the snapshot was discarded %d times, want 1", discarded)
		}
	})

	t.Run("a Get about to run", func(t *testing.T) {
		fx := newDumpFixture(t)
		seed(fx)
		fx.mustOpen(dumpID(1), "", dumpDBA)
		blocked := make(chan struct{})
		proceed := make(chan struct{})
		hook := func() {
			close(blocked)
			<-proceed
		}
		dumpPinBeforeRead.Store(&hook)
		defer dumpPinBeforeRead.Store(nil)
		_, snapshot, release, err := fx.pins.acquire(dumpID(1), dumpDBA, "", false)
		if err != nil {
			t.Fatalf("acquire: %v", err)
		}
		type answer struct {
			value []byte
			err   error
		}
		read := make(chan answer, 1)
		go func() {
			value, err := snapshot.Get([]byte("k2"))
			release()
			read <- answer{value, err}
		}()
		<-blocked
		dumpPinBeforeRead.Store(nil)
		fx.topo.setCommitted(dumpEpoch + 1)
		ended := make(chan struct{})
		go func() {
			fx.pins.reap()
			close(ended)
		}()
		select {
		case <-ended:
		case <-time.After(5 * time.Second):
			close(proceed)
			t.Fatal("the reaper waited for a read in flight")
		}
		if discarded := fx.kv.discarded.Load(); discarded != 0 {
			t.Fatalf("the snapshot was discarded %d times under a Get about to run", discarded)
		}
		close(proceed)
		got := <-read
		if got.err != nil || string(got.value) != "v-k2" {
			t.Fatalf("the Get through the ended pin answered %q, %v; want v-k2", got.value, got.err)
		}
		if discarded := fx.kv.discarded.Load(); discarded != 1 {
			t.Fatalf("after the read's release the snapshot was discarded %d times, want 1", discarded)
		}
	})
}

// TestReaperNeverWaitsOnARead is finding F5: a read blocked on one pin does not stop the running
// reaper from ending another pin within a tick.
func TestReaperNeverWaitsOnARead(t *testing.T) {
	fx := newDumpFixture(t)
	fx.opts.Idle = 40 * time.Millisecond
	cfg := fx.config()
	cfg.Now = time.Now
	fx.pins = NewDumpPins(cfg)
	fx.mustOpen(dumpID(1), "", dumpDBA)
	fx.mustOpen(dumpID(2), "", dumpDBA)
	blocked := make(chan struct{})
	proceed := make(chan struct{})
	hook := func() {
		close(blocked)
		<-proceed
	}
	dumpPinBeforeRead.Store(&hook)
	defer dumpPinBeforeRead.Store(nil)
	_, snapshot, release, err := fx.pins.acquire(dumpID(1), dumpDBA, "", false)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		if _, err := snapshot.Get([]byte("absent")); !errors.Is(err, storage.ErrKeyNotFound) {
			t.Errorf("the blocked Get answered %v, want ErrKeyNotFound", err)
		}
		release()
	}()
	<-blocked
	dumpPinBeforeRead.Store(nil)

	ctx, cancel := context.WithCancel(context.Background())
	reaperDone := make(chan struct{})
	go func() {
		defer close(reaperDone)
		fx.pins.Run(ctx)
	}()
	deadline := time.Now().Add(5 * time.Second)
	for fx.pinCount() > 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if n := fx.pinCount(); n != 0 {
		close(proceed)
		cancel()
		<-reaperDone
		t.Fatalf("with a read blocked on pin 1 the running reaper left %d pins past their idle drop", n)
	}
	select {
	case <-readDone:
		t.Fatal("the read finished before it was let go: the test did not hold it")
	default:
	}
	cancel()
	<-reaperDone
	close(proceed)
	<-readDone
	if discarded := fx.kv.discarded.Load(); discarded != 2 {
		t.Fatalf("both ended pins' snapshots must be discarded once the read is done: %d", discarded)
	}
}

// TestDumpPinCloseOnStopReleasesEverything is trap T3 and T6 at the node: stop with two pins and a
// read in flight returns only after the read's release, holds no pin, and leaves no goroutine
// behind, which is what a missed runWG bump for the reaper would break.
func TestDumpPinCloseOnStopReleasesEverything(t *testing.T) {
	baseline := runtime.NumGoroutine()
	node := s0OpenClusterNode(t, t.TempDir(), nil)
	s0Schema(t, node)
	dbID, found := node.topology.DatabaseID(u30iDB)
	if !found {
		t.Fatalf("database %q not found after s0Schema", u30iDB)
	}
	dumps := node.cl.dumps
	s0Await(t, "the node to open a dump pin", 20*time.Second, func() bool {
		_, err := dumps.open(dumpID(1), "", node.topology.Committed(), []uint64{dbID})
		return err == nil
	})
	if _, err := dumps.open(dumpID(2), "", node.topology.Committed(), []uint64{dbID}); err != nil {
		t.Fatalf("opening the second pin: %v", err)
	}
	blocked := make(chan struct{})
	proceed := make(chan struct{})
	hook := func() {
		close(blocked)
		<-proceed
	}
	dumpPinBeforeRead.Store(&hook)
	defer dumpPinBeforeRead.Store(nil)
	_, snapshot, release, err := dumps.acquire(dumpID(1), dbID, "", false)
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	readDone := make(chan struct{})
	go func() {
		defer close(readDone)
		if _, err := snapshot.Get([]byte("absent")); !errors.Is(err, storage.ErrKeyNotFound) {
			t.Errorf("the read in flight across stop answered %v, want ErrKeyNotFound", err)
		}
		release()
	}()
	<-blocked
	dumpPinBeforeRead.Store(nil)

	closed := make(chan error, 1)
	go func() { closed <- node.Close() }()
	select {
	case err := <-closed:
		close(proceed)
		t.Fatalf("Node.Close returned (%v) while a pinned read was still in flight", err)
	case <-time.After(300 * time.Millisecond):
	}
	close(proceed)
	<-readDone
	select {
	case err := <-closed:
		if err != nil {
			t.Fatalf("Node.Close: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("Node.Close did not return after the read released its pin")
	}
	dumps.mu.Lock()
	left, isClosed := len(dumps.pins), dumps.closed
	dumps.mu.Unlock()
	if left != 0 || !isClosed {
		t.Fatalf("after stop the registry holds %d pins (closed %v), want 0 and closed", left, isClosed)
	}
	deadline := time.Now().Add(10 * time.Second)
	for runtime.NumGoroutine() > baseline+2 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > baseline+2 {
		buf := make([]byte, 1<<20)
		t.Fatalf("%d goroutines after stop, %d before the node opened:\n%s", after, baseline, buf[:runtime.Stack(buf, true)])
	}
}

// TestDumpPinLifecycleReadsNoStoreKey is rule 11 for the registry, in a form that can fail (review
// R8): with 10,000 buckets' declarations in the store, an open, a touch, a reap and a close open one
// snapshot and read nothing through it. The KV interface has no read but a snapshot's, so anything
// in the registry that walked buckets would show here as a read or a second snapshot.
func TestDumpPinLifecycleReadsNoStoreKey(t *testing.T) {
	fx := newDumpFixture(t)
	for start := 0; start < 10_000; start += 1000 {
		batch := fx.kv.NewBatch()
		for i := start; i < start+1000; i++ {
			if err := batch.Set(fmt.Appendf(nil, "_buckets/bucket-%06d", i), []byte("declaration")); err != nil {
				t.Fatalf("Set: %v", err)
			}
		}
		if err := batch.Commit(false); err != nil {
			t.Fatalf("Commit: %v", err)
		}
	}
	fx.mustOpen(dumpID(1), "", dumpDBA, dumpDBB)
	if _, err := fx.pins.touch(dumpID(1)); err != nil {
		t.Fatalf("touch: %v", err)
	}
	fx.pins.reap()
	fx.pins.close(dumpID(1))
	if opened, reads := fx.kv.opened.Load(), fx.kv.reads.Load(); opened != 1 || reads != 0 {
		t.Fatalf("an open, touch, reap and close over 10,000 buckets opened %d snapshots and read %d times through them, want 1 and 0",
			opened, reads)
	}
}

// TestDumpPinConfirmRefusesWhenTheCountOrEpochMoved pins confirm, the re-check after the read
// gate (spec 5.3 step 3) that step 9 calls at each read site: a release or an epoch move between
// acquire and confirm ends the pin and refuses, and the read's snapshot stays usable until its
// release.
func TestDumpPinConfirmRefusesWhenTheCountOrEpochMoved(t *testing.T) {
	for _, tc := range []struct {
		name string
		move func(fx *dumpFixture)
		text string
	}{
		{"a release", func(fx *dumpFixture) { fx.release(3, dumpDBA) }, `left a hold or was reset after the snapshot was taken (the last was slot 3 of database "a")`},
		{"an epoch move", func(fx *dumpFixture) { fx.topo.setCommitted(dumpEpoch + 2) }, "(epoch 7 to 9: a node joined, left or failed over)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newDumpFixture(t)
			fx.mustOpen(dumpID(1), "", dumpDBA)
			pin, snapshot, release, err := fx.pins.acquire(dumpID(1), dumpDBA, "", false)
			if err != nil {
				t.Fatalf("acquire: %v", err)
			}
			if err := fx.pins.confirm(pin); err != nil {
				t.Fatalf("confirm with nothing moved: %v", err)
			}
			tc.move(fx)
			wantDumpRefusal(t, "confirm after "+tc.name, fx.pins.confirm(pin), cluster.CodeUnavailable, tc.text)
			if n := fx.pinCount(); n != 0 {
				t.Fatalf("confirm refused but left %d pins", n)
			}
			if _, err := snapshot.Get([]byte("absent")); !errors.Is(err, storage.ErrKeyNotFound) {
				t.Fatalf("the read's snapshot after the refusal answered %v, want ErrKeyNotFound: it was discarded under the read", err)
			}
			release()
			if discarded := fx.kv.discarded.Load(); discarded != 1 {
				t.Fatalf("after the release the snapshot was discarded %d times, want 1", discarded)
			}
		})
	}
}

// TestReaperReadsNoVersionWithoutPins pins review R1's second half: a node with no pin reads no
// commit version, so the reaper's tick on an idle node touches nothing but its own table.
func TestReaperReadsNoVersionWithoutPins(t *testing.T) {
	fx := newDumpFixture(t)
	fx.pins.reap()
	if reads := fx.versions.reads.Load(); reads != 0 {
		t.Fatalf("a reap with no pin read the commit version %d times, want 0", reads)
	}
	fx.mustOpen(dumpID(1), "", dumpDBA)
	before := fx.versions.reads.Load()
	fx.pins.reap()
	if reads := fx.versions.reads.Load() - before; reads != 1 {
		t.Fatalf("a reap with one pin read the commit version %d times, want 1", reads)
	}
}

// TestDumpPinLateOpenOfAClosedIDIsRefused is review R3: a close can reach a member before its open
// (the entry closes after an open it gave up on, and the open is still in flight). The close of an id
// the node does not hold leaves a closed record, and an open of an id the ended ring names is
// refused, so the late open cannot leave a pin nobody closes. A re-open of an id that ended is
// refused the same way.
func TestDumpPinLateOpenOfAClosedIDIsRefused(t *testing.T) {
	const closedText = "dump snapshot 01010101 is no longer held by node n1: it was closed. Nothing was read. Run the dump again."
	fx := newDumpFixture(t)
	if answer := fx.pins.close(dumpID(1)); answer.Closed || answer.Held {
		t.Fatalf("closing an id the node never held answered %+v, want nothing closed", answer)
	}
	_, err := fx.pins.open(dumpID(1), "", fx.topo.Committed(), []uint64{dumpDBA})
	wantDumpRefusal(t, "an open after its close", err, cluster.CodeUnavailable, closedText)
	if n := fx.pinCount(); n != 0 {
		t.Fatalf("an open after its close left %d pins", n)
	}
	if opened, discarded := fx.kv.opened.Load(), fx.kv.discarded.Load(); opened != discarded {
		t.Fatalf("the refused open took %d snapshots and discarded %d", opened, discarded)
	}

	fx.mustOpen(dumpID(2), "", dumpDBA)
	fx.pins.close(dumpID(2))
	_, err = fx.pins.open(dumpID(2), "", fx.topo.Committed(), []uint64{dumpDBA})
	wantDumpRefusal(t, "a re-open of a closed id", err, cluster.CodeUnavailable,
		"dump snapshot 02020202 is no longer held by node n1: it was closed. Nothing was read. Run the dump again.")
	if n := fx.pinCount(); n != 0 {
		t.Fatalf("a re-open of a closed id left %d pins", n)
	}
}

// TestDumpPinEndReasonMetricNamesEveryReason is review R7: every end reason has a label, endUnknown
// included, so counting one can never panic.
func TestDumpPinEndReasonMetricNamesEveryReason(t *testing.T) {
	want := map[endReason]string{endNone: "none", endClosed: "closed", endMaxAge: "max_age", endIdle: "idle",
		endEpoch: "epoch", endReleased: "released", endWrites: "writes", endStopped: "stopped", endUnknown: "unknown"}
	for reason := endNone; reason <= endUnknown; reason++ {
		if got := reason.metric(); got != want[reason] {
			t.Errorf("reason %d has label %q, want %q", reason, got, want[reason])
		}
	}
}

// TestDumpPinDuplicateOpenRefreshesTheIdleClock is review R8: an open of an id already held answers
// as a touch, so it refreshes the pin's idle clock like one.
func TestDumpPinDuplicateOpenRefreshesTheIdleClock(t *testing.T) {
	fx := newDumpFixture(t)
	fx.mustOpen(dumpID(1), "", dumpDBA)
	fx.clock.advance(fx.opts.Idle - time.Second)
	fx.mustOpen(dumpID(1), "", dumpDBA)
	fx.clock.advance(2 * time.Second)
	fx.pins.reap()
	if n := fx.pinCount(); n != 1 {
		t.Fatalf("a pin opened again %v before its idle drop was reaped %v later: %d pins left, want 1",
			fx.opts.Idle-time.Second, 2*time.Second, n)
	}
}
