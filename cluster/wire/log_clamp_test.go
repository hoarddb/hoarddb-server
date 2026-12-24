package wire

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/storage"
)

// The tests of the boot and recovery clamp and the hole check of BUG-0829. A pair that is
// written once and then left quiet keeps its record cursor far below the log's first retained
// sequence once the log is cut; the open and the recovery must start at that first sequence and
// must still refuse every cut that lost a record a pair had not applied. A check of the scenario
// fails with "SCENARIO NOT REACHED:" so it is never mistaken for the behaviour under test.

// quietLog is a single node's log cut below the cursors of its quiet pairs.
type quietLog struct {
	dir        string
	db         uint64
	cold       string // the document of the quiet pair
	coldSlot   uint16
	coldCursor uint64 // the cursor of the quiet pair's record
	ids        []string
	first      uint64 // the first sequence the log retains
}

// clampFailSlot fails the apply of every record of one slot while slot is set (the slot plus one,
// so zero means none), as a store write failure would.
type clampFailSlot struct {
	*DocumentApplier
	slot atomic.Uint32
}

func (a *clampFailSlot) FillWithResult(batch storage.KVBatch, rec AppliedRecord) ([]byte, error) {
	if target := a.slot.Load(); target != 0 && uint32(rec.Slot)+1 == target {
		return nil, errors.New("disk on fire")
	}
	return a.DocumentApplier.FillWithResult(batch, rec)
}

// failApplyOf makes node fail the apply of every record of slot until the returned function is
// called.
func failApplyOf(t *testing.T, node *Node, slot uint16) (stop func()) {
	t.Helper()
	documents, ok := node.writer.cfg.Applier.(*DocumentApplier)
	if !ok {
		t.Fatalf("the node's applier is %T, want *DocumentApplier", node.writer.cfg.Applier)
	}
	failer := &clampFailSlot{DocumentApplier: documents}
	failer.slot.Store(uint32(slot) + 1)
	node.writer.cfg.Applier = failer
	return func() { failer.slot.Store(0) }
}

func clampWrite(t *testing.T, node *Node, id, name string, insert bool) {
	t.Helper()
	doc := u30iUser(id, name, 1)
	var err error
	if insert {
		_, err = node.Insert(context.Background(), u30iDB, "User", doc)
	} else {
		_, err = node.Upsert(context.Background(), u30iDB, "User", doc)
	}
	if err != nil {
		t.Fatalf("writing %s: %v", id, err)
	}
}

// clampFillers inserts count documents outside the slots in avoid and returns their ids.
func clampFillers(t *testing.T, node *Node, prefix string, count int, avoid ...uint16) []string {
	t.Helper()
	var ids []string
	for i := 0; len(ids) < count; i++ {
		id := fmt.Sprintf("%s%d", prefix, i)
		slot := node.slotOf(u30iDB, "User", id)
		skip := false
		for _, other := range avoid {
			skip = skip || slot == other
		}
		if skip {
			continue
		}
		clampWrite(t, node, id, "first", true)
		ids = append(ids, id)
	}
	return ids
}

// openQuietNode opens a single node on a new directory with small log segments and database app
// with bucket User { Name, Age }.
func openQuietNode(t *testing.T) (*Node, string, uint64) {
	t.Helper()
	dir := t.TempDir()
	node := u30iOpenNoCleanup(t, dir)
	t.Cleanup(func() { _ = node.Close() })
	node.SetLogSegmentBytes(4 << 10)
	ctx := context.Background()
	db, err := node.CreateDatabase(ctx, u30iDB)
	if err != nil {
		t.Fatalf("CreateDatabase: %v", err)
	}
	if _, err := node.CreateBucket(ctx, u30iDB, "User", Field{Name: "Name", Type: "string"}, Field{Name: "Age", Type: "int"}, Field{Name: "City", Type: "string"}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	// A new node's first segment is empty: its header is the old one, and the first write goes to a
	// segment with a checksummed header. A log cut removes the empty one at its first pass; these
	// tests start after that, on a log whose first segment holds sequence 1.
	if removed, _, err := node.wal.RemoveOldestSynced(2); err != nil || !removed {
		t.Fatalf("removing the empty first segment = %v, %v", removed, err)
	}
	return node, dir, db
}

// quietLogOpen writes one document, then fillers into other pairs, then cuts the log below its
// tail, and leaves the node open. The quiet pair's cursor is below the first retained sequence.
func quietLogOpen(t *testing.T, fillers int) (*Node, quietLog) {
	t.Helper()
	node, dir, db := openQuietNode(t)
	log := quietLog{dir: dir, db: db, cold: "cold", coldSlot: node.slotOf(u30iDB, "User", "cold")}
	clampWrite(t, node, log.cold, "first", true)
	log.ids = append([]string{log.cold}, clampFillers(t, node, "f", fillers, log.coldSlot)...)
	log.coldCursor = node.pairs.Snapshot(log.coldSlot, db).TailCursor
	if err := node.TruncateLogBelow(node.wal.LastSequence()); err != nil {
		t.Fatal(err)
	}
	var err error
	if log.first, err = node.wal.FirstSequence(); err != nil {
		t.Fatal(err)
	}
	if log.coldCursor == 0 || log.first <= log.coldCursor+1 {
		t.Fatalf("SCENARIO NOT REACHED: the quiet pair's cursor is %d and the log begins at %d", log.coldCursor, log.first)
	}
	return node, log
}

// quietLogClosed is quietLogOpen with the node closed.
func quietLogClosed(t *testing.T, fillers int) quietLog {
	t.Helper()
	node, log := quietLogOpen(t, fillers)
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	return log
}

// openQuiet opens the node on dir for a test that expects it to open.
func openQuiet(t *testing.T, dir string) *Node {
	t.Helper()
	node, err := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: dir}))
	if err != nil {
		t.Fatalf("the node did not open on %s: %v", dir, err)
	}
	t.Cleanup(func() { _ = node.Close() })
	return node
}

// requireReadable reads every id until it answers with name: a restarted node holds its pairs for a
// few seconds.
func requireReadable(t *testing.T, node *Node, ids []string, name string) {
	t.Helper()
	for _, id := range ids {
		deadline := time.Now().Add(30 * time.Second)
		for {
			doc, err := node.Get(context.Background(), u30iDB, "User", id)
			if err == nil {
				if got := u30iString(t, doc, "Name"); got != name {
					t.Fatalf("%s has Name %q, want %q", id, got, name)
				}
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("%s is not readable: %v", id, err)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
}

// TestNodeOpensAfterItsLogWasTruncatedBelowThePairRecords is T-B1 and the bug's own name: a node
// whose log was cut below the cursors of its quiet pairs opens, serves every document, and opens
// again after every pair was written again.
func TestNodeOpensAfterItsLogWasTruncatedBelowThePairRecords(t *testing.T) {
	log := quietLogClosed(t, 80)

	node := openQuiet(t, log.dir)
	requireReadable(t, node, log.ids, "first")
	for _, id := range log.ids {
		clampWrite(t, node, id, "second", false)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}

	again := openQuiet(t, log.dir)
	requireReadable(t, again, log.ids, "second")
}

// TestRecoverPairReplaysFromTheHorizonAfterATruncation: a recovery whose pair record is below
// the first retained sequence starts there instead of failing, for a pair whose next write
// failed its apply (a), a pair with no record (b) and a pair whose record has no cursor (c).
func TestRecoverPairReplaysFromTheHorizonAfterATruncation(t *testing.T) {
	ctx := context.Background()

	t.Run("a pair with a cursor below the horizon", func(t *testing.T) {
		node, log := quietLogOpen(t, 80)
		stop := failApplyOf(t, node, log.coldSlot)
		if _, err := node.Upsert(ctx, u30iDB, "User", u30iUser(log.cold, "second", 1)); err == nil {
			t.Fatal("the write answered success while its apply was failing")
		}
		stop()
		if node.pairs.Snapshot(log.coldSlot, log.db).Flags&flagReplayNeeded == 0 {
			t.Fatal("SCENARIO NOT REACHED: the failed apply did not fence the pair")
		}
		if err := node.recoverPair(ctx, log.coldSlot, log.db); err != nil {
			t.Fatalf("recoverPair = %v, want the recovery to start at the log's first sequence %d", err, log.first)
		}
		if node.pairs.Snapshot(log.coldSlot, log.db).Flags&flagReplayNeeded != 0 {
			t.Fatal("the fence is still up after the recovery")
		}
		requireReadable(t, node, []string{log.cold}, "second")
	})

	t.Run("a pair with no record", func(t *testing.T) {
		node, log := quietLogOpen(t, 80)
		var fresh string
		for i := 0; fresh == ""; i++ {
			if id := fmt.Sprintf("fresh%d", i); node.pairs.Snapshot(node.slotOf(u30iDB, "User", id), log.db).TailCursor == 0 {
				fresh = id
			}
		}
		slot := node.slotOf(u30iDB, "User", fresh)
		stop := failApplyOf(t, node, slot)
		if _, err := node.Insert(ctx, u30iDB, "User", u30iUser(fresh, "second", 1)); err == nil {
			t.Fatal("the first write answered success while its apply was failing")
		}
		stop()
		if err := node.recoverPair(ctx, slot, log.db); err != nil {
			t.Fatalf("recoverPair of a pair with no record = %v, want the recovery to start at the log's first sequence %d", err, log.first)
		}
		requireReadable(t, node, []string{fresh}, "second")
	})

	t.Run("a pair whose record has no cursor", func(t *testing.T) {
		node, log := quietLogOpen(t, 80)
		if err := node.Close(); err != nil {
			t.Fatal(err)
		}
		rewritePairRecord(t, log.dir, log.coldSlot, log.db, func(applied cluster.Position, _, ordinal uint64) (cluster.Position, uint64, uint64) {
			return applied, 0, ordinal
		})
		reopened := openQuiet(t, log.dir)
		stop := failApplyOf(t, reopened, log.coldSlot)
		var failed error
		for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(20 * time.Millisecond) {
			_, failed = reopened.Upsert(ctx, u30iDB, "User", u30iUser(log.cold, "second", 1))
			if failed != nil && reopened.pairs.Snapshot(log.coldSlot, log.db).Flags&flagReplayNeeded != 0 {
				break
			}
		}
		stop()
		if reopened.pairs.Snapshot(log.coldSlot, log.db).Flags&flagReplayNeeded == 0 {
			t.Fatalf("SCENARIO NOT REACHED: the failed apply did not fence the pair (last answer %v)", failed)
		}
		if err := reopened.recoverPair(ctx, log.coldSlot, log.db); err != nil {
			t.Fatalf("recoverPair of a pair whose record has cursor 0 = %v, want the recovery to start at the log's first sequence", err)
		}
		requireReadable(t, reopened, []string{log.cold}, "second")
	})
}

// rewritePairRecord rewrites the 32-byte pair record of one pair of the closed node in dir through
// the vouched store with a synced commit, so the vouched open keeps it.
func rewritePairRecord(t *testing.T, dir string, slot uint16, db uint64, change func(applied cluster.Position, cursor, ordinal uint64) (cluster.Position, uint64, uint64)) {
	t.Helper()
	kv, err := openVouchedTestKV(t, filepath.Join(dir, "badger"), storage.BadgerTuning{MemTableMB: 32})
	if err != nil {
		t.Fatalf("opening the vouched store in %s: %v", dir, err)
	}
	raw, found := rawRecord(t, kv, slot, db)
	if !found || len(raw) != localPairRecordLen {
		_ = kv.Close()
		t.Fatalf("SCENARIO NOT REACHED: the pair record of slot %d is %d bytes (found %v)", slot, len(raw), found)
	}
	applied := cluster.Position{Epoch: beUint64(raw[0:]), Seq: beUint64(raw[8:])}
	applied, cursor, ordinal := change(applied, beUint64(raw[16:]), beUint64(raw[24:]))
	putPositionRecord(t, kv, slot, db, applied, cursor, ordinal)
	if err := kv.Sync(); err != nil {
		_ = kv.Close()
		t.Fatalf("syncing the vouched store: %v", err)
	}
	if err := kv.Close(); err != nil {
		t.Fatal(err)
	}
}

func beUint64(b []byte) uint64 {
	return uint64(b[0])<<56 | uint64(b[1])<<48 | uint64(b[2])<<40 | uint64(b[3])<<32 | uint64(b[4])<<24 | uint64(b[5])<<16 | uint64(b[6])<<8 | uint64(b[7])
}

// gapLog is a log in which one pair was written three times with a cut between the second record
// and the third, so the first record of the pair the log holds does not follow its first.
type gapLog struct {
	dir      string
	db       uint64
	id       string
	slot     uint16
	first    uint64
	one, two pairSnapshot
	three    pairSnapshot
}

// pairSnapshot is the part of a pair a test rewinds.
type pairSnapshot struct {
	applied cluster.Position
	cursor  uint64
	ordinal uint64
}

func snapshotOf(node *Node, slot uint16, db uint64) pairSnapshot {
	pair := node.pairs.Snapshot(slot, db)
	return pairSnapshot{applied: pair.AppliedPos, cursor: pair.TailCursor, ordinal: pair.Ordinal}
}

// gapLogOpen builds the gap log and leaves the node open.
func gapLogOpen(t *testing.T) (*Node, gapLog) {
	t.Helper()
	node, dir, db := openQuietNode(t)
	log := gapLog{dir: dir, db: db, id: "gap-p", slot: node.slotOf(u30iDB, "User", "gap-p")}
	clampWrite(t, node, log.id, "one", true)
	log.one = snapshotOf(node, log.slot, db)
	clampFillers(t, node, "a", 60, log.slot)
	clampWrite(t, node, log.id, "two", false)
	log.two = snapshotOf(node, log.slot, db)
	clampFillers(t, node, "b", 60, log.slot)
	clampWrite(t, node, log.id, "three", false)
	log.three = snapshotOf(node, log.slot, db)
	clampFillers(t, node, "c", 5, log.slot)
	if err := node.TruncateLogBelow(log.three.cursor); err != nil {
		t.Fatal(err)
	}
	var err error
	if log.first, err = node.wal.FirstSequence(); err != nil {
		t.Fatal(err)
	}
	if log.first <= log.two.cursor || log.first > log.three.cursor || log.three.applied.Seq != log.one.applied.Seq+2 {
		t.Fatalf("SCENARIO NOT REACHED: the log begins at %d, the pair's records are at %d, %d, %d", log.first, log.one.cursor, log.two.cursor, log.three.cursor)
	}
	return node, log
}

// rewindToOne puts the pair record and the pair in memory back at the pair's first write.
func (log gapLog) rewindToOne(t *testing.T, node *Node) {
	t.Helper()
	putPositionRecord(t, node.kv, log.slot, log.db, log.one.applied, log.one.cursor, log.one.ordinal)
	if err := node.kv.Sync(); err != nil {
		t.Fatal(err)
	}
	node.pairs.With(log.slot, log.db, func(p *cluster.Pair) {
		p.AppliedPos, p.TailCursor, p.Ordinal = log.one.applied, log.one.cursor, log.one.ordinal
		p.Flags |= flagReplayNeeded
	})
}

// TestAPairWhoseNextRecordIsGoneRefusesTheOpen: the pair record is rewritten to the pair's first
// write through the vouched store with a synced commit (a raw write to the closed store lies above
// the marker and the vouched open discards it, so the test would pass for the wrong reason), the
// segments through the second write are gone, and the open refuses with the hole.
func TestAPairWhoseNextRecordIsGoneRefusesTheOpen(t *testing.T) {
	node, log := gapLogOpen(t)
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	rewritePairRecord(t, log.dir, log.slot, log.db, func(cluster.Position, uint64, uint64) (cluster.Position, uint64, uint64) {
		return log.one.applied, log.one.cursor, log.one.ordinal
	})
	kv, err := openVouchedTestKV(t, filepath.Join(log.dir, "badger"), storage.BadgerTuning{MemTableMB: 32})
	if err != nil {
		t.Fatal(err)
	}
	raw, found := rawRecord(t, kv, log.slot, log.db)
	_ = kv.Close()
	if !found || beUint64(raw[8:]) != log.one.applied.Seq {
		t.Fatalf("SCENARIO NOT REACHED: the vouched open kept the pair record at seq %d, want %d", beUint64(raw[8:]), log.one.applied.Seq)
	}

	reopened, err := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: log.dir}))
	if err == nil {
		applied := reopened.pairs.Snapshot(log.slot, log.db).AppliedPos
		_ = reopened.Close()
		t.Fatalf("the node opened with the pair's second record gone; its applied position is %s, the third write's is %s", applied, log.three.applied)
	}
	var hole *LogHoleError
	if !errors.As(err, &hole) {
		t.Fatalf("the open was refused with %T (%v), want a *LogHoleError", err, err)
	}
	if hole.Slot != log.slot || hole.DB != log.db || hole.Applied != log.one.applied || hole.Next != log.three.applied || hole.NextCursor != log.three.cursor || hole.First != log.first {
		t.Errorf("the hole names %+v, want slot %d database %d applied %s next %s at %d, first %d", hole, log.slot, log.db, log.one.applied, log.three.applied, log.three.cursor, log.first)
	}
	if !strings.Contains(err.Error(), log.dir) || !strings.Contains(err.Error(), filepath.Join(log.dir, "wal")) {
		t.Errorf("the refusal does not name the ring directory %s and its log directory: %v", log.dir, err)
	}
	// The refusal is stable: it wrote nothing, so the next start meets the same hole.
	_, again := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: log.dir}))
	var hole2 *LogHoleError
	if !errors.As(again, &hole2) || *hole2 != *hole {
		t.Fatalf("the second open = %v, want the same hole %+v", again, hole)
	}
}

// TestARecoveryAcrossAGapKeepsThePairFenced is T-B7, the run-time arm: the recovery answers the
// hole, the pair's applied position is unchanged and the fence stays.
func TestARecoveryAcrossAGapKeepsThePairFenced(t *testing.T) {
	node, log := gapLogOpen(t)
	log.rewindToOne(t, node)

	err := node.recoverPair(context.Background(), log.slot, log.db)
	var hole *LogHoleError
	if !errors.As(err, &hole) {
		t.Fatalf("recoverPair = %v (%T), want a *LogHoleError", err, err)
	}
	after := node.pairs.Snapshot(log.slot, log.db)
	if after.AppliedPos != log.one.applied {
		t.Errorf("the pair's applied position is %s, want %s unchanged: the third record was applied across the gap", after.AppliedPos, log.one.applied)
	}
	if after.Flags&flagReplayNeeded == 0 {
		t.Error("the fence was lifted over an unapplied record")
	}
	if again := node.recoverPair(context.Background(), log.slot, log.db); !errors.As(again, &hole) {
		t.Errorf("the next recovery = %v, want the hole again", again)
	}
}

// TestABootReplayRetryBelowTheHorizonIsRefused is T-B3, a guard: a pair a boot replay stopped at a
// cursor below the first retained sequence stays fenced. The retry pass is not clamped. A single
// node has no report sink (startBootReplay reports nothing when the node has no cluster), so the
// test reads the fence, not a reported error. [BREAK: clamp startBootReplay's cursor]
func TestABootReplayRetryBelowTheHorizonIsRefused(t *testing.T) {
	node, log := quietLogOpen(t, 80)
	var passes atomic.Int64
	previousPass, previousMin, previousMax := bootReplayPass, bootReplayMin, bootReplayMax
	bootReplayPass, bootReplayMin, bootReplayMax = func() { passes.Add(1) }, 5*time.Millisecond, 20*time.Millisecond
	t.Cleanup(func() { bootReplayPass, bootReplayMin, bootReplayMax = previousPass, previousMin, previousMax })

	node.pairs.With(log.coldSlot, log.db, func(p *cluster.Pair) { p.Flags |= flagReplayNeeded | flagBootReplay })
	node.own.Defer(log.coldSlot, log.db)
	node.startBootReplay(map[pairKey]struct{}{{log.coldSlot, log.db}: {}}, log.coldCursor)
	for deadline := time.Now().Add(20 * time.Second); passes.Load() < 5 && node.own.isDeferred(log.coldSlot, log.db); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("SCENARIO NOT REACHED: %d retry passes ran", passes.Load())
		}
	}
	if !node.own.isDeferred(log.coldSlot, log.db) {
		t.Fatal("the retry pass released a pair whose stopped cursor is below the log's first sequence")
	}
	if node.pairs.Snapshot(log.coldSlot, log.db).Flags&flagReplayNeeded == 0 {
		t.Fatal("the fence of the pair was lifted by a retry that cannot read its record")
	}
	if _, err := node.Upsert(context.Background(), u30iDB, "User", u30iUser(log.cold, "second", 1)); err == nil {
		t.Fatal("a write to the pair was accepted while its boot replay was refused")
	}
}

// markerFloorBelowTheHorizon runs a node whose store sync carries a floor of 2 (a boot hold, as a
// kill before a later sync leaves), cuts its log above that and closes it.
func markerFloorBelowTheHorizon(t *testing.T) quietLog {
	t.Helper()
	node, dir, db := openQuietNode(t)
	node.floor.holdBoot(2)
	log := quietLog{dir: dir, db: db}
	log.ids = clampFillers(t, node, "m", 80)
	if err := node.TruncateLogBelow(node.wal.LastSequence()); err != nil {
		t.Fatal(err)
	}
	var err error
	if log.first, err = node.wal.FirstSequence(); err != nil {
		t.Fatal(err)
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	if _, floor := markerOf(t, filepath.Join(dir, "badger")); floor >= log.first {
		t.Fatalf("SCENARIO NOT REACHED: the marker's floor is %d, the log begins at %d", floor, log.first)
	}
	return log
}

// TestAStoreFloorBelowTheHorizonRefusesTheOpen is T-B4, a guard: a sync marker whose floor is
// below the first retained sequence means the log lacks records whose commits the vouched cut may
// have discarded, and the open stays refused. [BREAK: clamp the floor too]
func TestAStoreFloorBelowTheHorizonRefusesTheOpen(t *testing.T) {
	log := markerFloorBelowTheHorizon(t)
	for attempt := 1; attempt <= 2; attempt++ {
		node, err := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: log.dir}))
		if err == nil {
			_ = node.Close()
			t.Fatalf("start %d: the node opened with the marker's floor below the log's first sequence %d", attempt, log.first)
		}
		if !errors.Is(err, storage.ErrBelowHorizon) {
			t.Fatalf("start %d: the open was refused with %v, want the horizon refusal", attempt, err)
		}
	}
}

// TestAStoreFloorRefusalCarriesTheNodesAdvice: the refusal of T-B4 ends in the advice for this
// node, as every other refusal of the ring directory does.
func TestAStoreFloorRefusalCarriesTheNodesAdvice(t *testing.T) {
	log := markerFloorBelowTheHorizon(t)
	_, err := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: log.dir}))
	if err == nil {
		t.Fatal("the node opened")
	}
	var refusal *RingStoreRefusal
	if !errors.As(err, &refusal) {
		t.Fatalf("the refusal is %T (%v), want a *RingStoreRefusal with the node's advice", err, err)
	}
	if !strings.Contains(refusal.Advice, log.dir) {
		t.Errorf("the advice does not name %s: %s", log.dir, refusal.Advice)
	}
}

// TestARecoveryUnderAnUnreadableLogDirectoryLeavesThePairFenced is the cluster/wire arm of T-B5, a
// guard: a log directory that cannot be listed is not an empty log. It is red only against a clamp
// built on the unchecked WAL.FirstSequence, which reads such a directory as empty, starts the scan
// past every record and lifts the fence over an unapplied write. [BREAK: build the clamp on
// FirstSequence]
func TestARecoveryUnderAnUnreadableLogDirectoryLeavesThePairFenced(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads any directory")
	}
	node, log := quietLogOpen(t, 80)
	stop := failApplyOf(t, node, log.coldSlot)
	if _, err := node.Upsert(context.Background(), u30iDB, "User", u30iUser(log.cold, "second", 1)); err == nil {
		t.Fatal("the write answered success while its apply was failing")
	}
	stop()
	walDir := filepath.Join(log.dir, "wal")
	if err := os.Chmod(walDir, 0o300); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(walDir, 0o700) })
	if _, err := os.ReadDir(walDir); err == nil {
		t.Fatal("SCENARIO NOT REACHED: the log directory is readable")
	}
	if err := node.recoverPair(context.Background(), log.coldSlot, log.db); err == nil {
		t.Fatal("the recovery answered success while the log directory could not be listed")
	}
	if node.pairs.Snapshot(log.coldSlot, log.db).Flags&flagReplayNeeded == 0 {
		t.Fatal("the fence was lifted over a write that is not applied")
	}
}

// TestTheHoleCheckJudgesOnlyAReadyCursorBelowTheHorizon: a pair whose record the log cannot be
// held against is not refused. (a) A pair this node left after a seed: no record, and the log
// holds records of it that do not start at its first write. (c) A fenced pair whose owed records
// lie below another pair's recovery start. [BREAK: judge every pair whose first delivered record
// does not follow]
func TestTheHoleCheckJudgesOnlyAReadyCursorBelowTheHorizon(t *testing.T) {
	t.Run("a pair with no record", func(t *testing.T) {
		node, dir, db := openQuietNode(t)
		leftID := "left-after-seed"
		slot := node.slotOf(u30iDB, "User", leftID)
		clampWrite(t, node, leftID, "one", true)
		clampFillers(t, node, "a", 80, slot)
		if err := node.TruncateLogBelow(node.wal.LastSequence()); err != nil {
			t.Fatal(err)
		}
		clampWrite(t, node, leftID, "two", false)
		clampWrite(t, node, leftID, "three", false)
		last := snapshotOf(node, slot, db)
		first, err := node.wal.FirstSequence()
		if err != nil {
			t.Fatal(err)
		}
		if err := node.Close(); err != nil {
			t.Fatal(err)
		}
		if first <= 2 {
			t.Fatalf("SCENARIO NOT REACHED: the log begins at %d", first)
		}
		deletePairRecord(t, dir, slot, db)

		reopened := openQuiet(t, dir)
		requireReadable(t, reopened, []string{leftID}, "three")
		if got := reopened.pairs.Snapshot(slot, db).AppliedPos; got != last.applied {
			t.Errorf("the pair applied %s, want %s", got, last.applied)
		}
	})

	t.Run("a pair owed records below another pair's recovery start", func(t *testing.T) {
		node, log := gapLogOpen(t)
		other := node.slotOf(u30iDB, "User", "other-quiet")
		for i := 0; other == log.slot; i++ {
			other = node.slotOf(u30iDB, "User", fmt.Sprintf("other-quiet%d", i))
		}
		// The other pair is fenced and has no record, so its recovery starts at the horizon.
		node.pairs.With(other, log.db, func(p *cluster.Pair) { p.Flags |= flagReplayNeeded })
		log.rewindInMemory(node)
		if err := node.recoverPair(context.Background(), other, log.db); err != nil {
			t.Fatalf("recoverPair of another pair = %v: the owing pair, which its own recovery judges, was judged by this scan", err)
		}
		if got := node.pairs.Snapshot(log.slot, log.db).AppliedPos; got != log.one.applied {
			t.Errorf("another pair's recovery moved the owing pair to %s, want %s", got, log.one.applied)
		}
	})
}

// rewindInMemory puts only the pair in memory at the first write, with its record untouched.
func (log gapLog) rewindInMemory(node *Node) {
	node.pairs.With(log.slot, log.db, func(p *cluster.Pair) {
		p.AppliedPos, p.TailCursor, p.Ordinal = log.one.applied, log.one.cursor, log.one.ordinal
		p.Flags |= flagReplayNeeded
	})
}

// deletePairRecord deletes one 32-byte pair record of the closed node in dir through the vouched
// store with a synced commit.
func deletePairRecord(t *testing.T, dir string, slot uint16, db uint64) {
	t.Helper()
	kv, err := openVouchedTestKV(t, filepath.Join(dir, "badger"), storage.BadgerTuning{MemTableMB: 32})
	if err != nil {
		t.Fatal(err)
	}
	batch := kv.NewBatch()
	defer batch.Discard()
	if err := batch.Delete(LocalPairRecordKey(slot, db)); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(true); err != nil {
		t.Fatal(err)
	}
	if err := kv.Sync(); err != nil {
		t.Fatal(err)
	}
	if err := kv.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestAnEpochOpenerFollowsAQuietPair: the record that follows a pair's applied position is the
// next sequence of its epoch or an epoch's opener whose PrevEnd is that position. A single node
// writes one epoch only, so the rule is tested where the judge reads it. [BREAK: require the next
// sequence in the same epoch]
func TestAnEpochOpenerFollowsAQuietPair(t *testing.T) {
	applied := cluster.Position{Epoch: 3, Seq: 9}
	cases := []struct {
		name    string
		pos     cluster.Position
		prevEnd cluster.Position
		want    bool
	}{
		{"the next sequence of the epoch", cluster.Position{Epoch: 3, Seq: 10}, cluster.Position{}, true},
		{"an opener whose PrevEnd is the applied position", cluster.Position{Epoch: 4, Seq: 1}, applied, true},
		{"an opener whose PrevEnd is below the applied position", cluster.Position{Epoch: 4, Seq: 1}, cluster.Position{Epoch: 3, Seq: 8}, false},
		{"an opener whose PrevEnd is above the applied position", cluster.Position{Epoch: 4, Seq: 1}, cluster.Position{Epoch: 3, Seq: 10}, false},
		{"a later sequence of the epoch", cluster.Position{Epoch: 3, Seq: 11}, cluster.Position{}, false},
		{"the next sequence of another epoch", cluster.Position{Epoch: 4, Seq: 10}, applied, false},
		{"an opener of an older epoch", cluster.Position{Epoch: 2, Seq: 1}, applied, false},
	}
	for _, c := range cases {
		if got := recordFollowsApplied(applied, c.pos, c.prevEnd); got != c.want {
			t.Errorf("%s: recordFollowsApplied(%s, %s, %s) = %v, want %v", c.name, applied, c.pos, c.prevEnd, got, c.want)
		}
	}
}

// TestAMissingMiddleSegmentRefusesTheOpen is T-B10, a guard that pins the reader's refusal of a
// missing segment between retained ones at the node's open. [BREAK: clamp past the gap]
func TestAMissingMiddleSegmentRefusesTheOpen(t *testing.T) {
	node, dir, _ := openQuietNode(t)
	clampFillers(t, node, "g", 120)
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	segments, err := filepath.Glob(filepath.Join(dir, "wal", "wal_*.log"))
	if err != nil || len(segments) < 3 {
		t.Fatalf("SCENARIO NOT REACHED: %d segments (%v)", len(segments), err)
	}
	if err := os.Remove(segments[len(segments)/2]); err != nil {
		t.Fatal(err)
	}
	reopened, err := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: dir}))
	if err == nil {
		_ = reopened.Close()
		t.Fatal("the node opened with a segment missing between retained ones")
	}
	if !strings.Contains(err.Error(), "the log has a hole") {
		t.Fatalf("the open was refused with %v, want the log's hole", err)
	}
}

// swallowOwed answers errOwedNotHeld for every record of one slot, as the reconciler does for a pair
// this node's copy set no longer names.
type swallowOwed struct {
	PairAdvancer
	slot uint16
}

func (a swallowOwed) Advance(slot uint16, db uint64, step AdvanceStep) error {
	if slot == a.slot {
		return errOwedNotHeld
	}
	return a.PairAdvancer.Advance(slot, db, step)
}

// TestAJudgedRecordLeftUnappliedDoesNotMakeTheNextOneAHole: a pair is judged once per scan. When the
// judged record is refused with errOwedNotHeld it stays unapplied, and the pair's next record would
// not follow the applied position; it must not be judged again. [BREAK: judge every record]
func TestAJudgedRecordLeftUnappliedDoesNotMakeTheNextOneAHole(t *testing.T) {
	node, _, db := openQuietNode(t)
	id := "owed-p"
	slot := node.slotOf(u30iDB, "User", id)
	clampWrite(t, node, id, "one", true)
	one := snapshotOf(node, slot, db)
	clampFillers(t, node, "a", 80, slot)
	if err := node.TruncateLogBelow(node.wal.LastSequence()); err != nil {
		t.Fatal(err)
	}
	clampWrite(t, node, id, "two", false)
	clampWrite(t, node, id, "three", false)
	first, err := node.wal.FirstSequence()
	if err != nil {
		t.Fatal(err)
	}
	if one.cursor+1 >= first {
		t.Fatalf("SCENARIO NOT REACHED: the pair's cursor is %d and the log begins at %d", one.cursor, first)
	}
	node.pairs.With(slot, db, func(p *cluster.Pair) {
		p.AppliedPos, p.TailCursor, p.Ordinal = one.applied, one.cursor, one.ordinal
	})
	node.writer.cfg.Advancer = swallowOwed{PairAdvancer: node.writer.cfg.Advancer, slot: slot}

	if err := node.tail.ScanBoot(context.Background(), first, first, newReplayDeferrals(nil, node.own.Defer)); err != nil {
		t.Fatalf("the scan = %v: the second record of a pair whose first retained record was judged and left unapplied was judged again", err)
	}
}

// TestAStoreFloorOneBelowTheHorizonRefusesAndAtTheHorizonOpens pins the boundary of the marker
// check: a floor of First-1 lacks one record and is refused, a floor of First lacks none.
// [BREAK: compare floor+1 with First]
func TestAStoreFloorOneBelowTheHorizonRefusesAndAtTheHorizonOpens(t *testing.T) {
	// The same writes cut the log at the same sequence every time, so a first run learns it.
	probe, _, _ := openQuietNode(t)
	clampFillers(t, probe, "m", 80)
	if err := probe.TruncateLogBelow(probe.wal.LastSequence()); err != nil {
		t.Fatal(err)
	}
	first, err := probe.wal.FirstSequence()
	if err != nil {
		t.Fatal(err)
	}
	if err := probe.Close(); err != nil {
		t.Fatal(err)
	}
	for _, offset := range []int{-1, 0} {
		node, dir, _ := openQuietNode(t)
		node.floor.holdBoot(uint64(int(first) + offset))
		clampFillers(t, node, "m", 80)
		if err := node.TruncateLogBelow(node.wal.LastSequence()); err != nil {
			t.Fatal(err)
		}
		if got, err := node.wal.FirstSequence(); err != nil || got != first {
			t.Fatalf("SCENARIO NOT REACHED: the log begins at %d (%v), the probe's run at %d", got, err, first)
		}
		if err := node.Close(); err != nil {
			t.Fatal(err)
		}
		if _, floor := markerOf(t, filepath.Join(dir, "badger")); floor != uint64(int(first)+offset) {
			t.Fatalf("SCENARIO NOT REACHED: the marker's floor is %d, want %d", floor, int(first)+offset)
		}
		reopened, err := OpenNode(context.Background(), vouchedTestConfig(t, NodeConfig{Dir: dir}))
		if offset == -1 {
			if err == nil {
				_ = reopened.Close()
				t.Fatalf("the node opened with the marker's floor %d one below the log's first sequence", int(first)-1)
			}
			continue
		}
		if err != nil {
			t.Fatalf("the node was refused with the marker's floor at the log's first sequence: %v", err)
		}
		_ = reopened.Close()
	}
}
