package wire

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
)

// The tests of the armed log cut of BUG-0829 (the C2 log cut spec, sections 4, 8 and 11). A test that
// expects a removal writes through small log segments, so a few dozen documents leave segments a cut
// can take. A check of the scenario fails with "SCENARIO NOT REACHED:" so it is never mistaken for the
// behaviour under test.

// cutWait bounds a call that must not block: it is the failing path's limit, never a wait a green run
// takes.
const cutWait = 20 * time.Second

// cutLogFiles lists the files of the node's log directory, sorted.
func cutLogFiles(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(filepath.Join(dir, "wal"))
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	slices.Sort(names)
	return names
}

// cutInsert inserts one User document, retrying the refusal a write racing the first reconcile pass
// of a new database can meet on a cluster node (ErrPairBusy, "retry in a moment").
func cutInsert(t *testing.T, node *Node, database, id string) {
	t.Helper()
	deadline := time.Now().Add(cutWait)
	for {
		_, err := node.Insert(context.Background(), database, "User", u30iUser(id, "first", 1))
		if err == nil {
			return
		}
		if !errors.Is(err, ErrPairBusy) || time.Now().After(deadline) {
			t.Fatalf("inserting %s into %s: %v", id, database, err)
		}
		time.Sleep(20 * time.Millisecond) // sleep-lint:allow retry of a refusal that says "retry in a moment"
	}
}

// cutLoad inserts count documents into database and returns their ids.
func cutLoad(t *testing.T, node *Node, database, prefix string, count int) []string {
	t.Helper()
	ids := make([]string, count)
	for i := range ids {
		ids[i] = fmt.Sprintf("%s%d", prefix, i)
		cutInsert(t, node, database, ids[i])
	}
	return ids
}

// cutNode is a single node with small log segments, database app and enough documents that its log
// holds several segments.
func cutNode(t *testing.T) (*Node, string, uint64) {
	t.Helper()
	node, dir, db := openQuietNode(t)
	cutLoad(t, node, u30iDB, "c", 60)
	if files := cutLogFiles(t, dir); len(files) < 4 {
		t.Fatalf("SCENARIO NOT REACHED: the log holds %d files after the load, want several segments", len(files))
	}
	return node, dir, db
}

// cutClusterNode is cutNode on a one-member cluster node: it has the parts only a cluster member has
// (the seed records, the seed source, the lease), which refusals 2, 4 and 5 read.
func cutClusterNode(t *testing.T) (*Node, string, uint64) {
	t.Helper()
	node, dir, db := cutEmptyClusterNode(t)
	cutLoad(t, node, u30iDB, "c", 60)
	if files := cutLogFiles(t, dir); len(files) < 4 {
		t.Fatalf("SCENARIO NOT REACHED: the log holds %d files after the load, want several segments", len(files))
	}
	return node, dir, db
}

// cutEmptyClusterNode is a one-member cluster node with small log segments and database app with
// bucket User, and no document.
func cutEmptyClusterNode(t *testing.T) (*Node, string, uint64) {
	t.Helper()
	dir := t.TempDir()
	node := s0OpenClusterNode(t, dir, nil)
	node.SetLogSegmentBytes(4 << 10)
	ctx := context.Background()
	db, err := node.CreateDatabaseRF(ctx, u30iDB, 1)
	if err != nil {
		t.Fatalf("CreateDatabaseRF: %v", err)
	}
	if _, err := node.CreateBucket(ctx, u30iDB, "User", Field{Name: "Name", Type: "string"}, Field{Name: "Age", Type: "int"}, Field{Name: "City", Type: "string"}); err != nil {
		t.Fatalf("CreateBucket: %v", err)
	}
	return node, dir, db
}

// cutAttempt runs one attempt and fails the test when it does not return: an attempt that blocks is a
// defect of its own, and the test must say so instead of running into the package's timeout.
func cutAttempt(t *testing.T, node *Node) LogCutOutcome {
	t.Helper()
	done := make(chan LogCutOutcome, 1)
	go func() { done <- node.AttemptLogCut(context.Background()) }()
	select {
	case outcome := <-done:
		return outcome
	case <-time.After(cutWait):
		t.Fatalf("the attempt did not return within %s", cutWait)
		return LogCutOutcome{}
	}
}

// cutRequireUntouched fails when the attempt removed a segment or the log's files changed.
func cutRequireUntouched(t *testing.T, dir string, before []string, outcome LogCutOutcome) {
	t.Helper()
	if outcome.Removed != 0 || outcome.Bytes != 0 {
		t.Errorf("the attempt removed %d segments (%d bytes), want none", outcome.Removed, outcome.Bytes)
	}
	if after := cutLogFiles(t, dir); !slices.Equal(before, after) {
		t.Errorf("the log's files changed:\nbefore %v\nafter  %v", before, after)
	}
}

// cutSetRecordState rewrites, in memory only, the state of the pair's seed record.
func cutSetRecordState(t *testing.T, node *Node, slot uint16, db uint64, state uint8) {
	t.Helper()
	recon := node.cl.seeding.Load().recon
	recon.mu.Lock()
	defer recon.mu.Unlock()
	pair := recon.pairs[reconcileKey{slot, db}]
	if pair == nil || !pair.present {
		t.Fatalf("SCENARIO NOT REACHED: slot %d of database %d has no seed record", slot, db)
	}
	pair.disk.State = state
}

// cutHeldWithCursor lists the pairs of db that have a log cursor, ascending by slot.
func cutHeldWithCursor(node *Node, db uint64) []uint16 {
	var slots []uint16
	for _, slot := range node.pairs.HeldSlots(db) {
		if node.pairs.Snapshot(slot, db).TailCursor != 0 {
			slots = append(slots, slot)
		}
	}
	return slots
}

// cutOpenSeed makes the node's seed source hold one pin, as a seed it serves does, until the returned
// function is called.
func cutOpenSeed(t *testing.T, node *Node) (closeSeed func()) {
	t.Helper()
	source := node.cl.seed
	id := [16]byte{0xC2}
	pin := &seedPin{id: id, snapshot: node.kv.NewSnapshot(), touched: time.Now()}
	source.mu.Lock()
	source.pins[id] = pin
	source.mu.Unlock()
	closed := false
	closeSeed = func() {
		if closed {
			return
		}
		closed = true
		source.mu.Lock()
		delete(source.pins, id)
		source.mu.Unlock()
		pin.snapshot.Discard()
	}
	t.Cleanup(closeSeed)
	if node.SeedPins() != 1 {
		t.Fatalf("SCENARIO NOT REACHED: the node serves %d seeds, want 1", node.SeedPins())
	}
	return closeSeed
}

// TestACutRefusesWhileAPairIsNotReady is T-C8, refusal 5: the proof of the cut is made for ready pairs,
// so one held pair that is seeding, retiring or retired stops it, and the sentence names the slot and
// its state. [BREAK: drop refusal 5]
func TestACutRefusesWhileAPairIsNotReady(t *testing.T) {
	node, dir, db := cutClusterNode(t)
	slots := cutHeldWithCursor(node, db)
	if len(slots) < 3 {
		t.Fatalf("SCENARIO NOT REACHED: %d pairs with a cursor, want 3", len(slots))
	}
	before := cutLogFiles(t, dir)
	cutSetRecordState(t, node, slots[1], db, machine.SeedSeeding)

	outcome := cutAttempt(t, node)
	want := fmt.Sprintf("log cut: not run. Slot %d of database app is seeding on this node.", slots[1])
	if !strings.HasPrefix(outcome.Refusal, want) {
		t.Fatalf("the cut gave no refusal while slot %d is seeding: Refusal = %q, want it to open %q", slots[1], outcome.Refusal, want)
	}
	if !strings.Contains(outcome.Refusal, "'status seeding'") {
		t.Errorf("the refusal %q does not say what to run", outcome.Refusal)
	}
	cutRequireUntouched(t, dir, before, outcome)

	// Two more, in the two other states: the lowest slot is the one named and the rest are counted.
	cutSetRecordState(t, node, slots[0], db, machine.SeedRetiring)
	cutSetRecordState(t, node, slots[2], db, machine.SeedRetired)
	outcome = cutAttempt(t, node)
	want = fmt.Sprintf("log cut: not run. Slot %d of database app is retiring on this node (and 2 more slots are not ready).", slots[0])
	if !strings.HasPrefix(outcome.Refusal, want) {
		t.Fatalf("Refusal = %q, want it to open %q", outcome.Refusal, want)
	}
	cutRequireUntouched(t, dir, before, outcome)

	for _, slot := range slots[:3] {
		cutSetRecordState(t, node, slot, db, machine.SeedReady)
	}
	if outcome = cutAttempt(t, node); strings.Contains(outcome.Refusal, "not ready") || strings.Contains(outcome.Refusal, "on this node") {
		t.Fatalf("every pair is ready again and the cut still refuses: %q", outcome.Refusal)
	}
}

// TestACutRefusesWhileASeedIsOpen is T-C8, refusal 4: a seed this node serves reads the log from where
// it started and nothing floors the cut for it (BUG-0839), so the cut waits. [BREAK: drop refusal 4]
func TestACutRefusesWhileASeedIsOpen(t *testing.T) {
	node, dir, _ := cutClusterNode(t)
	before := cutLogFiles(t, dir)
	closeSeed := cutOpenSeed(t, node)

	outcome := cutAttempt(t, node)
	want := "log cut: not run. This node is sending 1 slot copy to other members, and they read the log from where they started. It runs by itself when they finish; 'status seeding' shows them."
	if outcome.Refusal != want {
		t.Fatalf("the cut gave no refusal while a seed is open:\n got %q\nwant %q", outcome.Refusal, want)
	}
	cutRequireUntouched(t, dir, before, outcome)

	closeSeed()
	if outcome = cutAttempt(t, node); strings.Contains(outcome.Refusal, "slot cop") {
		t.Fatalf("the seed is closed and the cut still refuses: %q", outcome.Refusal)
	}
}

// TestACutWaitsForTheCommittedState is T-C9, refusal 2: a node that was told of an epoch it has not
// applied cannot say which slots it holds, so it does not cut. [BREAK: drop refusal 2]
func TestACutWaitsForTheCommittedState(t *testing.T) {
	node, dir, _ := cutClusterNode(t)
	before := cutLogFiles(t, dir)
	committed := node.topology.Committed()
	node.cl.lease.MarkBehind(committed+1, false)
	if _, behind := node.cl.lease.BehindEpoch(committed); !behind {
		t.Fatal("SCENARIO NOT REACHED: the node does not read as behind its epoch")
	}

	outcome := cutAttempt(t, node)
	want := fmt.Sprintf("log cut: not run. This node has not finished applying cluster epoch %d, so it cannot say which slots it holds. It runs by itself once the node has caught up; 'nodes' shows each member's state.", committed+1)
	if outcome.Refusal != want {
		t.Fatalf("the cut gave no refusal while the node is behind its epoch:\n got %q\nwant %q", outcome.Refusal, want)
	}
	cutRequireUntouched(t, dir, before, outcome)
}

// TestACutNeedsTheClusterVersionThatCarriesIt is T-C9, refusal 1, and the rollback rule it carries: no
// cut happens while a member could still be rolled back to a build that cannot open a cut directory.
// [BREAK: drop refusal 1; compare with cluster.StateLevel instead of Raft.ClusterVersion]
func TestACutNeedsTheClusterVersionThatCarriesIt(t *testing.T) {
	versionRefusal := "log cut: not run. " + cluster.RequireFeature(7, cluster.FeatureLogCut).Error()
	if !strings.Contains(versionRefusal, "the log cut (CUT_LOG_ONCE) needs cluster version 8") || !strings.Contains(versionRefusal, "'finalize to 8'") {
		t.Fatalf("SCENARIO NOT REACHED: the feature's refusal reads %q", versionRefusal)
	}

	t.Run("a directory at version 7 is refused until it is finalized", func(t *testing.T) {
		dir := ru1Written(t)
		node := ru1MustOpen(t, dir, nil, nil)
		defer ru1Close(t, node)
		if got := node.raft.ClusterVersion(); got != 7 {
			t.Fatalf("SCENARIO NOT REACHED: the node runs cluster version %d, want 7", got)
		}
		before := cutLogFiles(t, dir)
		outcome := cutAttempt(t, node)
		if outcome.Refusal != versionRefusal {
			t.Fatalf("the cut gave no refusal at cluster version 7:\n got %q\nwant %q", outcome.Refusal, versionRefusal)
		}
		cutRequireUntouched(t, dir, before, outcome)

		ru1Finalize(t, node, 7, 8)
		if outcome = cutAttempt(t, node); strings.Contains(outcome.Refusal, "cluster version") {
			t.Fatalf("the cluster is finalized to 8 and the cut still refuses: %q", outcome.Refusal)
		}
	})

	t.Run("a single node bootstrapped by this build passes at once", func(t *testing.T) {
		node, _, _ := cutNode(t)
		if got := node.raft.ClusterVersion(); got != cluster.FeatureLogCut.Level {
			t.Fatalf("SCENARIO NOT REACHED: a fresh node runs cluster version %d, want %d", got, cluster.FeatureLogCut.Level)
		}
		if outcome := cutAttempt(t, node); strings.Contains(outcome.Refusal, "cluster version") {
			t.Fatalf("a node bootstrapped at the build's level is refused: %q", outcome.Refusal)
		}
	})

	t.Run("a one-member cluster bootstrapped by this build passes at once", func(t *testing.T) {
		node, _, _ := cutClusterNode(t)
		if outcome := cutAttempt(t, node); strings.Contains(outcome.Refusal, "cluster version") {
			t.Fatalf("a cluster bootstrapped at the build's level is refused: %q", outcome.Refusal)
		}
	})
}

// TestTheCheapRefusalsAskNoCopyAndTakeNoPairLock is the lock half of T-C15: refusals 1 to 5 are read
// from memory, so an attempt they stop returns while another goroutine holds a pair's lock. An attempt
// that sampled first would wait for that lock. [BREAK: sample before the cheap refusals]
func TestTheCheapRefusalsAskNoCopyAndTakeNoPairLock(t *testing.T) {
	node, dir, db := cutClusterNode(t)
	before := cutLogFiles(t, dir)
	cutOpenSeed(t, node)
	slot := cutHeldWithCursor(node, db)[0]

	locked, release := make(chan struct{}), make(chan struct{})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		node.pairs.With(slot, db, func(*cluster.Pair) {
			close(locked)
			<-release
		})
	}()
	<-locked
	defer func() {
		close(release)
		<-finished
	}()

	done := make(chan LogCutOutcome, 1)
	go func() { done <- node.AttemptLogCut(context.Background()) }()
	select {
	case outcome := <-done:
		if !strings.Contains(outcome.Refusal, "is sending 1 slot copy") {
			t.Fatalf("no refusal while a seed is open: Refusal = %q", outcome.Refusal)
		}
		cutRequireUntouched(t, dir, before, outcome)
	case <-time.After(cutWait):
		t.Fatalf("the attempt waited for the lock of slot %d although a cheap refusal stands", slot)
	}
}

// cutDropDatabase commits the drop of database db on node, as a drop database statement would.
func cutDropDatabase(t *testing.T, node *Node, db uint64) {
	t.Helper()
	version := int64(0)
	for _, database := range node.raft.State().Databases {
		if uint64(database.ID) == db {
			version = database.SchemaVersion
		}
	}
	if _, err := node.propose(context.Background(), cluster.CommandDropDatabase, bsonDoc(bsonI64("id", int64(db)), bsonI64("schema_version", version))); err != nil {
		t.Fatalf("dropping database %d: %v", db, err)
	}
	if _, known := node.topology.Database(db); known {
		t.Fatalf("SCENARIO NOT REACHED: database %d still has a row after its drop was committed", db)
	}
}

// TestACutRefusesOnAnUnknownDatabaseRow is T-H1d: the walk cannot place a held pair whose database has
// no committed row, so it refuses, and says which of the two cases it is: an id the state has not
// given out yet (this node is behind) or one it gave out before (the database was dropped). It never
// passes the pair over. The pairs are placed in the node by hand and by a committed drop, because the
// harness, which lives in another package, has no way to commit a drop database.
// [BREAK: skip a database Topology.Database does not know, in Node.walkDatabase]
func TestACutRefusesOnAnUnknownDatabaseRow(t *testing.T) {
	t.Run("an id the state has not given out", func(t *testing.T) {
		node, dir, _ := cutNode(t)
		before := cutLogFiles(t, dir)
		const unlisted = 9001
		node.pairs.With(7, unlisted, func(pair *cluster.Pair) {
			pair.AppliedPos, pair.TailCursor = cluster.Position{Epoch: 1, Seq: 1}, 2
		})
		defer node.pairs.Drop(7, unlisted)

		outcome := cutAttempt(t, node)
		want := "log cut: not run. This node holds slot 7 of database #9001, which its cluster state does not know yet, so it cannot say who else holds the slot. " +
			"It runs by itself once this node has caught up; 'nodes' shows each member's state."
		if outcome.Refusal != want {
			t.Fatalf("removed %d segments with database #9001 unknown: Refusal = %q, want %q", outcome.Removed, outcome.Refusal, want)
		}
		cutRequireUntouched(t, dir, before, outcome)
	})

	t.Run("a dropped database whose pairs are still held", func(t *testing.T) {
		// A one-voter node has no reconciler, so the pairs of the dropped database stay held.
		node, dir, db := cutNode(t)
		before := cutLogFiles(t, dir)
		held := cutHeldWithCursor(node, db)
		if len(held) == 0 {
			t.Fatal("SCENARIO NOT REACHED: the node holds no written pair of the database")
		}
		cutDropDatabase(t, node, db)

		outcome := cutAttempt(t, node)
		want := fmt.Sprintf("log cut: not run. This node still holds slot %d of database #%d, which was dropped. It runs by itself once the dropped database's slots are gone from this node.", slices.Min(held), db)
		if outcome.Refusal != want {
			t.Fatalf("removed %d segments with database #%d dropped and its pairs held: Refusal = %q, want %q", outcome.Removed, db, outcome.Refusal, want)
		}
		cutRequireUntouched(t, dir, before, outcome)
	})

	t.Run("a dropped database on a cluster node", func(t *testing.T) {
		// A cluster node's reconciler retires the pairs of a database with no row, so the rule that every
		// held pair must be ready takes over from the walk. Whichever of the two speaks, nothing is removed.
		node, dir, db := cutClusterNode(t)
		before := cutLogFiles(t, dir)
		cutDropDatabase(t, node, db)
		deadline := time.Now().Add(cutWait)
		for {
			outcome := cutAttempt(t, node)
			cutRequireUntouched(t, dir, before, outcome)
			retired := strings.Contains(outcome.Refusal, fmt.Sprintf("of database #%d is retired on this node", db))
			if !retired && !strings.Contains(outcome.Refusal, fmt.Sprintf("of database #%d, which was dropped.", db)) {
				t.Fatalf("an attempt with the pairs of the dropped database #%d held gave the refusal %q, want the walk's or the not-ready rule's", db, outcome.Refusal)
			}
			if retired {
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("SCENARIO NOT REACHED: the reconciler did not retire the pairs of the dropped database within %s", cutWait)
			}
			time.Sleep(5 * time.Millisecond)
		}
	})
}

// cutOnStage runs fn at each stage of every attempt until the test ends. Set it before the attempt
// starts: the attempt's goroutine is the only reader.
func cutOnStage(t *testing.T, fn func(n *Node, stage cutStage)) {
	t.Helper()
	atLogCut = fn
	t.Cleanup(func() { atLogCut = nil })
}

// cutSecondDatabase creates database name with bucket User and loads count documents into it.
func cutSecondDatabase(t *testing.T, node *Node, name string, count int) []string {
	t.Helper()
	ctx := context.Background()
	if _, err := node.CreateDatabase(ctx, name); err != nil {
		t.Fatalf("CreateDatabase %s: %v", name, err)
	}
	if _, err := node.CreateBucket(ctx, name, "User", Field{Name: "Name", Type: "string"}, Field{Name: "Age", Type: "int"}, Field{Name: "City", Type: "string"}); err != nil {
		t.Fatalf("CreateBucket in %s: %v", name, err)
	}
	return cutLoad(t, node, name, "l", count)
}

// cutRequireNames fails unless every id of database reads back with Name name.
func cutRequireNames(t *testing.T, node *Node, database string, ids []string, name string) {
	t.Helper()
	for _, id := range ids {
		doc, err := node.Get(context.Background(), database, "User", id)
		if err != nil {
			t.Fatalf("%s of database %s is not readable: %v", id, database, err)
		}
		if got := u30iString(t, doc, "Name"); got != name {
			t.Fatalf("%s of database %s has Name %q, want %q", id, database, got, name)
		}
	}
}

// cutFirstSequence is the first sequence the log retains.
func cutFirstSequence(t *testing.T, node *Node) uint64 {
	t.Helper()
	first, err := node.wal.FirstSequenceChecked()
	if err != nil {
		t.Fatal(err)
	}
	return first
}

// TestTheLogShrinksPastQuietPairs is T-C1, the bug's acceptance on a single member: a pair written
// once and then left idle no longer holds the log. The cut removes every segment below the cut point
// and no other, and after a restart every document of the idle and of the loaded database reads back.
// [BREAK: floor on every pair's cursor]
func TestTheLogShrinksPastQuietPairs(t *testing.T) {
	node, dir, _ := openQuietNode(t)
	clampWrite(t, node, "cold", "first", true)
	loaded := cutSecondDatabase(t, node, "load", 120)
	before, err := node.wal.RetentionView()
	if err != nil {
		t.Fatal(err)
	}

	outcome := cutAttempt(t, node)
	want, wantBytes := before.RemovableThrough(outcome.CutAt - 1)
	if outcome.Removed == 0 || outcome.Removed != want || outcome.Bytes != wantBytes {
		t.Fatalf("the cut removed %d segments (%d bytes), want %d of %d (%d bytes): %+v", outcome.Removed, outcome.Bytes, want, before.Segments, wantBytes, outcome)
	}
	if !outcome.Done || outcome.Refusal != "" || outcome.NothingBelow || outcome.QuietPassed == 0 {
		t.Fatalf("the outcome is %+v, want Done with quiet pairs passed and no refusal", outcome)
	}
	after, err := node.wal.RetentionView()
	if err != nil {
		t.Fatal(err)
	}
	if after.Segments != before.Segments-want || cutFirstSequence(t, node) > outcome.CutAt {
		t.Fatalf("the log holds %d segments from log sequence %d, want %d segments and a first sequence at or below the cut point %d",
			after.Segments, after.FirstSequence, before.Segments-want, outcome.CutAt)
	}
	if again := cutAttempt(t, node); again.Removed != 0 || !again.NothingBelow {
		t.Fatalf("a second attempt = %+v, want nothing below the cut point", again)
	}

	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := u30iOpen(t, dir)
	cutRequireNames(t, reopened, u30iDB, []string{"cold"}, "first")
	cutRequireNames(t, reopened, "load", loaded, "first")
}

// TestAFailedStoreSyncCutsNothing is T-C6: the store sync before the removals is the data-safety
// step, so an attempt whose sync fails removes nothing and says which disk to check.
// [BREAK: remove after the failed sync; sync after the removals]
func TestAFailedStoreSyncCutsNothing(t *testing.T) {
	node, dir, _ := cutNode(t)
	before := cutLogFiles(t, dir)
	node.cut.sync = func() error { return errors.New("disk on fire") }

	outcome := cutAttempt(t, node)
	want := "log cut: not run. Syncing the store before the cut failed: disk on fire. Nothing was removed and the cut stays armed; it is tried again at the next retention tick. Check the disk under " + filepath.Join(dir, "badger") + "."
	if outcome.Refusal != want {
		t.Errorf("Refusal = %q, want %q", outcome.Refusal, want)
	}
	cutRequireUntouched(t, dir, before, outcome)

	node.cut.sync = node.kv.Sync
	if outcome = cutAttempt(t, node); outcome.Removed == 0 || !outcome.Done {
		t.Fatalf("with the store sync working the attempt = %+v, want segments removed", outcome)
	}
}

// TestACutWaitsWhileTheSyncMarkerIsBelowTheCutPoint: a store sync that returns nil has not always
// written the sync marker, and a node killed with a marker whose log floor is below the log's first
// sequence refuses to open. So an attempt reads the marker's floor after its sync and removes nothing
// while that floor is below the cut point. [BREAK: take the sync's nil as proof of the marker]
func TestACutWaitsWhileTheSyncMarkerIsBelowTheCutPoint(t *testing.T) {
	node, dir, _ := cutNode(t)
	before := cutLogFiles(t, dir)
	syncs := 0
	node.cut.sync = func() error { syncs++; return node.kv.Sync() }
	node.cut.markerFloor = func() (uint64, bool) { return 2, true }

	outcome := cutAttempt(t, node)
	want := fmt.Sprintf("log cut: not run. The store's sync marker says the log is needed from sequence 2, below the cut point %d, after %d store syncs", outcome.CutAt, cutSyncTries)
	if !strings.HasPrefix(outcome.Refusal, want) {
		t.Errorf("Refusal = %q, want it to open %q", outcome.Refusal, want)
	}
	if syncs != cutSyncTries {
		t.Errorf("the attempt synced the store %d times, want %d", syncs, cutSyncTries)
	}
	cutRequireUntouched(t, dir, before, outcome)

	node.cut.markerFloor = node.kv.VouchedMarkerFloor
	if outcome = cutAttempt(t, node); outcome.Removed == 0 || !outcome.Done {
		t.Fatalf("with the marker read from the store the attempt = %+v, want segments removed", outcome)
	}
	if floor, vouched := node.kv.VouchedMarkerFloor(); !vouched || floor < outcome.CutAt {
		t.Errorf("after the cut the marker's floor is %d (vouched %v), want at least the cut point %d", floor, vouched, outcome.CutAt)
	}
}

// cutPin is a source of one log floor that a test raises and releases.
type cutPin struct{ floor atomic.Uint64 }

func cutAddPin(node *Node) *cutPin {
	pin := &cutPin{}
	node.floors.add(func() []PinnedFloor {
		if floor := pin.floor.Load(); floor != 0 {
			return []PinnedFloor{{Kind: PinCatchUp, Slot: 7, DB: 1, Floor: floor}}
		}
		return nil
	})
	return pin
}

// TestACutWaitsForACatchUpPin is T-C7: a catch-up or a seed that starts after the sample reads the log
// from its pin, so the pins are read again before every removal and no removal reaches a pinned
// record. [BREAK: read P once, before the loop]
func TestACutWaitsForACatchUpPin(t *testing.T) {
	t.Run("a pin in the oldest segment holds every removal", func(t *testing.T) {
		node, dir, _ := cutNode(t)
		node.cut.pinWait = 150 * time.Millisecond
		before := cutLogFiles(t, dir)
		pin := cutAddPin(node)
		first := cutFirstSequence(t, node)
		cutOnStage(t, func(_ *Node, stage cutStage) {
			if stage == cutSampled {
				pin.floor.Store(first + 1)
			}
		})

		outcome := cutAttempt(t, node)
		want := fmt.Sprintf("log cut: stopped after 0 segments. The oldest segment is held by a catch-up being served for slot 7 of database app (from log sequence %d).", first+1)
		if !strings.HasPrefix(outcome.Refusal, want) || outcome.Done {
			t.Errorf("the outcome is %+v, want a refusal that opens %q", outcome, want)
		}
		cutRequireUntouched(t, dir, before, outcome)

		pin.floor.Store(0)
		atLogCut = nil
		if outcome = cutAttempt(t, node); outcome.Removed == 0 || !outcome.Done {
			t.Fatalf("removed %d segments after the pin was released: %+v", outcome.Removed, outcome)
		}
	})

	t.Run("a pin that appears during the removals stops them below it", func(t *testing.T) {
		node, _, _ := cutNode(t)
		node.cut.pinWait = 150 * time.Millisecond
		pin := cutAddPin(node)
		first := cutFirstSequence(t, node)
		pinned := first + (node.wal.SyncedSequence()-first)/2
		cutOnStage(t, func(_ *Node, stage cutStage) {
			if stage == cutRemoved {
				pin.floor.Store(pinned)
			}
		})

		outcome := cutAttempt(t, node)
		if kept := cutFirstSequence(t, node); kept > pinned {
			t.Fatalf("the cut removed log sequence %d, which a catch-up pinned: the log now begins at %d", pinned, kept)
		}
		if outcome.Removed == 0 || outcome.Done || !strings.Contains(outcome.Refusal, "is held by a catch-up being served for slot 7") {
			t.Fatalf("the outcome is %+v, want some segments removed, then a stop that names the pin", outcome)
		}

		pin.floor.Store(0)
		atLogCut = nil
		if outcome = cutAttempt(t, node); outcome.Removed == 0 || !outcome.Done {
			t.Fatalf("removed %d segments after the pin was released: %+v", outcome.Removed, outcome)
		}
	})
}

// TestAPairThatWakesAfterTheSampleKeepsItsRecord is T-C10: the log's synced sequence is read before
// any pair lock, so a record a quiet pair appends after its lock was read is above the cut point and
// is kept, whatever is written behind it. [BREAK: read S after the pair locks]
func TestAPairThatWakesAfterTheSampleKeepsItsRecord(t *testing.T) {
	node, dir, db := cutNode(t)
	slot := node.slotOf(u30iDB, "User", "c0")
	var woken uint64
	cutOnStage(t, func(n *Node, stage cutStage) {
		if stage != cutLocked || woken != 0 {
			return
		}
		clampWrite(t, n, "c0", "woken", false)
		woken = n.pairs.Snapshot(slot, db).TailCursor
		cutFillPast(t, n, "w", woken, slot)
	})

	// On this goroutine: the stage function writes, and a write that fails must end the test here.
	outcome := node.AttemptLogCut(context.Background())
	if woken == 0 {
		t.Fatal("SCENARIO NOT REACHED: the attempt did not reach the stage after the pair locks")
	}
	if first := cutFirstSequence(t, node); first > woken {
		t.Fatalf("the cut removed log sequence %d, appended after the sample: the log now begins at %d (K = %d)", woken, first, outcome.CutAt)
	}
	if outcome.Removed == 0 || outcome.CutAt > woken {
		t.Fatalf("removed %d segments at K = %d, want some removed and K at or below the woken record at %d", outcome.Removed, outcome.CutAt, woken)
	}

	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	reopened := u30iOpen(t, dir)
	cutRequireNames(t, reopened, u30iDB, []string{"c0"}, "woken")
}

// cutArmedAttempt runs one attempt as the retention tick starts it on the sentinel.
func cutArmedAttempt(t *testing.T, node *Node) LogCutOutcome {
	t.Helper()
	if !node.cut.begin() {
		t.Fatal("an attempt is already running")
	}
	defer node.cut.end()
	outcome, _ := node.attemptLogCut(context.Background(), true)
	return outcome
}

// TestADisarmedCutRemovesNothing is the sentinel arm of T-C16: an operator who removes the sentinel
// has disarmed the cut, also when an attempt is already past its store sync. [BREAK: drop the stat
// before the first removal]
func TestADisarmedCutRemovesNothing(t *testing.T) {
	node, dir, _ := cutNode(t)
	before := cutLogFiles(t, dir)
	sentinel := filepath.Join(dir, cutSentinelName)
	if err := os.WriteFile(sentinel, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	cutOnStage(t, func(_ *Node, stage cutStage) {
		if stage == cutSynced {
			if err := os.Remove(sentinel); err != nil {
				t.Errorf("removing the sentinel: %v", err)
			}
		}
	})

	outcome := cutArmedAttempt(t, node)
	if want := "log cut: disarmed. ring/CUT_LOG_ONCE was removed, so nothing was cut."; outcome.Refusal != want {
		t.Errorf("removed %d segments after the sentinel was taken away: Refusal = %q, want %q", outcome.Removed, outcome.Refusal, want)
	}
	if outcome.Removed != 0 {
		t.Errorf("the disarmed attempt removed %d segments", outcome.Removed)
	}
	if after := cutLogFiles(t, dir); !slices.Equal(before, after) {
		t.Errorf("the log's files changed:\nbefore %v\nafter  %v", before, after)
	}

	atLogCut = nil
	if err := os.WriteFile(sentinel, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if outcome = cutArmedAttempt(t, node); outcome.Removed == 0 || !outcome.Done {
		t.Fatalf("with the sentinel in place the armed attempt = %+v, want segments removed", outcome)
	}
}

// TestASecondAttemptDoesNothingWhileOneRuns: one attempt runs at a time, so two cuts never read the
// pins or remove segments side by side. The park is taken once through an atomic flag, so a second
// attempt that is wrongly let in runs through the stage function and fails the assertions instead of
// parking the test. [BREAK: drop the claim]
func TestASecondAttemptDoesNothingWhileOneRuns(t *testing.T) {
	node, dir, _ := cutNode(t)
	parked, release := make(chan struct{}), make(chan struct{})
	var taken atomic.Bool
	cutOnStage(t, func(_ *Node, stage cutStage) {
		if stage == cutSampled && taken.CompareAndSwap(false, true) {
			close(parked)
			<-release
		}
	})
	before := cutLogFiles(t, dir)
	first := make(chan LogCutOutcome, 1)
	go func() { first <- node.AttemptLogCut(context.Background()) }()
	<-parked

	second := cutAttempt(t, node)
	after := cutLogFiles(t, dir)
	close(release)
	if want := "log cut: not run. Another attempt of the log cut is running on this node"; !strings.HasPrefix(second.Refusal, want) || second.Removed != 0 {
		t.Errorf("the second attempt = %+v, want a refusal that opens %q", second, want)
	}
	if len(before) != len(after) {
		t.Errorf("the second attempt changed the log's files while the first was parked: %d files before, %d after", len(before), len(after))
	}
	if outcome := <-first; outcome.Removed == 0 || !outcome.Done {
		t.Errorf("the first attempt = %+v, want segments removed", outcome)
	}
}
