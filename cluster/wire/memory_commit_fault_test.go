package wire

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
)

// refusingCommitKV is a store whose next armed commit of a batch that holds a memory database's key fails
// and commits nothing, as a volatile store that refuses a write does. Batches of the background passes,
// which hold no such key, are left alone, so the fault lands on the write under test.
type refusingCommitKV struct {
	Store
	stores *StoreSet
	armed  atomic.Bool
	// volatileCommits counts the commits of batches that hold a memory database's key, so a test can wait
	// for the background passes to go quiet before it arms the fault.
	volatileCommits atomic.Int64
}

var (
	errRefusedCommit = errors.New("the store refused the commit")
	errStageRefused  = errors.New("the stage fault refused the step")
)

func (k *refusingCommitKV) NewBatch() storage.KVBatch {
	return &refusingCommitBatch{KVBatch: k.Store.NewBatch(), store: k}
}

func (b *refusingCommitBatch) Set(key, value []byte) error {
	if b.store.stores.volatileKey(key) {
		b.volatile = true
	}
	return b.KVBatch.Set(key, value)
}

type refusingCommitBatch struct {
	storage.KVBatch
	store    *refusingCommitKV
	volatile bool
}

func (b *refusingCommitBatch) Commit(sync bool) error {
	if b.volatile {
		b.store.volatileCommits.Add(1)
	}
	if b.volatile && b.store.armed.CompareAndSwap(true, false) {
		b.Discard()
		return errRefusedCommit
	}
	return b.KVBatch.Commit(sync)
}

// TestFailedCommitOfAnUnloggedStepReleasesTheLogFloorOnASingleNode: [the release of the
// floor hold sat after the early return on a commit error, so a memory pair, which gets no record from the
// log, pinned the floor for good and the log was never cut]. The step goes straight to the advancer: the
// pipelined write path of a single node settles its own hold, so only the advancer shows the leak.
func TestFailedCommitOfAnUnloggedStepReleasesTheLogFloorOnASingleNode(t *testing.T) {
	node := openMemoryNode(t, 0)
	db, err := node.database(context.Background(), "cache")
	if err != nil {
		t.Fatal(err)
	}
	slot := freeSlot(t, node.kv, db)
	advancer, ok := node.writer.cfg.Advancer.(*LocalAdvancer)
	if !ok {
		t.Fatalf("SCENARIO NOT REACHED: the advancer is %T", node.writer.cfg.Advancer)
	}
	err = advancer.Advance(slot, db, AdvanceStep{
		Stage: func(storage.KVBatch, *cluster.Pair) (AdvanceTo, error) {
			return AdvanceTo{Applied: cluster.Position{Epoch: 1, Seq: 1}, Ordinal: 1}, nil
		},
		Commit:   func(storage.KVBatch, bool) error { return errRefusedCommit },
		Appended: func() bool { return false },
	})
	if !errors.Is(err, errRefusedCommit) {
		t.Fatalf("SCENARIO NOT REACHED: the step returned %v", err)
	}
	if at, held := holdOf(node.floor, pairKey{slot, db}); held {
		t.Fatalf("the log floor is held at %d after an unlogged step whose commit failed", at)
	}
}

// openRefusingMemoryNode opens a cluster node whose reconciler works on a refusingCommitKV, wrapped in through
// ClusterOptions.SeedStore: the seeding driver reads the store from the moment the node opens, so a swap of
// recon.cfg.Store afterwards is a data race.
func openRefusingMemoryNode(t *testing.T) (*Node, *refusingCommitKV) {
	t.Helper()
	refusing := &refusingCommitKV{}
	node := openMemoryClusterNodeWith(t, t.TempDir(), func(opts *ClusterOptions) {
		opts.SeedStore = func(inner Store) Store {
			refusing.Store = inner
			refusing.stores = inner.(*StoreSet)
			return refusing
		}
	})
	createMemoryDatabase(t, node)
	// The seeding driver commits the new pair's record after the database exists; armed before it is done,
	// the fault would land on that commit and not on the write under test.
	for quiet, last := 0, int64(-1); quiet < 5; time.Sleep(100 * time.Millisecond) {
		if now := refusing.volatileCommits.Load(); now == last {
			quiet++
		} else {
			quiet, last = 0, now
		}
	}
	return node, refusing
}

// TestFailedCommitOfAnUnloggedWriteReleasesTheLogFloorOnAClusterNode is the Reconciler's twin of the test above.
func TestFailedCommitOfAnUnloggedWriteReleasesTheLogFloorOnAClusterNode(t *testing.T) {
	node, refusing := openRefusingMemoryNode(t)
	refusing.armed.Store(true)
	if _, err := node.Insert(context.Background(), "cache", "Session", sessionDoc("s1", "ada")); err == nil {
		t.Fatal("SCENARIO NOT REACHED: the insert with a refused commit succeeded")
	}
	if at, held := node.floor.lowest(); held {
		t.Fatalf("the log floor is held at %d after a memory write whose commit failed: %+v", at, node.floor.lowestHold())
	}
}

// TestStageFailureOfAnUnloggedStepReleasesTheLogFloorOnASingleNode: [a staging failure returned before
// the release, so an unlogged step whose record was never staged kept its floor hold for the life of
// the process].
func TestStageFailureOfAnUnloggedStepReleasesTheLogFloorOnASingleNode(t *testing.T) {
	node := openMemoryNode(t, 0)
	db, err := node.database(context.Background(), "cache")
	if err != nil {
		t.Fatal(err)
	}
	slot := freeSlot(t, node.kv, db)
	advancer, ok := node.writer.cfg.Advancer.(*LocalAdvancer)
	if !ok {
		t.Fatalf("SCENARIO NOT REACHED: the advancer is %T", node.writer.cfg.Advancer)
	}
	restore := SetAdvanceFaultForTest(func(s uint16, d uint64) error {
		if s == slot && d == db {
			return errStageRefused
		}
		return nil
	})
	t.Cleanup(restore)
	err = advancer.Advance(slot, db, AdvanceStep{
		Stage: func(storage.KVBatch, *cluster.Pair) (AdvanceTo, error) {
			return AdvanceTo{Applied: cluster.Position{Epoch: 1, Seq: 1}, Ordinal: 1}, nil
		},
		Commit: func(storage.KVBatch, bool) error {
			t.Error("the commit ran after the stage fault")
			return nil
		},
		Appended: func() bool { return false },
	})
	if !errors.Is(err, errStageRefused) {
		t.Fatalf("SCENARIO NOT REACHED: the step returned %v", err)
	}
	if at, held := holdOf(node.floor, pairKey{slot, db}); held {
		t.Fatalf("the log floor is held at %d after an unlogged step whose staging failed", at)
	}
}

// TestStageFailureOfAnUnloggedWriteReleasesTheLogFloorOnAClusterNode is the Reconciler's twin of the test
// above.
func TestStageFailureOfAnUnloggedWriteReleasesTheLogFloorOnAClusterNode(t *testing.T) {
	node := openMemoryClusterNode(t, t.TempDir())
	createMemoryDatabase(t, node)
	ctx := context.Background()
	db, err := node.database(ctx, "cache")
	if err != nil {
		t.Fatal(err)
	}
	enc, err := encodeID("s1")
	if err != nil {
		t.Fatal(err)
	}
	slot := storage.SlotOf(storage.PlacementKey("cache", "Session", enc))
	restore := SetAdvanceFaultForTest(func(s uint16, d uint64) error {
		if s == slot && d == db {
			return errStageRefused
		}
		return nil
	})
	t.Cleanup(restore)
	if _, err := node.Insert(ctx, "cache", "Session", sessionDoc("s1", "ada")); !errors.Is(err, errStageRefused) {
		t.Fatalf("SCENARIO NOT REACHED: the insert whose staging failed returned %v", err)
	}
	if at, held := node.floor.lowest(); held {
		t.Fatalf("the log floor is held at %d after a memory write whose staging failed: %+v", at, node.floor.lowestHold())
	}
}

// TestFirstUnloggedWriteApplyFailureDoesNotFenceThePairUntilARestart: [a failed apply of
// the first write of a record-less memory pair set flagFirstApplyFailed, which only a replay of a logged
// record clears, and recoverPair said the write was "saved in this node's log" when it never was]. The
// pair is made record-less first, as a restart of a memory pair leaves it, so the failed write is the
// record-less row 9 the guard protects and the pair takes the next write with no restart.
func TestFirstUnloggedWriteApplyFailureDoesNotFenceThePairUntilARestart(t *testing.T) {
	node, refusing := openRefusingMemoryNode(t)
	ctx := context.Background()
	db, err := node.database(ctx, "cache")
	if err != nil {
		t.Fatal(err)
	}
	enc, err := encodeID("s1")
	if err != nil {
		t.Fatal(err)
	}
	slot := storage.SlotOf(storage.PlacementKey("cache", "Session", enc))
	bug0809ForgetRecord(t, node, slot, db)
	refusing.armed.Store(true)
	if _, err := node.Insert(ctx, "cache", "Session", sessionDoc("s1", "ada")); err == nil {
		t.Fatal("SCENARIO NOT REACHED: the insert with a refused commit succeeded")
	}
	var last error
	for range 25 {
		if _, last = node.Insert(ctx, "cache", "Session", sessionDoc("s1", "ada")); last == nil {
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if last != nil {
		t.Fatalf("the pair did not serve again after a failed first memory write, so it stays fenced until a restart: %v", last)
	}
}

// TestUnloggedWriteApplyFailureOnARecordlessPairIsNotMarkedAsAFirstApplyFailure covers the guard of
// markFirstApplyFailed for the case that reaches it: a pair with no record. The harness pair of the two tests
// above already has its record by the time the fault is armed, so Recordless is false and they pass with or
// without the guard. Here the record is forgotten first (as a restart of a memory pair leaves it), so the
// failed commit of the write that would create it is the record-less row 9 that marks flagFirstApplyFailed
// for a logged write, and a replay of a log record that an unlogged write never has would be the only way out.
func TestUnloggedWriteApplyFailureOnARecordlessPairIsNotMarkedAsAFirstApplyFailure(t *testing.T) {
	node, refusing := openRefusingMemoryNode(t)
	ctx := context.Background()
	db, err := node.database(ctx, "cache")
	if err != nil {
		t.Fatal(err)
	}
	enc, err := encodeID("s1")
	if err != nil {
		t.Fatal(err)
	}
	slot := storage.SlotOf(storage.PlacementKey("cache", "Session", enc))
	bug0809ForgetRecord(t, node, slot, db)
	refusing.armed.Store(true)
	if _, err := node.Insert(ctx, "cache", "Session", sessionDoc("s1", "ada")); err == nil {
		t.Fatal("SCENARIO NOT REACHED: the insert with a refused commit succeeded")
	}
	var fenced bool
	node.pairs.With(slot, db, func(p *cluster.Pair) { fenced = p.Flags&flagFirstApplyFailed != 0 })
	if fenced {
		t.Fatal("the pair is marked flagFirstApplyFailed after a failed unlogged write: no log record exists for a replay to clear it, so the pair stays fenced until a restart")
	}
}

// notSyncedBatch is a durable half that committed and then failed its sync.
type notSyncedBatch struct{ storage.KVBatch }

func (notSyncedBatch) Commit(bool) error {
	return fmt.Errorf("syncing a committed batch: %w", storage.ErrCommittedNotSynced)
}

func (notSyncedBatch) Discard() {}

// TestRoutedBatchCommitsTheVolatileHalfWhenTheDurableHalfIsOnlyNotSynced: [a durable half
// that committed and failed its sync returned early and discarded the volatile half, while callers treat
// ErrCommittedNotSynced as "committed, install the pair state"].
func TestRoutedBatchCommitsTheVolatileHalfWhenTheDurableHalfIsOnlyNotSynced(t *testing.T) {
	node := openMemoryNode(t, 0)
	key, value := []byte("memory-half-key"), []byte("kept")
	volatile := node.mem.NewBatch()
	if err := volatile.Set(key, value); err != nil {
		t.Fatal(err)
	}
	batch := &routedBatch{set: node.stores, durable: notSyncedBatch{}, volatile: volatile}
	if err := batch.Commit(true); !errors.Is(err, storage.ErrCommittedNotSynced) {
		t.Fatalf("Commit = %v, want ErrCommittedNotSynced", err)
	}
	snapshot := node.mem.NewSnapshot()
	defer snapshot.Discard()
	got, err := snapshot.Get(key)
	if err != nil || string(got) != string(value) {
		t.Fatalf("the volatile half is %q, %v after a durable half that was committed but not synced: the pair would install its state over a store that lacks the write", got, err)
	}
}

// committedNotSyncedBatch commits its keys and then reports that the sync failed, as Badger's
// Commit(true) does through storage.ErrCommittedNotSynced.
type committedNotSyncedBatch struct{ storage.KVBatch }

func (b committedNotSyncedBatch) Commit(sync bool) error {
	if err := b.KVBatch.Commit(sync); err != nil {
		return err
	}
	return fmt.Errorf("syncing a committed batch: %w", storage.ErrCommittedNotSynced)
}

func (b committedNotSyncedBatch) Discard() { b.KVBatch.Discard() }

// refusedCommitSubBatch discards its keys and refuses its commit, as a volatile store at fault does.
type refusedCommitSubBatch struct{ storage.KVBatch }

func (b refusedCommitSubBatch) Commit(bool) error {
	b.KVBatch.Discard()
	return errRefusedCommit
}

func (b refusedCommitSubBatch) Discard() { b.KVBatch.Discard() }

// mixedBatchVolatileFaultStore forces a mixed batch on the commit that writes the target memory
// document: its durable sub-batch commits with a synthetic durable key and reports the sync failure,
// and its volatile sub-batch refuses the commit. Batches of other writes pass through untouched.
type mixedBatchVolatileFaultStore struct {
	Store
	armed      atomic.Bool
	durableKey []byte
	targetKey  []byte
	stores     *StoreSet
}

func (k *mixedBatchVolatileFaultStore) memoryDatabase(db uint64) bool {
	return k.stores != nil && k.stores.memoryDatabase(db)
}

func (k *mixedBatchVolatileFaultStore) NewBatch() storage.KVBatch {
	return &mixedBatchVolatileFaultBatch{
		KVBatch:    k.Store.NewBatch(),
		store:      k,
		targetKey:  k.targetKey,
		stores:     k.stores,
		durableKey: k.durableKey,
	}
}

type mixedBatchVolatileFaultBatch struct {
	storage.KVBatch
	store      *mixedBatchVolatileFaultStore
	targetKey  []byte
	stores     *StoreSet
	durableKey []byte
	targeted   bool
}

func (b *mixedBatchVolatileFaultBatch) Set(key, value []byte) error {
	if b.targetKey != nil && string(key) == string(b.targetKey) {
		b.targeted = true
	}
	return b.KVBatch.Set(key, value)
}

func (b *mixedBatchVolatileFaultBatch) Commit(sync bool) error {
	routed, ok := b.KVBatch.(*routedBatch)
	if ok && routed.volatile != nil && b.targeted && b.store.armed.CompareAndSwap(true, false) {
		durable := routed.durable
		if durable == nil {
			durable = routed.set.durable.NewBatch()
		}
		if err := durable.Set(b.durableKey, []byte("durable-half")); err != nil {
			durable.Discard()
			return err
		}
		routed.durable = committedNotSyncedBatch{KVBatch: durable}
		routed.volatile = refusedCommitSubBatch{KVBatch: routed.volatile}
	}
	return b.KVBatch.Commit(sync)
}

// memoryInsertWriteRequest builds the owner WriteRequest for inserting id into cache.Session, as
// Node.Insert does, so a test can call Writer.Write directly and observe the pair before nodeSender
// recovers it.
func memoryInsertWriteRequest(t *testing.T, node *Node, id string, requestID [16]byte) WriteRequest {
	t.Helper()
	ref, err := node.bucket(context.Background(), "cache", "Session")
	if err != nil {
		t.Fatal(err)
	}
	docID, fields, err := ref.documentOp(sessionDoc(id, "ada"))
	if err != nil {
		t.Fatal(err)
	}
	encID, err := encodeID(docID)
	if err != nil {
		t.Fatal(err)
	}
	op := ref.template()
	op.Class = cluster.OpInsert
	op.EncID, op.IDValue = encID, stringValue(docID)
	op.Fields = fields
	return WriteRequest{Slot: ref.slot(encID), DBID: ref.dbID, Op: op, RequestID: requestID}
}

// armMixedBatchFault arms fault on the commit that writes s1's document into cache.Session, with a
// synthetic durable key in the same batch, and returns the pair's slot and database id.
func armMixedBatchFault(t *testing.T, node *Node, fault *mixedBatchVolatileFaultStore, id string) (slot uint16, db uint64) {
	t.Helper()
	ref, err := node.bucket(context.Background(), "cache", "Session")
	if err != nil {
		t.Fatal(err)
	}
	encID, err := encodeID(id)
	if err != nil {
		t.Fatal(err)
	}
	slot = ref.slot(encID)
	db = ref.dbID
	fault.durableKey = storage.Key(slot, db, machine.SystemBucketID, storage.NSDocuments, []byte("mixed-batch-durable"))
	fault.targetKey = storage.Key(slot, db, ref.entry.Decl.BucketID, storage.NSDocuments, encID)
	fault.armed.Store(true)
	return slot, db
}

func requirePartialMixedBatchAnswer(t *testing.T, err error) {
	t.Helper()
	if err == nil {
		t.Fatal("the write succeeded, want a failure saying the durable half is committed and the memory half was not stored")
	}
	if errors.Is(err, storage.ErrCommittedNotSynced) {
		t.Fatalf("the write whose memory half failed still matches storage.ErrCommittedNotSynced, so the pair installs a position past a document that was never stored: %v", err)
	}
	if !errors.Is(err, errRefusedCommit) {
		t.Fatalf("the write error lost the volatile commit failure: %v", err)
	}
	text := strings.ToLower(err.Error())
	for _, phrase := range []string{"durable half is committed", "memory half was not stored", "read first", "retry with the same request id"} {
		if !strings.Contains(text, phrase) {
			t.Errorf("the write error %q lacks %q", err.Error(), phrase)
		}
	}
}

// TestMixedBatchVolatileFailureOnTheReconcilerFencesThePair: [an earlier fix kept
// storage.ErrCommittedNotSynced on the volatile failure, so Reconciler.advanceLocked installed the
// pair past a memory document that was never stored and the answer called the write applied]. The
// real Reconciler path is driven through Writer.Write, so the pair is inspected before nodeSender
// recovers it; Get then proves the document is absent until a retry with the same request id.
func TestMixedBatchVolatileFailureOnTheReconcilerFencesThePair(t *testing.T) {
	ctx := context.Background()
	fault := &mixedBatchVolatileFaultStore{}
	node := openMemoryClusterNodeWith(t, t.TempDir(), func(opts *ClusterOptions) {
		opts.SeedStore = func(inner Store) Store {
			fault.Store = inner
			fault.stores = inner.(*StoreSet)
			return fault
		}
	})
	createMemoryDatabase(t, node)
	if _, err := node.Insert(ctx, "cache", "Session", sessionDoc("s0", "ada")); err != nil {
		t.Fatalf("the first insert: %v", err)
	}
	requestID := [16]byte{0xf1, 0x42, 0x05}
	req := memoryInsertWriteRequest(t, node, "s1", requestID)
	slot, db := armMixedBatchFault(t, node, fault, "s1")
	node.own.Acquire(slot, db)
	before := node.pairs.Snapshot(slot, db)
	_, err := node.writer.Write(ctx, req)
	requirePartialMixedBatchAnswer(t, err)
	if fault.armed.Load() {
		t.Fatal("SCENARIO NOT REACHED: the mixed batch fault was not consumed")
	}
	pair := node.pairs.Snapshot(slot, db)
	if pair.Flags&flagReplayNeeded == 0 {
		t.Fatalf("the pair is not fenced after its memory half failed: flags %#x", pair.Flags)
	}
	if pair.AppliedPos != before.AppliedPos {
		t.Fatalf("the pair moved from applied %s to %s although its memory document was never stored; flags %#x", before.AppliedPos, pair.AppliedPos, pair.Flags)
	}
	failedPos := cluster.Position{Epoch: pair.AppendedEpoch, Seq: pair.AppendedSeq}
	if failedPos.Zero() || failedPos == before.AppliedPos {
		t.Fatalf("SCENARIO NOT REACHED: the failed write took no new position (appended %s, applied before %s)", failedPos, before.AppliedPos)
	}
	snapshot := node.stores.durable.NewSnapshot()
	gotDurable, durableErr := snapshot.Get(fault.durableKey)
	snapshot.Discard()
	if durableErr != nil || string(gotDurable) != "durable-half" {
		t.Fatalf("the durable half is %q, %v in the durable store; the test needs it committed before the volatile failure", gotDurable, durableErr)
	}
	if _, getErr := node.Get(ctx, "cache", "Session", "s1"); getErr == nil {
		t.Fatal("the memory document is readable although its batch failed")
	}
	if recoverErr := node.recoverPair(ctx, slot, db); recoverErr != nil {
		t.Fatalf("recovering the fenced pair: %v", recoverErr)
	}
	afterRecovery := node.pairs.Snapshot(slot, db)
	if afterRecovery.Flags&flagReplayNeeded != 0 {
		t.Fatalf("the pair is still fenced after recovery: flags %#x", afterRecovery.Flags)
	}
	if afterRecovery.AppliedPos != before.AppliedPos {
		t.Fatalf("the replay installed the pair at applied %s after the failed unlogged write; want %s", afterRecovery.AppliedPos, before.AppliedPos)
	}
	if _, getErr := node.Get(ctx, "cache", "Session", "s1"); getErr == nil {
		t.Fatal("the memory document is readable after recovery although it was never stored: the replay applied a write that is not in the log")
	}
	node.own.Acquire(slot, db)
	retried, retryErr := node.writer.Write(ctx, req)
	if retryErr != nil {
		t.Fatalf("retrying with the same request id after recovery: %v", retryErr)
	}
	if retried.Pos == failedPos {
		t.Fatalf("the retry reused the failed position %s instead of ordering after it", failedPos)
	}
	if _, getErr := node.Get(ctx, "cache", "Session", "s1"); getErr != nil {
		t.Fatalf("reading the document after the retry with the same request id: %v", getErr)
	}
}

// TestWriterKeepsTheNotSyncedSignalWhenTheVolatileHalfOfAMixedBatchFails: [the old test pinned
// ErrCommittedNotSynced on a volatile failure, which made the pair install past a memory document
// that was never stored. The write must fence the pair, keep the durable half, and answer with the
// partial-commit failure instead].
func TestWriterKeepsTheNotSyncedSignalWhenTheVolatileHalfOfAMixedBatchFails(t *testing.T) {
	ctx := context.Background()
	fault := &mixedBatchVolatileFaultStore{}
	node := openMemoryClusterNodeWith(t, t.TempDir(), func(opts *ClusterOptions) {
		opts.SeedStore = func(inner Store) Store {
			fault.Store = inner
			fault.stores = inner.(*StoreSet)
			return fault
		}
	})
	createMemoryDatabase(t, node)
	if _, err := node.Insert(ctx, "cache", "Session", sessionDoc("s0", "ada")); err != nil {
		t.Fatalf("the first insert: %v", err)
	}
	slot, db := armMixedBatchFault(t, node, fault, "s1")
	before := node.pairs.Snapshot(slot, db).AppliedPos
	_, err := node.Insert(ctx, "cache", "Session", sessionDoc("s1", "ada"))
	requirePartialMixedBatchAnswer(t, err)
	if fault.armed.Load() {
		t.Fatal("SCENARIO NOT REACHED: the mixed batch fault was not consumed")
	}
	snapshot := node.stores.durable.NewSnapshot()
	defer snapshot.Discard()
	if got, getErr := snapshot.Get(fault.durableKey); getErr != nil || string(got) != "durable-half" {
		t.Fatalf("the durable half is %q, %v in the durable store; the test needs it committed before the volatile failure", got, getErr)
	}
	after := node.pairs.Snapshot(slot, db)
	if after.AppliedPos != before {
		t.Fatalf("the write moved the pair from applied %s to %s although its memory document was not stored", before, after.AppliedPos)
	}
	if after.Flags&flagReplayNeeded != 0 {
		t.Fatalf("the pair stayed fenced after the node recovered it: flags %#x", after.Flags)
	}
	if _, getErr := node.Get(ctx, "cache", "Session", "s1"); getErr == nil {
		t.Fatal("the memory document is readable although its batch failed")
	}
}

// partialReplayApplier fills each replayed record with one durable key and one volatile key, so a
// replay test can see which half of the record reached the store.
type partialReplayApplier struct{ durableKey, volatileKey []byte }

func (partialReplayApplier) Handles(byte) bool { return true }

func (partialReplayApplier) Precondition(uint16, uint64, cluster.Op) (cluster.Code, error) {
	return 0, nil
}

func (a partialReplayApplier) Fill(batch storage.KVBatch, rec AppliedRecord) error {
	if err := batch.Set(a.durableKey, []byte("replayed")); err != nil {
		return err
	}
	return batch.Set(a.volatileKey, []byte("replayed"))
}

// partialReplayAdvancer runs one replay step against a fresh batch of the StoreSet, as the
// Reconciler's Advancer does for a member pair.
type partialReplayAdvancer struct{ set *StoreSet }

func (a partialReplayAdvancer) Advance(slot uint16, db uint64, step AdvanceStep) error {
	batch := a.set.NewBatch()
	defer batch.Discard()
	pair := &cluster.Pair{}
	if _, err := step.Stage(batch, pair); err != nil {
		return err
	}
	return step.Commit(batch, false)
}

// TestReplayOfAPartiallyCommittedMixedBatchSkipsTheDurableHalf: the durable half committed before
// the memory half failed, so replaying the logged record must apply only its volatile keys; the
// durable key keeps the value the first commit stored.
func TestReplayOfAPartiallyCommittedMixedBatchSkipsTheDurableHalf(t *testing.T) {
	set, durable, volatile := storeSetFixture(t)
	durableKey := storage.Key(3, 7, machine.SystemBucketID, storage.NSDocuments, []byte("decl"))
	volatileKey := memoryDocumentKey(7, 42, "d1")
	batch := set.NewBatch()
	if err := batch.Set(durableKey, []byte("first")); err != nil {
		t.Fatal(err)
	}
	if err := batch.Commit(true); err != nil {
		t.Fatal(err)
	}
	encID, err := encodeID("d1")
	if err != nil {
		t.Fatal(err)
	}
	op := cluster.Op{Class: cluster.OpInsert, BucketID: 42, EncID: encID, IDValue: stringValue("d1")}
	body, err := cluster.EncodeOp(op)
	if err != nil {
		t.Fatal(err)
	}
	record := cluster.WALRecord{
		WALRecord: storage.WALRecord{Class: cluster.OpInsert, Body: body},
		Slot:      3, DB: 7, Pos: cluster.Position{Epoch: 1, Seq: 1}, Cursor: 7,
	}
	writer := NewWriter(WriterConfig{
		Pairs:    &cluster.PairSet{},
		KV:       set,
		Applier:  partialReplayApplier{durableKey: durableKey, volatileKey: volatileKey},
		Advancer: partialReplayAdvancer{set: set},
	})
	writer.partialReplays.Store(partialReplayKey{3, 7, record.Pos}, struct{}{})
	if err := writer.Replay(record); err != nil {
		t.Fatalf("replaying the partially committed record: %v", err)
	}
	durableSnap := durable.NewSnapshot()
	defer durableSnap.Discard()
	if got, getErr := durableSnap.Get(durableKey); getErr != nil || string(got) != "first" {
		t.Fatalf("the durable key is %q, %v after replay; want the first commit's value untouched", got, getErr)
	}
	volatileSnap := volatile.NewSnapshot()
	defer volatileSnap.Discard()
	if got, getErr := volatileSnap.Get(volatileKey); getErr != nil || string(got) != "replayed" {
		t.Fatalf("the volatile key is %q, %v after replay; want the memory half applied", got, getErr)
	}
	if _, pending := writer.partialReplays.Load(partialReplayKey{3, 7, record.Pos}); pending {
		t.Fatal("the partial replay marker outlived the replay")
	}
}
