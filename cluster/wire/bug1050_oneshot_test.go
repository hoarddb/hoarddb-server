package wire

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
	"github.com/hoarddb/hoarddb-server/store"
)

// u50CountingReader counts the reads a node's Fetcher makes through its reader and can fail the next
// ones, which is what a boot replay's memo is measured by.
type u50CountingReader struct {
	DeclarationReader
	declarationReads atomic.Int64
	nameReads        atomic.Int64
	vouchedReads     atomic.Int64
	failNext         atomic.Int64
}

// ReadVouched forwards a vouched read and counts it. Without this method the embedded interface hides the
// reader's own, the Fetcher falls back to the plain read, and a one-shot read that wrongly asked for a
// vouch could not be told from one that did not.
func (r *u50CountingReader) ReadVouched(ctx context.Context, owner cluster.Member, read DeclarationRead, asked int64) (VouchedRead, error) {
	r.vouchedReads.Add(1)
	return r.DeclarationReader.(VouchedDeclarationReader).ReadVouched(ctx, owner, read, asked)
}

func (r *u50CountingReader) ReadDeclaration(ctx context.Context, owner cluster.Member, read DeclarationRead) (map[uint16][]byte, bool, error) {
	r.declarationReads.Add(1)
	if r.failNext.Add(-1) >= 0 {
		return nil, false, errors.New("the owner did not answer")
	}
	return r.DeclarationReader.ReadDeclaration(ctx, owner, read)
}

func (r *u50CountingReader) ReadBucketName(ctx context.Context, owner cluster.Member, read DeclarationRead) (string, bool, error) {
	r.nameReads.Add(1)
	return r.DeclarationReader.ReadBucketName(ctx, owner, read)
}

func (r *u50CountingReader) reads() int64 { return r.declarationReads.Load() + r.nameReads.Load() }

// u50ColdRig is a one-node rig whose Fetcher reads through a counting reader and whose cache is cold, and
// the id and declaration slot of bucket User.
type u50ColdRig struct {
	*u40Rig
	reader   *u50CountingReader
	bucketID uint64
	slot     uint16
}

func u50NewColdRig(t *testing.T) *u50ColdRig {
	t.Helper()
	r := newU40Rig(t)
	bucketID := r.declaration().BucketID
	counting := &u50CountingReader{DeclarationReader: r.node.fetcher.cfg.Reader}
	config := r.node.fetcher.cfg
	config.Reader = counting
	r.node.fetcher = NewFetcher(config)
	r.node.schema = NewCacheSchema(r.node.fetcher)
	encID, err := store.EncodeComponent("User")
	if err != nil {
		t.Fatal(err)
	}
	placed, err := r.node.fetcher.placement(r.dbID, encID)
	if err != nil {
		t.Fatal(err)
	}
	return &u50ColdRig{u40Rig: r, reader: counting, bucketID: bucketID, slot: placed.Slot}
}

// replayOf is the engines the apply of a record of the replay of pair slot reads declarations through.
func (c *u50ColdRig) replayOf(slot uint16, declVersion int64, memo *declMemo) replayEngines {
	record := AppliedRecord{Slot: slot, DB: c.dbID, DeclMemo: memo}
	record.Op.DeclVersion = declVersion
	return (declaredEngines{node: c.node}).inPair(record).(replayEngines)
}

// TestAColdViewInsideASectionReadsOnceAndStoresNothing (BUG-1050): the apply reads a declaration from
// inside a pair's section, here the declaration's own pair, which PairSet.With does not re-enter. The
// cold read is sub-kind 1: it returns without waiting on a lock, and caches nothing, because nothing
// vouches for it.
func TestAColdViewInsideASectionReadsOnceAndStoresNothing(t *testing.T) {
	c := u50NewColdRig(t)
	type viewed struct {
		view SchemaView
		err  error
	}
	answered := make(chan viewed, 1)
	go func() {
		c.node.pairs.With(c.slot, c.dbID, func(*cluster.Pair) {
			view, err := (declaredEngines{node: c.node}).view(c.dbID, c.bucketID)
			answered <- viewed{view, err}
		})
	}()
	select {
	case got := <-answered:
		if got.err != nil || !got.view.Present || got.view.Decl.BucketID != c.bucketID {
			t.Fatalf("the cold view inside the section: %+v, %v, want the declaration of bucket %d", got.view, got.err, c.bucketID)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the cold view inside the declaration's own pair section did not return: it took a lookup that waits for the lock it is under")
	}
	if cached := c.node.fetcher.Stats().Entries; cached != 0 {
		t.Fatalf("a one-shot read left %d cached entries, want none", cached)
	}
	if vouched := c.reader.vouchedReads.Load(); vouched != 0 {
		t.Fatalf("a one-shot read inside a section made %d vouched reads, want none: a vouched read of the pair the goroutine holds waits for its own lock", vouched)
	}
	if plain := c.reader.declarationReads.Load(); plain == 0 {
		t.Fatal("the one-shot read made no plain declaration read: the test no longer sees the read it guards")
	}
}

// TestABootReplayOfKRecordsReadsTheDeclarationAtMostTwice (BUG-1050): the records of one bucket are
// applied one after another against a cold cache; the pass reads the bucket's name and its
// declaration once and remembers them.
func TestABootReplayOfKRecordsReadsTheDeclarationAtMostTwice(t *testing.T) {
	c := u50NewColdRig(t)
	engines := c.replayOf(c.slot+1, 1, &declMemo{})
	for record := range 12 {
		if _, err := engines.view(c.dbID, c.bucketID); err != nil {
			t.Fatalf("record %d: %v", record, err)
		}
	}
	if got := c.reader.reads(); got > 2 {
		t.Fatalf("12 records of one bucket made %d reads (%d of the declaration), want at most 2", got, c.reader.declarationReads.Load())
	}
}

// TestAMemoOutlivingItsPassIsNotUsed (BUG-1050): the memo is made with a pass and ends with it. A
// later pass, after an alter of the bucket, reads again and sees the new table; and inside one pass a
// record written under a newer declaration version than the memo holds reads again.
func TestAMemoOutlivingItsPassIsNotUsed(t *testing.T) {
	c := u50NewColdRig(t)
	firstPass := newReplayDeferrals(nil, nil)
	if _, err := c.replayOf(c.slot+1, 1, firstPass.memo).view(c.dbID, c.bucketID); err != nil {
		t.Fatal(err)
	}
	before := c.reader.reads()

	c.run(u40Add("Email", "string"))
	c.node.fetcher.Forget(c.dbID)
	newVersion := c.node.topology.Published(c.dbID)

	view, err := c.replayOf(c.slot+1, newVersion, firstPass.memo).view(c.dbID, c.bucketID)
	if err != nil {
		t.Fatal(err)
	}
	if c.reader.reads() == before {
		t.Fatalf("a record written under declaration version %d was answered from a memo that holds an older one", newVersion)
	}
	if table, _ := machine.EffectiveTable(view.Decl, view.Published); !u40Has(table, "Email") {
		t.Fatalf("the record written under version %d saw a table without Email", newVersion)
	}

	secondPass := newReplayDeferrals(nil, nil)
	before = c.reader.reads()
	if _, err := c.replayOf(c.slot+1, 1, secondPass.memo).view(c.dbID, c.bucketID); err != nil {
		t.Fatal(err)
	}
	if c.reader.reads() == before {
		t.Fatal("a new pass was answered from the memo of the pass before it")
	}
}

// TestAMemoDoesNotKeepAnError (BUG-1050): a read that failed is read again by the next record.
func TestAMemoDoesNotKeepAnError(t *testing.T) {
	c := u50NewColdRig(t)
	engines := c.replayOf(c.slot+1, 0, &declMemo{})
	c.reader.failNext.Store(1)
	if _, err := engines.view(c.dbID, c.bucketID); err == nil {
		t.Fatal("the first record's read was failed and reported no error")
	}
	view, err := engines.view(c.dbID, c.bucketID)
	if err != nil || view.Decl.BucketID != c.bucketID {
		t.Fatalf("the next record did not read again after a failed read: %+v, %v", view, err)
	}
}

// TestADeclarationInTheReplayedPairIsReadPerRecord (BUG-1050): a declaration that lives in the pair
// being replayed is changed by the replay itself, so no record may be answered from the memo.
func TestADeclarationInTheReplayedPairIsReadPerRecord(t *testing.T) {
	c := u50NewColdRig(t)
	engines := c.replayOf(c.slot, 1, &declMemo{})
	for record := range 5 {
		if _, err := engines.view(c.dbID, c.bucketID); err != nil {
			t.Fatalf("record %d: %v", record, err)
		}
	}
	if got := c.reader.declarationReads.Load(); got < 5 {
		t.Fatalf("5 records of the declaration's own pair made %d reads of the declaration, want one each", got)
	}
}

// u50MemoApplier records the memo each record of a replay carries.
type u50MemoApplier struct{ memos []*declMemo }

func (a *u50MemoApplier) Handles(byte) bool { return true }
func (a *u50MemoApplier) Precondition(uint16, uint64, cluster.Op) (cluster.Code, error) {
	return 0, nil
}
func (a *u50MemoApplier) Fill(_ storage.KVBatch, rec AppliedRecord) error {
	a.memos = append(a.memos, rec.DeclMemo)
	return nil
}

// u50StagingAdvancer runs each step's Stage on a zero pair, which is all a replay's apply needs of it.
type u50StagingAdvancer struct{}

func (u50StagingAdvancer) Advance(_ uint16, _ uint64, step AdvanceStep) error {
	_, err := step.Stage(nil, &cluster.Pair{})
	return err
}

// TestAReplayPassHandsItsMemoToEveryRecord (BUG-1050): Writer.replayFrom puts the pass's memo in
// each record it applies, a pass has a memo of its own, and a replay that is no boot pass has none.
func TestAReplayPassHandsItsMemoToEveryRecord(t *testing.T) {
	applier := &u50MemoApplier{}
	writer := &Writer{cfg: WriterConfig{Pairs: &cluster.PairSet{}, Applier: applier, Advancer: u50StagingAdvancer{}}}
	first, second := newReplayDeferrals(nil, nil), newReplayDeferrals(nil, nil)
	for seq := uint64(1); seq <= 3; seq++ {
		if err := writer.replay(bug0760Record(t, 3, 9, seq), first); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.replay(bug0760Record(t, 3, 9, 4), second); err != nil {
		t.Fatal(err)
	}
	if err := writer.replay(bug0760Record(t, 3, 9, 5), nil); err != nil {
		t.Fatal(err)
	}
	if len(applier.memos) != 5 {
		t.Fatalf("%d records were applied, want 5", len(applier.memos))
	}
	for i := range 3 {
		if applier.memos[i] == nil || applier.memos[i] != first.memo {
			t.Fatalf("record %d of the first pass carries memo %p, want the pass's %p", i, applier.memos[i], first.memo)
		}
	}
	if applier.memos[3] != second.memo || second.memo == first.memo {
		t.Fatal("the second pass shares the first pass's memo, or its record does not carry its own")
	}
	if applier.memos[4] != nil {
		t.Fatal("a replay with no pass carries a memo")
	}
}
