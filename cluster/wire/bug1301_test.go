package wire

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/storage"
)

// BUG-1301. Invariant: a document that left more keys than one batch holds can be inserted again, on the
// owner, on a copy and in a replay, and no insert is logged that its apply cannot store. Unfixed, the size
// check counted bytes and never keys: the insert took a position, its batch was refused by the store, and
// the pair was fenced with a replay that failed the same way for ever.

// bug1301Leftovers is more keys than one batch of the smallest memtable holds (52,428), in far fewer bytes
// than it holds.
const bug1301Leftovers = 60_000

func bug1301Doc(id string) DocumentKey {
	return DocumentKey{Ref: storage.BucketRef{Slot: testSlot, DatabaseID: testDB, BucketID: testBucket}, EncID: u30iEncode(id)}
}

// bug1301Fill writes count small store keys under doc, as a queue of small elements leaves them.
func bug1301Fill(t *testing.T, kv storage.KV, doc DocumentKey, count int) {
	t.Helper()
	const step = 10_000
	for from := 0; from < count; from += step {
		u35Commit(t, kv, func(_ storage.KVSnapshot, batch storage.KVBatch) error {
			for i := from; i < min(from+step, count); i++ {
				if err := batch.Set(fmt.Appendf(append(doc.storePrefix(), 0, 9, 1), "%08d", i), []byte{1}); err != nil {
					return err
				}
			}
			return nil
		})
	}
}

// bug1301Left counts what is stored under doc's store prefix and its 'd' records.
func bug1301Left(t *testing.T, kv storage.KV, doc DocumentKey) (elements, records int) {
	t.Helper()
	snapshot := kv.NewSnapshot()
	defer snapshot.Discard()
	for prefix, count := range map[string]*int{string(doc.storePrefix()): &elements, string(reclaimPrefix(doc)): &records} {
		it := snapshot.NewIterator(storage.IterOptions{Lower: []byte(prefix), Upper: storage.PrefixEnd([]byte(prefix))})
		for it.Seek([]byte(prefix)); it.Valid(); it.Next() {
			*count++
		}
		err := it.Err()
		it.Close()
		if err != nil {
			t.Fatal(err)
		}
	}
	return elements, records
}

// bug1301RequireClean fails unless doc is live with nothing of the document it replaced.
func bug1301RequireClean(t *testing.T, kv storage.KV, doc DocumentKey) {
	t.Helper()
	if state := u35State(t, kv, doc); state != HeaderLive {
		t.Fatalf("header state = %d, want the inserted document live", state)
	}
	if elements, records := bug1301Left(t, kv, doc); elements != 0 || records != 0 {
		t.Fatalf("%d store keys and %d 'd' records of the replaced document are left, want none", elements, records)
	}
}

func bug1301Applied(t *testing.T, what string, answer WriteAnswer, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	if answer.ApplyFailure != nil {
		t.Fatalf("%s took position %s and could not be applied, which fences the pair: %v", what, answer.Pos, answer.ApplyFailure)
	}
	if answer.Outcome != machine.OutcomeApplied {
		t.Fatalf("%s: outcome %d, want applied", what, answer.Outcome)
	}
}

func bug1301Op(class byte, id string) cluster.Op {
	op := insertOp(id)
	op.Class = class
	return op
}

func bug1301Record(t *testing.T, op cluster.Op, seq uint64) cluster.WALRecord {
	t.Helper()
	body, err := cluster.EncodeOp(op)
	if err != nil {
		t.Fatal(err)
	}
	return cluster.WALRecord{WALRecord: storage.WALRecord{Class: op.Class, RequestID: pipelineRequestID(130, seq), Body: body},
		Slot: testSlot, DB: testDB, Pos: cluster.Position{Epoch: testEpoch, Seq: seq}, Cursor: cluster.Cursor(seq)}
}

func TestBug1301AWriteOverADocumentThatLeftManyKeysIsApplied(t *testing.T) {
	for name, class := range map[string]byte{"insert": cluster.OpInsert, "upsert": cluster.OpUpsert} {
		t.Run(name, func(t *testing.T) {
			fx := newGuardFixture(t)
			doc := bug1301Doc("p1")
			fx.mustWrite(testSlot, "p1")
			bug1301Fill(t, fx.kv, doc, bug1301Leftovers)
			answer, err := fx.writeOp(guardedDelete(t, "p1", nil), 1)
			bug1301Applied(t, "the delete", answer, err)

			answer, err = fx.writeOp(bug1301Op(class, "p1"), 2)
			bug1301Applied(t, "the "+name, answer, err)
			bug1301RequireClean(t, fx.kv, doc)
			answer, err = fx.writeOp(bug1301Op(cluster.OpInsert, "p2"), 3)
			bug1301Applied(t, "the pair's next write", answer, err)
		})
	}
}

// The same through the pending state: the insert is judged while the delete is appended and not applied.
func TestBug1301AnInsertBehindAPendingDeleteIsApplied(t *testing.T) {
	fx := newGuardFixture(t)
	fx.requirePipelined(t)
	doc := bug1301Doc("p1")
	fx.mustWrite(testSlot, "p1")
	bug1301Fill(t, fx.kv, doc, bug1301Leftovers)
	base := fx.wal.LastSequence()
	release := fx.pairLockHold(t)
	deleted := fx.startOp(guardedDelete(t, "p1", nil), pipelineRequestID(131, 1))
	fx.waitForLog(t, base, 1)
	inserted := fx.startOp(bug1301Op(cluster.OpInsert, "p1"), pipelineRequestID(131, 2))
	fx.waitForLog(t, base, 2)
	if elements, _ := bug1301Left(t, fx.kv, doc); elements != bug1301Leftovers {
		t.Fatalf("%d store keys are left while the delete is not durable, want all %d: a crash now keeps the document", elements, bug1301Leftovers)
	}
	third := fx.startOp(guardedUpdate(t, "p1", nil, setField(3, guardInt32(9))), pipelineRequestID(131, 3))
	release()
	for what, done := range map[string]<-chan pairLockResult{"the delete": deleted, "the insert": inserted, "the update behind it": third} {
		got := fx.mustAnswer(t, done)
		bug1301Applied(t, what, got.answer, got.err)
	}
	bug1301RequireClean(t, fx.kv, doc)
}

// A copy sweeps on its own, so it can hold leftovers the owner has already removed. It must apply the
// owner's record whatever it holds, and so must the replay of a record an older build logged and could
// not apply: that replay is what lifts the fence.
func TestBug1301ALoggedInsertIsAppliedWhateverTheDocumentLeft(t *testing.T) {
	t.Run("deleted", func(t *testing.T) {
		fx := newGuardFixture(t)
		doc := bug1301Doc("p1")
		fx.mustWrite(testSlot, "p1")
		bug1301Fill(t, fx.kv, doc, bug1301Leftovers)
		answer, err := fx.writeOp(guardedDelete(t, "p1", nil), 1)
		bug1301Applied(t, "the delete", answer, err)
		if err := fx.w.Replay(bug1301Record(t, bug1301Op(cluster.OpInsert, "p1"), 3)); err != nil {
			t.Fatalf("replaying the logged insert: %v", err)
		}
		bug1301RequireClean(t, fx.kv, doc)
	})
	t.Run("expired", func(t *testing.T) {
		fx, _ := newExpiringGuardFixture(t)
		doc := bug1301Doc("p1")
		fx.seedExpiring(t, "p1", 1000, pipelineRequestID(132, 1))
		bug1301Fill(t, fx.kv, doc, bug1301Leftovers)
		op := bug1301Op(cluster.OpInsert, "p1")
		op.Expire, op.ExpireNow = []cluster.ExpireItem{{FieldID: 7}}, 2000
		if err := fx.w.Replay(bug1301Record(t, op, 3)); err != nil {
			t.Fatalf("replaying the logged insert: %v", err)
		}
		bug1301RequireClean(t, fx.kv, doc)
		if until := fx.storedScalar("p1", 7); until != nil {
			t.Fatalf("Until = %x: the expired document was not replaced whole", until)
		}
		if entries := expiryQueue(t, fx.kv); len(entries) != 0 {
			t.Fatalf("the expiry queue holds %+v, want the replaced document's entry gone", entries)
		}
	})
}

// A live document past its time is replaced in one batch or not at all: the write is refused before a
// position, and doing what the refusal says works at once.
func TestBug1301AWriteOverAnExpiredDocumentOfManyKeysIsRefusedWithAWayOut(t *testing.T) {
	for name, class := range map[string]byte{"insert": cluster.OpInsert, "upsert": cluster.OpUpsert} {
		t.Run(name, func(t *testing.T) {
			fx, clock := newExpiringGuardFixture(t)
			doc := bug1301Doc("p1")
			fx.seedExpiring(t, "p1", 1000, pipelineRequestID(133, 1))
			bug1301Fill(t, fx.kv, doc, bug1301Leftovers)
			clock.Store(2000)
			logged := fx.wal.LastSequence()

			answer, err := fx.writeOp(bug1301Op(class, "p1"), 1)
			var refused *cluster.Error
			if !errors.As(err, &refused) || refused.Code != cluster.CodeInvalidArgument {
				t.Fatalf("answer %+v, %v; want INVALID_ARGUMENT before a position", answer, err)
			}
			for _, want := range []string{"has expired", "Nothing was written", ".delete({_id_: "} {
				if !strings.Contains(refused.Message, want) {
					t.Errorf("the refusal %q lacks %q", refused.Message, want)
				}
			}
			if at := fx.wal.LastSequence(); at != logged {
				t.Fatalf("the refused write was logged: the log moved from %d to %d", logged, at)
			}
			answer, err = fx.writeOp(guardedDelete(t, "p1", nil), 2)
			bug1301Applied(t, "the delete the refusal names", answer, err)
			answer, err = fx.writeOp(bug1301Op(class, "p1"), 3)
			bug1301Applied(t, "the "+name+" after it", answer, err)
			bug1301RequireClean(t, fx.kv, doc)
		})
	}
}

// The batch also carries the dedupe entry and the pair record, so a cleanup that fits to within a few bytes
// or a few keys does not fit.
func TestBug1301ACleanupThatNearlyFillsTheBatchIsApplied(t *testing.T) {
	bound := int(storage.BatchEntryBound(clusterBatchBytes))
	for _, spare := range []int{0, 3, 6} {
		t.Run(fmt.Sprintf("%d keys spare", spare), func(t *testing.T) {
			fx := newGuardFixture(t)
			doc := bug1301Doc("p1")
			fx.mustWrite(testSlot, "p1")
			bug1301Fill(t, fx.kv, doc, bound-spare)
			answer, err := fx.writeOp(guardedDelete(t, "p1", nil), 1)
			bug1301Applied(t, "the delete", answer, err)
			answer, err = fx.writeOp(bug1301Op(cluster.OpInsert, "p1"), 2)
			bug1301Applied(t, "the insert", answer, err)
			bug1301RequireClean(t, fx.kv, doc)
		})
	}
	t.Run("bytes", func(t *testing.T) {
		fx := newGuardFixture(t)
		doc := bug1301Doc("p1")
		fx.mustWrite(testSlot, "p1")
		const width = 32 << 10
		for i, left := 0, clusterBatchBytes-300; left > 200; i++ {
			size := min(left, width)
			key := fmt.Appendf(append(doc.storePrefix(), 0, 9, 1), "%08d", i)
			key = append(key, bytes.Repeat([]byte{'k'}, int(size)-batchEntryOverhead-len(key))...)
			u35Commit(t, fx.kv, func(_ storage.KVSnapshot, batch storage.KVBatch) error { return batch.Set(key, []byte{1}) })
			left -= size
		}
		answer, err := fx.writeOp(guardedDelete(t, "p1", nil), 1)
		bug1301Applied(t, "the delete", answer, err)
		answer, err = fx.writeOp(bug1301Op(cluster.OpInsert, "p1"), 2)
		bug1301Applied(t, "the insert", answer, err)
		bug1301RequireClean(t, fx.kv, doc)
	})
}

// bug1301StopsAfter is a store whose commits fail once allowed more have succeeded, as a node that dies
// part way through a cleanup.
type bug1301StopsAfter struct {
	storage.KV
	allowed atomic.Int64
}

type bug1301Batch struct {
	storage.KVBatch
	allowed *atomic.Int64
}

func (s *bug1301StopsAfter) NewBatch() storage.KVBatch {
	return bug1301Batch{s.KV.NewBatch(), &s.allowed}
}

func (b bug1301Batch) Commit(sync bool) error {
	if b.allowed.Add(-1) < 0 {
		b.Discard()
		return errDiskOnFire
	}
	return b.KVBatch.Commit(sync)
}

// A node that stops between two steps of the cleanup holds an invisible document and its 'd' record, and
// the replay of the same record finishes the job.
func TestBug1301AnInterruptedCleanupIsFinishedByTheReplay(t *testing.T) {
	for _, expired := range []bool{false, true} {
		for commits := range int64(4) {
			t.Run(fmt.Sprintf("expired %t, %d commits", expired, commits), func(t *testing.T) {
				fx, _ := newExpiringGuardFixture(t)
				doc := bug1301Doc("p1")
				fx.seedExpiring(t, "p1", 1000, pipelineRequestID(134, 1))
				bug1301Fill(t, fx.kv, doc, bug1301Leftovers)
				seq := uint64(3)
				if !expired {
					answer, err := fx.writeOp(guardedDelete(t, "p1", nil), 1)
					bug1301Applied(t, "the delete", answer, err)
					seq++
				}
				op := bug1301Op(cluster.OpInsert, "p1")
				op.Expire, op.ExpireNow = []cluster.ExpireItem{{FieldID: 7}}, 2000

				stops := &bug1301StopsAfter{KV: fx.kv}
				stops.allowed.Store(commits)
				batch := stops.NewBatch()
				_, err := NewDocumentApplier(stops, nil).FillWithResult(batch, AppliedRecord{Slot: testSlot, DB: testDB, Op: op,
					Pos: cluster.Position{Epoch: testEpoch, Seq: seq}, Cursor: seq, Ordinal: seq})
				if err == nil {
					err = batch.Commit(false)
				}
				batch.Discard()
				if !errors.Is(err, errDiskOnFire) {
					t.Fatalf("the apply ended with %v after %d commits, want it interrupted", err, commits)
				}
				elements, records := bug1301Left(t, fx.kv, doc)
				if elements < bug1301Leftovers && (u35State(t, fx.kv, doc) != HeaderTombstone || records != 1) {
					t.Fatalf("%d of %d keys are left under header state %d with %d 'd' records: a document with some of its keys gone must read as deleted",
						elements, bug1301Leftovers, u35State(t, fx.kv, doc), records)
				}
				if err := fx.w.Replay(bug1301Record(t, op, seq)); err != nil {
					t.Fatalf("replaying after the interruption: %v", err)
				}
				bug1301RequireClean(t, fx.kv, doc)
			})
		}
	}
}
