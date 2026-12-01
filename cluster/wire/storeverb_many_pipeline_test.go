package wire

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/hoarddb/hoarddb-bson/bson"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/cluster/machine"
	"github.com/hoarddb/hoarddb-server/store"
)

func (s *gcScript) pushMany(id string, field uint16, labels ...string) *gcStep {
	elements := make([][]byte, len(labels))
	for i, label := range labels {
		elements[i] = gcElement(s.t, label)
	}
	arg, err := ElementsArg(elements)
	return s.add(fmt.Sprintf("push many %s.%d %v", id, field, labels), gcVerb(s.t, id, field, cluster.VerbPushMany, arg, err))
}

func (s *gcScript) heapPushMany(id string, entries ...store.HeapElement) *gcStep {
	arg, err := HeapElementsArg(entries)
	return s.add(fmt.Sprintf("push many %s.Ranked of %d", id, len(entries)), gcVerb(s.t, id, gcRanked, cluster.VerbPushMany, arg, err))
}

// putMany puts key=label pairs given as "key=label".
func (s *gcScript) putMany(id string, field uint16, pairs ...string) *gcStep {
	keyed := make([]store.KeyedElement, len(pairs))
	for i, pair := range pairs {
		key, label, _ := strings.Cut(pair, "=")
		keyed[i] = store.KeyedElement{Key: key, Element: gcElement(s.t, label)}
	}
	arg, err := KeyedElementsArg(keyed)
	return s.add(fmt.Sprintf("put many %s.%d %v", id, field, pairs), gcVerb(s.t, id, field, cluster.VerbPutMany, arg, err))
}

// TestWriteBehindAPendingManyOpSeesItsElements: push many and put many in flush windows with the writes
// that read what they wrote: a pop behind a pending push many gets its first element, a take behind a
// pending put many its key, a put many behind a pending put replaces it, and a retry of a pending push
// many is deduped. The answers, the store and the store a replay of the log reaches equal the serial
// reference's (GAP-47 §5.5, §6.2).
func TestWriteBehindAPendingManyOpSeesItsElements(t *testing.T) {
	script := &gcScript{t: t, group: 47}
	script.insert("d")
	script.pushMany("d", gcQueue, "a", "b", "c")
	script.pop("d", gcQueue)
	script.push("d", gcQueue, "d")
	script.popN("d", gcQueue, 2)
	script.pushMany("d", gcStack, "s1", "s2", "s3")
	script.pop("d", gcStack)
	script.pushMany("d", gcStack, "s4")
	script.pop("d", gcStack)
	script.put("d", gcTable, "k1", "first")
	script.putMany("d", gcTable, "k1=second", "k2=x", "k3=y")
	script.take("d", gcTable, "k2")
	script.putMany("d", gcTree, "t1=a", "t2=b")
	script.inc("d", gcTree, "t3", 4)
	script.heapPushMany("d", store.HeapElement{Priority: 5, EntryID: "e1", Element: gcElement(t, "low")},
		store.HeapElement{Priority: 9, EntryID: "e2", Element: gcElement(t, "high")})
	script.pop("d", gcRanked)
	script.heapPushMany("d", store.HeapElement{Priority: 5, EntryID: "e1", Element: gcElement(t, "low again")})
	script.heapTake("d", "e1")
	script.retry(1)
	fx, _ := gcCheckScript(t, script)
	if got := gcLabels(t, gcQueueOf(t, fx, "d", gcQueue, store.FieldFIFO)); fmt.Sprint(got) != "[d]" {
		t.Fatalf("the Queue holds %v after a, b, c and d were pushed and a, b and c popped", got)
	}
}

// gcLabels reads the label of each {v: label} element gcQueueOf returns.
func gcLabels(t *testing.T, held []string) []string {
	t.Helper()
	labels := make([]string, len(held))
	for i, raw := range held {
		label, ok := bson.Raw(raw).Lookup("v").StringValueOK()
		if !ok {
			t.Fatalf("element %x has no string v", raw)
		}
		labels[i] = label
	}
	return labels
}

// gcSumTable declares a plain sum of n on the hashStore Table of fx, so its dry runs and applies keep one.
func gcSumTable(fx *fixture) {
	fx.schema.decl.Aggregates = machine.AggregateTable{Sets: []machine.AggregateSet{{FieldID: gcTable, NextID: 2, Entries: []machine.AggregateEntry{
		{ID: 1, Kind: 1, State: machine.AggStateReady, Field: "n"},
	}}}}
}

func gcNumber(t testing.TB, n int64) []byte {
	t.Helper()
	return u63Doc(t, bson.D{{Key: "n", Value: n}})
}

// TestManyBehindPendingWritesIsJudgedOnThePendingState: a put of 2^61 is pending; a put many behind it
// that adds 2^61 + 10 under another key would take the sum of absolute values past 2^62 once the put
// applies. Judged on the durable store, where the put is not yet, it would be admitted and its apply
// would fail after the append, fencing the pair on every replay. Judged on the pending state, as a
// single put is, it is refused before a position, and the pair keeps serving (GAP-47 §5.2, §5.5).
func TestManyBehindPendingWritesIsJudgedOnThePendingState(t *testing.T) {
	fx := newGroupCommitFixture(t)
	gcSumTable(fx)
	script := &gcScript{t: t, group: 48}
	insert := *script.insert("d")
	if got := fx.mustAnswer(t, fx.startOp(insert.op, insert.id)); got.err != nil {
		t.Fatal(got.err)
	}
	gate := newGCGate(t, fx)
	gate.hold()
	base := fx.wal.LastSequence()
	putArg, err := encodePutArg("big", gcNumber(t, int64(1)<<61))
	put := *script.add("put big", gcVerb(t, "d", gcTable, cluster.VerbPut, putArg, err))
	putDone := fx.startOp(put.op, put.id)
	fx.waitForLog(t, base, 1)
	manyArg, err := KeyedElementsArg([]store.KeyedElement{{Key: "more", Element: gcNumber(t, int64(1)<<61+10)}})
	many := *script.add("put many more", gcVerb(t, "d", gcTable, cluster.VerbPutMany, manyArg, err))
	manyDone := fx.startOp(many.op, many.id)
	gate.release()
	if got := fx.mustAnswer(t, putDone); got.err != nil {
		t.Fatalf("the pending put = %v", got.err)
	}
	got := fx.mustAnswer(t, manyDone)
	var refused *cluster.Error
	if !errors.As(got.err, &refused) || refused.Code != cluster.CodeInvalidArgument || !strings.Contains(refused.Message, "element 0 (kvs[0])") || !strings.Contains(refused.Message, "AGGREGATE_RANGE") {
		t.Fatalf("the put many behind the pending put = %+v, %v; want AGGREGATE_RANGE at element 0, judged on the pending put", got.answer, got.err)
	}
	if fx.wal.LastSequence() != base+1 {
		t.Fatalf("the log holds %d new records, want 1: the refused put many took a position", fx.wal.LastSequence()-base)
	}
	smallArg, err := KeyedElementsArg([]store.KeyedElement{{Key: "small", Element: gcNumber(t, 5)}})
	small := *script.add("put many small", gcVerb(t, "d", gcTable, cluster.VerbPutMany, smallArg, err))
	if got := fx.mustAnswer(t, fx.startOp(small.op, small.id)); got.err != nil || got.answer.Deduped {
		t.Fatalf("a put many after the refusal = %+v, %v; want applied: the pair must still serve", got.answer, got.err)
	}
}

// TestManyOpLostBeforeFlushIsAbsentAndRetryAppliesOnce: a push many whose flush fails is an unknown
// outcome and nothing of it is applied. A restart whose log lost the unflushed record (only the
// durable prefix is replayed) holds none of its elements, and the client's retry under the same request
// id applies all of them once; a second retry is deduped (GAP-47 §6.2).
func TestManyOpLostBeforeFlushIsAbsentAndRetryAppliesOnce(t *testing.T) {
	fx := newGroupCommitFixture(t)
	script := &gcScript{t: t, group: 49}
	insert := *script.insert("d")
	if got := fx.mustAnswer(t, fx.startOp(insert.op, insert.id)); got.err != nil {
		t.Fatal(got.err)
	}
	durable := fx.wal.LastSequence()
	fail := gcFailFlushes(t, fx)
	many := *script.pushMany("d", gcQueue, "a", "b", "c")
	done := fx.startOp(many.op, many.id)
	fx.waitForLog(t, durable, 1)
	fail()
	requireUnknownOutcome(t, fx.mustAnswer(t, done).err)
	if got := gcQueueOf(t, fx, "d", gcQueue, store.FieldFIFO); len(got) != 0 {
		t.Fatalf("a push many whose flush failed applied %v", got)
	}

	restarted := newGroupCommitFixture(t)
	replayer := cluster.NewReplayer(fx.wal.WAL, func(slot uint16, db uint64) cluster.Position {
		return restarted.pairs.Snapshot(slot, db).AppliedPos
	})
	if err := replayer.Replay(0, cluster.Position{}, restarted.w.Replay); err != nil {
		t.Fatalf("replaying the durable log: %v", err)
	}
	if synced := fx.wal.WAL.SyncedSequence(); synced != durable {
		t.Fatalf("the log's durable tail is %d, want %d: the failed flush must not have made the push many durable", synced, durable)
	}
	if got := gcQueueOf(t, restarted, "d", gcQueue, store.FieldFIFO); len(got) != 0 {
		t.Fatalf("after the restart the Queue holds %v, want nothing: the push many was never durable", got)
	}
	for attempt := range 2 {
		got := restarted.mustAnswer(t, restarted.startOp(many.op, many.id))
		if got.err != nil || got.answer.Deduped != (attempt == 1) {
			t.Fatalf("retry %d = %+v, %v; want applied once, then deduped", attempt+1, got.answer, got.err)
		}
	}
	if got := gcLabels(t, gcQueueOf(t, restarted, "d", gcQueue, store.FieldFIFO)); fmt.Sprint(got) != "[a b c]" {
		t.Fatalf("after the retries the Queue holds %v, want [a b c] once", got)
	}
}

// TestManyOpRetrySameIDIsDeduped: a retry of a put many and of a push many with the same request id and
// the same list is answered deduped with the first answer's position and writes nothing (GAP-47 §6.3).
func TestManyOpRetrySameIDIsDeduped(t *testing.T) {
	node := manyRig(t)
	ctx := context.Background()
	for _, tc := range []struct {
		target StoreTarget
		verb   byte
		arg    []byte
		count  int64
	}{
		{shelfTarget("Items"), cluster.VerbPushMany, mustManyArg(t)(ElementsArg(manyElements(t, 4))), 4},
		{shelfTarget("Tags"), cluster.VerbPutMany, mustManyArg(t)(KeyedElementsArg(manyKeyed(t, 6))), 6},
	} {
		id := WithRequestID([16]byte{0x47, 0x0d, tc.verb})
		first := mustSendMany(t, node, tc.target, tc.verb, tc.arg, id)
		logged := node.wal.LastSequence()
		again := mustSendMany(t, node, tc.target, tc.verb, tc.arg, id)
		if !again.Deduped || again.Pos != first.Pos {
			t.Fatalf("%s retry = %+v, want deduped at %s", ringVerbNames[tc.verb], again, first.Pos)
		}
		if node.wal.LastSequence() != logged {
			t.Fatalf("%s retry took a log position", ringVerbNames[tc.verb])
		}
		if got, err := node.CountField(ctx, tc.target); err != nil || got != tc.count {
			t.Fatalf("%s: %s counts %d, %v; want %d once", ringVerbNames[tc.verb], tc.target.Field, got, err, tc.count)
		}
	}
}

// TestManyOpSameIDOtherListIsRefused: the same request id with another list is refused as a reused id,
// and writes nothing (GAP-47 §6.3).
func TestManyOpSameIDOtherListIsRefused(t *testing.T) {
	node := manyRig(t)
	id := WithRequestID([16]byte{0x47, 0x0e})
	mustSendMany(t, node, shelfTarget("Tags"), cluster.VerbPutMany, mustManyArg(t)(KeyedElementsArg(manyKeyed(t, 3))), id)
	logged := node.wal.LastSequence()
	other := manyKeyed(t, 3)
	other[2].Element = u63Doc(t, bson.D{{Key: "n", Value: int32(math.MaxInt32)}})
	_, err := sendMany(t, node, shelfTarget("Tags"), cluster.VerbPutMany, mustManyArg(t)(KeyedElementsArg(other)), id)
	if !errors.Is(err, errRequestIDReused) {
		t.Fatalf("the same request id with another list = %v, want the reused-id refusal", err)
	}
	if node.wal.LastSequence() != logged {
		t.Fatal("the refused list took a log position")
	}
}

// TestManyOpReplaysWholeAfterCrashBeforeCommit: a push many is durable in the log and the pair's store
// and record are put back to before it, as a kill between the flush and the commit leaves them. The
// restarted node's replay applies the whole operation: every element is there, once, in order (GAP-47
// §6.2).
func TestManyOpReplaysWholeAfterCrashBeforeCommit(t *testing.T) {
	dir := t.TempDir()
	node := s0OpenClusterNode(t, dir, nil)
	dbID := bug0760Box(t, node, u30iDB)
	slot := bug0760Slot(t, u30iDB)
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	before := savePair(t, dir, slot, dbID)

	node = s0OpenClusterNode(t, dir, nil)
	elements := make([][]byte, 60)
	for i := range elements {
		elements[i] = u63Doc(t, bson.D{{Key: "item", Value: fmt.Sprintf("m%02d", i)}})
	}
	arg := mustManyArg(t)(ElementsArg(elements))
	target := StoreTarget{Database: u30iDB, Bucket: "Box", ID: "b1", Field: "Queue"}
	bug0760Retry(t, "push many to Box", func() error {
		_, err := sendMany(t, node, target, cluster.VerbPushMany, arg)
		return err
	})
	acknowledged := bug0760Queue(t, node, u30iDB)
	if len(acknowledged) != len(elements) {
		t.Fatalf("before the kill the queue holds %d elements, want %d", len(acknowledged), len(elements))
	}
	if err := node.Close(); err != nil {
		t.Fatal(err)
	}
	rewindPair(t, dir, before)

	reopened := s0OpenClusterNode(t, dir, nil)
	if replayed := bug0760Queue(t, reopened, u30iDB); fmt.Sprint(replayed) != fmt.Sprint(acknowledged) {
		t.Fatalf("after the replay the queue holds %v, want %v once each", replayed, acknowledged)
	}
}
