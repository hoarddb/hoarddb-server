package wire

import (
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/hoarddb/hoarddb-server/cluster"
	"github.com/hoarddb/hoarddb-server/store"
)

// countManyDryRuns counts the aggregate dry runs a many-element precondition makes while the test runs.
func countManyDryRuns(t *testing.T) *atomic.Int64 {
	t.Helper()
	var runs atomic.Int64
	hook := func() { runs.Add(1) }
	manyDryRunHook.Store(&hook)
	t.Cleanup(func() { manyDryRunHook.Store(nil) })
	return &runs
}

// TestAManyRefusalMakesOneDryRun: an R6 refusal is judged with one ordered dry run, which also yields
// the fit, and its text comes from the call that judged it. A binary search over the dry run, repeated
// by Explain, held the pair lock for about half a second on this list (900-byte id, 8 count-by
// aggregates, 700 elements), during which every document of the slot waits (GAP-47 §3: a few ms).
func TestAManyRefusalMakesOneDryRun(t *testing.T) {
	node := u30iOpen(t, t.TempDir())
	id, elements := wideByRig(t, node, 8, 700)
	runs := countManyDryRuns(t)
	_, err := sendMany(t, node, StoreTarget{Database: u30iDB, Bucket: "Wide", ID: id, Field: "Log"}, cluster.VerbPushMany, mustManyArg(t)(ElementsArg(elements)))
	if err == nil || !strings.Contains(err.Error(), "Send at most ") {
		t.Fatalf("the list = %v, want R6", err)
	}
	if got := runs.Load(); got != 1 {
		t.Fatalf("one R6 refusal made %d aggregate dry runs under the pair lock, want 1", got)
	}
}

// TestAManyRefusalOnThePendingStateKeepsItsText: a put many refused for an aggregate on the pending state
// (a pending put of 2^61 under another key) is answered with its R5 text. The text must come from the
// state the write was judged on: re-judged on the committed store, where the pending put is not yet, the
// put many passes, and the answer fell back to a generic text that names no element.
func TestAManyRefusalOnThePendingStateKeepsItsText(t *testing.T) {
	fx := newGroupCommitFixture(t)
	gcSumTable(fx)
	script := &gcScript{t: t, group: 50}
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
	// The put many is decided while the put is still pending; only its answer waits for the flush.
	time.Sleep(150 * time.Millisecond)
	gate.release()
	if got := fx.mustAnswer(t, putDone); got.err != nil {
		t.Fatalf("the pending put = %v", got.err)
	}
	got := fx.mustAnswer(t, manyDone)
	var refused *cluster.Error
	if !errors.As(got.err, &refused) || refused.Code != cluster.CodeInvalidArgument {
		t.Fatalf("the put many = %+v, %v; want INVALID_ARGUMENT", got.answer, got.err)
	}
	if !strings.HasPrefix(refused.Message, "put many on field ") || !strings.Contains(refused.Message, ": element 0 (kvs[0]): AGGREGATE_RANGE") {
		t.Fatalf("the put many refused on the pending state reads %q, want its R5 text", refused.Message)
	}
}

// TestAManyWriteWhoseApplyFailedIsNotCounted: the node-wide counters count the many-element writes the
// owner applied. A write that is durable but whose apply failed (the pair replays it) is not one.
func TestAManyWriteWhoseApplyFailedIsNotCounted(t *testing.T) {
	fx := newGroupCommitFixture(t)
	var counted atomic.Int64
	fx.w.cfg.StoreManyObserved = func(byte, int) { counted.Add(1) }
	script := &gcScript{t: t, group: 51}
	insert := *script.insert("d")
	if got := fx.mustAnswer(t, fx.startOp(insert.op, insert.id)); got.err != nil {
		t.Fatal(got.err)
	}
	kv := fx.kv
	kv.failing.Store(true)
	many := *script.pushMany("d", gcQueue, "a", "b")
	got := fx.mustAnswer(t, fx.startOp(many.op, many.id))
	kv.failing.Store(false)
	if got.err == nil && got.answer.ApplyFailure == nil {
		t.Fatalf("the push many over a failing store = %+v, want an apply failure", got.answer)
	}
	if n := counted.Load(); n != 0 {
		t.Fatalf("a push many whose apply failed was counted %d times as applied", n)
	}
}
